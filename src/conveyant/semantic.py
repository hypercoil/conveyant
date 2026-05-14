"""Semantic-type-driven auto-resolution of cross-instruction inputs.

A :class:`Conveyance` composes primitives that read state-keys
written by earlier primitives. The reader's input name doesn't
have to match the writer's output name — :class:`Scope`-based
renaming routinely makes them differ
(``surf_from_archive(surf)`` writes ``surf_surface``;
``surf_scalars_from_cifti(parc)`` needs *that* surface but
default-reads ``parc_surface``). Until this module landed,
users wired such cross-scope reads explicitly via
``Instruction.bind(__read_map__={...})`` — boilerplate that
multiplied with pipeline length.

This module adds **semantic-type resolution**: primitives
declare their input/output semantics with subclasses of
:class:`SemanticType`, and the resolver walks a conveyance's
instructions in order to auto-wire each unresolved input to
the matching upstream output. The mechanism is:

1. An instruction's outputs are tracked by ``(state_key,
   semantic_type)`` as the resolver walks forward.
2. For each instruction, any input whose annotation is a
   :class:`SemanticType` subclass *and* whose current
   ``__read_map__`` target isn't satisfied by an upstream write
   becomes a *resolution candidate*.
3. The resolver matches each candidate against the tracked
   outputs by type (subclass match). Resolution is per
   :class:`TypeResolutionHandler`:

   - ``RAISE`` (default): exactly one match required; multiple
     candidates raise :class:`AmbiguousSemanticTypeMatch`.
   - ``RECENT_WINS``: pick the most recently registered match
     deterministically.
   - ``AUTO_MAP``: lift the consuming instruction over the
     candidates as an implicit ``Map`` dim. **Not yet
     implemented** — Phase B work.

4. The matched state-key is recorded in the instruction's
   ``__read_map__`` and the resolver moves on.

No conveyant primitive uses :class:`SemanticType` natively — the
class is an extension seam for downstream libraries (hyve-core
ships generic types like ``Surface``, ``PerVertexRGBA``;
hyve-neuro adds domain types like ``Parcellation``). Anything
not annotated as a :class:`SemanticType` is invisible to the
resolver and continues to use the explicit-binding workflow.
"""
from __future__ import annotations

import dataclasses
import enum
from typing import (
    Any,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    TYPE_CHECKING,
)

if TYPE_CHECKING:  # pragma: no cover
    from .core import InstructionProtocol


class SemanticType:
    """Marker base class for resolver-eligible parameter types.

    Subclasses tag primitive inputs and outputs with a
    *semantic* type (what the value means in the domain), not
    just a Python type (what its data shape is). The resolver
    walks a :class:`Conveyance` in order and auto-wires each
    unresolved input to the matching upstream output by
    semantic subtype.

    Subclasses are typically empty marker classes; they can
    optionally carry class-level metadata (e.g. a ``dtype``
    hint) that downstream tooling consults. The resolver only
    uses :func:`issubclass` for matching.

    Example
    -------
    ::

        class Surface(SemanticType): pass
        class PerVertexScalars(SemanticType): pass
        class Parcellation(PerVertexScalars):
            # Subclass: a Parcellation matches anywhere a
            # PerVertexScalars is requested, with subtype
            # priority.
            pass
    """


class TypeResolutionHandler(enum.Enum):
    """How the resolver disambiguates multiple type-matching candidates."""

    RAISE = "raise"
    """Raise :class:`AmbiguousSemanticTypeMatch` and require the
    user to disambiguate explicitly (typically via a named
    factory kwarg or ``__read_map__``). The strictest mode;
    matches v2's 'explicit over implicit' principle."""

    RECENT_WINS = "recent_wins"
    """Pick the most recently registered matching output. Used
    when the caller knows the iteration order produces the
    right candidate at each step."""

    AUTO_MAP = "auto_map"
    """Lift the consuming instruction over the candidates as an
    implicit ``Map`` dim. Not yet implemented — raises
    :class:`NotImplementedError` for now."""


class AmbiguousSemanticTypeMatch(Exception):
    """Raised when ``RAISE`` resolution finds >1 candidate.

    The exception message lists the candidate state-keys so
    the user can pick one via an explicit ``__read_map__``
    entry or a factory-level disambiguator kwarg.
    """


# Sentinel: returned from `_match_kind` when a state-key sits
# outside the semantic-type hierarchy (no match at all).
_NO_MATCH = object()


def _is_semantic_type(annot: Any) -> bool:
    """Return True iff ``annot`` is a :class:`SemanticType` subclass."""
    return isinstance(annot, type) and issubclass(annot, SemanticType)


def _match_kind(
    requested: type, candidate: type,
) -> Optional[int]:
    """Return a match-distance for ``candidate`` against ``requested``.

    The distance is the MRO offset from ``candidate`` down to
    ``requested`` (0 = exact, 1 = direct subclass, …). Returns
    ``None`` if no subtype relationship.
    """
    if not (
        isinstance(candidate, type) and issubclass(candidate, requested)
    ):
        return None
    try:
        return candidate.__mro__.index(requested)
    except ValueError:
        return None


def resolve_semantic_types(
    instructions: Sequence["InstructionProtocol"],
    *,
    handler: TypeResolutionHandler = TypeResolutionHandler.RAISE,
    initial_state_types: Optional[Mapping[str, type]] = None,
) -> tuple["InstructionProtocol", ...]:
    """Walk ``instructions``; auto-wire unresolved semantic-type inputs.

    Walks in execution order. For each instruction:

    1. Resolve any of its inputs whose annotation is a
       :class:`SemanticType` subclass and whose current
       ``__read_map__`` target hasn't been produced by an
       earlier instruction. Matches by subtype across the
       tracked state-key → type map; closest subtype wins.
    2. Record the instruction's outputs (post-``write_map``)
       in the type map for downstream resolvers.

    Parameters
    ----------
    instructions
        The sequence to walk. Returned in the same order, with
        each Instruction's ``argspec`` rewritten as needed.
    handler
        How to handle multiple type-matching candidates.
    initial_state_types
        Pre-seeded state-key → semantic-type map for state-keys
        that exist before the first instruction (e.g. caller-
        provided values whose types the surrounding plot
        layer knows). Mapping by state-key (post-rename),
        not primitive-arg.

    Returns
    -------
    tuple of InstructionProtocol
        Instructions with auto-wired read maps. Untouched
        instructions are returned by identity.
    """
    from .core import ArgumentSpec, Instruction  # local to avoid cycle

    state_types: dict[str, type] = dict(initial_state_types or {})
    out: list[InstructionProtocol] = []
    for instr in instructions:
        new_instr = _resolve_one(instr, state_types, handler)
        # Record this instruction's outputs in the type map for
        # downstream resolvers. We look up the post-rename
        # state-key via the (possibly-updated) write_map.
        _register_outputs(new_instr, state_types)
        out.append(new_instr)
    return tuple(out)


def _resolve_one(
    instr: "InstructionProtocol",
    state_types: Mapping[str, type],
    handler: TypeResolutionHandler,
) -> "InstructionProtocol":
    """Resolve a single instruction (leaf or wrapper).

    ``Instruction`` is the leaf case — resolve its read_map
    against ``state_types``. ``Map`` / other wrappers carry an
    inner ``instruction``; recurse and rebuild.
    """
    from .core import Instruction  # local: avoid cycle
    if isinstance(instr, Instruction):
        new_read_map = _resolve_one_instruction_reads(
            instr,
            state_types=state_types,
            handler=handler,
        )
        if new_read_map is None:
            return instr
        new_argspec = dataclasses.replace(
            instr.argspec,
            prim_to_state_read=new_read_map,
        )
        return dataclasses.replace(instr, argspec=new_argspec)
    # Wrapper instructions hold their leaf at ``.instruction``
    # (Map) or ``.inner`` (Reduce). Recurse via whichever exists.
    for attr in ("instruction", "inner"):
        inner = getattr(instr, attr, None)
        if inner is None:
            continue
        new_inner = _resolve_one(inner, state_types, handler)
        if new_inner is inner:
            return instr
        return dataclasses.replace(instr, **{attr: new_inner})
    return instr


def _resolve_one_instruction_reads(
    instr: "InstructionProtocol",
    *,
    state_types: Mapping[str, type],
    handler: TypeResolutionHandler,
) -> Optional[Mapping[str, str]]:
    """Return an updated read_map for ``instr``, or None if unchanged."""
    argspec = getattr(instr, "argspec", None)
    if argspec is None:
        return None
    current_read_map = dict(argspec.prim_to_state_read)
    sig = instr.prim.signature.signature
    # Resolve string annotations (those produced by ``from
    # __future__ import annotations``) into the actual class
    # objects by walking the primitive function's globals.
    fn = instr.prim.fn
    try:
        import typing
        resolved_hints = typing.get_type_hints(fn)
    except Exception:
        resolved_hints = {}
    changed = False
    for arg_name, param in sig.parameters.items():
        annot = resolved_hints.get(arg_name, param.annotation)
        if not _is_semantic_type(annot):
            continue
        # If the current read target is already satisfied by an
        # upstream output, leave the binding alone.
        current_target = current_read_map.get(arg_name, arg_name)
        if current_target in state_types:
            continue
        # Otherwise look for type-matching candidates in state.
        candidates = [
            (key, _match_kind(annot, t))
            for key, t in state_types.items()
        ]
        matches = [(k, d) for k, d in candidates if d is not None]
        if not matches:
            # No upstream output of this type — leave the
            # binding alone; the user will supply it at
            # ``Plot.plan(...)`` time.
            continue
        # Sort by match distance (closer subclass first), then
        # by insertion order (most-recent last). When distances
        # tie, RAISE / RECENT_WINS / AUTO_MAP decide.
        matches.sort(key=lambda kd: kd[1])
        best_dist = matches[0][1]
        best = [k for k, d in matches if d == best_dist]
        if len(best) == 1:
            current_read_map[arg_name] = best[0]
            changed = True
            continue
        # Ambiguous at the closest distance.
        if handler is TypeResolutionHandler.RAISE:
            raise AmbiguousSemanticTypeMatch(
                f"Cannot resolve input {arg_name!r} of "
                f"{instr.prim.name!r} (semantic type "
                f"{annot.__name__!r}): {len(best)} candidate "
                f"state-keys match — {best!r}. Disambiguate "
                f"via the factory's named kwarg or via "
                f"__read_map__={{{arg_name!r}: '<key>'}}; or "
                f"compose the Plot with type_handler="
                f"TypeResolutionHandler.RECENT_WINS to take "
                f"the most recently registered candidate."
            )
        if handler is TypeResolutionHandler.RECENT_WINS:
            # ``best`` is in insertion order (dicts preserve it
            # since Python 3.7); the last entry is most recent.
            current_read_map[arg_name] = best[-1]
            changed = True
            continue
        if handler is TypeResolutionHandler.AUTO_MAP:
            raise NotImplementedError(
                "AUTO_MAP resolution is Phase B; "
                "use RAISE or RECENT_WINS for now."
            )
        raise ValueError(f"Unknown handler {handler!r}")
    return current_read_map if changed else None


def _register_outputs(
    instr: "InstructionProtocol",
    state_types: dict[str, type],
) -> None:
    """Record this instruction's outputs in ``state_types``."""
    leaf = _leaf_instruction(instr)
    if leaf is None:
        return
    argspec = getattr(leaf, "argspec", None)
    write_map = (
        dict(argspec.prim_to_state_write) if argspec is not None else {}
    )
    output_schema = leaf.prim.signature.output_schema
    for output_key, output_type in output_schema.items():
        # ``output_type`` may be a string (forward ref from
        # ``from __future__ import annotations``) — resolve via
        # the primitive's function globals.
        if isinstance(output_type, str):
            output_type = _resolve_forward_ref(
                output_type, leaf.prim.fn,
            )
        if not _is_semantic_type(output_type):
            continue
        state_key = write_map.get(output_key, output_key)
        state_types[state_key] = output_type


def _leaf_instruction(instr: "InstructionProtocol"):
    """Return the leaf ``Instruction`` underlying ``instr``.

    For an :class:`Instruction`, return it. For wrappers, recurse
    into the inner instruction. Map exposes its inner via
    ``.instruction``; Reduce exposes its inner via ``.inner``;
    other wrappers may add more attributes — we check both names.
    Returns ``None`` if no leaf is reachable (defensive).
    """
    from .core import Instruction
    if isinstance(instr, Instruction):
        return instr
    inner = (
        getattr(instr, "instruction", None)
        or getattr(instr, "inner", None)
    )
    if inner is None:
        return None
    return _leaf_instruction(inner)


def _resolve_forward_ref(name: str, fn: Any) -> Any:
    """Best-effort resolution of a string annotation."""
    globalns = getattr(fn, "__globals__", {})
    if name in globalns:
        return globalns[name]
    # Try evaluating; failure means the resolver just leaves
    # the output unregistered (no harm done).
    try:
        return eval(name, globalns)
    except Exception:
        return name


__all__ = [
    "AmbiguousSemanticTypeMatch",
    "SemanticType",
    "TypeResolutionHandler",
    "resolve_semantic_types",
]
