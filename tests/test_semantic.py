# -*- coding: utf-8 -*-
"""Tests for ``conveyant.semantic`` — type-driven auto-resolution."""
from __future__ import annotations

import pytest
from conveyant import (
    AmbiguousSemanticTypeMatch,
    Conveyance,
    Map,
    Primitive,
    Reduce,
    Scope,
    SemanticType,
    TypeResolutionHandler,
    resolve_semantic_types,
)


# ---------------------------------------------------------------------------
# Toy semantic types
# ---------------------------------------------------------------------------


class Surface(SemanticType):
    pass


class Scalars(SemanticType):
    pass


class Parcellation(Scalars):
    """Subclass to test subtype priority."""


class RGBA(SemanticType):
    pass


# ---------------------------------------------------------------------------
# Toy primitives
# ---------------------------------------------------------------------------


def _load_surface(path: str) -> Surface:
    return f"surface:{path}"


def _load_scalars(path: str, surface: Surface) -> Scalars:
    return f"scalars:{path}@{surface}"


def _load_parcellation(path: str, surface: Surface) -> Parcellation:
    return f"parcellation:{path}@{surface}"


def _colorize(scalars: Scalars) -> RGBA:
    return f"rgba:{scalars}"


def _render(surface: Surface, rgba: RGBA) -> str:
    return f"frame({surface}, {rgba})"


_surf_prim = Primitive(_load_surface, output_spec={"surface": Surface})
_scalars_prim = Primitive(_load_scalars, output_spec={"scalars": Scalars})
_parc_prim = Primitive(
    _load_parcellation, output_spec={"parcellation": Parcellation},
)
_color_prim = Primitive(_colorize, output_spec={"rgba": RGBA})
_render_prim = Primitive(_render, output_spec={"frame": str})


# ---------------------------------------------------------------------------
# Resolver — single match
# ---------------------------------------------------------------------------


class TestSingleMatch:
    def test_unscoped_render_resolves_inputs_from_upstream(self):
        # Plot: surface ← _surf_prim; rgba ← _color_prim(_scalars_prim).
        # All four steps run unscoped, so writer and reader
        # share the same state-key names by default; the
        # resolver should leave the read_map empty (= default
        # arg-name reads). End-to-end execution is the real
        # test here.
        surf_inst = _surf_prim.bind()
        scalars_inst = _scalars_prim.bind()
        color_inst = _color_prim.bind()
        render_inst = _render_prim.bind()
        resolved = resolve_semantic_types(
            [surf_inst, scalars_inst, color_inst, render_inst],
        )
        # No rewrites needed — defaults already line up.
        for r in resolved:
            assert r.argspec.prim_to_state_read == {}

    def test_resolves_across_scope_renames(self):
        # Scope-bound writers use prefixed keys; the resolver
        # should locate them by type even though the reader's
        # default ``__read_map__`` target is unrelated.
        inflated = Scope(name="inflated")
        gm = Scope(name="gm")

        # Surface output lives at 'inflated_surface'.
        # _scalars_prim binds under 'gm' so it reads 'gm_surface'
        # by default — which nothing writes.
        surf_inst = inflated.bind(_surf_prim)
        scalars_inst = gm.bind(_scalars_prim)
        resolved = resolve_semantic_types([surf_inst, scalars_inst])

        # ``surface`` for the scalars loader resolves to the
        # surface writer's actual key.
        new_scalars = resolved[1]
        assert (
            new_scalars.argspec.prim_to_state_read["surface"]
            == "inflated_surface"
        )

    def test_already_resolved_inputs_left_alone(self):
        # Both writers in the same scope; the default scope
        # binding already correctly points reader → writer. The
        # resolver should not touch it.
        cortex = Scope(name="cortex")
        surf_inst = cortex.bind(_surf_prim)
        scalars_inst = cortex.bind(_scalars_prim)
        resolved = resolve_semantic_types([surf_inst, scalars_inst])
        # Same read-map as before resolution.
        assert (
            resolved[1].argspec.prim_to_state_read["surface"]
            == "cortex_surface"
        )

    def test_subclass_match_is_preferred(self):
        # Two scope-bound state-keys: one Parcellation, one
        # generic Scalars. A consumer typed ``Parcellation``
        # should bind to the Parcellation output, not the
        # generic Scalars one. We use scopes so the rewrite is
        # observable (otherwise the default arg-name match
        # would already pick the right key).

        def _take_parcellation(parcellation: Parcellation) -> str:
            return f"got {parcellation}"

        parc_consumer = Primitive(
            _take_parcellation, output_spec={"out": str},
        )

        gen = Scope(name="gen")
        spc = Scope(name="spc")
        s1 = _surf_prim.bind()
        s2 = gen.bind(_scalars_prim)              # gen_scalars : Scalars
        p = spc.bind(_parc_prim)                  # spc_parcellation : Parcellation
        c = parc_consumer.bind()
        resolved = resolve_semantic_types([s1, s2, p, c])
        # The consumer's 'parcellation' arg has default 'parcellation'
        # (no scope on consumer). That key doesn't exist in state
        # (spc_parcellation does). Resolver picks the subclass
        # match, preferring Parcellation over generic Scalars.
        assert (
            resolved[3].argspec.prim_to_state_read["parcellation"]
            == "spc_parcellation"
        )


# ---------------------------------------------------------------------------
# Disambiguation — RAISE / RECENT_WINS / AUTO_MAP
# ---------------------------------------------------------------------------


class TestAmbiguityHandling:
    def test_raise_handler_errors_on_ambiguity(self):
        # Two surface writers; a downstream surface-consumer
        # under RAISE → raises.
        s_a = Scope(name="a").bind(_surf_prim)
        s_b = Scope(name="b").bind(_surf_prim)
        consumer = _scalars_prim.bind()
        with pytest.raises(AmbiguousSemanticTypeMatch, match="surface"):
            resolve_semantic_types(
                [s_a, s_b, consumer],
                handler=TypeResolutionHandler.RAISE,
            )

    def test_recent_wins_handler_picks_latest(self):
        s_a = Scope(name="a").bind(_surf_prim)
        s_b = Scope(name="b").bind(_surf_prim)
        consumer = _scalars_prim.bind()
        resolved = resolve_semantic_types(
            [s_a, s_b, consumer],
            handler=TypeResolutionHandler.RECENT_WINS,
        )
        # ``b_surface`` was registered last; RECENT_WINS picks it.
        assert (
            resolved[2].argspec.prim_to_state_read["surface"]
            == "b_surface"
        )

    def test_auto_map_handler_raises_not_implemented(self):
        s_a = Scope(name="a").bind(_surf_prim)
        s_b = Scope(name="b").bind(_surf_prim)
        consumer = _scalars_prim.bind()
        with pytest.raises(NotImplementedError, match="AUTO_MAP"):
            resolve_semantic_types(
                [s_a, s_b, consumer],
                handler=TypeResolutionHandler.AUTO_MAP,
            )


# ---------------------------------------------------------------------------
# Non-semantic args
# ---------------------------------------------------------------------------


class TestNoiseTolerance:
    def test_non_semantic_args_ignored(self):
        # A primitive whose args are plain ``str``, not
        # SemanticType subclasses — resolver should leave its
        # read_map untouched.
        def _greet(name: str, suffix: str = "!") -> str:
            return f"hello {name}{suffix}"

        greet_prim = Primitive(_greet, output_spec={"text": str})
        inst = greet_prim.bind()
        resolved = resolve_semantic_types([inst])
        assert resolved[0] is inst  # unchanged

    def test_zero_matches_leaves_unresolved(self):
        # Consumer that wants Surface but no Surface upstream.
        # Resolver should leave the read_map alone (the default
        # arg-name read still resolves at plan time when the
        # caller supplies the value).
        consumer = _scalars_prim.bind()
        resolved = resolve_semantic_types([consumer])
        new = resolved[0]
        # Unchanged — no entry added for 'surface'.
        assert "surface" not in new.argspec.prim_to_state_read

    def test_initial_state_types_seeded(self):
        # Caller can pre-seed state-key types (e.g. for
        # values the surrounding plot layer knows about
        # before any instruction runs).
        consumer = _scalars_prim.bind()
        resolved = resolve_semantic_types(
            [consumer],
            initial_state_types={"my_surf": Surface},
        )
        assert (
            resolved[0].argspec.prim_to_state_read["surface"]
            == "my_surf"
        )


# ---------------------------------------------------------------------------
# End-to-end: a Conveyance composes + resolves + runs
# ---------------------------------------------------------------------------


class TestEndToEnd:
    def test_resolved_pipeline_runs(self):
        # Compose a small Conveyance after resolution and
        # exercise it.
        surf_inst = _surf_prim.bind()
        scalars_inst = _scalars_prim.bind()
        color_inst = _color_prim.bind()
        render_inst = _render_prim.bind()
        resolved = resolve_semantic_types(
            [surf_inst, scalars_inst, color_inst, render_inst],
        )
        plot = Conveyance(instructions=list(resolved))
        out = plot(path="example.gii")
        # The Conveyance returns the accumulated state; the
        # final 'frame' key is what _render produced.
        assert out["frame"] == (
            "frame(surface:example.gii, "
            "rgba:scalars:example.gii@surface:example.gii)"
        )


# ---------------------------------------------------------------------------
# Wrapper recursion — Map (.instruction) and Reduce (.inner)
# ---------------------------------------------------------------------------
#
# The resolver must walk into wrapper instructions to (a) resolve
# the leaf's read_map and (b) register the leaf's outputs in the
# state-type map for downstream readers. ``Map`` exposes its
# inner via ``.instruction``; ``Reduce`` exposes its inner via
# ``.inner``. The resolver tries both names so any future
# wrapper that uses either attribute Just Works.


def _stack_two(left: RGBA, right: RGBA) -> RGBA:
    """Toy two-layer 'composite' that exists purely so we can
    annotate the inner of a ``Reduce``-style wrapper."""
    return f"composite({left}+{right})"


_stack_prim = Primitive(_stack_two, output_spec={"rgba": RGBA})


class TestWrapperRecursion:
    def test_map_wrapper_resolves_leaf_reads(self):
        # A scope-bound leaf wrapped in ``Map.over``. The leaf's
        # default read_map points at scope-prefixed keys that
        # *don't* exist upstream; the resolver must descend
        # through ``Map.instruction`` and rewrite those reads
        # against the upstream un-scoped writers via type match.
        surf_inst = _surf_prim.bind()
        scalars_inst = _scalars_prim.bind()
        color_inst = _color_prim.bind()
        # Bind under a scope so the read_map starts non-identity.
        scope = Scope(name="view")
        mapped_render = Map.over("frame_idx")(scope.bind(_render_prim))
        resolved = resolve_semantic_types(
            [surf_inst, scalars_inst, color_inst, mapped_render],
        )
        # Leaf's read_map should now route ``surface`` to the
        # actual upstream write-key, not the default
        # ``view_surface``.
        leaf = resolved[-1].instruction
        rm = dict(leaf.argspec.prim_to_state_read)
        assert rm["surface"] == "surface"
        assert rm["rgba"] == "rgba"

    def test_reduce_wrapper_registers_outputs(self):
        # Resolver must descend through ``Reduce.inner`` to read
        # the leaf primitive's output_schema, otherwise the
        # composite's output type vanishes from state_types and
        # downstream typed reads can't find it.
        #
        # Before the ``.inner`` fix this raised "no candidate"
        # for the render's ``rgba`` read. After the fix the
        # composite is one of the candidates — verifiable via
        # the ambiguity error: it now lists the composite key
        # ``rgba`` alongside the seeded ``a_rgba`` / ``b_rgba``.
        reducer = Reduce.over("layer", reducer=lambda xs: xs)(
            _stack_prim.bind(
                __read_map__={"left": "a_rgba", "right": "b_rgba"},
            ),
        )
        render = Scope(name="view").bind(_render_prim)
        with pytest.raises(
            AmbiguousSemanticTypeMatch, match="'rgba'",
        ) as excinfo:
            resolve_semantic_types(
                [reducer, render],
                initial_state_types={
                    "surf": Surface,
                    "a_rgba": RGBA,
                    "b_rgba": RGBA,
                },
            )
        # The composite state-key written by the reducer must
        # appear in the candidate list — that's what proves
        # ``_register_outputs`` walked through ``Reduce.inner``.
        assert "'rgba'" in str(excinfo.value)
        # With RECENT_WINS the most-recently registered
        # candidate (the composite) is selected.
        resolved = resolve_semantic_types(
            [reducer, render],
            handler=TypeResolutionHandler.RECENT_WINS,
            initial_state_types={
                "surf": Surface,
                "a_rgba": RGBA,
                "b_rgba": RGBA,
            },
        )
        rm = dict(resolved[-1].argspec.prim_to_state_read)
        assert rm["surface"] == "surf"
        assert rm["rgba"] == "rgba"

    def test_reduce_wrapper_resolves_its_own_leaf_reads(self):
        # The reducer's inner leaf takes Surface + RGBA inputs.
        # Wrap a scope-bound leaf in Reduce; the resolver
        # rewrites the leaf's read_map through ``.inner``.
        scope = Scope(name="view")
        reducer = Reduce.over("layer", reducer=lambda xs: xs)(
            scope.bind(_render_prim),
        )
        resolved = resolve_semantic_types(
            [_surf_prim.bind(), _scalars_prim.bind(),
             _color_prim.bind(), reducer],
        )
        leaf = resolved[-1].inner
        rm = dict(leaf.argspec.prim_to_state_read)
        assert rm["surface"] == "surface"
        assert rm["rgba"] == "rgba"
