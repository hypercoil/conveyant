from __future__ import annotations

import dataclasses
import inspect
import warnings
from enum import Enum
from functools import cached_property, reduce
from itertools import cycle
from typing import (
    Any,
    Callable,
    Collection,
    FrozenSet,
    Iterable,
    Iterator,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Type,
    get_args,
    get_origin,
)


class UnusedParameterHandler(str, Enum):
    RAISE = "raise"
    IGNORE = "ignore"
    FORWARD = "forward"


class TypeCollisionHandler(str, Enum):
    USER_SPEC = "user_spec"
    ORIG_ANNOT = "orig_annot"


class VariadicKWHandler(str, Enum):
    AS_MAPPING = "as_mapping"
    AS_VARIADIC = "as_variadic"


class IndeterminateOutputSpecHandler(str, Enum):
    RAISE = "raise"
    FALLBACK = "fallback"


class MaterialInferenceHandler(str, Enum):
    CONSUME = "consume"
    FORWARD = "forward"


class CompositionParameterOrder(str, Enum):
    LEFT_FIRST = "left_first"
    RIGHT_FIRST = "right_first"


class WeaveType(str, Enum):
    MAXIMAL = "maximal"
    MINIMAL = "minimal"
    STRICT = "strict"


class ResolvedIncompleteStateHandler(str, Enum):
    RAISE = "raise"
    SKIP = "skip"
    TRY_DEFAULT = "try_default"


class PrimitivePurity(str, Enum):
    """How a ``Primitive`` interacts with reference-typed inputs.

    .. warning::

       **PURITY CONTRACTS ARE NOT CURRENTLY ENFORCED AT RUNTIME.**
       ``PrimitivePurity`` is *queryable* metadata
       (``Primitive.purity``, ``Instruction.purity``,
       ``Conveyance.purity``) but no runtime check verifies that a
       ``STRICT``-flagged primitive leaves its inputs untouched,
       and ``MUTATING`` does not raise the diagnostic described
       below. The flag is currently only consumed by the lift-out
       optimisation in ``Map.run`` — it gates whether an inner
       Conveyance can be re-organised across the Map's iteration.
       The descriptions below capture the *intended* future
       contract; do not rely on any runtime guarantee until that
       lands.

    - ``STRICT``: the primitive does not mutate its inputs and may
      be safely cached, lifted, or evaluated by an alternative
      interpreter. This is the default.
    - ``REF``: the primitive may mutate its inputs by design (e.g.
      ``pyvista.Plotter`` threading). The runtime would suppress
      the implicit-mutation diagnostic, and lift-out skips the
      step.
    - ``MUTATING``: same as ``REF`` plus a runtime diagnostic when
      a shallow check detects that an input value's identity was
      replaced and the new value was not declared as an output.
    """

    STRICT = "strict"
    REF = "ref"
    MUTATING = "mutating"


class ImplicitMutationWarning(UserWarning):
    """Reserved for ``MUTATING`` primitives that mutate an input.

    .. warning::

       **THIS WARNING IS CURRENTLY NEVER EMITTED.** It exists as a
       reserved category so downstream libraries can register
       filters / promotions ahead of the runtime check landing. The
       paragraph below describes the *aspirational* semantics; no
       code in ``conveyant`` raises this warning today.

    *Aspirational semantics:* the mutation is correct for
    ``MUTATING`` primitives by contract, but downstream consumers
    need to know which state key was affected so they can decide
    whether to mark themselves as consumers, declare the value as
    an output, or relax their own purity. ``STRICT`` primitives
    would never see this diagnostic; ``REF`` primitives would
    suppress it by design.
    """


class IncompleteStateSentinel:
    pass


class IncompleteStateError(Exception):
    pass


class FallbackToDefault:
    pass


def _as_dim_tuple(v: str | tuple[str, ...]) -> tuple[str, ...]:
    """Normalize a ``NamedDimensions`` cell to a tuple of dim names.

    ``NamedDimensions`` cells store either a single dim name (str)
    or a tuple of dim names. The empty string represents a scalar.
    Most algebraic operators want tuple form internally; this is
    the canonical coercion. Inverse: ``_normalize_dim_tuple``.
    """
    if isinstance(v, str):
        return (v,) if v else ()
    return tuple(v)


def _normalize_dim_tuple(
    dims: tuple[str, ...],
) -> str | tuple[str, ...]:
    """Inverse of ``_as_dim_tuple``: collapse one-element tuples
    back to a bare string, empty tuples to ``()``.

    Mirrors the convention used by ``embed_dims`` and
    ``collapse_dims`` so that algebraic operators round-trip
    cleanly.
    """
    if not dims:
        return ()
    if len(dims) == 1:
        return dims[0]
    return dims


class _Unset:
    """Sentinel distinguishing "argument not provided" from
    "explicitly ``None``". Used by ``Conveyance.with_pre`` /
    ``with_post`` so callers can override ``returns`` to ``None``
    (i.e. no filter) without that being indistinguishable from a
    default-preserve.
    """

    _instance: '_Unset | None' = None

    def __new__(cls) -> '_Unset':
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return '<UNSET>'

    def __bool__(self) -> bool:
        return False


_UNSET = _Unset()


class ImplicitBroadcastWarning(UserWarning):
    """Emitted when ``Instruction._auto_broadcast`` fires.

    Auto-broadcast is correct but invisible to the orchestration
    engine: the lift-out optimisation's dim-dependency analysis
    cannot reason about a broadcast it didn't see declared.
    Wrapping the instruction in an explicit ``Map.over(*dims)``
    recovers the introspection and lets the engine deduplicate
    work across coordinate iterations.
    """


DEFAULT_INTERPRETER = 'default'
"""Reserved key for the default (vanilla Python) interpreter.

The multi-interpreter seam is wired at three places:

- ``Primitive.dispatch[key]`` — alternative implementations of the
  wrapped function. Used to swap a numpy primitive for its JAX
  counterpart, etc.
- ``Map.dispatch[key]``, ``Reduce.dispatch[key]``,
  ``Conveyance.dispatch[key]`` — alternative ``run`` backends for
  the orchestration nodes themselves. This is what lets a JAX
  backend replace ``Map``'s Python ``for`` loop with ``jax.vmap``,
  or lets a ``pydra`` backend emit a single ``MapNode`` rather
  than unrolling.
- ``State.context['interpreter']`` selects which key to consult.

A given backend may register entries on *some* node types and
leave others falling through to the default — coverage doesn't
have to be exhaustive. With nothing registered, behaviour matches
the vanilla Python runtime. Downstream libraries should reference
this constant rather than hard-coding the string ``'default'``.

**This is a wired seam, not a finished feature.** ``conveyant``
itself ships no concrete second interpreter; the contract exists
so that adding one is non-disruptive.
"""


class LiftBlockedWarning(UserWarning):
    """Emitted when lift-out cannot apply to a ``Map(Conveyance)``.

    Sibling of ``ImplicitBroadcastWarning``: that one signals
    *invisible* iteration; this one signals *visible* iteration that
    the engine declined to lift. The most common cause is a
    non-``STRICT`` step in the inner conveyance — lift-out is unsafe
    in the presence of mutation. The message names the blocking
    step and its purity so callers can decide whether to relax the
    purity flag, restructure the pipeline, or accept the call-count
    penalty.
    """


@dataclasses.dataclass(frozen=True)
class PrimitiveConfig:
    unused_parameter_handler: UnusedParameterHandler = (
        UnusedParameterHandler.IGNORE
    )
    variadic_kw_handler: VariadicKWHandler = VariadicKWHandler.AS_MAPPING
    type_collision_handler: TypeCollisionHandler = (
        TypeCollisionHandler.USER_SPEC
    )
    indeterminate_output_spec_handler: IndeterminateOutputSpecHandler = (
        IndeterminateOutputSpecHandler.FALLBACK
    )
    # NOTE — NOT ENFORCED: see ``PrimitivePurity``. Today this
    # flag is queryable metadata only; it does not gate runtime
    # behaviour beyond what ``Map``'s lift-out optimisation
    # consults.
    purity: PrimitivePurity = PrimitivePurity.STRICT
    meta: bool = False


@dataclasses.dataclass(frozen=True)
class ArgSpecConfig:
    handler: MaterialInferenceHandler = MaterialInferenceHandler.FORWARD
    protected_keys: Collection[str] = dataclasses.field(default_factory=tuple)
    composition_parameter_order: CompositionParameterOrder = (
        CompositionParameterOrder.LEFT_FIRST
    )


@dataclasses.dataclass(frozen=True)
class MapConfig:
    weave_type: WeaveType = WeaveType.MAXIMAL
    broadcast_out_of_spec: bool = False
    resolved_incomplete_state_handler: ResolvedIncompleteStateHandler = (
        ResolvedIncompleteStateHandler.SKIP
    )


@dataclasses.dataclass(frozen=True)
class ReduceConfig:
    """Configuration for ``Reduce``.

    Currently a placeholder for future tuning hooks (associative
    tree-reduction, parallel dispatchers, partial-reduce policies).
    Frozen by design — the runtime semantics are fixed.
    """

    pass


@dataclasses.dataclass(frozen=True)
class NamedDimensions:
    """
    Wraps a mapping from parameter names to dimension names.
    Each parameter can have one or more dimensions.
    """
    dims: Mapping[str, str | tuple[str, ...]]

    @classmethod
    def spec(cls, **params) -> "NamedDimensions":
        return cls(dims=params)

    @property
    def unique(self) -> set[str]:
        dims = set()
        for k, v in self.dims.items():
            if isinstance(v, tuple):
                for e in v:
                    dims.add(e)
            else:
                dims.add(v)
        return dims

    def __rshift__(self, other: "NamedDimensions") -> "DimSpec":
        return DimSpec(
            inputs=self,
            outputs=other,
        )

    def __repr__(self) -> str:
        repr = []
        for param_name, param_dims in self.dims.items():
            if isinstance(param_dims, tuple):
                param_dims = " × ".join(param_dims)
            if not param_dims:
                repr.append(f"{param_name}: <scalar>")
            else:
                repr.append(f"{param_name}: {param_dims}")
        return ", ".join(repr)

    def __getitem__(self, key: str) -> str | tuple[str, ...]:
        return self.dims[key]

    def __contains__(self, key: str) -> bool:
        return key in self.dims

    def __iter__(self) -> Iterator[str]:
        return iter(self.dims)


@dataclasses.dataclass(frozen=True)
class DimSpec:
    """
    Dimension specification for a primitive or instruction. This specification
    is used by the conveyant execution engine to infer how the outputs of
    mapped primitives or instructions should be batched.
    """
    inputs: NamedDimensions
    outputs: NamedDimensions
    dims: Mapping[str, str | tuple[str, ...]] = dataclasses.field(
        default_factory=dict,
        init=False,
    )

    def __post_init__(self):
        input_dims = self.input_dims
        output_dims = self.output_dims
        # De novo output dims are permitted: any output dim not
        # found among the input dims is treated as fresh. The
        # runtime auto-wraps list/tuple outputs into a Batch keyed
        # on that fresh dim. See ``Instruction._run_no_update``.
        dims = {}
        for dim_name, dim_prov in input_dims.items():
            dims[dim_name] = dim_prov + output_dims.get(
                dim_name, tuple()
            )
        for dim_name, dim_prov in output_dims.items():
            if dim_name not in input_dims:
                dims[dim_name] = dim_prov
        object.__setattr__(self, 'dims', dims)

    @property
    def fresh_output_dims(self) -> set[str]:
        """Output dim names with no matching input dim.

        These dims are *de novo*: produced by the primitive itself
        rather than carried in from the input. The runtime wraps
        list/tuple values for such outputs into a ``Batch`` keyed
        on the fresh dim.
        """
        return set(self.output_dims) - set(self.input_dims)

    @classmethod
    def empty(cls) -> "DimSpec":
        return cls(
            inputs=NamedDimensions(dims=dict()),
            outputs=NamedDimensions(dims=dict()),
        )

    @staticmethod
    def dim_provenance_map(
        spec: Mapping[str, str | tuple[str, ...]],
    ) -> Mapping[str, tuple[str, ...]]:
        """
        Returns a mapping from dimension names to the parameter names that
        use those dimensions. ie effectively inverting the mapping in spec.
        """
        dims = {}
        for k, v in spec.items():
            if isinstance(v, tuple):
                for e in v:
                    dims[e] = dims.get(e, tuple()) + (k,)
            else:
                dims[v] = dims.get(v, tuple()) + (k,)
        return dims

    @property
    def input_dims(self) -> Mapping[str, tuple[str, ...]]:
        #TODO: Consider wrapping a method with a cachable return type
        return self.dim_provenance_map(self.inputs.dims)

    @property
    def output_dims(self) -> Mapping[str, tuple[str, ...]]:
        #TODO: Consider wrapping a method with a cachable return type
        return self.dim_provenance_map(self.outputs.dims)

    def infer_spanning_params(self, var: str) -> tuple[str, ...]:
        """
        Given an output variable, infer the parameters that provide the
        dimensions of that variable.
        """
        dim_names = _as_dim_tuple(self.outputs.dims[var])
        return sum(
            [self.input_dims[e] for e in dim_names],
            (),
        )

    def __repr__(self) -> str:
        return f"({self.inputs}) -> ({self.outputs})"


@dataclasses.dataclass(frozen=True)
class PrimitiveSignature:
    signature: inspect.Signature
    output_schema: Mapping[str, Type]

    @property
    def parameters(self) -> Mapping[str, inspect.Parameter]:
        return self.signature.parameters

    @property
    def return_annotation(self) -> Type:
        return self.signature.return_annotation


class InstructionProtocol(Protocol):
    signature: PrimitiveSignature
    dim_spec: DimSpec
    consumes: set[str]
    composition_parameter_order: CompositionParameterOrder

    @property
    def purity(self) -> PrimitivePurity:
        """Effective purity of this node.

        For composite nodes (``Conveyance``, ``Map``) this is the
        *least pure* purity among contained primitives, since the
        composite is at least as mutable as its weakest link. The
        lift-out optimisation consults this to decide whether an
        inner step is safe to reorganise.
        """
        ...

    def run(self, state: State) -> State:
        ...

    def _run_no_update(self, state: State) -> tuple[State, Mapping[str, Any]]:
        ...


@dataclasses.dataclass(frozen=True)
class Primitive:
    """
    Primitive function wrapper.

    ``Primitive`` wraps a callable and defines its "contract": the
    *abstract operation* (function + canonical output keys + structural
    traits).

    Forces all arguments to be keyword arguments and forces the wrapped
    function to return a dictionary. Furthermore, any arguments that are
    not specified in the signature of the wrapped function are optionally
    passed directly into the output.

    Parameters
    ----------
    fn : Callable
        The function to wrap.
    output_spec : Sequence[str] | Mapping[str, Type] | None
        The output specification.
    cfg : PrimitiveConfig
        The configuration of the primitive.
    dim_spec : DimSpec
        Specification of the primitive's dimensionality.

    Attributes
    ----------
    name : str
        The name of the primitive.
    signature : PrimitiveSignature
        The signature of the primitive.
    """

    fn: Callable
    output_spec: dataclasses.InitVar[
        Sequence[str] | Mapping[str, Type] | None
    ] = None
    name: str = dataclasses.field(
        default_factory=str,
        init=False,
    )
    signature: PrimitiveSignature = dataclasses.field(
        init=False,
    )
    dim_spec: DimSpec = dataclasses.field(
        default_factory=DimSpec.empty,
    )
    cfg: PrimitiveConfig = dataclasses.field(
        default_factory=PrimitiveConfig,
    )
    # Interpreter-dispatch table: alternative implementations of
    # ``fn`` keyed by interpreter name. Defaults to ``{}`` (no
    # overrides) so the runtime falls through to ``fn`` for every
    # interpreter. Register an entry via ``with_dispatch`` rather
    # than mutating the mapping directly. See
    # ``DEFAULT_INTERPRETER`` for the wider seam contract.
    dispatch: Mapping[str, Callable] = dataclasses.field(
        default_factory=dict,
    )

    def __post_init__(
        self,
        output_spec: Sequence[str] | Mapping[str, Type] | None,
    ):
        name = self.fn.__name__

        signature = inspect.signature(self.fn)
        raw_annot = signature.return_annotation
        annot_types = self.normalise_annot_types(
            raw_annot, name=name, fn=self.fn,
        )
        normalised_output_spec = self.resolve_output_spec(
            output_spec=output_spec,
            annot_types=annot_types,
            raw_annot=raw_annot,
            type_collision_handler=self.cfg.type_collision_handler,
            indeterminate_output_spec_handler=(
                self.cfg.indeterminate_output_spec_handler
            ),
        )
        signature = self.force_all_kwargs(
            signature,
            variadic_kw_handler=self.cfg.variadic_kw_handler,
        )
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "__signature__", signature)
        object.__setattr__(
            self,
            "signature",
            PrimitiveSignature(
                signature=signature,
                output_schema=normalised_output_spec,
            ),
        )

    def configure(self, **params) -> Primitive:
        cfg = PrimitiveConfig(**params)
        # Note: The first __post_init__ digests the output_spec, so calling
        #       configure will *not* effectively change the configuration of
        #       the IndeterminateOutputSpecHandler, for example.
        if (
            cfg.indeterminate_output_spec_handler
            != self.cfg.indeterminate_output_spec_handler
        ):
            warnings.warn(
                "indeterminate_output_spec_handler cannot be changed after "
                "initialisation. Initialise with the desired handler."
            )
        return dataclasses.replace(
            self,
            cfg=cfg,
            output_spec=self.output_schema,
        )

    def set_dim(
        self,
        inputs: NamedDimensions,
        outputs: NamedDimensions,
    ) -> Primitive:
        return dataclasses.replace(
            self,
            dim_spec=DimSpec(
                inputs=inputs,
                outputs=outputs,
            ),
            output_spec=self.output_schema,
        )

    @property
    def parameters(self) -> Mapping[str, inspect.Parameter]:
        return self.signature.parameters

    @property
    def return_annotation(self) -> Type:
        return self.signature.return_annotation

    @property
    def output_schema(self) -> Mapping[str, Type]:
        return self.signature.output_schema

    @property
    def purity(self) -> PrimitivePurity:
        return self.cfg.purity

    @staticmethod
    def force_all_kwargs(
        signature: inspect.Signature,
        variadic_kw_handler: VariadicKWHandler = VariadicKWHandler.AS_MAPPING,
    ) -> inspect.Signature:
        new_params, var_params = [], None
        for param in signature.parameters.values():
            match param.kind:
                case inspect.Parameter.VAR_POSITIONAL:
                    new_params.append(
                        param.replace(
                            kind=inspect.Parameter.KEYWORD_ONLY,
                            annotation=(param.annotation or Sequence),
                        )
                    )
                case inspect.Parameter.VAR_KEYWORD:
                    match variadic_kw_handler:
                        case VariadicKWHandler.AS_VARIADIC:
                            var_params = param
                        case VariadicKWHandler.AS_MAPPING:
                            new_params.append(
                                param.replace(
                                    kind=inspect.Parameter.KEYWORD_ONLY,
                                    annotation=(param.annotation or Mapping),
                                )
                            )
                case _:
                    new_params.append(
                        param.replace(kind=inspect.Parameter.KEYWORD_ONLY)
                    )
        if (
            variadic_kw_handler == VariadicKWHandler.AS_VARIADIC
            and var_params is not None
        ):
            new_params.append(var_params)
        return signature.replace(parameters=new_params)

    @staticmethod
    def normalise_annot_types(
        annot: Any,
        name: str = "",
        fn: Any = None,
    ) -> Tuple[Type] | None:
        if annot is inspect.Signature.empty:
            return None

        # Resolve string-form forward refs (from ``from __future__
        # import annotations``) via the function's type hints so
        # downstream ``get_origin``/``get_args`` see real generics
        # — not opaque strings. This matters for multi-output
        # primitives whose return annotation is ``tuple[T1, T2,
        # ...]``: without resolution the tuple stays a string and
        # the output_schema collapses to ``{key0: 'tuple[...]',
        # key1: Any, ...}`` instead of one type per key.
        if isinstance(annot, str) and fn is not None:
            try:
                import typing as _typing
                hints = _typing.get_type_hints(fn)
                if "return" in hints:
                    annot = hints["return"]
            except Exception:
                pass

        origin = get_origin(annot)
        if origin is tuple:
            return get_args(annot)

        if isinstance(annot, dict):
            if all(isinstance(e, Type) for e in annot.values()):
                return (annot,)
            else:
                warnings.warn(
                    f"Primitive {name} wraps a function with an "
                    f"unhandled existing return annotation {annot}. "
                    "The existing annotation has been ignored."
                )
                return None

        return (annot,)

    @staticmethod
    def resolve_output_spec(
        output_spec: Sequence[str] | Mapping[str, Type] | None,
        annot_types: Tuple[Type] | None,
        raw_annot: Any,
        type_collision_handler: TypeCollisionHandler = (
            TypeCollisionHandler.USER_SPEC
        ),
        indeterminate_output_spec_handler: IndeterminateOutputSpecHandler = (
            IndeterminateOutputSpecHandler.FALLBACK
        )
    ) -> Mapping[str, Type]:
        if output_spec is None:
            if (
                isinstance(raw_annot, dict) and
                all(isinstance(v, Type) for v in raw_annot.values())
            ):
                return raw_annot
            # TODO: Should we handle this in a finer-grained manner when
            #       raw_annot is a sequence, since we might at least be
            #       able to preserve type inference?
            return Primitive.indeterminate_output_spec(
                indeterminate_output_spec_handler,
            )

        if isinstance(output_spec, (list, tuple)):
            spec_dict = {}
            for i, name in enumerate(output_spec):
                if annot_types is not None and i < len(annot_types):
                    t = annot_types[i]
                else:
                    t = Any
                spec_dict[name] = t
            return spec_dict

        if isinstance(output_spec, dict):
            if annot_types is not None:
                output_spec = Primitive.resolve_annot_collisions(
                    user_spec=output_spec,
                    orig_annot=annot_types,
                    type_collision_handler=type_collision_handler,
                )
            return output_spec

        return Primitive.indeterminate_output_spec(
            indeterminate_output_spec_handler,
        )

    @staticmethod
    def resolve_annot_collisions(
        user_spec: Mapping[str, Type],
        orig_annot: Tuple[Type],
        type_collision_handler: TypeCollisionHandler = (
            TypeCollisionHandler.USER_SPEC
        ),
    ) -> Mapping[str, Type]:
        output_spec = {}
        for i, (k, new_annot) in enumerate(user_spec.items()):
            existing_annot = orig_annot[i]
            if new_annot != existing_annot:
                match type_collision_handler:
                    case TypeCollisionHandler.USER_SPEC:
                        warnings.warn(
                            f"Type mismatch for '{k}': "
                            f"overriding {existing_annot} with {new_annot}"
                        )
                        output_spec[k] = new_annot
                    case TypeCollisionHandler.ORIG_ANNOT:
                        warnings.warn(
                            f"Type mismatch for '{k}': "
                            f"overriding {new_annot} with {existing_annot}"
                        )
                        output_spec[k] = existing_annot
            else:
                output_spec[k] = new_annot
        return output_spec

    @staticmethod
    def indeterminate_output_spec(
        indeterminate_output_spec_handler: IndeterminateOutputSpecHandler = (
            IndeterminateOutputSpecHandler.FALLBACK
        ),
    ) -> Mapping[str, Type]:
        match indeterminate_output_spec_handler:
            case IndeterminateOutputSpecHandler.RAISE:
                raise ValueError(
                    "Primitive has output spec `None`, so the wrapped "
                    "function must return a dictionary."
                )
            case IndeterminateOutputSpecHandler.FALLBACK:
                return { "output": Any }

    @staticmethod
    def separate_params(
        valid: Collection[str],
        params: Mapping[str, Any],
        variadic_kw_handler: VariadicKWHandler = (
            VariadicKWHandler.AS_MAPPING
        ),
    ) -> Tuple[
        Mapping[str, Any], Mapping[str, Any]
    ]:
        params = {**params}

        valid_params, extra_params = {}, {}
        variadic_pos_group, variadic_kw_group = [], {}
        for k, v in valid.items():
            match v.kind, variadic_kw_handler:
                case (inspect.Parameter.VAR_POSITIONAL, _):
                    variadic_pos_group = params.pop(k, [])
                case (
                    inspect.Parameter.VAR_KEYWORD,
                    VariadicKWHandler.AS_MAPPING
                ):
                    variadic_kw_group = params.pop(k, {})
                case (
                    inspect.Parameter.VAR_KEYWORD,
                    VariadicKWHandler.AS_VARIADIC
                ):
                    variadic_kw_group = params
                case _:
                    if k in params:
                        valid_params[k] = params.pop(k)
        extra_params = params
        return (
            valid_params,
            extra_params,
            variadic_pos_group,
            variadic_kw_group,
        )

    def bind(
        self,
        *,
        __read_map__: Mapping[str, str] | None = None,
        __write_map__: Mapping[str, str] | None = None,
        __consumes__: FrozenSet[str] | None = None,
        __protected__: FrozenSet[str] | None = None,
        __order__: CompositionParameterOrder = (
            CompositionParameterOrder.LEFT_FIRST
        ),
        **params,
    ) -> Instruction:
        read_map = __read_map__
        write_map = __write_map__
        consumes = __consumes__
        protected = __protected__
        order = __order__
        arg_spec = ArgumentSpec.assign(
            __read_map__=read_map,
            __write_map__=write_map,
            __consumes__=consumes,
            __protected__=protected,
            __order__=order,
            **params,
        )
        return Instruction(
            self,
            argspec=arg_spec,
        )

    def with_dispatch(
        self, key: str, fn: Callable,
    ) -> Primitive:
        """Register a dispatch entry under ``key`` and return a copy.

        ``conveyant`` is mutation-free at the API surface; rather
        than poking ``prim.dispatch[key] = fn`` on a frozen
        dataclass, callers compose a new ``Primitive`` carrying the
        extended dispatch table. See ``DEFAULT_INTERPRETER`` for the
        wider seam contract.
        """
        return dataclasses.replace(
            self,
            dispatch={**self.dispatch, key: fn},
            output_spec=self.output_schema,
        )

    def __call__(self, **params):
        # ``__interpreter__`` is a reserved keyword threaded by
        # ``Instruction`` from ``state.context``. Pop it before
        # parameter resolution so it cannot collide with a user arg.
        interpreter = params.pop(
            '__interpreter__', DEFAULT_INTERPRETER,
        )
        fn = self.dispatch.get(interpreter, self.fn)
        valid_params, extra_params, variadic_pos_group, variadic_kw_group = (
            self.separate_params(
                valid=inspect.signature(self.fn).parameters,
                params=params,
                variadic_kw_handler=self.cfg.variadic_kw_handler,
            )
        )
        if self.cfg.unused_parameter_handler == UnusedParameterHandler.RAISE:
            if extra_params:
                raise ValueError(
                    f"Primitive {self.name} has unused parameters: "
                    f"{extra_params.keys()}"
                )
        out = fn(
            *variadic_pos_group,
            **valid_params,
            **variadic_kw_group,
        )
        if len(self.signature.output_schema) == 0:
            out = {}
        elif len(self.signature.output_schema) == 1:
            out_name = next(iter(self.signature.output_schema))
            out = {out_name: out}
        else:
            out = {k: v for k, v in zip(self.signature.output_schema, out)}
        if (
            self.cfg.unused_parameter_handler ==
            UnusedParameterHandler.FORWARD
        ):
            return {**extra_params, **out}
        else:
            return out

    def __str__(self):
        return f"Primitive({self.name})"

    def __repr__(self):
        return str(self)


Relation = tuple[tuple[str, ...], list[tuple[Any, ...]]]
TaggedRow = tuple[bool, tuple[Any, ...]]
TaggedRelation = tuple[tuple[str, ...], list[TaggedRow]]
LazyRelation = tuple[tuple[str, ...], Iterator[tuple[Any, ...]]]


def natural_outer_join(
    rel_a: TaggedRelation,
    rel_b: TaggedRelation,
) -> TaggedRelation:
    """Hash-join two tagged relations on shared columns.

    Rows missing on either side are emitted with ``complete=False``
    and ``IncompleteStateSentinel`` instances filling the absent
    side's exclusive columns. Rows matched on both sides are tagged
    with the conjunction of their incoming tags. Output column order
    is ``common + only_a + only_b``.
    """
    cols_a, rows_a = rel_a
    cols_b, rows_b = rel_b
    set_a, set_b = set(cols_a), set(cols_b)
    common = sorted(set_a & set_b)
    only_a = [c for c in cols_a if c not in common]
    only_b = [c for c in cols_b if c not in common]
    out_cols = tuple(common + only_a + only_b)

    idx_common_a = [cols_a.index(c) for c in common]
    idx_common_b = [cols_b.index(c) for c in common]
    idx_only_a = [cols_a.index(c) for c in only_a]
    idx_only_b = [cols_b.index(c) for c in only_b]

    buckets_b: dict[
        tuple[Any, ...], list[TaggedRow]
    ] = {}
    for tag, row in rows_b:
        key = tuple(row[i] for i in idx_common_b)
        val = tuple(row[i] for i in idx_only_b)
        buckets_b.setdefault(key, []).append((tag, val))

    out_rows: list[TaggedRow] = []
    matched_b: set[tuple[Any, ...]] = set()
    for tag_a, row in rows_a:
        key = tuple(row[i] for i in idx_common_a)
        val_a = tuple(row[i] for i in idx_only_a)
        if key in buckets_b:
            matched_b.add(key)
            for tag_b, val_b in buckets_b[key]:
                out_rows.append(
                    (tag_a and tag_b, key + val_a + val_b)
                )
        else:
            out_rows.append(
                (
                    False,
                    key
                    + val_a
                    + tuple(
                        IncompleteStateSentinel() for _ in only_b
                    ),
                )
            )
    for key, tagged_vals in buckets_b.items():
        if key in matched_b:
            continue
        for _, val_b in tagged_vals:
            out_rows.append(
                (
                    False,
                    key
                    + tuple(
                        IncompleteStateSentinel() for _ in only_a
                    )
                    + val_b,
                )
            )
    return out_cols, out_rows


def join_batch_relations(
    relations: Sequence[TaggedRelation],
) -> TaggedRelation:
    """Reduce a sequence of tagged relations via natural outer join."""
    return reduce(natural_outer_join, relations)


def apply_incomplete_handler(
    handler: ResolvedIncompleteStateHandler,
    relation: TaggedRelation,
) -> LazyRelation:
    """Apply policy to incomplete rows, yielding plain rows.

    - ``RAISE``: raises ``IncompleteStateError`` eagerly if any row
      was tagged ``complete=False``. Otherwise yields rows lazily.
    - ``SKIP``: drops incomplete rows.
    - ``TRY_DEFAULT``: keeps all rows; ``IncompleteStateSentinel``
      values are replaced by ``FallbackToDefault``.

    Returns ``(cols, rows_iter)``: a lazy single-pass iterator over
    plain coord tuples. Callers that need to materialise should wrap
    in ``list(...)``.
    """
    cols, tagged_rows = relation

    def _iter_skip() -> Iterator[tuple[Any, ...]]:
        for complete, row in tagged_rows:
            if complete:
                yield row

    def _iter_default() -> Iterator[tuple[Any, ...]]:
        for _, row in tagged_rows:
            yield tuple(
                FallbackToDefault
                if isinstance(v, IncompleteStateSentinel)
                else v
                for v in row
            )

    match handler:
        case ResolvedIncompleteStateHandler.RAISE:
            # Validate eagerly so callers see incompleteness at the
            # call site, not at iteration time. The iterator that
            # follows is lazy.
            for complete, _ in tagged_rows:
                if not complete:
                    raise IncompleteStateError(
                        'State cover is incomplete; one or more '
                        'iteration coordinates have no support in '
                        'the relevant batches.'
                    )
            return cols, (row for _, row in tagged_rows)
        case ResolvedIncompleteStateHandler.SKIP:
            return cols, _iter_skip()
        case ResolvedIncompleteStateHandler.TRY_DEFAULT:
            return cols, _iter_default()


@dataclasses.dataclass(frozen=True)
class State:
    schema: Mapping[str, Type]
    values: Mapping[str, Any]
    # Interpreter-dispatch table: interpreter-specific side data. The active
    # interpreter is read from ``context.get('interpreter',
    # DEFAULT_INTERPRETER)``; other entries (target device, active
    # tracer, ...) are interpreter-defined. Empty by default;
    # preserved across ``update`` / ``consume`` / ``slice``.
    context: Mapping[str, Any] = dataclasses.field(
        default_factory=dict,
    )

    @classmethod
    def empty(cls) -> State:
        return cls(schema={}, values={})

    @property
    def interpreter(self) -> str:
        """Active interpreter name (default ``'default'``)."""
        return self.context.get('interpreter', DEFAULT_INTERPRETER)

    def with_context(self, **entries: Any) -> State:
        """Return a copy of this state with ``context`` updated.

        Convenience for substrate libraries that want to set the
        interpreter or other side data without rebuilding values /
        schema. ``with_context(interpreter='jax')`` switches the
        active interpreter for downstream nodes.
        """
        merged = {**self.context, **entries}
        return dataclasses.replace(self, context=merged)

    def update(
        self,
        values: Mapping[str, Any],
        schema: Mapping[str, Type] | None = None,
    ) -> State:
        values = {**self.values, **values}
        schema = {**self.schema, **(schema or {})}
        return State(
            schema=schema, values=values, context=self.context,
        )

    def consume(
        self,
        keys: Collection[str],
    ) -> State:
        return State(
            values={
                k: v for k, v in self.values.items() if k not in keys
            },
            schema={
                k: v for k, v in self.schema.items() if k not in keys
            },
            context=self.context,
        )

    def project(
        self, keys: Collection[str],
    ) -> tuple[State, dict[str, Any]]:
        """Split state into ``(state_minus_keys, projected_values)``.

        Used by ``_run_no_update`` on ``Map`` / ``Reduce`` /
        ``Conveyance`` to peel a node's declared outputs off the
        post-run state so a wrapping node can intercept them. The
        returned dict preserves only those entries of ``self.values``
        whose key is in ``keys``; ``state_minus_keys`` is what
        ``self.consume(keys)`` returns.
        """
        projected = {
            k: v for k, v in self.values.items() if k in keys
        }
        return self.consume(projected.keys()), projected

    def prepare_instruction_material(
        self,
        instruction: Instruction,
    ) -> Mapping[str, Any]:
        material = {
            name: self.values.get(name, value.default)
            for name, value
            in instruction.signature.parameters.items()
        }
        if instruction.prim.cfg.meta:
            material['__state__'] = self
        return material

    @cached_property
    def _available_dims_and_levels(self) -> tuple[
        tuple[str, tuple[str, ...], tuple[str, ...]], ...
    ]:
        # It's a cached property, so we need to make sure the return value is
        # immutable. We expose the data as dicts derived from the tuple
        # returned by this property.
        dims = {}
        for var, asgt in self.values.items():
            if isinstance(asgt, Batch):
                for dim in asgt.dims:
                    prov, levels = dims.get(dim, ((), ()))
                    prov = (*prov, var)
                    # The "canonical" levels of any dimension that's a
                    # variable are exactly the assignment, so we need to
                    # make sure the current dimension isn't a variable
                    # first.
                    if dim not in self.values:
                        # If the dimension is not a variable, we need to
                        # union any levels discovered so far with the levels
                        # of the current assignment.
                        levels = tuple(set(levels) | set(asgt.levels[dim]))
                    dims[dim] = prov, levels
            elif isinstance(asgt, list) or isinstance(asgt, tuple):
                # The variable itself is a valid dimension if it's a list or
                # tuple.
                prov, levels = dims.get(var, ((), ()))
                prov = (*prov, var)
                # In this case, the levels are exactly the elements of the
                # variable assignment. Repeated elements are explicitly
                # permitted and order is preserved to accommodate zip-type
                # mapping specs.
                levels = tuple(asgt)
                dims[var] = prov, levels
        return tuple((k, *v) for k, v in dims.items())

    @property
    def available_dims(self) -> Mapping[str, tuple[str, ...]]:
        return dict(
            (dim, prov)
            for dim, prov, _ in self._available_dims_and_levels
        )

    @property
    def available_levels(self) -> Mapping[str, tuple[str, ...]]:
        return dict(
            (dim, levels)
            for dim, _, levels in self._available_dims_and_levels
        )

    def slice(
        self,
        **dims,
    ) -> State:
        values = {}
        for k, v in self.values.items():
            if isinstance(v, Batch):
                values[k] = v.slice(**dims)
            elif k in dims:
                values[k] = dims[k]
            else:
                values[k] = v
        return State(
            schema=self.schema, values=values, context=self.context,
        )

    @staticmethod
    def weave(
        weave_type: WeaveType,
        *children,
    ) -> list[tuple]:
        match weave_type:
            case WeaveType.MINIMAL:
                return list(zip(*children))
            case WeaveType.STRICT:
                return list(zip(*children, strict=True))
            case WeaveType.MAXIMAL:
                ll = [len(e) for e in children]
                argmax = ll.index(max(ll))
                _children = [
                    cycle(children[i]) if i != argmax else children[i]
                    for i in range(len(children))
                ]
                return list(zip(*_children))

    def list_coords(
        self,
        map_spec: DimSpec | None = None,
        map_config: MapConfig = MapConfig(),
    ) -> tuple[tuple[str, ...], Iterator[tuple[Any, ...]]]:
        """Iterate the coordinate space spanned by ``map_spec``.

        Returns ``(state_dims, coords_iter)`` where ``state_dims`` is
        the ordered tuple of state-dimension names referenced by the
        spec (or by ``self.available_dims`` when ``map_spec`` is
        ``None``) and ``coords_iter`` yields one coordinate tuple per
        iteration point. Iteration semantics are determined by
        ``map_config.weave_type`` (within a map dim) and by the
        natural outer join across map dims plus the
        ``resolved_incomplete_state_handler`` policy (between map
        dims).
        """
        avail_dims = self.available_dims
        avail_levels = self.available_levels

        if map_spec is None:
            map_dim_names: Sequence[str] = tuple(avail_dims.keys())
            input_dims: Mapping[str, Sequence[str]] = avail_dims
        else:
            map_dim_names = tuple(map_spec.output_dims.keys())
            input_dims = map_spec.input_dims

        relations: list[TaggedRelation] = []
        all_dims_ordered: dict[str, None] = {}
        for map_dim in map_dim_names:
            sources = input_dims.get(map_dim, (map_dim,))
            rel = self._per_map_dim_relation(
                sources=sources,
                avail_levels=avail_levels,
                weave_type=map_config.weave_type,
            )
            cols, _ = rel
            for col in cols:
                all_dims_ordered.setdefault(col, None)
            relations.append(rel)

        if not relations:
            return (), iter([()])

        if len(relations) == 1:
            joined = relations[0]
        else:
            joined = join_batch_relations(relations)
        cols, rows_iter = apply_incomplete_handler(
            map_config.resolved_incomplete_state_handler,
            joined,
        )

        final_dims = tuple(d for d in all_dims_ordered if d in cols)
        if final_dims == cols:
            return final_dims, rows_iter
        idx = [cols.index(d) for d in final_dims]

        def _project() -> Iterator[tuple[Any, ...]]:
            for row in rows_iter:
                yield tuple(row[i] for i in idx)

        return final_dims, _project()

    def _per_map_dim_relation(
        self,
        sources: Sequence[str],
        avail_levels: Mapping[str, tuple[Any, ...]],
        weave_type: WeaveType,
    ) -> TaggedRelation:
        """Build the tagged relation contributed by one map dim.

        Each ``source`` (an instruction-side parameter name) is a key
        in ``self.values``. If its value is a ``Batch``, that batch's
        dims/coords are taken verbatim. Otherwise it is treated as a
        scalar list and lifted into a one-column relation. The
        per-source relations are then woven (parallel zip) per
        ``weave_type`` and concatenated column-wise. All emitted rows
        are tagged ``complete=True``; "completeness" only enters when
        relations from different map dims are joined.
        """
        per_source: list[Relation] = []
        for src in sources:
            value = self.values.get(src)
            if isinstance(value, Batch):
                per_source.append(
                    (value.dims, list(value.coords))
                )
            else:
                levels = avail_levels[src]
                # Validate hashability up-front: Map.over's
                # coords must be hashable because they become
                # dict keys later. The error message points
                # users at Batch.along / Batch.positional, the
                # canonical fixes when iterating non-hashable
                # payloads.
                for i, lvl in enumerate(levels):
                    try:
                        hash(lvl)
                    except TypeError:
                        raise TypeError(
                            f'Cannot iterate over Map dim '
                            f'{src!r}: its value at index {i} '
                            f'is of non-hashable type '
                            f'{type(lvl).__name__!s}. Map.over '
                            f'coords must be hashable. Use '
                            f'``Batch.along({src!r}, '
                            f'hashable_coords, values)`` to '
                            f'pair non-hashable per-iteration '
                            f'data with a hashable Map dim, or '
                            f'``Batch.positional({src!r}, '
                            f'values)`` to iterate by integer '
                            f'position.'
                        ) from None
                per_source.append(
                    ((src,), [(lvl,) for lvl in levels])
                )

        cols = sum((c for c, _ in per_source), ())
        rows_per_source = [r for _, r in per_source]
        woven = State.weave(weave_type, *rows_per_source)
        out_rows: list[TaggedRow] = [
            (True, sum(combo, ())) for combo in woven
        ]
        return cols, out_rows

    def cursor(
        self,
        map_spec: DimSpec | None = None,
        map_config: MapConfig = MapConfig(),
    ) -> Iterator[
        tuple[Mapping[str, Any], State]
    ]:
        dims, coords = self.list_coords(map_spec, map_config)
        for coord in coords:
            mapping = dict(zip(dims, coord))
            yield mapping, self.slice(**mapping)


class StateLens:
    """Typed accessor over ``State.values``.

    Provides attribute-style access to state keys. Subclass with
    type annotations to declare expected keys for IDE/type-checker
    support::

        class HyveLens(StateLens):
            plotter: Plotter
            camera: Camera

        lens = HyveLens(state)
        plotter = lens.plotter  # = state.values['plotter']

    The base class makes no structural demands — every state key is
    reachable. Subclasses' annotations are advisory; they are *not*
    enforced at construction time, since ``State`` keys are populated
    by primitives during a run and a lens is often instantiated over
    a partial state.
    """

    __slots__ = ('_state',)

    def __init__(self, state: State) -> None:
        object.__setattr__(self, '_state', state)

    @property
    def state(self) -> State:
        return self._state

    def __getattr__(self, name: str) -> Any:
        if name.startswith('_'):
            raise AttributeError(name)
        try:
            return self._state.values[name]
        except KeyError as e:
            raise AttributeError(
                f'{type(self).__name__!s} has no key {name!r}; '
                f'available: {sorted(self._state.values)}'
            ) from e

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(
            'StateLens is read-only; produce a new State via '
            '``state.update(...)`` instead.'
        )

    def __contains__(self, name: str) -> bool:
        return name in self._state.values

    def __repr__(self) -> str:
        keys = ', '.join(sorted(self._state.values))
        return f'{type(self).__name__}({keys})'


@dataclasses.dataclass(frozen=True)
class BatchLevels:
    batch: Batch

    def __getitem__(self, name: str) -> Any:
        return tuple(f for e in self.batch.list_coords(name) for f in e)


@dataclasses.dataclass(frozen=True)
class BatchMap:
    batch: Batch

    def __getitem__(self, names: Sequence[str] | str) -> Any:
        if isinstance(names, str):
            names = (names,)
        if len(names) < len(self.batch.dims):
            raise KeyError(
                "Specified dimensions do not span all batch coordinates"
            )
        return {
            tuple(coord[n] for n in names): val
            for coord, val in self.batch.iterate()
        }


@dataclasses.dataclass(frozen=True)
class Batch:
    dims: tuple[str, ...]
    coords: list[tuple[Any, ...]]
    values: list[Any]

    def iterate(self) -> Iterator[tuple[dict[str, Any], Any]]:
        for coord, val in zip(self.coords, self.values):
            yield dict(zip(self.dims, coord)), val

    def list_coords(
        self,
        *dim: Sequence[str],
    ) -> list[tuple[Any, ...]]:
        if not dim:
            return list(self.coords)
        else:
            if len(dim) == 1 and dim[0] not in self.dims:
                return []
            ixs = [self.dims.index(d) for d in dim]
            all = {
                tuple(coord[ix] for ix in ixs): None
                for coord in self.coords
            }
            return list(all.keys())

    @property
    def levels(self) -> BatchLevels:
        return BatchLevels(self)

    @property
    def map(self) -> BatchMap:
        return BatchMap(self)

    def query(self, **query) -> Iterator[tuple[dict[str, Any], Any]]:
        qdims = [k for k in query.keys() if k in self.dims]
        rdims = [k for k in self.dims if k not in qdims]
        for coord, val in self.iterate():
            key = {k: coord[k] for k in qdims}
            if all(key[k] == query[k] for k in qdims):
                rcoord = {k: coord[k] for k in rdims}
                yield rcoord, val

    def slice(self, **query: Any) -> 'Batch | Any | None':
        """Project the batch by fixing some dim coordinates.

        - Fully-indexed query (every dim of this batch appears in
          ``query``) and at least one match: returns the scalar
          value.
        - Fully-indexed query with no match: returns ``None``.
        - Partial query: returns a new ``Batch`` with the residual
          dims as its own dims (possibly empty if no rows matched).

        Query keys not in ``self.dims`` are ignored — this lets
        callers pass a coord-mapping spanning more dims than this
        batch carries (e.g., from a wrapping ``State.cursor``).
        """
        relevant = {k: v for k, v in query.items() if k in self.dims}
        residual_dims = tuple(
            d for d in self.dims if d not in relevant
        )
        matched = list(self.query(**relevant))
        if not residual_dims:
            if not matched:
                return None
            return matched[0][1]
        if not matched:
            return Batch(
                dims=residual_dims, coords=[], values=[],
            )
        coords = [
            tuple(rc[d] for d in residual_dims) for rc, _ in matched
        ]
        values = [val for _, val in matched]
        return Batch(
            dims=residual_dims, coords=coords, values=values,
        )

    def __contains__(self, key: tuple[Any, ...]) -> bool:
        return key in self.coords

    def __getitem__(self, key: tuple[Any, ...]) -> Any:
        if key not in self.coords:
            raise KeyError(key)
        return self.values[self.coords.index(key)]

    def __iter__(self) -> Iterator[tuple[dict[str, Any], Any]]:
        return self.iterate()

    def __len__(self) -> int:
        return len(self.coords)

    def __repr__(self) -> str:
        return f"Batch({', '.join(self.dims)})[{len(self)} levels]"

    # ------------------------------------------------------------------
    # Construction sugar
    # ------------------------------------------------------------------

    @classmethod
    def along(
        cls,
        dim: str,
        coords: Sequence[Any],
        values: Sequence[Any],
    ) -> 'Batch':
        """Build a single-dim Batch from explicit coords and values.

        The two sequences must be the same length. Each ``coords[i]``
        must be hashable (it becomes the iteration coord), but
        ``values[i]`` can be any object — including arrays, tensors,
        or other non-hashable payloads.

        This is the idiomatic way to pair non-hashable per-iteration
        data with a ``Map.over(dim)`` that iterates over hashable
        labels::

            views = ['lateral', 'medial', 'dorsal']
            pipe(
                view=views,
                rgba=Batch.along('view', views, [r0, r1, r2]),
            )

        The Map over ``view`` iterates over the strings; conveyant
        zips the ``rgba`` Batch on the matching coords, so each call
        to the inner instruction receives the paired ``rgba``.

        Parameters
        ----------
        dim : str
            Name of the dimension this Batch spans.
        coords : Sequence[Any]
            Hashable iteration coordinates, one per value.
        values : Sequence[Any]
            Per-iteration payloads. May be unhashable.

        Returns
        -------
        Batch
            A Batch with ``dims=(dim,)``, ``coords=[(c,) for c in
            coords]``, ``values=list(values)``.
        """
        coords_list = list(coords)
        values_list = list(values)
        if len(coords_list) != len(values_list):
            raise ValueError(
                f'Batch.along: coords and values must have the '
                f'same length; got {len(coords_list)} coords and '
                f'{len(values_list)} values.'
            )
        for i, c in enumerate(coords_list):
            try:
                hash(c)
            except TypeError:
                raise TypeError(
                    f'Batch.along: coord at index {i} is of type '
                    f'{type(c).__name__!s}, which is not hashable. '
                    f'Coords must be hashable so Map.over can pair '
                    f'them across iterations.'
                ) from None
        return cls(
            dims=(dim,),
            coords=[(c,) for c in coords_list],
            values=values_list,
        )

    @classmethod
    def positional(
        cls,
        dim: str,
        values: Sequence[Any],
    ) -> 'Batch':
        """Build a Batch keyed positionally on ``dim``.

        Equivalent to ``Batch.along(dim, range(len(values)), values)``.
        Use when the iteration is naturally indexed by integer
        position rather than a meaningful label::

            pipe(
                view_id=[0, 1, 2],
                rgba=Batch.positional('view_id', [r0, r1, r2]),
            )

        Map over ``view_id`` then iterates ``(0,), (1,), (2,)`` and
        sees the paired ``rgba`` values.
        """
        values_list = list(values)
        return cls(
            dims=(dim,),
            coords=[(i,) for i in range(len(values_list))],
            values=values_list,
        )


@dataclasses.dataclass(frozen=True)
class ArgumentSpec:
    values: Mapping[str, Any]
    prim_to_state_read: Mapping[str, str]
    prim_to_state_write: Mapping[str, str]
    config: ArgSpecConfig = dataclasses.field(
        default_factory=ArgSpecConfig,
    )

    @staticmethod
    def configure_material_inference(
        consumes: Collection[str] | None = None,
        protected: Collection[str] | None = None,
        composition_parameter_order: CompositionParameterOrder = (
            CompositionParameterOrder.LEFT_FIRST
        ),
    ) -> ArgSpecConfig:
        if consumes is None and protected is not None:
            handler = MaterialInferenceHandler.CONSUME
            protected_keys = protected
        elif protected is None and consumes is not None:
            handler = MaterialInferenceHandler.FORWARD
            protected_keys = consumes
        elif protected is None and consumes is None:
            handler = MaterialInferenceHandler.FORWARD
            protected_keys = frozenset()
        else:
            raise ValueError(
                "Cannot specify both ``consumes`` and ``protected``. "
                "To protect all keys except a specified subset, use"
                " ``consumes``. To protect a specified subset of keys,"
                " use ``protected``. By default, all keys in the signature"
                " are protected. Specify an empty collection to "
                " ``protected`` to consume all keys in the signature."
            )
        return ArgSpecConfig(
            handler=handler,
            protected_keys=protected_keys,
            composition_parameter_order=composition_parameter_order,
        )

    @classmethod
    def assign(
        cls,
        *,
        __consumes__: Collection[str] | None = None,
        __protected__: Collection[str] | None = None,
        __read_map__: Mapping[str, Any] | None = None,
        __write_map__: Mapping[str, Any] | None = None,
        __order__: CompositionParameterOrder = (
            CompositionParameterOrder.LEFT_FIRST
        ),
        **params,
    ) -> ArgumentSpec:
        config = cls.configure_material_inference(
            consumes=__consumes__,
            protected=__protected__,
            composition_parameter_order=__order__,
        )
        return cls(
            values=params,
            prim_to_state_read=__read_map__ or {},
            prim_to_state_write=__write_map__ or {},
            config=config,
        )

    def reassign(
        self,
        *,
        __consumes__: Collection[str] | None = None,
        __protected__: Collection[str] | None = None,
        __read_map__: Mapping[str, Any] | None = None,
        __write_map__: Mapping[str, Any] | None = None,
        __order__: CompositionParameterOrder = (
            CompositionParameterOrder.LEFT_FIRST
        ),
        **params,
    ) -> ArgumentSpec:
        params = {**self.values, **params}
        return self.assign(
            __consumes__=__consumes__,
            __protected__=__protected__,
            __read_map__=(
                __read_map__ or self.prim_to_state_read
            ),
            __write_map__=(
                __write_map__ or self.prim_to_state_write
            ),
            __order__=__order__,
            **params,
        )

    @property
    def composition_parameter_order(self) -> CompositionParameterOrder:
        return self.config.composition_parameter_order

    @property
    def handler(self) -> MaterialInferenceHandler:
        return self.config.handler

    @property
    def protected_keys(self) -> FrozenSet[str]:
        return self.config.protected_keys

    def bind_inputs(self, material: Mapping[str, Any]) -> Mapping[str, Any]:
        binding = {
            k: v
            for k, v in material.items()
            if k not in self.prim_to_state_read.values()
        }
        for prim_name, state_name in self.prim_to_state_read.items():
            binding[prim_name] = material.get(
                state_name,
                self.values.get(prim_name),
            )
        return {**self.values, **binding}

    def bind_outputs(self, material: Mapping[str, Any]) -> Mapping[str, Any]:
        return {
            self.prim_to_state_write.get(prim_name, prim_name): value
            for prim_name, value in material.items()
        }

    def transform_signature(
        self,
        signature: PrimitiveSignature,
    ) -> PrimitiveSignature:
        parameters, output_spec = {}, {}
        for name, param in signature.parameters.items():
            if name in self.values:
                param = param.replace(
                    default=self.values[name]
                )
            if name in self.prim_to_state_read:
                parameters[self.prim_to_state_read[name]] = param.replace(
                    name=self.prim_to_state_read[name]
                )
            else:
                parameters[name] = param
        for name, param in signature.output_schema.items():
            if name in self.prim_to_state_write:
                output_spec[self.prim_to_state_write[name]] = param
            else:
                output_spec[name] = param
        return PrimitiveSignature(
            signature=inspect.Signature(
                parameters.values(),
                return_annotation=signature.return_annotation,
            ),
            output_schema=output_spec,
        )

    def transform_dim_spec(self, dim_spec: DimSpec) -> DimSpec:
        """
        Transforms dim_spec based on binding maps.
        """
        new_inputs = {}
        for name, dims in dim_spec.inputs.dims.items():
            if name in self.prim_to_state_read:
                new_key = self.prim_to_state_read[name]
                new_inputs[new_key] = dims
            else:
                new_inputs[name] = dims

        new_outputs = {}
        for name, dims in dim_spec.outputs.dims.items():
            if name in self.prim_to_state_write:
                new_key = self.prim_to_state_write[name]
                new_outputs[new_key] = dims
            else:
                new_outputs[name] = dims

        return DimSpec(
            inputs=NamedDimensions(new_inputs),
            outputs=NamedDimensions(new_outputs),
        )

    def __repr__(self):
        static = [
            f'{k}={v}'
            for k, v in self.values.items()
        ]
        dynamic = [
            f'{k} <- state.{v}'
            for k, v in self.prim_to_state_read.items()
        ]
        return ', '.join(
            [
                *static,
                *dynamic,
            ]
        )


@dataclasses.dataclass(frozen=True)
class Instruction:
    prim: Primitive
    argspec: ArgumentSpec = dataclasses.field(
        default_factory=ArgumentSpec.assign,
    )
    # Optional backlink to the Scope this Instruction was bound
    # under. Populated by ``Scope.bind`` (and only by it); for
    # Instructions constructed via ``Primitive.bind`` directly,
    # remains None. Downstream tooling — most importantly the
    # Phase 6 overlay-stacking auto-pass in hyve-core — uses this
    # to recover the originating namespace + layer index without
    # heuristic prefix-matching. Pure data; conveyant itself never
    # reads this field.
    #
    # TODO(docs): the conveyant docs build should describe this
    # field (and link to hyve's OVERLAY_DESIGN.md §4 / §6 Q-OVL-1
    # for the rationale).
    scope: Optional["Scope"] = None

    @cached_property
    def signature(self) -> PrimitiveSignature:
        return self.argspec.transform_signature(
            signature=self.prim.signature,
        )

    @cached_property
    def dim_spec(self) -> DimSpec:
        return self.argspec.transform_dim_spec(
            dim_spec=self.prim.dim_spec,
        )

    @cached_property
    def consumes(self) -> FrozenSet[str]:
        arguments = frozenset(self.signature.parameters.keys())
        match self.argspec.handler:
            case MaterialInferenceHandler.FORWARD:
                return arguments.intersection(self.argspec.protected_keys)
            case MaterialInferenceHandler.CONSUME:
                return arguments.difference(self.argspec.protected_keys)

    @cached_property
    def protected(self) -> FrozenSet[str]:
        arguments = frozenset(self.signature.parameters.keys())
        match self.argspec.handler:
            case MaterialInferenceHandler.FORWARD:
                return arguments.difference(self.argspec.protected_keys)
            case MaterialInferenceHandler.CONSUME:
                return arguments.intersection(self.argspec.protected_keys)

    @property
    def composition_parameter_order(self) -> CompositionParameterOrder:
        return self.argspec.composition_parameter_order

    @property
    def purity(self) -> PrimitivePurity:
        return self.prim.purity

    def _run_no_update(
        self, state: State,
    ) -> tuple[State, Mapping[str, Any]]:
        """Run on ``state`` and return ``(post_consume_state, out)``.

        If any read parameter resolves to a ``Batch`` whose dims
        aren't declared by this instruction's ``dim_spec.inputs``,
        auto-broadcast: iterate the union of those residual dims,
        slice the batch params per-coord, call the primitive once
        per coord, and assemble a ``Batch`` per output key. This
        is what lets a scalar-shaped instruction sit downstream of
        a ``Map`` whose iteration dims it doesn't itself declare.
        """
        material = state.prepare_instruction_material(self)
        material['__interpreter__'] = state.interpreter
        residuals = self._residual_batch_dims(material)
        if not residuals:
            state = state.consume(self.consumes)
            return state, self(**material)
        return self._auto_broadcast(state, material, residuals)

    def _residual_batch_dims(
        self, material: Mapping[str, Any],
    ) -> dict[str, tuple[str, ...]]:
        declared = self.dim_spec.inputs.dims

        def _decl_set(name: str) -> set[str]:
            v = declared.get(name, ())
            if isinstance(v, str):
                return {v} if v else set()
            return set(v)

        residuals: dict[str, tuple[str, ...]] = {}
        for name, value in material.items():
            if not isinstance(value, Batch):
                continue
            decl = _decl_set(name)
            res = tuple(d for d in value.dims if d not in decl)
            if res:
                residuals[name] = res
        return residuals

    def _auto_broadcast(
        self,
        state: State,
        material: Mapping[str, Any],
        residuals: Mapping[str, tuple[str, ...]],
    ) -> tuple[State, Mapping[str, Any]]:
        all_residual_dims: dict[str, None] = {}
        for dims in residuals.values():
            for d in dims:
                all_residual_dims.setdefault(d, None)
        suggest = ', '.join(repr(d) for d in all_residual_dims)
        warnings.warn(
            (
                f"Instruction '{self.prim.name}' implicitly "
                f'broadcast over residual Batch dim(s) '
                f'{tuple(all_residual_dims)} carried by '
                f'param(s) {tuple(residuals)}. The result is '
                f'correct, but the orchestration engine cannot '
                f'see this iteration: lift-out and other '
                f'optimisations will not apply. Wrap this '
                f'instruction in '
                f'``Map.over({suggest})`` '
                f'to make the iteration explicit.'
            ),
            ImplicitBroadcastWarning,
            stacklevel=3,
        )
        relations: list[TaggedRelation] = []
        for name in residuals:
            batch = material[name]
            relations.append(
                (batch.dims, [(True, c) for c in batch.coords])
            )
        joined = (
            relations[0]
            if len(relations) == 1
            else join_batch_relations(relations)
        )
        cols, rows_iter = apply_incomplete_handler(
            ResolvedIncompleteStateHandler.SKIP, joined,
        )
        out_per_key: dict[str, dict[tuple[Any, ...], Any]] = {
            k: {} for k in self.signature.output_schema
        }
        for row in rows_iter:
            coord_map = dict(zip(cols, row))
            sliced: dict[str, Any] = {}
            for name, value in material.items():
                if isinstance(value, Batch):
                    slice_q = {
                        d: coord_map[d] for d in value.dims
                    }
                    sliced[name] = value.slice(**slice_q)
                else:
                    sliced[name] = value
            out = self(**sliced)
            coord_tuple = tuple(coord_map[d] for d in cols)
            for k, v in out.items():
                out_per_key[k][coord_tuple] = v
        update = {
            k: Batch(
                dims=cols,
                coords=list(out_per_key[k].keys()),
                values=list(out_per_key[k].values()),
            )
            for k in out_per_key
        }
        state = state.consume(self.consumes)
        return state, update

    def run(self, state: State) -> State:
        state, out = self._run_no_update(state)
        return state.update(
            out,
            schema=self.signature.output_schema,
        )

    def __repr__(self) -> str:
        return f'{self.prim.name}({self.argspec})'

    def __call__(self, **params) -> Mapping[str, Any]:
        params = self.argspec.bind_inputs(params)
        out = self.argspec.bind_outputs(self.prim(**params))
        return self._wrap_fresh_dims(out)

    def _wrap_fresh_dims(
        self, out: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        """Wrap list/tuple outputs declared on a fresh dim.

        If ``self.dim_spec.outputs[k]`` declares a dim that is not
        present in the inputs (``fresh_output_dims``), the
        primitive's contract is to return a flat sequence whose
        elements correspond to the fresh dim's coordinates. This
        method auto-wraps such sequences into a ``Batch``. Already-
        wrapped Batches are returned untouched. Outputs whose
        declared dims contain *no* fresh component are also passed
        through.
        """
        fresh = self.dim_spec.fresh_output_dims
        if not fresh:
            return out
        output_dim_map = self.dim_spec.outputs.dims
        wrapped: dict[str, Any] = {}
        for k, v in out.items():
            decl = output_dim_map.get(k, ())
            decl_t: tuple[str, ...] = (
                (decl,) if isinstance(decl, str) and decl
                else tuple(decl) if isinstance(decl, tuple)
                else ()
            )
            has_fresh = any(d in fresh for d in decl_t)
            if (
                has_fresh
                and not isinstance(v, Batch)
                and isinstance(v, (list, tuple))
                and len(decl_t) == 1
            ):
                wrapped[k] = Batch(
                    dims=decl_t,
                    coords=[(i,) for i in range(len(v))],
                    values=list(v),
                )
            else:
                wrapped[k] = v
        return wrapped


MapBackend = Callable[['Map', 'State'], 'State']


@dataclasses.dataclass(frozen=True)
class Map:
    instruction: InstructionProtocol
    spec: DimSpec
    cfg: MapConfig = dataclasses.field(
        default_factory=MapConfig,
    )
    # Interpreter-dispatch table: alternative ``run`` backends keyed by
    # interpreter name. Each entry has signature
    # ``Callable[[Map, State], State]``. Lets a JAX backend swap
    # the Python loop for ``vmap``, or lets a ``pydra`` backend
    # emit a single ``MapNode``. Empty by default — falls through
    # to lift-out + Python iteration.
    dispatch: Mapping[str, MapBackend] = dataclasses.field(
        default_factory=dict,
    )

    @classmethod
    def over(cls, *dims, **dim_map) -> callable:
        input_spec = NamedDimensions.spec(
            **{e: e for e in dims},
            **dim_map,
        )
        all_dims = tuple(input_spec.unique)

        def _map(instruction: InstructionProtocol) -> Map:
            output_vars = tuple(instruction.signature.output_schema.keys())
            output_spec = NamedDimensions(
                dims={k: all_dims for k in output_vars}
            )
            return cls(
                instruction=instruction,
                spec=DimSpec(
                    inputs=input_spec,
                    outputs=output_spec,
                ),
            )

        return _map

    @classmethod
    def each_over(cls, *dims, **dim_map) -> callable:
        """Wrap multiple instructions in ``Map.over(*dims)`` at once.

        Sugar for the common pattern where every instruction in
        a section of a plotdef iterates over the same dims::

            plotdef(
                *Map.each_over("hemi")(
                    surf_from_archive(surf),
                    surf_scalars_from_freesurfer(curv),
                    apply_cmap(curv),
                    render_prim.bind(),
                ),
            )

        is equivalent to::

            plotdef(
                Map.over("hemi")(surf_from_archive(surf)),
                Map.over("hemi")(surf_scalars_from_freesurfer(curv)),
                Map.over("hemi")(apply_cmap(curv)),
                Map.over("hemi")(render_prim.bind()),
            )

        Returns a ``tuple`` of ``Map``-wrapped instructions in
        the same order as the input. Spread into the plotdef
        with ``*``.
        """
        single = cls.over(*dims, **dim_map)

        def _wrap(*instructions: InstructionProtocol) -> tuple:
            return tuple(single(inst) for inst in instructions)

        return _wrap

    @cached_property
    def _raw_signature(self) -> PrimitiveSignature:
        return _raw_signature_of(self.instruction)

    @cached_property
    def signature(self) -> PrimitiveSignature:
        return _annotate_with_dim_spec(
            self._raw_signature, self.dim_spec,
        )

    @property
    def __signature__(self) -> inspect.Signature:
        return self.signature.signature

    @property
    def __dim_spec__(self) -> DimSpec:
        return self.dim_spec

    @cached_property
    def dim_spec(self) -> DimSpec:
        """Structural embedding of the inner instruction's spec.

        ``Map`` is *not* sequential composition — its own spec is
        the outer iteration, and the inner instruction runs once
        per outer coordinate. Use ``embed_dims`` to combine.
        """
        return embed_dims(self.spec, self.instruction.dim_spec)

    @property
    def consumes(self) -> set[str]:
        return self.instruction.consumes

    @property
    def composition_parameter_order(self) -> CompositionParameterOrder:
        return self.instruction.composition_parameter_order

    @property
    def purity(self) -> PrimitivePurity:
        return self.instruction.purity

    def configure(self, **params) -> Map:
        cfg = MapConfig(**params)
        return dataclasses.replace(self, cfg=cfg)

    def with_dispatch(
        self, key: str, backend: MapBackend,
    ) -> Map:
        """Register an interpreter backend and return a copy.

        See ``DEFAULT_INTERPRETER`` for the wider seam contract.
        """
        return dataclasses.replace(
            self, dispatch={**self.dispatch, key: backend},
        )

    @cached_property
    def _lifted(self) -> 'InstructionProtocol':
        """Cached lift-out rewrite.

        Returns ``self`` when no rewrite applies (inner isn't a
        Conveyance, or purity blocks the lift). Otherwise returns a
        ``Conveyance`` whose steps each iterate their minimal outer
        sub-spec — see ``lift_out``. Caching ensures the static
        analysis (and any ``LiftBlockedWarning``) fires once per
        Map instance, not once per ``run`` call.
        """
        return lift_out(self)

    def _outer_dims_for(self, k: str) -> tuple[str, ...]:
        """State-side parameter names spanning output ``k``.

        Resolved via ``self.spec``'s output dim declaration, or ``()``
        if ``k`` isn't declared (e.g., an inner-only output that the
        Map didn't pre-register).
        """
        if k not in self.spec.outputs.dims:
            return ()
        return self.spec.infer_spanning_params(k)

    def assemble_outputs(
        self,
        per_coord: Iterable[
            tuple[Mapping[str, Any], Mapping[str, Any]]
        ],
    ) -> dict[str, Batch]:
        """Collect per-coord ``(coord_mapping, outputs)`` into Batches.

        Public hook for interpreter ``dispatch`` backends that want
        to plug in an alternative iteration strategy without
        reimplementing the output-assembly boilerplate. Each output
        key is keyed by the Map's outer dims for that key (resolved
        via ``self.spec``) plus any residual dims carried by Batches
        the inner returned (auto-broadcast / inner-Map outputs).
        """
        out_per_key: dict[str, dict[tuple[Any, ...], Any]] = {
            k: {} for k in self.signature.output_schema
        }
        out_dim_per_key: dict[str, tuple[str, ...]] = {}
        for coords_mapping, out in per_coord:
            for k, v in out.items():
                outer = self._outer_dims_for(k)
                if isinstance(v, Batch):
                    extra = tuple(
                        d for d in v.dims if d not in outer
                    )
                    full = outer + extra
                    out_dim_per_key.setdefault(k, full)
                    for inner_coord, inner_val in zip(
                        v.coords, v.values,
                    ):
                        inner_map = dict(zip(v.dims, inner_coord))
                        full_coord = tuple(
                            coords_mapping[d]
                            if d in coords_mapping
                            else inner_map[d]
                            for d in full
                        )
                        out_per_key[k][full_coord] = inner_val
                else:
                    out_dim_per_key.setdefault(k, outer)
                    full_coord = tuple(
                        coords_mapping[d] for d in outer
                    )
                    out_per_key[k][full_coord] = v
        return {
            k: Batch(
                dims=out_dim_per_key.get(
                    k, self._outer_dims_for(k),
                ),
                coords=list(out_per_key[k].keys()),
                values=list(out_per_key[k].values()),
            )
            for k in out_per_key
        }

    def finalize_state(
        self, state: State, update: Mapping[str, Any],
    ) -> State:
        """Consume the inner's read keys and merge ``update``.

        Public hook for ``dispatch`` backends. The default ``run``
        ends with this; backends that produce ``update`` directly
        (e.g., ``jax.vmap`` returning whole arrays) call this rather
        than rebuild the consume-and-update tail by hand.
        """
        return state.consume(self.instruction.consumes).update(
            update, schema=self.signature.output_schema,
        )

    def default_run(self, state: State) -> State:
        """The default Python iteration body of ``run``.

        Backends that want to override only the iteration strategy
        (concurrency, multiprocessing) can call this to fall back
        to the vanilla runtime. Distinct from ``run`` itself, which
        consults ``self.dispatch`` and the lift-out rewrite first.
        """
        per_coord: list[
            tuple[Mapping[str, Any], Mapping[str, Any]]
        ] = []
        for coords_mapping, slc in state.cursor(
            map_spec=self.spec, map_config=self.cfg,
        ):
            _, out = self.instruction._run_no_update(slc)
            per_coord.append((coords_mapping, out))
        update = self.assemble_outputs(per_coord)
        return self.finalize_state(state, update)

    def run(self, state: State) -> State:
        """Iterate ``self.spec`` over ``state``; collect a Batch.

        Resolution order:

        1. ``self.dispatch[state.interpreter]`` — if registered, it
           takes the full ``(self, state) -> state`` contract.
           Backends opting into lift-out call ``lift_out(self).run``
           themselves; the dispatch hook deliberately bypasses lift
           so JAX-vmap and pydra-MapNode see the unlifted shape.
        2. ``self._lifted`` — if lift-out applies, dispatch through
           the lifted Conveyance so each step iterates only its
           minimal outer sub-spec.
        3. ``self.default_run`` — the standard Python loop body.

        For each outer coordinate, the default body runs the inner
        instruction on the sliced state. ``Batch`` returns are
        flattened into the outer accumulator with combined
        coordinates; scalars key by the outer coord alone.
        """
        backend = self.dispatch.get(state.interpreter)
        if backend is not None:
            return backend(self, state)
        if self._lifted is not self:
            return self._lifted.run(state)
        return self.default_run(state)

    def _run_no_update(
        self, state: State,
    ) -> tuple[State, Mapping[str, Any]]:
        """Run and return ``(state_minus_outputs, outputs)``.

        Mirrors ``Conveyance._run_no_update`` so that a wrapping
        node (``Reduce``, another ``Map``, ...) can intercept the
        Map's output Batches before they land in state. Routes
        through ``self.run`` so dispatch and lift-out semantics
        apply uniformly.
        """
        return self.run(state).project(self.signature.output_schema)


Reducer = Callable[[Sequence[Any]], Any]
ReduceBackend = Callable[['Reduce', 'State'], 'State']
ConveyanceBackend = Callable[['Conveyance', 'State'], 'State']


@dataclasses.dataclass(frozen=True)
class Reduce:
    """Collapse named dims off an inner instruction's outputs.

    ``Reduce`` is the structural counterpart of ``Map``: where Map
    *fans out* a scalar primitive across an iteration dim, Reduce
    *fans in* — the inner runs once, and Reduce groups its
    per-coord output values along the dim(s) declared in ``spec``,
    applying ``reducer`` to each group.

    Why a first-class node when one could write a reducer-shaped
    primitive (``inputs={x: 'i'}, outputs={y: ()}``)? Three reasons:

    1. ``dim_spec`` declares which dim is collapsed in the algebra,
       so lift-out and other engine analyses can reason about it.
    2. The runtime handles partial reductions on multi-dim Batches
       (group by retained coords) — a hand-rolled primitive would
       have to reimplement that.
    3. ``reducer`` is just ``Sequence[T] -> R``; no Primitive
       wrapping or Batch unpacking inside user code.

    Parameters
    ----------
    inner : InstructionProtocol
        Produces the Batch(es) to reduce.
    spec : DimSpec
        ``spec.inputs[k]`` declares the dims to collapse for output
        key ``k``. ``spec.outputs`` is informational; ``dim_spec`` is
        derived via ``collapse_dims``. Output keys not in
        ``spec.inputs`` are passed through unchanged.
    reducer : Reducer | Mapping[str, Reducer]
        A single callable applied to every output's gathered
        values, or a per-output mapping. ``Sequence[T] -> R``.
    cfg : ReduceConfig
        Reserved for future tuning. Defaults to ``ReduceConfig()``.
    """

    inner: InstructionProtocol
    spec: DimSpec
    reducer: Reducer | Mapping[str, Reducer]
    cfg: ReduceConfig = dataclasses.field(
        default_factory=ReduceConfig,
    )
    # Interpreter-dispatch table: alternative ``run`` backends keyed by
    # interpreter name. Each entry has signature
    # ``Callable[[Reduce, State], State]``. Lets a JAX backend swap
    # the per-group Python loop for a fused reduction kernel.
    dispatch: Mapping[str, 'ReduceBackend'] = dataclasses.field(
        default_factory=dict,
    )

    @classmethod
    def over(
        cls,
        *dims: str,
        reducer: Reducer | Mapping[str, Reducer],
    ) -> Callable[['InstructionProtocol'], 'Reduce']:
        """Sugar: collapse ``dims`` on every output of ``inner``.

        Mirrors ``Map.over`` — usage::

            r = Reduce.over('subject', reducer=mean)(inner)

        is equivalent to constructing a ``Reduce`` whose ``spec``
        declares those dims as collapsed for every output of
        ``inner.signature.output_schema``.
        """

        def _reduce(
            instruction: 'InstructionProtocol',
        ) -> 'Reduce':
            output_vars = tuple(
                instruction.signature.output_schema.keys()
            )
            collapse_per_out = (
                dims[0] if len(dims) == 1 else tuple(dims)
            )
            spec = DimSpec(
                inputs=NamedDimensions(
                    dims={k: collapse_per_out for k in output_vars}
                ),
                outputs=NamedDimensions(
                    dims={k: () for k in output_vars},
                ),
            )
            return cls(
                inner=instruction, spec=spec, reducer=reducer,
            )

        return _reduce

    @cached_property
    def _raw_signature(self) -> PrimitiveSignature:
        return _raw_signature_of(self.inner)

    @cached_property
    def signature(self) -> PrimitiveSignature:
        # The reduced output is rank-reduced (or scalar), so we
        # *do not* wrap with ``Sequence[T]`` — the public schema
        # remains the inner's output type. Inputs may still be
        # dim-bearing relative to the residual ``dim_spec``.
        return _annotate_with_dim_spec(
            self._raw_signature, self.dim_spec,
        )

    @property
    def __signature__(self) -> inspect.Signature:
        return self.signature.signature

    @property
    def __dim_spec__(self) -> DimSpec:
        return self.dim_spec

    @cached_property
    def dim_spec(self) -> DimSpec:
        return collapse_dims(self.inner.dim_spec, self.spec)

    @property
    def consumes(self) -> set[str]:
        return self.inner.consumes

    @property
    def composition_parameter_order(self) -> CompositionParameterOrder:
        return self.inner.composition_parameter_order

    @property
    def purity(self) -> PrimitivePurity:
        return self.inner.purity

    def configure(self, **params) -> 'Reduce':
        cfg = ReduceConfig(**params)
        return dataclasses.replace(self, cfg=cfg)

    def with_dispatch(
        self, key: str, backend: 'ReduceBackend',
    ) -> 'Reduce':
        """Register an interpreter backend and return a copy.

        See ``DEFAULT_INTERPRETER`` for the wider seam contract.
        """
        return dataclasses.replace(
            self, dispatch={**self.dispatch, key: backend},
        )

    def _reducer_for(self, key: str) -> Reducer:
        if isinstance(self.reducer, Mapping):
            try:
                return self.reducer[key]
            except KeyError as e:
                raise KeyError(
                    f"No reducer registered for output key {key!r}; "
                    f"available: {sorted(self.reducer)}"
                ) from e
        return self.reducer

    def _collapsed_for(self, key: str) -> tuple[str, ...]:
        v = self.spec.inputs.dims.get(key, ())
        if isinstance(v, str):
            return (v,) if v else ()
        return tuple(v)

    def _reduce_one(
        self, value: Any, collapse: tuple[str, ...], key: str,
    ) -> Any:
        if not collapse:
            return value
        if not isinstance(value, Batch):
            # Nothing to collapse over; reducer not applicable.
            return value
        applicable = tuple(d for d in collapse if d in value.dims)
        if not applicable:
            return value
        retained = tuple(
            d for d in value.dims if d not in applicable
        )
        reducer = self._reducer_for(key)
        if not retained:
            return reducer(list(value.values))
        retained_idx = [
            value.dims.index(d) for d in retained
        ]
        groups: dict[tuple[Any, ...], list[Any]] = {}
        for coord, val in zip(value.coords, value.values):
            gkey = tuple(coord[i] for i in retained_idx)
            groups.setdefault(gkey, []).append(val)
        new_coords = list(groups.keys())
        new_values = [reducer(g) for g in groups.values()]
        return Batch(
            dims=retained,
            coords=new_coords,
            values=new_values,
        )

    def reduce_outputs(
        self, outputs: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Apply the reducer to each output, returning reduced values.

        Public hook for interpreter ``dispatch`` backends that
        handle the inner's iteration themselves but want the
        standard reducer-application semantics. Returns a dict
        suitable for ``state.update`` or further composition.
        """
        return {
            k: self._reduce_one(v, self._collapsed_for(k), k)
            for k, v in outputs.items()
        }

    def default_run(self, state: State) -> State:
        """The default body of ``run``: inner ``+`` per-key reduction.

        Backends that want to override only the reduction kernel
        (e.g., a JAX fused reduction) call this to fall back to the
        vanilla runtime.
        """
        state, outputs = self.inner._run_no_update(state)
        reduced = self.reduce_outputs(outputs)
        return state.update(
            reduced, schema=self.signature.output_schema,
        )

    def run(self, state: State) -> State:
        """Reduce the inner's outputs along ``self.spec``-declared dims.

        Resolution order:

        1. ``self.dispatch[state.interpreter]`` — if registered, the
           full ``(self, state) -> state`` contract is handed off.
        2. ``self.default_run`` — run the inner via
           ``inner._run_no_update``, apply ``reduce_outputs``, merge
           back into state.
        """
        backend = self.dispatch.get(state.interpreter)
        if backend is not None:
            return backend(self, state)
        return self.default_run(state)

    def _run_no_update(
        self, state: State,
    ) -> tuple[State, Mapping[str, Any]]:
        """Run and return ``(state_minus_outputs, reduced_outputs)``.

        Routes through ``self.run`` so ``dispatch`` semantics apply
        uniformly. The default path computes reduced outputs without
        touching state; the dispatch path produces a full state and
        we project the output keys back out.
        """
        backend = self.dispatch.get(state.interpreter)
        if backend is not None:
            return backend(self, state).project(
                self.signature.output_schema,
            )
        state, outputs = self.inner._run_no_update(state)
        return state, self.reduce_outputs(outputs)

    def __repr__(self) -> str:
        return f'Reduce({_node_label(self.inner)})'


def compose_signature(
    lhs: PrimitiveSignature,
    rhs: PrimitiveSignature,
    consumed: Collection[str],
    order: CompositionParameterOrder = CompositionParameterOrder.LEFT_FIRST,
) -> PrimitiveSignature:
    lhs_requires = lhs.parameters
    lhs_provides = lhs.output_schema
    rhs_requires = rhs.parameters
    rhs_provides = rhs.output_schema

    occluded = set(lhs_provides).intersection(rhs_requires)
    match order:
        case CompositionParameterOrder.LEFT_FIRST:
            merged_requires = {
                **lhs_requires,
                **rhs_requires,
            }
        case CompositionParameterOrder.RIGHT_FIRST:
            merged_requires = {
                **rhs_requires,
                **lhs_requires,
            }

    requires = {
        k: v for k, v in merged_requires.items() if k not in occluded
    }
    provides = {
        **{k: v for k, v in lhs_provides.items() if k not in consumed},
        **rhs_provides,
    }
    return PrimitiveSignature(
        signature=inspect.Signature(
            parameters=requires.values(),
            return_annotation=tuple(provides.values()),
        ),
        output_schema=provides,
    )


def compose_dims(
    lhs: DimSpec,
    rhs: DimSpec,
    consumed: Collection[str],
    order: CompositionParameterOrder = (
        CompositionParameterOrder.LEFT_FIRST
    ),
) -> DimSpec:
    """Sequentially compose two dimension specs.

    Models ``rhs`` running after ``lhs``: ``rhs`` inputs satisfied
    by ``lhs`` outputs disappear from the composed input set. Shared
    input keys must agree by *set* of dim names (order is
    presentational); mismatched names raise.
    """
    lhs_provides = lhs.outputs.dims
    rhs_requires = rhs.inputs.dims

    shared_keys = set(lhs_provides).intersection(rhs_requires)
    for key in shared_keys:
        lp = lhs_provides[key]
        rr = rhs_requires[key]
        lp_set = {lp} if isinstance(lp, str) else set(lp)
        rr_set = {rr} if isinstance(rr, str) else set(rr)
        if lp_set != rr_set:
            raise ValueError(
                f"Dimension mismatch for '{key}': "
                f'Left provides {lp}, Right requires {rr}'
            )

    new_inputs = {**lhs.inputs.dims}
    for k, v in rhs_requires.items():
        if k in lhs_provides:
            continue
        if k in new_inputs:
            d1 = new_inputs[k]
            d2 = v
            t1 = (d1,) if isinstance(d1, str) else d1
            t2 = (d2,) if isinstance(d2, str) else d2
            merged = list(t1)
            for dim in t2:
                if dim not in merged:
                    merged.append(dim)
            new_inputs[k] = (
                merged[0] if len(merged) == 1 else tuple(merged)
            )
        else:
            new_inputs[k] = v

    new_outputs = {
        k: v
        for k, v in lhs.outputs.dims.items()
        if k not in consumed
    }
    new_outputs.update(rhs.outputs.dims)

    return DimSpec(
        inputs=NamedDimensions(new_inputs),
        outputs=NamedDimensions(new_outputs),
    )


def _node_label(inst: 'InstructionProtocol') -> str:
    """Human-readable label for an ``InstructionProtocol`` node.

    Walks the structural shapes the substrate exposes:
    ``Instruction`` carries a ``prim.name``; ``Map`` and ``Reduce``
    each wrap an inner that gets labelled recursively;
    ``Conveyance`` reports its ``name`` (or a generic placeholder).
    """
    if isinstance(inst, Instruction):
        return f'Instruction({inst.prim.name})'
    if isinstance(inst, Map):
        return f'Map({_node_label(inst.instruction)})'
    if isinstance(inst, Reduce):
        return f'Reduce({_node_label(inst.inner)})'
    if isinstance(inst, Conveyance):
        return inst.name or '<Conveyance>'
    return type(inst).__name__


def _instruction_doc(inst: 'InstructionProtocol') -> str | None:
    """Best-effort docstring for an ``InstructionProtocol`` node."""
    if isinstance(inst, Instruction):
        return inst.prim.fn.__doc__
    if isinstance(inst, Map):
        return _instruction_doc(inst.instruction)
    if isinstance(inst, Reduce):
        return _instruction_doc(inst.inner)
    if isinstance(inst, Conveyance):
        return inst.composed_doc() or None
    return None


def _effective_reads(inst: 'InstructionProtocol') -> list[str]:
    """State keys this node would read, preserving duplicates.

    For an ``Instruction``, walks the wrapped primitive's
    parameter list and applies its read-map so that two prim
    parameters reading the *same* state key produce two entries
    (e.g. ``a -> 'sum', b -> 'sum'`` reports ``['sum', 'sum']``).
    The public signature collapses these into one parameter slot
    because the external caller passes one value, but the summary
    surface should show every read for diagnostic purposes.

    For wrapping nodes (``Map``, ``Reduce``), recurses into the
    inner. For a ``Conveyance`` step, falls back to the composed
    signature parameters — duplicate-tracking across composition
    isn't well-defined, and a reader who needs that detail can
    call ``summary()`` on the nested conveyance directly.
    """
    if isinstance(inst, Instruction):
        rmap = inst.argspec.prim_to_state_read
        return [
            rmap.get(p, p)
            for p in inst.prim.signature.parameters
        ]
    if isinstance(inst, Map):
        return _effective_reads(inst.instruction)
    if isinstance(inst, Reduce):
        return _effective_reads(inst.inner)
    return list(_raw_signature_of(inst).parameters.keys())


def _raw_signature_of(inst: 'InstructionProtocol') -> PrimitiveSignature:
    """Return the un-annotated signature for composition.

    ``Map`` and ``Conveyance`` expose a public ``signature`` whose
    dim-bearing parameters are wrapped in ``Sequence[T]``. When
    composing those signatures we need the *underlying* form, so we
    don't double-wrap. Plain ``Instruction``/``Primitive`` don't
    annotate, so their ``signature`` is already raw.
    """
    raw = getattr(inst, '_raw_signature', None)
    if raw is not None:
        return raw
    return inst.signature


def _annotate_with_dim_spec(
    sig: PrimitiveSignature, dim_spec: DimSpec,
) -> PrimitiveSignature:
    """Wrap dim-bearing parameter annotations with ``Sequence[T]``.

    For each parameter ``p`` whose ``dim_spec.inputs[p]`` is a
    non-empty dim tuple, replace its annotation with
    ``Sequence[T]`` (preserving the underlying type ``T``). Output
    schema and return annotation are left unchanged. Used by
    ``Map.signature`` and ``Conveyance.signature`` to advertise
    iterability to callers and IDE tooling.
    """
    decl = dim_spec.inputs.dims
    new_params: list[inspect.Parameter] = []
    changed = False
    for name, param in sig.parameters.items():
        d = decl.get(name, ())
        d_t: tuple[str, ...] = (
            (d,) if isinstance(d, str) and d
            else tuple(d) if isinstance(d, tuple)
            else ()
        )
        if not d_t:
            new_params.append(param)
            continue
        annot = param.annotation
        if annot is inspect.Parameter.empty:
            new_annot: Any = Sequence
        else:
            new_annot = Sequence[annot]
        new_params.append(param.replace(annotation=new_annot))
        changed = True
    if not changed:
        return sig
    return PrimitiveSignature(
        signature=inspect.Signature(
            parameters=new_params,
            return_annotation=sig.signature.return_annotation,
        ),
        output_schema=sig.output_schema,
    )


def embed_dims(outer: DimSpec, inner: DimSpec) -> DimSpec:
    """Structurally embed ``inner`` inside ``outer``.

    Used by ``Map``: ``inner`` runs once per outer coordinate. The
    resulting input/output dim tuples concatenate the outer's dims
    in front of the inner's, with order preserved and duplicates
    removed (delegation: a dim shared between outer and inner
    appears once and the runtime hands the residual ``Batch`` to
    the inner). Keys present on only one side pass through verbatim.
    """

    def _merge(
        outer_v: str | tuple[str, ...] | None,
        inner_v: str | tuple[str, ...] | None,
    ) -> str | tuple[str, ...]:
        outer_t = (
            _as_dim_tuple(outer_v) if outer_v is not None else ()
        )
        inner_t = (
            _as_dim_tuple(inner_v) if inner_v is not None else ()
        )
        merged: list[str] = list(outer_t)
        for d in inner_t:
            if d not in merged:
                merged.append(d)
        return _normalize_dim_tuple(tuple(merged))

    def _merge_keys(
        outer_map: Mapping[str, str | tuple[str, ...]],
        inner_map: Mapping[str, str | tuple[str, ...]],
    ) -> dict[str, str | tuple[str, ...]]:
        ordered_keys: dict[str, None] = {}
        for k in outer_map:
            ordered_keys.setdefault(k, None)
        for k in inner_map:
            ordered_keys.setdefault(k, None)
        return {
            k: _merge(outer_map.get(k), inner_map.get(k))
            for k in ordered_keys
        }

    new_inputs = _merge_keys(outer.inputs.dims, inner.inputs.dims)
    new_outputs = _merge_keys(outer.outputs.dims, inner.outputs.dims)

    return DimSpec(
        inputs=NamedDimensions(new_inputs),
        outputs=NamedDimensions(new_outputs),
    )


def collapse_dims(inner: DimSpec, spec: DimSpec) -> DimSpec:
    """Remove ``spec``-declared dims from ``inner``'s outputs.

    Dual to ``embed_dims``: where embed concatenates the outer's
    iteration dims onto the inner's outputs, ``collapse_dims``
    *strips* dims off the inner's outputs to model a reduction.

    ``spec.inputs[k]`` is the tuple of dim names being collapsed for
    output key ``k``; the resulting ``DimSpec.outputs[k]`` is
    whatever remains of ``inner.outputs[k]`` after those dims are
    dropped. Inputs are passed through unchanged — Reduce gates the
    inner's outputs, not its inputs.

    Output keys not declared in ``spec.inputs`` are left untouched.
    Dims declared in ``spec.inputs[k]`` that are not present in
    ``inner.outputs[k]`` are silently ignored (no-op for that key).
    """
    new_outputs: dict[str, str | tuple[str, ...]] = {}
    for k, dims in inner.outputs.dims.items():
        collapse_t = _as_dim_tuple(spec.inputs.dims.get(k, ()))
        dims_t = _as_dim_tuple(dims)
        residual = tuple(d for d in dims_t if d not in collapse_t)
        new_outputs[k] = _normalize_dim_tuple(residual)
    return DimSpec(
        inputs=inner.inputs,
        outputs=NamedDimensions(new_outputs),
    )


@dataclasses.dataclass(frozen=True)
class Conveyance:
    instructions: list[InstructionProtocol]
    returns: Sequence[str] | None = None
    name: str | None = None
    # Interpreter-dispatch table: alternative ``run`` backends keyed by
    # interpreter name. Each entry has signature
    # ``Callable[[Conveyance, State], State]``. Used to record
    # graph traces, dispatch to a workflow runner, etc.
    dispatch: Mapping[str, 'ConveyanceBackend'] = dataclasses.field(
        default_factory=dict,
    )

    def __post_init__(self) -> None:
        # Splice composed docstring onto the instance so introspection
        # (`obj.__doc__`) reflects the pipeline's content. The class-
        # level `__doc__` is unaffected.
        composed = self.composed_doc()
        if composed:
            object.__setattr__(self, '__doc__', composed)

    def with_resolved_types(
        self,
        handler: 'TypeResolutionHandler | None' = None,
        *,
        initial_state_types: 'Optional[Mapping[str, type]]' = None,
    ) -> 'Conveyance':
        """Return a copy with cross-instruction inputs auto-resolved.

        See :func:`conveyant.semantic.resolve_semantic_types` for
        the resolution rules and handler semantics. The default
        handler is ``TypeResolutionHandler.RAISE`` — strict.

        Instructions whose inputs lack :class:`SemanticType`
        annotations pass through unchanged; the resolver is a
        no-op for plain-typed primitives.
        """
        from .semantic import (
            TypeResolutionHandler as _TRH,
            resolve_semantic_types,
        )
        if handler is None:
            handler = _TRH.RAISE
        new_instructions = resolve_semantic_types(
            self.instructions,
            handler=handler,
            initial_state_types=initial_state_types,
        )
        return dataclasses.replace(
            self, instructions=list(new_instructions),
        )

    @property
    def __signature__(self) -> inspect.Signature:
        return self.signature.signature

    @property
    def __dim_spec__(self) -> DimSpec:
        return self.dim_spec

    @cached_property
    def _raw_signature(self) -> PrimitiveSignature:
        sig = _raw_signature_of(self.instructions[0])
        for instruction in self.instructions[1:]:
            sig = compose_signature(
                lhs=sig,
                rhs=_raw_signature_of(instruction),
                consumed=instruction.consumes,
                order=instruction.composition_parameter_order,
            )
        if self.returns is not None:
            output_schema = {
                k: v
                for k, v in sig.output_schema.items()
                if k in self.returns
            }
            sig = dataclasses.replace(
                sig, output_schema=output_schema,
            )
        return sig

    @cached_property
    def signature(self) -> PrimitiveSignature:
        return _annotate_with_dim_spec(
            self._raw_signature, self.dim_spec,
        )

    @cached_property
    def dim_spec(self) -> DimSpec:
        if not self.instructions:
            return DimSpec.empty()

        d_spec = self.instructions[0].dim_spec
        for instruction in self.instructions[1:]:
            d_spec = compose_dims(
                lhs=d_spec,
                rhs=instruction.dim_spec,
                consumed=instruction.consumes,
                order=instruction.composition_parameter_order,
            )
        # TODO: Handle self.returns filtering for dims?
        # If we hide return values, we technically hide their dimensions too?
        # For now, let's leave them visible in dim_spec for debugging,
        # or filter them if desired. Logic suggests filtering.
        if self.returns is not None:
             output_dims = {
                k: v
                for k, v in d_spec.outputs.dims.items()
                if k in self.returns
            }
             d_spec = dataclasses.replace(
                 d_spec,
                 outputs=NamedDimensions(output_dims)
             )
        return d_spec

    @property
    def parameters(self) -> Mapping[str, inspect.Parameter]:
        return self.signature.parameters

    @property
    def output_schema(self) -> Mapping[str, Any]:
        return self.signature.output_schema

    @cached_property
    def consumes(self) -> FrozenSet[str]:
        """Union of all sub-instructions' consumed keys.

        Used by a wrapping ``Map`` to drop the intermediate state
        keys that this conveyance pulled out of state during a
        single iteration.
        """
        consumed: set[str] = set()
        for inst in self.instructions:
            consumed.update(inst.consumes)
        return frozenset(consumed)

    @property
    def composition_parameter_order(
        self,
    ) -> CompositionParameterOrder:
        if not self.instructions:
            return CompositionParameterOrder.LEFT_FIRST
        return self.instructions[0].composition_parameter_order

    @property
    def purity(self) -> PrimitivePurity:
        """Least-strict purity across contained instructions.

        ``Conveyance`` is at least as mutable as its weakest step,
        so the conveyance's effective purity is the least-strict of
        any sub-instruction (``MUTATING > REF > STRICT``).
        """
        order = (
            PrimitivePurity.STRICT,
            PrimitivePurity.REF,
            PrimitivePurity.MUTATING,
        )
        worst = PrimitivePurity.STRICT
        for inst in self.instructions:
            p = inst.purity
            if order.index(p) > order.index(worst):
                worst = p
        return worst

    def with_dispatch(
        self, key: str, backend: 'ConveyanceBackend',
    ) -> 'Conveyance':
        """Register an interpreter backend and return a copy.

        See ``DEFAULT_INTERPRETER`` for the wider seam contract.
        """
        return dataclasses.replace(
            self, dispatch={**self.dispatch, key: backend},
        )

    def default_run(self, state: State) -> State:
        """Sequential composition over ``self.instructions``.

        Backends that want to override only orchestration semantics
        (e.g., recording a trace, scheduling on a remote worker)
        can call this to fall back to the vanilla runtime.
        """
        for instruction in self.instructions:
            state = instruction.run(state)
        return state

    def run(self, state: State) -> State:
        """Run each instruction in sequence.

        Resolution order:

        1. ``self.dispatch[state.interpreter]`` — if registered, the
           full ``(self, state) -> state`` contract is handed off.
        2. ``self.default_run`` — sequential Python composition.
        """
        backend = self.dispatch.get(state.interpreter)
        if backend is not None:
            return backend(self, state)
        return self.default_run(state)

    def _run_no_update(
        self, state: State,
    ) -> tuple[State, Mapping[str, Any]]:
        # Project the conveyance's declared outputs off the post-run
        # state so a wrapping Map can batch them into a new state.
        return self.run(state).project(self.output_schema)

    def __call__(self, **params) -> Mapping[str, Any]:
        state = State(
            schema={
                k: v.annotation
                for k, v in self.signature.parameters.items()
            },
            values=params,
        )
        state = self.run(state)
        if self.returns is None:
            return state.values
        returns = {
            k: v
            for k, v in state.values.items()
            if k in self.returns
        }
        return returns

    def with_pre(
        self,
        *pre: 'InstructionProtocol',
        returns: Sequence[str] | None = _UNSET,
    ) -> 'Conveyance':
        """Return a new Conveyance with ``pre`` prepended.

        Sugar over ``Conveyance([*pre, *self.instructions], ...)``.
        ``name`` is preserved. ``returns`` is preserved unless
        explicitly overridden — pass ``returns=None`` to expose
        every state key, or a tuple/list to filter. Replaces the
        legacy ``splice_on(f, occlusion=...)`` use case.
        """
        new_returns = (
            self.returns if returns is _UNSET else returns
        )
        return Conveyance(
            instructions=[*pre, *self.instructions],
            returns=new_returns,
            name=self.name,
        )

    def with_post(
        self,
        *post: 'InstructionProtocol',
        returns: Sequence[str] | None = _UNSET,
    ) -> 'Conveyance':
        """Return a new Conveyance with ``post`` appended.

        Sugar over ``Conveyance([*self.instructions, *post], ...)``.
        ``name`` is preserved. ``returns`` is preserved unless
        explicitly overridden — postfix transformations frequently
        introduce new outputs that the caller wants to expose, so
        pass ``returns=('new_key',)`` (or ``None`` for no filter)
        to redirect the public surface.
        """
        new_returns = (
            self.returns if returns is _UNSET else returns
        )
        return Conveyance(
            instructions=[*self.instructions, *post],
            returns=new_returns,
            name=self.name,
        )

    def composed_doc(self) -> str:
        """Compose docstrings from each step into one document.

        Walks the instruction tree, harvests each primitive's
        ``fn.__doc__``, and returns a numbered summary suitable for
        a generated ``Conveyance.__doc__``. Steps without a docstring
        are skipped silently.
        """
        parts: list[str] = []
        if self.name:
            parts.append(f'Conveyance: {self.name}')
        for i, inst in enumerate(self.instructions):
            doc = _instruction_doc(inst)
            if doc:
                parts.append(f'Step {i}: {doc.strip()}')
        if self.returns is not None:
            parts.append(f'Returns: {", ".join(self.returns)}')
        return '\n\n'.join(parts)

    def summary(self) -> str:
        """Render the pipeline as a tabular diagnostic.

        For each step, prints the index, a short label, the
        effective state-key reads (with duplicates preserved when
        multiple prim parameters bind to the same state key), the
        output schema keys, the consumed state keys, and the dim
        spec. Nested ``Conveyance`` steps render only their label
        and composed surface — call ``summary()`` on the nested
        conveyance directly to see its per-step breakdown.
        """
        rows: list[tuple[str, str, str, str, str, str]] = [
            ('idx', 'step', 'reads', 'writes', 'consumes', 'dims'),
        ]
        for i, inst in enumerate(self.instructions):
            sig = _raw_signature_of(inst)
            reads = ', '.join(_effective_reads(inst)) or '-'
            writes = ', '.join(sig.output_schema.keys()) or '-'
            consumed = ', '.join(sorted(inst.consumes)) or '-'
            dims = repr(inst.dim_spec)
            rows.append((
                str(i),
                _node_label(inst),
                reads,
                writes,
                consumed,
                dims,
            ))
        widths = [
            max(len(r[c]) for r in rows) for c in range(len(rows[0]))
        ]
        header = self.name or '<Conveyance>'
        if self.returns is not None:
            header = f'{header} -> ({", ".join(self.returns)})'
        sep = '  '
        lines: list[str] = [header]
        for i, row in enumerate(rows):
            lines.append(
                sep.join(c.ljust(w) for c, w in zip(row, widths))
            )
            if i == 0:
                lines.append(
                    sep.join('-' * w for w in widths)
                )
        return '\n'.join(lines)


def _outer_dim_dependencies(
    steps: Sequence['InstructionProtocol'],
    outer_keys: FrozenSet[str],
) -> list[FrozenSet[str]]:
    """Per-step set of outer state-keys this step transitively reads.

    For each step ``S`` in ``steps``:
      - direct deps = ``S``'s read-set ∩ ``outer_keys``,
      - transitive deps = union over earlier producers' deps for any
        non-iterated state key ``S`` reads.

    Returns a list aligned with ``steps``: ``deps[i]`` is the set of
    outer keys ``steps[i]`` depends on. Used by ``lift_out`` to
    decide each step's minimal iteration sub-spec.
    """
    producer: dict[str, int] = {}
    deps: list[FrozenSet[str]] = []
    for i, step in enumerate(steps):
        reads = frozenset(_raw_signature_of(step).parameters)
        d: set[str] = set()
        for k in reads:
            if k in outer_keys:
                d.add(k)
            elif k in producer:
                d |= deps[producer[k]]
        deps.append(frozenset(d))
        for w in _raw_signature_of(step).output_schema:
            producer[w] = i
    return deps


def _restrict_map_spec(
    spec: DimSpec,
    keep_keys: FrozenSet[str],
    output_keys: tuple[str, ...],
) -> DimSpec:
    """Build a sub-spec of ``spec`` retaining only ``keep_keys``.

    The resulting spec iterates a subset of the original outer keys
    and re-declares each output in ``output_keys`` over the
    surviving dim names (in the order they first appeared in the
    original spec).
    """
    new_inputs = {
        k: v
        for k, v in spec.inputs.dims.items()
        if k in keep_keys
    }
    surviving: list[str] = []
    for v in new_inputs.values():
        for d in _as_dim_tuple(v):
            if d not in surviving:
                surviving.append(d)
    # Keep output dims as a tuple to match the conventions
    # ``Map.over`` produces — ``infer_spanning_params`` and
    # downstream consumers iterate this as a sequence of dim names.
    out_dims = tuple(surviving)
    new_outputs = {k: out_dims for k in output_keys}
    return DimSpec(
        inputs=NamedDimensions(new_inputs),
        outputs=NamedDimensions(new_outputs),
    )


def _first_non_strict_step(
    steps: Sequence['InstructionProtocol'],
) -> tuple[int, 'InstructionProtocol'] | None:
    """First non-STRICT step (with its index), or ``None``."""
    for i, step in enumerate(steps):
        if step.purity is not PrimitivePurity.STRICT:
            return i, step
    return None


def lift_out(map_node: 'Map') -> 'InstructionProtocol':
    """Rewrite ``Map(D)(Conveyance(steps))`` for minimal iteration.

    Static dim-dependency analysis (``_outer_dim_dependencies``)
    computes, for each inner step, the subset of ``D`` that step
    actually reads — directly or transitively through an earlier
    step's outputs. Each step is then re-wrapped in a ``Map`` over
    only that subset (or left bare when the subset is empty), so
    no step runs more times than its data dependencies require.

    Returns ``map_node`` unchanged when:
      - the inner is not a ``Conveyance`` (nothing to lift);
      - any inner step has ``purity != STRICT`` (lift is unsafe in
        the presence of mutation — emits ``LiftBlockedWarning``).

    The transformation is algebraic: the result is observably
    equivalent to the original ``map_node.run`` modulo the call
    count along each dim. ``returns`` and ``name`` of the inner
    Conveyance are preserved.
    """
    inner = map_node.instruction
    if not isinstance(inner, Conveyance):
        return map_node
    blocker = _first_non_strict_step(inner.instructions)
    if blocker is not None:
        idx, step = blocker
        warnings.warn(
            (
                f'Lift-out blocked by step {idx} '
                f'({_node_label(step)}) with purity '
                f'{step.purity.value!r}; the wrapping Map will '
                f'iterate the full inner conveyance per outer '
                f'coord. Mark the step ``STRICT`` if it does not '
                f'mutate its inputs to enable lift-out.'
            ),
            LiftBlockedWarning,
            stacklevel=3,
        )
        return map_node

    outer_keys = frozenset(map_node.spec.inputs.dims)
    deps = _outer_dim_dependencies(
        inner.instructions, outer_keys,
    )
    if all(d == outer_keys for d in deps):
        # No step is strictly less dependent than the full outer;
        # lifting would produce the same call count. Leaving as-is
        # keeps the runtime path shorter.
        return map_node

    new_steps: list['InstructionProtocol'] = []
    for step, d in zip(inner.instructions, deps):
        if not d:
            new_steps.append(step)
            continue
        output_keys = tuple(
            _raw_signature_of(step).output_schema.keys()
        )
        partial_spec = _restrict_map_spec(
            map_node.spec, d, output_keys,
        )
        new_steps.append(
            Map(
                instruction=step,
                spec=partial_spec,
                cfg=map_node.cfg,
            )
        )
    return Conveyance(
        instructions=new_steps,
        returns=inner.returns,
        name=inner.name,
    )


# ---------------------------------------------------------------------------
# Scope value object — namespacing for primitive parameters
# ---------------------------------------------------------------------------
#
# A Scope is an immutable value object that renames a primitive's
# input and output state-keys via a deterministic prefix. It
# replaces the older idiom of hard-coding kwarg prefixes inside
# primitive bodies — instead of a primitive referring to
# ``surf_scalars_cmap`` directly, the primitive declares a
# parameter ``cmap`` and the *caller* binds it under a
# ``Scope(name='surf_scalars')`` value that supplies the prefix
# at composition time.
#
# The base class here carries only the mechanism: ``name``,
# ``protected``, and the rename/bind helpers. Domain-specific
# fields (presentation defaults, overlay layer indices, family
# tags) live on downstream subclasses — ``hyve_core``'s
# ``LayeredScope`` is the canonical example. Conveyant itself
# never introspects subclass fields; the overlay auto-pass etc.
# read them via ``getattr(..., 'layer', None)`` duck-typing.


# A small set of internal-purpose parameter names that scope
# binding never renames. These are reserved by conveyant for
# ArgumentSpec configuration.
_SCOPE_RESERVED_PARAMS: frozenset[str] = frozenset({
    "__interpreter__",
})


@dataclasses.dataclass(frozen=True)
class Scope:
    """A namespace for primitive parameters.

    Binding a primitive under a scope renames its parameters in
    the conveyance's caller-facing surface — both inputs
    (``__read_map__``) and outputs (``__write_map__``) gain the
    scope's prefix.

    Parameters
    ----------
    name : str
        The scope name. Used as the kwarg prefix; ``cmap`` under
        ``Scope(name='parcellation')`` becomes
        ``parcellation_cmap``.
    protected : tuple[str, ...]
        Primitive parameter names that should *not* be renamed.
        Useful when a primitive takes a globally-shared input
        (e.g. a template name) that the caller provides once,
        not per-scope.

    Notes
    -----
    Scopes are frozen and hashable, so the same scope value can
    be reused across many primitives. Downstream libraries that
    need additional fields (presentation defaults, overlay layer
    indices, …) should subclass ``Scope`` rather than carrying
    that state inside the base — see ``hyve_core.scope.LayeredScope``.
    """

    name: str
    protected: tuple = ()

    def prefix(self, param: str) -> str:
        """Return the state-key name for ``param`` under this scope.

        Reserved internal names (``__interpreter__`` and the
        scope's own ``protected`` list) pass through unchanged.
        """
        if param in _SCOPE_RESERVED_PARAMS:
            return param
        if param in self.protected:
            return param
        return f"{self.name}_{param}"

    def output_prefix(self, output_key: str) -> str:
        """Return the state-key name for an output key.

        Defaults to the same convention as ``prefix``. Override
        by subclassing or by passing an explicit ``write_map``
        to ``bind``.
        """
        return self.prefix(output_key)

    def bind(
        self,
        prim: Primitive,
        *,
        __read_map__: Optional[Mapping[str, str]] = None,
        __write_map__: Optional[Mapping[str, str]] = None,
        __consumes__: Optional[Iterable[str]] = None,
        __protected__: Optional[Iterable[str]] = None,
        **values: Any,
    ) -> Instruction:
        """Bind ``prim`` under this scope, returning an Instruction.

        Builds an ``ArgumentSpec.__read_map__`` that renames each
        primitive parameter via ``self.prefix``, and an
        ``__write_map__`` that renames each output via
        ``self.output_prefix``. Per-call ``__read_map__`` /
        ``__write_map__`` entries override the scope-derived names.

        The bind-control kwargs use the same dunder convention as
        :meth:`Primitive.bind` — ``__read_map__``,
        ``__write_map__``, ``__consumes__``, ``__protected__`` —
        so they never collide with primitive parameter names
        that happen to be called ``read_map`` / ``write_map`` /
        etc. ``**values`` flow through as primitive-arg defaults
        regardless of name.

        Parameters
        ----------
        prim : Primitive
            The primitive to bind.
        __read_map__ : Mapping[str, str], optional
            Per-call overrides for the input read map.
        __write_map__ : Mapping[str, str], optional
            Per-call overrides for the output write map.
        __consumes__ : Iterable[str], optional
            Forwarded to ``Primitive.bind``.
        __protected__ : Iterable[str], optional
            Forwarded to ``Primitive.bind``.
        **values
            Per-call bound values for primitive parameters.
            Forwarded to ``Primitive.bind``.

        Returns
        -------
        Instruction
            The bound, scope-renamed instruction.
        """
        read = self._scope_read_map(prim, __read_map__ or {})
        write = self._scope_write_map(prim, __write_map__ or {})
        bind_kwargs: dict = {
            "__read_map__": read,
            "__write_map__": write,
        }
        if __consumes__ is not None:
            bind_kwargs["__consumes__"] = tuple(__consumes__)
        if __protected__ is not None:
            bind_kwargs["__protected__"] = tuple(__protected__)
        bind_kwargs.update(values)
        instruction = prim.bind(**bind_kwargs)
        # Backlink: record the originating Scope so downstream
        # tooling (e.g. hyve's overlay-stacking auto-pass) can
        # recover the namespace + layer index without resorting
        # to heuristic prefix matching. See ``Instruction.scope``.
        return dataclasses.replace(instruction, scope=self)

    def _scope_read_map(
        self, prim: Primitive, overrides: Mapping[str, str],
    ) -> Mapping[str, str]:
        """Build the input read map for ``prim`` under this scope."""
        names = list(prim.signature.parameters.keys())
        out: dict = {}
        for param in names:
            if param in overrides:
                out[param] = overrides[param]
            elif param in self.protected or param in _SCOPE_RESERVED_PARAMS:
                continue
            else:
                out[param] = self.prefix(param)
        for k, v in overrides.items():
            out.setdefault(k, v)
        return out

    def _scope_write_map(
        self, prim: Primitive, overrides: Mapping[str, str],
    ) -> Mapping[str, str]:
        """Build the output write map for ``prim`` under this scope."""
        out_keys = list(prim.signature.output_schema.keys())
        out: dict = {}
        for key in out_keys:
            if key in overrides:
                out[key] = overrides[key]
            elif key in self.protected or key in _SCOPE_RESERVED_PARAMS:
                continue
            else:
                out[key] = self.output_prefix(key)
        for k, v in overrides.items():
            out.setdefault(k, v)
        return out

    def with_protected(self, *params: str) -> "Scope":
        """Return a copy of this scope with extra protected params.

        Extends (does not replace) the existing ``protected`` tuple.
        Returns the same subclass as ``self`` — subclasses inherit
        this method unchanged.
        """
        combined = tuple(dict.fromkeys(self.protected + tuple(params)))
        return dataclasses.replace(self, protected=combined)


def bind_under(
    prim: Primitive,
    scope: Scope,
    **kwargs: Any,
) -> Instruction:
    """Functional alias for :meth:`Scope.bind`.

    Equivalent to ``scope.bind(prim, **kwargs)`` — provided so
    that scope binding reads naturally in a chain-style
    pipeline definition.
    """
    return scope.bind(prim, **kwargs)
