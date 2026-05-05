from __future__ import annotations

import dataclasses
import inspect
import warnings
from collections import Counter
from enum import Enum
from functools import cached_property, reduce
from itertools import cycle
from typing import (
    Any,
    Callable,
    Collection,
    FrozenSet,
    Iterator,
    List,
    Mapping,
    Protocol,
    Sequence,
    Tuple,
    Type,
    get_args,
    get_origin,
)


class UnusedParameterHandler(Enum):
    RAISE: str = "raise"
    IGNORE: str = "ignore"
    FORWARD: str = "forward"


class TypeCollisionHandler(Enum):
    USER_SPEC: str = "user_spec"
    ORIG_ANNOT: str = "orig_annot"


class VariadicKWHandler(Enum):
    AS_MAPPING: str = "as_mapping"
    AS_VARIADIC: str = "as_variadic"


class IndeterminateOutputSpecHandler(Enum):
    RAISE: str = "raise"
    FALLBACK: str = "fallback"


class MaterialInferenceHandler(Enum):
    CONSUME: str = "consume"
    FORWARD: str = "forward"


class CompositionParameterOrder(Enum):
    LEFT_FIRST: str = "left_first"
    RIGHT_FIRST: str = "right_first"


class WeaveType(Enum):
    MAXIMAL: str = "maximal"
    MINIMAL: str = "minimal"
    STRICT: str = "strict"


class ResolvedIncompleteStateHandler(Enum):
    RAISE: str = "raise"
    SKIP: str = "skip"
    TRY_DEFAULT: str = "try_default"


class IncompleteStateSentinel:
    pass


class IncompleteStateError(Exception):
    pass


class FallbackToDefault:
    pass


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
        for dim_name in output_dims.keys():
            # TODO: Perhaps there are some cases where we should allow de novo
            #       creation of dimensions? In most cases I can think of, this
            #       should create separate output arguments rather than a new
            #       dimension, but perhaps for cases like running many
            #       simulations without any particular order, it might be
            #       useful to allow de novo creation of dimensions.
            #
            #       Another more immediately relevant case might be pagination
            #       of results (e.g., in hyve figures), where we might want to
            #       create a new dimension for each page of results.
            assert dim_name in input_dims, (
                f"Output dimension {dim_name} is not present in input "
                "dimensions"
            )
        dims = {}
        for dim_name, dim_prov in input_dims.items():
            dims[dim_name] = dim_prov + output_dims.get(dim_name, tuple())
        object.__setattr__(self, "dims", dims)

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
        dim_names = self.outputs.dims[var]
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

    def __post_init__(
        self,
        output_spec: Sequence[str] | Mapping[str, Type] | None,
    ):
        name = self.fn.__name__

        signature = inspect.signature(self.fn)
        raw_annot = signature.return_annotation
        annot_types = self.normalise_annot_types(raw_annot, name=name)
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
    ) -> Tuple[Type] | None:
        if annot is inspect.Signature.empty:
            return None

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

    def __call__(self, **params):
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
        # bound_params = self.signature.bind(**valid_params).apply_defaults()
        out = self.fn(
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


@dataclasses.dataclass
class _DimRefsEphemeral:
    """
    Mutable, ephemeral dimension references.

    Used only in the context of resolving the cover graph.
    """
    lookup: dict[str, str]

    @classmethod
    def reflexive(cls, keys: Iterable[str]) -> _DimRefsEphemeral:
        return cls({k: k for k in keys})

    def update(self, key: str, value: str):
        self.lookup[key] = value

    def resolve(self, key: str) -> str:
        return self.lookup[key]


@dataclasses.dataclass(frozen=True)
class State:
    schema: Mapping[str, Type]
    values: Mapping[str, Any]

    @classmethod
    def empty(cls) -> State:
        return cls(schema={}, values={})

    def update(
        self,
        values: Mapping[str, Any],
        schema: Mapping[str, Type] | None = None,
    ) -> State:
        values = {**self.values, **values}
        schema = {**self.schema, **(schema or {})}
        return State(schema=schema, values=values)

    def consume(
        self,
        keys: Collection[str],
    ) -> State:
        return State(
            values={k: v for k, v in self.values.items() if k not in keys},
            schema={k: v for k, v in self.schema.items() if k not in keys},
        )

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
        return State(schema=self.schema, values=values)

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

    @staticmethod
    def value_outer_iter(
        values: Tuple[List[Any]],
        acc: Tuple[Any] = (),
    ) -> Iterator[Tuple[Any, ...]]:
        if not values:
            yield acc
        else:
            for v in values[0]:
                yield from State.value_outer_iter(
                    values[1:],
                    (*acc, *v),
                )

    @staticmethod
    def flatten_structure(
        structure: tuple[tuple[Any, ...] | Any, ...],
    ) -> Callable[
        [tuple[tuple[Any, ...] | Any, ...]],
        tuple[Any, ...]
    ]:
        def _flatten_helper(
            values: tuple[tuple[Any, ...] | Any, ...],
        ) -> Iterator[Any]:
            for s, v in zip(structure, values):
                if isinstance(s, tuple):
                    yield from v
                else:
                    yield v

        def _flatten(
            values: tuple[tuple[Any, ...] | Any, ...],
        ) -> tuple[Any, ...]:
            return tuple(_flatten_helper(values))

        return _flatten

    @staticmethod
    def init_cover_graph(
        var_coords: dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]],
    ) -> dict[str, tuple[tuple[str, set[str]], ...]]:
        cover_graph = {}
        for src in var_coords:
            shared_dims = [
                (
                    dst,
                    set(var_coords[src][0]).intersection(
                        var_coords[dst][0]
                    )
                )
                for dst in var_coords if dst != src
            ]
            cover_graph[src] = tuple(
                (dst, dims)
                for dst, dims in shared_dims
                if dims
            )
        return cover_graph

    @staticmethod
    def natural_outer_join(
        rel_1: tuple[tuple[str, ...], list[tuple[Any, ...]]],
        rel_2: tuple[tuple[str, ...], list[tuple[Any, ...]]],
    ) -> tuple[tuple[str, ...], list[tuple[Any, ...]]]:
        attrs_1, levels_1 = rel_1
        attrs_2, levels_2 = rel_2

        common_attrs = sorted(list(set(attrs_1).intersection(attrs_2)))
        attrs_unique_1 = [e for e in attrs_1 if e not in common_attrs]
        attrs_unique_2 = [e for e in attrs_2 if e not in common_attrs]
        attrs = tuple(common_attrs + attrs_unique_1 + attrs_unique_2)

        idx_common_1 = [attrs_1.index(e) for e in common_attrs]
        idx_common_2 = [attrs_2.index(e) for e in common_attrs]
        idx_unique_1 = [attrs_1.index(e) for e in attrs_unique_1]
        idx_unique_2 = [attrs_2.index(e) for e in attrs_unique_2]

        rel_2_hash = {}
        for record in levels_2:
            key = tuple(record[i] for i in idx_common_2)
            val = tuple(record[i] for i in idx_unique_2)
            rel_2_hash[key] = rel_2_hash.get(key, []) + [val]

        levels = []
        covered_by_rel_1 = set()
        for record in levels_1:
            key = tuple(record[i] for i in idx_common_1)
            val1 = tuple(record[i] for i in idx_unique_1)
            if key in rel_2_hash:
                covered_by_rel_1.add(key)
                for val2 in rel_2_hash[key]:
                    levels.append(key + val1 + val2)
            else:
                levels.append(
                    key + val1 + tuple(
                        IncompleteStateSentinel() for _ in attrs_unique_2
                    )
                )

        for key, vals in rel_2_hash.items():
            if key not in covered_by_rel_1:
                for val in vals:
                    levels.append(key + tuple(
                        IncompleteStateSentinel() for _ in attrs_unique_1
                    ) + val)

        return attrs, levels

    @staticmethod
    def select_dims(
        select: Sequence[str],
        dims: Sequence[str],
        levels: Sequence[Sequence[Any]],
    ) -> list[tuple[Any, ...]]:
        # if set(select).intersection(dims) == set(dims):
        #     return levels
        indices = [dims.index(e) for e in select if e in dims]
        return [tuple(l[i] for i in indices) for l in levels]

    @staticmethod
    def resolve_cover_target(
        check: tuple[tuple[str, set[str]], ...],
        coords: dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]],
        fallback_coords: dict[
            str, tuple[tuple[str, ...], list[tuple[Any, ...]]]
        ],
    ) -> tuple[
        dict[str, bool],
        tuple[tuple[str, ...], list[tuple[Any, ...]]],
        tuple[tuple[str, ...], list[tuple[Any, ...]]],
    ]:
        merge = {dim: dim in coords for (dim, _) in check}
        full_target = reduce(
            State.natural_outer_join,
            [
                coords.get(dim, fallback_coords[dim])
                for (dim, _) in check
            ]
        )
        columns = tuple({
            s: None for (_, select) in check for s in select
        })
        selected_target = (
            columns,
            State.select_dims(
                columns,
                *full_target,
            ),
        )
        return merge, full_target, selected_target

    @staticmethod
    def handle_incomplete_levels(
        handler: ResolvedIncompleteStateHandler,
        max_levels: Sequence[Any],
        cover_levels: Sequence[Any],
        target_levels: Sequence[Any],
    ) -> list[tuple[Any, ...]]:
        match handler:
            case ResolvedIncompleteStateHandler.RAISE:
                raise IncompleteStateError("Incomplete state")
            case ResolvedIncompleteStateHandler.TRY_DEFAULT:
                levels = [
                    tuple(
                        FallbackToDefault
                        if isinstance(val, IncompleteStateSentinel)
                        else val
                        for val in level
                    )
                    for level in max_levels
                ]
            case ResolvedIncompleteStateHandler.SKIP:
                covered_levels = set(cover_levels).intersection(
                    target_levels,
                )
                levels = [
                    all for all, select in zip(
                        max_levels,
                        cover_levels,
                    ) if (
                        select in covered_levels
                        and not any(
                            isinstance(val, IncompleteStateSentinel)
                            for val in all
                        )
                    )
                ]
        return levels

    @staticmethod
    def resolve_merge(
        merge: dict[str, bool],
        coords: dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]],
        dim_refs: _DimRefsEphemeral,
        dim_name: str,
    ):
        # Note: Bookkeeping handled via side effects.
        # Because of the natural join, we no longer need to separately
        # track the dimensions we merge.
        for dim, to_merge in merge.items():
            if to_merge:
                del coords[dim]
                dim_refs.update(dim, dim_name)

    @staticmethod
    def resolve_cover(
        cover_target: tuple[tuple[str, ...], list[tuple[Any, ...]]],
        cover: tuple[tuple[str, ...], list[tuple[Any, ...]]],
        handler: ResolvedIncompleteStateHandler,
        merge: dict[str, bool],
        dim_name: str,
        dim_refs: _DimRefsEphemeral,
        coords: dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]],
        full_cover_target: tuple[
            tuple[str, ...], list[tuple[Any, ...]]
        ] | None = None,
    ) -> tuple[tuple[str, ...], list[tuple[Any, ...]]]:
        cover_dims, cover_levels = cover
        target_dims, target_levels = cover_target
        if not any(merge.values()):
            dims = tuple(set(cover_dims).intersection(target_dims))
            # Check: Is this repeating work?
            target_selected = State.select_dims(dims, *cover_target)
            cover_selected = State.select_dims(dims, *cover)
            if set(target_selected) == set(cover_selected):
                return cover
            levels = State.handle_incomplete_levels(
                handler,
                max_levels=cover_levels,
                cover_levels=cover_selected,
                target_levels=target_selected,
            )
            return cover_dims, levels
        else:
            max_dims, max_levels = State.natural_outer_join(
                cover,
                full_cover_target,
            )
            target_levels = State.select_dims(
                cover_dims,
                max_dims,
                max_levels,
            )
            if set(target_levels) == set(cover_levels):
                match handler:
                    case ResolvedIncompleteStateHandler.RAISE:
                        if any(
                            isinstance(val, IncompleteStateSentinel)
                            for val in max_levels
                        ):
                            raise IncompleteStateError("Incomplete state")
                        levels = max_levels
                    case ResolvedIncompleteStateHandler.TRY_DEFAULT:
                        levels = [
                            tuple(
                                FallbackToDefault
                                if isinstance(val, IncompleteStateSentinel)
                                else val
                                for val in level
                            )
                            for level in max_levels
                        ]
                    case ResolvedIncompleteStateHandler.SKIP:
                        levels = [
                            e for e in max_levels if not any(
                                isinstance(val, IncompleteStateSentinel)
                                for val in e
                            )
                        ]
                State.resolve_merge(
                    merge=merge,
                    coords=coords,
                    dim_refs=dim_refs,
                    dim_name=dim_name,
                )
                return max_dims, levels

            levels = State.handle_incomplete_levels(
                handler,
                max_levels=max_levels,
                cover_levels=target_levels,
                target_levels=cover_levels,
            )
            State.resolve_merge(
                merge=merge,
                coords=coords,
                dim_refs=dim_refs,
                dim_name=dim_name,
            )
            return max_dims, levels

    @staticmethod
    def resolve_duplicate_dims(
        var_coords: dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]],
        resolved_incomplete_state_handler: ResolvedIncompleteStateHandler,
    ) -> dict[str, tuple[tuple[str, ...], list[tuple[Any, ...]]]]:
        counts = Counter()
        for dims, _ in var_coords.values():
            for dim in dims:
                counts[dim] += 1
        max_count = max(counts.values())
        if max_count <= 1:
            return var_coords

        cover_graph = State.init_cover_graph(var_coords)
        dims_to_traverse = sorted(
            cover_graph.keys(),
            key=lambda x: len(cover_graph[x]),
        )
        dim_refs = _DimRefsEphemeral.reflexive(dims_to_traverse)

        resolved_coords = {}
        for dim in dims_to_traverse:
            check_cover = tuple(
                (dim_refs.resolve(dim), shared)
                for (dim, shared) in cover_graph[dim]
            )
            if not check_cover:
                resolved_coords[dim] = var_coords[dim]
            else:
                (
                    merge,
                    full_cover_target,
                    cover_target,
                ) = State.resolve_cover_target(
                    check_cover,
                    coords=resolved_coords,
                    fallback_coords=var_coords,
                )
                cover = var_coords[dim]
                cover = State.resolve_cover(
                    cover_target,
                    cover,
                    handler=resolved_incomplete_state_handler,
                    merge=merge,
                    dim_name=dim,
                    dim_refs=dim_refs,
                    coords=resolved_coords,
                    full_cover_target=full_cover_target,
                )
                resolved_coords[dim] = cover
        return resolved_coords

    def list_coords(
        self,
        map_spec: DimSpec | None = None,
        map_config: MapConfig = MapConfig(),
    ) -> tuple[tuple[str, ...], Iterator[tuple[Any, ...]]]:
        var_coords = {}
        avail_levels = self.available_levels
        if map_spec is None:
            map_dims = self.available_dims.keys()
            input_dims = self.available_dims
        else:
            map_dims = map_spec.output_dims.keys()
            input_dims = map_spec.input_dims
        all_dims_ordered = {}
        for map_dim in map_dims:
            state_dims_and_levels = tuple(
                (self.values[e].dims, self.values[e].coords)
                if isinstance(self.values.get(e), Batch)
                else (e, avail_levels[e])
                for e in input_dims.get(map_dim, (map_dim,))
            )
            state_dims, state_levels = zip(*state_dims_and_levels)
            flatten = State.flatten_structure(state_dims)
            all_dims_ordered.update({
                e: None for e in flatten(state_dims)
            })
            var_coords = {
                **var_coords,
                **{
                    map_dim: (
                        flatten(state_dims),
                        [
                            flatten(e)
                            for e in State.weave(
                                map_config.weave_type,
                                *state_levels,
                            )
                        ],
                    )
                }
            }
        var_coords = State.resolve_duplicate_dims(
            var_coords,
            map_config.resolved_incomplete_state_handler,
        )
        # Note: We filter out dimensions that we merged.
        dims, coords = list(zip(*[
            var_coords[d]
            for d in map_dims
            if d in var_coords
        ]))
        dims = sum(dims, ())
        coords = State.value_outer_iter(coords)
        return (
            tuple(all_dims_ordered.keys()),
            State.select_dims(all_dims_ordered.keys(), dims, coords),
        )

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

    def slice(self, **query) -> Iterator[Any] | Any | None:
        try:
            coords, values = zip(*self.query(**query))
        except ValueError:
            # TODO: Probably we should have a dedicated handler class for
            #       this, since returning empty iterator could be unsafe in
            #       some cases
            return []
        if len(coords) == 1:
            return values[0]
        return values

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

    def _run_no_update(self, state: State) -> tuple[State, Mapping[str, Any]]:
        """Called by Map"""
        material = state.prepare_instruction_material(self)
        state = state.consume(self.consumes)
        out = self(**material)
        return state, out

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
        return self.argspec.bind_outputs(self.prim(**params))


@dataclasses.dataclass(frozen=True)
class Map:
    instruction: InstructionProtocol
    spec: DimSpec
    cfg: MapConfig = dataclasses.field(
        default_factory=MapConfig,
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

    @property
    def signature(self) -> PrimitiveSignature:
        return self.instruction.signature

    @property
    def dim_spec(self) -> DimSpec:
        # The Map's own spec defines the External dimensions.
        # The Instruction's spec defines the Internal dimensions.
        # We need to merge them.
        # For Inputs:
        #   If Map iterates 'k' over dim 'd', and Instruction expects 'k' to have dim 'internal',
        #   result is 'k' : ('d', 'internal').
        return compose_dims(
            self.spec,
            self.instruction.dim_spec,
            consumed=set(), # Map doesn't consume in the flow sense between spec and inner
            # Actually, this isn't strictly sequential composition. It's structural embedding.
            # But mathematically, if we view Map as Pre-Process -> Inner -> Post-Process,
            # it works similarly.
            # However, simpler logic: Union of requirements.
            # dim_spec.inputs = join(self.spec.inputs, inner.inputs)
        )


    @property
    def consumes(self) -> set[str]:
        return self.instruction.consumes

    @property
    def composition_parameter_order(self) -> CompositionParameterOrder:
        return self.instruction.composition_parameter_order

    def configure(self, **params) -> Map:
        cfg = MapConfig(**params)
        return dataclasses.replace(self, cfg=cfg)

    def run(self, state: State) -> State:
        batched_results = {var: {} for var in self.signature.output_schema}
        for coords_mapping, slc in state.cursor(
            map_spec=self.spec,
            map_config=self.cfg,
        ):
            _, out = self.instruction._run_no_update(slc)
            for k, v in out.items():
                var_coords = {
                    e: coords_mapping[e]
                    for e in self.spec.infer_spanning_params(k)
                }
                batched_results[k][tuple(var_coords.values())] = v
        state = state.consume(self.instruction.consumes)
        update = {
            k: Batch(
                dims=self.spec.infer_spanning_params(k),
                coords=list(batched_results[k].keys()),
                values=list(batched_results[k].values()),
            )
            for k in batched_results
        }
        state = state.update(
            update,
            schema=self.signature.output_schema,
        )
        return state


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


@dataclasses.dataclass(frozen=True)
class Conveyance:
    instructions: list[InstructionProtocol]
    returns: Sequence[str] | None = None

    @cached_property
    def signature(self) -> PrimitiveSignature:
        signature = self.instructions[0].signature
        for instruction in self.instructions[1:]:
            signature = compose_signature(
                lhs=signature,
                rhs=instruction.signature,
                consumed=instruction.consumes,
                order=instruction.composition_parameter_order,
            )
        if self.returns is not None:
            output_schema = {
                k: v
                for k, v in signature.output_schema.items()
                if k in self.returns
            }
            signature = dataclasses.replace(
                signature,
                output_schema=output_schema,
            )
        return signature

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

    def run(self, state: State) -> State:
        for instruction in self.instructions:
            state = instruction.run(state)
        return state

    def _run_no_update(self, state: State) -> tuple[State, Mapping[str, Any]]:
        state = self.run(state)
        # Separate out the returned values from the state so that a wrapping
        # Map can batch them into a new state.
        result = {
            k: v
            for k, v in state.values.items()
            if k in self.output_schema
        }
        state = state.consume(result.keys())
        return state, result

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
