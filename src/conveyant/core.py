import dataclasses
import inspect
import warnings
from enum import Enum
from functools import cached_property
from typing import (
    Any,
    Callable,
    Collection,
    FrozenSet,
    Mapping,
    Sequence,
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
        IndeterminateOutputSpecHandler.RAISE
    )


@dataclasses.dataclass(frozen=True)
class ArgSpecConfig:
    handler: MaterialInferenceHandler = MaterialInferenceHandler.FORWARD
    protected_keys: Collection[str] = dataclasses.field(default_factory=tuple)
    composition_parameter_order: CompositionParameterOrder = (
        CompositionParameterOrder.LEFT_FIRST
    )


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

    def with_cfg(self, **params) -> Primitive:
        cfg = PrimitiveConfig(**params)
        # TODO: Does this re-run __post_init__ appropriately?
        return dataclasses.replace(self, cfg=cfg)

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
            IndeterminateOutputSpecHandler.RAISE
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
            return self.indeterminate_output_spec(
                indeterminate_output_spec_handler,
            )

        if isinstance(output_spec, (list, tuple)):
            spec_dict = {}
            for i, name in enumerate(output_spec):
                t = annot_types[i] if i < len(annot_types) else Any
                spec_dict[name] = t
            return spec_dict

        if isinstance(output_spec, dict):
            if annot_types is not None:
                output_spec = self.resolve_annot_collisions(
                    user_spec=output_spec,
                    orig_annot=annot_types,
                    type_collision_handler=type_collision_handler,
                )
            return output_spec

        return self.indeterminate_output_spec(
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
        for i, (k, new_annot) in user_spec.items():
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
            IndeterminateOutputSpecHandler.RAISE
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
    ) -> Tuple[
        Mapping[str, Any], Mapping[str, Any]
    ]:
        valid_params, extra_params = {}, {}
        for k, v in params.items():
            if k in valid:
                valid_params[k] = v
            else:
                extra_params[k] = v
        return valid_params, extra_params

    def bind(
        self,
        *,
        __read_map__: Mapping[str, str] | None = None,
        __write_map__: Mapping[str, str] | None = None,
        __consumes__: FrozenSet[str] | None = None,
        __protected__: FrozenSet[str] | None = None,
        __order__: CompositionParameterOrder = (
            CompositionParameterOrder.LEFT_FIRST,
        ),
        **params,
    ) -> Instruction:
        read_map = __read_map__ or {}
        write_map = __write_map__ or {}
        consumes = __consumes__ or frozenset()
        protected = __protected__ or frozenset()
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
            primitive=self,
            arg_spec=arg_spec,
        )

    def __call__(self, **params):
        valid_params, extra_params = self.separate_params(
            valid=inspect.signature(self.fn).parameters,
            params=params,
        )
        if self.cfg.unused_parameter_handler == UnusedParameterHandler.RAISE:
            if extra_params:
                raise ValueError(
                    f"Primitive {self.name} has unused parameters: "
                    f"{extra_params.keys()}"
                )
        # bound_params = self.signature.bind(**valid_params).apply_defaults()
        out = self.fn(**valid_params)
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
        return {
            name: self.values.get(name, value.default)
            for name, value
            in instruction.signature.parameters.items()
        }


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
                "To protect all keys except some, use ``consumes``. "
                "To protect some keys, use ``protected``. "
                "By default, all keys in the signature are protected. "
                "Specify an empty collection to ``protected`` to "
                "consume all keys in the signature."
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
            CompositionParameterOrder.LEFT_FIRST,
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
    def handler(self) -> MaterialInferenceHandler:
        return self.config.handler

    @cached_property
    def consumes(self) -> FrozenSet[str]:
        arguments = frozenset(self.values.keys())
        match self.handler:
            case MaterialInferenceHandler.FORWARD:
                return arguments.intersection(self.config.protected_keys)
            case MaterialInferenceHandler.CONSUME:
                return arguments.difference(self.config.protected_keys)

    @cached_property
    def protected(self) -> FrozenSet[str]:
        arguments = frozenset(self.values.keys())
        match self.handler:
            case MaterialInferenceHandler.FORWARD:
                return arguments.difference(self.config.protected_keys)
            case MaterialInferenceHandler.CONSUME:
                return arguments.intersection(self.config.protected_keys)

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
        forwarded_schema = {
            name: param
            for name, param in parameters.items()
            if name not in self.consumes
        }
        for name, param in signature.output_schema.items():
            if name in self.prim_to_state_write:
                output_spec[self.prim_to_state_write[name]] = param
            else:
                output_spec[name] = param
        output_spec = {
            **forwarded_schema,
            **output_spec,
        }
        return PrimitiveSignature(
            signature=inspect.Signature(
                parameters.values(),
                return_annotation=signature.return_annotation,
            ),
            output_schema=output_spec,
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

    @property
    def consumes(self) -> FrozenSet[str]:
        return self.argspec.consumes

    @property
    def protected(self) -> FrozenSet[str]:
        return self.argspec.protected

    @property
    def composition_parameter_order(self) -> CompositionParameterOrder:
        return self.argspec.composition_parameter_order

    def run(self, state: State) -> State:
        material = state.prepare_instruction_material(self)
        state = state.consume(self.argspec.consumes)
        out = self(**material)
        return state.update(
            out,
            schema=self.signature.output_schema,
        )

    def __repr__(self):
        return f'{self.prim.name}({self.argspec})'

    def __call__(self, **params):
        params = self.argspec.bind_inputs(params)
        return self.argspec.bind_outputs(self.prim(**params))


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

    occluded = lhs_provides.intersection(rhs_requires)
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
    instructions: list[Instruction]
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

    @property
    def parameters(self) -> Mapping[str, inspect.Parameter]:
        return self.signature.parameters

    @property
    def output_schema(self) -> Mapping[str, Any]:
        return self.signature.output_schema

    def run(self, **params) -> Mapping[str, Any]:
        state = State(schema=self.signature.parameters, values=params)
        for instruction in self.instructions:
            state = instruction.run(state)
        if self.returns is None:
            return state.values
        returns = {
            k: v
            for k, v in state.values.items()
            if k in self.returns
        }
        return returns
