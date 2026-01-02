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
        **params,
    ) -> Instruction:
        read_map = __read_map__ or {}
        write_map = __write_map__ or {}

        arg_spec = ArgumentSpec.assign(
            prim_to_state_read=read_map,
            prim_to_state_write=write_map,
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
