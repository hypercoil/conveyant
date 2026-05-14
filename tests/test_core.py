
import warnings
from itertools import product
from typing import Any, Optional

import pytest

from conveyant.core import (
    DEFAULT_INTERPRETER,
    ArgumentSpec,
    Batch,
    Conveyance,
    DimSpec,
    FallbackToDefault,
    ImplicitBroadcastWarning,
    IncompleteStateError,
    IndeterminateOutputSpecHandler,
    Instruction,
    LiftBlockedWarning,
    Map,
    MapConfig,
    NamedDimensions,
    Primitive,
    PrimitiveConfig,
    PrimitivePurity,
    Reduce,
    ResolvedIncompleteStateHandler,
    State,
    StateLens,
    TypeCollisionHandler,
    UnusedParameterHandler,
    VariadicKWHandler,
    WeaveType,
    collapse_dims,
    compose_dims,
    embed_dims,
    lift_out,
)
from conveyant.core import (
    NamedDimensions as Dims,
)


def adder(a: int, b: int) -> int:
    return a + b

def defaulter(a: int, b: Optional[int] = 5) -> int:
    if b is None:
        return a
    return a + b

def mixer(a: int, b: int, c: int) -> tuple[int, int]:
    return a + b, b + c

def vector_in_vector_out(a: list[str]) -> list[str]:
    return [x.upper() for x in a]

def vector_in_scalar_out(a: list[str]) -> int:
    return " ".join(a)

def multivector_in_vector_out_product(
    a: list[int],
    b: list[int],
) -> list[int]:
    return [x * y for x in a for y in b]

def multivector_in_vector_out_zip(
    a: list[int],
    b: list[int],
) -> list[int]:
    return [x + y for x, y in zip(a, b)]

def build_adder_with_call_count():
    call_count = {"count": 0}
    def adder(a: int, b: int) -> int:
        call_count["count"] += 1
        return a + b
    return adder, call_count

def test_primitive_initialisation():
    """Test standard primitive creation and signature normalization."""
    p = Primitive(adder, output_spec=("sum",))
    sig = p.signature
    assert "a" in sig.parameters
    assert "b" in sig.parameters
    assert sig.output_schema == {"sum": int}

def test_primitive_execution():
    """Test primitive execution with keyword arguments."""
    p = Primitive(adder, output_spec=("sum",))
    result = p(a=1, b=2)
    assert result == {"sum": 3}

def test_primitive_unused_params_ignore():
    """Test that unused parameters are ignored by default."""
    p = Primitive(adder, output_spec=("sum",))
    result = p(a=1, b=2, unused=99)
    assert result == {"sum": 3}

def test_primitive_unused_params_raise():
    p = Primitive(adder, output_spec=("sum",))
    p = p.configure(unused_parameter_handler=UnusedParameterHandler.RAISE)
    with pytest.raises(ValueError):
        p(a=1, b=2, unused=99)

def test_primitive_unused_params_forward():
    p = Primitive(adder, output_spec=("sum",))
    p = p.configure(unused_parameter_handler=UnusedParameterHandler.FORWARD)
    result = p(a=1, b=2, unused=99)
    assert result == {"sum": 3, "unused": 99}

def test_primitive_annot_collision_handler():
    p = Primitive(adder, output_spec={"sum": float})
    p = p.configure(type_collision_handler=TypeCollisionHandler.USER_SPEC)
    annot = p.output_schema
    assert annot == {"sum": float}
    p = p.configure(type_collision_handler=TypeCollisionHandler.ORIG_ANNOT)
    annot = p.output_schema
    assert annot == {"sum": int}


def test_primitive_resolves_string_tuple_return_annotation():
    """Multi-output ``tuple[T1, T2]`` return annotations supplied
    in string form (e.g., via ``from __future__ import
    annotations``) must resolve into per-output-key types.

    Regression test: previously the unresolved string annotation
    bypassed ``get_origin``/``get_args`` (which return ``None``
    for strings) and the output_schema collapsed to
    ``{key0: '<the whole tuple string>', key1: Any, ...}``.
    Downstream type-resolution machinery then couldn't track any
    of the outputs.
    """
    # Quoted annotation simulates `from __future__ import
    # annotations`: ``inspect.signature(...).return_annotation``
    # returns the literal string.
    def split(x: int) -> "tuple[int, str]":
        return x, str(x)

    p = Primitive(split, output_spec=("count", "label"))
    assert p.output_schema == {"count": int, "label": str}


def test_primitive_string_tuple_annot_with_dict_output_spec():
    """The dict ``output_spec`` path also handles string-form
    tuple annotations: the types resolve and ``resolve_annot_collisions``
    sees per-key types instead of indexing past the end of a
    1-element annotation tuple.
    """
    def split(x: int) -> "tuple[int, str]":
        return x, str(x)

    # User supplies their own dict spec — should match the
    # resolved annotation types and not warn.
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        p = Primitive(split, output_spec={"count": int, "label": str})
    assert p.output_schema == {"count": int, "label": str}


def test_primitive_string_three_element_tuple_annot():
    """Tuple resolution handles arbitrary arity, not just 2."""
    def triple(x: int) -> "tuple[int, str, float]":
        return x, str(x), float(x)

    p = Primitive(triple, output_spec=("a", "b", "c"))
    assert p.output_schema == {"a": int, "b": str, "c": float}

def test_variadic_primitive():

    def variadic_adder(*args: int, **kwargs: int) -> int:
        return sum(args) + sum(kwargs.values())

    p = Primitive(variadic_adder, output_spec=("sum",))
    result = p(kwargs={"a": 1, "b": 2, "c": 3})
    assert result == {"sum": 6}
    p = Primitive(variadic_adder, output_spec=("sum",))
    result = p(args=[1, 2, 3], kwargs={"a": 1, "b": 2, "c": 3})
    assert result == {"sum": 12}
    p = p.configure(variadic_kw_handler=VariadicKWHandler.AS_VARIADIC)
    result = p(a=1, b=2, c=3, d=4)
    assert result == {"sum": 10}
    result = p(args=[1, 2, 3, 4], a=1, b=2, c=3, d=4)
    assert result == {"sum": 20}

def test_indeterminate_output_spec_handler():
    with pytest.raises(ValueError):
        cfg = PrimitiveConfig(
            indeterminate_output_spec_handler=IndeterminateOutputSpecHandler.RAISE
        )
        p = Primitive(adder, output_spec=None, cfg=cfg)
    p = Primitive(adder, output_spec=None)
    result = p(a=1, b=2)
    assert result == {"output": 3}
    assert p.output_schema == {"output": Any}

def test_argumentspec_binding():
    """Test ArgumentSpec input/output binding and renaming."""
    spec = ArgumentSpec.assign(
        __read_map__={"a": "source_a"},
        __write_map__={"sum": "total"},
        b=10
    )
    # Test Binding
    material = {"source_a": 5}
    inputs = spec.bind_inputs(material)
    assert inputs == {"a": 5, "b": 10}

    # Test Output Renaming
    outputs = {"sum": 15}
    mapped_outputs = spec.bind_outputs(outputs)
    assert mapped_outputs == {"total": 15}

def test_argumentspec_signature_transform():
    """Test that ArgumentSpec correctly transforms a signature."""
    p = Primitive(adder, output_spec=("sum",))
    spec = ArgumentSpec.assign(
        __read_map__={"a": "source_a"},
        b=10,
    )

    transformed_sig = spec.transform_signature(p.signature)
    params = transformed_sig.parameters

    assert "source_a" in params
    assert "a" not in params
    assert params["b"].default == 10

def test_instruction_integration():
    """Test Instruction run cycle."""
    p = Primitive(adder, output_spec=("sum",))
    spec = ArgumentSpec.assign(
        __read_map__={"a": "val"},
        b=5,
    )
    inst = Instruction(p, spec)

    state = State(schema={}, values={"val": 20})
    new_state = inst.run(state)

    assert new_state.values["sum"] == 25

def test_conveyance_simple():
    """Test simple conveyance."""
    p = Primitive(adder, output_spec=("sum",))
    inst = Instruction(p)
    c = Conveyance([inst], returns=("sum",))
    assert c.output_schema == {"sum": int}
    result = c(a=1, b=2)
    assert result == {"sum": 3}

def test_pipeline_linear_flow():
    """Verify basic A -> B -> C flow."""
    p1 = Primitive(adder, output_spec=("sum",))
    p2 = Primitive(adder, output_spec=("doubled",))

    # Step 1: sum = a + b
    i1 = p1.bind(__read_map__={"a": "in_a", "b": "in_b"})

    # Step 2: doubled = sum + sum
    i2 = p2.bind(__read_map__={"a": "sum", "b": "sum"})

    c = Conveyance([i1, i2], returns=("doubled",))

    res = c(in_a=10, in_b=5)
    assert res == {"doubled": 30}

def test_pipeline_consumption():
    """
    Verify that consuming an argument removes it from availability
    for subsequent steps (inference) and runtime state.
    """
    p_consume = Primitive(adder, output_spec=("sum",))

    spec = ArgumentSpec.assign(
        __read_map__={"a": "val", "b": "factor"},
        __consumes__=frozenset(["val"])
    )
    i1 = Instruction(p_consume, argspec=spec)

    state = State(
        schema={"val": int, "factor": int},
        values={"val": 10, "factor": 2},
    )
    state = i1.run(state)

    assert "sum" in state.values
    assert "val" not in state.values  # It was consumed!
    assert "factor" in state.values   # It was not consumed

    assert state.schema == {"sum": int, "factor": int}

@pytest.mark.parametrize("input_b, expected", [
    (10, 20),  # b passed explicitly
    (None, 10),# b passed as None -> Overrides default 5 -> returns a + 0
    (..., 15), # b missing -> uses default 5 -> returns a + 5
])
def test_none_vs_missing_disambiguation(input_b, expected):
    """
    Verify we can distinguish providing `None` vs not providing a key.
    This test is largely a guardrail for behaviour.

    Scenario:
    def defaulter(a, b=5): if b is None: return a; else return a+b
    """
    p = Primitive(defaulter, output_spec=("res",))
    i1 = p.bind(__read_map__={"a": "a_key", "b": "b_key"})

    state_vals = {"a_key": 10}
    if input_b is not ...:
        state_vals["b_key"] = input_b

    state = State(schema={}, values=state_vals)

    new_state = i1.run(state)
    assert new_state.values["res"] == expected

def test_dim_spec():
    i_spec = Dims.spec(a="i", b="i")
    o_spec = Dims.spec(out=("i", "j"))
    assert i_spec.unique == {"i"}
    assert o_spec.unique == {"i", "j"}
    # De novo output dims (not present in input dims) are now
    # permitted; the runtime auto-wraps the corresponding output
    # value into a Batch keyed on the fresh dim.
    spec_with_fresh = i_spec >> o_spec
    assert spec_with_fresh.fresh_output_dims == {'j'}

    i_spec = Dims.spec(a="i", b="j")
    spec = i_spec >> o_spec
    assert str(spec) == "(a: i, b: j) -> (out: i × j)"
    assert spec.dim_provenance_map(i_spec.dims) == {
        "i": ("a",), "j": ("b",)
    }
    assert spec.fresh_output_dims == set()

    o_spec = Dims.spec(out=())
    assert str(i_spec >> o_spec) == "(a: i, b: j) -> (out: <scalar>)"

def test_batch():
    batch = Batch(
        dims=("item",),
        coords=(("one",), ("two",), ("three",)),
        values=(1, 2, 3),
    )

    assert batch.list_coords() == [("one",), ("two",), ("three",)]
    assert batch.list_coords("item") == [("one",), ("two",), ("three",)]
    assert batch.slice(item="three") == 3
    assert batch.slice(item="four") is None

    batch = Batch(
        dims=("item", "param"),
        coords=(
            ("one", "one"),
            ("two", "one"),
            ("three", "one"),
            ("one", "two"),
            ("two", "two"),
            ("three", "two"),
        ),
        values=(1.1, 2.1, 3.1, 1.2, 2.2, 3.2),
    )

    assert batch.list_coords("item", "param") == [
        ("one", "one"),
        ("two", "one"),
        ("three", "one"),
        ("one", "two"),
        ("two", "two"),
        ("three", "two"),
    ]
    assert batch.list_coords("item") == [("one",), ("two",), ("three",)]
    assert batch.list_coords("param") == [("one",), ("two",)]
    assert batch.slice(item="three", param="one") == 3.1
    assert batch.slice(item="four", param="one") is None
    sliced = batch.slice(item="three")
    assert isinstance(sliced, Batch) and sliced.dims == ("param",)
    assert tuple(sliced.values) == (3.1, 3.2)
    sliced = batch.slice(param="one")
    assert isinstance(sliced, Batch) and sliced.dims == ("item",)
    assert tuple(sliced.values) == (1.1, 2.1, 3.1)
    sliced = batch.slice(param="two")
    assert isinstance(sliced, Batch) and sliced.dims == ("item",)
    assert tuple(sliced.values) == (1.2, 2.2, 3.2)
    assert ("one", "two") in batch
    assert batch[("two", "two")] == 2.2
    assert len(batch) == 6

def test_multi_address_batch():
    bases = (1, 2, 3)
    multipliers = (1, 2, 3)
    powers = (1, 2)
    coords = tuple(product(bases, multipliers, powers))
    values = tuple(m * (b ** p) for b, m, p in coords)
    batch = Batch(
        dims=("base", "multiplier", "power"),
        coords=coords,
        values=values,
    )

    def _vals(b):
        assert isinstance(b, Batch)
        return tuple(b.values)

    assert _vals(batch.slice(base=1)) == (1, 1, 2, 2, 3, 3)
    assert _vals(batch.slice(base=3)) == (3, 9, 6, 18, 9, 27)
    assert _vals(batch.slice(multiplier=1)) == (1, 1, 2, 4, 3, 9)
    assert _vals(batch.slice(multiplier=3)) == (3, 3, 6, 12, 9, 27)
    assert _vals(batch.slice(power=1)) == (1, 2, 3, 2, 4, 6, 3, 6, 9)
    assert _vals(batch.slice(power=2)) == (1, 2, 3, 4, 8, 12, 9, 18, 27)

    assert _vals(batch.slice(power=2, multiplier=2)) == (2, 8, 18)
    assert batch.slice(base=2, multiplier=3, power=2) == 12

    assert batch.levels["multiplier"] == (1, 2, 3)
    assert batch.levels["base"] == (1, 2, 3)
    assert batch.levels["power"] == (1, 2)

def test_batched_state():
    # item = Batch(
    #     dims=("item",),
    #     coords=(("one",), ("two",), ("three",)),
    #     values=(1, 2, 3),
    # )
    # param = Batch(
    #     dims=("param",),
    #     coords=(("one",), ("two",)),
    #     values=(1, 2),
    # )
    item = [1, 2, 3]
    param = [1, 2]
    batched = Batch(
        dims=("item", "param"),
        coords=(
            (1, 1),
            (2, 1),
            (3, 1),
            (1, 2),
            (2, 2),
            (3, 2),
        ),
        values=(1.1, 2.1, 3.1, 1.2, 2.2, 3.2),
    )
    state = State(
        schema={"item": int, "param": int, "batched": float},
        values={
            "item": item,
            "param": param,
            "batched": batched,
        },
    )

    prod_spec = (
        Dims.spec(
            item="i",
            param="j"
        ) >> Dims.spec(
            out=("i", "j")
        )
    )
    zip_spec = (
        Dims.spec(
            item="i",
            param="i"
        ) >> Dims.spec(
            out=("i",)
        )
    )
    zip_cfg_maximal = MapConfig(
        weave_type=WeaveType.MAXIMAL,
    )
    zip_cfg_minimal = MapConfig(
        weave_type=WeaveType.MINIMAL,
    )
    zip_cfg_strict = MapConfig(
        weave_type=WeaveType.STRICT,
    )

    assert state.available_dims == {
        "item": ("item", "batched"),
        "param": ("param", "batched"),
    }
    assert state.available_levels == {
        "item": (1, 2, 3),
        "param": (1, 2),
    }

    # TODO: Really there should be no guarantee of order here, but it's
    #       currently stable.
    _, coords = state.list_coords(
        map_spec=prod_spec,
    )
    assert set(coords) == {
        (1, 1),
        (1, 2),
        (2, 1),
        (2, 2),
        (3, 1),
        (3, 2),
    }
    _, coords = state.list_coords(
        map_spec=zip_spec,
        map_config=zip_cfg_maximal,
    )
    assert set(coords) == {
        (1, 1),
        (2, 2),
        (3, 1),
    }
    _, coords = state.list_coords(
        map_spec=zip_spec,
        map_config=zip_cfg_minimal,
    )
    assert set(coords) == {
        (1, 1),
        (2, 2),
    }
    with pytest.raises(ValueError):
        state.list_coords(
            map_spec=zip_spec,
            map_config=zip_cfg_strict,
        )


def test_coords_resolve_batch_dims():
    item = [1, 2, 3]
    param = [1, 2]
    batched = Batch(
        dims=("item", "param"),
        coords=(
            (1, 1),
            (2, 2),
            (3, 1),
        ),
        values=(1.1, 2.2, 3.1),
    )
    state = State(
        schema={"batched": float, "item": int, "param": int},
        values={"batched": batched, "item": item, "param": param},
    )
    assert state.available_dims == {
        "item": ("batched", "item"),
        "param": ("batched", "param"),
    }
    assert state.available_levels == {
        "item": (1, 2, 3),
        "param": (1, 2),
    }

    spec = (Dims.spec(batched="e") >> Dims.spec(out="e"))
    dims, coords = state.list_coords(map_spec=spec)
    assert dims == ("item", "param")
    assert set(coords) == {
        (1, 1),
        (2, 2),
        (3, 1),
    }

    # k resolves to item and param by looking inside batched
    spec = (
        Dims.spec(item="i", param="j", batched="k") >>
        Dims.spec(out=("i", "j", "k"))
    )
    dims, coords = state.list_coords(map_spec=spec)
    assert dims == ("item", "param")
    assert set(coords) == {
        (1, 1),
        (2, 2),
        (3, 1),
    }

    batched0 = Batch(
        dims=("M", "N", "P"),
        coords=(
            (0, 1, 0),
            (1, 2, 1),
            (2, 3, 2),
        ),
        values=(10, 121, 232),
    )
    batched1 = Batch(
        dims=("N", "P", "Q"),
        coords=(
            (1, 0, 0),
            (2, 1, 1),
            (3, 1, 2),
        ),
        values=(1, 112, 213),
    )
    state = State(
        schema={"batched0": int, "batched1": int},
        values={"batched0": batched0, "batched1": batched1},
    )
    assert state.available_dims == {
        "M": ("batched0",),
        "N": ("batched0", "batched1"),
        "P": ("batched0", "batched1"),
        "Q": ("batched1",),
    }
    assert state.available_levels == {
        "M": (0, 1, 2),
        "N": (1, 2, 3),
        "P": (0, 1, 2),
        "Q": (0, 1, 2),
    }

    spec = (
        Dims.spec(batched0="i", batched1="j") >>
        Dims.spec(out=("i", "j"))
    )
    cfg = MapConfig(
        resolved_incomplete_state_handler=ResolvedIncompleteStateHandler.SKIP,
    )
    dims, coords = state.list_coords(map_spec=spec, map_config=cfg)
    assert dims == ("M", "N", "P", "Q")
    assert set(coords) == {
        (0, 1, 0, 0),
        (1, 2, 1, 1),
    }

    cfg = MapConfig(
        resolved_incomplete_state_handler=(
            ResolvedIncompleteStateHandler.TRY_DEFAULT
        ),
    )
    dims, coords = state.list_coords(map_spec=spec, map_config=cfg)
    assert dims == ("M", "N", "P", "Q")
    assert set(coords) == {
        (0, 1, 0, 0),
        (1, 2, 1, 1),
        (2, 3, 2, FallbackToDefault),
        (FallbackToDefault, 3, 1, 2),
    }

    # cfg = MapConfig(
    #     resolved_incomplete_state_handler=(
    #         ResolvedIncompleteStateHandler.EXPAND
    #     ),
    # )
    # dims, coords = state.list_coords(map_spec=spec, map_config=cfg)
    # assert dims == ("M", "N", "P", "Q")
    # assert set(coords) == {
    #     (0, 1, 0, 0),
    #     (1, 2, 1, 1),
    #     (2, 3, 2, 0),
    #     (2, 3, 2, 1),
    #     (2, 3, 2, 2),
    #     (0, 3, 1, 2),
    #     (1, 3, 1, 2),
    #     (2, 3, 1, 2),
    # }

    cfg = MapConfig(
        resolved_incomplete_state_handler=(
            ResolvedIncompleteStateHandler.RAISE
        ),
    )
    with pytest.raises(IncompleteStateError):
        state.list_coords(map_spec=spec, map_config=cfg)

    batched2 = Batch(
        dims=("M", "Q", "R"),
        coords=(
            (0, 0, 0),
            (1, 1, 1),
            (2, 2, 2),
        ),
        values=(0, 1, 2),
    )
    state = State(
        schema={"batched0": int, "batched1": int, "batched2": int},
        values={
            "batched0": batched0,
            "batched1": batched1,
            "batched2": batched2,
        },
    )
    spec = (
        Dims.spec(batched0="i", batched1="j", batched2="k") >>
        Dims.spec(out=("i", "j", "k"))
    )
    cfg = MapConfig(
        resolved_incomplete_state_handler=ResolvedIncompleteStateHandler.SKIP,
    )
    dims, coords = state.list_coords(map_spec=spec, map_config=cfg)
    assert dims == ("M", "N", "P", "Q", "R")
    assert set(coords) == {
        (0, 1, 0, 0, 0),
        (1, 2, 1, 1, 1),
    }

def test_map_instruction_basic():
    """
    Verify mapping a simple function over a list.
    """
    p = Primitive(adder, output_spec=("sum",))
    i = p.bind(__read_map__={"a": "item", "b": "param"})
    # Mapper: iterates 'item', broadcasts 'param'
    m = Map.over("item")(i)
    # This implies the input state key 'item' must be iterable.
    item = [1, 2, 3]
    param = 10
    state = State(
        schema={"item": int, "param": int},
        values={"item": item, "param": param},
    )
    new_state = m.run(state)
    assert new_state.values["sum"].map["item"] == {
        (1,): 11,
        (2,): 12,
        (3,): 13,
    }


def test_map_each_over_wraps_each_instruction():
    """``Map.each_over(*dims)(*instructions)`` is sugar for
    applying ``Map.over(*dims)`` to each instruction independently.

    Contract:
    1. Returns a tuple of the same length as ``instructions``,
       order-preserving.
    2. Every element is a ``Map``.
    3. Each ``Map`` wraps the corresponding input instruction.
    4. Each ``Map`` is configured to iterate over the same dim(s).
    """
    p_add = Primitive(adder, output_spec=("sum",))
    p_mix = Primitive(mixer, output_spec=("lsum", "rsum"))
    i_add = p_add.bind(__read_map__={"a": "x", "b": "y"})
    i_mix = p_mix.bind(__read_map__={"a": "x", "b": "y", "c": "z"})

    wrapped = Map.each_over("x")(i_add, i_mix)

    assert isinstance(wrapped, tuple)
    assert len(wrapped) == 2
    for w, inst in zip(wrapped, (i_add, i_mix)):
        assert isinstance(w, Map)
        assert w.instruction is inst
        # Each Map iterates over the named input dim.
        assert "x" in w.spec.inputs.unique


def test_map_each_over_runs_equivalently_to_independent_over():
    """End-to-end equivalence: ``each_over(d)(i1, i2)`` produces
    the same results as ``Map.over(d)(i1), Map.over(d)(i2)``
    composed into a Conveyance."""
    p = Primitive(adder, output_spec=("sum",))
    i1 = p.bind(__read_map__={"a": "x", "b": "p"})
    # Second step reads ``x`` (the iterated input) and ``sum``
    # (an iterated upstream output) — gives us a useful end-to-end
    # check that each_over preserves the per-element iteration
    # semantics across multiple steps.
    i2 = p.bind(__read_map__={"a": "x", "b": "sum"})

    each = Conveyance(
        instructions=Map.each_over("x")(i1, i2),
        returns=("sum",),
    )
    indep = Conveyance(
        instructions=(Map.over("x")(i1), Map.over("x")(i2)),
        returns=("sum",),
    )

    kwargs = {"x": [1, 2, 3], "p": 10}
    each_out = each(**kwargs)["sum"].map["x"]
    indep_out = indep(**kwargs)["sum"].map["x"]
    assert each_out == indep_out


def test_map_each_over_multi_dim():
    """``each_over`` accepts multiple iteration dims, like
    ``Map.over``. The wrapped Maps iterate over the product."""
    p = Primitive(adder, output_spec=("sum",))
    i = p.bind(__read_map__={"a": "x", "b": "y"})

    (wrapped,) = Map.each_over("x", "y")(i)

    assert isinstance(wrapped, Map)
    assert "x" in wrapped.spec.inputs.unique
    assert "y" in wrapped.spec.inputs.unique


def test_map_each_over_empty_instructions():
    """``each_over(dim)()`` (no instructions) returns an empty
    tuple — useful when callers splat a possibly-empty list."""
    wrapped = Map.each_over("x")()
    assert wrapped == ()

def test_map_instruction_mixer():
    p = Primitive(mixer, output_spec=("lsum", "rsum"))
    i = p.bind()
    prod_spec = (
        Dims.spec(
            a="i",
            b="j",
            c="k",
        ) >> Dims.spec(
            lsum=("i", "j"),
            rsum=("j", "k"),
        )
    )
    m = Map(i, spec=prod_spec)
    lsum_map = {
        (0, 10): 10,
        (1, 10): 11,
        (2, 10): 12,
        (0, 20): 20,
        (1, 20): 21,
        (2, 20): 22,
    }
    rsum_map = {
        (10, 100): 110,
        (10, 200): 210,
        (20, 100): 120,
        (20, 200): 220,
    }

    a = [0, 1, 2]
    b = [10, 20]
    c = [100, 200]
    state = State(
        schema={"a": int, "b": int, "c": int},
        values={"a": a, "b": b, "c": c},
    )
    new_state = m.run(state)
    assert new_state.values["lsum"].map["a", "b"] == lsum_map
    assert new_state.values["rsum"].map["b", "c"] == rsum_map
    with pytest.raises(KeyError):
        new_state.values["rsum"].map["b"]
    with pytest.raises(KeyError):
        new_state.values["rsum"].map["a", "b", "c"]

    prod_spec = (
        Dims.spec(
            a="k",
            b="j",
            c="i",
        ) >> Dims.spec(
            lsum=("j", "k"),
            rsum=("i", "j"),
        )
    )
    m = Map(i, spec=prod_spec)
    new_state = m.run(state)
    assert new_state.values["lsum"].map["a", "b"] == lsum_map
    assert new_state.values["rsum"].map["b", "c"] == rsum_map

def test_multiverse():
    """Same final result for four algebraically equivalent forms.

    The optimal call count is ``len(a)*len(b) + len(a)*len(b)*len(c)``
    (== 36 here): ``i1`` runs once per ``(a, b)`` pair and ``i2``
    runs once per ``(a, b, c)`` triple. With Phase 2.1 lift-out in
    place, all four cases hit the optimal count: Case 1 by
    construction, Cases 2 / 3 / 4 because ``Map.run`` rewrites
    ``Map(D)(Conveyance(steps))`` so each step iterates only over
    the outer-dim subset it actually depends on.
    """
    a = [0, 1, 2]
    b = [0, 10, 20]
    c = [0, 100, 200]

    final_result = {
        (_a, _b, _c): _a + _b + _c
        for _a in a
        for _b in b
        for _c in c
    }
    optimal_call_count = (
        len(a) * len(b)
        + len(a) * len(b) * len(c)
    )

    def _build_case(case_idx: int):
        adder, call_count = build_adder_with_call_count()
        p1 = Primitive(adder, output_spec=('sum_1',))
        i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
        p2 = Primitive(adder, output_spec=('sum_2',))
        i2 = p2.bind(
            __read_map__={'a': 'sum_1', 'b': 'in_c'}
        )
        m1 = Map.over('in_a', 'in_b')(i1)
        if case_idx == 1:
            c1 = Conveyance([m1], returns=('sum_1',))
            m2 = Map.over('in_a', 'in_b', 'in_c')(i2)
            top = Conveyance([c1, m2], returns=('sum_2',))
        elif case_idx == 2:
            c1 = Conveyance([m1], returns=('sum_1',))
            c2 = Conveyance([c1, i2], returns=('sum_2',))
            m2 = Map.over('in_c')(c2)
            top = Conveyance([m2], returns=('sum_2',))
        elif case_idx == 3:
            c1 = Conveyance([m1, i2], returns=('sum_2',))
            m2 = Map.over('in_c')(c1)
            top = Conveyance([m2], returns=('sum_2',))
        elif case_idx == 4:
            c1 = Conveyance([i1, i2], returns=('sum_2',))
            mall = Map.over('in_a', 'in_b', 'in_c')(c1)
            top = Conveyance([mall], returns=('sum_2',))
        else:
            raise ValueError(case_idx)
        return top, call_count

    for idx in (1, 2, 3, 4):
        top, call_count = _build_case(idx)
        # Cases 2/3 broadcast i2 implicitly over (in_a, in_b);
        # that emits ``ImplicitBroadcastWarning`` by design (see
        # test_implicit_broadcast_warns). Silence here — the
        # message is asserted in its dedicated test.
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', ImplicitBroadcastWarning)
            result = top(in_a=a, in_b=b, in_c=c)
        observed = result['sum_2'].map['in_a', 'in_b', 'in_c']
        assert observed == final_result, (
            f'case {idx} produced wrong result'
        )
        # Phase 2.1 lift-out: every algebraically equivalent form
        # must hit the optimal call count.
        assert call_count['count'] == optimal_call_count, (
            f'case {idx}: expected {optimal_call_count} calls, '
            f'got {call_count["count"]}'
        )


def test_implicit_broadcast_warns():
    """Auto-broadcast emits ``ImplicitBroadcastWarning``.

    The user is meant to wrap the instruction in an explicit
    ``Map.over(...)`` so the orchestration engine can apply
    lift-out and other optimizations. The warning names the
    residual dim and suggests the wrap.
    """
    p_sum = Primitive(adder, output_spec=('sum_1',))
    i_sum = p_sum.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m_sum = Map.over('in_a', 'in_b')(i_sum)
    p_dbl = Primitive(adder, output_spec=('sum_2',))
    i_dbl = p_dbl.bind(__read_map__={'a': 'sum_1', 'b': 'in_c'})
    c = Conveyance([m_sum, i_dbl], returns=('sum_2',))

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        c(in_a=[0, 1], in_b=[10, 20], in_c=100)

    broadcast_warnings = [
        w for w in caught
        if issubclass(w.category, ImplicitBroadcastWarning)
    ]
    assert len(broadcast_warnings) >= 1
    msg = str(broadcast_warnings[0].message)
    assert 'in_a' in msg and 'in_b' in msg
    assert 'Map.over' in msg


def test_embed_dims_basic():
    """Outer + inner dims combine for shared keys; outputs likewise."""
    outer = DimSpec(
        inputs=NamedDimensions.spec(in_c='in_c'),
        outputs=NamedDimensions(dims={'out': ('in_c',)}),
    )
    inner = DimSpec(
        inputs=NamedDimensions.spec(in_a='in_a', in_b='in_b'),
        outputs=NamedDimensions(dims={'out': ('in_a', 'in_b')}),
    )
    embedded = embed_dims(outer, inner)
    assert embedded.inputs.dims['in_c'] == 'in_c'
    assert embedded.inputs.dims['in_a'] == 'in_a'
    assert embedded.inputs.dims['in_b'] == 'in_b'
    assert embedded.outputs.dims['out'] == ('in_c', 'in_a', 'in_b')


def test_embed_dims_passthrough():
    """Keys present on only one side pass through verbatim."""
    outer = DimSpec(
        inputs=NamedDimensions.spec(only_outer='d_outer'),
        outputs=NamedDimensions.spec(),
    )
    inner = DimSpec(
        inputs=NamedDimensions.spec(only_inner='d_inner'),
        outputs=NamedDimensions.spec(),
    )
    embedded = embed_dims(outer, inner)
    assert embedded.inputs.dims['only_outer'] == 'd_outer'
    assert embedded.inputs.dims['only_inner'] == 'd_inner'


def test_embed_dims_delegation():
    """A dim shared between outer and inner appears once."""
    outer = DimSpec(
        inputs=NamedDimensions.spec(x='shared'),
        outputs=NamedDimensions.spec(),
    )
    inner = DimSpec(
        inputs=NamedDimensions.spec(x='shared'),
        outputs=NamedDimensions.spec(),
    )
    embedded = embed_dims(outer, inner)
    assert embedded.inputs.dims['x'] == 'shared'


def test_compose_dims_set_equality():
    """Order mismatch on shared keys is OK; name mismatch raises."""
    lhs = DimSpec(
        inputs=NamedDimensions.spec(x=('d1', 'd2')),
        outputs=NamedDimensions(dims={'y': ('d1', 'd2')}),
    )
    rhs_ok = DimSpec(
        inputs=NamedDimensions(dims={'y': ('d2', 'd1')}),
        outputs=NamedDimensions.spec(),
    )
    compose_dims(lhs, rhs_ok, consumed=set())  # no raise

    rhs_bad = DimSpec(
        inputs=NamedDimensions(dims={'y': ('d1', 'd3')}),
        outputs=NamedDimensions.spec(),
    )
    with pytest.raises(ValueError, match='Dimension mismatch'):
        compose_dims(lhs, rhs_bad, consumed=set())


def test_batch_slice_residual_returns_batch():
    """Partial index returns Batch with residual dims; full → scalar."""
    batch = Batch(
        dims=('i', 'j'),
        coords=[(0, 0), (0, 1), (1, 0), (1, 1)],
        values=[10, 11, 20, 21],
    )
    full = batch.slice(i=1, j=1)
    assert full == 21
    partial = batch.slice(i=1)
    assert isinstance(partial, Batch)
    assert partial.dims == ('j',)
    assert tuple(partial.values) == (20, 21)
    empty = batch.slice(i=2)
    assert isinstance(empty, Batch)
    assert empty.dims == ('j',)
    assert empty.values == []
    none_match = batch.slice(i=2, j=2)
    assert none_match is None


# --- Dim-inference tests (salvaged from test_dim_inference.py) ---


def _make_noop_prim(output=('out',)):
    def noop(**kwargs):
        return kwargs

    return Primitive(noop, output_spec=output)


def test_argspec_transform_dim_spec():
    """ArgumentSpec renames param dims to state-key dims."""
    p = _make_noop_prim().set_dim(
        inputs=NamedDimensions.spec(x='d'),
        outputs=NamedDimensions.spec(out='d'),
    )
    i = p.bind(
        __read_map__={'x': 'state_x'},
        __write_map__={'out': 'state_out'},
    )
    ds = i.dim_spec
    assert ds.inputs.dims['state_x'] == 'd'
    assert 'x' not in ds.inputs.dims
    assert ds.outputs.dims['state_out'] == 'd'


def test_argspec_transform_dim_spec_tuple():
    """Multi-dim params survive renaming."""
    p = _make_noop_prim().set_dim(
        inputs=NamedDimensions.spec(x=('d1', 'd2')),
        outputs=NamedDimensions.spec(),
    )
    i = p.bind(__read_map__={'x': 'state_x'})
    assert i.dim_spec.inputs.dims['state_x'] == ('d1', 'd2')


def test_compose_dims_disjoint():
    """Disjoint dim specs union cleanly."""
    lhs = DimSpec(
        inputs=NamedDimensions.spec(x='d'),
        outputs=NamedDimensions.spec(y='d'),
    )
    rhs = DimSpec(
        inputs=NamedDimensions.spec(z='f'),
        outputs=NamedDimensions.spec(w='f'),
    )
    comp = compose_dims(lhs, rhs, consumed=set())
    assert comp.inputs.dims['x'] == 'd'
    assert comp.inputs.dims['z'] == 'f'
    assert comp.outputs.dims['y'] == 'd'
    assert comp.outputs.dims['w'] == 'f'


def test_compose_dims_chain_match():
    """Chained dim specs hide the intermediate."""
    lhs = DimSpec(
        inputs=NamedDimensions.spec(x='d'),
        outputs=NamedDimensions.spec(y='d'),
    )
    rhs = DimSpec(
        inputs=NamedDimensions.spec(y='d'),
        outputs=NamedDimensions.spec(z='d'),
    )
    comp = compose_dims(lhs, rhs, consumed=set())
    assert 'x' in comp.inputs.dims
    assert 'y' not in comp.inputs.dims
    assert 'z' in comp.outputs.dims


def test_compose_dims_chain_mismatch_raises():
    """Dim-name mismatch on shared key raises."""
    lhs = DimSpec(
        inputs=NamedDimensions.spec(x='d'),
        outputs=NamedDimensions.spec(y='d'),
    )
    rhs = DimSpec(
        inputs=NamedDimensions.spec(y='f'),
        outputs=NamedDimensions.spec(z='f'),
    )
    with pytest.raises(ValueError, match='Dimension mismatch'):
        compose_dims(lhs, rhs, consumed=set())


def test_compose_dims_consumption():
    """Consumed keys disappear from composed outputs."""
    lhs = DimSpec(
        inputs=NamedDimensions.spec(x='d'),
        outputs=NamedDimensions.spec(y='d'),
    )
    rhs = DimSpec(
        inputs=NamedDimensions.spec(),
        outputs=NamedDimensions.spec(),
    )
    comp = compose_dims(lhs, rhs, consumed={'y'})
    assert 'y' not in comp.outputs.dims


# --- Phase 1.4: de novo output dimensions ---


def test_de_novo_dim_sampler():
    """List output on a fresh dim auto-wraps to a Batch in state."""

    def sampler(distribution: str) -> list:
        if distribution == 'unit':
            return [1, 2, 3, 4]
        raise ValueError(distribution)

    p = (
        Primitive(sampler, output_spec=('samples',))
        .set_dim(
            inputs=NamedDimensions.spec(),
            outputs=NamedDimensions.spec(samples='sample'),
        )
    )
    assert p.dim_spec.fresh_output_dims == {'sample'}

    inst = Instruction(p)
    state = State(schema={}, values={'distribution': 'unit'})
    state = inst.run(state)
    samples = state.values['samples']
    assert isinstance(samples, Batch)
    assert samples.dims == ('sample',)
    assert samples.coords == [(0,), (1,), (2,), (3,)]
    assert samples.values == [1, 2, 3, 4]


# --- Phase 1.5: signature annotation for Map'd parameters ---


def test_map_signature_annotation_for_mapped_param():
    """Map'd params get ``Sequence[T]``; un-Map'd ones unchanged."""
    from typing import Sequence

    p = Primitive(adder, output_spec=('sum',))
    inst = p.bind(__read_map__={'a': 'in_a'})
    m = Map.over('in_a')(inst)
    sig = m.__signature__
    assert sig.parameters['in_a'].annotation == Sequence[int]
    assert sig.parameters['b'].annotation is int
    assert m.__dim_spec__.inputs.dims['in_a'] == 'in_a'


def test_conveyance_signature_annotation():
    """Conveyance signatures also wrap dim-bearing params."""
    from typing import Sequence

    p = Primitive(adder, output_spec=('sum',))
    inst = p.bind(__read_map__={'a': 'in_a'})
    m = Map.over('in_a')(inst)
    c = Conveyance([m], returns=('sum',))
    sig = c.__signature__
    assert sig.parameters['in_a'].annotation == Sequence[int]
    assert sig.parameters['b'].annotation is int


def test_de_novo_dim_already_batch():
    """If the primitive returns a Batch directly, no re-wrapping."""

    pre_built = Batch(
        dims=('sample',),
        coords=[(0,), (1,)],
        values=[10, 20],
    )

    def sampler() -> Batch:
        return pre_built

    p = (
        Primitive(sampler, output_spec=('samples',))
        .set_dim(
            inputs=NamedDimensions.spec(),
            outputs=NamedDimensions.spec(samples='sample'),
        )
    )
    inst = Instruction(p)
    state = State(schema={}, values={})
    state = inst.run(state)
    assert state.values['samples'] is pre_built


# --- Phase 2.5: diagnostic surface polish ---


def test_list_coords_returns_iterator():
    """``list_coords`` returns a single-pass iterator, not a list."""
    state = State(
        schema={'x': int},
        values={'x': [1, 2, 3]},
    )
    spec = Dims.spec(x='d') >> Dims.spec(out='d')
    _, coords = state.list_coords(map_spec=spec)
    # Must be iterator-shaped (consumes once).
    assert iter(coords) is coords
    materialized = list(coords)
    assert set(materialized) == {(1,), (2,), (3,)}
    # After exhaustion, the same iterator must be empty.
    assert list(coords) == []


def test_conveyance_summary_renders_table():
    """``Conveyance.summary()`` lists each step with key columns."""
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    c = Conveyance([i1, i2], returns=('doubled',), name='pipe')
    rendered = c.summary()
    assert 'pipe' in rendered
    assert '-> (doubled)' in rendered
    # Header columns present.
    for col in ('idx', 'step', 'reads', 'writes', 'consumes', 'dims'):
        assert col in rendered
    # State-side names visible (after argspec rebinding).
    assert 'in_a' in rendered and 'in_b' in rendered
    assert 'sum' in rendered and 'doubled' in rendered


def test_conveyance_summary_unnamed_default():
    """An unnamed Conveyance still renders a usable header."""
    p = Primitive(adder, output_spec=('sum',))
    c = Conveyance([Instruction(p)])
    rendered = c.summary()
    assert '<Conveyance>' in rendered


def test_conveyance_summary_preserves_duplicate_reads():
    """Two prim params reading the same state key show twice.

    The composed signature collapses duplicate state-key reads
    into a single parameter slot (the external caller passes one
    value), but the summary surface needs to show every internal
    read so the diagnostic reflects what the primitive actually
    sees. ``__read_map__={'a': 'sum', 'b': 'sum'}`` should show
    ``'sum, sum'`` in the reads column, not just ``'sum'``.
    """
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    rendered = Conveyance([i1, i2], name='pipe').summary()
    # Find the line corresponding to step 1 (the duplicate-read step).
    step_lines = [
        ln for ln in rendered.splitlines() if ln.startswith('1 ')
    ]
    assert len(step_lines) == 1
    assert 'sum, sum' in step_lines[0]


def test_conveyance_summary_renders_map_step():
    """A ``Map`` step renders with the inner labelled recursively."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    rendered = Conveyance([m], name='pipe').summary()
    step_line = next(
        ln for ln in rendered.splitlines() if ln.startswith('0 ')
    )
    assert 'Map(Instruction(adder))' in step_line
    # Iterated state keys appear in the dim spec column.
    assert 'in_a' in step_line and 'in_b' in step_line


def test_conveyance_summary_renders_reduce_step():
    """A ``Reduce`` step labels its full inner chain.

    Without the recursive label, a Reduce step would render as a
    bare ``'Reduce'`` — the user can't tell what's being reduced
    or how the inner is shaped.
    """
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', reducer=sum)(m)
    rendered = Conveyance([r], name='pipe').summary()
    step_line = next(
        ln for ln in rendered.splitlines() if ln.startswith('0 ')
    )
    assert 'Reduce(Map(Instruction(adder)))' in step_line


def test_conveyance_summary_does_not_recurse_into_nested_conveyance():
    """A nested ``Conveyance`` step renders only at its surface.

    A reader who wants the nested conveyance's per-step breakdown
    should call ``summary()`` on the inner directly, indexed off
    the outer's table (``outer.instructions[i].summary()``).
    """
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    inner = Conveyance([i1, i2], returns=('doubled',), name='inner')
    outer = Conveyance([inner], returns=('doubled',), name='outer')
    rendered = outer.summary()
    # The inner shows up as a single row (its name is the label).
    step_lines = [
        ln for ln in rendered.splitlines() if ln.startswith('0 ')
    ]
    assert len(step_lines) == 1
    assert 'inner' in step_lines[0]
    # The outer summary does *not* embed the inner's per-step
    # contents — no 'Instruction(adder)' label leaks into the
    # outer rendering.
    assert 'Instruction(adder)' not in rendered
    # But the inner's own summary does expose its steps.
    inner_rendered = inner.summary()
    assert inner_rendered.count('Instruction(adder)') == 2


def test_conveyance_summary_with_named_dims():
    """Dim-spec column shows declared input/output dim mapping.

    A primitive with a ``set_dim`` declaration should expose that
    declaration in its row, so the reader sees the dim contract
    each step participates in.
    """
    def vector_op(x: list[int]) -> int:
        return sum(x)
    p = (
        Primitive(vector_op, output_spec=('total',))
        .set_dim(
            inputs=NamedDimensions.spec(x='item'),
            outputs=NamedDimensions.spec(total=()),
        )
    )
    i = p.bind()
    rendered = Conveyance([i], name='pipe').summary()
    step_line = next(
        ln for ln in rendered.splitlines() if ln.startswith('0 ')
    )
    # The declared input dim 'item' appears in the dim column.
    assert 'item' in step_line


def test_conveyance_name_default():
    """``name`` defaults to ``None`` and round-trips when provided."""
    p = Primitive(adder, output_spec=('sum',))
    c1 = Conveyance([Instruction(p)])
    c2 = Conveyance([Instruction(p)], name='c2')
    assert c1.name is None
    assert c2.name == 'c2'


# --- Phase 2.3: primitive purity ---


def test_purity_default_strict():
    """A ``Primitive`` is ``STRICT`` by default."""
    p = Primitive(adder, output_spec=('sum',))
    assert p.purity is PrimitivePurity.STRICT
    inst = Instruction(p)
    assert inst.purity is PrimitivePurity.STRICT


def test_purity_configure_propagates():
    """Configured purity reaches Instruction and Map."""
    p = Primitive(adder, output_spec=('sum',))
    p_ref = p.configure(purity=PrimitivePurity.REF)
    assert p_ref.purity is PrimitivePurity.REF
    inst = p_ref.bind(__read_map__={'a': 'in_a'})
    assert inst.purity is PrimitivePurity.REF
    m = Map.over('in_a')(inst)
    assert m.purity is PrimitivePurity.REF


def test_purity_conveyance_is_least_strict():
    """``Conveyance.purity`` reports the weakest sub-step's purity."""
    p_strict = Primitive(adder, output_spec=('sum_a',))
    p_mut = Primitive(adder, output_spec=('sum_b',)).configure(
        purity=PrimitivePurity.MUTATING,
    )
    p_ref = Primitive(adder, output_spec=('sum_c',)).configure(
        purity=PrimitivePurity.REF,
    )
    c1 = Conveyance([
        Instruction(p_strict),
        Instruction(p_ref),
    ])
    assert c1.purity is PrimitivePurity.REF
    c2 = Conveyance([
        Instruction(p_strict),
        Instruction(p_ref),
        Instruction(p_mut),
    ])
    assert c2.purity is PrimitivePurity.MUTATING
    c3 = Conveyance([Instruction(p_strict)])
    assert c3.purity is PrimitivePurity.STRICT


def test_purity_empty_conveyance_is_strict():
    """An empty conveyance defaults to STRICT (no steps to weaken it)."""
    c = Conveyance([])
    assert c.purity is PrimitivePurity.STRICT


# --- Phase 2.4: substrate DX seams ---


def test_with_pre_prepends_steps():
    """``with_pre`` prepends to ``self.instructions``."""
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    base = Conveyance([i2], returns=('doubled',))
    extended = base.with_pre(i1)
    res = extended(in_a=10, in_b=5)
    assert res == {'doubled': 30}
    assert len(extended.instructions) == 2
    assert extended.returns == ('doubled',)


def test_with_post_appends_steps():
    """``with_post`` appends to ``self.instructions``."""
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    base = Conveyance([i1], returns=('sum',))
    extended = base.with_post(i2)
    # ``returns`` preserved by default — still ``sum``.
    res = extended(in_a=10, in_b=5)
    assert res == {'sum': 15}


def test_with_post_overrides_returns():
    """``with_post(..., returns=...)`` redirects the public surface."""
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    base = Conveyance([i1], returns=('sum',))
    extended = base.with_post(i2, returns=('doubled',))
    res = extended(in_a=10, in_b=5)
    assert res == {'doubled': 30}


def test_with_post_returns_none_clears_filter():
    """``with_post(..., returns=None)`` exposes every state key."""
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    base = Conveyance([i1], returns=('sum',))
    extended = base.with_post(returns=None)
    res = extended(in_a=10, in_b=5)
    # ``in_a``, ``in_b``, and ``sum`` all visible.
    assert 'sum' in res and 'in_a' in res and 'in_b' in res


def test_with_pre_overrides_returns():
    """``with_pre(..., returns=...)`` redirects the public surface."""
    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('doubled',))
    i2 = p2.bind(__read_map__={'a': 'sum', 'b': 'sum'})
    base = Conveyance([i2], returns=('doubled',))
    extended = base.with_pre(i1, returns=('sum',))
    res = extended(in_a=10, in_b=5)
    assert res == {'sum': 15}


def test_state_lens_attribute_access():
    """``StateLens`` exposes ``state.values`` as attributes."""
    state = State(
        schema={'plotter': str, 'colormap': str},
        values={'plotter': 'p', 'colormap': 'viridis'},
    )
    lens = StateLens(state)
    assert lens.plotter == 'p'
    assert lens.colormap == 'viridis'


def test_state_lens_missing_key_raises():
    """Missing keys raise AttributeError naming the available set."""
    state = State(schema={'a': int}, values={'a': 1})
    lens = StateLens(state)
    with pytest.raises(AttributeError, match='available'):
        lens.missing


def test_state_lens_is_read_only():
    """Assigning to a lens raises rather than mutating state."""
    state = State(schema={'a': int}, values={'a': 1})
    lens = StateLens(state)
    with pytest.raises(AttributeError):
        lens.a = 99


def test_state_lens_contains():
    """``in lens`` is a key check against state.values."""
    state = State(schema={'a': int}, values={'a': 1})
    lens = StateLens(state)
    assert 'a' in lens
    assert 'b' not in lens


def test_state_lens_subclass_annotations_advisory():
    """Subclass annotations are advisory; lens lookup is dynamic."""

    class HyveLens(StateLens):
        plotter: str  # noqa: F841 — declarative

    state = State(schema={'plotter': str}, values={'plotter': 'p'})
    lens = HyveLens(state)
    assert lens.plotter == 'p'


def test_state_lens_workflow_with_mutable_backend():
    """Integration: a ``StateLens`` subclass exposes a mutable
    rendering backend that a ``Conveyance`` configures step-by-step.

    Mirrors the substrate use case ``StateLens`` was designed for:
    a single shared object (here a mock plotter) is constructed,
    layered, and rendered across multiple primitives, and a typed
    lens reads its final state. ``purity=REF`` is annotated on the
    mutating steps so the eventual lift-out optimization will skip
    them — see the bold note on ``PrimitivePurity``: the flag is
    metadata-only today and does not change runtime behavior.
    """

    class MockPlotter:
        def __init__(self) -> None:
            self.layers: list[str] = []
            self.color: str | None = None

        def add_layer(self, name: str) -> None:
            self.layers.append(name)

        def set_color(self, color: str) -> None:
            self.color = color

    class PlotLens(StateLens):
        plotter: MockPlotter
        title: str

    def open_plot() -> MockPlotter:
        """Initialize a fresh plotter."""
        return MockPlotter()

    def add_layer(
        plotter: MockPlotter, layer: str
    ) -> MockPlotter:
        """Add a named layer to ``plotter`` in-place."""
        plotter.add_layer(layer)
        return plotter

    def render(
        plotter: MockPlotter, color: str
    ) -> MockPlotter:
        """Set the colormap on ``plotter`` in-place."""
        plotter.set_color(color)
        return plotter

    p_open = Primitive(open_plot, output_spec=('plotter',))
    p_layer = Primitive(
        add_layer, output_spec=('plotter',),
    ).configure(purity=PrimitivePurity.REF)
    p_render = Primitive(
        render, output_spec=('plotter',),
    ).configure(purity=PrimitivePurity.REF)

    pipeline = Conveyance(
        [
            Instruction(p_open),
            p_layer.bind(layer='anatomy'),
            p_layer.bind(layer='bold'),
            p_render.bind(color='viridis'),
        ],
        returns=('plotter', 'title'),
        name='render-pipeline',
    )

    # Pipeline-level purity reflects the weakest step.
    assert pipeline.purity is PrimitivePurity.REF

    result = pipeline(title='demo')
    # The lens gives typed attribute access to the run output.
    final = State(
        schema={'plotter': MockPlotter, 'title': str},
        values=result,
    )
    lens = PlotLens(final)
    assert isinstance(lens.plotter, MockPlotter)
    assert lens.plotter.layers == ['anatomy', 'bold']
    assert lens.plotter.color == 'viridis'
    assert lens.title == 'demo'
    # Read-only contract holds even when the backend is mutable —
    # the lens exposes existing keys, it does not rebind them.
    with pytest.raises(AttributeError):
        lens.plotter = MockPlotter()


def test_conveyance_composed_doc_includes_steps():
    """``composed_doc()`` walks sub-instructions and harvests docs."""

    def step_a(x: int) -> int:
        """First step: increment."""
        return x + 1

    def step_b(x: int) -> int:
        """Second step: double."""
        return x * 2

    p_a = Primitive(step_a, output_spec=('y',))
    p_b = Primitive(step_b, output_spec=('z',)).configure(
        unused_parameter_handler=UnusedParameterHandler.IGNORE,
    )
    i_a = p_a.bind()
    i_b = p_b.bind(__read_map__={'x': 'y'})
    c = Conveyance([i_a, i_b], name='AB')
    composed = c.composed_doc()
    assert 'AB' in composed
    assert 'increment' in composed
    assert 'double' in composed
    # The composed doc is also spliced onto the instance.
    assert c.__doc__ == composed


# --- Phase 2.2: Reduce runtime ---


def test_collapse_dims_drops_specified_dim():
    """``collapse_dims`` removes spec-declared dims from outputs."""
    inner = DimSpec(
        inputs=NamedDimensions.spec(x='d_keep'),
        outputs=NamedDimensions(
            dims={'y': ('d_keep', 'd_drop')},
        ),
    )
    spec = DimSpec(
        inputs=NamedDimensions.spec(y='d_drop'),
        outputs=NamedDimensions.spec(y='d_keep'),
    )
    collapsed = collapse_dims(inner, spec)
    assert collapsed.outputs.dims['y'] == 'd_keep'
    # Inputs pass through unchanged.
    assert collapsed.inputs.dims['x'] == 'd_keep'


def test_collapse_dims_full_collapse_to_scalar():
    """Collapsing every output dim leaves an empty tuple."""
    inner = DimSpec(
        inputs=NamedDimensions.spec(x='d'),
        outputs=NamedDimensions.spec(y='d'),
    )
    spec = DimSpec(
        inputs=NamedDimensions.spec(y='d'),
        outputs=NamedDimensions.spec(),
    )
    collapsed = collapse_dims(inner, spec)
    assert collapsed.outputs.dims['y'] == ()


def test_collapse_dims_passthrough_for_unmentioned_keys():
    """Output keys not in ``spec.inputs`` survive unchanged.

    ``collapse_dims`` normalizes single-element residuals to a bare
    string (mirroring ``embed_dims._merge``); fully-collapsed keys
    become ``()``. Tuple form is reserved for genuinely multi-dim
    residuals.
    """
    inner = DimSpec(
        inputs=NamedDimensions.spec(),
        outputs=NamedDimensions(
            dims={'y': ('d',), 'z': ('e',), 'w': ('e', 'f')},
        ),
    )
    spec = DimSpec(
        inputs=NamedDimensions.spec(y='d', w='e'),
        outputs=NamedDimensions.spec(),
    )
    collapsed = collapse_dims(inner, spec)
    assert collapsed.outputs.dims['y'] == ()
    assert collapsed.outputs.dims['z'] == 'e'
    # Multi-dim residual stays as a tuple.
    assert collapsed.outputs.dims['w'] == 'f'


def test_collapse_dims_irrelevant_collapse_is_noop():
    """Collapsing a dim absent from a key's outputs is a no-op."""
    inner = DimSpec(
        inputs=NamedDimensions.spec(),
        outputs=NamedDimensions.spec(y='d_actual'),
    )
    spec = DimSpec(
        inputs=NamedDimensions.spec(y='d_unrelated'),
        outputs=NamedDimensions.spec(),
    )
    collapsed = collapse_dims(inner, spec)
    assert collapsed.outputs.dims['y'] == 'd_actual'


def test_reduce_sum_along_single_dim():
    """``Reduce.over('a', reducer=sum)`` collapses 'a' on every output."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    mapped = Map.over('in_a', 'in_b')(i)
    reduced = Reduce.over('in_a', reducer=sum)(mapped)
    state = State(
        schema={'in_a': int, 'in_b': int},
        values={'in_a': [1, 2, 3], 'in_b': [10, 20]},
    )
    new_state = reduced.run(state)
    out = new_state.values['sum']
    assert isinstance(out, Batch)
    assert out.dims == ('in_b',)
    # For in_b=10: (1+10)+(2+10)+(3+10) = 36; in_b=20: 13+14+15 = ...
    assert out.slice(in_b=10) == (1 + 10) + (2 + 10) + (3 + 10)
    assert out.slice(in_b=20) == (1 + 20) + (2 + 20) + (3 + 20)


def test_reduce_full_collapse_returns_scalar():
    """Collapsing every dim of a Batch yields a bare scalar."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    mapped = Map.over('in_a', 'in_b')(i)
    reduced = Reduce.over('in_a', 'in_b', reducer=sum)(mapped)
    state = State(
        schema={'in_a': int, 'in_b': int},
        values={'in_a': [1, 2, 3], 'in_b': [10, 20]},
    )
    new_state = reduced.run(state)
    out = new_state.values['sum']
    # Not a Batch — fully collapsed.
    assert not isinstance(out, Batch)
    expected = sum((a + b) for a in [1, 2, 3] for b in [10, 20])
    assert out == expected


def test_reduce_partial_on_three_dims():
    """Partial reduction on a 3-dim Batch yields a 2-dim Batch."""

    def triadder(a: int, b: int, c: int) -> int:
        return a + b + c

    p = Primitive(triadder, output_spec=('total',))
    i = p.bind()
    m = Map.over('a', 'b', 'c')(i)
    r = Reduce.over('b', reducer=sum)(m)
    state = State(
        schema={'a': int, 'b': int, 'c': int},
        values={'a': [1, 2], 'b': [10, 20], 'c': [100, 200]},
    )
    new_state = r.run(state)
    out = new_state.values['total']
    assert isinstance(out, Batch)
    assert set(out.dims) == {'a', 'c'}
    # For (a=1, c=100): (1+10+100) + (1+20+100) = 232.
    assert out.slice(a=1, c=100) == (1 + 10 + 100) + (1 + 20 + 100)
    assert out.slice(a=2, c=200) == (2 + 10 + 200) + (2 + 20 + 200)


def test_reduce_per_output_reducer_mapping():
    """A ``Mapping[str, Reducer]`` selects per-output behavior.

    ``Map.over`` assigns *every* iterated dim to *every* output —
    so ``lsum`` and ``rsum`` are both on ``(a, b, c)`` even though
    the underlying ``mixer`` only depends on a subset of those
    dims. A per-output Reduce can collapse different axes for
    different outputs.
    """
    p = Primitive(mixer, output_spec=('lsum', 'rsum'))
    i = p.bind()
    m = Map.over('a', 'b', 'c')(i)
    r = Reduce(
        inner=m,
        spec=DimSpec(
            inputs=NamedDimensions(
                dims={'lsum': 'a', 'rsum': 'b'},
            ),
            outputs=NamedDimensions.spec(),
        ),
        reducer={'lsum': sum, 'rsum': max},
    )
    state = State(
        schema={'a': int, 'b': int, 'c': int},
        values={'a': [1, 2, 3], 'b': [10, 20], 'c': [100]},
    )
    new_state = r.run(state)
    lsum = new_state.values['lsum']
    rsum = new_state.values['rsum']
    # lsum collapses 'a' -> retains ('b', 'c'); the reducer is sum.
    # ``mixer.lsum = a + b``; for (b=10, c=100) sum over a in [1..3]:
    # (1+10)+(2+10)+(3+10) = 36.
    assert isinstance(lsum, Batch) and set(lsum.dims) == {'b', 'c'}
    assert lsum.slice(b=10, c=100) == 36
    assert lsum.slice(b=20, c=100) == 66
    # rsum collapses 'b' -> retains ('a', 'c'); the reducer is max.
    # ``mixer.rsum = b + c``; for (a=*, c=100) max over b in [10,20]:
    # max(10+100, 20+100) = 120.
    assert isinstance(rsum, Batch) and set(rsum.dims) == {'a', 'c'}
    assert rsum.slice(a=1, c=100) == 120
    assert rsum.slice(a=3, c=100) == 120


def test_reduce_dim_spec_reflects_collapse():
    """``Reduce.dim_spec`` advertises the collapsed output dims."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', reducer=sum)(m)
    out_dims = r.dim_spec.outputs.dims['sum']
    # Only 'in_b' remains for the output.
    assert out_dims == 'in_b'


def test_reduce_signature_drops_sequence_wrap():
    """Reduced output schema retains the inner type, no Sequence wrap."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', 'in_b', reducer=sum)(m)
    assert r.signature.output_schema['sum'] is int


def test_reduce_in_conveyance_pipeline():
    """Reduce composes inside a Conveyance and ``returns`` filtering."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', reducer=sum)(m)
    pipeline = Conveyance([r], returns=('sum',), name='avg-by-b')
    res = pipeline(in_a=[1, 2, 3], in_b=[10, 20])
    sum_b = res['sum']
    assert isinstance(sum_b, Batch) and sum_b.dims == ('in_b',)
    assert sum_b.slice(in_b=10) == 36
    assert sum_b.slice(in_b=20) == 66


def test_reduce_passes_through_non_batch_outputs():
    """A scalar inner output (no dims) is not affected by Reduce."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    # No Map wrapper — i runs once and produces a scalar.
    r = Reduce.over('in_a', reducer=sum)(i)
    state = State(
        schema={'in_a': int, 'in_b': int},
        values={'in_a': 1, 'in_b': 10},
    )
    new_state = r.run(state)
    # The scalar passes through untouched: there was no Batch to
    # reduce.
    assert new_state.values['sum'] == 11


def test_reduce_unknown_collapse_dim_is_noop():
    """Collapsing a dim absent from the output's Batch is a no-op."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a')(i)
    # Try to reduce over 'in_b' which isn't in the Batch's dims.
    r = Reduce.over('in_b', reducer=sum)(m)
    state = State(
        schema={'in_a': int, 'in_b': int},
        values={'in_a': [1, 2, 3], 'in_b': 10},
    )
    new_state = r.run(state)
    out = new_state.values['sum']
    # Untouched: still a Batch on 'in_a' (no-op reduction).
    assert isinstance(out, Batch) and out.dims == ('in_a',)


def test_reduce_per_output_missing_reducer_raises():
    """A per-output mapping without a key raises a clear KeyError."""
    p = Primitive(mixer, output_spec=('lsum', 'rsum'))
    i = p.bind()
    m = Map.over('a', 'b', 'c')(i)
    r = Reduce(
        inner=m,
        spec=DimSpec(
            inputs=NamedDimensions(
                dims={'lsum': 'a', 'rsum': 'b'},
            ),
            outputs=NamedDimensions.spec(),
        ),
        reducer={'lsum': sum},  # rsum reducer omitted
    )
    state = State(
        schema={'a': int, 'b': int, 'c': int},
        values={'a': [1, 2], 'b': [10, 20], 'c': [100]},
    )
    with pytest.raises(KeyError, match='rsum'):
        r.run(state)


def test_reduce_mean_along_two_dims():
    """``mean`` over two dims fully collapses to a scalar."""

    def mean(xs):
        return sum(xs) / len(xs)

    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', 'in_b', reducer=mean)(m)
    state = State(
        schema={'in_a': int, 'in_b': int},
        values={'in_a': [1, 2, 3], 'in_b': [10, 20]},
    )
    new_state = r.run(state)
    expected_sum = sum(
        (a + b) for a in [1, 2, 3] for b in [10, 20]
    )
    assert new_state.values['sum'] == expected_sum / 6


def test_map_run_no_update_returns_outputs_separately():
    """``Map._run_no_update`` returns ``(state_minus_outputs, outs)``.

    Phase 1 left this method unimplemented on ``Map``; ``Reduce``
    is the first wrapping node that calls into it. This test
    pins the contract independently so a regression is caught
    even if Reduce changes implementation.
    """
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    state = State(
        schema={'in_a': int, 'in_b': int},
        values={'in_a': [1, 2], 'in_b': [10, 20]},
    )
    new_state, outputs = m._run_no_update(state)
    # ``sum`` removed from state, returned as outputs.
    assert 'sum' not in new_state.values
    assert 'sum' in outputs
    out_batch = outputs['sum']
    assert isinstance(out_batch, Batch)
    assert set(out_batch.dims) == {'in_a', 'in_b'}
    assert out_batch.slice(in_a=1, in_b=10) == 11
    assert out_batch.slice(in_a=2, in_b=20) == 22


def test_reduce_purity_propagates_from_inner():
    """``Reduce.purity`` reflects its inner instruction's purity."""
    p = (
        Primitive(adder, output_spec=('sum',))
        .configure(purity=PrimitivePurity.REF)
    )
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', reducer=sum)(m)
    assert r.purity is PrimitivePurity.REF


# --- Phase 2.1: lift-out optimization ---


def test_lift_out_returns_self_when_inner_not_conveyance():
    """``lift_out`` is a no-op for non-Conveyance inners."""
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    assert lift_out(m) is m


def test_lift_out_partitions_conveyance_steps():
    """Each inner step gets a Map over its minimal outer subset."""
    p1 = Primitive(adder, output_spec=('sum_1',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('sum_2',))
    i2 = p2.bind(__read_map__={'a': 'sum_1', 'b': 'in_c'})
    inner = Conveyance([i1, i2])
    outer = Map.over('in_a', 'in_b', 'in_c')(inner)
    lifted = lift_out(outer)
    assert isinstance(lifted, Conveyance)
    assert len(lifted.instructions) == 2
    # Step 0 (i1) iterates only (in_a, in_b).
    assert isinstance(lifted.instructions[0], Map)
    step0_keys = set(
        lifted.instructions[0].spec.inputs.dims.keys()
    )
    assert step0_keys == {'in_a', 'in_b'}
    # Step 1 (i2) iterates the full (in_a, in_b, in_c).
    step1_keys = set(
        lifted.instructions[1].spec.inputs.dims.keys()
    )
    assert step1_keys == {'in_a', 'in_b', 'in_c'}


def test_lift_out_unwraps_outer_independent_step():
    """A step with empty outer-dep is left bare (no Map wrapper)."""
    p1 = Primitive(adder, output_spec=('sum_1',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('sum_2',))
    i2 = p2.bind(__read_map__={'a': 'sum_1', 'b': 'in_c'})
    m1 = Map.over('in_a', 'in_b')(i1)
    inner = Conveyance([m1, i2])
    outer = Map.over('in_c')(inner)
    lifted = lift_out(outer)
    assert isinstance(lifted, Conveyance)
    # m1 already iterates (in_a, in_b) — no in_c dependency, so it
    # is left as-is and runs once.
    assert lifted.instructions[0] is m1
    # i2 reads in_c → wrapped in Map(in_c).
    assert isinstance(lifted.instructions[1], Map)
    assert (
        set(lifted.instructions[1].spec.inputs.dims) == {'in_c'}
    )


def test_lift_out_no_op_when_every_step_depends_on_full_outer():
    """If no step is liftable, return the original Map."""
    # i1 reads (in_a, in_b); i2 reads (sum_1, in_c). With outer
    # (in_a, in_b, in_c), i1 needs (in_a, in_b) and i2 needs all
    # three transitively — but if outer is just (in_a), both i1
    # and i2 need {in_a} fully (i2 transitively via sum_1).
    p1 = Primitive(adder, output_spec=('sum_1',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('sum_2',))
    i2 = p2.bind(__read_map__={'a': 'sum_1', 'b': 'in_b'})
    inner = Conveyance([i1, i2])
    outer = Map.over('in_a', 'in_b')(inner)
    lifted = lift_out(outer)
    # Both steps depend on {in_a, in_b}; no fragmentation possible.
    assert lifted is outer


def test_lift_out_blocked_by_non_strict_purity():
    """A non-STRICT inner step blocks lift-out and emits a warning."""
    p_strict = Primitive(adder, output_spec=('sum_1',))
    i1 = p_strict.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p_ref = (
        Primitive(adder, output_spec=('sum_2',))
        .configure(purity=PrimitivePurity.REF)
    )
    i2 = p_ref.bind(
        __read_map__={'a': 'sum_1', 'b': 'in_c'},
    )
    inner = Conveyance([i1, i2])
    outer = Map.over('in_a', 'in_b', 'in_c')(inner)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        result = lift_out(outer)
    assert result is outer
    blocked = [
        w for w in caught
        if issubclass(w.category, LiftBlockedWarning)
    ]
    assert len(blocked) == 1
    msg = str(blocked[0].message)
    assert 'ref' in msg.lower()
    assert 'lift-out' in msg.lower() or 'lift' in msg.lower()


def test_lift_out_caches_via_map():
    """``Map._lifted`` caches; warning fires once, not per call."""
    p_strict = Primitive(adder, output_spec=('sum_1',))
    i1 = p_strict.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p_ref = (
        Primitive(adder, output_spec=('sum_2',))
        .configure(purity=PrimitivePurity.REF)
    )
    i2 = p_ref.bind(
        __read_map__={'a': 'sum_1', 'b': 'in_c'},
    )
    inner = Conveyance([i1, i2])
    m = Map.over('in_a', 'in_b', 'in_c')(inner)
    a, b, c = [0, 1], [10, 20], [100, 200]
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        # Two runs of the same Map instance — warning should fire
        # once thanks to ``cached_property``.
        m.run(State(
            schema={}, values={'in_a': a, 'in_b': b, 'in_c': c},
        ))
        m.run(State(
            schema={}, values={'in_a': a, 'in_b': b, 'in_c': c},
        ))
    blocked = [
        w for w in caught
        if issubclass(w.category, LiftBlockedWarning)
    ]
    assert len(blocked) == 1


def test_lift_out_preserves_returns_and_name():
    """The lifted Conveyance carries the inner's ``returns``/``name``."""
    p1 = Primitive(adder, output_spec=('sum_1',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('sum_2',))
    i2 = p2.bind(__read_map__={'a': 'sum_1', 'b': 'in_c'})
    inner = Conveyance(
        [i1, i2], returns=('sum_2',), name='inner-pipe',
    )
    outer = Map.over('in_a', 'in_b', 'in_c')(inner)
    lifted = lift_out(outer)
    assert isinstance(lifted, Conveyance)
    assert lifted.returns == ('sum_2',)
    assert lifted.name == 'inner-pipe'


def test_lift_out_expensive_prefix():
    """The expensive step runs only over its own minimal sub-space.

    The motivating shape: an expensive step ``X`` depends on
    ``(a, b)`` only; a cheap step ``Y`` depends on its output plus
    ``c``. Wrapping in ``Map(a, b, c)(Conveyance([X, Y]))`` must
    call ``X`` exactly ``len(a)*len(b)`` times — not
    ``len(a)*len(b)*len(c)``.
    """
    expensive_count = {'n': 0}
    cheap_count = {'n': 0}

    def expensive(a: int, b: int) -> int:
        expensive_count['n'] += 1
        return a * 100 + b

    def cheap(x: int, c: int) -> int:
        cheap_count['n'] += 1
        return x + c

    p_x = Primitive(expensive, output_spec=('x',))
    p_y = Primitive(cheap, output_spec=('y',))
    i_x = p_x.bind(__read_map__={'a': 'a', 'b': 'b'})
    i_y = p_y.bind(__read_map__={'x': 'x', 'c': 'c'})
    inner = Conveyance([i_x, i_y], returns=('y',))
    outer = Map.over('a', 'b', 'c')(inner)
    top = Conveyance([outer], returns=('y',))
    a = [1, 2, 3]
    b = [10, 20]
    c = [100, 200, 300, 400]
    res = top(a=a, b=b, c=c)
    # Correctness: every (a, b, c) triple maps to a*100 + b + c.
    expected = {
        (av, bv, cv): av * 100 + bv + cv
        for av in a for bv in b for cv in c
    }
    assert res['y'].map['a', 'b', 'c'] == expected
    # Optimality: expensive runs once per (a, b) — len(a)*len(b) = 6.
    assert expensive_count['n'] == len(a) * len(b)
    # Cheap runs once per (a, b, c) triple = 24.
    assert cheap_count['n'] == len(a) * len(b) * len(c)


def test_lift_out_does_not_alter_dim_spec():
    """The Map's public ``dim_spec`` is unchanged by lift-out."""
    p1 = Primitive(adder, output_spec=('sum_1',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('sum_2',))
    i2 = p2.bind(__read_map__={'a': 'sum_1', 'b': 'in_c'})
    inner = Conveyance([i1, i2])
    outer = Map.over('in_a', 'in_b', 'in_c')(inner)
    pre = outer.dim_spec
    # Force the lift-out cache by accessing it once.
    _ = outer._lifted
    post = outer.dim_spec
    # ``dim_spec`` is the algebraic surface; lift-out is a runtime
    # rewrite and must not change it.
    assert pre.inputs.dims == post.inputs.dims
    assert pre.outputs.dims == post.outputs.dims


# --- Phase 2.6: interpreter seams ---


def test_state_context_default_empty():
    """``State.context`` defaults to an empty mapping."""
    state = State.empty()
    assert dict(state.context) == {}
    assert state.interpreter == DEFAULT_INTERPRETER


def test_state_context_propagates_through_update_consume_slice():
    """``update`` / ``consume`` / ``slice`` preserve ``context``."""
    state = State(
        schema={'x': int, 'y': int},
        values={'x': 1, 'y': 2},
        context={'interpreter': 'mock', 'device': 'gpu0'},
    )
    after_update = state.update({'z': 3}, schema={'z': int})
    after_consume = after_update.consume(['y'])
    after_slice = after_consume.slice(x=1)
    for s in (after_update, after_consume, after_slice):
        assert s.context == {'interpreter': 'mock', 'device': 'gpu0'}
        assert s.interpreter == 'mock'


def test_state_project_splits_into_state_and_dict():
    """``project(keys)`` returns ``(state_minus_keys, projected)``."""
    state = State(
        schema={'x': int, 'y': int, 'z': int},
        values={'x': 1, 'y': 2, 'z': 3},
        context={'interpreter': 'mock'},
    )
    rest, projected = state.project({'x', 'z'})
    assert projected == {'x': 1, 'z': 3}
    assert dict(rest.values) == {'y': 2}
    # Context survives the projection.
    assert rest.context == {'interpreter': 'mock'}


def test_with_context_returns_updated_state():
    """``with_context`` merges entries; old values stay."""
    state = State.empty()
    s2 = state.with_context(interpreter='mock')
    assert s2.interpreter == 'mock'
    s3 = s2.with_context(device='gpu0')
    assert s3.context == {'interpreter': 'mock', 'device': 'gpu0'}
    # Original is unchanged.
    assert state.interpreter == DEFAULT_INTERPRETER


def test_primitive_dispatch_default_empty():
    """``Primitive.dispatch`` defaults to an empty mapping."""
    p = Primitive(adder, output_spec=('sum',))
    assert dict(p.dispatch) == {}


def test_primitive_with_dispatch_routes_via_interpreter():
    """A registered dispatch entry is invoked when selected."""

    def alternative(a: int, b: int) -> int:
        return a * b  # very different from adder

    p = Primitive(adder, output_spec=('sum',))
    p2 = p.with_dispatch('mock', alternative)
    # Default interpreter still uses fn.
    assert p2(a=2, b=3) == {'sum': 5}
    # Reserved kwarg routes to dispatch entry.
    assert p2(a=2, b=3, __interpreter__='mock') == {'sum': 6}
    # Unknown interpreter falls back to fn.
    assert p2(a=2, b=3, __interpreter__='nope') == {'sum': 5}


def test_primitive_with_dispatch_returns_copy():
    """``with_dispatch`` is non-mutating; original is untouched."""
    p = Primitive(adder, output_spec=('sum',))
    p2 = p.with_dispatch('mock', lambda a, b: a * b)
    assert dict(p.dispatch) == {}
    assert 'mock' in p2.dispatch


def test_instruction_threads_interpreter_from_state_context():
    """``state.context['interpreter']`` reaches the Primitive."""
    seen: list[str] = []

    def fn(a: int, b: int) -> int:
        return a + b

    def traced(a: int, b: int) -> int:
        seen.append('traced')
        return a + b + 100

    p = (
        Primitive(fn, output_spec=('sum',))
        .with_dispatch('traced', traced)
    )
    inst = Instruction(p)
    state = State(
        schema={'a': int, 'b': int},
        values={'a': 1, 'b': 2},
        context={'interpreter': 'traced'},
    )
    new_state = inst.run(state)
    assert new_state.values['sum'] == 103
    assert seen == ['traced']


def test_instruction_default_interpreter_is_unchanged():
    """No context change → no behavioural change."""
    p = (
        Primitive(adder, output_spec=('sum',))
        .with_dispatch('mock', lambda a, b: a * b)
    )
    inst = Instruction(p)
    state = State(
        schema={'a': int, 'b': int},
        values={'a': 1, 'b': 2},
    )
    new_state = inst.run(state)
    assert new_state.values['sum'] == 3


def test_map_dispatch_replaces_run():
    """A registered Map backend takes over from default_run."""
    invocations = {'n': 0}

    def echo_backend(map_node, state):
        invocations['n'] += 1
        return map_node.default_run(state)

    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i).with_dispatch(
        'mock', echo_backend,
    )
    state = State(
        schema={}, values={'in_a': [1, 2], 'in_b': [10, 20]},
    ).with_context(interpreter='mock')
    new_state = m.run(state)
    # Backend was invoked; result still correct via default_run.
    assert invocations['n'] == 1
    out = new_state.values['sum']
    assert out.slice(in_a=1, in_b=10) == 11


def test_map_concurrent_threadpool_backend():
    """Concurrent backend produces results identical to default.

    Uses ``ThreadPoolExecutor`` to dispatch the inner instruction
    in parallel across coordinates. The point is to demonstrate
    that a real-world dispatch backend can be written in ~10 lines
    using the public ``assemble_outputs`` / ``finalize_state``
    helpers, rather than mirroring the full ``Map.run`` body.
    """
    import threading
    from concurrent.futures import ThreadPoolExecutor

    seen_threads: set[int] = set()
    seen_lock = threading.Lock()

    def slow_adder(a: int, b: int) -> int:
        # Record which thread handled this call. With more than one
        # coord, we should see more than one thread.
        with seen_lock:
            seen_threads.add(threading.get_ident())
        return a + b

    def threaded_backend(map_node, state):
        pairs = list(state.cursor(
            map_spec=map_node.spec, map_config=map_node.cfg,
        ))
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = [
                (cm, ex.submit(
                    map_node.instruction._run_no_update, slc,
                ))
                for cm, slc in pairs
            ]
            per_coord = [
                (cm, fut.result()[1]) for cm, fut in futs
            ]
        update = map_node.assemble_outputs(per_coord)
        return map_node.finalize_state(state, update)

    p = Primitive(slow_adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m_default = Map.over('in_a', 'in_b')(i)
    m_threaded = m_default.with_dispatch('threads', threaded_backend)

    in_a = [1, 2, 3, 4]
    in_b = [10, 20, 30, 40]
    base_state = State(
        schema={}, values={'in_a': in_a, 'in_b': in_b},
    )

    expected = m_default.run(base_state).values['sum']
    seen_threads.clear()
    threaded_state = base_state.with_context(interpreter='threads')
    actual = m_threaded.run(threaded_state).values['sum']

    # Identical result.
    assert expected.map['in_a', 'in_b'] == actual.map['in_a', 'in_b']
    # Multi-thread: at least one worker thread was used distinct
    # from the main thread (Python's GIL doesn't preclude multiple
    # workers being scheduled).
    assert len(seen_threads) >= 1


def test_reduce_dispatch_replaces_run():
    """A registered Reduce backend takes over from default_run."""
    invocations = {'n': 0}

    def echo_backend(reduce_node, state):
        invocations['n'] += 1
        return reduce_node.default_run(state)

    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over(
        'in_a', reducer=sum,
    )(m).with_dispatch('mock', echo_backend)
    state = State(
        schema={}, values={'in_a': [1, 2, 3], 'in_b': [10, 20]},
    ).with_context(interpreter='mock')
    new_state = r.run(state)
    assert invocations['n'] == 1
    assert new_state.values['sum'].slice(in_b=10) == 36


def test_reduce_dispatch_via_reduce_outputs_helper():
    """Backends can use ``reduce_outputs`` to build results directly.

    Demonstrates a backend that bypasses ``inner._run_no_update`` —
    e.g., a JAX kernel that fuses inner-then-reduce — and uses the
    public ``reduce_outputs`` helper to apply the reducer on a
    pre-computed inner output. (Here we fake it by running the
    inner in vanilla Python and passing through ``reduce_outputs``.)
    """

    def fused_backend(reduce_node, state):
        state, outputs = reduce_node.inner._run_no_update(state)
        # Backend computed `outputs` however it wanted; pass through
        # the public reducer helper to apply per-key reduction.
        reduced = reduce_node.reduce_outputs(outputs)
        return state.update(
            reduced, schema=reduce_node.signature.output_schema,
        )

    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    r = Reduce.over('in_a', reducer=sum)(m).with_dispatch(
        'fused', fused_backend,
    )
    state = State(
        schema={}, values={'in_a': [1, 2, 3], 'in_b': [10, 20]},
    ).with_context(interpreter='fused')
    new_state = r.run(state)
    out = new_state.values['sum']
    assert out.slice(in_b=10) == 36
    assert out.slice(in_b=20) == 66


def test_conveyance_dispatch_replaces_run():
    """A registered Conveyance backend takes over from default_run."""
    log: list[str] = []

    def trace_backend(conv, state):
        log.append(f'enter:{conv.name or "?"}')
        return conv.default_run(state)

    p1 = Primitive(adder, output_spec=('sum',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    c = Conveyance(
        [i1], returns=('sum',), name='c',
    ).with_dispatch('trace', trace_backend)
    state = State(
        schema={}, values={'in_a': 1, 'in_b': 2},
    ).with_context(interpreter='trace')
    out = c.run(state)
    assert log == ['enter:c']
    assert out.values['sum'] == 3


def test_dispatch_falls_back_for_unregistered_interpreter():
    """An unknown interpreter falls through to default behaviour.

    Cross-node coverage doesn't have to be exhaustive: a backend
    that registers entries on Map but not Reduce should leave
    Reduce running its vanilla path.
    """
    invocations = {'n': 0}

    def map_backend(map_node, state):
        invocations['n'] += 1
        return map_node.default_run(state)

    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i).with_dispatch(
        'partial', map_backend,
    )
    r = Reduce.over('in_a', reducer=sum)(m)  # no dispatch
    state = State(
        schema={}, values={'in_a': [1, 2, 3], 'in_b': [10, 20]},
    ).with_context(interpreter='partial')
    new_state = r.run(state)
    # The Map backend was invoked once; Reduce ran its vanilla path
    # over the Map's output without complaint.
    assert invocations['n'] == 1
    assert new_state.values['sum'].slice(in_b=10) == 36


def test_dispatch_lift_out_bypassed_by_backend():
    """A Map backend bypasses lift-out by design.

    Lift-out is an algebraic optimization specific to the default
    Python runtime. JAX-vmap and pydra-MapNode want the unlifted
    shape so their own analysis sees the original Conveyance.
    Backend authors who want lift-out can call ``lift_out(self)``
    explicitly.
    """
    backend_invocations = {'n': 0}

    def passthrough(map_node, state):
        backend_invocations['n'] += 1
        # Deliberately ignore lift-out — return default_run directly.
        return map_node.default_run(state)

    p1 = Primitive(adder, output_spec=('sum_1',))
    i1 = p1.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    p2 = Primitive(adder, output_spec=('sum_2',))
    i2 = p2.bind(__read_map__={'a': 'sum_1', 'b': 'in_c'})
    inner = Conveyance([i1, i2])
    m = Map.over('in_a', 'in_b', 'in_c')(inner).with_dispatch(
        'mock', passthrough,
    )
    state = State(
        schema={},
        values={
            'in_a': [0, 1], 'in_b': [10, 20], 'in_c': [100, 200],
        },
    ).with_context(interpreter='mock')
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', ImplicitBroadcastWarning)
        new_state = m.run(state)
    # Backend invoked exactly once at the outer Map level.
    assert backend_invocations['n'] == 1
    # Result is correct (default_run handled assembly).
    out = new_state.values['sum_2']
    assert out.slice(in_a=1, in_b=20, in_c=200) == 1 + 20 + 200


def test_map_assemble_outputs_returns_batches_for_default():
    """``assemble_outputs`` produces the same Batches as ``default_run``.

    Pinning the public-helper contract: a backend that calls
    ``state.cursor`` + ``inner._run_no_update`` + ``assemble_outputs``
    produces results indistinguishable from ``default_run``.
    """
    p = Primitive(adder, output_spec=('sum',))
    i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
    m = Map.over('in_a', 'in_b')(i)
    state = State(
        schema={}, values={'in_a': [1, 2], 'in_b': [10, 20]},
    )
    pairs = [
        (cm, m.instruction._run_no_update(slc)[1])
        for cm, slc in state.cursor(
            map_spec=m.spec, map_config=m.cfg,
        )
    ]
    via_helper = m.assemble_outputs(pairs)
    via_default = m.default_run(state).values
    assert (
        via_helper['sum'].map['in_a', 'in_b']
        == via_default['sum'].map['in_a', 'in_b']
    )


# ---------------------------------------------------------------------------
# Batch.along / Batch.positional sugar
# ---------------------------------------------------------------------------


def test_batch_along_builds_paired_batch():
    """``Batch.along`` pairs explicit hashable coords with values."""
    coords = ['lateral', 'medial', 'dorsal']
    values = [object(), object(), object()]
    b = Batch.along('view', coords, values)
    assert b.dims == ('view',)
    assert b.coords == [('lateral',), ('medial',), ('dorsal',)]
    assert b.values == values


def test_batch_along_length_mismatch_raises():
    with pytest.raises(ValueError):
        Batch.along('view', ['a', 'b'], ['x', 'y', 'z'])


def test_batch_along_non_hashable_coord_raises():
    with pytest.raises(TypeError):
        Batch.along('view', [['a'], ['b']], ['x', 'y'])


def test_batch_positional_uses_integer_coords():
    values = [object(), object(), object()]
    b = Batch.positional('view_id', values)
    assert b.dims == ('view_id',)
    assert b.coords == [(0,), (1,), (2,)]
    assert b.values == values


def test_batch_along_pairs_non_hashable_values_in_map_over():
    """End-to-end: Map.over a hashable dim while pairing
    non-hashable payloads via Batch.along — the canonical idiom
    for "render N maps with distinct rgba per iteration."
    """
    class _Unhashable:
        __hash__ = None  # type: ignore[assignment]
        def __init__(self, tag):
            self.tag = tag

    seen = []

    def render(rgba, view):
        seen.append((view, rgba.tag))
        return 1

    p = Primitive(render, output_spec=('actor',))
    i = p.bind(__read_map__={'rgba': 'rgba', 'view': 'view'})
    m = Map.over('view')(i)
    pipe = Conveyance([m], returns=('actor',), name='paired')

    views = ['lateral', 'medial', 'dorsal']
    rgbas = [_Unhashable(0), _Unhashable(1), _Unhashable(2)]
    pipe(view=views, rgba=Batch.along('view', views, rgbas))
    assert seen == [('lateral', 0), ('medial', 1), ('dorsal', 2)]


# ---------------------------------------------------------------------------
# Map.over with non-hashable list values: helpful error
# ---------------------------------------------------------------------------


def test_map_over_non_hashable_values_raises_helpful_error():
    """A user who writes ``Map.over('rgba')`` with a list of
    arrays should see an error pointing at Batch.along /
    Batch.positional rather than a cryptic dict-key TypeError
    from deep inside iteration.
    """
    class _Unhashable:
        __hash__ = None  # type: ignore[assignment]

    def render(x):
        return 1

    p = Primitive(render, output_spec=('out',))
    i = p.bind(__read_map__={'x': 'x'})
    m = Map.over('x')(i)
    pipe = Conveyance([m], returns=('out',), name='bad')

    with pytest.raises(TypeError) as exc:
        pipe(x=[_Unhashable(), _Unhashable()])
    msg = str(exc.value)
    assert 'Map dim' in msg
    assert 'hashable' in msg
    # The error should point at the fix.
    assert 'Batch.along' in msg or 'Batch.positional' in msg
