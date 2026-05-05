
import pytest
import warnings
import inspect
from itertools import product
from typing import Any, Dict, Optional
from conveyant.core import (
    MapConfig,
    WeaveType,
    NamedDimensions,
    NamedDimensions as Dims,
    DimSpec,
    Batch,
    Primitive,
    ArgumentSpec,
    Instruction,
    Conveyance,
    State,
    Map,
    compose_signature,
    compose_dims,
    embed_dims,
    ResolvedIncompleteStateHandler,
    UnusedParameterHandler,
    PrimitiveConfig,
    TypeCollisionHandler,
    IndeterminateOutputSpecHandler,
    VariadicKWHandler,
    FallbackToDefault,
    IncompleteStateError,
    ImplicitBroadcastWarning,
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
    runs once per ``(a, b, c)`` triple. Case 1 (steps Map'd at the
    optimal granularity) hits 36 calls. Cases 2 / 3 / 4 will hit
    higher counts until the lift-out optimization lands — see
    ``DESIGN_LIFT_OUT.md``. This test asserts result correctness in
    all four; the strict call-count assertions for 2 / 3 / 4 are
    intentionally deferred.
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
        if idx == 1:
            # Case 1 is already the optimal decomposition; the
            # other three need lift-out to match (deferred).
            assert call_count['count'] == optimal_call_count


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


def test_conveyance_name_default():
    """``name`` defaults to ``None`` and round-trips when provided."""
    p = Primitive(adder, output_spec=('sum',))
    c1 = Conveyance([Instruction(p)])
    c2 = Conveyance([Instruction(p)], name='c2')
    assert c1.name is None
    assert c2.name == 'c2'
