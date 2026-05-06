# `conveyant`

An introspectable, instruction-graph compositional engine for Python.
Zero non-stdlib runtime dependencies.

`conveyant` is a substrate for libraries that compose pure-ish
callables into pipelines whose signatures, batching contracts, and
named dimensional structure are all derivable by static
inspection of the graph rather than hidden inside opaque closures.
It is the foundation for [`hyve`](https://github.com/hypercoil/hyve)
(compositional visualisation) and `entense` (tensor-based workflow
assembly).

## Core abstractions

- **`Primitive(fn, output_spec, dim_spec, cfg)`** — a frozen wrapper
  around one callable. Holds an `inspect.Signature`, an
  `output_schema`, and a `DimSpec`.
- **`ArgumentSpec`** — pure rebinding metadata: maps prim arg names
  to state keys, supplies static defaults, declares consumed keys.
- **`Instruction(prim, argspec)`** — the bound, executable atom.
- **`Conveyance(steps, returns=None)`** — sequence of
  `InstructionProtocol` nodes; itself an `InstructionProtocol`. Its
  signature and dim spec derive by left-to-right reduction over the
  steps.
- **`Map(inner, spec, cfg)`** — wraps any `InstructionProtocol`,
  iterating over named dimensions. Its dim spec is a *structural
  embedding* of the inner's into the outer iteration.
- **`State(schema, values)`** — frozen view over `dict[str, Any |
  Batch]`.
- **`Batch(dims, coords, values)`** — addressable named-tensor
  primitive. `slice(...)` returns the residual `Batch` for partial
  index, the scalar value for full index.
- **`DimSpec(inputs, outputs)`** — pair of `NamedDimensions`. Two
  algebraic operators: `compose_dims` for sequential composition
  (Conveyance) and `embed_dims` for structural embedding (Map). De
  novo output dims are permitted.

## Quick example

```python
from typing import Sequence
from conveyant import (
    Primitive, Map, Conveyance, NamedDimensions as Dims,
)

def adder(a: int, b: int) -> int:
    return a + b

p = Primitive(adder, output_spec=('sum',))
i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})

# Map across a single dim — `in_a` is now declared `Sequence[int]`
# in the resulting signature, with __dim_spec__ available as a
# sidecar for richer introspection.
m = Map.over('in_a', 'in_b')(i)
result = Conveyance([m], returns=('sum',))(in_a=[1, 2, 3], in_b=10)
# result['sum'] is a Batch over (in_a, in_b).
```

## Status

The codebase is currently being reworked from an opaque-closure
design to the abstractions above. See `IMPLEMENTATION_PLAN.md`
during Phase 1; consult `DESIGN_LIFT_OUT.md` for the lift-out
optimization deferred from Phase 1.3.
