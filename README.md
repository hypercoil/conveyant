# `conveyant`

A stdlib-only substrate for instruction-graph pipelines with a
named-dim algebra and inspectable orchestration nodes. Intended as
the foundation for [`hyve`](https://github.com/hypercoil/hyve)
(compositional visualisation) and `entense` (tensor-workflow
assembly).

## Highlights

- **Named-dim algebra** over arbitrary Python values — pipelines
  iterate `subject × run × parcellation × ...` via natural-outer-
  join, not nested `for` loops. `compose_dims`, `embed_dims`,
  and `collapse_dims` are pure, frozen-input/frozen-output.
- **Frozen, traversable trees.** Every node — `Primitive`,
  `Instruction`, `Conveyance`, `Map`, `Reduce` — is a frozen
  dataclass with derivable `signature`, `dim_spec`, `consumes`,
  and `purity`. `pipe.summary()` prints the shape.
- **Lift-out for free.** When a `Map` wraps a `Conveyance`, the
  engine partitions the inner steps into per-step minimal
  iteration sub-spaces. No call-site change.
- **Interpreter seams.** `Primitive`, `Map`, `Reduce`, and
  `Conveyance` each carry a `dispatch` table. Register a JAX,
  pydra, threadpool, or remote-worker backend under a key; select
  via `state.with_context(interpreter=key)`. Coverage doesn't
  have to be exhaustive.
- **No runtime dependencies.** One file of pure Python on the
  standard library.

## Quick taste

```python
from conveyant import Conveyance, Map, Primitive

def adder(a: int, b: int) -> int:
    return a + b

p = Primitive(adder, output_spec=('sum',))
i = p.bind(__read_map__={'a': 'in_a', 'b': 'in_b'})
m = Map.over('in_a', 'in_b')(i)
pipe = Conveyance([m], returns=('sum',), name='grid-add')

result = pipe(in_a=[1, 2, 3], in_b=[10, 20])
result['sum'].map['in_a', 'in_b']
# {(1, 10): 11, (1, 20): 21, (2, 10): 12, ...}
```

## Documentation

The full documentation lives under `docs/` and is rendered with
[Quarto](https://quarto.org/) +
[`great-docs`](https://github.com/posit-dev/great-docs). The
diataxis layout is:

- **Tutorials** — `docs/tutorials/`. Start with [getting
  started](docs/tutorials/getting-started.qmd).
- **How-to guides** — `docs/how-to/`. Recipes for composition,
  Map/Reduce, `StateLens`, registering interpreter backends.
- **Reference** — auto-generated from docstrings by `great-docs`.
- **Explanation** — `docs/explanation/`. Design rationale, dim
  algebra, lift-out, purity model.

To build locally:

```bash
pip install great-docs
cd docs && great-docs preview
```

## Constraints

- Zero non-stdlib runtime dependencies.
- Frozen value types throughout; every "modification" returns a
  new instance.
- `typing.Protocol` for the executable surface.
- `blue` style; 79-char line length. CI uses `ruff check`.

## Contributing

The test suite at `tests/test_core.py` is the canonical surface;
every public method has a test covering its contract. Run with
`pytest tests/test_core.py`. See `AGENTS.md` for a guide aimed at
agents (and humans) navigating the repo.
