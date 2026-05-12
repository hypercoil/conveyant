# Agent guide for `conveyant`

This file is for future agents (and humans) navigating the
`conveyant` repo. It is a *navigation* guide — what to read, in
what order, when. For *what the API does*, the docs under `docs/`
are authoritative.

## Repo at a glance

```
conveyant/
├── src/conveyant/
│   ├── __init__.py    # Public re-exports + __all__
│   └── core.py        # Everything. Single-file engine.
├── tests/
│   ├── __init__.py
│   └── test_core.py   # Canonical contract surface
├── docs/
│   ├── _quarto.yml
│   ├── great-docs.yml
│   ├── index.qmd
│   ├── tutorials/
│   ├── how-to/
│   └── explanation/
├── README.md
├── AGENTS.md          # this file
├── pyproject.toml
└── noxfile.py
```

`src/conveyant/core.py` is the single source of truth for the
engine. There is no plugin system, no submodule sprawl, no
inheritance hierarchy beyond `InstructionProtocol`. If you can't
find a thing, it's in `core.py`.

## Where to start, by goal

### "I want to understand what this library does."

1. `README.md` for the elevator pitch.
2. `docs/index.qmd` for the framing.
3. `docs/tutorials/getting-started.qmd` for a working example.

### "I want to use it from a downstream library (hyve, entense)."

1. `docs/tutorials/getting-started.qmd` and
   `docs/tutorials/multiverse-pipeline.qmd`.
2. The how-to guides under `docs/how-to/` — pick the recipes
   matching your case.
3. The reference under `docs/reference/` (auto-generated).
4. When you hit a conceptual question, `docs/explanation/` is
   ordered by how often you'll need it (rationale → algebra →
   lift-out → purity).

### "I'm modifying the engine."

1. Read `docs/explanation/design-rationale.qmd` first — the
   abstractions are deliberate, and a misaligned change is
   usually a sign of misunderstanding the rationale.
2. `tests/test_core.py` is the contract. Most changes mean
   updating tests *and* code; a behavioural test failure is the
   correct way to find out you broke something.
3. Run `ruff check src/conveyant .` before committing. CI uses it.
4. Run `pytest tests/test_core.py` — should be 104 passing.

### "I'm adding a new node type or operator."

1. Audit existing types in `core.py` — do you need a new node, or
   can you express the use case with `Map` + `Reduce` +
   `Conveyance`?
2. New nodes must implement `InstructionProtocol`. Mandatory:
   `signature`, `dim_spec`, `consumes`, `purity`,
   `composition_parameter_order`, `run`, `_run_no_update`.
3. New algebraic operators belong next to `compose_dims`,
   `embed_dims`, `collapse_dims`. Pure functions on `DimSpec`,
   no runtime data.
4. Update `__init__.py` exports. Update `docs/explanation/dim-
   algebra.qmd` if you've added an operator.

## Conventions in the codebase

- **All value types are frozen dataclasses.** "Modification"
  returns a new instance via `dataclasses.replace`. See
  `Conveyance.with_pre`, `Map.with_dispatch`, etc.
- **`InstructionProtocol` is `typing.Protocol`.** New executable
  nodes structurally satisfy it; no inheritance.
- **Every public class has a docstring.** Most include a `Why`
  block when behaviour is non-obvious.
- **Tests mirror the test surface 1:1.** When you add a method,
  add a test. The test docstring is often more useful than the
  method docstring as documentation.
- **`blue` style, 79-char lines.** Enforced by `ruff`.
- **No emojis in the codebase.** Prose-only.
- **Phase numbers are not in the code.** Comments reference the
  *concept* (e.g. "lift-out gate") not the implementation phase.

## Debugging the engine

A few common diagnostic patterns:

- `pipe.summary()` — tabular print of every step's
  reads/writes/consumes/dim-spec. Indispensable for 10+ step
  pipelines.
- `pipe.dim_spec` — the algebraic surface. If it disagrees with
  what you expected, the rest of execution will too.
- `state.available_dims` and `state.available_levels` — the
  cover-graph view of state.
- `lift_out(map_node)` — returns the rewritten Conveyance (or
  the original Map if no rewrite applies). Useful for inspecting
  what the engine plans to do.
- The `ImplicitBroadcastWarning` and `LiftBlockedWarning`
  diagnostics tell you about missed iteration / lift
  opportunities. Promote either to an error in CI to catch
  regressions.

## Where the bodies are buried

A non-exhaustive list of subtle invariants:

- **`Map.run` resolution order**: dispatch → lift-out → default.
  Backends bypass lift-out *by design* — JAX-vmap and pydra-
  MapNode want the unlifted shape. See
  `docs/explanation/lift-out.qmd`.
- **`compose_dims` shared-key check is set-based, not tuple-
  based.** Mismatched dim *order* is fine; mismatched dim
  *names* raises.
- **`Batch.slice` ignores unknown query keys.** This is what lets
  `state.cursor` pass a wider coord-mapping than any given Batch
  carries.
- **`apply_incomplete_handler` is lazy for `SKIP` / `TRY_DEFAULT`,
  eager for `RAISE`.** RAISE has to validate at the call site so
  callers see incompleteness without iterating.
- **`Map._lifted` is a `cached_property`** — the static analysis
  (and any `LiftBlockedWarning`) fires once per Map instance.
- **Single-element output dim tuples normalize to bare strings**
  (`('in_a',)` → `'in_a'`) in the `compose_dims` /
  `embed_dims` / `collapse_dims` outputs. `_restrict_map_spec`
  in lift-out keeps tuples to match `Map.over` conventions
  used by `infer_spanning_params`.

## When to update which doc

- Public API change → update the relevant how-to recipe and the
  reference (auto-regenerated).

### Pending docs work

- **`Instruction.scope` field** (added alongside Scope upstreaming).
  Optional backlink to the `Scope` an instruction was bound under;
  populated by `Scope.bind`, `None` for instructions built via
  `Primitive.bind` directly. Used by downstream tooling (notably
  hyve's overlay-stacking auto-pass) to recover the originating
  namespace + layer index without heuristic prefix matching.
  Reference docs should describe the field; the rationale is at
  `hyve/OVERLAY_DESIGN.md` §4 / §6 (Q-OVL-1) in the hyve repo.
- Behavioural semantics change → update the explanation
  document.
- New abstraction → update both the design-rationale and any
  affected explanation document. Add a how-to recipe if the
  abstraction has a recurring use pattern.
- Bug fix that doesn't change the API → no docs update needed,
  but add a regression test.

## Out-of-scope (deferred)

These are flagged in design notes but intentionally not
implemented:

- Runtime enforcement of `PrimitivePurity` (currently queryable
  metadata only — see `docs/explanation/purity-and-mutation.qmd`).
- A concrete second interpreter (JAX, pydra) — the seam exists,
  the implementation lands in a downstream library.
- Cross-Conveyance lift-out — lift-out is single-`Map(Conveyance)`
  scoped.
- Caching / memoization across calls.
- Serialization for distributed execution.

## Questions this guide should answer in 30 seconds

- *"Where's the dim algebra?"* `core.py`: `compose_dims`,
  `embed_dims`, `collapse_dims`. Tests at `test_compose_dims_*`,
  `test_embed_dims_*`, `test_collapse_dims_*`.
- *"How do I add a new dispatch backend?"*
  `docs/how-to/register-interpreter.qmd`.
- *"Why is my pipeline calling a step too many times?"*
  Inspect with `pipe.summary()`. Likely an `ImplicitBroadcastWarning`
  fired; wrap in explicit `Map.over(...)` and the engine can
  apply lift-out.
- *"How is state shared across steps?"* `core.py`: `State`,
  `State.update`, `State.consume`, `State.slice`, `State.project`.
  Read `docs/explanation/dim-algebra.qmd`.
