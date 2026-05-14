# -*- coding: utf-8 -*-
"""Tests for ``conveyant.Scope`` — the parameter-rename value object.

The base ``Scope`` is intentionally minimal: just ``name``,
``protected``, and the rename/bind mechanism. Domain-specific
fields (``family``, ``layer``, ``defaults``) live on downstream
subclasses — see :class:`hyve_core.scope.LayeredScope` and its
tests in ``hyve-core/tests/test_layered_scope.py``.
"""
from __future__ import annotations

import dataclasses

import pytest

from conveyant import Conveyance, Primitive, Scope, bind_under


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _scalar_loader(cifti: str, cmap: str = "viridis", clim=(0.0, 1.0)):
    """Stand-in for a parametrised loader.

    Parameters
    ----------
    cifti : str
        Path to a CIfTI file.
    cmap : str
        Matplotlib-style colormap name.
    clim : tuple
        Dynamic-range limits.

    Returns
    -------
    int
        Placeholder; the tests don't actually execute this body.
    """
    return 1


@pytest.fixture
def loader_prim() -> Primitive:
    return Primitive(_scalar_loader, output_spec=("scalars",))


# ---------------------------------------------------------------------------
# Scope construction
# ---------------------------------------------------------------------------


class TestScope:
    def test_frozen(self):
        s = Scope(name="parcellation")
        with pytest.raises(Exception):
            s.name = "other"

    def test_hashable(self):
        a = Scope(name="parcellation")
        b = Scope(name="parcellation")
        assert hash(a) == hash(b)
        assert a == b
        assert {a: 1, b: 2} == {a: 2}

    def test_defaults(self):
        s = Scope(name="p")
        assert s.protected == ()

    def test_fields_are_minimal(self):
        # The base Scope intentionally carries no domain-specific
        # fields. Layered semantics live on subclasses
        # (hyve_core.LayeredScope).
        field_names = {f.name for f in dataclasses.fields(Scope)}
        assert field_names == {"name", "protected"}


# ---------------------------------------------------------------------------
# prefix() / output_prefix()
# ---------------------------------------------------------------------------


class TestPrefix:
    def test_param_gets_scope_prefix(self):
        s = Scope(name="parcellation")
        assert s.prefix("cmap") == "parcellation_cmap"
        assert s.prefix("clim") == "parcellation_clim"

    def test_protected_param_passes_through(self):
        s = Scope(name="parcellation", protected=("template",))
        assert s.prefix("template") == "template"
        assert s.prefix("cmap") == "parcellation_cmap"

    def test_reserved_param_passes_through(self):
        s = Scope(name="parcellation")
        assert s.prefix("__interpreter__") == "__interpreter__"

    def test_output_prefix_matches_input_by_default(self):
        s = Scope(name="parcellation")
        assert s.output_prefix("scalars") == "parcellation_scalars"


# ---------------------------------------------------------------------------
# bind() — the core integration with conveyant
# ---------------------------------------------------------------------------


class TestBind:
    def test_returns_instruction(self, loader_prim):
        s = Scope(name="parcellation")
        inst = s.bind(loader_prim)
        assert hasattr(inst, "signature")
        assert hasattr(inst, "dim_spec")
        assert hasattr(inst, "consumes")

    def test_read_map_renames_all_params(self, loader_prim):
        s = Scope(name="parcellation")
        inst = s.bind(loader_prim)
        public = set(inst.signature.parameters.keys())
        assert public == {
            "parcellation_cifti",
            "parcellation_cmap",
            "parcellation_clim",
        }

    def test_write_map_renames_outputs(self, loader_prim):
        s = Scope(name="parcellation")
        inst = s.bind(loader_prim)
        public_outputs = set(inst.signature.output_schema.keys())
        assert public_outputs == {"parcellation_scalars"}

    def test_overrides_in_read_map_take_precedence(self, loader_prim):
        s = Scope(name="parcellation")
        inst = s.bind(
            loader_prim,
            __read_map__={"cifti": "parcellation_cifti_path"},
        )
        public = set(inst.signature.parameters.keys())
        assert "parcellation_cifti_path" in public
        assert "parcellation_cifti" not in public

    def test_protected_param_keeps_original_name(self, loader_prim):
        s = Scope(name="parcellation", protected=("clim",))
        inst = s.bind(loader_prim)
        public = set(inst.signature.parameters.keys())
        assert "clim" in public
        assert "parcellation_clim" not in public
        assert "parcellation_cmap" in public

    def test_composes_in_a_conveyance(self, loader_prim):
        s1 = Scope(name="parcellation")
        s2 = Scope(name="statmap")
        prim1 = Primitive(_scalar_loader, output_spec=("scalars",))
        prim2 = Primitive(_scalar_loader, output_spec=("scalars",))
        pipe = Conveyance(
            instructions=[s1.bind(prim1), s2.bind(prim2)],
            name="dual-scope",
        )
        public = set(pipe.signature.parameters.keys())
        assert "parcellation_cifti" in public
        assert "parcellation_cmap" in public
        assert "statmap_cifti" in public
        assert "statmap_cmap" in public
        assert len(public) >= 6

    def test_bind_values_pass_through(self, loader_prim):
        s = Scope(name="parcellation")
        inst = s.bind(loader_prim, cifti="/some/path.dscalar.nii")
        assert inst.argspec.values.get("cifti") == "/some/path.dscalar.nii"
        public = set(inst.signature.parameters.keys())
        assert "parcellation_cmap" in public
        assert "parcellation_clim" in public


# ---------------------------------------------------------------------------
# bind_under functional alias
# ---------------------------------------------------------------------------


class TestBindUnder:
    def test_bind_under_equivalent_to_bind(self, loader_prim):
        s = Scope(name="parcellation")
        a = s.bind(loader_prim)
        b = bind_under(loader_prim, s)
        assert set(a.signature.parameters.keys()) == set(
            b.signature.parameters.keys()
        )


# ---------------------------------------------------------------------------
# with_protected — preserved on the base
# ---------------------------------------------------------------------------


class TestCopyHelpers:
    def test_with_protected_extends(self):
        s = Scope(name="p", protected=("template",))
        s2 = s.with_protected("subject")
        assert s2.protected == ("template", "subject")
        # Original unchanged.
        assert s.protected == ("template",)

    def test_with_protected_dedupes(self):
        s = Scope(name="p", protected=("template",))
        s2 = s.with_protected("template", "subject")
        assert s2.protected == ("template", "subject")

    def test_with_protected_preserves_subclass(self):
        # Subclasses of Scope should keep their type when
        # mutated through the inherited with_protected method.
        @dataclasses.dataclass(frozen=True)
        class MyScope(Scope):
            extra: int = 0

        s = MyScope(name="p", extra=7)
        s2 = s.with_protected("template")
        assert isinstance(s2, MyScope)
        assert s2.extra == 7


# ---------------------------------------------------------------------------
# Instruction.scope backlink — populated by Scope.bind, None otherwise
# ---------------------------------------------------------------------------


class TestInstructionScopeBacklink:
    """``Scope.bind`` records itself on the resulting Instruction.

    Downstream tooling (e.g. hyve's overlay-stacking auto-pass)
    uses this backlink to recover the originating namespace via
    duck-typed attribute access (``getattr(scope, 'layer', None)``).
    """

    def _prim(self):
        def f(x, y=1):
            return x + y
        return Primitive(f, output_spec=("sum",))

    def test_scope_bind_sets_scope(self):
        scope = Scope(name="parc")
        inst = scope.bind(self._prim())
        assert inst.scope is scope

    def test_primitive_bind_leaves_scope_none(self):
        inst = self._prim().bind()
        assert inst.scope is None

    def test_subclass_scope_recorded(self):
        # Subclasses round-trip through the backlink unchanged.
        @dataclasses.dataclass(frozen=True)
        class TaggedScope(Scope):
            tag: str = ""

        scope = TaggedScope(name="parc", tag="overlay")
        inst = scope.bind(self._prim())
        assert isinstance(inst.scope, TaggedScope)
        assert inst.scope.tag == "overlay"

    def test_bind_under_records_scope(self):
        scope = Scope(name="parc")
        inst = bind_under(self._prim(), scope)
        assert inst.scope is scope

    def test_instruction_remains_frozen(self):
        scope = Scope(name="parc")
        inst = scope.bind(self._prim())
        with pytest.raises(dataclasses.FrozenInstanceError):
            inst.scope = None
