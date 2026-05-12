# -*- coding: utf-8 -*-
"""Tests for ``conveyant.scope`` — the Scope value object."""
from __future__ import annotations

import pytest

from conveyant import Conveyance, Primitive, Scope, bind_under


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _scalar_loader(cifti: str, cmap: str = "viridis", clim=(0.0, 1.0)):
    """Load surface scalars from CIfTI and expose visual params.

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
        Stand-in for a SurfaceScalars container.
    """
    return 1  # placeholder; not actually used in tests


@pytest.fixture
def loader_prim() -> Primitive:
    return Primitive(_scalar_loader, output_spec=("scalars",))


# ---------------------------------------------------------------------------
# Scope construction
# ---------------------------------------------------------------------------


class TestScope:
    def test_frozen(self):
        s = Scope(name="parcellation", family="surf")
        with pytest.raises(Exception):
            s.name = "other"

    def test_hashable(self):
        a = Scope(name="parcellation", family="surf")
        b = Scope(name="parcellation", family="surf")
        assert hash(a) == hash(b)
        assert a == b
        assert {a: 1, b: 2} == {a: 2}

    def test_defaults(self):
        s = Scope(name="p")
        assert s.family == ""
        assert s.layer == 0
        assert s.defaults == ()
        assert s.defaults_dict == {}
        assert s.protected == ()


# ---------------------------------------------------------------------------
# prefix() / output_prefix()
# ---------------------------------------------------------------------------


class TestPrefix:
    def test_param_gets_scope_prefix(self):
        s = Scope(name="parcellation", family="surf")
        assert s.prefix("cmap") == "parcellation_cmap"
        assert s.prefix("clim") == "parcellation_clim"

    def test_protected_param_passes_through(self):
        s = Scope(
            name="parcellation",
            family="surf",
            protected=("template",),
        )
        assert s.prefix("template") == "template"
        assert s.prefix("cmap") == "parcellation_cmap"

    def test_reserved_param_passes_through(self):
        s = Scope(name="parcellation", family="surf")
        assert s.prefix("__interpreter__") == "__interpreter__"

    def test_output_prefix_matches_input_by_default(self):
        s = Scope(name="parcellation", family="surf")
        assert s.output_prefix("scalars") == "parcellation_scalars"


# ---------------------------------------------------------------------------
# bind() — the core integration with conveyant
# ---------------------------------------------------------------------------


class TestBind:
    def test_returns_instruction(self, loader_prim):
        s = Scope(name="parcellation", family="surf")
        inst = s.bind(loader_prim)
        # An Instruction has a signature, dim_spec, consumes.
        assert hasattr(inst, "signature")
        assert hasattr(inst, "dim_spec")
        assert hasattr(inst, "consumes")

    def test_read_map_renames_all_params(self, loader_prim):
        s = Scope(name="parcellation", family="surf")
        inst = s.bind(loader_prim)
        # Primitive parameters: cifti, cmap, clim. After scope
        # binding, the public signature should have state-keys
        # parcellation_cifti, parcellation_cmap, parcellation_clim.
        public = set(inst.signature.parameters.keys())
        assert public == {
            "parcellation_cifti",
            "parcellation_cmap",
            "parcellation_clim",
        }

    def test_write_map_renames_outputs(self, loader_prim):
        s = Scope(name="parcellation", family="surf")
        inst = s.bind(loader_prim)
        public_outputs = set(inst.signature.output_schema.keys())
        assert public_outputs == {"parcellation_scalars"}

    def test_overrides_in_read_map_take_precedence(self, loader_prim):
        s = Scope(name="parcellation", family="surf")
        inst = s.bind(loader_prim, read_map={"cifti": "parcellation_cifti_path"})
        public = set(inst.signature.parameters.keys())
        assert "parcellation_cifti_path" in public
        assert "parcellation_cifti" not in public

    def test_protected_param_keeps_original_name(self, loader_prim):
        s = Scope(
            name="parcellation",
            family="surf",
            protected=("clim",),
        )
        inst = s.bind(loader_prim)
        public = set(inst.signature.parameters.keys())
        # `clim` is unprefixed.
        assert "clim" in public
        assert "parcellation_clim" not in public
        # Other params still prefixed.
        assert "parcellation_cmap" in public

    def test_composes_in_a_conveyance(self, loader_prim):
        # Two scopes binding the same primitive twice → two
        # disjoint parameter namespaces in the composed
        # conveyance. This is the use case that motivated the
        # whole scope system.
        s1 = Scope(name="parcellation", family="surf")
        s2 = Scope(name="statmap", family="surf")
        # Different prim instances so they don't collide on
        # output keys (would otherwise produce duplicate state
        # writes).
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
        # No collisions in either direction.
        assert len(public) >= 6

    def test_bind_values_pass_through(self, loader_prim):
        s = Scope(name="parcellation", family="surf")
        # We can pre-bind a default for cifti via Primitive.bind's
        # kwargs (the value is held in argspec.values).
        inst = s.bind(loader_prim, cifti="/some/path.dscalar.nii")
        # The bound value is recorded in the underlying argspec.
        assert inst.argspec.values.get("cifti") == "/some/path.dscalar.nii"
        # Aesthetic params are still scope-prefixed and present in
        # the public signature.
        public = set(inst.signature.parameters.keys())
        assert "parcellation_cmap" in public
        assert "parcellation_clim" in public


# ---------------------------------------------------------------------------
# bind_under functional alias
# ---------------------------------------------------------------------------


class TestBindUnder:
    def test_bind_under_equivalent_to_bind(self, loader_prim):
        s = Scope(name="parcellation", family="surf")
        a = s.bind(loader_prim)
        b = bind_under(loader_prim, s)
        assert set(a.signature.parameters.keys()) == set(
            b.signature.parameters.keys()
        )


# ---------------------------------------------------------------------------
# Functional copy helpers
# ---------------------------------------------------------------------------


class TestCopyHelpers:
    def test_with_protected_extends(self):
        s = Scope(
            name="p",
            family="surf",
            protected=("template",),
        )
        s2 = s.with_protected("subject")
        assert s2.protected == ("template", "subject")
        # Original unchanged.
        assert s.protected == ("template",)

    def test_with_protected_dedupes(self):
        s = Scope(
            name="p",
            family="surf",
            protected=("template",),
        )
        s2 = s.with_protected("template", "subject")
        assert s2.protected == ("template", "subject")

    def test_with_layer(self):
        s = Scope(name="p", family="surf", layer=0)
        s2 = s.with_layer(3)
        assert s2.layer == 3
        assert s.layer == 0  # original unchanged

    def test_with_defaults_merges(self):
        s = Scope(
            name="p",
            family="surf",
            defaults=(("cmap", "viridis"),),
        )
        s2 = s.with_defaults(clim=(0, 1))
        assert s2.defaults_dict == {"cmap": "viridis", "clim": (0, 1)}
        # Original unchanged.
        assert s.defaults_dict == {"cmap": "viridis"}
