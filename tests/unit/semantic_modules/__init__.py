"""Python modules that declare semantic registry modules, for the ``tests/unit/test_semantic_*.py`` tests.

Each file declares the registry module(s) its docstring names; the tests map those names to these
import paths (:data:`MAPPING`), together with the demo's modules under their canonical import path
``docs.kit.semantic`` (preflight F41).
"""
_PACKAGE = __name__

#: Registry module name -> import path, for every semantic fixture module.
MAPPING = {
    "acme_sales": "docs.kit.semantic.acme_sales",
    "acme_delivery": "docs.kit.semantic.acme_delivery",
    "acme_rush": f"{_PACKAGE}.acme_rush",
    "acme_express": f"{_PACKAGE}.acme_express",
    "acme_zlate": f"{_PACKAGE}.acme_zlate",
    "acme_decorated": f"{_PACKAGE}.acme_decorated",
    "acme_subclassed": f"{_PACKAGE}.acme_subclassed",
    "acme_restates": f"{_PACKAGE}.acme_restates",
    "acme_diamond": f"{_PACKAGE}.acme_diamond",
    "acme_disagree": f"{_PACKAGE}.acme_disagree",
    "acme_lambda_total": f"{_PACKAGE}.acme_lambda_total",
    "acme_reads": f"{_PACKAGE}.acme_reads",
    "acme_deep_python": f"{_PACKAGE}.acme_deep_python",
    "acme_via_python": f"{_PACKAGE}.acme_via_python",
    "acme_a_sub": f"{_PACKAGE}.acme_a_sub",
    "acme_x_foo": f"{_PACKAGE}.acme_x_foo",
    "acme_ghost": f"{_PACKAGE}.acme_ghost",
    "acme_keyed": f"{_PACKAGE}.acme_keyed",
    "acme_leaky": f"{_PACKAGE}.acme_leaky",
    "acme_kinds": f"{_PACKAGE}.acme_kinds",
    "acme_audit": f"{_PACKAGE}.acme_audit",
    "acme_late_count": f"{_PACKAGE}.acme_late_count",
    "acme_credit_cap": f"{_PACKAGE}.acme_credit_cap",
    "acme_tighten": f"{_PACKAGE}.acme_tighten",
    "acme_promo": f"{_PACKAGE}.acme_promo",
    **{name: f"{_PACKAGE}.acme_ill_kinded" for name in ("acme_float_ratio", "acme_decimal_ratio", "acme_float_field",
                                                         "acme_text_total", "acme_date_text", "acme_not_boolean",
                                                         "acme_half_surface")},
    "acme_caveats": f"{_PACKAGE}.acme_caveats",
    "acme_overrides": f"{_PACKAGE}.acme_overrides",
    "acme_rules": f"{_PACKAGE}.acme_rules",
    "acme_examples": f"{_PACKAGE}.acme_examples",
    "acme_unknown": f"{_PACKAGE}.acme_unknown",
    "acme_unknown_rules": f"{_PACKAGE}.acme_unknown",
    "acme_qty": f"{_PACKAGE}.acme_qty",
    "acme_qty_reuse": f"{_PACKAGE}.acme_qty",
    "acme_qty_leaf": f"{_PACKAGE}.acme_qty",
    "acme_qty_base": f"{_PACKAGE}.acme_qty",
    "acme_migrate": f"{_PACKAGE}.acme_migrate",
    "acme_reclass": f"{_PACKAGE}.acme_reclass",
    **{name: f"{_PACKAGE}.acme_idx" for name in ("acme_idx", "acme_idx_late")},
    **{name: f"{_PACKAGE}.acme_typed" for name in ("acme_typed", "acme_typed_weight")},
    **{name: f"{_PACKAGE}.acme_vip_rule" for name in ("acme_vip_rule", "acme_rel_small")},
    **{name: f"{_PACKAGE}.acme_lifecycle" for name in ("acme_lc", "acme_lc_key", "acme_lc_key_again", "acme_lc_flow")},
    **{name: f"{_PACKAGE}.acme_uml" for name in ("acme_uml", "acme_uml_abstract", "acme_uml_enum", "acme_uml_same_enum",
                                                 "acme_uml_closed", "acme_uml_bound", "acme_uml_both", "acme_uml_clash",
                                                 "acme_uml_required", "acme_uml_one", "acme_uml_positive",
                                                 "acme_uml_positive_audited", "acme_uml_rated",
                                                 "acme_uml_counted", "acme_uml_counted_audited",
                                                 "acme_uml_named")},
    **{name: f"{_PACKAGE}.acme_rel_rules" for name in ("acme_rel", "acme_rel_base", "acme_rel_positive",
                                                        "acme_rel_warned", "acme_rel_far", "acme_rel_restate",
                                                        "acme_rel_bounded")},
    **{name: f"{_PACKAGE}.acme_constraints" for name in ("acme_informative", "acme_far_invariant",
                                                          "acme_favourites")},
    **{f"r282_{field}": f"{_PACKAGE}.acme_r282" for field in ("value_type", "cardinality", "target", "binding",
                                                               "kind")},
    **{name: f"{_PACKAGE}.acme_defchange" for name in ("dc_base", "dc_won", "dc_unit")},
    **{name: f"{_PACKAGE}.acme_defchange_more" for name in ("dcd_base", "dcd_v2", "dcd_gov", "dcs_base", "dcs_v2")},
    **{f"semc_0{i}": f"{_PACKAGE}.semc_0{i}" for i in range(1, 9)},
}
#: The mapping of a writer whose code for ``acme_sales`` declares no semantic element (a database written
#: before the semantic layer existed, Review Focus 1); used in a process of its own.
RC4_MAPPING = {"acme_sales": f"{_PACKAGE}.rc4_acme_sales"}
