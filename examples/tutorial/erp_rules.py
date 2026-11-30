"""The registry module ``erp_rules``: operational rules on the semantic ERP of ``erp_model``.

Chapter 10 of the semantic model tutorial (``docs/tutorial/semantic-model/10-rules-and-reports.md``) installs it.
Its two rules never refuse a commit (decision D77): ``amount_cap`` is ``warned`` (checked on each write of an
opportunity, a violation recorded in that commit's report) and ``positive_amount`` is ``audited`` (checked the same
way, and over every stored opportunity when an audit runs).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

rules = module("erp_rules", depends=("erp_model",))


class OpportunityRules(Extension):
    __extends__ = "erp.Opportunity"
    __constraints__ = (
        Invariant("amount <= 50000", name="amount_cap", enforced=False, level="warned",
                  meaning="A deal above 50000 needs a second approval"),
        Invariant("amount > 0", name="positive_amount", enforced=False, level="audited",
                  meaning="An opportunity has a positive amount"),
    )
