"""The registry module ``erp_positive_warned``: the rule of ``erp_positive`` declared operational, at the level
``warned``.

Chapter 4 of the semantic model tutorial (``docs/tutorial/semantic-model/04-validation-and-intents.md``) installs it
over stored opportunities that violate the rule (an operational rule takes effect over any data: it reports, it does
not refuse), fixes the violators, then promotes the rule to structural with ``SemanticSession.promote``, which audits
the stored opportunities first.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

positive_warned = module("erp_positive_warned", depends=("erp_model",))


class OpportunityPositiveWarned(Extension):
    __extends__ = "erp.Opportunity"
    __constraints__ = (
        Invariant("amount > 0", name="amount_positive", meaning="An opportunity has a positive amount",
                  message="The amount {amount} is not positive", enforced=False, level="warned"),
    )
