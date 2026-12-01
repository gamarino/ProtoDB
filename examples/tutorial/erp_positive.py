"""The registry module ``erp_positive``: a structural rule added by a later module to a type that has stored data.

Chapter 4 of the semantic model tutorial (``docs/tutorial/semantic-model/04-validation-and-intents.md``) installs it
over opportunities stored before it, to show what such an install checks and what it does not: an invariant that a
later module adds is checked on the writes that follow, not against the entities already stored. The audited way to
make a rule structural over stored data is a promotion (chapters 10 and 11).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

positive = module("erp_positive", depends=("erp_model",))


class OpportunityPositive(Extension):
    __extends__ = "erp.Opportunity"
    __constraints__ = (
        Invariant("amount > 0", name="amount_positive", meaning="An opportunity has a positive amount",
                  message="The amount {amount} is not positive"),
    )
