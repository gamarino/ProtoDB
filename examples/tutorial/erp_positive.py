"""The registry module ``erp_positive``: a structural rule added by a later module to a type that has stored data.

Chapter 4 of the semantic model tutorial (``docs/tutorial/semantic-model/04-validation-and-intents.md``) installs it
over opportunities stored before it: the install evaluates the rule over the stored opportunities and is refused while
one violates it, since nothing stricter takes effect over stored data without an audit. ``erp_positive_warned``
declares the same rule at the level ``warned``, the first step of the audited way (install, fix the data, promote),
and ``erp_rules`` (chapter 10) declares it at the level ``audited``. One rule, one name, ``positive_amount``: the
three modules are alternative statements of its strength, and this structural one never composes with the other two.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

positive = module("erp_positive", depends=("erp_model",))


class OpportunityPositive(Extension):
    __extends__ = "erp.Opportunity"
    __constraints__ = (
        Invariant("amount > 0", name="positive_amount", meaning="An opportunity has a positive amount",
                  message="The amount {amount} is not positive"),
    )
