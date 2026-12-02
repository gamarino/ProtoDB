"""The registry module ``erp_unknown``: an opportunity's expected close date, which may be unknown or known not to exist.

Chapter 10 of the semantic model tutorial (``docs/tutorial/semantic-model/10-rules-and-reports.md``) installs it.
Its one field opts in to the value kinds ``UNKNOWN`` and ``NO_VALUE`` (decision D83): a deal whose customer has not
said when it closes stores ``UNKNOWN``, a lost deal stores ``NO_VALUE``, and a deal written before the module reads
``None``, as every absent attribute does.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field

unknown = module("erp_unknown", depends=("erp_model",))


class OpportunityClose(Extension):
    __extends__ = "erp.Opportunity"
    expected_close = Field(str, unknown_allowed=True,
                           meaning="When the customer expects to close the deal, as an ISO date")
