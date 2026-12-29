"""The registry module ``acme_hinted`` (depends on ``acme_sales``), for the rule hint tests (agent-ready work, step
2): it restates the credit-limit invariant of ``acme.sales.Customer`` with a ``hint``, one sentence telling a caller
how to recover when the rule refuses.  ``hint`` is a free field of a rule, like ``message``, so a later module may
state it on a rule another module declared."""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

module("acme_hinted", depends=("acme_sales",))

#: The hint the module declares.
CREDIT_HINT = "Lower the order, or ask for a higher credit limit"


class CustomerCreditHint(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_hinted"
    __constraints__ = [
        Invariant("committed <= credit_limit",
                  meaning="A customer cannot have open orders above its credit limit",
                  hint=CREDIT_HINT),
    ]
