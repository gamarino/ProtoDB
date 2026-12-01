"""The registry module ``acme_promo`` (depends on ``acme_sales``), for the tests of a promotion across a restart
(Task 22g, D87): an optional field and a warned rule on ``acme.sales.Customer``, which the tests promote to required
and to structural.  ``acme_promo_declared`` and ``acme_promo_lower`` are the same registry module as the file a
developer edits after the promotion: each is loaded in a process of its own, never with this one.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Invariant

promo = module("acme_promo", depends=("acme_sales",))


class CustomerPromo(Extension):
    __extends__ = "acme.sales.Customer"
    __constraints__ = [
        Invariant("credit_limit <= 5000", name="promo_cap", meaning="A credit limit above 5000 needs a second approval",
                  enforced=False, level="warned"),
    ]

    region = Field(str, label="Region", meaning="The sales region of the customer")
