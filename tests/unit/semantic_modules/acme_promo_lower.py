"""The registry module ``acme_promo`` edited to declare its rule at a level of its own, ``audited``: lower than the
structural rule a promotion made it, and not the level its install stored (Task 22g, D87).  Loaded in a process of
its own.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Invariant

promo = module("acme_promo", depends=("acme_sales",))


class CustomerPromo(Extension):
    __extends__ = "acme.sales.Customer"
    __constraints__ = [
        Invariant("credit_limit <= 5000", name="promo_cap", meaning="A credit limit above 5000 needs a second approval",
                  enforced=False, level="audited"),
    ]

    region = Field(str, label="Region", meaning="The sales region of the customer")
