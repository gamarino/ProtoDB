"""The registry module ``acme_promo`` as a developer edits it after the promotions (Task 22g, D87): the field
required and the rule structural, as the stored model holds them.  Loaded in a process of its own (one registry
module name has one declaration in a process).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Invariant

promo = module("acme_promo", depends=("acme_sales",))


class CustomerPromo(Extension):
    __extends__ = "acme.sales.Customer"
    __constraints__ = [
        Invariant("credit_limit <= 5000", name="promo_cap", meaning="A credit limit above 5000 needs a second approval"),
    ]

    region = Field(str, required=True, label="Region", meaning="The sales region of the customer")
