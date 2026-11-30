"""The registry module ``acme_rules`` (depends on ``acme_sales``), for the rule tests (spec section 6; Task 12; D77):
two operational rules, a warned one on ``acme.sales.Customer`` and an audited one on ``acme.catalog.Product``.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

rules = module("acme_rules", depends=("acme_sales",))


class CustomerRules(Extension):
    __extends__ = "acme.sales.Customer"
    __constraints__ = [
        Invariant("credit_limit <= 5000", name="limit_cap", meaning="A credit limit above 5000 needs a second approval",
                  enforced=False, level="warned"),
    ]


class ProductRules(Extension):
    __extends__ = "acme.catalog.Product"
    __constraints__ = [
        Invariant("list_price > 0", name="positive_price", meaning="A product has a positive list price",
                  enforced=False, level="audited"),
    ]
