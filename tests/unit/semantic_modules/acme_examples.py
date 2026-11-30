"""The registry module ``acme_examples`` (depends on ``acme_rules``), for the model-example tests (spec section 6.4;
Task 13; D77): it restates ``acme.catalog.Product.positive_price`` with examples, one of which the rule does not
behave as stated on (a price of 0 is declared conforming).
"""
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

examples = module("acme_examples", depends=("acme_rules",))


class ProductExamples(Extension):
    __extends__ = "acme.catalog.Product"
    __constraints__ = [
        Invariant("list_price > 0", name="positive_price", meaning="A product has a positive list price",
                  enforced=False, level="audited",
                  examples_conforming=[{"list_price": Decimal("0")}, {"list_price": Decimal("5")}],
                  examples_violating=[{"list_price": Decimal("0")}, {"list_price": Decimal("-1")}]),
    ]
