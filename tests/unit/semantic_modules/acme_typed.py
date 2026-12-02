"""The registry modules ``acme_typed`` and ``acme_typed_weight`` (depend on ``acme_sales``): ``acme_typed`` restates
the order's ``number`` (its value type ``int``) and adds a ``note`` to the customer, ``acme_typed_weight`` adds a
``weight`` (a decimal) and a ``ratio`` (a float) to the product (Task 22e, part C: an install of this revision enforces the value types of the fields it
states, audited over the stored entities)."""
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Extension, Field

typed = module("acme_typed", depends=("acme_sales",))
weight = module("acme_typed_weight", depends=("acme_sales",))


class OrderNumber(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_typed"
    number = Field(int, required=True, label="Order number")


class CustomerNote(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_typed"
    note = Field(str, meaning="A note about the customer")


class ProductWeight(Extension):
    __extends__ = "acme.catalog.Product"
    __registry_module__ = "acme_typed_weight"
    weight = Field(Decimal, meaning="The weight of one unit, in kilograms")
    ratio = Field(float, meaning="The share of the weight that is packaging")
