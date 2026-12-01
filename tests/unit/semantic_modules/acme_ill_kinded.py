"""Registry modules (each depends on ``acme_sales``) whose expressions apply an operator to a declared kind it does
not take, for the install check of expression kinds (Task 22g, D90), and the well-kinded ones beside them:

- ``acme_float_ratio``: a computed ``density`` that divides a ``float`` field (the learner's ``area / rows``);
- ``acme_decimal_ratio``: the same division over a decimal field, which installs and evaluates;
- ``acme_float_field``: a ``float`` field and nothing that computes with it (installs);
- ``acme_text_total``: an aggregate that sums the text field ``state`` of the customer's orders;
- ``acme_date_text``: a computed attribute that compares the order's ``date`` with a text constant (false by D28, installs);
- ``acme_not_boolean``: an operational rule whose ``and`` takes the decimal ``credit_limit``;
- ``acme_half_surface`` (depends on ``acme_float_field``): a computed ``half`` that divides ``surface``, refused
  while the field is a float and installed once a ``change_type`` migration made it a decimal.
"""
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Aggregate, Computed, Extension, Field, Invariant

for _name in ("acme_float_ratio", "acme_decimal_ratio", "acme_float_field", "acme_text_total", "acme_date_text",
              "acme_not_boolean"):
    module(_name, depends=("acme_sales",))
module("acme_half_surface", depends=("acme_float_field",))


class FloatRatio(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_float_ratio"
    area = Field(float, meaning="The floor area of the customer's shop")
    rows = Field(int, meaning="How many shelf rows the shop has")
    density = Computed("area / rows", meaning="The floor area per row")


class DecimalRatio(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_decimal_ratio"
    plot = Field(Decimal, meaning="The floor area of the customer's shop")
    beds = Field(int, meaning="How many shelf rows the shop has")
    per_bed = Computed("plot / beds", meaning="The floor area per row")


class FloatField(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_float_field"
    surface = Field(float, meaning="The floor area of the customer's shop")


class TextTotal(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_text_total"
    states = Aggregate(over="orders", sum="state", meaning="Every order's state added up")


class DateText(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_date_text"
    late = Computed("date > 'soon'", meaning="Whether the order is dated after soon")


class NotBoolean(Extension):
    __extends__ = "acme.sales.Customer"
    __constraints__ = [
        Invariant("credit_limit and name == 'x'", name="odd_limit", meaning="An odd rule", enforced=False,
                  level="warned"),
    ]
    __registry_module__ = "acme_not_boolean"


class HalfSurface(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_half_surface"
    half = Computed("surface / 2", meaning="Half the floor area")
