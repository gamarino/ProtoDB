"""The registry module ``acme_caveats`` (depends on ``acme_sales``), for the diagnostics tests (D80): it redefines
``acme.sales.OrderLine.amount`` with a caveat, which ``check_query`` reports as a warning when a term reads it."""
from proto_db.registry import module
from proto_db.semantic import Computed, Extension

caveats = module("acme_caveats", depends=("acme_sales",))


class AmountCaveat(Extension):
    __extends__ = "acme.sales.OrderLine"

    amount = Computed("quantity * price", unit="currency:order", caveats="Excludes taxes and discounts")
