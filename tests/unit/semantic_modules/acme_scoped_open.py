"""The registry module ``acme_scoped_open`` (depends on ``acme_sales`` and ``proto``), for the absent-key rule of the
scope tests (D116): ``Order`` is sliced by ``owner`` (an indexed text field) and declares ``absent="shared"``, so an
order without an owner is visible to every reader of orders (its key, ``(company, number)``, names no scope key, so it is
declared unique across slices); ``OrderLine`` follows its order."""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Scope

module("acme_scoped_open", depends=("acme_sales", "proto"))


class OpenOrder(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_scoped_open"
    __scope__ = Scope(owner="owner", absent="shared", unique_across_slices=("company", "number"))
    owner = Field(str, indexed=True, meaning="Who sells the order")


class OpenLine(Extension):
    __extends__ = "acme.sales.OrderLine"
    __registry_module__ = "acme_scoped_open"
    __scope__ = Scope(through="order")
