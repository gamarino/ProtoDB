"""The registry module ``acme_scoped`` (depends on ``acme_sales`` and ``proto``), for the scope tests (W1a, D115 to
D117): the demo's sales types sliced by company and by owner.

- ``Order``: ``Scope(company="company", owner="owner")`` -- a role key (``company``, served by ``Company.orders``) and
  an attribute key (``owner``, an indexed text field this extension adds, served by the scope index);
- ``Customer``: ``Scope(company="company", unique_across_slices=("name",))`` -- its key ``name`` names no scope key,
  so it is unique across slices, declared;
- ``OrderLine``: ``Scope(through="order")`` -- a line is visible when its order is;
- ``Product``: ``Scope(shared=True)`` -- every company's catalogue is visible to every reader of products;
- ``Company`` declares no scope: no scoped caller reads it (deny by default).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Scope

scoped = module("acme_scoped", depends=("acme_sales", "proto"))


class ScopedOrder(Extension):
    __extends__ = "acme.sales.Order"
    __scope__ = Scope(company="company", owner="owner")
    owner = Field(str, indexed=True, meaning="Who sells the order")


class ScopedCustomer(Extension):
    __extends__ = "acme.sales.Customer"
    __scope__ = Scope(company="company", unique_across_slices=("name",))


class ScopedLine(Extension):
    __extends__ = "acme.sales.OrderLine"
    __scope__ = Scope(through="order")


class SharedProduct(Extension):
    __extends__ = "acme.catalog.Product"
    __scope__ = Scope(shared=True)
