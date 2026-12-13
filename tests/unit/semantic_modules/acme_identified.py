"""The registry modules of relationship identity (decision D108: an identified relationship's atoms live in cells):

- ``acme_idn``: the entities ``acme.idn.Order`` (a number, the maintained aggregate ``total`` over its ``lines``),
  ``acme.idn.Item`` and ``acme.idn.Depot``; the identified relationship ``acme.idn.Line`` (roles ``order`` and
  ``item``, inverse ends ``lines``, the item's end keyed by ``order.number``; fields ``position``, ``qty`` and
  ``price``, the computed ``amount``, the key ``(order, position)``, the structural invariant ``qty > 0`` and the
  warned rule ``price > 0``); and
  the relationship ``acme.idn.Shipment``, not identified, whose role ``line`` targets the identified
  ``acme.idn.Line`` (inverse end ``shipments`` on the line) and whose role ``depot`` targets a depot; the order's
  ``many`` end ``watchers`` (items, no inverse) and the identified relationship ``acme.idn.Watch`` (roles ``order``
  and ``item``, no inverse), which a ``relation_to_relationship`` migration may not target;
- ``acme_idn_plain``: the entities ``acme.idn.Bin`` and ``acme.idn.Tool`` and the relationship ``acme.idn.Pick``
  (roles ``bin``, with the inverse end ``picks``, and ``tool``; a field ``qty``), not identified;
- ``acme_idn_flip`` (depends on ``acme_idn_plain``): makes ``acme.idn.Pick`` identified (an install refused while an
  atom of it is stored);
- ``acme_idn_sub``: ``acme.idn.SubLine``, a subtype of the identified ``acme.idn.Line`` (it inherits ``identified``).
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Computed, Extension, Field, Invariant, Relation, Relationship, Role

idn = module("acme_idn")
plain = module("acme_idn_plain")
flip = module("acme_idn_flip", depends=("acme_idn_plain",))
sub = module("acme_idn_sub", depends=("acme_idn",))


class Order(DBObject):
    __type_name__ = "acme.idn.Order"
    __registry_module__ = "acme_idn"
    number = Field(int)
    total = Aggregate(over="lines", sum="amount", maintained=True)
    watchers = Relation("acme.idn.Item", cardinality="many", meaning="The items watched for the order")


class Item(DBObject):
    __type_name__ = "acme.idn.Item"
    __registry_module__ = "acme_idn"
    name = Field(str)


class Depot(DBObject):
    __type_name__ = "acme.idn.Depot"
    __registry_module__ = "acme_idn"
    name = Field(str)


class Line(Relationship):
    __type_name__ = "acme.idn.Line"
    __registry_module__ = "acme_idn"
    __identified__ = True
    __key__ = ("order", "position")
    order = Role("acme.idn.Order", inverse="lines")
    item = Role("acme.idn.Item", inverse="lines", index_by=["order.number"])
    position = Field(int)
    qty = Field(int)
    price = Field(int)
    amount = Computed("qty * price")
    __constraints__ = (Invariant("qty > 0", name="positive_qty", meaning="A line holds a positive quantity",
                                 message="The quantity {qty} is not positive"),
                       Invariant("price > 0", name="priced", meaning="A line has a price", enforced=False,
                                 level="warned"))


class Shipment(Relationship):
    __type_name__ = "acme.idn.Shipment"
    __registry_module__ = "acme_idn"
    line = Role("acme.idn.Line", inverse="shipments")
    depot = Role("acme.idn.Depot", inverse="shipments")
    qty = Field(int)


class Watch(Relationship):
    __type_name__ = "acme.idn.Watch"
    __registry_module__ = "acme_idn"
    __identified__ = True
    order = Role("acme.idn.Order")
    item = Role("acme.idn.Item")


class SubLine(Line):
    __type_name__ = "acme.idn.SubLine"
    __registry_module__ = "acme_idn_sub"
    note = Field(str)


class Bin(DBObject):
    __type_name__ = "acme.idn.Bin"
    __registry_module__ = "acme_idn_plain"
    name = Field(str)


class Tool(DBObject):
    __type_name__ = "acme.idn.Tool"
    __registry_module__ = "acme_idn_plain"
    name = Field(str)


class Pick(Relationship):
    __type_name__ = "acme.idn.Pick"
    __registry_module__ = "acme_idn_plain"
    bin = Role("acme.idn.Bin", inverse="picks")
    tool = Role("acme.idn.Tool")
    qty = Field(int)


class PickIdentified(Extension):
    __extends__ = "acme.idn.Pick"
    __registry_module__ = "acme_idn_flip"
    __identified__ = True
