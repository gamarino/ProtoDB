"""The registry modules ``acme_qty`` (no dependencies), and ``acme_qty_reuse``, ``acme_qty_leaf`` and
``acme_qty_base`` (each depends on ``acme_qty``), for the migration tests (phase 5; spec section 7; Task 15; D78):

- ``acme_qty``: ``acme.inv.Item`` with plain fields that no expression, key or index of the catalog reads, so each
  can be renamed, retyped or retired: ``qty`` (an int), ``label`` (a text, which the Python computed attribute
  ``shout`` reads) and the secret ``code`` (a text); ``weight`` (an int), which the computed attribute ``heavy``
  reads, so it can be renamed (the expression reads the alias) but not retired.  ``acme.inv.Bin`` holds items
  through an end without an inverse, so a query reaches items through a role.  ``acme.kind.Base`` and its subtype
  ``acme.kind.Sub`` (the field ``note``) share a namespace;
- ``acme_qty_reuse``: restates the field ``label`` of ``acme.inv.Item`` with another meaning: a
  compatible restatement before any migration, and the reuse of a name that E3 refuses
  once a migration renamed or retired it;
- ``acme_qty_leaf``: a new subtype ``acme.kind.Leaf`` of ``acme.kind.Sub`` that declares ``note``;
- ``acme_qty_base``: extends the supertype ``acme.kind.Base`` with ``note``.
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Computed, Extension, Field, Relation

qty = module("acme_qty")
reuse = module("acme_qty_reuse", depends=("acme_qty",))
leaf = module("acme_qty_leaf", depends=("acme_qty",))
base = module("acme_qty_base", depends=("acme_qty",))


class Item(DBObject):
    __type_name__ = "acme.inv.Item"
    __registry_module__ = "acme_qty"
    __meaning__ = "Something kept in stock"
    qty = Field(int, meaning="How many are in stock")
    label = Field(str, meaning="What the item is called on its shelf")
    code = Field(str, sensitivity="secret", meaning="The supplier's internal code")
    weight = Field(int, meaning="The weight of one item, in grams")
    heavy = Computed("weight > 1000", meaning="Whether one item weighs more than a kilogram")
    shout = Computed(lambda self: (self.label or "<none>").upper(), meaning="The label in capitals")


class Bin(DBObject):
    __type_name__ = "acme.inv.Bin"
    __registry_module__ = "acme_qty"
    name = Field(str, required=True)
    items = Relation("acme.inv.Item", cardinality="many-to-many")


class ItemReuse(Extension):
    __extends__ = "acme.inv.Item"
    __registry_module__ = "acme_qty_reuse"

    label = Field(str, meaning="The name printed on the item's tag")


class Base(DBObject):
    __type_name__ = "acme.kind.Base"
    __registry_module__ = "acme_qty"
    size = Field(int)


class Sub(Base):
    __type_name__ = "acme.kind.Sub"
    __registry_module__ = "acme_qty"
    note = Field(str)


class Leaf(Sub):
    __type_name__ = "acme.kind.Leaf"
    __registry_module__ = "acme_qty_leaf"
    note = Field(str, meaning="A note on a leaf")


class BaseNote(Extension):
    __extends__ = "acme.kind.Base"
    __registry_module__ = "acme_qty_base"

    note = Field(str, meaning="A note on any kind")
