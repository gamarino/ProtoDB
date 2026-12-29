"""The registry module ``acme_through_role`` (no dependencies): a maintained aggregate whose ``where`` reads
through a role of its members (``supplier.active``).  A change of the supplier is not a change of the part, so
nothing would move the stored total: refused at composition (D126)."""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Field, Relation

through_role = module("acme_through_role")


class Supplier(DBObject):
    __type_name__ = "acme.through.Supplier"
    name = Field(str)
    active = Field(bool)
    rating = Field(int)
    parts = Relation("acme.through.Part", cardinality="one-to-many", inverse="supplier")


class Part(DBObject):
    __type_name__ = "acme.through.Part"
    amount = Field(int)
    supplier = Relation("acme.through.Supplier", cardinality="many-to-one", inverse="parts")
    bin = Relation("acme.through.Bin", cardinality="many-to-one", inverse="parts")


class Bin(DBObject):
    __type_name__ = "acme.through.Bin"
    parts = Relation("acme.through.Part", cardinality="one-to-many", inverse="bin")
    total = Aggregate(over="parts", sum="amount", where="supplier.active", maintained=True)
