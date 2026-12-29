"""The registry module ``acme_stock`` (no dependencies), for the maintained aggregates over a field that a
``change_type`` converts (D152): ``acme.stock.Shelf`` (a name; the maintained aggregates ``load``, the sum of its
boxes' ``grams``, and ``heavy_count``, the count of its boxes whose ``grams`` is over 1000) holds
``acme.stock.Box`` entities through its end ``boxes`` (inverse ``shelf``); a box has ``grams`` (an int) and
``label`` (a text no aggregate reads)."""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Field, Relation

stock = module("acme_stock")


class Shelf(DBObject):
    __type_name__ = "acme.stock.Shelf"
    __registry_module__ = "acme_stock"
    name = Field(str)
    boxes = Relation("acme.stock.Box", cardinality="0..1-to-many", inverse="shelf")
    load = Aggregate(over="boxes", sum="grams", maintained=True)
    heavy_count = Aggregate(over="boxes", where="grams > 1000", count=True, maintained=True)


class Box(DBObject):
    __type_name__ = "acme.stock.Box"
    __registry_module__ = "acme_stock"
    grams = Field(int)
    label = Field(str)
