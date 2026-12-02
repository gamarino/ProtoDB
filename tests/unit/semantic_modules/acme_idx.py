"""The registry modules ``acme_idx`` (no dependencies) and ``acme_idx_late`` (depends on ``acme_idx``), for the test
of an index declared after a rename moved the key it files by (phase 5; spec section 7.3; Task 15; D78):

- ``acme_idx``: ``acme.idx.Board``, ``acme.idx.Pin`` and the relationship ``acme.idx.Mark``, whose roles
  ``board`` (inverse ``marks``, no index) and ``pin`` place a pin on a board, with the field ``slot`` that no
  expression, key or index reads, so a rename moves its storage key;
- ``acme_idx_late``: extends ``acme.idx.Mark`` with the role ``ranked_on`` (inverse ``ranked``), whose end
  indexes its members by ``pos``, the name a rename gave ``slot``, and with the role ``listed_on`` (inverse
  ``listed``), indexed by the alias ``slot``.
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Relationship, Role

idx = module("acme_idx")
late = module("acme_idx_late", depends=("acme_idx",))


class Board(DBObject):
    __type_name__ = "acme.idx.Board"
    __registry_module__ = "acme_idx"
    name = Field(str)


class Pin(DBObject):
    __type_name__ = "acme.idx.Pin"
    __registry_module__ = "acme_idx"
    colour = Field(str)


class Mark(Relationship):
    __type_name__ = "acme.idx.Mark"
    __registry_module__ = "acme_idx"
    board = Role("acme.idx.Board", inverse="marks")
    pin = Role("acme.idx.Pin")
    slot = Field(int, meaning="Where the mark sits on its board")


class MarkRanked(Extension):
    __extends__ = "acme.idx.Mark"
    __registry_module__ = "acme_idx_late"

    ranked_on = Role("acme.idx.Board", inverse="ranked", index_by=["pos"])
    listed_on = Role("acme.idx.Board", inverse="listed", index_by=["slot"])
