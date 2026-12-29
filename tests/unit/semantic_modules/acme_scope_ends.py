"""The registry module ``acme_scope_ends`` (depends on ``proto``), for the per-end scope index (D150): an **ordered**
``many`` end whose members belong to several slices.

- ``Board``: ``Scope(shared=True)``, every reader sees every board; its ``pins`` are ordered (a ``List``);
- ``Pin``: ``Scope(owner="owner")``, an indexed text field: a pin is in its owner's slice; its ``board`` is the inverse
  of ``Board.pins``.
"""
from proto_db.core.dbobject import DBObject
from proto_db.registry import module
from proto_db.semantic import Field, Relation, Scope

module("acme_scope_ends", depends=("proto",))


class Board(DBObject):
    __type_name__ = "acme.ends.Board"
    __registry_module__ = "acme_scope_ends"
    __meaning__ = "A board that pins of several owners hang on, in order"
    __scope__ = Scope(shared=True)
    name = Field(str, required=True)
    pins = Relation("acme.ends.Pin", cardinality="one-to-many", inverse="board", ordered=True)


class Pin(DBObject):
    __type_name__ = "acme.ends.Pin"
    __registry_module__ = "acme_scope_ends"
    __meaning__ = "A pin of one owner on a board"
    __scope__ = Scope(owner="owner")
    label = Field(str, required=True)
    owner = Field(str, indexed=True, meaning="Whose pin it is")
    board = Relation("acme.ends.Board", cardinality="many-to-one", inverse="pins", ordered=True)
