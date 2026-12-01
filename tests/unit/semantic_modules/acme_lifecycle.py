"""The registry modules of the relationship keys and lifecycles (phase 7; spec section 11; Task 21; D84):
``acme_lc`` (no dependencies) and, each depending on it, the later modules whose installs the tests refuse or accept:

- ``acme_lc``: ``acme.lc.Basket``, whose ``items`` end holds ``acme.lc.Item`` atoms (a relationship of a basket and an
  ``acme.lc.Fruit``, without a key) and whose ``slots`` end holds ``acme.lc.Slot`` atoms (a basket and a fruit at a
  ``position``, keyed by ``("basket", "position")``: a key with a field); ``acme.lc.Door``, whose ``state`` has the
  lifecycle open -> closed -> locked -> closed -> open (``locked`` is reached and left through ``closed`` only) and
  whose intent ``force_open`` sets it to ``open`` directly; ``acme.lc.Gate``, whose ``state`` has no lifecycle;
- ``acme_lc_key``: gives the stored relationship ``acme.lc.Item`` the key ``("basket", "fruit")`` (audited at
  install);
- ``acme_lc_key_again``: restates that key (the module of a later revision over a key an earlier writer stored
  without enforcing it: the install enforces it, audited);
- ``acme_lc_flow``: gives the stored field ``acme.lc.Gate.state`` a lifecycle (a rule on changes, not on stored
  states: nothing stored can violate it).
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Enum, Extension, Field, RelationTo, Relationship, Role, intent

lc = module("acme_lc")
later_key = module("acme_lc_key", depends=("acme_lc",))
later_flow = module("acme_lc_flow", depends=("acme_lc",))
later_key_again = module("acme_lc_key_again", depends=("acme_lc_key",))

DOOR = {"open": ["closed"], "closed": ["open", "locked"], "locked": ["closed"]}


class Fruit(DBObject):
    __type_name__ = "acme.lc.Fruit"
    __registry_module__ = "acme_lc"
    __key__ = ("name",)
    name = Field(str)


class Item(Relationship):
    __type_name__ = "acme.lc.Item"
    __registry_module__ = "acme_lc"
    basket = Role("acme.lc.Basket", inverse="items")
    fruit = Role("acme.lc.Fruit")
    grade = Field(str)


class Slot(Relationship):
    __type_name__ = "acme.lc.Slot"
    __registry_module__ = "acme_lc"
    __key__ = ("basket", "position")
    basket = Role("acme.lc.Basket", inverse="slots")
    fruit = Role("acme.lc.Fruit")
    position = Field(int)


class Basket(DBObject):
    __type_name__ = "acme.lc.Basket"
    __registry_module__ = "acme_lc"
    __key__ = ("label",)
    label = Field(str)
    items = RelationTo("acme.lc.Item", role="basket")
    slots = RelationTo("acme.lc.Slot", role="basket")


class Door(DBObject):
    __type_name__ = "acme.lc.Door"
    __registry_module__ = "acme_lc"
    state = Field(Enum("open", "closed", "locked"), default="open", transitions=DOOR)

    @intent(meaning="Open the door, whatever its state")
    def force_open(self):
        return self.with_(state="open")


class Gate(DBObject):
    __type_name__ = "acme.lc.Gate"
    __registry_module__ = "acme_lc"
    state = Field(Enum("open", "shut"))


class ItemKey(Extension):
    __extends__ = "acme.lc.Item"
    __registry_module__ = "acme_lc_key"
    __key__ = ("basket", "fruit")


class ItemKeyAgain(Extension):
    __extends__ = "acme.lc.Item"
    __registry_module__ = "acme_lc_key_again"
    __key__ = ("basket", "fruit")


class GateFlow(Extension):
    __extends__ = "acme.lc.Gate"
    __registry_module__ = "acme_lc_flow"
    state = Field(Enum("open", "shut"), transitions={"open": ["shut"]})
