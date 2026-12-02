"""The registry modules of relationship invariants (Task 22c fix round 2: a rule the model calls structural is
enforced on relationship atoms as on entities):

- ``acme_rel``: the entities ``acme.rel.Item`` (with an intent ``clear_stock`` that unrelates its stocks) and
  ``acme.rel.Place`` and the relationship ``acme.rel.Stock``
  (roles ``item`` and ``place``, each with an inverse end ``stocks``; a field ``qty``) with the structural invariant
  ``qty > 0`` (``positive_qty``);
- ``acme_rel_base``: the entities ``acme.rel.Good`` (with an intent ``clear_lots`` that unrelates its lots) and
  ``acme.rel.Depot`` and a relationship ``acme.rel.Lot`` without a rule (roles ``good`` and ``depot``, inverse ends
  ``lots``; a field ``qty``);
- ``acme_rel_positive`` (depends on ``acme_rel_base``): adds the structural invariant ``qty > 0`` to the stored
  relationship ``acme.rel.Lot`` (its stored atoms are audited at install);
- ``acme_rel_warned`` (depends on ``acme_rel_base``): adds ``qty > 0`` at the level ``warned`` to ``acme.rel.Lot``
  (read as described: this revision checks a relationship rule only when it is structural; a promotion audits it);
- ``acme_rel_bounded`` (depends on ``acme_rel``): ``acme.rel.Crate``, whose end ``contents`` holds one or more atoms of
  ``acme.rel.Packed`` (roles ``crate`` and ``item``): the lower bound ``unrelate`` respects;
- ``acme_rel_restate`` (depends on ``acme_rel_positive``): states again ``positive_lot`` on ``acme.rel.Lot`` (over a
  catalog whose ``acme_rel_positive`` an earlier release stored, its install enforces the rule: audited);
- ``acme_rel_far`` (depends on ``acme_rel_base``): a structural invariant on ``acme.rel.Lot`` through a role into
  another entity (refused at composition, as on an entity).
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Invariant, Relationship, Role, intent, intent_context

rel = module("acme_rel")
base = module("acme_rel_base")
positive = module("acme_rel_positive", depends=("acme_rel_base",))
warned = module("acme_rel_warned", depends=("acme_rel_base",))
far = module("acme_rel_far", depends=("acme_rel_base",))
restate = module("acme_rel_restate", depends=("acme_rel_positive",))
bounded = module("acme_rel_bounded", depends=("acme_rel",))


class Item(DBObject):
    __type_name__ = "acme.rel.Item"
    __registry_module__ = "acme_rel"
    name = Field(str)

    @intent(meaning="Remove every stock of the item")
    def clear_stock(self):
        context = intent_context()
        for atom in list(context.get(context.target).stocks or ()):
            context.unrelate(atom)


class Place(DBObject):
    __type_name__ = "acme.rel.Place"
    __registry_module__ = "acme_rel"
    name = Field(str)


class Stock(Relationship):
    __type_name__ = "acme.rel.Stock"
    __registry_module__ = "acme_rel"
    item = Role("acme.rel.Item", inverse="stocks")
    place = Role("acme.rel.Place", inverse="stocks")
    qty = Field(int)
    __constraints__ = (Invariant("qty > 0", name="positive_qty", meaning="A stock holds a positive quantity",
                                 message="The quantity {qty} is not positive"),)


class Good(DBObject):
    __type_name__ = "acme.rel.Good"
    __registry_module__ = "acme_rel_base"
    name = Field(str)

    @intent(meaning="Remove every lot of the good")
    def clear_lots(self):
        context = intent_context()
        for atom in list(context.get(context.target).lots or ()):
            context.unrelate(atom)


class Depot(DBObject):
    __type_name__ = "acme.rel.Depot"
    __registry_module__ = "acme_rel_base"
    name = Field(str)


class Lot(Relationship):
    __type_name__ = "acme.rel.Lot"
    __registry_module__ = "acme_rel_base"
    good = Role("acme.rel.Good", inverse="lots")
    depot = Role("acme.rel.Depot", inverse="lots")
    qty = Field(int)


class LotPositive(Extension):
    __extends__ = "acme.rel.Lot"
    __registry_module__ = "acme_rel_positive"
    __constraints__ = (Invariant("qty > 0", name="positive_lot", meaning="A lot holds a positive quantity"),)


class LotRestated(Extension):
    __extends__ = "acme.rel.Lot"
    __registry_module__ = "acme_rel_restate"
    __constraints__ = (Invariant("qty > 0", name="positive_lot", meaning="A lot holds a positive quantity"),)


class LotWarned(Extension):
    __extends__ = "acme.rel.Lot"
    __registry_module__ = "acme_rel_warned"
    __constraints__ = (Invariant("qty > 0", name="warned_lot", meaning="A lot holds a positive quantity",
                                 enforced=False, level="warned"),)


class LotFar(Extension):
    __extends__ = "acme.rel.Lot"
    __registry_module__ = "acme_rel_far"
    __constraints__ = (Invariant("good.name != ''", name="named_good", meaning="A lot's good has a name"),)


class Crate(DBObject):
    __type_name__ = "acme.rel.Crate"
    __registry_module__ = "acme_rel_bounded"
    name = Field(str)


class Packed(Relationship):
    __type_name__ = "acme.rel.Packed"
    __registry_module__ = "acme_rel_bounded"
    crate = Role("acme.rel.Crate", inverse="contents", inverse_cardinality="1..*")
    item = Role("acme.rel.Item", inverse="packings")
