"""The registry modules ``dc_base``, ``dc_won`` and ``dc_unit``, for the tests of the caveat on an answer that spans a
change of definition (issue #8, D105).

``dc_base`` declares sales reps (``dc.Rep``) whose deals (``dc.Deal``) carry an amount with no unit, a stage and a
personal ``margin``; a rep's ``pipeline`` is a computed (not maintained) aggregate of the amounts of the deals still
open.  ``dc_won`` redefines ``pipeline`` so that a won deal stays in it (a new expression and a new meaning, which a
later module may restate for a computed attribute); ``dc_unit`` states the unit ``amount`` did not have.
"""
from decimal import Decimal

from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Enum, Extension, Field, Relation

base = module("dc_base")
won = module("dc_won", depends=("dc_base",))
unit = module("dc_unit", depends=("dc_base",))


class Rep(DBObject):
    __type_name__ = "dc.Rep"
    __registry_module__ = "dc_base"
    __meaning__ = "A sales rep who owns deals"
    login = Field(str, required=True, label="Login")
    deals = Relation("dc.Deal", cardinality="one-to-many", inverse="owner")
    pipeline = Aggregate(over="deals", where="stage == 'open'", sum="amount",
                         meaning="The total amount of the rep's open deals")


class Deal(DBObject):
    __type_name__ = "dc.Deal"
    __registry_module__ = "dc_base"
    __meaning__ = "A possible sale"
    amount = Field(Decimal, required=True, meaning="The amount of the sale")
    stage = Field(Enum("open", "won", "lost"), default="open", label="Stage")
    margin = Field(Decimal, sensitivity="personal", meaning="The rep's margin on the deal")
    owner = Relation("dc.Rep", cardinality="many-to-one", inverse="deals")


class WonStaysIn(Extension):
    __extends__ = "dc.Rep"
    __registry_module__ = "dc_won"

    pipeline = Aggregate(over="deals", where="stage != 'lost'", sum="amount",
                         meaning="The total amount of the rep's deals that are not lost: a won deal stays in")


class AmountUnit(Extension):
    __extends__ = "dc.Deal"
    __registry_module__ = "dc_unit"

    amount = Field(Decimal, required=True, unit="currency:EUR", meaning="The amount of the sale")
