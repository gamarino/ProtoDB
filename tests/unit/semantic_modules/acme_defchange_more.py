"""The registry modules of the fix round of the definition caveats (issue #8, D105), from the review's probes:

- ``dcd_base`` and ``dcd_v2``: ``dcd.Deal.stage`` whose default becomes ``"won"`` (a stored record without a stage
  reads the new default, so a sum over the open deals moves), and the Python-only computed ``dcd.Deal.pyval``
  redefined by a new callable (the catalog holds no expression, only who contributed it);
- ``dcd_gov``: restates ``dcd.Deal.amount`` with governance only (a sensitivity, a certification, a deprecation and a
  caveat): no change of what the amount means;
- ``dcs_base`` and ``dcs_v2``: ``dcs.Big``, a subtype of ``dcs.Deal``, whose own restatement of the inherited
  computed ``score`` changes its expression;
- ``dcn_base``, ``dcn_sub`` and ``dcn_rich`` (fix round 3): ``dcn.Deal`` with a Python-only computed ``pyscore``;
  ``dcn_sub`` adds the empty subtype ``dcn.Big`` (no change of any definition), ``dcn_rich`` the subtype ``dcn.Rich``
  that restates ``amount`` with a unit (a change, on the subtype).
"""
from decimal import Decimal

from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Computed, Enum, Extension, Field, Relation

base = module("dcd_base")
v2 = module("dcd_v2", depends=("dcd_base",))
governance = module("dcd_gov", depends=("dcd_base",))
sub_base = module("dcs_base")
sub_v2 = module("dcs_v2", depends=("dcs_base",))
new_base = module("dcn_base")
new_sub = module("dcn_sub", depends=("dcn_base",))
new_rich = module("dcn_rich", depends=("dcn_base",))


class Rep(DBObject):
    __type_name__ = "dcd.Rep"
    __registry_module__ = "dcd_base"
    login = Field(str, required=True)
    deals = Relation("dcd.Deal", cardinality="one-to-many", inverse="owner")
    pipeline = Aggregate(over="deals", where="stage == 'open'", sum="amount")


class Deal(DBObject):
    __type_name__ = "dcd.Deal"
    __registry_module__ = "dcd_base"
    amount = Field(Decimal, required=True)
    stage = Field(Enum("open", "won", "lost"), default="open")
    pyval = Computed(lambda d: d.amount * 2)
    owner = Relation("dcd.Rep", cardinality="many-to-one", inverse="deals")


class DealV2(Extension):
    __extends__ = "dcd.Deal"
    __registry_module__ = "dcd_v2"

    stage = Field(Enum("open", "won", "lost"), default="won")
    pyval = Computed(lambda d: d.amount * 3)


class SubDeal(DBObject):
    __type_name__ = "dcs.Deal"
    __registry_module__ = "dcs_base"
    amount = Field(Decimal, required=True)
    score = Computed("amount * 1")


class Big(SubDeal):
    __type_name__ = "dcs.Big"
    __registry_module__ = "dcs_base"


class BigV2(Extension):
    __extends__ = "dcs.Big"
    __registry_module__ = "dcs_v2"

    score = Computed("amount * 10")


class DealGovernance(Extension):
    __extends__ = "dcd.Deal"
    __registry_module__ = "dcd_gov"

    amount = Field(Decimal, required=True, sensitivity="secret", certification="finance", deprecated=True,
                   caveats="Before taxes")


class NewDeal(DBObject):
    __type_name__ = "dcn.Deal"
    __registry_module__ = "dcn_base"
    amount = Field(Decimal, required=True)
    pyscore = Computed(lambda d: d.amount * 2)


class NewBig(NewDeal):
    __type_name__ = "dcn.Big"
    __registry_module__ = "dcn_sub"


class NewRich(NewDeal):
    __type_name__ = "dcn.Rich"
    __registry_module__ = "dcn_rich"

    amount = Field(Decimal, required=True, unit="EUR")
