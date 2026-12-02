"""The registry modules of the transaction audit's tests (Task 22d): structural invariants that read a defined concept
the module does not declare (a statement states it), so an install and a change of the concept can be audited
together.

- ``acme_vip_rule`` (depends on ``acme_sales``): ``not vip`` on ``acme.sales.Customer`` (``installed_no_vip``);
- ``acme_rel_small`` (depends on ``acme_rel_base``): ``small`` on the relationship ``acme.rel.Lot`` (``small_only``),
  enforced on its atoms.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Invariant

vip_rule = module("acme_vip_rule", depends=("acme_sales",))
rel_small = module("acme_rel_small", depends=("acme_rel_base",))


class CustomerVipRule(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_vip_rule"
    __constraints__ = [
        Invariant("not vip", name="installed_no_vip", meaning="No customer is a VIP"),
    ]


class LotSmallRule(Extension):
    __extends__ = "acme.rel.Lot"
    __registry_module__ = "acme_rel_small"
    __constraints__ = [
        Invariant("small", name="small_only", meaning="A lot is small"),
    ]
