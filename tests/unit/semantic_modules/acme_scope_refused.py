"""Registry modules (each depends on ``acme_sales``) whose scope declarations composition refuses (D115), one rule each:

- ``acme_scope_unindexed``: an attribute key on a field that is not ``indexed=True`` (no index serves it);
- ``acme_scope_no_inverse``: a role key on a role without an inverse (nothing serves the bound target's members);
- ``acme_scope_many_through``: ``through`` a ``many`` end (a record belongs to one parent);
- ``acme_scope_open_key``: a type whose key (``name``) names no scope key and that does not declare it
  ``unique_across_slices`` (a uniqueness refusal would say that a record exists in another slice);
- ``acme_scope_unknown``: a key on an element the type does not declare.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Relation, Scope

for _name in ("acme_scope_unindexed", "acme_scope_no_inverse", "acme_scope_many_through", "acme_scope_open_key",
              "acme_scope_unknown"):
    module(_name, depends=("acme_sales",))


class Unindexed(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_scope_unindexed"
    __scope__ = Scope(owner="seller")
    seller = Field(str, meaning="Who sells the order")


class NoInverse(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_scope_no_inverse"
    __scope__ = Scope(company="billed_by")
    billed_by = Relation("acme.core.Company", cardinality="many-to-one", meaning="The company that bills the order")


class ManyThrough(Extension):
    __extends__ = "acme.core.Company"
    __registry_module__ = "acme_scope_many_through"
    __scope__ = Scope(through="orders")


class OpenKey(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_scope_open_key"
    __scope__ = Scope(company="company")


class Unknown(Extension):
    __extends__ = "acme.sales.Order"
    __registry_module__ = "acme_scope_unknown"
    __scope__ = Scope(owner="nobody")
