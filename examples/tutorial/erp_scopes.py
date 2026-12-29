"""The registry module ``erp_scopes``: who may see what in the ERP (decisions D115 to D117).

Chapter 16 of the semantic model tutorial (``docs/tutorial/semantic-model/16-who-may-see-what.md``) installs it.  It
adds no type and no field: it declares, on the types of ``erp_model`` and ``erp_sales``, which stored value puts a
record in a slice of the data, so that a session opened with a principal (``semantic(tr, principal=...)``) reads only
the slices that principal is bound to.

* ``erp.Opportunity`` is sliced by its ``owner`` (the dimension ``owner``): a salesperson's agent reads the deals its
  person owns.  A role key is served by the role's inverse, ``erp.User.opportunities``.
* ``erp.Quote`` belongs to its opportunity (``through``): a quote is visible when its deal is.
* ``erp.SalesOrder`` is sliced by its ``business_unit`` (the dimension ``company``: several units share one
  database).  An order's key, its ``number``, is unique across every unit on purpose, so the scope declares it
  ``unique_across_slices``: refusing a duplicate number says that the number exists in another unit, and ``describe``
  states that known disclosure.
* ``erp.OrderLine`` belongs to its order.
* ``erp.User``, ``erp.Person`` and ``erp.Company`` (with its subtypes) are ``shared``: every reader of the type sees
  every user, contact and customer (what it reads through them, a user's pipeline, is still in its scope).
* Every other type (business units, invoices, payments, ...) declares no scope: no scoped caller reads it.

The principals, their roles and their bindings live in the system module ``proto``, which this module depends on.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Scope

import erp_sales  # noqa: F401  (registers the modules this one depends on)

module("erp_scopes", depends=("erp_model", "erp_sales", "proto"))


class OpportunityScope(Extension):
    __extends__ = "erp.Opportunity"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(owner="owner")


class QuoteScope(Extension):
    __extends__ = "erp.Quote"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(through="opportunity")


class SalesOrderScope(Extension):
    __extends__ = "erp.SalesOrder"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(company="business_unit", unique_across_slices=("number",))


class OrderLineScope(Extension):
    __extends__ = "erp.OrderLine"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(through="order")


class UserScope(Extension):
    __extends__ = "erp.User"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(shared=True)


class PersonScope(Extension):
    __extends__ = "erp.Person"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(shared=True)


class CompanyScope(Extension):
    __extends__ = "erp.Company"
    __registry_module__ = "erp_scopes"
    __scope__ = Scope(shared=True)
