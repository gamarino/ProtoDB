"""The registry module ``erp_demo``: the scopes of the public demonstration (decision D125).

Page 16a of the semantic model tutorial (``docs/tutorial/semantic-model/16a-serving-an-agent-over-http.md``) and the
demonstration database (``examples/demo/build_demo.py``) install it after ``erp_pricing`` and ``erp_scopes``.  It
makes the pricing story of chapter 13a (agreements with a period, a correction, a change in the world, quotes that
keep their agreement and follow its lineage) readable per company, beside the orders ``erp_scopes`` already slices
by business unit:

* ``erp.BusinessUnit`` (the company of the demonstration) gains ``code``, an indexed field, and is sliced by it in the
  dimension ``company``: a caller bound to the code ``NORTH`` reads the North unit, and reads nothing of the South
  one.  Its key, the unit's name, is unique across slices on purpose (``describe`` states that known disclosure).
* ``erp.PriceList`` gains the unit it belongs to, ``business_unit`` (a role key of the same dimension, served by the
  unit's inverse end ``price_lists``).  Its name is unique across slices too.
* ``erp.PriceAgreement`` belongs to its price list, and ``erp.PriceQuote`` to the agreement it was quoted at.
* ``erp.Product`` and ``erp.Currency`` are ``shared``: every principal reads the catalogue.

A principal of the demonstration is bound, on ``company``, to a unit's handle (what the role keys compare) and to its
code (what the unit's own key compares).
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Relation, Scope

import erp_pricing  # noqa: F401  (registers the modules this one depends on)
import erp_scopes  # noqa: F401

module("erp_demo", depends=("erp_model", "erp_sales", "erp_pricing", "erp_scopes", "proto"))


class BusinessUnitScope(Extension):
    __extends__ = "erp.BusinessUnit"
    __registry_module__ = "erp_demo"
    __scope__ = Scope(company="code", unique_across_slices=("name",))
    code = Field(str, indexed=True, label="Code", meaning="The code a principal of the unit is bound to")
    price_lists = Relation("erp.PriceList", cardinality="one-to-many", inverse="business_unit",
                           meaning="The price lists the unit sells from")


class PriceListScope(Extension):
    __extends__ = "erp.PriceList"
    __registry_module__ = "erp_demo"
    __scope__ = Scope(company="business_unit", unique_across_slices=("name",))
    business_unit = Relation("erp.BusinessUnit", cardinality="many-to-one", inverse="price_lists",
                             meaning="The unit that sells from the list")


class PriceAgreementScope(Extension):
    __extends__ = "erp.PriceAgreement"
    __registry_module__ = "erp_demo"
    __scope__ = Scope(through="price_list")


class PriceQuoteScope(Extension):
    __extends__ = "erp.PriceQuote"
    __registry_module__ = "erp_demo"
    __scope__ = Scope(through="agreement")


class ProductScope(Extension):
    __extends__ = "erp.Product"
    __registry_module__ = "erp_demo"
    __scope__ = Scope(shared=True)


class CurrencyScope(Extension):
    __extends__ = "erp.Currency"
    __registry_module__ = "erp_demo"
    __scope__ = Scope(shared=True)
