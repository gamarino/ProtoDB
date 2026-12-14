"""The registry module ``erp_pricing``: relationship identity, valid time and lineage (decisions D108, D109, D111).

Page 13a of the semantic model tutorial (``docs/tutorial/semantic-model/13a-identity-and-valid-time.md``) installs it.

* ``erp.PriceAgreement`` is the price of a product in a price list, **from a date**: an identified relationship
  (``__identified__``: each agreement lives in a cell of its own, so it is updated in place, carries notes, is read
  as of any version and takes part in other relationships) with a valid-time period (``__validity__``: the dates
  ``valid_from``, required, and ``valid_to``, open when absent).  Its key, the price list and the product, holds
  per period: two agreements for one product in one list may not overlap in time.
* ``erp.PriceQuote`` relates an opportunity to the agreement it was quoted at: a relationship whose role targets another
  relationship, which only an identified one can be.  Its ``agreement`` is bound by identity (the quote keeps the
  agreement it was made at); its ``current`` is bound by lineage: it follows what succeeded that agreement in the
  world, to the agreement in force at the date read.
"""
from decimal import Decimal

from proto_db.registry import module
from proto_db.semantic import Field, Relationship, Role, Validity

import erp_model  # noqa: F401  (registers the modules this one depends on)
import erp_sales  # noqa: F401

pricing = module("erp_pricing", depends=("erp_model", "erp_sales"))


class PriceAgreement(Relationship):
    __type_name__ = "erp.PriceAgreement"
    __meaning__ = "The price of a product in a price list during a period"
    __label__ = "Price agreement"
    __identified__ = True
    __key__ = ("price_list", "product")
    __validity__ = Validity(start="valid_from", end="valid_to", kind="date")
    price_list = Role("erp.PriceList", inverse="agreements")
    product = Role("erp.Product", inverse="agreements")
    price = Field(Decimal, required=True, unit="currency:price_list",
                  meaning="The price of the product in the list while the agreement is valid")


class PriceQuote(Relationship):
    __type_name__ = "erp.PriceQuote"
    __meaning__ = "A quantity of a product quoted to an opportunity at a price agreement"
    opportunity = Role("erp.Opportunity", inverse="price_quotes")
    agreement = Role("erp.PriceAgreement", inverse="price_quotes")
    current = Role("erp.PriceAgreement", binding="lineage",
                   meaning="The agreement in force at the date read, in the lineage of the agreement quoted")
    quantity = Field(Decimal, required=True, meaning="The quantity quoted")
