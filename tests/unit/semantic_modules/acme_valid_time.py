"""The registry modules of valid time (decision D109: a record period declared by ``Validity``):

- ``acme_vt``: the entity ``acme.vt.Customer`` (a name; the many end ``contracts``); the entity ``acme.vt.Contract``
  with a period of dates (``Validity()``: the fields ``valid_from``, required, and ``valid_to``, open when absent), a
  ``number``, a ``fee`` and the role ``customer`` (inverse ``contracts``); the entities ``acme.vt.PriceList`` (a name,
  the maintained aggregate ``price_total`` over its ``prices``) and ``acme.vt.Product`` (a name); the identified
  relationship ``acme.vt.Price`` (roles ``pricelist`` and ``product``, inverse ends ``prices``; the key ``(pricelist,
  product)``; a ``price``; a period of dates declared on fields the class declares itself, ``starts`` and ``ends``);
  and the entity ``acme.vt.Shift`` with a period of datetimes;
- ``acme_vt_late`` (depends on ``acme_vt``): gives a period to ``acme.vt.Product``, a stored type (an install refused
  while a product is stored).
"""
import datetime

from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Aggregate, Extension, Field, Relation, Relationship, Role, Validity

vt = module("acme_vt")
late = module("acme_vt_late", depends=("acme_vt",))


class Customer(DBObject):
    __type_name__ = "acme.vt.Customer"
    __registry_module__ = "acme_vt"
    name = Field(str)


class Contract(DBObject):
    __type_name__ = "acme.vt.Contract"
    __registry_module__ = "acme_vt"
    __validity__ = Validity()
    number = Field(int)
    fee = Field(int)
    customer = Relation("acme.vt.Customer", cardinality="many-to-one", inverse="contracts")


class PriceList(DBObject):
    __type_name__ = "acme.vt.PriceList"
    __registry_module__ = "acme_vt"
    name = Field(str)
    price_total = Aggregate(over="prices", sum="price", maintained=True)


class Product(DBObject):
    __type_name__ = "acme.vt.Product"
    __registry_module__ = "acme_vt"
    name = Field(str)


class Price(Relationship):
    __type_name__ = "acme.vt.Price"
    __registry_module__ = "acme_vt"
    __identified__ = True
    __key__ = ("pricelist", "product")
    __validity__ = Validity(start="starts", end="ends", kind="date")
    pricelist = Role("acme.vt.PriceList", inverse="prices")
    product = Role("acme.vt.Product", inverse="prices")
    price = Field(int)
    starts = Field(datetime.date, required=True)
    ends = Field(datetime.date)


class Shift(DBObject):
    __type_name__ = "acme.vt.Shift"
    __registry_module__ = "acme_vt"
    __validity__ = Validity(start="opens", end="closes", kind="datetime")
    crew = Field(str)


class ProductPeriod(Extension):
    __extends__ = "acme.vt.Product"
    __registry_module__ = "acme_vt_late"
    __validity__ = Validity()
