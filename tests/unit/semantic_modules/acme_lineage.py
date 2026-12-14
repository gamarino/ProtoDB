"""The registry module of lineage (decision D111: identity across periods), ``acme_ln``:

- ``acme.ln.PriceList`` and ``acme.ln.Product`` (a name each);
- the identified relationship ``acme.ln.Price`` (roles ``pricelist`` and ``product``, inverse ends ``prices``; the key
  ``(pricelist, product)``; a ``price``; a period of dates, ``valid_from`` and ``valid_to``);
- the identified relationship ``acme.ln.Rate`` (roles ``product``, inverse ``rates``, and ``pricelist``; an ``amount``; a period of
  datetimes, ``opens`` and ``closes``);
- the entity ``acme.ln.Contract`` with a period of dates (an entity with a period may be followed by lineage too: its
  lineage is itself);
- the entity ``acme.ln.Customer``: a name and the lineage-bound ``one`` end ``contract``;
- the identified relationship ``acme.ln.Quote``: roles ``customer`` (inverse ``quotes``), ``quoted`` (a price, bound
  by identity: the price the quote was made at) and ``standing`` (a price, bound by lineage: the price in force at the
  date read), and a ``quantity``;
- the identified relationship ``acme.ln.Subscription``: roles ``customer`` (inverse ``subscriptions``) and ``rate``
  (bound by lineage).
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Field, Relation, Relationship, Role, Validity

ln = module("acme_ln")


class PriceList(DBObject):
    __type_name__ = "acme.ln.PriceList"
    __registry_module__ = "acme_ln"
    name = Field(str)


class Product(DBObject):
    __type_name__ = "acme.ln.Product"
    __registry_module__ = "acme_ln"
    name = Field(str)


class Price(Relationship):
    __type_name__ = "acme.ln.Price"
    __registry_module__ = "acme_ln"
    __identified__ = True
    __key__ = ("pricelist", "product")
    __validity__ = Validity()
    pricelist = Role("acme.ln.PriceList", inverse="prices")
    product = Role("acme.ln.Product", inverse="prices")
    price = Field(int)


class Rate(Relationship):
    __type_name__ = "acme.ln.Rate"
    __registry_module__ = "acme_ln"
    __identified__ = True
    __validity__ = Validity(start="opens", end="closes", kind="datetime")
    product = Role("acme.ln.Product", inverse="rates")
    pricelist = Role("acme.ln.PriceList")
    amount = Field(int)


class Contract(DBObject):
    __type_name__ = "acme.ln.Contract"
    __registry_module__ = "acme_ln"
    __validity__ = Validity()
    number = Field(int)


class Customer(DBObject):
    __type_name__ = "acme.ln.Customer"
    __registry_module__ = "acme_ln"
    name = Field(str)
    contract = Relation("acme.ln.Contract", cardinality="0..1", binding="lineage")


class Quote(Relationship):
    __type_name__ = "acme.ln.Quote"
    __registry_module__ = "acme_ln"
    __identified__ = True
    customer = Role("acme.ln.Customer", inverse="quotes")
    quoted = Role("acme.ln.Price")
    standing = Role("acme.ln.Price", binding="lineage")
    quantity = Field(int)


class Subscription(Relationship):
    __type_name__ = "acme.ln.Subscription"
    __registry_module__ = "acme_ln"
    __identified__ = True
    customer = Role("acme.ln.Customer", inverse="subscriptions")
    rate = Role("acme.ln.Rate", binding="lineage")
