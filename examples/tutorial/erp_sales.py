"""The registry module ``erp_sales``: the sales side of the semantic ERP, declared beside ``erp_model``.

``erp_model`` declares six types (users, groups, memberships, persons, opportunities and quotes). This module
adds twenty, 26 in all, so that several role paths connect the same entities: a sales order reaches its
contact directly (``contact``) and through its opportunity (``opportunity.contact``). It is the schema of the
agent experiment's ERP questions (``docs/kit/semantic/erp_experiment.py``, spec section 9), and of the examples of
the richer models (chapter 13 of the semantic model tutorial).

The experiment asks questions whose answer depends on what a name means, which the stored structure does not say:

* an order line's ``agreed_price`` is the price agreed at the sale; ``erp.PriceListItem.price`` is today's;
* what "sales" counts depends on the business unit (``erp.BusinessUnit.sales_basis``);
* an order's ``state`` is a code, and what each code means is written here in a comment only (the experiment's
  database states it, and what "sales" means per unit, with statements);
* a payment's ``amount`` is in the currency its ``currency`` field holds, and a package's ``weight`` is in
  kilograms, which the field name does not say.

The model also states what the ER and UML diagrams of the sales side draw (spec section 11, decision D84; chapter 13
of the semantic model tutorial): a ``Party`` is abstract and complete (every party is a company or an individual,
and nothing is created as a bare party), a company is never an individual and a key account never a distributor
(disjoint), an order's ``state`` is one of the codes of the enforced enumeration ``erp.OrderState``, a delivery's
``carrier`` one of the described enumeration ``erp.Carrier``, an order has one or more lines and a delivery from 1 to
20 packages.  An order holds at most one line per product (the relationship key of ``erp.OrderLine``), and its state
follows a lifecycle: an active order may be put on hold, cancelled or closed, an order on hold reactivated or
cancelled, and a cancelled or a closed order is final.

The registry module name is the import path, ``erp_sales``: put ``examples/tutorial`` on ``sys.path``.
"""
from datetime import date
from decimal import Decimal

from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import (Aggregate, Computed, Enum, Field, Relation, RelationTo, Relationship, Role)

import erp_model  # noqa: F401  (registers the module this one depends on)

sales = module("erp_sales", depends=("erp_model",))


class BusinessUnit(DBObject):
    __type_name__ = "erp.BusinessUnit"
    __meaning__ = "A division of the company that sells on its own account"
    __label__ = "Business unit"
    __key__ = ("name",)
    name = Field(str, required=True, label="Name")
    sales_basis = Field(Enum("orders", "invoices"), required=True,
                        meaning="What the unit counts as its sales: the orders it books or the invoices it issues")
    orders = Relation("erp.SalesOrder", cardinality="one-to-many", inverse="business_unit")
    invoices = Relation("erp.Invoice", cardinality="one-to-many", inverse="business_unit")


class Country(DBObject):
    __type_name__ = "erp.Country"
    __meaning__ = "A country where the company has customers or warehouses"
    __label__ = "Country"
    __key__ = ("code",)
    code = Field(str, required=True, label="Code")
    name = Field(str, required=True, label="Name")


class Currency(DBObject):
    __type_name__ = "erp.Currency"
    __meaning__ = "A currency in which prices are listed"
    __label__ = "Currency"
    __key__ = ("code",)
    code = Field(str, required=True, label="Code")
    name = Field(str, required=True, label="Name")
    price_lists = Relation("erp.PriceList", cardinality="one-to-many", inverse="currency")


class Party(DBObject):
    __type_name__ = "erp.Party"
    __meaning__ = "Someone the company does business with"
    __label__ = "Party"
    __abstract__ = True             # never created as a bare party ...
    __complete__ = True             # ... every party is one of its subtypes
    name = Field(str, required=True, label="Name")
    addresses = Relation("erp.Address", cardinality="one-to-many", inverse="party")


class Company(Party):
    __type_name__ = "erp.Company"
    __meaning__ = "A company that buys from us"
    __label__ = "Company"
    __disjoint_with__ = ("erp.Individual",)
    orders = Relation("erp.SalesOrder", cardinality="one-to-many", inverse="customer")
    payments = Relation("erp.Payment", cardinality="one-to-many", inverse="company")


class KeyAccount(Company):
    __type_name__ = "erp.KeyAccount"
    __meaning__ = "A customer company managed by a dedicated account manager"
    __label__ = "Key account"
    __disjoint_with__ = ("erp.Distributor",)
    account_manager = Field(str, label="Account manager", sensitivity="personal")


class Distributor(Company):
    __type_name__ = "erp.Distributor"
    __meaning__ = "A company that resells our products"
    __label__ = "Distributor"
    territory = Field(str, label="Territory")


class Individual(Party):
    __type_name__ = "erp.Individual"
    __meaning__ = "A private person who buys from us"
    __label__ = "Individual"
    email = Field(str, label="Email", sensitivity="personal")


class Address(DBObject):
    __type_name__ = "erp.Address"
    __meaning__ = "A postal address of a party"
    __label__ = "Address"
    street = Field(str, required=True, label="Street")
    city = Field(str, required=True, label="City")
    country = Relation("erp.Country", cardinality="many-to-one", inverse="addresses")


class Product(DBObject):
    __type_name__ = "erp.Product"
    __meaning__ = "A product the company sells"
    __label__ = "Product"
    __key__ = ("name",)
    name = Field(str, required=True, label="Name")
    sku = Field(str, label="SKU")


class PriceList(DBObject):
    __type_name__ = "erp.PriceList"
    __meaning__ = "The current prices of the products, in one currency"
    __label__ = "Price list"
    __key__ = ("name",)
    name = Field(str, required=True, label="Name")
    currency = Relation("erp.Currency", cardinality="many-to-one", inverse="price_lists")


class PriceListItem(Relationship):
    __type_name__ = "erp.PriceListItem"
    __meaning__ = "The price of a product in a price list"
    price_list = Role("erp.PriceList", inverse="items")
    product = Role("erp.Product", inverse="price_items")
    price = Field(Decimal, required=True, unit="currency:price_list",
                  meaning="The current price of the product; orders keep the price agreed at their sale")


class SalesOrder(DBObject):
    __type_name__ = "erp.SalesOrder"
    __meaning__ = "An order of a customer company, for one business unit"
    __label__ = "Sales order"
    __synonyms__ = ["order"]
    __key__ = ("number",)
    number = Field(int, required=True, label="Number")
    date = Field(date, label="Date")
    # The codes of the state: A active, H on hold for credit, X cancelled, C closed.  (A comment: the code does
    # not say it, which is what the experiment's questions on the state test; the experiment's database states it
    # with value_meaning statements, docs/kit/semantic/erp_experiment.py.)
    state = Field(Enum("A", "H", "X", "C", name="erp.OrderState", enforced=True), default="A",
                  transitions={"A": ["H", "X", "C"], "H": ["A", "X"]})        # X and C are final
    customer = Relation("erp.Company", cardinality="many-to-one", inverse="orders")
    contact = Relation("erp.Person", cardinality="many-to-one", inverse="orders")
    opportunity = Relation("erp.Opportunity", cardinality="many-to-one", inverse="orders")
    business_unit = Relation("erp.BusinessUnit", cardinality="many-to-one", inverse="orders")
    lines = RelationTo("erp.OrderLine", role="order", ordered=True, cardinality="1..*")
    total = Aggregate(over="lines", sum="amount", maintained=True, unit="currency:order")
    invoices = Relation("erp.Invoice", cardinality="one-to-many", inverse="order")
    deliveries = Relation("erp.Delivery", cardinality="one-to-many", inverse="order")


class OrderLine(Relationship):
    __type_name__ = "erp.OrderLine"
    __meaning__ = "A product on an order, with the terms agreed at the sale"
    __key__ = ("order", "product")          # one line per product on an order
    order = Role("erp.SalesOrder", inverse="lines", ordered=True, inverse_cardinality="1..*")
    product = Role("erp.Product", inverse="order_lines")
    quantity = Field(Decimal, required=True, unit="unit:product")
    agreed_price = Field(Decimal, required=True, unit="currency:order",
                         meaning="The unit price agreed at the sale; not the product's current price")
    amount = Computed("quantity * agreed_price", unit="currency:order")


class Invoice(DBObject):
    __type_name__ = "erp.Invoice"
    __meaning__ = "A bill sent to a customer for an order"
    __label__ = "Invoice"
    __key__ = ("number",)
    number = Field(int, required=True, label="Number")
    date = Field(date, label="Date")
    amount = Field(Decimal, required=True, unit="currency:order", meaning="The amount billed")
    order = Relation("erp.SalesOrder", cardinality="many-to-one", inverse="invoices")
    business_unit = Relation("erp.BusinessUnit", cardinality="many-to-one", inverse="invoices")


class Payment(DBObject):
    __type_name__ = "erp.Payment"
    __meaning__ = "Money received from a company"
    __label__ = "Payment"
    date = Field(date, label="Date")
    amount = Field(Decimal, required=True, unit="currency:currency")
    currency = Field(str, required=True)        # an ISO 4217 code: the unit of ``amount``
    company = Relation("erp.Company", cardinality="many-to-one", inverse="payments")
    invoice = Relation("erp.Invoice", cardinality="0..1")       # a payment may not settle one invoice


class Warehouse(DBObject):
    __type_name__ = "erp.Warehouse"
    __meaning__ = "A place where products are stored and shipped from"
    __label__ = "Warehouse"
    __key__ = ("name",)
    name = Field(str, required=True, label="Name")
    country = Relation("erp.Country", cardinality="many-to-one", inverse="warehouses")
    moves = Relation("erp.StockMove", cardinality="one-to-many", inverse="warehouse")


class StockMove(DBObject):
    __type_name__ = "erp.StockMove"
    __meaning__ = "A movement of a product into or out of a warehouse"
    __label__ = "Stock move"
    date = Field(date, label="Date")
    quantity = Field(Decimal, required=True, unit="unit:product")
    product = Relation("erp.Product", cardinality="many-to-one", inverse="moves")
    warehouse = Relation("erp.Warehouse", cardinality="many-to-one", inverse="moves")


class Delivery(DBObject):
    __type_name__ = "erp.Delivery"
    __meaning__ = "A shipment of an order, in packages"
    __label__ = "Delivery"
    date = Field(date, label="Date")
    # A described enumeration (D84): published with its values and not enforced, until a tighten audits the stored
    # deliveries and makes it structural (chapter 13 of the semantic model tutorial).
    carrier = Field(Enum("truck", "rail", "air", name="erp.Carrier", meaning="How a delivery travels"))
    order = Relation("erp.SalesOrder", cardinality="many-to-one", inverse="deliveries")
    warehouse = Relation("erp.Warehouse", cardinality="many-to-one", inverse="deliveries")
    packages = Relation("erp.Package", cardinality="one-to-1..20", inverse="delivery")


class Package(DBObject):
    __type_name__ = "erp.Package"
    __meaning__ = "One parcel of a delivery"
    __label__ = "Package"
    number = Field(int, required=True, label="Number")
    weight = Field(Decimal, required=True, unit="mass:kg")
    delivery = Relation("erp.Delivery", cardinality="1..20-to-one", inverse="packages")
