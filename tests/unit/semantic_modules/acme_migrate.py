"""The registry module ``acme_migrate`` (depends on ``acme_sales`` and ``acme_qty``), for the structural migration
tests (phase 5; spec section 7; Task 16; D78):

- ``acme.inv.Item`` gains ``owner_name``, a text that holds the cell name of the customer who owns the item: the
  attribute an ``attribute_to_role`` migration turns into the role ``owner``;
- ``acme.sales.Customer`` gains ``liked``, a ``many`` end of products without an inverse: the relation a
  ``relation_to_relationship`` migration turns into the relationship ``acme.sales.Liking``;
- ``acme.sales.Liking`` is that relationship: the roles ``customer`` and ``target`` (neither with an inverse in the
  code; the migration composes ``customer``'s) and the field ``since``.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, Field, Relation, Relationship, Role

migrate = module("acme_migrate", depends=("acme_sales", "acme_qty"))


class ItemOwner(Extension):
    __extends__ = "acme.inv.Item"
    __registry_module__ = "acme_migrate"

    owner_name = Field(str, meaning="The cell name of the customer who owns the item")


class CustomerLikes(Extension):
    __extends__ = "acme.sales.Customer"
    __registry_module__ = "acme_migrate"

    liked = Relation("acme.catalog.Product", cardinality="many", meaning="The products the customer likes")


class Liking(Relationship):
    __type_name__ = "acme.sales.Liking"
    __registry_module__ = "acme_migrate"
    __meaning__ = "A customer likes a product, since a date"

    customer = Role("acme.sales.Customer")
    target = Role("acme.catalog.Product")
    since = Field(str, meaning="Since when, an ISO date")
