"""The registry module ``acme_service`` (depends on ``acme_sales``): ``Inspection``, an entity type whose name a
test first declares as data with another shape, so that installing this code is refused (decision D110: the stored
catalog wins).  The demo does not use it."""
from proto_db.core.dbobject import DBObject
from proto_db.registry import module
from proto_db.semantic import Field

service = module("acme_service", depends=("acme_sales",))


class Inspection(DBObject):
    __type_name__ = "acme.service.Inspection"
    __meaning__ = "An inspection of a customer's site"
    site = Field(int, required=True)
