"""The registry module ``acme_reclass`` (no dependencies), for the review fixes of Task 16 (spec sections 7.4 and
7.6; D78):

- ``acme.rc.T`` (``label``), ``acme.rc.U`` (``x``) and ``acme.rc.S``, a subtype of both: an entity created as a
  ``U`` and reclassified as an ``S`` lives in a cell named for ``U``, which is neither a supertype nor a subtype of
  ``T``, and a migration of ``T.label`` must still find it;
- ``acme.rc.Co`` and its subtype ``acme.rc.Key``, and ``acme.rc.Holder``, whose ``acct`` end (no inverse) targets
  ``acme.rc.Key``: a ``Key`` linked there cannot be reclassified back to ``Co``.
"""
from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Field, Relation

reclass = module("acme_reclass")


class T(DBObject):
    __type_name__ = "acme.rc.T"
    __registry_module__ = "acme_reclass"
    label = Field(str)


class U(DBObject):
    __type_name__ = "acme.rc.U"
    __registry_module__ = "acme_reclass"
    x = Field(int)


class S(T, U):
    __type_name__ = "acme.rc.S"
    __registry_module__ = "acme_reclass"


class Co(DBObject):
    __type_name__ = "acme.rc.Co"
    __registry_module__ = "acme_reclass"
    nm = Field(str)


class Key(Co):
    __type_name__ = "acme.rc.Key"
    __registry_module__ = "acme_reclass"


class Holder(DBObject):
    __type_name__ = "acme.rc.Holder"
    __registry_module__ = "acme_reclass"
    acct = Relation("acme.rc.Key", cardinality="0..1")
