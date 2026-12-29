"""The system registry module ``proto``: principals, the roles they hold and the credentials that authenticate them
(agent-ready work, step 1, W1 and W5; decision D116).

It is ordinary data with ordinary history (E1): a database that never installs ``proto`` has no principal and writes
exactly what it wrote before (S5).  The first principal is created by an unscoped session, like any other record; there
is no built-in account.  Its types are never readable through a scoped session (the session's
:meth:`~proto_db.semantic.session.SemanticSession.whoami` is the one way a principal reads its own), and only an
unscoped session writes them, so a principal cannot widen its own binding.

``proto.Principal``
    Who reads or acts: ``name`` (its display name, which a commit's declared ``agent`` is compared with), ``kind``
    (``person``, ``agent`` or ``service``), ``roles`` (the :class:`Role` records it holds), ``bindings`` (per dimension
    of :data:`~proto_db.semantic.descriptors.SCOPE_DIMENSIONS`, the key values it is bound to: a list of cell handles
    for a role key, of stored values for an attribute key; a dimension it has no binding on leaves it unrestricted on
    that dimension) and ``answerable`` (the principal of the person who answers for it: an agent's owner).  The
    business's own ``User`` type, when there is one, links to a principal through a role of its own, so authorization
    stays independent of any business model (S6).

``proto.Role``
    Coarse access: ``name`` and ``readable``, the type names a principal holding it may read (each with its subtypes).
    There are no levels and no per-row or per-attribute entries; sensitivity stays the one per-attribute control.

``proto.Credential``
    What authenticates a principal: ``identifier`` (public, presented with the secret), ``digest`` (the SHA-256 of the
    secret, never the secret itself), ``expires`` (optional) and ``principal``.  A secret is a random key of 256 bits
    (:func:`proto_db.semantic.scopes.issue_credential`), never a password a person chose, so a fast digest is
    enough: there is nothing to guess.
"""
import datetime

from proto_db import DBObject
from proto_db.registry import module
from proto_db.semantic import Enum, Field, Relation

proto = module("proto")

#: The kinds of principal.
PRINCIPAL_KINDS = ("person", "agent", "service")


class Role(DBObject):
    __type_name__ = "proto.Role"
    __registry_module__ = "proto"
    __meaning__ = "A set of types a principal may read: the coarse access a role grants"
    name = Field(str, required=True, meaning="The role's name")
    readable = Field(list, meaning="The type names whose records a principal holding the role may read, each with its "
                                   "subtypes")


class Principal(DBObject):
    __type_name__ = "proto.Principal"
    __registry_module__ = "proto"
    __meaning__ = "Who reads the database or acts on it: a person, an agent or a service, authenticated by a credential"
    name = Field(str, required=True, meaning="The principal's name; a commit's declared agent is compared with it")
    kind = Field(Enum(*PRINCIPAL_KINDS, name="proto.PrincipalKind", enforced=True), required=True,
                 meaning="Whether the principal is a person, an agent or a service")
    roles = Relation("proto.Role", cardinality="many", meaning="The roles the principal holds")
    bindings = Field(dict, meaning="Per dimension (company, owner), the key values the principal is bound to; a "
                                   "dimension without a binding leaves it unrestricted on that dimension")
    answerable = Relation("proto.Principal", cardinality="0..1",
                          meaning="The principal of the person who answers for this one")


class Credential(DBObject):
    __type_name__ = "proto.Credential"
    __registry_module__ = "proto"
    __meaning__ = "What authenticates a principal: an identifier and the digest of a secret, never the secret"
    identifier = Field(str, required=True, indexed=True, meaning="The credential's public identifier")
    digest = Field(str, required=True, sensitivity="secret", meaning="The SHA-256 of the secret, in hexadecimal")
    expires = Field(datetime.datetime, meaning="The instant from which the credential no longer authenticates")
    principal = Relation("proto.Principal", cardinality="many-to-one", inverse="credentials",
                         meaning="The principal the credential authenticates")
