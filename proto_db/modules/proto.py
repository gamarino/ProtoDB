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

``proto.Role`` also lists ``intents``: the intents a principal holding it may apply (``Type.intent``, each with the
subtypes of ``Type``; agent-ready work, step 2, W4; D139).

``proto.IdempotencyKey``
    The first answer of an intent applied with an idempotency key (D141): one cell per principal and key, named by a
    digest of both (:func:`proto_db.semantic.intents.key_cell`), so two applications with one key collide on it as an
    ordinary conflict and the loser reads the first answer.  It holds the principal, the key, the intent, the target,
    the digest of the call (a key reused for another call is refused), the answer and the version that committed it.
    Never rewritten and never removed (P1).

``proto.IntentRequest``
    What an agent asks a person to do, for an intent declared ``agent="propose"`` (D140): the target, the intent, the
    arguments, the requesting principal, its declared attribution, the idempotency key and the version that recorded
    it.  Never rewritten: a person's decision is a record of its own.

``proto.IntentDecision``
    A person's acceptance or refusal of a request: one cell per request, named by a digest of the request's cell, so a
    request is decided once (two concurrent decisions conflict).  It holds the request, the decision, the reason, the
    deciding principal and the version that committed it.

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
    intents = Field(list, meaning="The intents a principal holding the role may apply, each as Type.intent (with the "
                                  "subtypes of Type)")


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


#: What a person decides about a request.
DECISIONS = ("accepted", "refused")


class IdempotencyKey(DBObject):
    __type_name__ = "proto.IdempotencyKey"
    __registry_module__ = "proto"
    __meaning__ = "The first answer of an intent a principal applied with an idempotency key: kept forever"
    principal = Field(str, required=True, meaning="The cell of the principal that applied the intent")
    key = Field(str, required=True, meaning="The idempotency key the principal gave")
    intent = Field(str, required=True, meaning="The intent applied, as Type.intent")
    target = Field(str, required=True, meaning="The cell of the entity the intent was applied to")
    digest = Field(str, required=True, meaning="The SHA-256 of the call (target, intent and arguments), in "
                                               "hexadecimal: a key reused for another call is refused")
    answer = Field(dict, meaning="The answer the first application gave")
    version = Field(int, meaning="The version whose commit applied the intent")


class IntentRequest(DBObject):
    __type_name__ = "proto.IntentRequest"
    __registry_module__ = "proto"
    __meaning__ = "An intent an agent asks a person to apply: data, never rewritten; a decision is a record of its own"
    target = Field(str, required=True, meaning="The cell of the entity the intent is to be applied to")
    intent = Field(str, required=True, meaning="The intent requested, as Type.intent")
    arguments = Field(dict, meaning="The arguments of the intent, by parameter name")
    principal = Field(str, required=True, meaning="The cell of the principal that made the request")
    attribution = Field(dict, meaning="The attribution the request's commit declared")
    idempotency_key = Field(str, meaning="The idempotency key the request was made with, if any")
    version = Field(int, meaning="The version whose commit recorded the request")


class IntentDecision(DBObject):
    __type_name__ = "proto.IntentDecision"
    __registry_module__ = "proto"
    __meaning__ = "A person's acceptance or refusal of an intent request: one per request"
    request = Field(str, required=True, meaning="The cell of the request decided")
    decision = Field(Enum(*DECISIONS, name="proto.Decision", enforced=True), required=True,
                     meaning="Whether the person accepted the request or refused it")
    reason = Field(str, meaning="Why the person decided so")
    principal = Field(str, required=True, meaning="The cell of the person who decided")
    version = Field(int, meaning="The version whose commit recorded the decision")
