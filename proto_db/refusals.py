"""Refusals an agent can act on (W2 of the agent-ready system of record; D113).

Every refusal that can reach an agent carries, beside its prose message and its exception type (both kept):

- a stable, named **code** for the rule that refused (``query.unknown_attribute``, ``migration.conversion_failed``),
  never reused for another rule (E3).  It is not the numeric ``code`` of the exception's class
  (:mod:`proto_db.errors`), which stays;
- the **field** it concerns, when there is one (an element of the model: ``price``, ``erp.Product.price``);
- a **hint**: one sentence on how to recover.  It is fixed text per code (:data:`REFUSALS`), or the text a declared
  rule declares with itself (``Invariant(..., hint=...)``, catalogued), never text built from stored values;
- **retry**: ``never`` (the same call is refused again), ``after_change`` (after the caller, or a person, changes
  the call or the data) or ``later`` (a conflict or an unavailable resource: the same call may succeed).

:data:`REFUSALS` is the one table of the codes, their hints and their retry.  A raise marks its exception with
:func:`refused`; :func:`refusal` gives the one shape ``{"code", "rule", "field", "message", "hint", "entity",
"values", "retry"}``.  A declared rule's refusal (``ProtoConstraintError``) fills ``rule`` with the rule's name and
``entity`` and ``values`` with what it read; any other refusal fills them only where its raise gave them.

``scope.`` is the scope rule's (W1a, D116), ``budget.`` what one call may cost (W7, D123) and ``intent.`` the intents
applied as a principal, the requests a person decides and the idempotency keys (step 2, W4; D139 to D141).
"""
from __future__ import annotations

from typing import NamedTuple

from .errors import (ProtoClosedError, ProtoConflictError, ProtoConstraintError, ProtoCorruptionError,
                     ProtoLockingError, ProtoNotAuthorizedError, ProtoNotSupportedError, ProtoUnexpectedError)

__all__ = ["Refusal", "REFUSALS", "RETRIES", "RESERVED_PREFIXES", "REFUSAL_ATTRIBUTE", "refused", "coded",
           "refusal", "kind_code", "FALLBACK"]

#: What a caller may do after a refusal.
RETRIES = ("never", "after_change", "later")
#: The code prefixes kept for later steps: none since W4 took ``intent.`` (D139); ``budget.`` is in use since D123.
RESERVED_PREFIXES = ()
#: The attribute of an exception that holds what :func:`refused` marked on it.
REFUSAL_ATTRIBUTE = "proto_refusal"


class Refusal(NamedTuple):
    """One code of :data:`REFUSALS`: its hint and what a caller may do after it."""
    hint: str
    retry: str


_NEVER, _CHANGE, _LATER = RETRIES

#: Every code, its hint and its retry.  A code is never removed or reused for another rule (E3).
REFUSALS: dict = {
    # -- the arguments of a call ------------------------------------------------------------------------------------
    "argument.invalid": Refusal(
        "Correct the argument as the message and the tool's description say, then call again.", _CHANGE),
    "argument.cursor_invalid": Refusal(
        "Pass as 'after' the 'next' token of the previous list_entities answer unchanged, or leave it out to start "
        "the listing again.", _CHANGE),
    "argument.version_unknown": Refusal(
        "Pass the 'ref' of a version an earlier answer gave, or a version number history gave, or leave it out to "
        "read the current version.", _CHANGE),
    "argument.typed_value": Refusal(
        "Spell a typed constant as a one-key object holding text, such as {\"date\": \"2026-06-01\"} or "
        "{\"decimal\": \"10.50\"}.", _CHANGE),
    "argument.instant_invalid": Refusal(
        "Give valid_at as ISO 8601 text of the kind of the periods the query reads (\"2026-06-01\" for dates, "
        "\"2026-06-01T10:00:00\" for datetimes), and query types of each kind apart.", _CHANGE),
    "mode.not_available": Refusal(
        "This server's mode does not offer what the call asks for; ask without it.", _NEVER),
    # -- the model --------------------------------------------------------------------------------------------------
    "model.unknown_type": Refusal(
        "list_entities gives the types the catalog describes, and check_answerable matches a word to them.", _CHANGE),
    "model.unknown_subject": Refusal(
        "Name an element as Type or Type.name (list_entities and describe give them), or a statement id history "
        "gave.", _CHANGE),
    "history.value_subject": Refusal(
        "Ask the history of the attribute itself: the subject before the '='.", _CHANGE),
    # -- queries ----------------------------------------------------------------------------------------------------
    "query.malformed": Refusal(
        "Write the tree as the query tool's description gives it; check_query diagnoses a tree without running "
        "it.", _CHANGE),
    "query.unknown_attribute": Refusal(
        "describe the type to see the attributes and roles it declares, or check_answerable the word; check_query "
        "names the step.", _CHANGE),
    "query.many_step": Refusal(
        "Read the members of a 'many' end with a via (or an aggregate over it), not as a step inside a path.",
        _CHANGE),
    "query.wrong_kind": Refusal(
        "Compare and compute with values of one kind: spell a date, a decimal or a cell as a typed constant, and "
        "check_query names the kinds of each operand.", _CHANGE),
    "query.undeclared_value": Refusal(
        "Compare the field with one of the values describe lists for it; check_answerable grounds a word in them.",
        _CHANGE),
    "query.withheld": Refusal(
        "Personal and secret attributes are never available to agents: leave that attribute out of the query.",
        _NEVER),
    "query.unknown_origin": Refusal(
        "list_entities gives the cells and roots that exist in the version read; an extent reads every entity of a "
        "type.", _CHANGE),
    "query.reserved_root": Refusal(
        "A root whose name starts with '__' is the database's own bookkeeping, never read by a query: start at a "
        "cell or another root.", _NEVER),
    "query.invalid": Refusal(
        "The message says what the tree asks that the model does not allow; check_query diagnoses a tree, and "
        "describe states the model.", _CHANGE),
    "evaluation.failed": Refusal(
        "A value the query reached is of a kind its expression cannot take: narrow the query (another path, or a "
        "'where' that leaves such values out) and ask again.", _CHANGE),
    # -- verified queries -------------------------------------------------------------------------------------------
    "verified_query.unknown": Refusal(
        "verified_queries and describe list the verified queries in force; run one by its id.", _CHANGE),
    "verified_query.parameters": Refusal(
        "Pass every parameter the verified query declares, and no other, each a value of its declared kind.",
        _CHANGE),
    # -- proposals --------------------------------------------------------------------------------------------------
    "proposal.invalid": Refusal(
        "The message names what the statement lacks or does not allow; the propose tool's description gives its "
        "kinds and fields.", _CHANGE),
    "proposal.field_not_allowed": Refusal(
        "A proposal states only kind, subject, value and optionally qualifiers, evidence and reason; its status and "
        "attribution are never the proposer's to state.", _CHANGE),
    "proposal.limit": Refusal(
        "A person makes room by accepting or withdrawing an open proposal (history lists them); propose again "
        "after that.", _LATER),
    "proposal.unknown": Refusal(
        "impact reports on an open proposal by the id propose answered; history lists the statements of a subject, "
        "with their status.", _CHANGE),
    # -- migrations -------------------------------------------------------------------------------------------------
    "migration.conversion_failed": Refusal(
        "migrations.dry_run lists each record the conversion fails on: declare the migration again with a "
        "conversion that handles them, or first give those records values it accepts.", _CHANGE),
    # -- declared rules (ProtoConstraintError); a rule that declares a hint answers with its own --------------------
    "rule.invariant": Refusal(
        "Change the values the rule reads (in 'values') so that it holds; describe states the rule.", _CHANGE),
    "rule.required": Refusal(
        "Give the required field (in 'field') a value.", _CHANGE),
    "rule.cardinality": Refusal(
        "Give the role (in 'field') the number of targets its cardinality states; describe states it.", _CHANGE),
    "rule.values": Refusal(
        "Give the field (in 'field') one of the values describe lists for it.", _CHANGE),
    "rule.transition": Refusal(
        "Move the field (in 'field') only to a state its lifecycle allows from its current one; describe states the "
        "transitions.", _CHANGE),
    "rule.value_type": Refusal(
        "Give the field (in 'field') a value of its declared type; describe states it.", _CHANGE),
    "rule.validity": Refusal(
        "Give the record a period whose end is later than its start.", _CHANGE),
    "rule.key": Refusal(
        "Another record already holds this key: relate a different one, or update the record that holds it.",
        _CHANGE),
    "rule.requires": Refusal(
        "The intent's precondition does not hold on this record now; describe states what it requires.", _CHANGE),
    "rule.promotion_refused": Refusal(
        "Stored entities break what the promotion would make structural (an audit names them): give them conforming "
        "values, or resolve the exceptions in force in an earlier commit, then promote again; a dry run says whether "
        "it would commit.", _CHANGE),
    "rule.violated": Refusal(
        "A declared rule refused the change; describe states the rule named in 'rule'.", _CHANGE),
    # -- the agent server -------------------------------------------------------------------------------------------
    "tool.unknown": Refusal(
        "The server lists the tools it offers; an agent cannot accept proposals or write data.", _NEVER),
    "server.modules_unavailable": Refusal(
        "The server cannot load the code of a module the database lists: tell its operator, then try again.", _LATER),
    "catalog.mismatch": Refusal(
        "The server's modules differ from the database's catalog: tell its operator, then try again.", _LATER),
    # -- failures that are not the caller's (content-free at the agent boundary) ------------------------------------
    "store.corrupt": Refusal(
        "The database holds data the server cannot read safely: tell its operator (their log has the detail).",
        _NEVER),
    "store.unavailable": Refusal(
        "The storage could not be read or written now: try again later, and tell the operator if it persists.",
        _LATER),
    "store.credentials_refused": Refusal(
        "The storage refused the server's credentials: tell its operator.", _NEVER),
    "store.conflict": Refusal(
        "A concurrent commit changed what this call read: call again.", _LATER),
    "store.not_supported": Refusal(
        "The database uses a feature this server does not support: tell its operator.", _NEVER),
    "internal.error": Refusal(
        "The server failed for a reason it does not tell agents: tell its operator (their log has the detail).",
        _NEVER),
    # -- who may see what, and who answers for it (W1a, W5; D115 to D117) -------------------------------------------
    "scope.read_only": Refusal(
        "A session opened with a principal reads only: propose the change through the agent interface, or ask a "
        "person to make it.", _NEVER),
    "scope.raw_refused": Refusal(
        "Raw reads see every slice of the data: a scoped caller reads through the model (query, get, navigate).",
        _NEVER),
    "scope.unscoped_only": Refusal(
        "This read reports on every slice of the data and is not served to a scoped caller: ask a person who reads "
        "unscoped.", _NEVER),
    "scope.unauthenticated": Refusal(
        "Present a valid key (identifier and secret) that has not expired; ask the operator for a new one if needed.",
        _CHANGE),
    "scope.unknown_principal": Refusal(
        "Give a principal by its handle (a proto.Principal cell) or by what authenticate returned.", _CHANGE),
    "scope.principal_mismatch": Refusal(
        "A transaction commits as one principal: open another transaction for the other principal.", _CHANGE),
    "attribution.authenticated_field": Refusal(
        "Leave out principal, answerable and credential: the engine sets them from the principal of the session.",
        _CHANGE),
    # -- intents applied as a principal, requests and idempotency keys (step 2, W4; D139 to D141) ------------------
    "intent.unavailable": Refusal(
        "intents lists, for an entity this caller reads, the intents it may apply there; list_entities and query give "
        "the entities it reads.", _CHANGE),
    "intent.unknown": Refusal(
        "describe lists the intents the type declares, and intents those this caller may apply.", _CHANGE),
    "intent.reserved_to_people": Refusal(
        "This intent is applied by people only: ask the person you answer to, or propose another way.", _NEVER),
    "intent.propose_only": Refusal(
        "Request the intent instead (apply_intent records a request for an intent declared propose); a person "
        "accepts or refuses it.", _CHANGE),
    "intent.arguments": Refusal(
        "Pass every parameter the intent declares (intents and describe list them), and no other, each a value of "
        "its kind.", _CHANGE),
    "intent.idempotency_mismatch": Refusal(
        "An idempotency key names one call: use a new key for another target, intent or arguments, or repeat the "
        "first call unchanged to read its answer.", _CHANGE),
    "intent.principal_required": Refusal(
        "Intents are applied as an authenticated principal: connect with a key whose principal's roles open the "
        "intent.", _NEVER),
    "intent.request_unknown": Refusal(
        "Name a request that exists: the list of requests gives them (intent_requests for an agent, "
        "proto_db.semantic.intents.requests in Python).", _CHANGE),
    "intent.request_closed": Refusal(
        "A request is decided once: it was already accepted or refused, and the list of requests shows the "
        "decision.", _NEVER),
    "intent.person_required": Refusal(
        "A request is accepted or refused by a person: decide it as a principal of kind person.", _NEVER),
    # -- what one call may cost (W7; D123) ------------------------------------------------------------------------
    "budget.exceeded": Refusal(
        "The call reached more records, or ran longer, than one call may: narrow it (a 'where', a 'limit', a smaller "
        "origin, or an aggregate instead of rows) and ask the narrower question.", _NEVER),
    "budget.request_too_large": Refusal(
        "The call's arguments are larger than this server accepts: send a smaller query tree or fewer terms.",
        _CHANGE),
    "budget.rate_exceeded": Refusal(
        "This key made more calls than the server allows per minute: wait a minute, then call again.", _LATER),
    # -- the storage a server opened read-only (W7; D124) --------------------------------------------------------
    "store.read_only": Refusal(
        "This server opened its database read-only: nothing it serves writes; ask a person to make the change "
        "through a server that writes.", _NEVER),
    # -- the fallback of a library refusal that names no finer rule -------------------------------------------------
    "validation.refused": Refusal(
        "A check of the database refused the call; the message says which and how to correct it.", _CHANGE),
}

#: The code of an evaluation failure that no raise marked and no stage of an operation coded.
FALLBACK = "validation.refused"


def refused(error: BaseException, code: str, *, field: str | None = None, rule: str | None = None,
            hint: str | None = None, entity=None, values=None) -> BaseException:
    """Mark ``error`` with the code ``code`` of :data:`REFUSALS` (and the ``field``, ``rule``, declared ``hint``,
    ``entity`` and ``values`` it concerns) and return it, so a raise reads ``raise refused(Error(...), "code")``.
    A code that is not in the table is ``ValueError``: every code is catalogued."""
    if code not in REFUSALS:
        raise ValueError(f"{code!r} is not a code of proto_db.refusals.REFUSALS")
    setattr(error, REFUSAL_ATTRIBUTE, {"code": code, "field": field, "rule": rule, "hint": hint, "entity": entity,
                                       "values": values})
    return error


def coded(error: BaseException) -> str | None:
    """The code :func:`refused` marked on ``error``, or ``None``."""
    marked = getattr(error, REFUSAL_ATTRIBUTE, None)
    return None if marked is None else marked["code"]


#: The code of a failure by its kind, when no raise marked it (the content-free failures of the agent boundary).
_BY_KIND = ((ProtoCorruptionError, "store.corrupt"), (ProtoConflictError, "store.conflict"),
            (ProtoLockingError, "store.conflict"), (ProtoNotAuthorizedError, "store.credentials_refused"),
            (ProtoClosedError, "store.unavailable"), (ProtoUnexpectedError, "store.unavailable"),
            (OSError, "store.unavailable"), (ProtoNotSupportedError, "store.not_supported"))


def kind_code(error: BaseException) -> str:
    """The code of a failure that is not the caller's, by its kind (``internal.error`` for any other kind).  An
    unexpected error of the library (``ProtoUnexpectedError``) is an unavailable store: a write whose outcome is
    unknown, a full backlog, a refused write; retrying later is what it allows."""
    if type(error) is ProtoUnexpectedError:
        return "internal.error"
    return next((code for kind, code in _BY_KIND if isinstance(error, kind)), "internal.error")


def _constraint_values(error: ProtoConstraintError) -> dict:
    from .values import MISSING
    return {name: None if value is MISSING else value for name, value in error.values.items()}


def refusal(error: BaseException, *, default: str = FALLBACK, withheld: bool = False) -> dict:
    """The one shape of a refusal: ``{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}``.

    The code is the one :func:`refused` marked, else ``default`` (an evaluation failure) or, with ``withheld``, the
    code of the failure's kind (:func:`kind_code`).  The hint is the declared one when the raise gave it, else the
    code's.  A ``ProtoConstraintError`` fills ``rule``, ``entity`` and ``values`` from itself (its ``values`` keep the
    stored kinds; an absent operand is ``None``).  With ``withheld`` (a failure the agent boundary reports
    content-free) the message is the content-free one ``error`` already carries, and ``entity`` and ``values`` are
    ``None`` whatever the raise gave."""
    marked = getattr(error, REFUSAL_ATTRIBUTE, None) or {}
    code = marked.get("code") or (kind_code(error) if withheld else default)
    entry = REFUSALS[code]
    rule, entity, values = marked.get("rule"), marked.get("entity"), marked.get("values")
    if isinstance(error, ProtoConstraintError):
        rule = rule or error.constraint
        entity = entity if entity is not None else error.entity
        values = values if values is not None else _constraint_values(error)
    if withheld:
        entity = values = None
    return {"code": code, "rule": rule, "field": marked.get("field"), "message": str(error),
            "hint": marked.get("hint") or entry.hint, "entity": entity, "values": values, "retry": entry.retry}
