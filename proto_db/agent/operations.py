"""The agent operations: neutral, JSON-ready answers over a database's catalog and its query engine (spec
section 11; Task 7; preflight F18, F19, F23).

Each operation takes a :class:`~proto_db.transactions.Database` and reads one version of it through a
read-only :class:`~proto_db.transactions.Snapshot` (``Database.snapshot_at``): the current version (the
snapshot of a fresh transaction's ``snapshot_ref``), or, for :func:`query`, the version its ``as_of`` names.
Every answer is JSON-ready (:func:`to_json`).  This module imports no third-party package; the MCP server
(:mod:`proto_db.agent.mcp_server`) serves these operations as tools of the same names.

- :func:`list_entities` says where an agent starts: the catalog's types (label, meaning) and, per type, the
  names of the cells holding its entities, a bounded page at a time (a ``limit`` and a ``next`` token that
  reads the same version).  :func:`describe` is the semantic session's, as JSON.
- :func:`check_answerable` says whether the catalog names every term of a question (R274): a **match** is a
  case-folded, exact equality with the name, a label or a synonym of an entity, an attribute or a role; a
  term without a match is **unmatched**; a **suggestion** (for an unmatched term) is a name, label or synonym
  that contains it, and is never presented as a match (S7).  ``answerable`` is true when there are terms and
  every one of them matched.
- :func:`query` runs the session's single query engine (preflight F18): in catalog mode through
  :meth:`SemanticSession.query <proto_db.semantic.session.SemanticSession.query>` on a session over the
  snapshot, in raw mode through :func:`~proto_db.semantic.entities.query_stored`, the same engine without the
  catalog.  ``of_type`` keeps the rows whose type is that type or one of its subtypes, ``where`` goes to the
  planner where it can answer it exactly and is a residual otherwise, and ``version`` is the version read,
  ``{"number", "ref"}`` (F23; ``as_of`` takes that ``ref``).  The tree's shape is checked by the engine's
  own check (:func:`~proto_db.semantic.entities.check_query`).
- :func:`intents`, :func:`apply_intent` and :func:`intent_requests` (W4, D139 to D141), for a caller with a
  principal: the intents of an entity it reads and whether each applies now, the one business write (an intent its
  roles open, applied in its slice, or requested from a person; with ``dry_run`` and an idempotency key), and its own
  requests.
- :func:`history` gives the statements about an element over time (what each did, its content, who proposed and who
  decided, the version of each), screened as ``describe`` and ``query`` screen; ``describe`` takes ``as_of`` to read
  the model as an earlier version declared it (Task 22i, D95).

Refusals instead of silent empty answers (spec section 11, R283)
    While a query is evaluated, the expression language follows the agent-query rules
    (:func:`~proto_db.semantic.expressions.agent_rules`), in both modes: a comparison whose present operands
    (neither MISSING nor nil) have different D28 type ranks (a date with a text) raises ``ProtoValidationError``
    naming the operator and the two kinds, where the language answers false, also when the planner answers it
    through an index (then every element of the end is checked); a ``root`` or ``cell`` origin of the agent's
    tree that the version read does not list raises one naming it, where the language gives no members (checked
    on the tree before evaluation; a listed origin holding nil exists, and is empty).  Only the agent's own
    expressions follow these rules: a catalog-declared expression evaluated meanwhile (a computed attribute, an
    aggregate) keeps D28 (:func:`~proto_db.semantic.expressions.total_rules`).  Both refusals are decided after
    the withholding screen, by kinds of values the agent may see or by a name it supplied, so neither tests a
    withheld value.

Rows
    A row of a query without an aggregate is ``{"entity": {"cell": name} | None, "type_name", "values"}``:
    the cell of the entity it reads (an identified relationship's atom has one too, D108; ``None`` for an atom of
    another relationship, which has no identity), its type, and
    its values.  Without ``select`` the values are the type's catalogued attributes (fields, computed
    attributes, maintained aggregates) and its ``one`` roles (raw mode: the record's stored attributes); with
    it, the selected paths.  A value the element does not have (MISSING) is left out.  A role's value is the
    cell it designates (``{"cell": name}``); a version-bound role is ``{"entity": {"cell": name}, "version":
    {"type_name", "values"}}``, the version it binds (the product as sold), whose own roles, records and
    collections are shown as below; a record held inside another is ``{"record": type name}``, a collection
    ``{"collection": "list" | "set", "count": n}``; ``from`` reaches what they hold.  An aggregate query
    answers ``[{"sum": value}]``, ``[{"count": n}]`` (or ``min``, ``max``, ``avg``; a row without the key when no
    term contributes), and with ``group_by`` one row per group, ``{"group": [value, ...], "sum": value}``, in the
    order of ``order_by`` (a group term or ``"aggregate"``) and cut at ``limit``; a group value that is an entity is
    ``{"cell": name}``, and the group of members that lack the term is ``null``; in an ``order_by`` a missing value
    sorts last.  ``order_by`` and ``limit`` of a query without an aggregate order and cut its rows.

Sensitivity (spec section 11; ``describe`` lists every attribute, ``query`` omits the personal ones)
    An attribute or role whose ``sensitivity`` is ``personal`` or ``secret`` never reaches the agent, neither
    as a value nor through what a query computes from it.  A computed attribute or an aggregate is withheld
    when its expression reads a withheld attribute, at any depth and across roles, and a computed attribute
    whose expression is Python-only is withheld, since what it reads cannot be checked.

    - A ``from``, ``where``, ``aggregate``, ``group_by`` or ``order_by`` that reads a withheld attribute is refused before anything is
      read (``ProtoValidationError`` naming it): a filter or a sum over a personal value discloses it.  The
      check is static and conservative (an ``extent`` origin's members are of its type or a subtype, and an extent
      of a type the catalog does not describe as current is refused; raw mode refuses an extent, since no catalog
      says what a type's family is): where the members' type is not known (a ``root`` origin), every type
      of the catalog is a candidate, and a step is withheld when it is withheld in any candidate type (a
      subtype included).  A step reaches known types only when every candidate declares it as a role to a
      catalogued type; after any other step (one the catalog does not declare, as on an uncatalogued record,
      or a field, whose value is not type-checked) the type is unknown again, so a step never hides what
      follows it: ``who.name`` through an uncatalogued record holding a customer is withheld, and a ``where``
      on it refused (no yes/no oracle).  The cost is on the safe side: an uncatalogued record's attribute that
      shares its name with a catalogued personal or secret one is withheld too.
    - The static check assumes that a declared role holds its declared target type (or a subtype) and that a
      cell holds the type its ``Type#`` name prefix names (R260).  The semantic layer keeps both true, but a
      write outside it (the plain transaction API, a legacy writer) can break them, so the guarantee does not
      rest on them: while a query is evaluated, every member it reaches through a declared role or a
      catalogued cell (in the ``from``, the ``where``, an aggregate, a selected path, the default selection) is
      checked against the type the static check assumed there, every member of a ``many`` end, not only those
      a ``where`` keeps.  A member of another type refuses the whole query with ``ProtoCorruptionError``, whose
      message names neither a value nor the member (the operator's log names the role and the types).  The
      cost: a type comparison per member reached; for a ``via`` ending in an indexed ``many`` end, one pass
      over the whole end, whatever the plan selects (agent queries only).  A damaged part of a database
      refuses agent queries that reach it (on the safe side).
    - A value a row would show is checked against that row's own type before anything is evaluated: a
      selected path that reads a withheld attribute is left out of that row's selection (the default
      selection the same way) and is never evaluated, so a withheld Python-only computed attribute never
      runs.  ``terms`` gives every element the query used with its own declared ``"sensitivity"`` (one of
      ``public``, ``internal``, ``personal``, ``secret``); a withheld element adds ``"withheld": True`` and
      ``"withheld_because"``, either ``{"reads": {"type_name", "name", "sensitivity"}}`` (the first withheld
      attribute it reads, itself included) or ``{"python_only": True}``, so the agent knows what it did not
      get and why.
    - No stored value reaches the agent through an error.  Each operation first opens the version (its
      snapshot and catalog) and checks the agent's own arguments, whose mistakes are explained plainly; then
      everything that reads the version runs inside one scrub (:func:`~proto_db.semantic.entities.scrubbed`):
      a failure of that evaluation (the ``from`` traversal, the ``where``, the aggregate, a selected path, a
      ``describe`` or a listing; a ``via`` or a ``root`` reaches values whatever the query names) is reported
      as ``ProtoValidationError`` by the part it arose in, its kind and its operand's type ("a str", "a record
      of type T"), never by its message or a value.  One caused by a ``LookupError`` or an ``AttributeError``
      (likely a programming error) is also logged, with the original exception, at WARNING.
    - Any other failure of an operation, opening included (a corruption, a storage or I/O error, a closed
      space: anything that is not an evaluation failure; and the code of the installed modules differing from
      the stored catalog, whose message quotes stored catalog values), keeps its type, so a client knows the store is
      damaged or unavailable, but its message is replaced by one that names only the operation and the kind
      (a corruption's message may preview the stored bytes), raised ``from None``; the original exception is
      logged at ERROR.  Both logs go to ``logging.getLogger("proto_db.agent")``, the operator's side (the MCP
      server keeps it off its stderr, :mod:`proto_db.agent.mcp_server`).

Raw mode (``raw=True``; the agent experiment's control group)
    The catalog is not reported.  :func:`list_entities` lists the names of the roots (reserved ``__`` roots
    excepted) and of the cells (spec section 11), paged as above; :func:`describe` gives what the stored
    records of a type hold (attribute names and the kinds of the values stored); :func:`check_answerable`
    matches stored type and attribute names; :func:`query` runs the same engine over the stored values alone:
    no catalogued defaults, no subtypes (``of_type`` is the stored type), no ``terms``, and index planning
    where the stored structure allows it (a collection of records; never the entries of a maintained key,
    whose key only the catalog explains); an attribute a row does not store is refused, never read as missing.
    Reserved roots are not available.  Sensitivity still holds: when
    the database has a catalog, its personal and secret attributes are withheld as above, and a refusal says
    only that an attribute is not available (it names no catalog type and no sensitivity).  The policy is
    read from the stored catalog alone, after the checks that need no code, so a server whose process cannot
    import the modules withholds exactly what a configured one does; only an absent ``__semanticCatalog``
    root means "nothing to withhold", and a stored catalog that cannot be decoded or checked makes the
    operation refuse (``ProtoCorruptionError`` or ``ProtoNotSupportedError``, by its kind only), never serve
    everything (fail closed).

Refusals an agent can act on (D113)
    Every refusal of an operation is marked with a named code of :data:`proto_db.refusals.REFUSALS` (the rule that
    refused, never the exception's class), the field it concerns, a hint and a retry; :func:`refusal` gives it in one
    shape, ``{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}``.  An evaluation failure keeps
    its message; any other failure stays content-free as above, coded by its kind, its entity and values withheld.

The agent surface (D112)
    Every argument and every answer field of an operation is classified in :data:`proto_db.agent.surface.TOOLS`
    (scoped, model or refused), and every call goes through that table (:func:`_boundary`): a field it does not
    classify is never served.

The version read and today's policy
    Sensitivity is today's disclosure policy, not history (spec section 5 lets a later module redefine it).
    A :func:`query` with ``as_of`` withholds what the catalog of that version withholds and what the
    current version's catalog withholds: the stricter wins, element by element, and a term reports the
    stricter declared sensitivity.  In raw mode a version older than the catalog (data written before the
    first install) is read under the current catalog's policy.  ``describe`` stays a photograph of one
    version (R259): it shows what a version declares, never values.
"""
from __future__ import annotations

import base64
import binascii
import bisect
import contextlib
import contextvars
import datetime
import functools
import heapq
import inspect
import itertools
import json
import logging
import uuid
from collections.abc import Mapping
from decimal import Decimal, InvalidOperation

from ..collections.lists import List
from ..collections.sets import Set
from ..core.atom import OpaqueAtom
from ..core.dbobject import DBObject
from ..catalog.atoms import SEMANTIC_CATALOG_ROOT, STATEMENTS_ROOT, semantic_catalog_value, statements_value
from .. import refusals as _refusals
from ..errors import ProtoCorruptionError, ProtoUserError, ProtoValidationError
from ..refusals import FALLBACK, REFUSAL_ATTRIBUTE, coded, kind_code, refused
from ..semantic import semantic
from ..semantic import scopes as _scopes
from . import surface as _surface
from ..semantic import compose as _compose
from ..semantic.diagnostics import diagnose, refuse_before_reading
from ..semantic.entities import SINCE_WITHOUT_CATALOG, check_query as check_shape, is_evaluation_failure, \
    query_stored, scrubbed
from ..semantic.rules import required_rule
from ..semantic.statements import act, attributions, bind_parameters, in_force, is_statement_id, plain, \
    resolve_subject, without_parameters
from ..semantic.store import checked_stored_model
from ..semantic.expressions import AGGREGATES, agent_rules, checking_reached, unwrap_entry
from ..values import NO_VALUE, UNKNOWN, MutableObject, check_text, is_atom

__all__ = ["list_entities", "describe", "check_answerable", "check_query", "query", "propose", "impact",
           "verified_queries",
           "history", "whoami", "intents", "apply_intent", "intent_requests", "to_json", "from_json", "snapshot_of",
           "version_of", "refusal", "SLICE_NOTE"]

#: The sensitivities kept from agents (spec section 11).
WITHHELD = frozenset({"personal", "secret"})
#: The one-key objects :func:`from_json` reads as typed values.
_TYPED = ("decimal", "date", "time", "datetime", "bytes", "cell")
#: The operator's log: what the agent is not told (see "Sensitivity").
_LOG = logging.getLogger("proto_db.agent")
_LOG.addHandler(logging.NullHandler())      # a library's logger: the application decides where it goes


#: The caller of the operation running in this context (D116): a resolved principal, or ``None`` (unscoped).
_CALLER: contextvars.ContextVar = contextvars.ContextVar("proto_db_agent_caller", default=None)


def _caller():
    """The principal of the call in progress (a :class:`~proto_db.semantic.scopes.Principal`), or ``None``."""
    return _CALLER.get()


def _semantic(source):
    """The semantic session an operation reads ``source`` through: scoped by the caller's principal, when the call
    has one (D116), so every read below it is in the caller's scope."""
    return semantic(source, principal=_CALLER.get())


def _resolved(db, principal):
    """``principal`` (a handle, or what :func:`~proto_db.semantic.scopes.authenticate` returned) resolved against
    the current version of ``db`` and its catalog: today's bindings and declarations govern every read of the call,
    ``as_of`` included (D116)."""
    snapshot = _snapshot(db)
    model = semantic(snapshot)._verified()
    return _scopes.resolve_principal(snapshot, principal, model=model)


def _boundary(operation: str):
    """The agent boundary of an operation: a failure that is not an evaluation failure (a corruption, a storage
    or I/O error, a closed space) keeps its type, but its message names only ``operation`` and the kind; it is
    raised from None, and the original is logged at ERROR (see "Sensitivity").

    Every operation also takes ``principal`` (D116; a ``proto.Principal`` handle or what
    :func:`~proto_db.semantic.scopes.authenticate` returned; ``None``: an unscoped caller, as before).  It is not a
    tool argument: the server that authenticated the caller passes it.  With one, raw mode is refused
    (``scope.raw_refused``), every read is in the principal's scope and the answer is served by the scoped policy
    (:class:`~proto_db.agent.surface.Scoped`)."""
    def wrap(function):
        signature = inspect.signature(function)

        @functools.wraps(function)
        def run(*args, principal=None, **kwargs):
            token = None
            try:
                given = signature.bind(*args, **kwargs).arguments
                db = given.pop("db", None)
                policy = None
                if principal is not None:
                    if given.get("raw"):
                        raise _refuse("scope.raw_refused", "Raw mode reads the stored structure, every slice of it; "
                                                           "a caller with a principal reads through the model")
                    token = _CALLER.set(_resolved(db, principal))
                    policy = _surface.SCOPED_POLICY
                _surface.arguments(operation, given, policy)
                return _surface.served(operation, function(*args, **kwargs), policy)
            except Exception as error:      # noqa: BLE001 -- every kind is re-raised, with its type
                if is_evaluation_failure(error):
                    if coded(error) is None:     # a refusal of the engine no stage coded: the operation's code
                        refused(error, _DEFAULTS.get(operation, FALLBACK))
                    raise
                _LOG.error("The agent operation %s failed with %s; the agent was told the kind only", operation,
                           type(error).__name__, exc_info=error)
                withheld = _content_free(error, operation)
            finally:
                if token is not None:
                    _CALLER.reset(token)
            raise withheld from None
        return run
    return wrap


#: The code of an evaluation failure that no raise and no stage coded, by the operation it reached the agent through
#: (D113); any other operation's is the library's fallback.
_DEFAULTS = {"query": "query.invalid", "check_query": "query.invalid", "propose": "proposal.invalid"}


def _refuse(code: str, message: str, *, kind=ProtoValidationError, **marks) -> Exception:
    """A ``kind`` error with ``message``, marked with the refusal ``code`` and ``marks`` (D113)."""
    return refused(kind(message), code, **marks)


@contextlib.contextmanager
def _coding(code: str):
    """While the block runs, an evaluation failure that no raise coded is marked with ``code``, the stage of the
    operation it arose in (D113); it propagates unchanged otherwise."""
    try:
        yield
    except Exception as error:      # noqa: BLE001 -- marked and re-raised
        if is_evaluation_failure(error) and coded(error) is None:
            refused(error, code)
        raise


def _check_shape(tree) -> None:
    """The engine's check of a query tree's shape (:func:`~proto_db.semantic.entities.check_query`), coded."""
    with _coding("query.malformed"):
        check_shape(tree)


def refusal(error: BaseException, *, db=None, principal=None) -> dict:
    """The refusal ``error`` as an agent receives it (D113): ``{"code", "rule", "field", "message", "hint", "entity",
    "values", "retry"}`` (:func:`proto_db.refusals.refusal`), JSON-ready and served through the surface table
    (:data:`~proto_db.agent.surface.REFUSAL`).  A failure that is not an evaluation failure is content-free, as the
    boundary reports it: its message names only its kind, and its entity and values are ``None``, also when it never
    passed a boundary.  A value of ``entity`` or ``values`` is written as a row's value is (:func:`_flat`).

    With ``principal`` (and ``db``, whose current version it is read in; D116) the refusal is served inside the
    principal's scope: an ``entity`` out of it is ``None``, and so are its ``values`` and its message (the message of a
    declared rule names the values it read); a value that designates a record out of it is ``None``."""
    marked = getattr(error, REFUSAL_ATTRIBUTE, None) or {}
    withheld = bool(marked.get("withheld")) or not is_evaluation_failure(error)
    if withheld and not marked.get("withheld"):
        error = _content_free(error, "the call")
    shape = _refusals.refusal(error, withheld=withheld)
    if principal is not None and (shape["entity"] is not None or shape["values"] is not None):
        if db is None:
            raise _refuse("argument.invalid", "A refusal served to a principal is read in the scope of a database: "
                                              "give db", kind=ProtoUserError)
        shape = _scoped_refusal(shape, db, principal)
    for key in ("entity", "values"):
        try:
            shape[key] = None if shape[key] is None else _flat(shape[key])
        except Exception as failure:    # noqa: BLE001 -- what cannot be written is not shown (fail closed)
            _LOG.info("A refusal's %s is not shown to agents (%s)", key, type(failure).__name__)
            shape[key] = None
    return _surface.served_refusal(shape)


def _scoped_refusal(shape: dict, db, principal) -> dict:
    """``shape`` (a refusal) as the principal ``principal`` may read it in the current version of ``db`` (see
    :func:`refusal`)."""
    snapshot = _snapshot(db)
    session = semantic(snapshot, principal=_resolved(db, principal))
    view = session._scope_view(session._verified())
    entity = shape.get("entity")
    name = entity.name if isinstance(entity, MutableObject) else entity if isinstance(entity, str) else None
    if entity is not None and (name is None or not view.visible_cell(name)):
        # A record out of the slice: neither its cell, nor what the rule read of it, nor the message built from
        # those values is shown (the same answer as a refusal that names no record).
        return {**shape, "entity": None, "values": None,
                "message": "A rule refused the call over a record this caller does not read" if shape.get("rule")
                else "The call was refused over a record this caller does not read"}

    def shown(value):
        if isinstance(value, MutableObject):
            return value if view.visible_cell(value.name) else None
        if _bound(value):
            return value if view.holds(value["version"]) else None
        if _is_record(value):
            return value if view.holds(value) else None
        return value
    values = shape.get("values")
    if isinstance(values, Mapping):
        shape = {**shape, "values": {key: shown(value) for key, value in values.items()}}
    return shape


def _content_free(error: Exception, operation: str, code: str | None = None) -> Exception:
    """An exception of ``error``'s type whose message names only ``operation`` and that type, marked with ``code``
    (else the code of ``error``, else its kind's: :func:`proto_db.refusals.kind_code`) and as withheld, so its
    refusal says nothing more (D113)."""
    kind = type(error).__name__
    message = (f"{operation} failed: {kind}; the message is withheld from agents, since it may hold stored data "
               f"(the operator's log 'proto_db.agent' has it)")
    try:
        withheld = type(error)(message)
    except Exception:                       # noqa: BLE001 -- a type that takes no message: the nearest that does
        withheld = (OSError if isinstance(error, OSError) else RuntimeError)(message)
    if hasattr(error, "code"):
        withheld.code = error.code
    refused(withheld, code or coded(error) or kind_code(error))
    getattr(withheld, REFUSAL_ATTRIBUTE)["withheld"] = True
    return withheld


# -- JSON ----------------------------------------------------------------------------------------------------

def to_json(value):
    """``value`` as JSON-ready data: a ``Decimal`` as its string, a date, time or datetime in ISO 8601, an
    identity handle as ``{"cell": name}``, bytes as ``{"bytes": base64}``, a map as an object with string
    keys, a list, tuple, ``List`` or ``Set`` as an array.  Anything else is ``ProtoValidationError``, a record
    included: a record is reached with ``from`` and summarized in a row (:func:`_flat`), never written out
    whole, so no path can write a value the withholding policy has not seen (fail closed).  ``UNKNOWN`` is
    ``{"unknown": true}`` and ``NO_VALUE`` ``{"no_value": true}`` (D83): JSON's ``null`` is nil, and an absent value
    is left out of a row."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if value is UNKNOWN:
        return {"unknown": True}
    if value is NO_VALUE:
        return {"no_value": True}
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise _refuse("evaluation.failed", "A float that is not finite has no JSON form")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise _refuse("evaluation.failed", "A Decimal that is not finite has no JSON form")
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return {"bytes": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, MutableObject):
        return {"cell": value.name}
    if isinstance(value, Mapping):
        return {_key(key, to_json): to_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_json(item) for item in value]
    if isinstance(value, (List, Set)):
        return [to_json(item) for item in value.elements()]
    if _is_record(value):
        raise _refuse("evaluation.failed", f"A record ({_stored_type(value)}) has no JSON form: it is reached with "
                                           f"'from'")
    raise _refuse("evaluation.failed", f"{type(value).__name__} has no JSON form")


def _key(key, write) -> str:
    """A map key as a JSON object key.  A scalar, a UUID or a timedelta is its text; a handle its cell name; any
    other key (a date, bytes, a tuple, a record) is the text of what ``write`` (:func:`to_json` or
    :func:`_flat`) makes of it, so a key is never written through a ``str`` the withholding policy has not seen:
    a record key is refused by :func:`to_json` and summarized by :func:`_flat`."""
    if isinstance(key, str):
        return key
    if key is None or isinstance(key, (bool, int, float, Decimal, uuid.UUID, datetime.timedelta)):
        return str(key)
    if isinstance(key, MutableObject):
        return key.name
    written = write(key)
    return written if isinstance(written, str) else json.dumps(written, ensure_ascii=False, sort_keys=True)


def from_json(value):
    """The inverse of :func:`to_json` for the values a client writes in a query's constants: a one-key
    object ``{"decimal" | "date" | "time" | "datetime" | "bytes" | "cell": text}`` is that typed value
    (JSON has no decimals or dates); arrays and other objects are read item by item; anything else is
    itself.  A malformed typed value is ``ProtoValidationError``."""
    if isinstance(value, list):
        return [from_json(item) for item in value]
    if not isinstance(value, dict):
        return value
    if len(value) == 1:
        (kind, text), = value.items()
        if kind in _TYPED:
            if not isinstance(text, str):
                raise _refuse("argument.typed_value", f"A typed value {{{kind!r}: text}} holds a string, not {text!r}")
            try:
                if kind == "decimal":
                    return Decimal(text)
                if kind == "date":
                    return datetime.date.fromisoformat(text)
                if kind == "time":
                    return datetime.time.fromisoformat(text)
                if kind == "datetime":
                    return datetime.datetime.fromisoformat(text)
                if kind == "bytes":
                    return base64.b64decode(text, validate=True)
                return MutableObject(text)
            except (ValueError, InvalidOperation, binascii.Error) as e:
                raise _refuse("argument.typed_value", f"{text!r} is not a {kind}") from e
    return {key: from_json(item) for key, item in value.items()}


def _bound(value) -> bool:
    return isinstance(value, dict) and value.keys() == {"entity", "version"} \
        and isinstance(value["entity"], MutableObject) and is_atom(value["version"])


def _flat(value):
    """A value inside a row: what a role, a record or a collection holds is reached with ``from``, not
    inlined (see "Rows").  A plain list, tuple or map is summarized item by item, so a record inside one is
    ``{"record": type}`` too."""
    if _bound(value):
        return {"entity": {"cell": value["entity"].name}, "version": {"record": _stored_type(value["version"])}}
    if isinstance(value, (List, Set)):
        return {"collection": "list" if isinstance(value, List) else "set", "count": value.count}
    if isinstance(value, _scopes.ScopedMembers):      # a scoped read's collection: its members in scope (D116)
        return {"collection": value.kind, "count": len(value)}
    if _is_record(value):
        return {"record": _stored_type(value)}
    if isinstance(value, (list, tuple)):
        return [_flat(item) for item in value]
    if isinstance(value, Mapping):
        return {_key(key, _flat): _flat(item) for key, item in value.items()}
    return to_json(value)


def _is_record(value) -> bool:
    """Whether ``value`` is a stored record: a :class:`DBObject`, or an :class:`OpaqueAtom` when this process
    has no class for its type (the raw server never imports the model's code)."""
    return isinstance(value, (DBObject, OpaqueAtom)) and is_atom(value)


def _own(record) -> Mapping:
    """The stored attributes of ``record``: a record's own fields (an opaque record's stored fields); a stored
    collection (an atom too) has none."""
    if isinstance(record, DBObject):
        return record._own
    if isinstance(record, OpaqueAtom):
        return record._state()
    return {}


def _value(value, policy: "_Strictest"):
    """A row's value: :func:`_flat`, except that a version-bound role shows the version it binds (the
    product as sold): ``{"entity": {"cell"}, "version": {"type_name", "values"}}``, its values withheld as a
    row's are."""
    if not _bound(value):
        return _flat(value)
    record = value["version"]
    type_name = _stored_type(record)
    return {"entity": {"cell": value["entity"].name},
            "version": {"type_name": type_name,
                        "values": {name: _flat(item) for name, item in _own(record).items()
                                   if not policy.withheld(type_name, [name])}}}


# -- the version read ----------------------------------------------------------------------------------------

def _decode_ref(as_of) -> bytes:
    if isinstance(as_of, bytes):
        return as_of
    if not isinstance(as_of, str):
        raise _refuse("argument.version_unknown", f"'as_of' is the 'ref' of a version an answer gave (a base64 "
                                                  f"string), not {type(as_of).__name__}")
    try:
        return base64.b64decode(as_of, validate=True)
    except (binascii.Error, ValueError) as e:
        raise _refuse("argument.version_unknown", f"'as_of' is the 'ref' of a version an answer gave (base64), not "
                                                  f"{as_of!r}") from e


def _snapshot(db, as_of=None):
    """The snapshot of the version ``as_of`` names, or of the current version (preflight F23)."""
    if as_of is None:
        tr = db.new_transaction()
        try:
            ref = tr.snapshot_ref
        finally:
            tr.abort()
    else:
        ref = _decode_ref(as_of)
    with _coding("argument.version_unknown"):
        return db.snapshot_at(ref)


def _numbered(db, number: int):
    """The snapshot of the version numbered ``number`` (the ``version`` :func:`history` gives a statement), found by
    walking back from the current version: the cost grows with how far back the reader goes, never further."""
    current = _snapshot(db)
    if number < 0 or number > current.version:
        raise _refuse("argument.version_unknown", f"There is no version {number}: the current version is "
                                                  f"{current.version}")
    for entry in db._versions_from(current):
        if entry.version == number:
            return db.snapshot_at(entry)
    raise _refuse("argument.version_unknown", f"There is no version {number} in the history of the database")


def _version(snapshot) -> dict:
    return {"number": snapshot.version, "ref": base64.b64encode(snapshot.ref).decode("ascii")}


def snapshot_of(db, version=None):
    """The read-only snapshot of a version of ``db``, as every operation resolves one: ``None`` the current version,
    a ``str`` the ``ref`` an answer gave, an ``int`` a version number (``history``'s; found by walking back from the
    current version).  ``ProtoValidationError`` for anything else, or a version that does not exist."""
    if version is None or isinstance(version, (str, bytes)):
        return _snapshot(db, version)
    if isinstance(version, int) and not isinstance(version, bool):
        return _numbered(db, version)
    raise _refuse("argument.version_unknown", f"A version is a number or the 'ref' of a version, not "
                                              f"{type(version).__name__}")


def version_of(snapshot) -> dict:
    """``{"number", "ref"}`` of a snapshot, as answers name the version they read."""
    return _version(snapshot)


def _stored_model(snapshot):
    """The stored catalog of ``snapshot`` after the checks that need no code
    (:func:`~proto_db.semantic.store.checked_stored_model`), or ``None`` when the version has no
    ``__semanticCatalog`` root: the withholding policy of raw mode, which never depends on the process having
    the modules' code (fail closed).  Only an absent root means "no catalog"; a catalog that cannot be decoded
    or checked raises (``ProtoCorruptionError``, ``ProtoNotSupportedError``) and the operation serves nothing."""
    with _coding("store.not_supported"):
        return checked_stored_model(semantic_catalog_value(snapshot.get_root_object(SEMANTIC_CATALOG_ROOT)),
                                    statements_value(snapshot.get_root_object(STATEMENTS_ROOT)))


def _verified_catalog(session, operation: str) -> dict:
    """The verified catalog of ``session`` (catalog mode).  A ``ProtoValidationError`` here is the code of the
    installed modules differing from the stored catalog (R263): its message quotes stored catalog values, so
    the agent is told only the operation and the kind, as for a storage failure, and the operator's log keeps
    the message (see "Sensitivity")."""
    try:
        return session.catalog()
    except ProtoValidationError as error:
        _LOG.error("The agent operation %s could not open the semantic catalog (%s); the agent was told the kind "
                   "only", operation, type(error).__name__, exc_info=error)
        withheld = _content_free(error, operation, "catalog.mismatch")
    raise withheld from None


# -- sensitivity ---------------------------------------------------------------------------------------------

class _Withholding:
    """The static sensitivity check of a query over a catalog model (see "Sensitivity")."""

    def __init__(self, model: Mapping | None, *, raw: bool = False):
        self.model = model
        self.raw = raw
        self.entities = {} if model is None else model["entities"]
        # Every element under its current name and every alias a rename left (decision D78), retired ones too:
        # whatever name a path reads an element by, it is checked against that element's sensitivity (fail closed).
        self.elements = {name: {n: e for e in entity.get("attributes", []) + entity.get("roles", [])
                                for n in (*e.get("aliases", ()), e["name"])}
                         for name, entity in self.entities.items()}
        self._subtypes: dict = {}
        self._computed: dict = {}

    def subtypes(self, type_name: str) -> frozenset:
        found = self._subtypes.get(type_name)
        if found is None:
            found = self._subtypes[type_name] = _compose.subtypes(self.model, type_name)
        return found

    def candidates(self, types) -> frozenset:
        return frozenset(self.entities) if types is None else types

    def cell_type(self, name: str):
        """The types an entity cell may hold, from its name (R260); ``None`` (any) when not catalogued."""
        type_name = name.rsplit("#", 1)[0] if "#" in name else None
        return self.subtypes(type_name) if type_name in self.entities else None

    def assumed(self, holder, step: str):
        """The types the static check assumes for a member reached through ``step`` of the record ``holder``
        (a declared role to a catalogued type: its target and subtypes) or, with no ``holder``, held by the
        cell named ``step`` (its ``Type#`` prefix, R260); ``None`` when it assumes nothing (an undeclared or
        uncatalogued step, a field: what follows is checked against every catalogued type, C1-b)."""
        if holder is None:
            return self.cell_type(step)
        element = self.elements.get(_stored_type(holder), {}).get(step)
        if element is not None and element.get("target") in self.entities:
            return self.subtypes(element["target"])
        return None

    def check_member(self, holder, step: str, member) -> None:
        """Refuse a member whose real type is not one :meth:`assumed` gives (see "Sensitivity": fail closed)."""
        expected = self.assumed(holder, step)
        if expected is not None and _stored_type(member) not in expected:
            where = "the cell it was read from" if holder is None else f"the role {_stored_type(holder)}.{step}"
            raise _refuse("store.corrupt", f"A member reached through {where} is a {_stored_type(member)!r}, not of "
                                           f"the type the catalog declares there; the database holds data the semantic "
                                           f"layer did not write, and the agent query is refused",
                          kind=ProtoCorruptionError)

    def sensitivity(self, type_name: str, name: str) -> str:
        """The element's own declared sensitivity (``internal`` when not stated)."""
        return self.elements.get(type_name, {}).get(name, {}).get("sensitivity", "internal")

    def path(self, types, steps, seen: frozenset = frozenset()) -> tuple:
        """``(finding, types reached)`` for the path ``steps`` read on members of ``types`` (``None``: any):
        the first withheld ``(type, name, sensitivity)`` the path reads (``sensitivity`` is ``None`` for a
        Python-only computed attribute), else ``None``; and the types its last step reaches (``None`` when not
        known).

        A step reaches known types only when every candidate type declares it as a role whose target the catalog
        describes.  Otherwise (a step some candidate does not declare, as on an uncatalogued record, or one that
        is not such a role: a field may hold anything, field values are not type-checked) what it reaches is
        unknown, ``None``, and the next step is checked against every catalogued type: a step never hides what
        follows it.  This is the safe side: an attribute name a non-sensitive record shares with a catalogued
        personal one is withheld too."""
        for step in steps:
            following, known = set(), True
            for type_name in self.candidates(types):
                element = self.elements.get(type_name, {}).get(step)
                if element is None:
                    known = False
                    continue
                sensitivity = element.get("sensitivity")
                if sensitivity in WITHHELD:
                    return (type_name, step, sensitivity), None
                if element.get("kind") in ("computed", "computed_stored"):
                    finding = self.computed(type_name, step, seen)
                    if finding is not None:
                        return finding, None
                if "target" in element and element["target"] in self.entities:
                    following |= self.subtypes(element["target"])
                else:
                    known = False
            types = frozenset(following) if known and types is not None else None
        return None, types

    def computed(self, type_name: str, name: str, seen: frozenset):
        """The withheld attribute the computed attribute ``name`` of ``type_name`` reads, at any depth;
        a Python-only expression is withheld (what it reads cannot be checked)."""
        key = (type_name, name)
        if key in self._computed:
            return self._computed[key]
        if key in seen:
            return None                         # a cycle: its other reads are checked where it started
        element = self.elements[type_name][name]
        if "expression" not in element:
            found = (type_name, name, None)
        else:
            found = self.tree(element["expression"]["ast"], frozenset({type_name}), seen | {key})
        if found is not None or not seen:
            self._computed[key] = found     # a None below a cycle cut is not this element's whole answer
        return found

    def extent_types(self, type_name: str) -> frozenset:
        """The member types of the extent of ``type_name`` (the type and its subtypes); a type this catalog does not
        describe, or describes as retired, is refused (fail closed: an agent never enumerates a type the catalog does
        not let it read)."""
        entity = self.entities.get(type_name)
        if entity is None or entity.get("retired"):
            raise _refuse("model.unknown_type", f"The query's 'from': the semantic catalog describes no type "
                                                f"{type_name!r}"
                                                f"{'' if entity is None else ' that is current: it is retired'}")
        return self.subtypes(type_name)

    def via_types(self, origin, types, seen):
        """``(finding, member types)`` of a ``via`` origin and its roles, or a bare root."""
        if origin[0] == "root":
            return None, None
        start, roles = origin[1], origin[2:]
        start_types = types if start[0] == "self" else self.cell_type(start[1]) if start[0] == "cell" else None
        return self.path(start_types, roles, seen)

    def tree(self, node, types, seen: frozenset = frozenset()):
        """The first withheld attribute the expression ``node`` reads on members of ``types``, or ``None``."""
        stack = [(node, types)]
        while stack:
            item, here = stack.pop()
            if not isinstance(item, list) or not item or not isinstance(item[0], str):
                continue
            op = item[0]
            if op == "attr":
                finding, _ = self.path(here, item[1:], seen)
            elif op in ("via", "root"):
                finding, _ = self.via_types(item, here, seen)
            elif op in ("sum", "count"):
                over = item[1]
                if isinstance(over, str):
                    finding, members = self.path(here, [over], seen)
                else:
                    finding, members = self.via_types(over, here, seen)
                stack.extend((operand, members) for operand in item[2:])
            elif op == "const":
                finding = None
            else:
                finding = None
                stack.extend((child, here) for child in item[1:])
            if finding is not None:
                return finding
        return None

    def withheld(self, type_name: str, steps) -> bool:
        """Whether the path ``steps`` read on a member of ``type_name`` reads a withheld attribute (a type
        the catalog does not describe may be any of its types)."""
        return self.path(frozenset({type_name}) if type_name in self.entities else None, steps)[0] is not None

    def rule_withheld(self, rule: str) -> bool:
        """Whether the rule ``Type.constraint`` reads a withheld attribute, at any depth.  A rule this model does not
        hold is withheld (fail closed): what it reads cannot be checked.  A required field's rule,
        ``Type.field.required`` (D92), reads its field alone, so it is withheld exactly when the field is."""
        required = required_rule({"entities": self.entities}, rule)
        if required is not None:
            return self.withheld(required[0], [required[1]["name"]])
        type_name, _, name = rule.rpartition(".")
        constraint = next((c for c in self.entities.get(type_name, {}).get("constraints", ())
                           if c["name"] == name and "inherited_from" not in c), None)
        return constraint is None or self.tree(constraint["expression"]["ast"], frozenset({type_name})) is not None

    def refuse(self, part: str, finding) -> None:
        if finding is not None and self.raw:
            raise _refuse("query.withheld", f"The query's {part} reads an attribute that is not available")
        if finding is not None:
            type_name, name, sensitivity = finding
            why = (f"is {sensitivity}" if sensitivity is not None else
                   "is computed in Python only, so what it reads cannot be checked")
            raise _refuse("query.withheld", f"The query's {part} reads the attribute {name!r} of {type_name}, which "
                                            f"{why}: personal and secret attributes are kept from agents", field=name)

    def term(self, term: dict) -> dict:
        """``term`` of the engine with the element's own ``sensitivity``; a withheld element adds
        ``"withheld": True`` and ``"withheld_because"``: ``{"reads": {"type_name", "name", "sensitivity"}}``,
        the first withheld attribute it reads (itself included), or ``{"python_only": True}``."""
        out = {**term, "sensitivity": self.sensitivity(term["type_name"], term["name"])}
        finding = self.path(frozenset({term["type_name"]}), [term["name"]])[0]
        if finding is not None:
            type_name, name, sensitivity = finding
            out["withheld"] = True
            out["withheld_because"] = {"python_only": True} if sensitivity is None else \
                {"reads": {"type_name": type_name, "name": name, "sensitivity": sensitivity}}
        return out

    def allowed(self, type_name: str) -> list:
        """The attributes and ``one`` roles of ``type_name`` a row shows (none withheld)."""
        out = []
        for name, element in self.elements.get(type_name, {}).items():
            if "target" in element and element.get("cardinality") not in ("one", "0..1"):
                continue
            if self.path(frozenset({type_name}), [name])[0] is None:
                out.append(name)
        return out


# -- list_entities and describe ------------------------------------------------------------------------------

#: The default and the largest number of cell names one page of :func:`list_entities` gives.
LIST_LIMIT, LIST_LIMIT_MAX = 100, 1000


def _page_start(db, limit, after) -> tuple:
    """``(snapshot, where the page starts)``: ``None`` for the first page, else ``(kind, name)``, the last
    name a page gave.  A continuation token pins the version its first page read, so the pages of one
    listing read one version."""
    if type(limit) is not int or not 1 <= limit <= LIST_LIMIT_MAX:
        raise _refuse("argument.invalid", f"limit is an int from 1 to {LIST_LIMIT_MAX}, not {limit!r}")
    if after is None:
        return _snapshot(db), None
    try:
        token = json.loads(base64.b64decode(after, validate=True)) if isinstance(after, str) else None
    except (binascii.Error, ValueError) as e:
        raise _refuse("argument.cursor_invalid", "after is the 'next' token a list_entities answer gave") from e
    if not isinstance(token, dict) or not isinstance(token.get("ref"), str) or token.get("kind") not in _KINDS \
            or not isinstance(token.get("after"), str) or not token["after"]:
        raise _refuse("argument.cursor_invalid", "after is the 'next' token a list_entities answer gave")
    try:
        check_text(token["after"])
    except ProtoValidationError:
        raise _refuse("argument.cursor_invalid", "after is the 'next' token a list_entities answer gave") from None
    with _coding("argument.cursor_invalid"):
        return _snapshot(db, token["ref"]), (token["kind"], token["after"])


#: What a listing pages over, in this order: root names (raw mode only), then cell names.
_KINDS = ("root", "cell")


def _names(snapshot, kind: str, after):
    """The names of the roots or of the cells of ``snapshot`` after ``after`` (``None``: from the first), in
    name (code point) order: a cursor from the last name given, never a sort of every name."""
    names = snapshot.iter_root_names if kind == "root" else snapshot.iter_mutable_names
    return names() if after is None else names(after=after)


def _page(snapshot, kinds, start, keep, limit: int, names=None) -> tuple:
    """``({kind: names}, continuation or None)``: the next names after ``start`` that ``keep(kind, name)``
    accepts, at most ``limit`` in all, roots before cells.  ``names(kind, after)`` gives the candidates in name order
    (default: every name of the version, :func:`_names`)."""
    names = (lambda kind, after: _names(snapshot, kind, after)) if names is None else names
    out, last, given = {kind: [] for kind in kinds}, None, 0
    started = start is None
    for kind in kinds:
        if not started and kind != start[0]:
            continue
        after = None if started else start[1]
        started = True
        for name in names(kind, after):
            if not keep(kind, name):
                continue
            if given == limit:
                token = json.dumps({"ref": _version(snapshot)["ref"], "kind": last[0], "after": last[1]})
                return out, base64.b64encode(token.encode("utf-8")).decode("ascii")
            out[kind].append(name)
            last, given = (kind, name), given + 1
    return out, None


def _cell_type(name: str):
    return name.rsplit("#", 1)[0] if "#" in name else None


@_boundary("list_entities")
def list_entities(db, filter: str | None = None, *, limit: int = LIST_LIMIT, after: str | None = None,
                  raw: bool = False) -> dict:
    """Where an agent starts: ``{"entities": [{"type_name", "label", "meaning", "cells"}], "next"}``.  The
    types are those the catalog describes, filtered as :meth:`SemanticSession.list_entities
    <proto_db.semantic.session.SemanticSession.list_entities>` does; ``cells`` are the names of the cells
    holding entities of exactly that type (R260: ``<type name>#<hex>``), at most ``limit`` names in all, in
    name (code point) order.  ``next`` is ``None`` when the listing is complete, else the token to pass as
    ``after`` for the next page, which reads the same version.

    Raw mode lists the stored structure only (spec section 11): ``{"roots", "cells", "next"}``, the names of
    the roots (reserved ``__`` roots excepted), then of the cells, at most ``limit`` names in all per page,
    paged the same way; ``filter`` keeps the names that contain it."""
    if filter is not None and not isinstance(filter, str):
        raise _refuse("argument.invalid", f"The filter of list_entities is a str or None, not "
                                          f"{type(filter).__name__}", kind=ProtoUserError)
    snapshot, start = _page_start(db, limit, after)
    if raw:
        needle = None if filter is None else filter.casefold()

        def wanted(kind: str, name: str) -> bool:
            return not (kind == "root" and name.startswith("__")) and (needle is None or needle in name.casefold())

        def listing() -> dict:
            page, token = _page(snapshot, _KINDS, start, wanted, limit)
            return {"roots": page["root"], "cells": page["cell"], "next": token}
        return scrubbed("list_entities", listing, log=_LOG)
    if start is not None and start[0] != "cell":
        raise _refuse("argument.cursor_invalid", "after is the 'next' token a list_entities answer gave")
    session = _semantic(snapshot)
    _verified_catalog(session, "list_entities")
    listed = session.list_entities(filter)
    types = {entity["type_name"] for entity in listed}

    model = session._verified()
    view = session._scope_view(model)

    def keep(kind: str, name: str) -> bool:
        return _cell_type(name) in types and (view is None or view.visible_cell(name))

    def cells() -> dict:
        names = None if view is None else (lambda kind, after: _scoped_names(snapshot, model, view, types, after))
        page, token = _page(snapshot, ("cell",), start, keep, limit, names)
        by_type: dict = {}
        for name in page["cell"]:
            by_type.setdefault(_cell_type(name), []).append(name)
        return {"entities": [{**to_json(entity), "cells": by_type.get(entity["type_name"], [])} for entity in listed],
                "next": token}
    return scrubbed("list_entities", cells, log=_LOG)


def _scoped_names(snapshot, model: Mapping, view, types, after):
    """The candidate cell names of a scoped listing of ``types`` after ``after``, in name order (D118): each type's
    cells as its scoped extent is served (:meth:`~proto_db.semantic.scopes.ScopeView.served`: the inverse of a role
    key or the scope index), or the range of the type's own cell names when its extent is served by a scan.  So a page
    costs what the caller may see, never a pass over every cell of the version; the caller still keeps each name only
    when its record is visible (``keep``)."""
    from ..semantic.migrations import _family
    streams = []
    for type_name in sorted(types):
        prefix = f"{type_name}#"
        _, kinds = _family(model, type_name)
        served, _ = view.served(type_name, kinds, (type_name,))
        if served is not None:
            streams.append(served[bisect.bisect_right(served, after):] if after is not None else served)
        elif after is not None and after >= prefix:
            streams.append(itertools.takewhile(lambda name, prefix=prefix: name.startswith(prefix),
                                               snapshot.iter_mutable_names(after=after)))
        else:
            streams.append(_scopes._names_from(snapshot, prefix))
    seen = None
    for name in heapq.merge(*streams):
        if name != seen:
            seen = name
            yield name


@_boundary("describe")
def describe(db, type_name: str, *, raw: bool = False, qualifiers: Mapping | None = None,
             baseline: bool = False, as_of=None) -> dict:
    """The composed entity ``type_name``: attributes, roles, intents, constraints, provenance, certification and
    the notes of the statements in force (personal and secret attributes are listed, with their sensitivity; a
    hidden label never is).  With ``qualifiers``, the qualified view of spec section 4.6, with ``conflicts`` when
    equally specific statements disagree (:meth:`SemanticSession.describe
    <proto_db.semantic.session.SemanticSession.describe>`).  Raw mode: what the stored records of the type hold,
    ``{"type_name", "cells", "records", "attributes": {name: [kinds]}}`` (``records`` counts those held inside
    other records' collections); it takes no qualifiers.  With ``baseline`` the answer is the one of the 2026-11-18
    interface (no ``verbalization``, no ``verified_queries``), which the agent experiment compares against.

    ``as_of`` (the ``ref`` of a version an answer gave, or a version number: a statement's in :func:`history`)
    describes the model as that version declared it (a number is found by walking back from the current version, a
    cost that grows with how far back it reads), and the answer adds ``"version": {"number", "ref"}``, the version read
    (Task 22i, D95).  What the description screens (the audit reports and exceptions of a rule, the verified queries)
    is screened by the stricter of that version's policy and today's, as :func:`query` screens an ``as_of`` read:
    sensitivity is today's disclosure policy.  The baseline takes no ``as_of``."""
    if not isinstance(type_name, str):
        raise _refuse("argument.invalid", f"A type name is a str, not {type(type_name).__name__}")
    if qualifiers is not None and (not isinstance(qualifiers, Mapping)
                                   or not all(isinstance(key, str) and key for key in qualifiers)):
        raise _refuse("argument.invalid", f"qualifiers is a map from a non-empty str to a value, not {qualifiers!r}")
    if raw and qualifiers:
        raise _refuse("mode.not_available", "Raw mode describes stored records, which no statement qualifies; it "
                                            "takes no qualifiers")
    if baseline and as_of is not None:
        raise _refuse("mode.not_available", "The experiment's baseline describe reads the current version only; it "
                                            "takes no as_of")
    snapshot = _numbered(db, as_of) if type(as_of) is int else _snapshot(db, as_of)
    where = "" if as_of is None else " of the version read (the one 'as_of' names)"
    if not raw:
        session = _semantic(snapshot)
        model = _verified_catalog(session, "describe")
        if type_name not in model["entities"]:
            raise _refuse("model.unknown_type", f"The semantic catalog{where} describes no type {type_name!r}; "
                                                f"list_entities gives the types the current one describes")
        if baseline:       # the 2026-11-18 answer, byte for byte: the experiment's comparability (spec section 9)
            policy = _Strictest(_Withholding(model))
            return scrubbed("describe", lambda: _redacted_notes(_without_query_notes(_without_additions(
                {k: v for k, v in to_json(session.describe(type_name, qualifiers=qualifiers)).items()
                 if k not in ("reports", "write_reports", "migrations")}, model, type_name), policy), policy),
                log=_LOG)
        current = None if as_of is None else _Withholding(_stored_model(_snapshot(db)))
        answer = scrubbed("describe", lambda: _described(session, model, type_name, qualifiers, current), log=_LOG)
    else:
        answer = scrubbed("describe", _stored_description, snapshot, type_name, log=_LOG)
        if not answer["cells"] and not answer["records"]:
            raise _refuse("model.unknown_type", f"No stored record{where} has the type {type_name!r}")
    return answer if as_of is None else {**answer, "version": _version(snapshot)}


def _described(session, model: Mapping, type_name: str, qualifiers, current: "_Withholding | None" = None) -> dict:
    """The description of ``type_name`` an agent receives: the session's, plus the verbalization of its relations
    and rules (derived, spec section 8.4) and, when there are any, the verified queries it may run.  What it screens
    is screened by the policy of ``model`` made stricter by ``current``, today's, when the session reads an earlier
    version, which also states each attribute's strictest sensitivity (today's when today's is stricter: a query
    built on the earlier one would be refused)."""
    policy = _Strictest(_Withholding(model), current)
    answer = to_json(session.describe(type_name, qualifiers=qualifiers))
    for element in answer.get("attributes", ()) if current is not None and current.model is not None else ():
        today = current.elements.get(type_name, {}).get(element["name"])
        if today is not None and _STRICTNESS.index(today.get("sensitivity", "internal")) > \
                _STRICTNESS.index(element.get("sensitivity", "internal")):
            element["sensitivity"] = today.get("sensitivity", "internal")
    _screen_reports(answer, policy, type_name)
    answer["verbalization"] = session.verbalization(type_name, qualifiers=qualifiers)
    answer = _redacted_notes(_without_query_notes(answer, policy), policy)
    found = _readable(session.verified_queries(type_name), policy)
    if found:
        answer["verified_queries"] = found
    return answer


def _screen_reports(answer: dict, policy: "_Strictest", type_name: str) -> None:
    """Drop from the description ``answer`` the reports (``reports``, the audits, and ``write_reports``, what writes
    found since, D99) of the rules that read a withheld attribute: the sample of a report names the entities whose
    values break a rule, which says something about those values."""
    names = {c["name"]: f"{c.get('inherited_from', type_name)}.{c['name']}" for c in answer.get("constraints", ())}
    for key in ("reports", "write_reports"):
        reports = answer.get(key)
        if reports is None:
            continue
        kept = {name: report for name, report in reports.items() if not policy.rule_withheld(names.get(name, name))}
        if kept:
            answer[key] = kept
        else:
            del answer[key]


#: The description note kinds an agent is shown (fail closed: a kind not listed, such as one a later revision adds,
#: is never shown until it is reviewed).  ``verified_query`` is not among them: such a note carries a query tree that
#: may name or filter on a withheld attribute, so it reaches an agent only through :func:`verified_queries`, screened.
#: A ``rule_exception`` (an exempted entity's cell name and the reason) is screened by its rule (:data:`_BY_RULE`).
AGENT_NOTE_KINDS = frozenset({"scope_note", "example", "history_note", "editorial_note", "value_meaning",
                              "not_to_confuse_with", "mapping", "origin", "rule_exception"})


#: The note kinds shown only when their subject, a rule (``Type.constraint``), reads no withheld attribute: an exemption
#: exists because the entity breaks the rule, which says something about the values the rule reads (as the violators of
#: its reports, :func:`_screen_reports`).
_BY_RULE = frozenset({"rule_exception"})


#: The fields of the ER and UML additions (spec section 11, D84) that the 2026-11-18 interface did not have: the
#: baseline description leaves them out (an entity's generalization, a field's enumeration name and lifecycle, and a
#: relationship's key, Task 21), nor the ``not_computed`` of a stored qualified defined concept (D101), nor whether a
#: relationship is ``identified`` (D108), nor a type's record period, ``validity`` (D109).
_ADDED_ENTITY_FIELDS = ("abstract", "disjoint_with", "complete", "key_enforced", "key_level", "identified", "validity")
_ADDED_ELEMENT_FIELDS = ("enumeration", "transitions", "value_type_enforced", "values_enforced", "not_computed")


def _without_additions(answer: dict, model: Mapping | None = None, type_name: str | None = None) -> dict:
    """``answer`` (a description) without the fields the ER and UML additions brought (D84), for the baseline, and
    with each rule's ``level`` as the catalog states it (absent on a rule that states none): every rule's derived level
    in ``describe`` came after the baseline (Task 22d).  The rule of a required field (``kind`` ``required``, D92) came
    after it too, and is left out."""
    if "constraints" in answer:
        answer["constraints"] = [c for c in answer["constraints"] if c.get("kind") != "required"]
        if not answer["constraints"]:
            del answer["constraints"]
    if model is not None and "constraints" in answer:
        stated = {c["name"]: c for c in model["entities"].get(type_name, {}).get("constraints", ())}
        for constraint in answer["constraints"]:
            level = stated.get(constraint["name"], {}).get("level")
            if level is None:
                constraint.pop("level", None)
            else:
                constraint["level"] = level
    for field in _ADDED_ENTITY_FIELDS:
        answer.pop(field, None)
    if "roles" in answer:
        answer.pop("key", None)             # a relationship key (Task 21); an entity's key is the MVP's
    for collection in ("attributes", "roles"):
        for element in answer.get(collection, ()):
            for field in _ADDED_ELEMENT_FIELDS:
                element.pop(field, None)
    return answer


def _without_query_notes(answer: dict, policy: "_Strictest | None" = None) -> dict:
    """``answer`` (a description) with the notes of the kinds of :data:`AGENT_NOTE_KINDS` only: without the
    ``verified_query`` notes and without a kind the agent boundary does not know (fail closed).  A note of a kind of
    :data:`_BY_RULE` is kept only when ``policy`` is given and does not withhold its subject rule (a rule it cannot
    resolve is withheld).  The ``notes`` key goes when nothing else is left in it."""
    def shown(subject: str, kind: str) -> bool:
        if kind not in AGENT_NOTE_KINDS:
            return False
        return kind not in _BY_RULE or (policy is not None and not policy.rule_withheld(subject))
    notes = {subject: {kind: value for kind, value in kinds.items() if shown(subject, kind)}
             for subject, kinds in answer.pop("notes", {}).items()}
    notes = {subject: kinds for subject, kinds in notes.items() if kinds}
    if notes:
        answer["notes"] = notes
    return answer


def _readable(queries: list, policy: "_Strictest") -> list:
    """The verified queries of ``queries`` as JSON that ``policy`` lets an agent read: one whose tree reads a
    withheld attribute (:func:`_screen`) is left out, as listing it would describe what a query could not read.  Fail
    closed: a tree the screen cannot judge is left out too."""
    out = []
    for item in queries:
        try:
            tree = without_parameters(item["tree"])       # a parameter's placeholder reads no attribute
            check_shape(tree)
            policy.screen(tree)
        except Exception as error:      # noqa: BLE001 -- not judged means not shown
            _LOG.info("The verified query %s is not offered to agents (%s)", item["id"], type(error).__name__)
            continue
        out.append(to_json(item))
    return out


@_boundary("verified_queries")
def verified_queries(db, type_name: str, *, raw: bool = False) -> list:
    """The verified queries in force about the type ``type_name``: ``[{"id", "question", "tree", "parameters"?}]``,
    each a query ``query`` runs by reference (``{"verified": id, "parameters"?: {name: value}}``; ``parameters``
    lists each declared parameter's value kind, Task 22f).  Screened as ``query`` is: a query that reads a personal
    or secret attribute is not listed.  Raw mode has no statements: none."""
    if not isinstance(type_name, str):
        raise _refuse("argument.invalid", f"A type name is a str, not {type(type_name).__name__}")
    if raw:
        return []
    session = _semantic(_snapshot(db))
    model = _verified_catalog(session, "verified_queries")
    return scrubbed("verified_queries", lambda: _readable(session.verified_queries(type_name),
                                                           _Strictest(_Withholding(model))), log=_LOG)


_PROPOSAL_FIELDS = frozenset({"kind", "subject", "value", "qualifiers", "evidence", "reason"})
_REQUIRED_PROPOSAL_FIELDS = frozenset({"kind", "subject", "value"})

#: The default number of open proposals (``proposed``, not yet accepted, withdrawn or replaced) one attribution may
#: hold through the agent interface (D104): statements are permanent (E3), so an agent loop that proposes without
#: bound slows every later reader of the database.  The MCP server takes another (``--max-open-proposals``).
OPEN_PROPOSALS_LIMIT = 100


@_boundary("propose")
def propose(db, statement: Mapping, *, attribution: Mapping, raw: bool = False,
            max_open: int = OPEN_PROPOSALS_LIMIT, dry_run: bool = False, impact: bool = False) -> dict:
    """Write ``statement`` (``kind``, ``subject``, ``value`` and optionally ``qualifiers``, ``evidence`` and
    ``reason``; typed values as :func:`from_json` reads them) as a statement ``proposed`` under ``attribution``,
    and answer ``{"id"}``.  The only write of the agent interface: a status, a ``supersedes`` or any other field
    is refused, naming the fields it does not take (Task 22h), so a proposal changes nothing anyone reads until a
    person accepts it (spec section 4.8).  The
    caller gives the attribution; the MCP server always gives its own.  Raw mode has no catalog to state anything
    about.

    ``attribution`` may hold at most ``max_open`` open proposals (default :data:`OPEN_PROPOSALS_LIMIT`; D104): one
    more is refused, saying that a person makes room by accepting or withdrawing one.  The count reads the
    statements of the version the proposal commits on, and a proposal's commit conflicts with any concurrent
    statement write (it holds the statements root), so two proposals of one attribution never both pass the
    count.  A program writing through :class:`~proto_db.semantic.session.SemanticSession` is not capped.

    With ``dry_run`` (W3, D137) nothing is written: the answer is ``{"dry_run": true, "version": {"number", "ref"},
    "refusal"}``, the version read and the refusal the real call would meet on it (``None``: the proposal would be
    stored), served inside the caller's scope as :func:`refusal` serves one.  Every check of the real call is made, the
    open proposals are counted as for it, and the proposal's commit is evaluated by
    :meth:`~proto_db.transactions.Database.dry_run` (:func:`_dry_proposal`).

    With ``impact`` (W10, D148) the answer also carries ``impact``, the proposal's impact report as :func:`impact` serves
    it: computed after the proposal is stored, on the version that stored it; with ``dry_run``, on the version read, of
    the proposal as given (``change`` ``{"statement": None}``), and ``None`` when the proposal would be refused.  Without
    it nothing is computed and the answer is as before."""
    if type(dry_run) is not bool:
        raise _refuse("argument.invalid", f"dry_run is true or false, not {dry_run!r}")
    if type(impact) is not bool:
        raise _refuse("argument.invalid", f"impact is true or false, not {impact!r}")
    if impact and raw:
        raise _refuse("mode.not_available", "Raw mode has no semantic catalog: there is no impact report to attach")
    if dry_run:
        answer = _dry_proposal(db, statement, attribution=attribution, raw=raw, max_open=max_open)
        if impact:
            answer["impact"] = None if answer["refusal"] is not None else _impact_view(
                db, lambda tr: semantic(tr)._accept(_proposed(tr, statement, attribution, max_open), reason=None,
                                                    policy=False),
                attribution=attribution, label={"statement": None})
        return answer
    _check_proposal(statement, raw=raw, max_open=max_open)
    answer = {"id": db.run(lambda tr: _proposed(tr, statement, attribution, max_open), attribution=attribution,
                           principal=_caller())}
    if impact:
        answer["impact"] = _impact_view(db, answer["id"])
    return answer


@_boundary("impact")
def impact(db, statement: str, *, raw: bool = False) -> dict:
    """The impact report of the open proposal ``statement`` (its id, as :func:`propose` answered it; W10, D143 to D148):
    what accepting it would do on the current version, computed now (:func:`~proto_db.semantic.impact.impact_report`)
    and served as JSON through the surface table.  ``{"version", "change", "complete", "not_run", "withheld",
    "verified_queries", "unchanged", "rules", "scopes", "principals", "intents", "migrations", "acceptance"}``.

    A verified query is listed only when :func:`verified_queries` would offer it under both the current model and the
    one the proposal would make (a tree that reads a withheld attribute is left out), and its figure is its rows for an
    aggregate, ``{"count"}`` for a listing (whose values reach an agent only through :func:`query`'s screen).  For a
    caller with a principal the report is its part (D146): figures in its slice under today's declarations, its own
    entry of ``principals``, and no ``acceptance``, ``rules`` or ``migrations`` (``withheld`` names them).  A
    statement that is not an open proposal the caller reads is refused (``proposal.unknown``), with one message for a
    missing one, a closed one and one the caller's statements do not show.  The call's evaluation budget bounds it."""
    if raw:
        raise _refuse("mode.not_available", "Raw mode has no semantic catalog: there is no proposal to report on")
    if not isinstance(statement, str):
        raise _refuse("argument.invalid", f"statement is the id of a proposal, not {type(statement).__name__}",
                      field="statement")
    session = _semantic(_snapshot(db))
    stored, own = session._in_slice(*session._statement_items())
    items = stored + own
    closed = {item["supersedes"] for item in items if item.get("supersedes")}
    if not any(item["id"] == statement and item["status"] == "proposed" and statement not in closed
               for item in items):
        raise _refuse("proposal.unknown", f"{statement!r} names no open proposal this caller reads",
                      field="statement")
    return _impact_view(db, statement)


def _impact_view(db, change, *, attribution: Mapping | None = None, label: Mapping | None = None) -> dict:
    """The impact report of ``change`` (a proposal's id, or a function of a transaction) as an agent receives it (see
    :func:`impact`), for the caller of the call in progress."""
    from ..semantic.impact import impact_report
    caller = _caller()
    trees: dict = {}
    marks: dict = {}
    view = None
    if caller is not None:
        session = _semantic(_snapshot(db))
        view = session._scope_view(session._verified())

    def offered(item, before, after) -> bool:
        policy = _Strictest(_Withholding(after), _Withholding(before))
        if not _readable([item], policy):
            return False
        trees[item["id"]] = item["tree"]
        if view is not None:
            # Its figures are computed in the caller's slice, and say so whether or not anything is hidden (D151).
            # A listing's figure is its count of rows: a figure over its members.
            tree = item["tree"] if item["tree"].get("aggregate") is not None else {**item["tree"],
                                                                                   "aggregate": ["count"]}
            marks[item["id"]] = _slice_caveat(policy.read, view, tree, policy.screen(item["tree"]))
        return True
    report = impact_report(db, change, attribution=attribution, principal=caller, offered=offered,
                           refusal=lambda error: refusal(error, db=db, principal=caller), label=label)

    def figure(statement_id, found):
        if found is None or "refusal" in found:
            return found
        tree = trees.get(statement_id) or {}
        if tree.get("aggregate") is None:
            return {"count": len(found["rows"])}
        return {"rows": to_json(found["rows"])}

    def entry_of(entry):
        out = {**entry, "before": figure(entry["id"], entry["before"]), "after": figure(entry["id"], entry["after"])}
        mark = marks.get(entry["id"])
        return {**out, "caveats": [mark]} if mark is not None else out
    report["verified_queries"] = [entry_of(entry) for entry in report["verified_queries"]]
    return to_json(report)


def _check_proposal(statement, *, raw: bool, max_open: int) -> None:
    """The checks of a proposal's call that read nothing: the mode, the limit and the statement's fields."""
    if raw:
        raise _refuse("mode.not_available", "Raw mode has no semantic catalog: there is nothing to propose a "
                                            "statement about")
    if type(max_open) is not int or max_open < 1:
        raise _refuse("argument.invalid", f"max_open is a positive int, not {max_open!r}")
    if not isinstance(statement, Mapping):
        raise _refuse("proposal.invalid", f"A proposal is a map with a kind, a subject and a value, and optionally "
                                          f"{sorted(_PROPOSAL_FIELDS - _REQUIRED_PROPOSAL_FIELDS)}, not a "
                                          f"{type(statement).__name__}")
    missing = sorted(_REQUIRED_PROPOSAL_FIELDS - set(statement))
    if missing:
        raise _refuse("proposal.invalid", f"A proposal needs a kind, a subject and a value; it lacks {missing}",
                      field=missing[0])
    unexpected = sorted(set(statement) - _PROPOSAL_FIELDS, key=str)
    if unexpected:
        raise _refuse(
            "proposal.field_not_allowed",
            f"A proposal takes only the fields {sorted(_PROPOSAL_FIELDS)}; {', '.join(map(repr, unexpected))} "
            f"{'is' if len(unexpected) == 1 else 'are'} not one of them (a proposal's status and attribution are "
            f"never the proposer's to state)", field=str(unexpected[0]))


def _proposed(tr, statement: Mapping, attribution: Mapping, max_open: int) -> str:
    """The proposal's write in ``tr``: the count of the attribution's open proposals, then the statement; its id."""
    fields = {key: statement[key] for key in ("qualifiers", "evidence", "reason") if key in statement}
    session = semantic(tr)     # unscoped: a proposal writes a statement; the caller is the commit's principal
    _check_open_proposals(session, attribution, max_open)
    return session.propose(statement["kind"], statement["subject"], statement["value"], **fields)


def _dry_proposal(db, statement: Mapping, *, attribution: Mapping, raw: bool, max_open: int) -> dict:
    """The dry run of a proposal (see :func:`propose`; W3, D137).  A failure that is not a refusal (the storage, a
    corruption) is the call's, reported content-free as always; a conflict the dry run answers is served as the
    boundary reports one, content-free.  A proposal writes a statement and no entity, so its
    commit has no report and logs no warning: the answer carries neither."""
    caller = _caller()
    try:
        _check_proposal(statement, raw=raw, max_open=max_open)
        answer = db.dry_run(lambda tr: _proposed(tr, statement, attribution, max_open), attribution=attribution,
                            principal=caller)
    except Exception as failure:     # noqa: BLE001 -- a refusal is the answer's; anything else is the call's
        if not is_evaluation_failure(failure):
            raise
        error, answer = failure, None
    else:
        error = answer.error
    if error is not None and is_evaluation_failure(error) and coded(error) is None:
        refused(error, _DEFAULTS["propose"])
    version = _version(_snapshot(db)) if answer is None else {
        "number": answer.version, "ref": base64.b64encode(answer.ref).decode("ascii")}
    return {"dry_run": True, "version": version,
            "refusal": None if error is None else refusal(error, db=db, principal=caller)}


def _check_open_proposals(session, attribution: Mapping, max_open: int) -> None:
    """Refuse (``ProtoValidationError``) a proposal of ``attribution`` when it already holds ``max_open`` open
    proposals among the statements ``session`` reads (stored and its own)."""
    stored, own = session._statement_items()
    everything = stored + own
    closed = {item["supersedes"] for item in everything if item.get("supersedes") is not None}
    wanted = dict(attribution)
    held = sum(1 for item in stored if item["status"] == "proposed" and item["id"] not in closed
               and dict(item.get("attribution") or {}) == wanted)
    held += sum(1 for item in own if item["status"] == "proposed" and item["id"] not in closed)
    if held >= max_open:
        who = wanted.get("agent", "this agent")
        raise _refuse(
            "proposal.limit",
            f"{who} already holds {held} open proposals; the limit in force is {max_open} per attribution "
            f"(a server's --max-open-proposals): a person makes room by accepting a proposal "
            f"or withdrawing it (semantic(tr).withdraw(id, reason=...)); history lists them.  Propose again after "
            f"that, or ask the person to review the queue.")


# -- intents (W4; D139 to D141) ------------------------------------------------------------------------------

def _entity_argument(entity, field: str = "entity") -> str:
    """The cell name an ``entity`` argument names: the name, or ``{"cell": name}`` as answers spell it."""
    if isinstance(entity, MutableObject):
        return entity.name
    if isinstance(entity, Mapping) and set(entity) == {"cell"}:
        entity = entity["cell"]
    if not isinstance(entity, str) or not entity:
        raise _refuse("argument.invalid", f"An entity is named by its cell, as {{\"cell\": name}} or the name, not "
                                          f"{entity!r}", field=field)
    return entity


def _acting_caller(what: str):
    """The caller's principal; refused (``intent.principal_required``) for a caller with none."""
    caller = _caller()
    if caller is None:
        raise _refuse("intent.principal_required", f"{what} acts as an authenticated principal, and this caller has "
                                                   f"none")
    return caller


@_boundary("intents")
def intents(db, entity) -> dict:
    """The intents of the type of ``entity`` (a cell, ``{"cell": name}`` or the name) and whether the caller may apply
    each one there now (W4, D139): ``{"entity": {"cell"}, "type_name", "version", "intents": [{"name", "intent":
    "Type.name", "meaning", "parameters": [[name, kind]], "agent": "never" | "propose" | "allowed", "runs_as":
    "caller" | "definer", "applicable", "refusal"}]}``.  ``runs_as`` (D149) says whether the intent's body reads in
    the caller's slice (``caller``) or every record (``definer``).  ``applicable`` is evaluated on the current record
    under the caller's roles and scope, in the order ``apply_intent`` checks: a role must open the intent, its ``agent`` mode must not be ``never`` (``propose``:
    applying it records a request a person decides), and its ``requires`` must hold.  For one that is not applicable,
    ``refusal`` is the refusal ``apply_intent`` would meet, in the shape of every refusal (the failed ``requires`` with
    the values it read, inside the caller's slice), so an agent never has to try an intent to learn that it does not
    apply.  An entity that does not exist and one the caller does not read are refused alike (``intent.unavailable``).
    Only a caller with a principal applies intents (``intent.principal_required``)."""
    from ..semantic import intents as _intents
    cell = _entity_argument(entity)
    caller = _acting_caller("intents")
    snapshot = _snapshot(db)
    session = _semantic(snapshot)
    _verified_catalog(session, "intents")

    def read() -> dict:
        type_name, found = _intents.applicability(session, MutableObject(cell))
        listed = []
        for element, error in found:
            listed.append({"name": element["name"], "intent": _intents.intent_name(type_name, element["name"]),
                           "meaning": element.get("meaning"),
                           "parameters": [list(pair) for pair in element.get("parameters", ())],
                           "agent": _intents.mode(element), "runs_as": _intents.runs_as(element),
                           "applicable": error is None,
                           "refusal": None if error is None else refusal(error, db=db, principal=caller)})
        return {"entity": {"cell": cell}, "type_name": type_name, "version": _version(snapshot), "intents": listed}
    return scrubbed("intents", read, log=_LOG)


def _check_apply(intent, arguments, dry_run, idempotency_key) -> dict:
    if not isinstance(intent, str) or not intent:
        raise _refuse("argument.invalid", f"An intent is named by a non-empty str, not {intent!r}", field="intent")
    if arguments is None:
        arguments = {}
    if not isinstance(arguments, Mapping) or not all(isinstance(key, str) for key in arguments):
        raise _refuse("argument.invalid", "The arguments of an intent are a map from parameter name to value",
                      field="arguments")
    if type(dry_run) is not bool:
        raise _refuse("argument.invalid", f"dry_run is true or false, not {dry_run!r}", field="dry_run")
    if idempotency_key is not None and (not isinstance(idempotency_key, str) or not idempotency_key
                                        or len(idempotency_key) > 256):
        raise _refuse("argument.invalid", "An idempotency key is a non-empty str of at most 256 characters",
                      field="idempotency_key")
    return dict(arguments)


def _scope_reader(db, caller):
    """Whether the caller reads a cell, in the current version (a function of the cell name)."""
    session = semantic(_snapshot(db), principal=caller)
    view = session._scope_view(session._verified())
    return view.visible_cell


def _reports(reports: list, visible) -> list:
    """The commit report ``reports`` as a caller with a principal is served it: each rule's counts (of what the
    commit wrote, which is in the caller's slice) and the violators it reads."""
    return [{"rule": report["rule"], "checked": report["checked"], "conforming": report["conforming"],
             "violators": [{"cell": name} for name in report.get("violators", ()) if visible(name)]}
            for report in reports]


def _replayed(db, found, visible) -> dict:
    """The answer of a call recorded under an idempotency key (``found``, a ``proto.IdempotencyKey``)."""
    stored = getattr(found, "answer", None)
    answer = dict(stored.items()) if stored is not None else {}
    number = getattr(found, "version", None)
    snapshot = _numbered(db, number)
    return {**{key: to_json(value) for key, value in answer.items()}, "version": _version(snapshot),
            "reports": _reports(semantic(snapshot).commit_report(), visible), "replayed": True}


@_boundary("apply_intent")
def apply_intent(db, entity, intent: str, arguments: Mapping | None = None, *, dry_run: bool = False,
                 idempotency_key: str | None = None, attribution: Mapping | None = None) -> dict:
    """Apply the intent ``intent`` to ``entity`` (a cell, ``{"cell": name}`` or the name) with ``arguments`` (by
    parameter name; typed values as :func:`from_json` reads them), as the caller's principal (W4, D139 to D141), through
    :meth:`~proto_db.semantic.session.SemanticSession.invoke` of a session opened with it: under its roles, its scope
    and its authenticated attribution (W5), ``attribution`` (the server's) declared beside it.

    Refused before the intent runs: an entity that does not exist, one the caller does not read, and an intent its
    roles do not open, alike (``intent.unavailable``); an intent the type does not declare (``intent.unknown``); one
    declared ``agent="never"`` (``intent.reserved_to_people``); arguments it does not take (``intent.arguments``) or that
    name an entity the caller does not read (``intent.unavailable``); a ``requires`` that does not hold (``rule.requires``).
    An intent declared ``propose`` is not applied: a request is recorded (``proto.IntentRequest``) for a person to
    accept or refuse, and the answer names it.

    Answers ``{"applied", "requested", "intent", "entity", "request", "version", "reports", "idempotency_key",
    "replayed"}``: ``version`` the version whose commit holds the effect, ``reports`` its commit report (the warned and
    audited rules the write violated, violators inside the caller's slice).

    With ``idempotency_key`` the call is applied at most once for the caller's principal and that key: the first answer
    is recorded with the version that committed it (``proto.IdempotencyKey``), a repeated call answers it with
    ``replayed`` true and applies nothing, two concurrent calls collide as an ordinary conflict whose loser reads the
    first answer, and a key reused for another call is refused (``intent.idempotency_mismatch``).

    With ``dry_run`` nothing is written and no key is recorded (D136): the answer is ``{"dry_run": true, "version",
    "refusal", "applied", "requested", "reports", "replayed"}``, what the real call would do on the version read; a key
    already used answers its first answer."""
    from ..semantic import intents as _intents
    cell = _entity_argument(entity)
    arguments = _check_apply(intent, arguments, dry_run, idempotency_key)
    caller = _acting_caller("apply_intent")
    holder: dict = {}

    def act(tr):
        holder["tr"] = tr
        holder.pop("replayed", None)
        session = semantic(tr, principal=caller)
        digest = _intents.call_digest(cell, intent, arguments)
        if idempotency_key is not None:
            found = _intents.read_key(tr, caller.handle.name, idempotency_key)
            if found is not None:
                _intents.check_key(found, digest, idempotency_key)
                holder["replayed"] = found
                return None
        outcome, value = _intents.act(session, MutableObject(cell), intent, arguments, attribution=attribution,
                                      idempotency_key=idempotency_key)
        answer = {"applied": outcome == "applied", "requested": outcome == "requested",
                  "intent": _intents.intent_name(type(tr.get_mutable(cell)).__type_name__, intent),
                  "entity": {"cell": cell},
                  "request": {"cell": value.name} if outcome == "requested" else None,
                  "idempotency_key": idempotency_key}
        if idempotency_key is not None:
            _intents.record_key(tr, caller.handle.name, idempotency_key, intent=answer["intent"], target=cell,
                                digest=digest, answer=answer)
        return answer

    if dry_run:
        return _dry_application(db, act, holder, caller, attribution)
    answer = db.run(act, attribution=attribution, principal=caller)
    visible = _scope_reader(db, caller)
    if "replayed" in holder:
        return _replayed(db, holder["replayed"], visible)
    tr = holder["tr"]
    number = tr.committed_version
    snapshot = _snapshot(db) if number is None else _numbered(db, number)
    reports = [] if number is None else _reports(semantic(snapshot).commit_report(), visible)
    return {**answer, "version": _version(snapshot), "reports": reports, "replayed": False}


def _dry_application(db, act, holder: dict, caller, attribution) -> dict:
    """The dry run of :func:`apply_intent` (W3, D136, D137): the same function, evaluated by
    :meth:`~proto_db.transactions.Database.dry_run`.  A failure that is not a refusal is the call's, content-free."""
    try:
        answer = db.dry_run(act, attribution=attribution, principal=caller)
    except Exception as failure:     # noqa: BLE001 -- a refusal is the answer's; anything else is the call's
        if not is_evaluation_failure(failure):
            raise
        error, answer = failure, None
    else:
        error = answer.error
    visible = _scope_reader(db, caller)
    version = _version(_snapshot(db)) if answer is None else {
        "number": answer.version, "ref": base64.b64encode(answer.ref).decode("ascii")}
    out = {"dry_run": True, "version": version, "refusal": None, "applied": False, "requested": False,
           "reports": [], "replayed": False}
    if error is not None:
        out["refusal"] = refusal(error, db=db, principal=caller)
        return out
    if "replayed" in holder:
        replayed = _replayed(db, holder["replayed"], visible)
        return {**out, "applied": replayed.get("applied", False), "requested": replayed.get("requested", False),
                "reports": replayed["reports"], "replayed": True}
    result = answer.result or {}
    return {**out, "applied": bool(result.get("applied")), "requested": bool(result.get("requested")),
            "reports": _reports(answer.reports, visible)}


@_boundary("intent_requests")
def intent_requests(db, status: str | None = None) -> dict:
    """The intent requests the caller made (W4, D140), oldest first: ``{"version", "requests": [{"request": {"cell"},
    "target": {"cell"} | None, "intent", "arguments", "status": "open" | "accepted" | "refused", "decided": None |
    {"decision", "reason", "by": {"cell"}, "version"}, "version", "idempotency_key"}]}``.  ``status`` keeps the requests
    of that status.  A target, and an argument naming an entity, that the caller no longer reads is ``None``."""
    from ..semantic import intents as _intents
    caller = _acting_caller("intent_requests")
    snapshot = _snapshot(db)
    visible = _scope_reader(db, caller)

    def shown(value):
        if isinstance(value, MutableObject):
            return {"cell": value.name} if visible(value.name) else None
        if isinstance(value, Mapping):
            return {key: shown(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [shown(item) for item in value]
        return to_json(value)

    def read() -> dict:
        found = _intents.requests(snapshot, principal=caller.handle, status=status)
        return {"version": _version(snapshot), "requests": [{
            "request": {"cell": item["request"].name}, "target": shown(item["target"]), "intent": item["intent"],
            "arguments": shown(item["arguments"]), "status": item["status"],
            "decided": None if item["decision"] is None else {
                "decision": item["decision"]["decision"], "reason": item["decision"]["reason"],
                "by": {"cell": item["decision"]["principal"].name}, "version": item["decision"]["version"]},
            "version": item["version"], "idempotency_key": item["idempotency_key"]} for item in found]}
    return scrubbed("intent_requests", read, log=_LOG)


# -- history -------------------------------------------------------------------------------------------------

#: The statement kinds whose content :func:`history` shows (fail closed: a kind not listed, such as one a later
#: revision adds, shows that it was stated, by whom and when, never what it states until it is reviewed).
#: ``hidden_label`` is not among them: a hidden label matches a term, and its text is never answered.
HISTORY_KINDS = frozenset({"definition", "scope_note", "example", "history_note", "editorial_note", "pref_label",
                           "alt_label", "value_meaning", "not_to_confuse_with", "mapping", "defined_concept", "origin",
                           "verified_query", "rule_level", "rule_exception", "migration", "data_extension",
                           "data_type"})

#: A redaction whose content could not be judged (an element the model no longer has and no expression describes).
_NOT_JUDGED = object()


@_boundary("history")
def history(db, subject: str, *, raw: bool = False) -> dict:
    """The statements about ``subject`` over time, read from the statements of the current version (the store every
    reader composes the model from; nothing else is kept): ``{"subject", "version", "statements": [...]}``, in commit
    order (Task 22i, D95).

    ``subject`` is an element path, ``Type`` or ``Type.name`` (an attribute, a role, an intent, a rule, a defined
    concept, also one since retracted, or a name a rename left), or ``module:name`` (a verified query's), and then
    the statements whose subject names the same element are given, the meanings of an attribute's values
    (``Type.attr=value``) with the attribute's; or a statement id, and then its chain: the statements it supersedes
    and those that supersede it, transitively (a verified query's proposal, acceptance, replacements, retraction).

    Each statement is ``{"id", "kind", "subject", "status", "supersedes", "superseded_by", "in_force", "version",
    "attribution", "value", "qualifiers", "reason", "evidence"}``: ``status`` says what it did (``proposed``,
    ``accepted``, ``replaced``: an acceptance that supersedes a statement in force, ``retracted`` or ``withdrawn``: a
    proposal closed without accepting it); ``superseded_by`` lists the statements that supersede it; ``in_force``
    whether it is in force in the version read; ``version`` the version its commit produced, ``{"number"}``
    (``describe`` takes that number as ``as_of``); ``attribution`` that commit's, as its writer declared it (``None``:
    none declared): the proposer's on a proposal, the person who decided on an acceptance, a replacement, a
    retraction or a withdrawal.  Both are read from the statement records themselves (each records the version its
    commit produced and a copy of that commit's attribution), so the cost grows with the statements, never with the
    age of the database; only a record written before it held its attribution sends the reader back through the
    commits, from the version read down to the oldest such record and no further (:func:`_attributions`).

    Screened as ``describe`` and ``query`` screen, by today's policy (fail closed): a statement whose subject is a
    withheld attribute or role, a value of one, or an element that reads one (a computed attribute, a defined
    concept, a rule), or whose value reads one (a defined concept's expression, a migration's conversion, a verified
    query that ``verified_queries`` would not offer), keeps everything but what it states: ``value``, ``qualifiers``,
    ``reason`` and ``evidence`` are left out (a ``Type.attr=value`` subject is cut to ``Type.attr``) and
    ``"redacted"`` says why: ``{"reads": {"type_name", "name", "sensitivity"}}``, ``{"python_only": true}``,
    ``{"withheld_query": true}``, ``{"hidden_label": true}`` (never shown), or ``{"not_judged": true}`` (a kind this
    revision does not show, or an element the model no longer has whose expression no statement gives).  Raw mode
    has no statements."""
    if not isinstance(subject, str) or not subject:
        raise _refuse("argument.invalid", f"history takes an element path or a statement id (a non-empty str), "
                                          f"not {subject!r}")
    if raw:
        raise _refuse("mode.not_available", "Raw mode has no semantic catalog, so no statements: there is no history "
                                            "to read")
    if "=" in subject:
        raise _refuse("history.value_subject", f"{subject!r} names a value of an attribute: the statements about its "
                                               f"values are in the history of the attribute, "
                                               f"{subject.partition('=')[0]!r}", field=subject.partition("=")[0])
    snapshot = _snapshot(db)
    session = _semantic(snapshot)
    model = _verified_catalog(session, "history")
    statements = session.statements()
    chosen = _about(model["entities"], statements, subject)     # the agent's own argument, explained plainly

    def read() -> dict:
        attributions = _attributions(db, snapshot, chosen)
        policy = _Withholding(model)
        concepts: dict = {}
        for item in statements:
            if item["kind"] == "defined_concept" and item["value"] is not None:
                concepts.setdefault(item["subject"], []).append(item["value"])
        closers: dict = {}
        for item in statements:
            if item["supersedes"] is not None:
                closers.setdefault(item["supersedes"], []).append(item["id"])
        by_id = {item["id"]: item for item in statements}
        current = {item["id"] for item in in_force(statements)}
        return {"subject": subject, "version": _version(snapshot),
                "statements": [_history_entry(item, by_id, closers, current, attributions[item["id"]],
                                              _redaction(policy, item, concepts),
                                              _authenticated_entry(snapshot, item, attributions[item["id"]]))
                               for item in chosen]}
    return scrubbed("history", read, log=_LOG)


@_boundary("whoami")
def whoami(db) -> dict:
    """Who the caller reads as (D116): ``{"principal": {"cell"}, "name", "kind", "answerable": {"cell"} | None,
    "credential", "roles": [{"name", "readable"}], "readable": [type names], "bindings": {dimension: [values]},
    "unbound": [dimensions], "withheld": [sensitivities]}``: its roles and the types they open (a type whose records
    it may read, subtypes included, that today's catalog declares a scope for), the key values it is bound to per
    dimension (a cell as ``{"cell"}``), the dimensions it is unrestricted on, and the sensitivities no agent is
    served.  An unscoped caller (no principal) is answered ``"principal": None`` and ``"readable": None`` (every
    type), with no roles, no bindings and every dimension unbound."""
    caller = _caller()
    if caller is None:
        from ..semantic.descriptors import SCOPE_DIMENSIONS
        return {"principal": None, "name": None, "kind": None, "answerable": None, "credential": None, "roles": [],
                "readable": None, "bindings": {}, "unbound": list(SCOPE_DIMENSIONS),
                "withheld": sorted(WITHHELD)}
    session = _semantic(_snapshot(db))
    _verified_catalog(session, "whoami")
    found = session.whoami()
    return {**{key: to_json(value) for key, value in found.items() if key not in ("principal", "answerable",
                                                                               "bindings")},
            "principal": {"cell": found["principal"].name},
            "answerable": None if found["answerable"] is None else {"cell": found["answerable"].name},
            "bindings": {dimension: [_flat(value) for value in values]
                         for dimension, values in found["bindings"].items()}}


def _about(entities: Mapping, statements: list, subject: str) -> list:
    """The statements of ``statements`` (in commit order) that :func:`history` gives for ``subject``."""
    if is_statement_id(subject):
        if not any(item["id"] == subject for item in statements):
            raise _refuse("model.unknown_subject", f"There is no statement {subject!r} in the version read")
        neighbours: dict = {}
        for item in statements:
            if item["supersedes"] is not None:
                neighbours.setdefault(item["id"], []).append(item["supersedes"])
                neighbours.setdefault(item["supersedes"], []).append(item["id"])
        linked, pending = {subject}, [subject]
        while pending:      # the connected component of the supersession graph, each edge followed once
            for other in neighbours.get(pending.pop(), ()):
                if other not in linked:
                    linked.add(other)
                    pending.append(other)
        return [item for item in statements if item["id"] in linked]
    key = _element_key(entities, subject)
    chosen = [item for item in statements if _element_key(entities, item["subject"].partition("=")[0]) == key]
    if not chosen and resolve_subject(entities, subject) is None:
        raise _refuse("model.unknown_subject", f"{subject!r} is neither an element of the model (a type, or a type's "
                                               f"attribute, role, intent or rule) nor the subject of a statement; "
                                               f"list_entities and describe give the elements")
    return chosen


def _element_key(entities: Mapping, path: str):
    """What ``path`` names: the element it resolves to in ``entities`` (a name a rename left resolves to the element),
    else the path itself (a defined concept since retracted, a verified query's ``module:name``)."""
    return resolve_subject(entities, path) or ("path", path)


def _attributions(db, snapshot, items: list) -> dict:
    """``{statement id: attribution}`` of the stored statements ``items`` of ``snapshot``
    (:func:`~proto_db.semantic.statements.attributions`, the one reader of D95)."""
    return attributions(db, snapshot, items)


def _authenticated_entry(snapshot, item: Mapping, attribution):
    """The authenticated attribution of the statement ``item`` as :func:`history` shows it (W5, D117), or ``None`` (its
    commit was made through no principal): ``{"principal": {"cell"}, "name", "answerable": {"cell"} | None,
    "credential", "agent_mismatch"}``, ``name`` the principal's name in the version read and ``agent_mismatch``
    whether the agent the commit declared differs from it (kept, never refused: the declared and the authenticated
    are two facts)."""
    found = item.get("authenticated")
    if not found:
        return None
    caller = _caller()
    if caller is not None and caller.handle.name != found["principal"]:
        # A scoped caller reads no principal but itself (the system module, D116): the cells the statement stores
        # are shown; the name, the comparison with it and the credential's identifier are not (D118).
        name = mismatch = credential = None
    else:
        credential = found.get("credential")
        record = snapshot.get_mutable(found["principal"])
        name = getattr(record, "name", None) if record is not None else None
        declared = (attribution or {}).get("agent")
        mismatch = declared is not None and declared != name
    return {"principal": {"cell": found["principal"]}, "name": name,
            "answerable": {"cell": found["answerable"]} if found.get("answerable") else None,
            "credential": credential, "agent_mismatch": mismatch}


def _history_entry(item: Mapping, by_id: Mapping, closers: Mapping, current: set, attribution,
                   redaction, authenticated=None) -> dict:
    """The entry of the statement ``item`` in a :func:`history` answer (see there)."""
    entry = {"id": item["id"], "kind": item["kind"], "subject": item["subject"], "status": act(item, by_id),
             "supersedes": item["supersedes"], "superseded_by": list(closers.get(item["id"], ())),
             "in_force": item["id"] in current, "version": {"number": item["transaction"]},
             "attribution": attribution}
    if authenticated is not None:
        entry["authenticated"] = authenticated      # who the commit was made as (W5, D117), beside the declared
    if redaction is not None:
        entry["subject"] = item["subject"].partition("=")[0]
        entry["redacted"] = redaction
        return entry
    entry.update({"value": to_json(plain(item["value"])), "qualifiers": to_json(item["qualifiers"]),
                  "reason": item["reason"], "evidence": list(item["evidence"])})
    return entry


def _redaction(policy: _Withholding, item: Mapping, concepts: Mapping):
    """Why :func:`history` keeps the content of the statement ``item`` from an agent, or ``None`` (see there)."""
    kind = item["kind"]
    if kind == "hidden_label":
        return {"hidden_label": True}
    if kind not in HISTORY_KINDS:
        return {"not_judged": True}
    path = item["subject"].partition("=")[0]
    finding = _subject_finding(policy, path, concepts)
    if finding is None:
        finding = _value_finding(policy, item, path)
    return None if finding is None else _redaction_reason(finding)


def _redaction_reason(finding) -> dict:
    """What ``redacted`` says of a finding of :func:`_subject_finding` or :func:`_value_finding`."""
    if finding is _NOT_JUDGED:
        return {"not_judged": True}
    if isinstance(finding, dict):
        return finding
    type_name, name, sensitivity = finding
    return {"python_only": True} if sensitivity is None else \
        {"reads": {"type_name": type_name, "name": name, "sensitivity": sensitivity}}


def _redacted_notes(answer: dict, policy: "_Strictest") -> dict:
    """``answer`` (a description) with the notes about an element :func:`history` redacts redacted the same way
    (final review M1, amending D95: one behaviour on every agent path, fail closed): a note whose subject is a
    withheld attribute or role, a value of one, or an element that reads one keeps its kind, and its value becomes
    ``{"redacted": why}``, as a redacted statement says why; a ``Type.attr=value`` subject is cut to ``Type.attr``
    (a value of a free-text attribute is itself withheld).  Judged by the policy of the version read (an element it
    cannot resolve is redacted) and by today's (a finding only)."""
    notes = answer.get("notes")
    if not notes:
        return answer
    out: dict = {}
    for subject, kinds in notes.items():
        path = subject.partition("=")[0]
        finding = _subject_finding(policy.read, path, {})
        for current in policy.policies[1:]:
            if finding is None:
                found = _subject_finding(current, path, {})
                finding = None if found is _NOT_JUDGED else found
        if finding is None:
            out.setdefault(subject, {}).update(kinds)
        else:
            reason = _redaction_reason(finding)
            out.setdefault(path, {}).update({kind: {"redacted": reason} for kind in kinds})
    answer["notes"] = out
    return answer


def _subject_finding(policy: _Withholding, path: str, concepts: Mapping):
    """The withheld attribute the element ``path`` is or reads (a ``(type, name, sensitivity)`` finding), ``None`` when
    it reads none (a type, an intent, ``module:name``), or :data:`_NOT_JUDGED`.  An element the model no longer has (a
    defined concept since retracted) is judged by the expressions the statements gave it."""
    if ":" in path or path in policy.entities:
        return None
    required = required_rule({"entities": policy.entities}, path)
    if required is not None:        # a required field's rule reads its field alone (D92)
        return policy.path(frozenset({required[0]}), [required[1]["name"]])[0]
    type_name, _, name = path.rpartition(".")
    entity = policy.entities.get(type_name)
    if entity is None:
        return _NOT_JUDGED
    if name in policy.elements[type_name]:
        return policy.path(frozenset({type_name}), [name])[0]
    rule = next((c for c in entity.get("constraints", ()) if c["name"] == name), None)
    if rule is not None:
        return policy.tree(rule["expression"]["ast"], frozenset({type_name}))
    if any(intent["name"] == name for intent in entity.get("intents", ())):
        return None
    stated = concepts.get(path)
    if not stated:
        return _NOT_JUDGED
    return next((found for found in (policy.tree(plain(expression), frozenset({type_name})) for expression in stated)
                 if found is not None), None)


def _value_finding(policy: _Withholding, item: Mapping, path: str):
    """What the value of the statement ``item`` reads that ``policy`` withholds: a finding, ``{"withheld_query":
    True}`` for a verified query :func:`verified_queries` would not offer, or ``None``."""
    value, kind = item["value"], item["kind"]
    if value is None:
        return None
    if kind == "verified_query":
        try:
            tree = without_parameters(plain(value["tree"]))
            check_shape(tree)
            _screen(policy, tree)
        except Exception:      # noqa: BLE001 -- not judged means not shown, as verified_queries does
            return {"withheld_query": True}
        return None
    type_name = path.rpartition(".")[0] if path not in policy.entities else path
    if kind == "defined_concept":
        return policy.tree(plain(value), frozenset({type_name})) if type_name in policy.entities else _NOT_JUDGED
    conversion = value.get("conversion") if kind == "migration" and isinstance(value, Mapping) else None
    if conversion:
        return policy.tree(plain(conversion["ast"]), frozenset({type_name})) if type_name in policy.entities \
            else _NOT_JUDGED
    return None


def _stored_records(snapshot):
    """``(value, in_cell)`` for every cell's value and every atom held in a collection of a cell's record:
    what raw mode describes and matches."""
    for name in _names(snapshot, "cell", None):
        record = snapshot.get_mutable(name)
        yield record, True
        if _is_record(record):
            for value in _own(record).values():
                if isinstance(value, (List, Set)):
                    for element in value.elements():
                        element = unwrap_entry(element)
                        if is_atom(element):
                            yield element, False


def _stored_description(snapshot, type_name: str) -> dict:
    """What the stored records of ``type_name`` hold (raw :func:`describe`)."""
    cells, nested, attributes = 0, 0, {}
    for record, in_cell in _stored_records(snapshot):
        if _stored_type(record) != type_name:
            continue
        if in_cell:
            cells += 1
        else:
            nested += 1
        for name, value in _own(record).items():
            attributes.setdefault(name, set()).add(_kind_of(value))
    return {"type_name": type_name, "cells": cells, "records": nested,
            "attributes": {name: sorted(kinds) for name, kinds in sorted(attributes.items())}}


def _stored_type(value) -> str:
    found = getattr(type(value), "__type_name__", None)
    return found if isinstance(found, str) else type(value).__name__


def _kind_of(value) -> str:
    """The kind of a stored value, as raw mode reports it."""
    if value is None:
        return "nil"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, Decimal):
        return "decimal"
    if isinstance(value, datetime.datetime):
        return "datetime"
    for kind in (datetime.date, datetime.time, str, bytes, float):
        if isinstance(value, kind):
            return kind.__name__
    if isinstance(value, MutableObject):
        return f"cell {value.name.rsplit('#', 1)[0]}"
    if isinstance(value, dict) and value.keys() == {"entity", "version"} and isinstance(value["entity"],
                                                                                         MutableObject):
        return f"version of cell {value['entity'].name.rsplit('#', 1)[0]}"
    if isinstance(value, (List, Set)):
        kinds = sorted({_kind_of(unwrap_entry(element)) for element in value.elements()})
        return f"{'list' if isinstance(value, List) else 'set'} of {' | '.join(kinds) or 'nothing'}"
    if isinstance(value, Mapping):
        return "map"
    if is_atom(value):
        return f"record {_stored_type(value)}"
    return type(value).__name__


# -- check_answerable ----------------------------------------------------------------------------------------

def _texts(item: Mapping) -> list:
    """``(via, text)`` of a catalog item: its name, its labels, its synonyms."""
    return ([("name", item["name"])] + [("label", text) for text in item.get("label", {}).values()]
            + [("synonym", text) for text in item.get("synonyms", ())])


def _vocabulary(snapshot, model: Mapping | None, hidden: Mapping | None = None) -> list:
    """``(candidate, [(via, text)])`` for everything a term may name: in the catalog ``model`` (with the hidden
    labels of ``hidden``, ``{subject: [texts]}``, as ``hidden_label`` texts), or, without one (raw mode), in the
    stored records."""
    out = []
    if model is None:
        types: dict = {}
        for record, in_cell in _stored_records(snapshot):
            if in_cell or _is_record(record):           # a nested collection is not a type to name
                names = types.setdefault(_stored_type(record), set())
                names.update(_own(record).keys())
        for type_name, names in sorted(types.items()):
            out.append(({"kind": "entity", "type_name": type_name, "name": None},
                        [("stored", type_name), ("stored", type_name.rsplit(".", 1)[-1])]))
            out.extend(({"kind": "attribute", "type_name": type_name, "name": name}, [("stored", name)])
                       for name in sorted(names))
        return out
    hidden = hidden or {}
    for type_name, entity in sorted(model["entities"].items()):
        texts = [("name", type_name), ("name", type_name.rsplit(".", 1)[-1])]
        texts += [("label", text) for text in entity.get("label", {}).values()]
        texts += [("synonym", text) for text in entity.get("synonyms", ())]
        texts += [("hidden_label", text) for text in hidden.get(type_name, ())]
        out.append(({"kind": "entity", "type_name": type_name, "name": None}, texts))
        for element in entity.get("attributes", []) + entity.get("roles", []):
            kind = "role" if "target" in element else "attribute"
            texts = _texts(element) + [("hidden_label", text)
                                       for text in hidden.get(f"{type_name}.{element['name']}", ())]
            out.append(({"kind": kind, "type_name": type_name, "name": element["name"]}, texts))
    return out


@_boundary("check_answerable")
def check_answerable(db, terms: list, *, raw: bool = False, baseline: bool = False) -> dict:
    """``{"answerable", "matches", "unmatched", "suggestions"}`` for the terms of a question (see the module
    docstring).  ``matches`` maps every term to its candidates (empty when unmatched), ``suggestions`` every
    unmatched term to the candidates whose texts contain it; a candidate is ``{"kind", "type_name", "name",
    "via"}`` (``kind`` ``entity``, ``attribute`` or ``role``; ``name`` ``None`` for an entity; ``via``
    ``name``, ``label``, ``synonym`` (an ``alt_label`` statement composes into the synonyms) or ``hidden_label``
    (a hidden label matches, and its text is never answered), ``stored`` in raw mode).  ``not_to_confuse_with``,
    present when it is not empty, maps the path of a matched element (``Type`` or ``Type.name``) to the elements
    the statements in force say it must not be confused with (spec section 4.2).

    ``grounded`` (catalog mode, outside the experiment's baseline; Task 22i, D97) maps every term that equals, case-folded,
    a value an attribute declares (its ``values``: an unnamed ``Enum``'s or a named enumeration's) to those values,
    each ``{"kind": "value", "type_name", "name", "value", "values_enforced"}`` (whether a write of another value is
    refused, as ``describe`` states it); empty when none is.  A grounded term is a value of the model, not a term of it:
    it stays out of ``matches``, it is not ``unmatched`` and has no ``suggestions``, and ``answerable`` counts it as
    named.  Only declared values ground a term: what is stored is never searched."""
    if isinstance(terms, str) or not isinstance(terms, (list, tuple)) \
            or not all(isinstance(term, str) and term.strip() for term in terms):
        raise _refuse("argument.invalid", f"check_answerable takes a list of non-empty terms (str), not {terms!r}")
    snapshot = _snapshot(db)
    if raw:
        return scrubbed("check_answerable", _answerable, snapshot, None, None, terms, log=_LOG)
    session = _semantic(snapshot)
    model = _verified_catalog(session, "check_answerable")
    view = session._scope_view(model)
    if view is not None:
        # A scoped caller's vocabulary is the types it may read (D118): a question about a type no role of it opens is
        # not answerable for this caller, and is said so.
        model = {**model, "entities": {name: entity for name, entity in model["entities"].items()
                                       if view.readable(name)}}
    return scrubbed("check_answerable", lambda: _answerable(snapshot, model, session.statement_view(), terms,
                                                            grounding=not baseline), log=_LOG)


def _declared_values(model: Mapping) -> dict:
    """``{case-folded text: [grounding]}`` for every ``str`` value a current attribute of the catalog ``model``
    declares (see :func:`check_answerable`)."""
    out: dict = {}
    for type_name, entity in sorted(model["entities"].items()):
        if entity.get("retired"):
            continue
        for element in entity.get("attributes", ()):
            if element.get("retired"):
                continue
            for value in element.get("values", ()):
                if isinstance(value, str):
                    out.setdefault(value.casefold(), []).append(
                        {"kind": "value", "type_name": type_name, "name": element["name"], "value": value,
                         "values_enforced": _compose.values_enforced(model, element)})
    return out


def _answerable(snapshot, model: Mapping | None, said: Mapping | None, terms, *, grounding: bool = False) -> dict:
    """The answer of :func:`check_answerable` over the catalog ``model`` and what its statements say (``said``,
    :func:`~proto_db.semantic.statements.view`), or over the stored records (both ``None``); ``grounding`` adds the
    terms grounded in declared values."""
    vocabulary = _vocabulary(snapshot, model, None if said is None else said["hidden_labels"])
    values = _declared_values(model) if grounding and model is not None else None
    matches, unmatched, suggestions, grounded = {}, [], {}, {}
    for term in terms:
        wanted = term.strip().casefold()
        if values is not None and wanted in values:
            grounded[term] = values[wanted]
        found, near = [], []
        for candidate, texts in vocabulary:
            exact = next((via for via, text in texts if text.casefold() == wanted), None)
            if exact is not None:
                found.append({**candidate, "via": exact})
                continue
            partial = next((via for via, text in texts if wanted in text.casefold()), None)
            if partial is not None:
                near.append({**candidate, "via": partial})
        matches[term] = found
        if not found and term not in grounded:
            unmatched.append(term)
            suggestions[term] = near
    out = {"answerable": bool(terms) and not unmatched, "matches": matches, "unmatched": unmatched,
           "suggestions": suggestions}
    if values is not None:
        out["grounded"] = grounded
    confused = {}
    notes = {} if said is None else said["notes"]
    for candidate in (candidate for candidates in matches.values() for candidate in candidates):
        path = candidate["type_name"] if candidate["name"] is None else f"{candidate['type_name']}.{candidate['name']}"
        targets = notes.get(path, {}).get("not_to_confuse_with")
        if targets:
            confused[path] = list(targets)
    if confused:
        out["not_to_confuse_with"] = confused
    return out


# -- query ---------------------------------------------------------------------------------------------------

#: The query parts an origin refusal names (as the engine's evaluation failures name them).
_FROM_PART, _WHERE_PART, _AGGREGATE_PART = "the query's 'from'", "the query's 'where'", "the query's aggregate"
_GROUP_PART, _ORDER_PART = "the query's 'group_by'", "the query's 'order_by'"


def _origins(tree: Mapping) -> list:
    """The ``root`` and ``cell`` origins of the ``from``, ``where``, aggregate, ``group_by`` and ``order_by`` of ``tree``, in the order they
    appear (a ``via``'s origin, a bare root, an aggregate's ``over``), each once, as ``((kind, name), part)`` where
    ``part`` names the query part it first appears in.  Linear in the tree (a dict de-duplicates)."""
    found: dict = {}
    stack = [(tree.get("aggregate"), _AGGREGATE_PART), (tree.get("where"), _WHERE_PART), (tree["from"], _FROM_PART)]
    stack[:0] = [(term, _ORDER_PART) for term, _ in reversed(tree.get("order_by") or ()) if term != "aggregate"]
    stack[:0] = [(term, _GROUP_PART) for term in reversed(tree.get("group_by") or ())]
    while stack:
        node, part = stack.pop()
        if isinstance(node, list) and node and isinstance(node[0], str) and node[0] != "const":
            if node[0] in ("root", "cell") and len(node) > 1 and isinstance(node[1], str):
                found.setdefault((node[0], node[1]), part)
            else:
                stack.extend((child, part) for child in reversed(node[1:]))
    return list(found.items())


def _reserved_root(tree: Mapping):
    """The first reserved (``__``) root the ``from``, ``where`` or aggregate of ``tree`` names, else ``None``."""
    return next((name for (kind, name), _ in _origins(tree) if kind == "root" and name.startswith("__")), None)


def _check_origins(snapshot, tree: Mapping, version: str, view=None) -> None:
    """Refuse the first ``root`` or ``cell`` origin of ``tree`` that the version read does not list (spec section
    11, R283): R265 gives an absent origin no members, so a misspelled name would answer 0 rows.  Checked on the
    tree, before anything is evaluated, so the refusal depends neither on the data nor on the plan.  A listed name
    exists, also when it holds nil (an empty origin): one O(log n) lookup of the version's name table per origin,
    never a scan of its names.  The names came from the agent; no stored value is named."""
    for (kind, name), part in _origins(tree):
        present = snapshot.has_root_object(name) if kind == "root" else snapshot.has_mutable(name)
        if present and view is not None and (kind == "root" or not view.visible_cell(name)):
            present = False     # out of the caller's scope: the same refusal as an absent origin (D116)
        if not present:
            raise _refuse("query.unknown_origin", f"{part}: the {kind} {name!r} does not exist in {version}; an agent "
                                                  f"query refuses an absent origin instead of answering it as empty")


def _check_raw_origin(tree: Mapping, raw: bool) -> None:
    """Refuse an extent origin in raw mode: no catalog says which types are a type's subtypes, so no extent can be
    read there (fail closed); a raw query starts at a cell or a root.  A ``since`` is refused there too: a definition
    lives in the catalog, so raw mode has none to compare (D105)."""
    if raw and tree["from"][0] == "extent":
        raise _refuse("mode.not_available", "Raw mode has no semantic catalog, so no type extent: a query's 'from' "
                                            "starts at a cell or a root")
    if raw and "since" in tree:
        raise _refuse("mode.not_available", SINCE_WITHOUT_CATALOG)


def _screen(policy: _Withholding, tree) -> frozenset | None:
    """Refuse a ``from``, ``where``, ``aggregate``, ``group_by`` or ``order_by`` that reads an attribute ``policy`` withholds (see
    "Sensitivity"); return the types the members may have (``None``: any), for the default selection."""
    origin = tree["from"]
    if origin[0] == "extent":
        finding, types = None, policy.extent_types(origin[1])
    else:
        finding, types = (None, None) if origin[0] == "root" else policy.via_types(origin, None, frozenset())
    policy.refuse("'from'", finding)
    policy.refuse("'where'", None if tree.get("where") is None else policy.tree(tree["where"], types))
    aggregate = tree.get("aggregate")
    if aggregate is not None and aggregate[0] != "count":
        policy.refuse("aggregate", policy.tree(aggregate[1], types))
    for term in tree.get("group_by") or ():
        policy.refuse("'group_by'", policy.tree(term, types))
    for term, _ in tree.get("order_by") or ():
        if term != "aggregate":
            policy.refuse("'order_by'", policy.tree(term, types))
    if tree.get("of_type") in policy.entities:
        types = policy.subtypes(tree["of_type"])
    return types


#: The sensitivities from the least to the most strict.
_STRICTNESS = ("public", "internal", "personal", "secret")


class _Strictest:
    """The withholding of a query: the policy of the catalog of the version it reads, made stricter by the
    current version's (spec section 11, ruling I3).  Sensitivity is today's disclosure policy, not history: a
    later module that marks an attribute personal binds the reads of earlier versions too.  Every check is
    made against each policy and the strictest answer wins; the types (subtypes, candidates) are those of the
    version read."""

    def __init__(self, read: _Withholding, current: _Withholding | None = None):
        self.read = read
        self.policies = (read,) if current is None or current.model is None else (read, current)
        self.raw = read.raw
        self.entities = read.entities

    def subtypes(self, type_name: str) -> frozenset:
        return self.read.subtypes(type_name)

    def candidates(self, types) -> frozenset:
        return self.read.candidates(types)

    def screen(self, tree) -> frozenset | None:
        """:func:`_screen` against every policy; the member types of the version read."""
        types = _screen(self.read, tree)
        for policy in self.policies[1:]:
            _screen(policy, tree)
        return types

    def withheld(self, type_name: str, steps) -> bool:
        return any(policy.withheld(type_name, steps) for policy in self.policies)

    def rule_withheld(self, rule: str) -> bool:
        """Whether the rule reads a withheld attribute under the policy of the version read, or under the current
        one, which also withholds a rule it no longer holds only when it holds its type (a rule added since is not
        read); the type of ``Type.field.required`` is ``Type``."""
        head = rule.rpartition(".")[0]
        types = {head, head.rpartition(".")[0]}
        return self.read.rule_withheld(rule) or any(
            not types.isdisjoint(policy.entities) and policy.rule_withheld(rule) for policy in self.policies[1:])

    def check_member(self, holder, step: str, member) -> None:
        """Each policy's :meth:`_Withholding.check_member`: a member must have a type every policy assumed."""
        for policy in self.policies:
            policy.check_member(holder, step, member)

    def allowed(self, type_name: str) -> list:
        return [name for name in self.read.allowed(type_name)
                if not any(policy.withheld(type_name, [name]) for policy in self.policies[1:])]

    def term(self, term: dict) -> dict:
        """The term of the version read (:meth:`_Withholding.term`), with the strictest declared sensitivity
        and, when only a stricter policy withholds it, that policy's reason."""
        out = self.read.term(term)
        for policy in self.policies[1:]:
            stricter = policy.term(term)
            if _STRICTNESS.index(stricter["sensitivity"]) > _STRICTNESS.index(out["sensitivity"]):
                out["sensitivity"] = stricter["sensitivity"]
            if "withheld" not in out and "withheld" in stricter:
                out["withheld"], out["withheld_because"] = True, stricter["withheld_because"]
        return out


def _screened(db, tree: Mapping, operation: str, raw: bool, snapshot=None):
    """The preamble every query-shaped operation shares, so that none of them answers what the agent may not
    read: the shape check, the reserved roots (raw mode), the version read, the catalog policy (the stricter of the
    version read and the current one), ``of_type``, the screen for withheld attributes and the origins.
    ``(snapshot, run tree, session, policy, member types)``; a tree that touches a withheld attribute is refused
    here, the same way for every operation.  ``snapshot`` is the version a verified query was resolved in
    (:func:`_referenced`), which is then the version read: one call reads one version, end to end."""
    _check_shape(tree)
    _check_raw_origin(tree, raw)
    reserved = _reserved_root(tree) if raw else None
    if reserved is not None:
        raise _refuse("query.reserved_root", f"The root {reserved!r} is not available")
    if snapshot is None:
        snapshot = _snapshot(db, tree.get("as_of"))
    run = dict(tree)
    if "as_of" in tree:
        run["as_of"] = _version(snapshot)["ref"]
    session = None if raw else _semantic(snapshot)
    read = _Withholding(_stored_model(snapshot) if raw else _verified_catalog(session, operation), raw=raw)
    current = None if "as_of" not in tree else _Withholding(_stored_model(_snapshot(db)), raw=raw)
    policy = _Strictest(read, current)
    of_type = tree.get("of_type")
    if not raw and of_type is not None and of_type not in policy.entities:
        raise _refuse("model.unknown_type", f"The semantic catalog describes no type {of_type!r}")
    types = policy.screen(tree)
    _check_origins(snapshot, tree, "the version read (the one 'as_of' names)" if "as_of" in tree else
                   "the version read", None if session is None else session._scope_view(session._verified()))
    return snapshot, run, session, policy, types


def _referenced(db, tree: Mapping, raw: bool) -> tuple:
    """``(tree itself, None)``, or, for a reference ``{"verified": statement id, "parameters"?: {name: value},
    "as_of"?: ref}``, ``(the tree of that verified_query statement in force in the version read, (that version's
    snapshot, the statement))``: its parameters bound (:func:`~proto_db.semantic.statements.bind_parameters`: each
    declared one, no other, each value of its declared kind; Task 22f) and ``as_of`` kept.  The bound tree then goes
    through the same screening as one the agent wrote, on the same snapshot (:func:`_screened`): a statement is no
    way around it, and the answer never runs one version's statement over another version (review 22i I1)."""
    if not isinstance(tree, Mapping) or "verified" not in tree:
        return tree, None
    if raw:
        raise _refuse("mode.not_available", "Raw mode has no semantic catalog, so no verified queries")
    if not set(tree) <= {"verified", "parameters", "as_of", "since", "valid_at"}:
        raise _refuse("query.malformed", "A reference to a verified query is {'verified': statement id, "
                                         "'parameters'?: {name: value}, 'as_of'?: ref, 'since'?: version, 'valid_at'?: "
                                         "instant}; it takes nothing else")
    snapshot = _snapshot(db, tree.get("as_of"))
    session = _semantic(snapshot)
    _verified_catalog(session, "query")
    found = session.verified_query(tree["verified"]) if isinstance(tree["verified"], str) else None
    if found is None:
        raise _refuse("verified_query.unknown", f"{tree['verified']!r} is not a verified query in force in the "
                                                f"version read; describe and verified_queries give the ones that are")
    with _coding("verified_query.parameters"):
        bound = bind_parameters(found, tree.get("parameters"))
    [statement] = [item for item in session.statements(kind="verified_query", subject=found["subject"])
                   if item["id"] == tree["verified"]]
    return {**bound, **{key: tree[key] for key in ("as_of", "since", "valid_at") if key in tree}}, (snapshot, statement)


def _with_instant(db, tree, raw: bool):
    """``tree`` with its ``valid_at`` (D109) given as ISO 8601 text converted to the kind of the periods the query
    reads, as the catalog of the version it reads declares them: a ``date`` (``"2026-06-01"``) or a ``datetime``
    (``"2026-06-01T10:00:00"``; a date alone is its midnight).  A query that reads no type with a period (and raw
    mode, which the engine then refuses) takes the kind the text spells.  A text that is not an instant of that kind,
    or a query that reads periods of both kinds, is ``ProtoValidationError``.  Any other tree is returned as it is."""
    if not isinstance(tree, Mapping) or not isinstance(tree.get("valid_at"), str):
        return tree
    text = tree["valid_at"]
    kinds: set = set()
    if not raw:
        probe = {key: value for key, value in tree.items() if key != "valid_at"}
        _check_shape(probe)
        session = _semantic(_snapshot(db, tree.get("as_of")))
        model = _verified_catalog(session, "query")
        kinds = {model["entities"][type_name]["validity"]["kind"]
                 for type_name in session._operations().period_types(probe)}
    if len(kinds) > 1:
        raise _refuse("argument.instant_invalid", "A query's 'valid_at' is one instant, and this query reads periods "
                                                  "of dates and of datetimes: query the types of each kind apart")
    kind = kinds.pop() if kinds else ("date" if len(text) == 10 else "datetime")
    try:
        instant = datetime.date.fromisoformat(text) if kind == "date" else datetime.datetime.fromisoformat(text)
    except ValueError:
        example = "'2026-06-01'" if kind == "date" else "'2026-06-01T10:00:00'"
        raise _refuse("argument.instant_invalid", f"A query's 'valid_at' is the instant it reads the world at, and "
                                                  f"the periods it reads are of {kind}s: give it as ISO 8601 text such "
                                                  f"as {example}, not {text!r}") from None
    return {**tree, "valid_at": instant}


def _diagnosed(session, tree: Mapping, policy: _Strictest) -> list:
    """The diagnostics of ``tree`` (see :func:`check_query`), probing under the query's own withholding rules,
    without any that names an element ``policy`` withholds: a diagnostic never describes what a query could
    not read."""
    with checking_reached(policy.check_member), agent_rules():
        found = scrubbed("the query's diagnostics", diagnose, session, tree, log=_LOG)
    return [d for d in found if not policy.withheld(*_element_of(d))]


def _element_of(diagnostic: dict) -> tuple:
    """``(type name, [attribute name])`` of a diagnostic's ``"Type.name"`` element."""
    type_name, _, name = diagnostic["element"].rpartition(".")
    return type_name, [name]


@_boundary("check_query")
def check_query(db, tree: Mapping, *, raw: bool = False) -> dict:
    """``{"ok", "diagnostics", "version"}`` for the query ``tree``, on the version it reads, without running it:
    the findings of :func:`~proto_db.semantic.diagnostics.diagnose` (a code, a severity, the path in the tree, the
    catalog element with what the catalog says of it, and a repair).  ``ok`` is false when one of them is an
    error; warnings leave it true.  It screens the tree exactly as :func:`query` does, before anything is
    probed: a tree that reads a withheld attribute, or names an origin the version lacks, is refused the same way,
    so a diagnostic is never an oracle on what ``query`` withholds.  A tree that is not a query is
    ``ProtoValidationError``, as for :func:`query`, and so is one that names what the catalog does not declare
    (a step of its ``from`` path, an attribute or a role a term reads) when no diagnostic is an error.  Raw mode has no catalog to check against: it answers ok,
    with no diagnostics."""
    tree, reference = _referenced(db, tree, raw)
    tree = _with_instant(db, tree, raw)
    _check_shape(tree)
    _check_raw_origin(tree, raw)
    if raw:
        return {"ok": True, "diagnostics": []}
    _, run, session, policy, _ = _screened(db, tree, "check_query", raw, reference and reference[0])
    found = _diagnosed(session, run, policy)
    if not any(d["severity"] == "error" for d in found):
        # What query refuses before reading (an undeclared step or term) is refused here too.  An error finding
        # comes first: its repair (a role followed in the wrong direction) says more than "not declared".
        session.check_declared(run)
    return {"ok": not any(d["severity"] == "error" for d in found), "diagnostics": to_json(found),
            "version": to_json(session.version())}


@_boundary("query")
def query(db, tree: Mapping, *, raw: bool = False, checked: bool = False, baseline: bool = False) -> dict:
    """Run the query ``tree`` (spec section 11) and answer ``{"rows", "explain", "version", "query",
    "terms"}`` as JSON-ready data (see the module docstring: rows, sensitivity, raw mode).  ``tree["as_of"]``
    is the ``ref`` of a version an earlier answer gave; without it the current version is read.  What is
    withheld is decided by the current catalog as well as by the catalog of the version read (the stricter
    wins), so a later tightening of a sensitivity binds every version.  With ``checked`` (catalog mode only;
    :func:`check_query` says what it checks) a query whose diagnostics hold an error is not run: the answer is
    ``{"ok": False, "diagnostics", "version"}`` without ``rows``; the warnings of a query that runs come as
    ``"diagnostics"`` beside its rows.  Without ``checked``, ``"diagnostics"`` (absent when empty) carries the warnings
    of the check every query runs and the ``mixed_units`` findings of an aggregate over a unit, as
    :func:`check_query` gives them (D102), never a refusal; the baseline and raw mode carry none.  ``tree["since"]``
    (a version ``ref`` or number, catalog mode only) adds the ``definition_changed`` caveats of the session's query
    (D105), screened by :func:`_definition_screen`.

    Every answer with rows says how it was produced, ``"trust"`` (Task 22i, D96), computed here and never taken from
    the caller (a tree has no such key): ``{"basis": "verified", "verified_query": id, "verified_by": attribution,
    "verified_in": {"number"}}`` when the tree is a verified query run by reference (the statement in force in the
    version read, which is the version its tree is resolved, screened and run in, and the attribution and version
    number of the commit that accepted it, read from its record; ``verified_by`` ``None`` when that commit declared
    none); else ``{"basis": "checked"}`` when ``checked`` ran the diagnostics on this tree in this
    call and none is an error (warnings may come beside the rows); else ``{"basis": "unchecked"}``.  The experiment's
    baseline (``baseline``) answers without it."""
    tree, reference = _referenced(db, tree, raw)
    tree = _with_instant(db, tree, raw)
    snapshot, run, session, policy, types = _screened(db, tree, "query", raw, reference and reference[0])
    found = _diagnosed(session, run, policy) if checked and not raw else []
    if any(d["severity"] == "error" for d in found):
        return {"ok": False, "diagnostics": to_json(found), "version": to_json(session.version())}
    warnings = [] if raw else _refuse_before_reading(session, run, policy)
    aggregate, select = tree.get("aggregate"), tree.get("select")
    default = select is None and aggregate is None
    chosen: dict = {}

    def selection(type_name):
        """The paths a row of ``type_name`` evaluates: the withheld ones are left out before evaluation."""
        found = chosen.get(type_name)
        if found is None:
            if default:
                found = policy.allowed(type_name)
            else:
                found = [path for path in select if not policy.withheld(type_name, path.split("."))]
            chosen[type_name] = found
        return found
    if default and not raw:
        run["select"] = sorted({name for type_name in policy.candidates(types) for name in policy.allowed(type_name)})
    use = None if aggregate is not None or (default and raw) else selection

    units: list = []

    def answered() -> dict:
        answer = query_stored(snapshot, run, with_members=True, selection=use) if raw else \
            session._query(run, members=True, selection=use, units=not checked and not baseline)
        units.extend(d for d in answer.get("diagnostics", ())
                     if d["code"] == "mixed_units" and not policy.withheld(*_element_of(d)))
        return _answer(answer, tree, policy, raw, None if raw else _definition_screen(db, session, policy))
    with checking_reached(policy.check_member), agent_rules():
        answer = scrubbed("the query", answered, log=_LOG)
    if not raw:
        # A figure a scoped caller computed over its slice says so, whether or not anything was hidden (D151).
        marked = _slice_caveat(policy.read, session._scope_view(session._verified()), run, types)
        if marked is not None:
            answer["caveats"] = [*answer.get("caveats", ()), marked]
    warnings += units
    if found or (warnings and not baseline):
        # checked: every diagnostic (the warnings among them); else the warnings of the check every query runs, so a
        # comparison with an undeclared value never answers a silent 0 (Task 22k), and the unit findings the session's
        # query carries, so a sum across currencies is never a silent number (D102).  The baseline answers as it did.
        answer["diagnostics"] = to_json(found or warnings)
    if not baseline:
        answer["trust"] = _trust(db, reference, checked and not raw)
    return answer


def _trust(db, reference, checked: bool) -> dict:
    """The trust of an answer (see :func:`query`): ``reference`` is ``(snapshot, statement)`` of the verified query
    the tree referenced, resolved in force in the very version the answer read (``None``: the caller's own tree), and
    ``checked`` whether this call ran the diagnostics and found no error.  Read from the statement's record: no
    walk of the commits (D96)."""
    if reference is None:
        return {"basis": "checked" if checked else "unchecked"}
    snapshot, item = reference
    return {"basis": "verified", "verified_query": item["id"],
            "verified_by": _attributions(db, snapshot, [item])[item["id"]],
            "verified_in": {"number": item["transaction"]}}


def _refuse_before_reading(session, tree: Mapping, policy: _Strictest) -> list:
    """Refuse, before anything is read, a query that applies an operator to declared kinds it cannot take or compares
    a field with a value outside its enforced values where the filter can then never match
    (:func:`~proto_db.semantic.diagnostics.refuse_before_reading`, the refusal of every query over the catalog), here
    outside the evaluation's scrub; return its warnings (a value outside the declared values that still depends on the
    data).  A finding about an element ``policy`` withholds is not used (the screen refused such
    a tree before)."""
    return refuse_before_reading(session, tree, keep=lambda found: not policy.withheld(*_element_of(found)))


def _answer(answer: dict, tree: Mapping, policy: _Strictest, raw: bool, definitions=None) -> dict:
    """The engine's ``answer`` to ``tree`` as the agent receives it (see the module docstring, "Rows");
    ``definitions`` screens its ``definition_changed`` caveats (:func:`_definition_screen`)."""
    aggregate = tree.get("aggregate")
    default = tree.get("select") is None and aggregate is None
    if aggregate is not None:
        rows = to_json(answer["rows"])
    else:
        rows = []
        for values, version in zip(answer["rows"], answer["members"]):
            record = version.record
            type_name = _stored_type(record)
            if default and raw:             # the record's stored attributes: read, never evaluated
                values = {name: value for name, value in _own(record).items()
                          if not policy.withheld(type_name, [name])}
            rows.append({"entity": None if version.entity is None else {"cell": version.entity.name},
                         "type_name": type_name,
                         "values": {name: _value(value, policy) for name, value in values.items()}})
    terms = [policy.term(term) for term in answer["terms"]]
    out = {"rows": rows, "explain": to_json(answer["explain"]), "version": to_json(answer["version"]),
           "query": to_json(dict(tree)), "terms": to_json(terms)}
    caveats = _caveats(answer.get("caveats", ()), policy, definitions)
    return {**out, "caveats": caveats} if caveats else out


#: What the caveat ``computed_in_slice`` (D151) tells the agent, in every answer that carries it.
SLICE_NOTE = ("A figure over the records you may read, not over the whole database: a 0 or a low figure says "
              "nothing about records outside your slice, and is not a fact about everyone's.")


def _slice_types(policy: "_Withholding", view, tree: Mapping, members) -> list:
    """The types the figures of the answer to ``tree`` (whose members are of ``members``, ``None`` when not known) range
    over and whose records the caller of ``view`` may not all read (:meth:`~proto_db.semantic.scopes.ScopeView.partial`):
    the members of an aggregate, the members of every aggregate and ``via`` in its terms, in the selected paths and in
    the groups, the computed attributes and maintained aggregates they read (followed into their expressions), and a
    selected path that ends at a ``many`` end.  Static: it reads the tree, the catalog and the principal, never the data,
    so whether an answer carries the mark says nothing of what is hidden (D151)."""
    found: set = set()
    elements = policy.elements

    def path(types, steps, seen):
        for index, step in enumerate(steps):
            if not isinstance(step, str):
                return None
            following, known = set(), types is not None
            for type_name in policy.candidates(types) if types is not None else ():
                element = elements.get(type_name, {}).get(step)
                if element is None:
                    continue
                key = (type_name, element["name"])
                if element.get("kind") in ("computed", "computed_stored") and "expression" in element \
                        and key not in seen:
                    walk(element["expression"]["ast"], frozenset({type_name}), seen | {key})
                target = element.get("target")
                if target in policy.entities:
                    targets = policy.subtypes(target)
                    following |= targets
                    if index == len(steps) - 1 and element.get("cardinality") not in ("one", "0..1"):
                        found.update(targets)        # a selected many end: its members (and their number)
                else:
                    known = False
            types = frozenset(following) if known else None
        return types

    def via(node, types, seen):
        if not isinstance(node, list) or not node:
            return None
        if node[0] == "root":
            return None
        start, roles = node[1], node[2:]
        start_types = types if start[0] == "self" else policy.cell_type(start[1]) if start[0] == "cell" else None
        return path(start_types, roles, seen)

    def walk(node, types, seen):
        if not isinstance(node, list) or not node or not isinstance(node[0], str):
            return
        op = node[0]
        if op == "const":
            return
        if op == "attr":
            path(types, node[1:], seen)
        elif op in AGGREGATES and len(node) > 1:
            over = node[1]
            members_of = path(types, [over], seen) if isinstance(over, str) else via(over, types, seen)
            found.update(members_of or ())
            for operand in node[2:]:
                walk(operand, members_of, seen)
        elif op in ("via", "root"):
            found.update(via(node, types, seen) or ())
        else:
            for child in node[1:]:
                walk(child, types, seen)

    aggregate = tree.get("aggregate")
    if aggregate is not None:
        found.update(members or ())
        for operand in aggregate[1:]:
            walk(operand, members, frozenset())
    for name in tree.get("select") or ():
        if isinstance(name, str):
            walk(["attr", *name.split(".")], members, frozenset())
    for term in tree.get("group_by") or ():
        walk(term, members, frozenset())
    return sorted(name for name in found if not _scopes.is_system_type(name) and view.partial(name))


def _slice_caveat(policy: "_Withholding", view, tree: Mapping, members) -> dict | None:
    """The caveat ``computed_in_slice`` (D151) of an answer to ``tree`` for the caller of ``view`` (``None``: an
    unscoped caller, or no figure over a type it may not read in full): ``{"kind", "types", "note"}``."""
    if view is None:
        return None
    types = _slice_types(policy, view, tree, members)
    return {"kind": "computed_in_slice", "types": types, "note": SLICE_NOTE} if types else None


#: The caveat kinds without a rule that :func:`_caveats` knows to pass (D83; a read of every period, D109; a lineage
#: hop read at the current date, D131); any other
#: is dropped (fail closed).
_RULELESS_CAVEATS = frozenset({"skipped_unknown", "valid_time_unrestricted", "valid_time_now"})


def _caveats(found, policy: "_Strictest", definitions=None) -> list:
    """The caveats of an answer an agent may read, screened on their content (fail closed).  A caveat that names a
    rule is kept only when the rule reads no withheld attribute: its report (the violators, the counts) would
    otherwise say something about the value of an attribute the agent may not read; the rule's name and level say
    nothing of a value, but a caveat the agent could not have been given for the attributes it may read is no
    caveat of its.  A ``definition_changed`` caveat (D105) is what ``definitions`` (:func:`_definition_screen`) makes
    of it, dropped without one.  A caveat without a rule is kept only when its kind is in :data:`_RULELESS_CAVEATS`;
    any other is dropped.  A ``skipped_unknown`` caveat (D83) names a term of the agent's own tree by its path, and the
    count of the ``UNKNOWN`` values that term gave: :func:`_screened` refused the tree before it ran if any term of it
    (the aggregates' terms and ``where`` included, at any depth) reads a withheld attribute, so the count is over
    values the agent may read."""
    out = []
    for caveat in found:
        if "rule" in caveat:
            keep = None if policy.rule_withheld(caveat["rule"]) else caveat
        elif caveat.get("kind") == "definition_changed":
            keep = None if definitions is None else definitions(caveat)
        else:
            keep = caveat if caveat.get("kind") in _RULELESS_CAVEATS else None
        if keep is not None:
            out.append(to_json(keep))
    return out


def _definition_screen(db, session, policy: "_Strictest"):
    """The screen of the ``definition_changed`` caveats (D105) of one agent answer: a function from a caveat to the
    caveat the agent receives, or ``None`` (dropped).  Fail closed, as rule caveats and notes are screened:

    * the caveat is dropped when its element is withheld (personal or secret, or a computed element that reads such an
      attribute, at any depth, or one computed in Python only) under the policy of the version read or the current
      one (:class:`_Strictest`); when it was declared personal or secret in the catalog at ``since`` (opened only when
      such a caveat is found); and when the catalog of the version read no longer has it and the catalog at ``since``
      does not describe it or withholds it: an element the agent cannot read is never named.  An element the agent
      reads today whose earlier expression read a withheld attribute keeps its caveat: the caveat names the element
      and the aspects that changed, never an expression or a value, and ``history`` already tells the agent that the
      element changed;
    * each statement keeps what ``history`` would show the agent of it (:func:`_redaction`, judged by today's policy,
      as ``history`` judges): a statement whose subject or value reads a withheld attribute loses its ``reason`` and
      carries ``"redacted"`` instead.  The attribution is what ``history`` gives too."""
    since_policies: dict = {}
    redactions: dict = {}
    state: dict = {}

    def since_policy(ref):
        found = since_policies.get(ref)
        if found is None:
            snapshot = db.snapshot_at(ref)
            model = _stored_model(snapshot)
            found = since_policies[ref] = _Withholding(model)
        return found

    def statement_redaction(statement_id):
        if "items" not in state:
            statements = session.statements()
            concepts: dict = {}
            for item in statements:
                if item["kind"] == "defined_concept" and item["value"] is not None:
                    concepts.setdefault(item["subject"], []).append(item["value"])
            state["items"] = {item["id"]: item for item in statements}
            state["concepts"] = concepts
        if statement_id not in redactions:
            item = state["items"].get(statement_id)
            redactions[statement_id] = {"not_judged": True} if item is None else \
                _redaction(policy.policies[-1], item, state["concepts"])
        return redactions[statement_id]

    def screen(caveat):
        type_name, _, name = caveat["element"].rpartition(".")
        if any(policy_.withheld(type_name, [name]) for policy_ in policy.policies):
            return None
        then = since_policy(caveat["since"]["ref"])
        current = policy.read.elements.get(type_name, {}).get(name)
        if current is not None:
            # The element at 'since', by its name or by a name a rename left since (its aliases today).
            earlier = then.elements.get(type_name, {})
            before = next((earlier[n] for n in (name, *current.get("aliases", ())) if n in earlier), None)
            if before is not None and before.get("sensitivity") in WITHHELD:
                return None     # declared personal or secret at 'since': never named
        elif name not in then.elements.get(type_name, {}) or then.withheld(type_name, [name]):
            return None         # gone from the version read: judged by the catalog at 'since' alone, fail closed
        statements = []
        for statement in caveat["statements"]:
            redaction = statement_redaction(statement["id"])
            if redaction is None:
                statements.append(dict(statement))
            else:
                statements.append({key: value for key, value in statement.items() if key != "reason"}
                                  | {"redacted": redaction})
        return {**caveat, "statements": statements}
    return screen
