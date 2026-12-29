"""Intents applied as a principal: what a role opens, whose rights the body runs with, the requests a person decides
and the idempotency keys (agent-ready work, step 2, W4 and M7b; decisions D138 to D141 and D149).

What may be applied, and by whom
    An intent declares ``agent`` (:data:`~proto_db.semantic.descriptors.AGENT_MODES`; D138): ``never`` (the default),
    ``propose`` or ``allowed``.  A role (``proto.Role``) lists the intents a principal holding it may apply, each as
    ``Type.intent`` with the subtypes of ``Type`` (D139).  A session opened with a principal
    (``semantic(tr, principal=...)``) applies an intent (:meth:`~proto_db.semantic.session.SemanticSession.invoke`)
    when, in this order (:func:`check_grant`, :func:`check_arguments`, then the ``requires``):

    1. the target is a record the principal reads (the scope rule of D116);
    2. its type declares the intent;
    3. a role of the principal opens the intent on the target's type;
    4. for a principal of kind ``agent`` (and for every caller of the agent interface), the intent's ``agent`` mode
       is ``allowed`` (``never``: reserved to people; ``propose``: an agent records a request instead);
    5. every entity the arguments name is one the principal reads;
    6. the intent's ``requires`` holds on the target, read in the principal's slice (as ``intents`` reports it).

    A target that does not exist, one out of the principal's scope and an intent its roles do not open are refused
    alike (``intent.unavailable``, one message), so a refusal never says whether a record of another slice exists.

    The intent then runs (D149, amending D139).  An intent declares whose rights its body runs with, ``runs_as``
    (:data:`~proto_db.semantic.descriptors.RUNS_AS`; :func:`runs_as`):

    - ``caller`` (the default): every read the body makes is the principal's.  ``intent_context().get`` reads a record
      out of the slice as absent, the versions it gives navigate and evaluate in the slice, and a maintained aggregate
      read on the receiver is computed in the slice (the stored figure counts every slice), so the body can neither read
      a record the caller does not read nor copy what such a record holds into one it does.  The receiver's stored
      references are cell handles, as stored: a handle names a record and reads nothing of it.
    - ``definer``: the body reads every record, as the module that declares it would (D139 before this amendment),
      like a stored procedure with its definer's rights; an explicit escalation, catalogued and listed by the impact
      report as a widening.

    In both, what the body writes is written as the module wrote it, and every check of a write (the propagation of
    maintained aggregates, the ``requires`` again, cardinality, keys, enforced invariants) reads all the data, so no
    guarantee depends on who applies the intent; a rule over records the caller does not read may therefore refuse
    it.  What reaches the caller stays in its slice: a refusal raised while the intent runs is told by its code, rule,
    field and hint, never by the values it read; the target's new version is read in the slice.  Every other write of a
    scoped session stays refused (``scope.read_only``, D116).

Requests (D140)
    For an intent declared ``propose``, an agent records a :data:`REQUEST_TYPE` (:func:`record_request`): the target,
    the intent, the arguments, the requesting principal, its declared attribution and the idempotency key.  A person
    (a principal of kind ``person``) accepts it (:func:`accept_request`): the intent is applied with those arguments
    through the person's own scoped session, so under the person's roles, scope and authenticated attribution, and its
    ``requires`` is checked again, since the world may have changed.  Or the person refuses it, with a reason
    (:func:`refuse_request`).  Either is a :data:`DECISION_TYPE` record of its own, in a cell named by the request, so a
    request is decided once and never rewritten (P1).  :func:`requests` lists them.

Idempotency keys (D141)
    An application with an idempotency key records a :data:`KEY_TYPE` in the cell :func:`key_cell` names, a digest of
    the principal and the key, in the commit that applies the intent: two concurrent applications with one key create
    the same cell, so one commit conflicts (an ordinary precondition: no lock, no timeout), its retry reads the key and
    answers the first answer.  A key reused for another call (another target, intent or arguments) is refused
    (``intent.idempotency_mismatch``).  The key is data: it survives a restart, replicates like any cell and is kept
    forever.  A dry run (D136) reads a used key and answers its first answer, and records none.
"""
from __future__ import annotations

import datetime
import hashlib
import json
from collections.abc import Mapping
from decimal import Decimal

from ..errors import ProtoValidationError
from ..refusals import REFUSAL_ATTRIBUTE, refused
from ..values import MISSING, MutableObject
from .descriptors import AGENT_MODES

__all__ = ["KEY_TYPE", "REQUEST_TYPE", "DECISION_TYPE", "mode", "runs_as", "intent_name", "check_grant", "check_arguments",
           "unavailable", "invoke_as", "act", "applicability", "check_key", "key_cell", "decision_cell", "call_digest", "read_key", "record_key",
           "record_request", "requests", "request_of", "accept_request", "refuse_request"]

KEY_TYPE, REQUEST_TYPE, DECISION_TYPE = "proto.IdempotencyKey", "proto.IntentRequest", "proto.IntentDecision"


def _refuse(code: str, message: str, **marks) -> ProtoValidationError:
    """A refusal whose message names only what the caller gave and the model: marked plain, so the agent boundary's
    scrub reports it as it is (:func:`~proto_db.semantic.entities.scrubbed`)."""
    error = refused(ProtoValidationError(message), code, **marks)
    error.semantic_plain = True
    return error


def mode(element: Mapping) -> str:
    """The ``agent`` mode of the composed intent ``element`` (``never`` when it states none; D138)."""
    found = element.get("agent", "never")
    return found if found in AGENT_MODES else "never"


def runs_as(element: Mapping) -> str:
    """Whose rights the composed intent ``element`` runs with (D149): ``definer`` when it states it, else ``caller``."""
    return "definer" if element.get("runs_as") == "definer" else "caller"


def intent_name(type_name: str, name: str) -> str:
    """The name of the intent ``name`` of ``type_name`` as a role lists it and a request records it."""
    return f"{type_name}.{name}"


def unavailable(intent: str, cell) -> ProtoValidationError:
    """The one refusal of a target that does not exist, of one out of the caller's scope and of an intent the caller's
    roles do not open (D139): the same code and the same message, naming only what the caller gave."""
    return _refuse("intent.unavailable",
                   f"No intent {intent!r} is open to this caller on the entity {cell!r}: the entity does not exist, "
                   f"this caller does not read it, or its roles do not open the intent", field="entity")


def _reserved(type_name: str, name: str) -> ProtoValidationError:
    return _refuse("intent.reserved_to_people", f"The intent {intent_name(type_name, name)!r} is applied by people "
                                                f"only: an agent never applies it nor requests it", field="intent")


def check_grant(session, handle: MutableObject, name: str, *, as_agent: bool | None = None) -> tuple:
    """``(record, type name, composed intent)`` of the intent ``name`` on the entity ``handle``, as the scoped
    ``session``'s principal may apply it, in the order of the module docstring; refused otherwise.  ``as_agent``:
    whether the caller is held to the intent's ``agent`` mode (``None``: when the principal's kind is ``agent``).  A
    ``propose`` intent is refused here (``intent.propose_only``): an agent requests it (:func:`record_request`)."""
    ops = session._operations()
    view = ops.scope
    record = session._source.get_mutable(handle.name)
    if record is None or view is None or not view.visible(record):
        raise unavailable(name, handle.name)
    type_name = getattr(type(record), "__type_name__", None)
    if not ops.schema.has(type_name):
        raise unavailable(name, handle.name)
    element = ops.schema.intent(type_name, name)
    if element is None:
        raise _refuse("intent.unknown", f"The type {type_name!r} declares no intent {name!r}", field="intent")
    if not view.granted(type_name, name):
        raise unavailable(name, handle.name)
    if as_agent is None:
        as_agent = session.principal.kind == "agent"
    if as_agent:
        found = mode(element)
        if found == "never":
            raise _reserved(type_name, name)
        if found == "propose":
            raise _refuse("intent.propose_only",
                          f"The intent {intent_name(type_name, name)!r} is applied by a person: an agent requests it, "
                          f"and a person accepts the request", field="intent")
    return record, type_name, element


def _cells(value, out: list) -> list:
    """The cell handles ``value`` (an argument) names, at any depth."""
    if isinstance(value, MutableObject):
        out.append(value)
    elif isinstance(value, Mapping):
        for item in value.values():
            _cells(item, out)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            _cells(item, out)
    return out


def check_arguments(session, name: str, element: Mapping, handle: MutableObject, arguments: Mapping) -> None:
    """Refuse arguments that name a parameter the intent does not declare (``intent.arguments``), and arguments that
    name an entity the scoped ``session`` does not read (``intent.unavailable``, as a missing one)."""
    declared = [parameter for parameter, _ in element.get("parameters", ())]
    unknown = sorted(str(key) for key in arguments if key not in declared)
    if unknown:
        raise _refuse("intent.arguments", f"The intent {name!r} takes the parameters {declared}; {unknown} "
                                          f"{'is' if len(unknown) == 1 else 'are'} not one of them", field=unknown[0])
    view = session._operations().scope
    for cell in _cells(dict(arguments), []):
        if not view.visible_cell(cell.name):
            raise unavailable(name, handle.name)


def _check_requires(session, handle: MutableObject, type_name: str, element: Mapping) -> None:
    """The intent's ``requires`` on the target's current version, read in the scoped ``session``'s slice: refused
    (``rule.requires``, with the values it read, all inside the slice) as :meth:`intents` reports it."""
    ops = session._operations()
    record, _ = ops.record(handle, f"The intent {element['name']!r} of {handle.name!r}")
    ops._check_requires(handle, record, type_name, element)


def _contained(error: BaseException, session, intent: str) -> BaseException:
    """``error``, raised while the intent ``intent`` ran (its checks reading every record), as the scoped ``session``'s
    caller is told it: its code, rule, field and hint (model text, D113), its entity when the caller reads it, never the
    values it read nor the message built from them (they may come from records out of the caller's slice)."""
    marked = getattr(error, REFUSAL_ATTRIBUTE, None) or {}
    entity = marked.get("entity")
    name = entity.name if isinstance(entity, MutableObject) else entity if isinstance(entity, str) else None
    view = session._operations().scope
    shown = MutableObject(name) if name is not None and view is not None and view.visible_cell(name) else None
    rule = marked.get("rule")
    contained = type(error)(f"The intent {intent!r} was refused while it ran"
                            f"{f' by the rule {rule!r}' if rule else ''}; what it read is not shown to this caller")
    refused(contained, marked.get("code") or "validation.refused", field=marked.get("field"), rule=rule,
            hint=marked.get("hint"), entity=shown)
    contained.semantic_plain = True
    return contained


def _run(session, handle: MutableObject, name: str, arguments: Mapping, element: Mapping):
    """Run the authorized intent ``name`` (the composed intent ``element``) on ``handle`` (D139, D149): its body in
    the scoped ``session``'s slice when it runs as its caller (the default), with every record in view when it runs as
    its definer; either way its writes, the propagation of maintained aggregates and every structural check
    (``requires``, cardinality, keys, enforced invariants) read all the data, so a guarantee never depends on who
    applies the intent.  A refusal it raises is :func:`_contained`; any other failure (a conflict, a storage failure)
    propagates unchanged."""
    from . import semantic
    from .entities import Version, is_evaluation_failure
    whole = semantic(session._source, valid_at=session.valid_at)
    caller = None if runs_as(element) == "definer" else session._operations()
    try:
        result = whole._operations().invoke(handle, name, arguments, caller=caller)
    except Exception as error:     # noqa: BLE001 -- only a refusal is contained
        if not is_evaluation_failure(error):
            raise
        raise _contained(error, session, name) from None
    if isinstance(result, Version) and result.entity is not None and result.entity.name == handle.name:
        return session.get(handle)          # the target's new version, read in the caller's slice
    return result


def invoke_as(session, target, name: str, arguments: Mapping, *, as_agent: bool | None = None):
    """Apply the intent ``name`` to ``target`` with ``arguments`` through the scoped ``session`` (D139): the checks of
    :func:`check_grant` and :func:`check_arguments`, its ``requires`` in the caller's slice, then the intent itself
    (:func:`_run`).  Returns what the intent returned (the target's new version, when it returned one, read in the
    caller's slice)."""
    if not isinstance(name, str) or not name:
        raise _refuse("argument.invalid", f"An intent is named by a non-empty str, not {name!r}", field="intent")
    session._writable()                 # a session over a snapshot writes nothing: refused before anything is checked
    handle = session._operations().handle(target, f"invoke({name!r})")
    _, type_name, element = check_grant(session, handle, name, as_agent=as_agent)
    check_arguments(session, name, element, handle, arguments)
    _check_requires(session, handle, type_name, element)
    return _run(session, handle, name, arguments, element)


def act(session, target, name: str, arguments: Mapping, *, attribution=None, idempotency_key: str | None = None):
    """Apply, or request, the intent ``name`` on ``target`` as an agent, through the scoped ``session`` over a
    transaction: what the agent interface's ``apply_intent`` does (D139, D140).  The checks of :func:`check_grant`
    (the intent's mode decides: ``never`` is refused, ``propose`` records a request, ``allowed`` applies), of
    :func:`check_arguments` and of its ``requires`` in the caller's slice, all before anything runs or is recorded.
    Returns ``("applied", the intent's result)`` or ``("requested", the request's handle)``."""
    if not isinstance(name, str) or not name:
        raise _refuse("argument.invalid", f"An intent is named by a non-empty str, not {name!r}", field="intent")
    session._writable()
    handle = session._operations().handle(target, f"invoke({name!r})")
    _, type_name, element = check_grant(session, handle, name, as_agent=False)
    found = mode(element)
    if found == "never":
        raise _reserved(type_name, name)
    check_arguments(session, name, element, handle, arguments)
    _check_requires(session, handle, type_name, element)
    if found == "propose":              # a request that could not apply now is not made
        return "requested", record_request(session._source, session.principal.handle.name, target=handle.name,
                                           intent=intent_name(type_name, name), arguments=arguments,
                                           attribution=attribution, idempotency_key=idempotency_key)
    return "applied", _run(session, handle, name, arguments, element)


def applicability(session, handle: MutableObject, *, as_agent: bool = True) -> tuple:
    """``(type name, [(composed intent, error or None)])`` for every intent of the type of the entity ``handle``, as
    the scoped ``session``'s principal would meet it (D139): ``None`` when applying it (or, for an intent declared
    ``propose``, requesting it) would not be refused before it runs, else the refusal it would meet (the grant, the
    mode, then the ``requires`` on the current record).  A target the principal does not read is refused at once, as
    :func:`unavailable` refuses it."""
    ops = session._operations()
    view = ops.scope
    record = session._source.get_mutable(handle.name)
    if record is None or view is None or not view.visible(record) \
            or not ops.schema.has(getattr(type(record), "__type_name__", None)):
        raise _refuse("intent.unavailable",
                      f"No intent is open to this caller on the entity {handle.name!r}: the entity does not exist, or "
                      f"this caller does not read it", field="entity")
    type_name = type(record).__type_name__
    entity = ops.schema.model["entities"][type_name]
    out = []
    for element in entity.get("intents", ()):
        name = element["name"]
        try:
            check_grant(session, handle, name, as_agent=False)
            if as_agent and mode(element) == "never":
                raise _reserved(type_name, name)
            _check_requires(session, handle, type_name, element)
        except ProtoValidationError as error:
            out.append((element, error))
        else:
            out.append((element, None))
    return type_name, out


# -- canonical forms -------------------------------------------------------------------------------------------------

def _canonical(value):
    """``value`` as JSON-ready data with one spelling per value (the call's digest)."""
    if isinstance(value, MutableObject):
        return {"cell": value.name}
    if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
        return value
    if isinstance(value, float):
        return {"float": repr(value)}
    if isinstance(value, Decimal):
        return {"decimal": str(value)}
    if isinstance(value, datetime.datetime):
        return {"datetime": value.isoformat()}
    if isinstance(value, datetime.date):
        return {"date": value.isoformat()}
    if isinstance(value, datetime.time):
        return {"time": value.isoformat()}
    if isinstance(value, bytes):
        return {"bytes": value.hex()}
    if isinstance(value, Mapping):
        return {"map": sorted([str(key), _canonical(item)] for key, item in value.items())}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return {"repr": f"{type(value).__name__}:{value!r}"}


def call_digest(target: str, intent: str, arguments: Mapping) -> str:
    """The SHA-256 (hexadecimal) of a call: its target's cell, its intent and its arguments."""
    text = json.dumps([target, intent, _canonical(dict(arguments))], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _named(type_name: str, *parts: str) -> str:
    digest = hashlib.sha256("\0".join(parts).encode("utf-8")).hexdigest()[:32]
    return f"{type_name}#{digest}"


def key_cell(principal: str, key: str) -> str:
    """The cell of the idempotency key ``key`` of the principal in the cell ``principal``: ``proto.IdempotencyKey#``
    and the first 32 hexadecimal digits of the SHA-256 of both, so the key is unique on (principal, key) by its
    name (D141)."""
    return _named(KEY_TYPE, principal, key)


def decision_cell(request: str) -> str:
    """The cell of the decision of the request in the cell ``request`` (D140): one per request."""
    return _named(DECISION_TYPE, request)


def _check_key(key) -> None:
    if not isinstance(key, str) or not key or len(key) > 256:
        raise _refuse("argument.invalid", f"An idempotency key is a non-empty str of at most 256 characters, not "
                                          f"{key!r}", field="idempotency_key")


def read_key(tr, principal: str, key: str):
    """The idempotency key ``key`` of the principal in the cell ``principal``, read through ``tr`` (its absence too is
    a precondition, so a concurrent use of the key conflicts this transaction), or ``None``."""
    _check_key(key)
    found = tr.get_mutable(key_cell(principal, key))
    return None if found is None or getattr(type(found), "__type_name__", None) != KEY_TYPE else found


def check_key(found, digest: str, key: str) -> None:
    """Refuse a key ``found`` recorded for another call (``intent.idempotency_mismatch``)."""
    if getattr(found, "digest", None) != digest:
        raise _refuse("intent.idempotency_mismatch",
                      f"The idempotency key {key!r} was used for another call (another target, intent or arguments); "
                      f"a key names one call", field="idempotency_key")


def record_key(tr, principal: str, key: str, *, intent: str, target: str, digest: str, answer: Mapping) -> str:
    """Record, in ``tr``, the idempotency key ``key`` of the principal in the cell ``principal`` with the call's
    ``answer`` (JSON-ready), stamped with the version its commit produces; its cell name."""
    from . import semantic
    _check_key(key)
    cell = key_cell(principal, key)
    semantic(tr)._create_at(cell, KEY_TYPE, principal=principal, key=key, intent=intent, target=target,
                            digest=digest, answer=dict(answer))
    tr.stamp_version(cell)
    return cell


# -- requests --------------------------------------------------------------------------------------------------------

def record_request(tr, principal: str, *, target: str, intent: str, arguments: Mapping, attribution=None,
                   idempotency_key: str | None = None) -> MutableObject:
    """Record, in ``tr``, the request of the principal in the cell ``principal`` that a person apply ``intent``
    (``Type.intent``) to the entity in the cell ``target`` with ``arguments`` (D140); its handle.  The checks of what
    the principal may request are the caller's (:func:`check_grant` with the mode ``propose``)."""
    from . import semantic
    fields = {"target": target, "intent": intent, "arguments": dict(arguments), "principal": principal}
    if attribution:
        fields["attribution"] = dict(attribution)
    if idempotency_key is not None:
        fields["idempotency_key"] = idempotency_key
    handle = semantic(tr).create(REQUEST_TYPE, **fields)
    tr.stamp_version(handle.name)
    return handle


def _stored(record, name: str):
    from ..indexing.keyspec import _step
    found = _step(record, name)
    return None if found is MISSING else found


def request_of(source, request) -> dict:
    """The request ``request`` (a handle or a cell name) read from ``source``, as :func:`requests` lists one;
    ``intent.request_unknown`` when it names none."""
    name = request.name if isinstance(request, MutableObject) else request
    record = source.get_mutable(name) if isinstance(name, str) else None
    if record is None or getattr(type(record), "__type_name__", None) != REQUEST_TYPE:
        raise _refuse("intent.request_unknown", f"There is no intent request {name!r}", field="request")
    return _request(source, name, record)


def _request(source, name: str, record) -> dict:
    decided = source.get_mutable(decision_cell(name))
    decision = None
    if decided is not None:
        decision = {"decision": _stored(decided, "decision"), "reason": _stored(decided, "reason"),
                    "principal": MutableObject(_stored(decided, "principal")), "version": _stored(decided, "version")}
    arguments = _stored(record, "arguments")
    return {"request": MutableObject(name), "target": MutableObject(_stored(record, "target")),
            "intent": _stored(record, "intent"), "arguments": dict(arguments.items()) if arguments else {},
            "principal": MutableObject(_stored(record, "principal")),
            "attribution": dict((_stored(record, "attribution") or {}).items()),
            "idempotency_key": _stored(record, "idempotency_key"), "version": _stored(record, "version"),
            "status": "open" if decision is None else decision["decision"], "decision": decision}


def requests(source, *, principal=None, status: str | None = None) -> list:
    """The intent requests ``source`` (a transaction or a snapshot) holds, read unscoped, in the order of the versions
    that recorded them (then by cell name): each ``{"request", "target", "intent", "arguments", "principal",
    "attribution", "idempotency_key", "version", "status": "open" | "accepted" | "refused", "decision": None |
    {"decision", "reason", "principal", "version"}}``, cells as handles.  ``principal`` (a handle or a cell name) keeps
    the requests that principal made; ``status`` those of that status.  A person reviews the queue with it; an agent
    lists its own through the agent interface."""
    from . import semantic
    if status is not None and status not in ("open", "accepted", "refused"):
        raise _refuse("argument.invalid", f"A request's status is open, accepted or refused, not {status!r}",
                      field="status")
    wanted = principal.name if isinstance(principal, MutableObject) else principal
    session = semantic(source)
    if REQUEST_TYPE not in session._verified()["entities"]:
        return []
    tree = {"from": ["extent", REQUEST_TYPE]}
    if wanted is not None:
        tree["where"] = ["==", ["attr", "principal"], ["const", wanted]]
    found = session.query(tree, members=True)["members"]
    out = [_request(source, version.entity.name, version.record) for version in found]
    if status is not None:
        out = [item for item in out if item["status"] == status]
    return sorted(out, key=lambda item: (item["version"] if item["version"] is not None else -1,
                                         item["request"].name))


def _person(tr, principal):
    from .scopes import resolve_principal
    person = resolve_principal(tr, principal)
    if person.kind != "person":
        raise _refuse("intent.person_required", "A request is decided by a person: this principal is not one",
                      field="principal")
    return person


def _open_request(tr, request) -> dict:
    found = request_of(tr, request)
    if found["status"] != "open":
        raise _refuse("intent.request_closed", f"The request {found['request'].name!r} is already {found['status']}: "
                                               f"a request is decided once", field="request")
    return found


def _decide(tr, request: str, decision: str, person, reason) -> str:
    from . import semantic
    fields = {"request": request, "decision": decision, "principal": person.handle.name}
    if reason is not None:
        fields["reason"] = reason
    cell = decision_cell(request)
    semantic(tr)._create_at(cell, DECISION_TYPE, **fields)
    tr.stamp_version(cell)
    return cell


def accept_request(tr, request, *, principal, reason: str | None = None):
    """Accept, in the transaction ``tr``, the open request ``request`` (a handle or a cell name) as the person
    ``principal`` (a handle or what :func:`~proto_db.semantic.scopes.authenticate` gave, of kind ``person``): the
    intent is applied with the request's arguments through ``semantic(tr, principal=principal)``, under the person's
    roles, scope and authenticated attribution, with its ``requires`` checked again; the decision is recorded beside
    the request, which is never rewritten.  Returns what the intent returned.  A request already decided is refused
    (``intent.request_closed``)."""
    from . import semantic
    if reason is not None and (not isinstance(reason, str) or not reason):
        raise _refuse("argument.invalid", "A reason is a non-empty str", field="reason")
    person = _person(tr, principal)
    found = _open_request(tr, request)
    type_name, _, name = found["intent"].rpartition(".")
    session = semantic(tr, principal=person)
    result = session.invoke(found["target"], name, **found["arguments"])
    _decide(tr, found["request"].name, "accepted", person, reason)
    return result


def refuse_request(tr, request, *, principal, reason: str) -> None:
    """Refuse, in the transaction ``tr``, the open request ``request`` as the person ``principal``, for ``reason`` (a
    non-empty str): the request is closed by a decision record beside it, never rewritten."""
    from . import semantic
    if not isinstance(reason, str) or not reason:
        raise _refuse("argument.invalid", "A refusal states its reason, a non-empty str", field="reason")
    person = _person(tr, principal)
    found = _open_request(tr, request)
    semantic(tr, principal=person)      # the commit is made as the person (W5)
    _decide(tr, found["request"].name, "refused", person, reason)
