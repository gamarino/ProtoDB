"""The impact report of a proposed model change (agent-ready system of record, step 2, W10; decisions D143 to D148).

Before a person accepts a statement, or makes any other change to the model or to who may read what, the report says
what that change would do, on the current data::

    from proto_db.semantic.impact import impact_report
    report = impact_report(db, proposal_id)                          # an open proposal: its acceptance
    report = impact_report(db, change, attribution=who)              # any change, a function of a transaction

What it lists
    - ``verified_queries``: each verified query that answers differently, with its figure ``before`` and ``after``
      (``{"rows": [...]}``, or ``{"refusal": ...}`` when the query is refused under that model, or ``None`` when the
      query is not in force there); ``unchanged`` names the ids of those that answer the same;
    - ``rules``: each operational rule that gains offenders, with how many it checks and how many break it before and
      after, the number gained and a sample of them;
    - ``scopes``: each type whose scope declaration changes, saying whether it ``became_shared``, which ``lost_keys``
      and whether the change ``widens`` what a bound caller may read of it;
    - ``principals``: each principal whose visible slice widens (``widened``: a type it may now read, ``readable``,
      or read more of, ``wider``) or who may now apply an intent it could not (``intents``);
    - ``intents``: each intent whose agent mode changes (D138), ``opens`` when agents may do more with it, or whose
      ``runs_as`` changes (D149), ``widens`` when its body now reads every record where it read in its caller's slice
      (a new intent declared ``definer`` included); each entry gives both: ``before`` and ``after`` (the agent mode),
      ``runs_as_before`` and ``runs_as_after`` (``None`` where the type declares no such intent);
    - ``migrations``: each migration the change accepts, with the stored records it converts and those it fails on,
      counted by D106's own audit (:func:`~proto_db.semantic.migrations.conversion_impact`);
    - ``acceptance``: what the commit of the change would do, evaluated by the dry run (W3, D134): its ``refusal``
      (the D106 audit of a conversion, a promotion's audit, a rule), whether it ``commits``, and its ``audits``.

How it is computed (D143, D144)
    By one dry run (:meth:`~proto_db.transactions.Database.dry_run`), unscoped, on the current version: the change is
    made in the dry run's transaction, the figures ``before`` are read from the snapshot that transaction read and the
    figures ``after`` from the transaction, and the commit's own evaluation then answers ``acceptance``.  Nothing is
    written and nothing is stored: the report is computed when it is asked for, names the version it read
    (``version``), and is recomputed by asking again.  The acceptance of a proposal is evaluated without the space's
    acceptance policy, which decides who may accept, not what accepting does; the real acceptance still runs it.  A
    refusal raised by the change itself (a statement id that is not an open proposal, a statement the model refuses)
    is raised, as there is nothing after it to report.

Bounded (D145)
    The report runs within the evaluation budget (:mod:`~proto_db.semantic.budget`, D123): ``records`` and
    ``seconds``, or the budget the call already holds.  Every record a figure, a rule or a migration count reads is
    charged.  A figure the budget stops is never shown: its query, rule or migration is listed in ``not_run`` with the
    reason (``budget`` and the ``field`` spent, ``parameters`` for a verified query that needs values, ``relationship``
    for a rule over an identified relationship's atoms), and ``complete`` is false.  What reads the model and the
    principals only (``scopes``, ``intents``, ``principals``) is charged nothing and is computed first, so a change that
    widens a scoped caller's view, opens an intent to agents or lets one run with its definer's rights is always listed.

A scoped caller (D146)
    With ``principal``, the report is the part that principal's scope reads: the figures are computed in its slice,
    under today's declarations (a change that would widen its slice does not show it what it would see), ``principals``
    holds its own entry only, and ``acceptance``, ``rules`` and ``migrations``, which count every slice as audits do,
    are not computed; ``withheld`` names them.
"""
from __future__ import annotations

import base64
from collections.abc import Callable, Mapping

from ..errors import ProtoValidationError
from ..refusals import REFUSAL_ATTRIBUTE, coded, refusal as _refusal_shape
from . import migrations as _migrations
from . import scopes as _scopes
from .budget import evaluation_budget
from .rules import REPORT_SAMPLE, composition_operations, effective_level, evaluate_rule, exempted, rule_name
from .session import semantic
from .statements import in_force, plain

__all__ = ["impact_report", "SECTIONS", "WITHHELD_FROM_SCOPED", "REASONS"]

#: The sections of a report, in the order they are listed.
SECTIONS = ("verified_queries", "rules", "scopes", "principals", "intents", "migrations", "acceptance")
#: The sections a scoped caller is never given (D146): they count every slice, as an audit does.
WITHHELD_FROM_SCOPED = ("acceptance", "rules", "migrations")
#: Why an item is listed in ``not_run``.
REASONS = ("budget", "parameters", "relationship")
#: How open an intent's agent mode is (D138): an intent not declared is as closed as ``never``.
_OPENNESS = {None: 0, "never": 0, "propose": 1, "allowed": 2}


def _budget_spent(error: BaseException) -> str | None:
    """The ``field`` of a refusal of the evaluation budget (``records`` or ``seconds``), or ``None`` for any other."""
    if coded(error) != "budget.exceeded":
        return None
    return (getattr(error, REFUSAL_ATTRIBUTE, None) or {}).get("field")


def _viewing(source, viewer):
    """The session the figures are read through: the caller's scope, under today's declarations, when it has one."""
    return semantic(source) if viewer is None else semantic(source, principal=viewer)


def _change(change):
    """``(label, function)`` of the change a report evaluates."""
    if isinstance(change, str):
        def accept(tr):
            return semantic(tr)._accept(change, reason=None, policy=False)
        return {"statement": change}, accept
    if callable(change):
        return {"function": getattr(change, "__qualname__", type(change).__name__)}, change
    raise ProtoValidationError(f"An impact report evaluates the id of an open proposal or a function of a transaction, "
                               f"not a {type(change).__name__}")


def impact_report(db, change, *, attribution: Mapping | None = None, records: int | None = None,
                  seconds: float | None = None, principal=None, offered: Callable | None = None,
                  refusal: Callable | None = None, label: Mapping | None = None) -> dict:
    """The impact report of ``change`` on the current version of ``db`` (see the module docstring): ``change`` is the
    id of an open proposal (the report evaluates its acceptance) or a function of a transaction that makes the change
    (the report evaluates it as written, attributed with ``attribution``, its acceptance policy included).

    Answers ``{"version": {"number", "ref"}, "change", "complete", "not_run", "withheld", "verified_queries",
    "unchanged", "rules", "scopes", "principals", "intents", "migrations", "acceptance"}`` (a scoped report leaves out
    the sections ``withheld`` names).  ``records`` and ``seconds`` bound it (D145; both ``None``: the budget the call
    holds, if any).  With ``principal`` (a ``proto.Principal`` handle or a resolved principal) it is that caller's part
    of the report (D146).  ``offered(item, before, after)`` (the verified query, the two models) keeps a verified query
    in the report, and ``refusal(error)`` gives a refusal's shape (default :func:`proto_db.refusals.refusal`): the
    agent interface passes its own screens; ``label`` is how the report names the change (default: ``{"statement":
    id}`` or ``{"function": qualified name}``).  Nothing is written."""
    named, function = _change(change)
    label = named if label is None else dict(label)
    if records is None and seconds is None:
        return _report(db, label, function, attribution, principal, offered, refusal)
    with evaluation_budget(records, seconds):
        return _report(db, label, function, attribution, principal, offered, refusal)


def _report(db, label, function, attribution, principal, offered, refusal) -> dict:
    shape = refusal or _refusal_shape
    state: dict = {"changed": False, "done": False, "viewer": None}
    report: dict = {"change": label, "not_run": []}

    def evaluate(tr):
        snapshot = tr.database.snapshot_at(tr.snapshot_ref)
        before_session = semantic(snapshot)
        before = before_session._verified()
        viewer = None if principal is None else _scopes.resolve_principal(snapshot, principal, model=before)
        state["viewer"] = viewer
        report["version"] = {"number": snapshot.version, "ref": base64.b64encode(tr.snapshot_ref).decode("ascii")}
        function(tr)
        state["changed"] = True
        after_session = semantic(tr)
        after = after_session._verified()
        # What reads only the model and the principals first: it is charged nothing, so it is always listed.
        report["scopes"] = _scope_changes(before, after)
        report["intents"] = _intent_changes(before, after)
        report["principals"] = _principal_changes(snapshot, tr, before, after, viewer)
        _verified_queries(report, before_session, after_session, snapshot, tr, before, after, viewer, offered, shape)
        if viewer is None:
            report["rules"] = _rule_changes(report, before_session, after_session, before, after)
            report["migrations"] = _migration_changes(report, before_session, after_session)
        else:
            tr.abort()              # the acceptance counts every slice: not evaluated for a scoped caller
        state["done"] = True

    answer = db.dry_run(evaluate, attribution=attribution)
    if answer.error is not None and not state["done"]:
        raise answer.error          # the change itself was refused, or the report could not be evaluated
    if state["viewer"] is None:
        spent = None if answer.error is None else _budget_spent(answer.error)
        if spent is not None:
            report["acceptance"] = {"evaluated": False, "reason": "budget", "field": spent}
            report["not_run"].append({"section": "acceptance", "id": None, "reason": "budget", "field": spent})
        else:
            report["acceptance"] = {
                "evaluated": True,
                "refusal": None if answer.error is None else answer.refusal if refusal is None else refusal(
                    answer.error),
                "commits": answer.commits, "audits": answer.audits}
        report["withheld"] = []
    else:
        report["withheld"] = list(WITHHELD_FROM_SCOPED)
    report["complete"] = not report["not_run"]
    order = ("version", "change", "complete", "not_run", "withheld", "verified_queries", "unchanged", "rules",
             "scopes", "principals", "intents", "migrations", "acceptance")
    return {key: report[key] for key in order if key in report}


# -- verified queries -------------------------------------------------------------------------------------------------

def _verified_items(session) -> dict:
    """The verified queries in force in ``session``'s view, by id, in commit order."""
    stored, own = session._statement_items()
    return {item["id"]: item for item in in_force(stored + own) if item["kind"] == "verified_query"}


def _figure(session, tree: Mapping, shape):
    """The answer of ``tree`` in ``session`` as the report shows it: ``{"rows"}``, or ``{"refusal"}`` when the query is
    refused there.  A refusal of the budget propagates."""
    from .entities import is_evaluation_failure
    try:
        return {"rows": session._query(tree, units=False)["rows"]}
    except Exception as error:       # noqa: BLE001 -- a refusal is the figure's; anything else propagates
        if _budget_spent(error) is not None or not is_evaluation_failure(error):
            raise
        return {"refusal": shape(error)}


def _verified_queries(report, before_session, after_session, snapshot, tr, before, after, viewer, offered,
                      shape) -> None:
    olds = _verified_items(before_session)
    # A statement the change writes is named by the one it supersedes: the proposal it accepts (whose id the person
    # knows; the acceptance's own id is never stored), or the verified query in force it replaces, paired with it.
    news = {(item["supersedes"] if statement_id not in olds and item.get("supersedes") else statement_id): item
            for statement_id, item in _verified_items(after_session).items()}
    reading_before, reading_after = _viewing(snapshot, viewer), _viewing(tr, viewer)
    changed, unchanged = [], []
    for statement_id in [*olds, *(i for i in news if i not in olds)]:
        item = news.get(statement_id) or olds[statement_id]
        value = plain(item["value"])
        entry = {"id": statement_id, "subject": item["subject"], "question": value["question"]}
        if offered is not None and not offered({"id": statement_id, "tree": value["tree"]}, before, after):
            continue
        if value.get("parameters"):
            report["not_run"].append({"section": "verified_queries", "id": statement_id, "reason": "parameters",
                                      "field": None})
            continue
        try:
            entry["before"] = None if statement_id not in olds else _figure(reading_before, value["tree"], shape)
            entry["after"] = None if statement_id not in news else _figure(reading_after, value["tree"], shape)
        except ProtoValidationError as error:
            spent = _budget_spent(error)
            if spent is None:
                raise
            report["not_run"].append({"section": "verified_queries", "id": statement_id, "reason": "budget",
                                      "field": spent})
            continue
        if entry["before"] == entry["after"]:
            unchanged.append(statement_id)
        else:
            changed.append(entry)
    report["verified_queries"], report["unchanged"] = changed, unchanged


# -- rules -----------------------------------------------------------------------------------------------------------

def _violators(session, model: Mapping, type_name: str, constraint: Mapping, exempt: frozenset) -> tuple:
    """``(checked, violating cells)`` of the rule ``constraint`` over the stored entities of ``type_name``'s family in
    the version of ``session`` (a session over a snapshot), read through the composition ``model``; every record read
    is charged to the budget (:func:`~proto_db.semantic.migrations.family_records`)."""
    operations = composition_operations(session, model)
    _, records = _migrations.family_records(model, type_name, session._source)
    checked, violating = 0, set()
    with operations.reading():
        for cell, record in records:
            if cell in exempt:
                continue
            checked += 1
            if not evaluate_rule(constraint, record, operations.reader):
                violating.add(cell)
    return checked, violating


def _evaluates_alike(before: Mapping, after: Mapping, type_name: str, old: Mapping, new: Mapping) -> bool:
    """Whether the rule evaluates the same way on every record of ``type_name``'s family in both compositions."""
    from .compose import subtypes
    if plain(old.get("expression")) != plain(new.get("expression")):
        return False
    tree = new["expression"]["ast"]
    for kind in sorted(subtypes(after, type_name) | {type_name}):
        if kind not in before["entities"] or \
                _migrations._read_shape(after["entities"][kind], tree) != \
                _migrations._read_shape(before["entities"][kind], tree):
            return False
    return True


def _rule_changes(report, before_session, after_session, before: Mapping, after: Mapping) -> list:
    from .constraints import atoms_in_ends
    stored, own = before_session._statement_items()
    before_items = stored + own
    stored, own = after_session._statement_items()
    after_items = stored + own
    out = []
    for type_name, entity in sorted(after["entities"].items()):
        if _scopes.is_system_type(type_name) or _migrations.is_retired(entity):
            continue
        old_entity = before["entities"].get(type_name)
        for constraint in entity.get("constraints", ()):
            if "inherited_from" in constraint or "expression" not in constraint or \
                    effective_level(constraint) == "structural":
                continue
            rule = rule_name(type_name, constraint)
            old = None if old_entity is None else next(
                (c for c in old_entity.get("constraints", ()) if c["name"] == constraint["name"]), None)
            was_operational = old is not None and effective_level(old) != "structural" and "expression" in old
            exempt_before, exempt_after = exempted(before_items, rule), exempted(after_items, rule)
            if was_operational and exempt_before == exempt_after and \
                    _evaluates_alike(before, after, type_name, old, constraint):
                continue                # it reads the same on every record: no offender can move
            if atoms_in_ends(entity):
                report["not_run"].append({"section": "rules", "id": rule, "reason": "relationship", "field": None})
                continue
            try:
                if was_operational:
                    checked_before, old_violators = _violators(before_session, before, type_name, old, exempt_before)
                else:                   # a new rule, or one structural before: no stored entity broke it
                    checked_before, old_violators = None, set()
                checked_after, new_violators = _violators(before_session, after, type_name, constraint, exempt_after)
            except ProtoValidationError as error:
                spent = _budget_spent(error)
                if spent is None:
                    raise
                report["not_run"].append({"section": "rules", "id": rule, "reason": "budget", "field": spent})
                continue
            gained = sorted(new_violators - old_violators)
            if gained:
                out.append({"rule": rule, "level": effective_level(constraint),
                            "before": {"checked": checked_before, "violators": len(old_violators)},
                            "after": {"checked": checked_after, "violators": len(new_violators)},
                            "gained": len(gained), "sample": gained[:REPORT_SAMPLE]})
    return out


# -- scopes, principals and intents -----------------------------------------------------------------------------------

def _scope(model: Mapping, type_name: str):
    entity = model["entities"].get(type_name)
    found = None if entity is None else entity.get("scope")
    return plain(found) if found else None


def _narrower_or_equal(old, new) -> bool:
    """Whether the scope declaration ``new`` lets a bound caller read at most what ``old`` does (``None``: none, and no
    scoped caller reads the type).  Fail closed: a change this cannot order is a widening."""
    if new is None:
        return True
    if old is None:
        return False
    if new.get("shared"):
        return bool(old.get("shared"))
    if old.get("shared"):
        return True
    if "through" in new or "through" in old:
        return new.get("through") == old.get("through")
    keys_old, keys_new = old.get("keys", {}), new.get("keys", {})
    if any(keys_new.get(dimension) != field for dimension, field in keys_old.items()):
        return False
    return not (new.get("absent") == "shared" and old.get("absent") != "shared")


def _scope_changes(before: Mapping, after: Mapping) -> list:
    out = []
    for type_name in sorted(set(before["entities"]) | set(after["entities"])):
        if _scopes.is_system_type(type_name):
            continue
        old, new = _scope(before, type_name), _scope(after, type_name)
        if old == new:
            continue
        lost = sorted(set((old or {}).get("keys", {})) - set((new or {}).get("keys", {})))
        out.append({"type_name": type_name, "before": old, "after": new,
                    "became_shared": bool(new and new.get("shared")) and not (old and old.get("shared")),
                    "lost_keys": lost, "widens": not _narrower_or_equal(old, new)})
    return out


def _declared(model: Mapping, intent: str):
    """The composed intent ``intent`` (``Type.name``) of ``model``, or ``None`` when the type declares no such
    intent."""
    type_name, _, name = intent.rpartition(".")
    entity = model["entities"].get(type_name)
    return None if entity is None else next((i for i in entity.get("intents", ()) if i["name"] == name), None)


def _mode(model: Mapping, intent: str):
    """The agent mode of ``intent`` (``Type.name``) in ``model``: ``never`` when it states none, ``None`` when the type
    declares no such intent."""
    found = _declared(model, intent)
    return None if found is None else found.get("agent", "never")


def _runs_as(model: Mapping, intent: str):
    """Whose rights ``intent`` (``Type.name``) runs with in ``model`` (D149): ``caller`` when it states none, ``None``
    when the type declares no such intent."""
    found = _declared(model, intent)
    return None if found is None else found.get("runs_as", "caller")


def _intent_changes(before: Mapping, after: Mapping) -> list:
    out = []
    for type_name in sorted(set(before["entities"]) | set(after["entities"])):
        names = []
        for model in (before, after):
            entity = model["entities"].get(type_name) or {}
            names += [i["name"] for i in entity.get("intents", ()) if "inherited_from" not in i]
        for name in sorted(set(names)):
            intent = f"{type_name}.{name}"
            old, new = _mode(before, intent), _mode(after, intent)
            old_rights, new_rights = _runs_as(before, intent), _runs_as(after, intent)
            moved = old != new and not (old in (None, "never") and new in (None, "never"))
            escalated = old_rights != new_rights and not (old_rights in (None, "caller")
                                                          and new_rights in (None, "caller"))
            if moved or escalated:
                out.append({"intent": intent, "before": old, "after": new, "opens": _OPENNESS[new] > _OPENNESS[old],
                            "runs_as_before": old_rights, "runs_as_after": new_rights,
                            "widens": new_rights == "definer" and old_rights != "definer"})
    return out


def _restriction(principal, view, model: Mapping, type_name: str, depth: int = 0):
    """What ``principal`` reads of ``type_name`` under ``view``'s rule: ``None`` (nothing), ``"all"`` (every record),
    the binding per bound dimension the type declares, or ``("through", role, the parent's)``."""
    if not view.readable(type_name):
        return None
    scope = view.scope_of(type_name)
    if scope.get("shared"):
        return "all"
    through = scope.get("through")
    if through is not None:
        entity = model["entities"][type_name]
        role = next((r for r in entity.get("roles", ()) if r["name"] == through), None)
        parent = None if role is None or depth > 64 else _restriction(principal, view, model, role["target"],
                                                                      depth + 1)
        return ("through", through, parent)
    # A binding value can only match a key of its own kind: a cell handle a role key, any other value an attribute key
    # (binding_key), so a value of the other kind reads nothing of the type and is left out of what is compared.
    attributes = _scopes.attribute_keys(model["entities"][type_name])
    bound = {dimension: (field, frozenset(key for key in principal.keys[dimension]
                                          if (key[0] == "value") == (dimension in attributes)),
                         scope.get("absent") == "shared")
             for dimension, field in scope.get("keys", {}).items() if dimension in principal.keys}
    return "all" if not bound else bound


def _within(new, old) -> bool:
    """Whether the restriction ``new`` reads at most what ``old`` does (fail closed)."""
    if new is None:
        return True
    if old is None:
        return False
    if old == "all":
        return True
    if new == "all":
        return False
    if isinstance(new, tuple) or isinstance(old, tuple):
        return isinstance(new, tuple) and isinstance(old, tuple) and new[1] == old[1] and _within(new[2], old[2])
    for dimension, (field, keys, absent) in old.items():
        found = new.get(dimension)
        if found is None or found[0] != field or not found[1] <= keys or (found[2] and not absent):
            return False
    return True


def _acting(principal, model: Mapping) -> set:
    """The intents ``principal`` may apply in ``model``: those its roles open, and for an agent only those whose mode
    lets an agent apply or request them (D139)."""
    out = set()
    for intent in principal.intents:
        mode = _mode(model, intent)
        if mode is not None and (principal.kind != "agent" or mode in ("propose", "allowed")):
            out.add(intent)
    return out


def _principal_handles(snapshot, tr, before: Mapping, after: Mapping, viewer) -> list:
    if viewer is not None:
        return [viewer.handle]
    names = set()
    if _scopes.PRINCIPAL_TYPE in before["entities"]:
        names.update(name for name, _ in _migrations.family_records(before, _scopes.PRINCIPAL_TYPE, snapshot,
                                                                    )[1])
    if _scopes.PRINCIPAL_TYPE in after["entities"]:
        names.update(tr.mutable_names_with_prefix(_scopes.PRINCIPAL_TYPE + "#"))
    from ..values import MutableObject
    return [MutableObject(name) for name in sorted(names)]


def _resolved(source, handle, model: Mapping):
    try:
        return _scopes.resolve_principal(source, handle, model=model)
    except ProtoValidationError as error:
        if coded(error) == "scope.unknown_principal":
            return None             # not a principal in that version
        raise


def _principal_changes(snapshot, tr, before: Mapping, after: Mapping, viewer) -> list:
    from .budget import _BUDGET
    token = _BUDGET.set(None)       # principals are read whole and charged nothing: this section is always listed
    try:
        out = []
        types = sorted(name for name in after["entities"] if not _scopes.is_system_type(name)
                       and not _migrations.is_retired(after["entities"][name]))
        for handle in _principal_handles(snapshot, tr, before, after, viewer):
            old = _resolved(snapshot, handle, before) if viewer is None or viewer.handle != handle else viewer
            new = _resolved(tr, handle, after)
            if new is None:
                continue
            old_view = None if old is None else _scopes.ScopeView(old, before, snapshot)
            new_view = _scopes.ScopeView(new, after, tr)
            widened = []
            for type_name in types:
                now = _restriction(new, new_view, after, type_name)
                then = None if old is None or type_name not in before["entities"] else \
                    _restriction(old, old_view, before, type_name)
                if not _within(now, then):
                    widened.append({"type_name": type_name, "reason": "readable" if then is None else "wider"})
            gained = sorted(_acting(new, after) - (set() if old is None else _acting(old, before)))
            if widened or gained:
                out.append({"principal": handle, "name": new.name, "kind": new.kind, "widened": widened,
                            "intents": gained})
        return sorted(out, key=lambda entry: (str(entry["name"]), entry["principal"].name))
    finally:
        _BUDGET.reset(token)


# -- migrations ------------------------------------------------------------------------------------------------------

def _migration_changes(report, before_session, after_session) -> list:
    """The migrations the change accepts (in force after it, first accepted, and not in force before), with what each
    converts and fails on over the stored records of the version read."""
    known = {item["id"] for item in before_session._migration_items()}
    out = []
    for item in after_session._migration_items():
        value = item["value"]
        if item["id"] in known or value.get("state") != "declared":
            continue
        try:
            found = _migrations.conversion_impact(before_session, item)
        except ProtoValidationError as error:
            spent = _budget_spent(error)
            if spent is None:
                raise
            report["not_run"].append({"section": "migrations", "id": item["id"], "reason": "budget",
                                      "field": spent})
            continue
        if found is not None:
            out.append({"statement": item["id"], "subject": item["subject"], "op": value["op"], **found})
    return out
