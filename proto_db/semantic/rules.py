"""Rule levels, exceptions and commit reports (spec sections 6.1-6.3; decision D77; Task 12).

Two kinds of rule (E2)
    A constraint declared ``enforced`` is a **structural** rule: the commit refuses a write that violates it
    (:mod:`proto_db.semantic.constraints`), so a stored entity always satisfies it.  Every other constraint is an
    **operational** rule: it never refuses a commit.  Its ``level`` is one of :data:`LEVELS`: ``described``
    (catalogued and verbalized only; the default), ``warned`` (checked on each write of an entity it concerns, a
    violation recorded in that commit's report) or ``audited`` (as ``warned``, and checked over every stored entity
    by an audit run).  :func:`effective_level` is the one place a rule's level is read.  ``enforced`` is structural:
    it changes only through a ``tighten`` or ``relax`` migration, never as a free field (spec section 6.1 as amended).

Statements (spec section 4.2)
    ``rule_level`` (subject ``Type.constraint``, value a level) composes into the rule's ``level``: the most
    specific element wins whatever the commit order, as for a ``definition``.  ``rule_exception`` (subject the rule
    where it is declared, value ``(cell name, reason)``) exempts one entity from it; the exceptions in force accumulate
    (:func:`exempted`).  Both apply to an operational rule only: a structural rule changes level only through a
    migration and admits no exception (:func:`proto_db.semantic.statements.check_statement`).

Commit reports
    A transaction's commit evaluates the ``warned`` and ``audited`` rules of the entities its semantic operations
    wrote (:func:`commit_reports`), skipping the entities an exception exempts, in ``Transaction.commit`` before the
    commit leaves the active state: outside the root lock, since a rule is a user-defined expression (P-C;
    :func:`evaluate_rule` refuses to run with the space root held).  Every rule with at least one violator gives a
    report ``{"rule", "kind": "commit", "checked", "conforming", "exempted", "violators"}`` (the violators a sample
    of at most :data:`REPORT_SAMPLE` cell names, in code-point order); the commit stores them, with the version it
    produces, as the ``List`` of :class:`~proto_db.catalog.atoms.ValidationReport` records of the root
    ``__commitReport``, under the root lock, and the next commit that has none removes it.  The commit proceeds
    whatever the reports say.

Why a report computed before the lock is the report of the version the commit produces (P5)
    The report is a function of three inputs, each pinned without timing: (1) the records the commit writes for
    the touched entities, which it publishes as written; (2) the rule's level, which is in the composed catalog,
    and (3) the exceptions in force: both change only through a status change (an acceptance, a replacement or a
    retraction), which rewrites ``__semanticCatalog``, and every semantic write holds ``__semanticCatalog`` as a ROOT
    precondition (R37).  A status change committed between the evaluation and the publication therefore conflicts
    the data commit, which retries and evaluates again; a proposal changes neither input and conflicts nothing.  A
    rule checked at commit reads only its entity's own attributes (the restriction of enforced invariants, so its
    operands are in the record of (1)): a ``warned`` or ``audited`` rule that reads another entity is refused when a
    writer composes it (:func:`unchecked_reason`) and as the value of a ``rule_level`` statement; one in a stored
    catalog written by another writer is not checked at commit, and ``describe`` marks it ``not_checked`` (it reads
    as ``described``), so it is never presented as checked.  The evaluation records no precondition: the report never widens the conflict surface of
    its commit beyond what the structural check reads.

An evaluation that does not give ``True`` (``False``, ``MISSING``, another value, or a refusal of the expression
language or of the reader) is a violation: an operational rule never raises into the commit.  Only a failure of the
store itself (a closed store, a dangling reference) propagates.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping

from ..catalog.model import RULE_LEVELS
from ..errors import (ProtoClosedError, ProtoNotSupportedError, ProtoReferenceError, ProtoUserError,
                      ProtoValidationError)
from ..purity import check_not_holding_root
from .expressions import evaluate

__all__ = ["LEVELS", "CHECKED_LEVELS", "REPORT_SAMPLE", "effective_level", "rule_name", "exempted",
           "unchecked_reason", "evaluate_rule", "commit_reports"]

#: The levels of an operational rule, in increasing cost (spec section 6.1).
LEVELS = RULE_LEVELS
#: The levels a commit checks on the entities it touches.
CHECKED_LEVELS = frozenset({"warned", "audited"})
#: The most violators a report names (a bounded sample, spec section 6.3).
REPORT_SAMPLE = 20


def effective_level(constraint: Mapping) -> str:
    """The level of the rule ``constraint`` (a Constraint item, composed or described): ``"structural"`` when it is
    enforced (``enforced`` absent or true, and no ``not_enforced``, which ``describe`` adds to an invariant declared
    enforced that this revision cannot enforce), else its ``level``, ``"described"`` when it states none or when
    ``describe`` marked it ``not_checked`` (a rule at a checked level that a commit cannot check, held by a catalog
    another writer stored: no commit evaluates it, so it is never presented as checked)."""
    if constraint.get("enforced", True) is not False and "not_enforced" not in constraint:
        return "structural"
    if "not_checked" in constraint:
        return "described"
    return constraint.get("level", "described")


def rule_name(type_name: str, constraint: Mapping) -> str:
    """The name of the rule ``constraint`` of the composed type ``type_name``: ``Type.constraint``, the type being
    the one that declares it (its ``inherited_from`` on a subtype)."""
    return f"{constraint.get('inherited_from', type_name)}.{constraint['name']}"


def exempted(items: Iterable[Mapping], rule: str) -> frozenset:
    """The cell names that the unqualified ``rule_exception`` statements in force among ``items`` (statement items)
    exempt from ``rule`` (``Type.constraint``)."""
    from .statements import applicable
    statements, _ = applicable(items)
    return frozenset(statement["value"][0] for statement in statements
                     if statement["kind"] == "rule_exception" and statement["subject"] == rule)


def unchecked_reason(entity: Mapping, constraint: Mapping) -> str | None:
    """Why the operational rule ``constraint`` of ``entity``, at a level a commit checks, cannot be checked at commit
    (it reads beyond its entity's own attributes, so the records the commit writes do not determine it), or
    ``None``.  ``None`` too for a rule at another level."""
    from .constraints import _unsupported
    if effective_level(constraint) not in CHECKED_LEVELS:
        return None
    found = _unsupported(entity, constraint["expression"]["ast"], set())
    if found is None:
        return None
    return (f"a rule checked at commit reads only its entity's own attributes, and it reads {found}, which the "
            f"commit that writes the entity does not determine")


def evaluate_rule(constraint: Mapping, record, reader) -> bool:
    """Whether the rule ``constraint`` holds on ``record`` (its tree evaluated with ``reader``, which the caller set
    up): only ``True`` holds; anything else, a refusal of the expression language or of the reader included, is a
    violation.  A closed store or a dangling reference (``ProtoClosedError``, ``ProtoReferenceError``) is a failure
    of the store, not of the rule, and propagates.  The one
    entry point that evaluates an operational rule: refused with ``ProtoUnexpectedError`` when the thread holds the
    space root (P-C)."""
    check_not_holding_root("An operational rule")
    try:
        return evaluate(constraint["expression"]["ast"], record, reader=reader) is True
    except (ProtoClosedError, ProtoReferenceError):
        raise                   # the store failed, not the rule: never recorded as a violation
    except (ProtoValidationError, ProtoNotSupportedError, ProtoUserError):
        return False            # a refusal of the expression language or of the reader: a violation


def commit_reports(model: Mapping, touched: Mapping, items: Iterable[Mapping], reader) -> list:
    """The reports of the rules at a checked level (:data:`CHECKED_LEVELS`) violated by the entities ``touched``
    (cell name -> the record the commit writes) in the catalog ``model``, with the statements ``items``: one
    ``{"rule", "kind": "commit", "checked", "conforming", "exempted", "violators"}`` per rule with a violator, in
    rule order, without the version (the commit adds it under the root lock).  ``checked`` counts the touched
    entities of the rule's type (or a subtype) it evaluated, ``exempted`` those it skipped for an exception;
    ``violators`` is at most :data:`REPORT_SAMPLE` cell names, in code-point order."""
    entities = model["entities"]
    items = list(items)
    tallies: dict = {}
    exemptions: dict = {}
    for cell in sorted(touched):
        record = touched[cell]
        type_name = getattr(type(record), "__type_name__", None)
        entity = entities.get(type_name) if isinstance(type_name, str) else None
        if entity is None or "roles" in entity:
            continue
        for constraint in entity.get("constraints", ()):
            if effective_level(constraint) not in CHECKED_LEVELS or unchecked_reason(entity, constraint) is not None:
                continue
            rule = rule_name(type_name, constraint)
            tally = tallies.setdefault(rule, {"checked": 0, "conforming": 0, "exempted": 0, "violators": []})
            if rule not in exemptions:
                exemptions[rule] = exempted(items, rule)
            if cell in exemptions[rule]:
                tally["exempted"] += 1
            elif evaluate_rule(constraint, record, reader):
                tally["checked"] += 1
                tally["conforming"] += 1
            else:
                tally["checked"] += 1
                tally["violators"].append(cell)
    return [{"rule": rule, "kind": "commit", "checked": tally["checked"], "conforming": tally["conforming"],
             "exempted": tally["exempted"], "violators": sorted(tally["violators"])[:REPORT_SAMPLE]}
            for rule, tally in sorted(tallies.items()) if tally["violators"]]
