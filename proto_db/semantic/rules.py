"""Rule levels, exceptions and commit reports (spec sections 6.1-6.3; decision D77; Task 12).

Two kinds of rule (E2)
    A constraint declared ``enforced`` is a **structural** rule: the commit refuses a write that violates it
    (:mod:`proto_db.semantic.constraints`), so a stored entity always satisfies it.  Every other constraint is an
    **operational** rule: it never refuses a commit.  Its ``level`` is one of :data:`LEVELS`: ``described``
    (catalogued and verbalized only; the default), ``warned`` (checked on each write of an entity it concerns, a
    violation recorded in that commit's report) or ``audited`` (as ``warned``, and checked over every stored entity
    by an audit run).  :func:`effective_level` is the one place a rule's level is read.  ``enforced`` is structural:
    it changes only through a ``tighten`` or ``relax`` migration, never as a free field (spec section 6.1 as amended).

A rule on an unknown value (D83)
    A rule is an expression, and every comparison with ``UNKNOWN`` or ``NO_VALUE`` is false (as with MISSING), so a
    rule that compares an attribute holding one does not hold: an operational rule records the entity as a violator,
    a structural rule refuses the write.  The value's state is unknown, so the rule cannot be said to hold.  A rule
    that admits an unknown value says so in its tree, ``["or", ["is_unknown", a], ...]``; :func:`evaluate_rule`
    and :func:`reported_level` need nothing else.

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
    ``__commitReport``, under the root lock, and the next commit that has none removes it.  Each is also stored
    under its rule in ``__semanticWriteReports`` (D99), where it stays until the next commit that violates the rule or
    the next audit of it: what a write found is not lost when the next commit replaces ``__commitReport``, so a caveat
    never reads a rule a write found violated as unreported.  The commit proceeds whatever the reports say.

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

Audits and reports (spec section 6.3)
    :func:`audit` runs one operational rule over every stored entity of its type (and subtypes) and writes the
    report ``{"rule", "kind": "audit", "version", "checked", "conforming", "exempted", "violators"}`` under the rule
    in ``__semanticReports``, replacing the rule's earlier report.  A report is **about one version**: ``version`` is
    the version the transaction read, the report states what was true there and never becomes stale, and
    :func:`audit_at` over the snapshot of that version gives the same report (the report is a function of the
    version).  The audit reads the set of cell names and each cell of the type through the transaction, so a
    concurrent new entity (or a changed one) conflicts its commit and the audit reruns; its rule expressions are
    evaluated outside every lock, over a read-only snapshot of the version read, so evaluating records no
    precondition beyond those reads.  A rule an audit cannot check (it reads another entity) is refused, as for a
    commit check: an audit never presents an unchecked rule as checked.

    :func:`query_caveats` names, for a query, the operational rules that read an attribute it reads, so the
    answer carries the rule, its level, its latest audit report and the violation a write found since (D99) with
    the rows.  :func:`verify_model` evaluates the
    examples a rule states about itself (``examples_conforming`` and ``examples_violating``) and reports the
    ones that do not behave as stated.

An evaluation that does not give ``True`` (``False``, ``MISSING``, another value, or a refusal of the expression
language or of the reader) is a violation: an operational rule never raises into the commit.  Only a failure of the
store itself (a closed store, a dangling reference) propagates.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import NamedTuple

from ..catalog.model import RULE_LEVELS
from ..errors import (ProtoClosedError, ProtoNotSupportedError, ProtoReferenceError, ProtoUserError,
                      ProtoValidationError)
from ..purity import check_not_holding_root
from .expressions import evaluate

__all__ = ["LEVELS", "CHECKED_LEVELS", "REPORT_SAMPLE", "effective_level", "rule_name", "exempted",
           "unchecked_reason", "evaluate_rule", "commit_reports", "audit", "audit_at", "audit_expression",
           "verify_model", "query_caveats", "Read", "term_reads", "PRESENTATION_FIELDS", "GOVERNANCE_FIELDS", "IDENTITY_FIELDS",
           "DefinitionChange", "definition_of", "definition_changes", "qualified_definitions"]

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
    from .constraints import _unsupported, atoms_in_ends
    if effective_level(constraint) not in CHECKED_LEVELS:
        return None
    if atoms_in_ends(entity):
        return ("a rule of a relationship is checked on its atoms only when it is structural (an atom never changes: "
                "relate refuses a violating one), so no commit reports its atoms at this level; an audit counts them, "
                "and a promotion makes it structural")
    found = _unsupported(entity, constraint["expression"]["ast"], set())
    if found is None:
        return None
    return (f"a rule checked at commit reads only its entity's own attributes, and it reads {found}, which the "
            f"commit that writes the entity does not determine")


def evaluate_rule(constraint: Mapping, record, reader, *, what: str = "An operational rule") -> bool:
    """Whether the rule ``constraint`` holds on ``record`` (its tree evaluated with ``reader``, which the caller set
    up): only ``True`` holds; anything else, a refusal of the expression language or of the reader included, is a
    violation.  A closed store or a dangling reference (``ProtoClosedError``, ``ProtoReferenceError``) is a failure
    of the store, not of the rule, and propagates.  The one
    entry point that evaluates an operational rule: refused with ``ProtoUnexpectedError`` when the thread holds the
    space root (P-C); ``what`` names the caller in that error (the install audit of an enforced invariant evaluates
    it here too, :func:`proto_db.semantic.migrations.audit_install`)."""
    check_not_holding_root(what)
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
    from .constraints import atoms_in_ends
    entities = model["entities"]
    items = list(items)
    tallies: dict = {}
    exemptions: dict = {}
    for cell in sorted(touched):
        record = touched[cell]
        type_name = getattr(type(record), "__type_name__", None)
        entity = entities.get(type_name) if isinstance(type_name, str) else None
        if entity is None or atoms_in_ends(entity):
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


# -- audits ---------------------------------------------------------------------------------------------------

def required_tree(name: str) -> list:
    """The one predicate of a required field ``name``: "the entity holds ``name``", a value that is neither absent nor
    nil (a default counts).  What the audit of ``<type>.<field>.required`` and a promotion that makes a field required
    evaluate (D77, D92)."""
    return ["!=", ["attr", name], ["const", None]]


def required_rule(model: Mapping, rule: str):
    """``(declaring type name, field element)`` when ``rule`` is ``<type>.<field>.required`` and ``<type>`` declares
    the current required field ``<field>`` (D92), else ``None``."""
    head, dot, last = rule.rpartition(".") if isinstance(rule, str) else ("", "", "")
    type_name, dot2, name = head.rpartition(".") if dot and last == "required" else ("", "", "")
    entity = model["entities"].get(type_name) if dot2 else None
    element = None if entity is None or "roles" in entity else next(
        (e for e in entity.get("attributes", ()) if e["name"] == name and "inherited_from" not in e), None)
    if element is None or element.get("kind", "field") != "field" or not element.get("required") \
            or element.get("retired"):
        return None
    return type_name, element


def required_constraint(type_name: str, element: Mapping) -> dict:
    """The rule a required field states, as ``describe`` lists it among the rules (D92): ``<field>.required``, a
    structural rule (a write refuses what breaks it) that :func:`audit` audits, since data stored before writes
    refused it may break it."""
    return {"name": f"{element['name']}.required", "kind": "required", "field": element["name"],
            "expression": {"ast": required_tree(element["name"])},
            "meaning": f"Every {element.get('inherited_from', type_name)} has a value for {element['name']}",
            "level": "structural",
            **({"inherited_from": element["inherited_from"]} if "inherited_from" in element else {})}


def _find_rule(model: Mapping, rule: str) -> tuple:
    """``(declaring type name, constraint)`` of the operational rule ``rule`` (``Type.constraint``) of ``model``.  A
    rule the catalog does not hold, a structural one (it refuses at commit, so there is nothing to audit) or one that
    cannot be checked is ``ProtoValidationError``."""
    from .constraints import atoms_in_ends, unenforced_reason
    type_name, _, name = rule.rpartition(".")
    entity = model["entities"].get(type_name)
    constraint = None if entity is None else next(
        (c for c in entity.get("constraints", ()) if c["name"] == name and "inherited_from" not in c), None)
    if constraint is None:
        raise ProtoValidationError(f"The semantic catalog holds no rule {rule!r} (Type.constraint)")
    relationship = atoms_in_ends(entity)
    if (reported_level(entity, constraint) if relationship else effective_level(constraint)) == "structural":
        raise ProtoValidationError(f"{rule!r} is a structural rule: the commit refuses what violates it, so there is "
                                   f"nothing to audit")
    if relationship:        # its atoms are audited (Task 22c): a rule through a role into another entity is not
        reason = unenforced_reason(entity, {**constraint, "enforced": True, "atoms_enforced": True})
    else:
        reason = unchecked_reason(entity, {**constraint, "level": "audited"})
    if reason is not None:
        raise ProtoValidationError(f"{rule!r} cannot be audited: {reason.replace('checked at commit', 'audited')}")
    return type_name, constraint


def atom_owner(model: Mapping, relationship: str):
    """``(owner type, end element)`` of the end that holds the atoms of ``relationship`` an audit reads: the inverse
    end of its first role with an inverse, on that role's target; ``None`` when no role has one (no end holds its
    atoms, so none is stored where a read reaches it)."""
    role = next((r for r in model["entities"][relationship]["roles"] if r.get("inverse")), None)
    if role is None:
        return None
    owner = role["target"]
    return owner, next(e for e in model["entities"][owner]["attributes"] if e["name"] == role["inverse"])


def atom_tally(constraint: Mapping, end: Mapping, records, operations, *, what: str) -> tuple:
    """``(checked, violators)`` of the rule ``constraint`` of a relationship over every atom the end ``end`` of the
    owners ``records`` (``(cell name, record)`` pairs) holds: each owner converted as the session reads it, each atom
    converted too and evaluated once, through :func:`evaluate_rule` (outside every lock, P-C; ``what`` names the
    caller), with ``operations``' reader.  ``violators`` names the owner of each violating atom.  The one evaluation
    of a relationship rule over stored atoms: the install audit and the audit of a rule (and so a promotion) use it."""
    from ..values import MutableObject
    from .constraints import _end_atoms
    seen, checked, violators = set(), 0, []
    with operations.reading():
        for cell, record in records:
            for atom in _end_atoms(operations._convert(record, MutableObject(cell)), end):
                if id(atom) in seen:
                    continue
                seen.add(id(atom))
                checked += 1
                if not evaluate_rule(constraint, operations._convert(atom), operations.reader, what=what):
                    violators.append(cell)
    return checked, violators


def _tally(rule: str, constraint: Mapping, version: int, cells, exempt: frozenset, reader) -> dict:
    """The audit report of ``rule`` over ``cells`` (``(cell name, record)`` pairs in code-point order of the name)."""
    checked = conforming = exempted = 0
    violators: list = []
    for cell, record in cells:
        if cell in exempt:
            exempted += 1
            continue
        checked += 1
        if evaluate_rule(constraint, record, reader):
            conforming += 1
        else:
            violators.append(cell)
    return {"rule": rule, "kind": "audit", "version": version, "checked": checked, "conforming": conforming,
            "exempted": exempted, "violators": violators[:REPORT_SAMPLE]}


def composition_operations(session, model: Mapping):
    """The entity operations of ``session`` (a session over a snapshot) with the composition ``model`` in place of the
    snapshot's: the stored records of that version read as the catalog ``model`` describes them (a defined concept or a
    computed attribute evaluated from ``model``'s expression).  What an audit over the composition a transaction will
    commit evaluates with (Task 22d)."""
    from .entities import Operations, Schema
    return Operations(session, session._source, Schema(model, session._closed_aliases(), session._retirements()))


def _evaluated_over(session, label: str, type_name: str, constraint: Mapping, exempt: frozenset,
                    model: Mapping | None = None) -> tuple:
    """``(report, the cell names read)`` of the rule ``constraint`` (named ``label`` in the report) over every
    entity of ``type_name`` or a subtype in the version of ``session``, a session over a snapshot, read through the
    snapshot's composition or, with ``model``, through that composition (:func:`composition_operations`).  The entities are
    found in the cells of the type family (:func:`proto_db.semantic.migrations.family_records`: an entity
    reclassified into the type lives in a cell named for a supertype of its own type), and the cell names read are
    every cell of the family, so that a reclassification into the type is a change of a cell read."""
    from .migrations import family_records
    snapshot = session._source
    if model is None:
        model, operations = session._verified(), session._operations()
    else:
        operations = composition_operations(session, model)
    names, records = family_records(model, type_name, snapshot)
    with operations.reading():
        report = _tally(label, constraint, snapshot.version, records, exempt, operations.reader)
    return report, names


def _audit_over(snapshot, rule: str) -> tuple:
    """``(report, the cell names audited)`` of ``rule`` over ``snapshot``, the committed version alone."""
    from .constraints import atoms_in_ends
    from .session import semantic
    session = semantic(snapshot)
    model = session._verified()
    required = required_rule(model, rule)
    if required is not None:                # a required field (D92): audited, as stored data may break it
        stored, own = session._statement_items()
        return _evaluated_over(session, rule, required[0], required_constraint(*required), exempted(stored + own, rule))
    type_name, constraint = _find_rule(model, rule)
    if atoms_in_ends(model["entities"][type_name]):      # an identified relationship's atoms are cells (D108)
        return _atoms_over(session, rule, type_name, constraint)
    stored, own = session._statement_items()
    return _evaluated_over(session, rule, type_name, constraint, exempted(stored + own, rule))


def _atoms_over(session, rule: str, relationship: str, constraint: Mapping, model: Mapping | None = None) -> tuple:
    """``(report, the cell names read)`` of the rule ``constraint`` of ``relationship`` over its stored atoms in the
    version of ``session``, a session over a snapshot (Task 22c): ``checked`` counts the atoms, a violator is the owner
    whose end holds a violating atom, and the cell names read are every cell of the owner type's family (a
    ``relate`` or ``unrelate`` writes an owner, so it conflicts what reads them, P5).  An atom has no cell, so no
    ``rule_exception`` exempts one."""
    from .migrations import family_records
    if model is None:
        model, operations = session._verified(), session._operations()
    else:
        operations = composition_operations(session, model)
    snapshot = session._source
    found = atom_owner(model, relationship)
    names, records = ([], []) if found is None else family_records(model, found[0], snapshot)
    checked, violators = (0, []) if found is None else atom_tally(
        constraint, found[1], records, operations, what=f"The audit of {rule!r}")
    return ({"rule": rule, "kind": "audit", "version": snapshot.version, "checked": checked,
             "conforming": checked - len(violators), "exempted": 0, "violators": sorted(set(violators))[:REPORT_SAMPLE]},
            names)


def _read_through(transaction, names) -> None:
    """Read the cell names and each cell of ``names`` through ``transaction``: ``CELL_NAMES`` and ``CELL``
    preconditions, so a creation, a removal or a change of one of them committed meanwhile conflicts its commit."""
    transaction.mutable_names()
    for name in names:
        transaction.get_mutable(name)


def audit_expression(session, label: str, type_name: str, tree, model: Mapping | None = None) -> dict:
    """The audit report (named ``label``) of the predicate ``tree`` over every entity of ``type_name`` or a subtype,
    as :func:`audit` computes one for a rule, in the transaction of ``session``: evaluated over the snapshot of the
    version the transaction read, outside every lock, and the cells read through the transaction.  Nothing is
    written; no entity is exempted.  The audit of a field a promotion makes required (D77).  With ``model``, the
    records are read through that composition (the one the transaction will commit)."""
    report, names = _evaluated_over(_unrecorded(session), label, type_name, {"expression": {"ast": tree}}, frozenset(),
                                    model)
    _read_through(session._transaction(), names)
    return report


def audit_direct(session, label: str, type_name: str, model: Mapping | None = None) -> dict:
    """The audit report (named ``label``) of "the entity is not of ``type_name`` itself" over every entity of the type
    or a subtype, as :func:`audit_expression` computes one: the audit that making a type abstract or complete needs
    (D84), whose violators are the entities of the type itself.  Nothing is written."""
    from .migrations import family_records
    unrecorded = _unrecorded(session)
    snapshot = unrecorded._source
    names, records = family_records(unrecorded._verified() if model is None else model, type_name, snapshot)
    violators = [cell for cell, record in records if getattr(type(record), "__type_name__", None) == type_name]
    _read_through(session._transaction(), names)
    return {"rule": label, "kind": "audit", "version": snapshot.version, "checked": len(records),
            "conforming": len(records) - len(violators), "exempted": 0, "violators": violators[:REPORT_SAMPLE]}


def key_rule(model: Mapping, rule: str):
    """``(relationship, key)`` when ``rule`` is ``<relationship>.key`` of a relationship of ``model`` that has a key
    (Task 21, D84), else ``None``."""
    type_name, dot, name = rule.rpartition(".") if isinstance(rule, str) else ("", "", "")
    entity = model["entities"].get(type_name) if dot and name == "key" else None
    if entity is None or "roles" not in entity or not entity.get("key"):
        return None
    return type_name, list(entity["key"])


def _key_audit_over(session, rule: str) -> tuple:
    """``(report, the cell names read)`` of the key ``rule`` (``<relationship>.key``) in the version of ``session``, a
    session over a snapshot: its violators are the owners (the entities of the type family of the target of the key's
    first role) whose end holds two atoms with one value of the key
    (:func:`proto_db.semantic.constraints.key_violators`)."""
    from .constraints import key_violators
    from .migrations import family_records
    model = session._verified()
    relationship, key = key_rule(model, rule)
    owner = next(r for r in model["entities"][relationship]["roles"] if r["name"] == key[0])["target"]
    snapshot = session._source
    names, records = family_records(model, owner, snapshot)
    violators = key_violators(model, relationship, key, session._operations(), records)
    return ({"rule": rule, "kind": "audit", "version": snapshot.version, "checked": len(records),
             "conforming": len(records) - len(violators), "exempted": 0, "violators": violators[:REPORT_SAMPLE]},
            names)


def audit_key(session, rule: str, *, record: bool = True) -> dict:
    """Audit the key of a relationship (``rule`` ``<relationship>.key``; Task 21, D84) in the transaction of
    ``session``, as :func:`audit` audits a rule: over the snapshot of the version the transaction read, outside every
    lock, then the owners' cell names and cells read through the transaction (P5).  With ``record`` the commit stores
    the report under ``rule``.  A key a catalog stored before keys were enforced is described (``not_enforced``) until
    a promotion (``to={"key_enforced": True}``) audits it; an enforced key is structural and has nothing to audit
    (``ProtoValidationError``), as a structural rule."""
    unrecorded = _unrecorded(session)
    model = unrecorded._verified()
    found = key_rule(model, rule)
    if found is None:
        raise ProtoValidationError(f"The semantic catalog holds no relationship key {rule!r} (Relationship.key)")
    if model["entities"][found[0]].get("key_enforced") and record:
        raise ProtoValidationError(f"{rule!r} is an enforced key: the commit refuses what violates it, so there is "
                                   f"nothing to audit")
    report, names = _key_audit_over(unrecorded, rule)
    transaction = session._transaction()
    _read_through(transaction, names)
    if record:
        transaction._add_audit_report(rule, report)
    return report


def audit(session, rule: str) -> dict:
    """Audit ``rule`` (``Type.constraint``) over every stored entity of its type and subtypes, in the transaction of
    ``session``: the report (see the module docstring) is written under ``rule`` when the transaction commits, and
    returned.  It describes the **committed version the transaction read** and nothing else: the rule, the
    exceptions and the entities are those of that version, never the transaction's own pending writes or statements
    (a transaction that writes and audits reports the version it started from), so :func:`audit_at` of that version
    reproduces it exactly.  It runs over a read-only snapshot of that version, outside every lock, so the evaluation
    records no precondition; the transaction then reads ``mutable_names()`` and each cell of the type family
    (``CELL_NAMES`` and ``CELL`` preconditions), so a write that lands between the audit and the commit conflicts it.
    The entities audited are those of the rule's type or a subtype, wherever their cell is: one reclassified into the
    type from a cell named for a supertype is audited too (Task 17).  ``<relationship>.key`` audits a relationship's
    key that is not enforced (:func:`audit_key`).  ``<type>.<field>.required`` audits a required field (D92): a write
    refuses to leave it without a value, but an entity stored before that refusal may hold nil."""
    if key_rule(_unrecorded(session)._verified(), rule) is not None:
        return audit_key(session, rule)
    transaction = session._transaction()
    report, names = _audit_over(_unrecorded(session)._source, rule)
    _read_through(transaction, names)
    transaction._add_audit_report(rule, report)
    return report


def audit_at(snapshot, rule: str) -> dict:
    """The audit report of ``rule`` over ``snapshot`` (a ``Snapshot``), the same report :func:`audit` gives in a
    transaction that reads that version; nothing is written."""
    from .session import semantic
    session = semantic(snapshot)
    if key_rule(session._verified(), rule) is not None:
        return _key_audit_over(session, rule)[0]
    return _audit_over(snapshot, rule)[0]


def _unrecorded(session):
    """A session over a read-only snapshot of ``session``'s version (the session itself when it is one): what an
    evaluation reads through records no precondition (D73)."""
    from ..transactions import Snapshot
    from .session import semantic
    source = session._source
    if isinstance(source, Snapshot):
        return session
    return semantic(source.database.snapshot_at(source.snapshot_ref))


# -- model examples ---------------------------------------------------------------------------------------------

def verify_model(model: Mapping) -> list:
    """The examples of the rules of ``model`` that do not behave as the rule states, one ``{"rule", "example",
    "expected": "conforming" | "violating", "got": bool}`` each, in rule order, the conforming examples first.  Each
    example (an attribute name -> value map) is evaluated as a record of the rule's type, without the database: a
    rule that reads beyond the record's own attributes judges an example as ``False``, as :func:`evaluate_rule`
    does for any refusal."""
    from .expressions import Reader
    found = []
    for type_name, entity in sorted(model["entities"].items()):
        if "roles" in entity:
            continue
        for constraint in entity.get("constraints", ()):
            if "inherited_from" in constraint:
                continue
            for expected, examples in (("conforming", constraint.get("examples_conforming", ())),
                                       ("violating", constraint.get("examples_violating", ()))):
                for example in examples:
                    got = evaluate_rule(constraint, dict(example), Reader())
                    if got != (expected == "conforming"):
                        found.append({"rule": rule_name(type_name, constraint), "example": dict(example),
                                      "expected": expected, "got": got})
    return sorted(found, key=lambda item: (item["rule"], item["expected"] != "conforming"))


# -- query caveats ----------------------------------------------------------------------------------------------

def reported_level(entity: Mapping, constraint: Mapping) -> str:
    """The level of the rule ``constraint`` of the composed ``entity`` as ``describe`` reports it: :func:`effective_level`
    after marking what the engine cannot do, so that a rule that cannot be checked reads as ``described`` and an
    invariant declared enforced that this revision cannot enforce is not ``structural``.  The one level source of
    ``describe``, the verbalization, the reports and the caveats."""
    from .constraints import unenforced_reason
    marked = dict(constraint)
    if unenforced_reason(entity, constraint) is not None:
        marked["not_enforced"] = True
    if unchecked_reason(entity, constraint) is not None:
        marked["not_checked"] = True
    return effective_level(marked)


class Read(NamedTuple):
    """One read of a query tree's term (:func:`term_reads`): ``step`` read on ``type_name``, at ``path`` (the slash
    path of the tree's term), with ``element`` the composed element (``None`` when not declared).  ``steps`` is the
    ``attr`` path from the query's member to this read, or ``None`` when it is reached through an aggregate or a
    ``via`` (many members, no single path).  ``through`` is ``(type, element)`` of the computed attribute the tree's
    term reads and whose expression made this read, or ``None`` for a read the tree itself names."""
    type_name: str
    step: str
    path: str
    element: Mapping | None
    steps: tuple | None
    through: tuple | None


class _Reads:
    """The attribute and role reads of a query tree (:class:`Read`), each step of every ``attr`` path, ``via`` and
    aggregate ``over`` resolved to the type it is read on through the composed model.  A read of a computed
    attribute, an aggregate or a defined concept also reads what its expression reads, recorded under the path of
    the term that reads it (D88): the caveats of a query and the unit warnings of its diagnostics follow the
    expression's dependencies, so a tree that sums ``pipeline`` carries the caveats and the unit warning of the
    ``amount`` it adds up, as a tree that sums ``amount`` does."""

    def __init__(self, model: Mapping):
        self.entities = model["entities"]
        self.found: list = []
        self._expanding: set = set()
        self._through = None
        # (type, step) -> the reads of that element's expression, walked once per query (M3): steps relative to the
        # member the element is read on, ``through`` as if the element were the query's term.
        self._memo: dict = {}
        self._cuts = 0          # self-reads skipped while expanding: an expansion that cut one is never memoized

    def _target(self, type_name, step: str, path: str, prefix):
        """Record the read of ``step`` on ``type_name`` (reached by the ``attr`` steps ``prefix``, or ``None``) and
        return the type it reaches (``None`` when not known)."""
        if type_name is None:
            return None
        entity = self.entities.get(type_name, {})
        element = next((e for e in entity.get("attributes", []) + entity.get("roles", []) if e["name"] == step), None)
        steps = None if prefix is None else (*prefix, step)
        self.found.append(Read(type_name, step, path, element, steps, self._through))
        if element is not None and "expression" in element:
            if (type_name, step) in self._expanding:
                self._cuts += 1                             # an element read inside its own expression: never loop
            else:
                # Every read of the expression is the read of the query's term: its path is the term's, its
                # steps continue the term's, and it is read through the outermost computed element.
                through = self._through if self._through is not None else (type_name, element)
                self.found += [read._replace(
                    path=path, through=through,
                    steps=None if prefix is None or read.steps is None else (*prefix, *read.steps))
                    for read in self._expansion(type_name, step, element)]
        target = None if element is None else element.get("target")
        return target if target in self.entities else None

    def _expansion(self, type_name: str, step: str, element: Mapping) -> list:
        """The reads of the expression of the computed ``element`` (``step`` on ``type_name``), walked once per
        query: a dependency several computed elements share (a diamond) is expanded once, never once per path."""
        key = (type_name, step)
        if key in self._memo:
            return self._memo[key]
        found, through, cuts = self.found, self._through, self._cuts
        self.found, self._through = [], (type_name, element)
        self._expanding.add(key)
        try:
            self.walk(element["expression"]["ast"], "", type_name, ())
            reads = self.found
        finally:
            self._expanding.discard(key)
            self.found, self._through = found, through
        if self._cuts == cuts:
            self._memo[key] = reads     # complete whatever walk reached it: reusable anywhere in the query
        return reads

    def _via(self, node, path: str, current):
        origin = node[1]
        if origin[0] == "self":
            type_name = current
        elif origin[0] == "cell":
            type_name = origin[1].rsplit("#", 1)[0]
            type_name = type_name if type_name in self.entities else None
        else:
            type_name = None
        for role in node[2:]:
            type_name = self._target(type_name, role, path, None)
        return type_name

    def walk(self, node, path: str, current, prefix=()) -> None:
        """Record the reads of ``node`` at ``path`` on members of ``current``, reached by the ``attr`` steps
        ``prefix`` (``None``: through many members)."""
        if not isinstance(node, list) or not node or not isinstance(node[0], str):
            return
        op = node[0]
        if op == "attr":
            for step in node[1:]:
                current = self._target(current, step, path, prefix)
                prefix = None if prefix is None else (*prefix, step)
        elif op == "via":
            self._via(node, path, current)
        elif op in ("const", "root"):
            return
        elif op in ("sum", "count", "min", "max", "avg"):
            over = node[1]
            member = self._target(current, over, f"{path}/1", None) if isinstance(over, str) else \
                self._via(over, f"{path}/1", current) if over[0] == "via" else None
            for index, operand in enumerate(node[2:], start=2):
                self.walk(operand, f"{path}/{index}", member, None)
        else:
            for index, child in enumerate(node[1:], start=1):
                self.walk(child, f"{path}/{index}", current, prefix)


def _query_terms(tree: Mapping, *, select: bool) -> list:
    """``(slash path, term)`` of each term of the query ``tree`` that reads the members: its ``where``, its aggregate's
    operand, its ``group_by`` and ``order_by`` terms and, with ``select``, each selected path (``/select/<i>``)."""
    parts: list = []
    if tree.get("where") is not None:
        parts.append(("/where", tree["where"]))
    aggregate = tree.get("aggregate")
    if aggregate and len(aggregate) > 1:
        parts.append(("/aggregate/1", aggregate[1]))
    parts += [(f"/group_by/{i}", term) for i, term in enumerate(tree.get("group_by") or ())]
    parts += [(f"/order_by/{i}/0", term) for i, (term, _) in enumerate(tree.get("order_by") or ())
              if term != "aggregate"]
    if select:
        parts += [(f"/select/{i}", ["attr", *name.split(".")]) for i, name in enumerate(tree.get("select") or ())]
    return parts


def _tree_reads(model: Mapping, types, tree: Mapping, *, select: bool) -> "_Reads":
    """The reads (:class:`_Reads`) of the terms of ``tree`` (:func:`_query_terms`) over members of ``types``, resolved
    through ``model``: the one dependency walk of the rule caveats and the definition caveats."""
    reads = _Reads(model)
    for type_name in sorted(types):
        if type_name in model["entities"]:
            for path, term in _query_terms(tree, select=select):
                reads.walk(term, path, type_name)
    return reads


def term_reads(model: Mapping, type_name: str, term, path: str) -> list:
    """The :class:`Read` items of the query term ``term`` at ``path`` over members of ``type_name``, through the
    expressions of the computed attributes it reads (the one dependency walk of caveats and unit warnings)."""
    reads = _Reads(model)
    reads.walk(term, path, type_name)
    return reads.found


def query_caveats(model: Mapping, types, tree: Mapping, reports, write_reports) -> list:
    """The rule caveats of the query ``tree`` over members of ``types`` (type names): for each operational rule
    (``Type.constraint``) whose expression reads an attribute or role that the ``where``, ``aggregate``, ``group_by`` or
    ``order_by`` of the tree reads anywhere (through ``attr`` paths, ``via`` and aggregate operands, each step resolved
    to the type it is read on, and through the expression of every computed attribute, aggregate or defined concept a
    step reads, D88; a rule applies to reads on its type, its subtypes and its supertypes),
    ``{"kind": "rule", "rule", "level", "report": the rule's latest audit report or None, "paths": [the slash paths
    of the terms that read it]}``, plus ``"write_report"``, the report of the latest commit that found a violation of
    the rule since that audit (D99), when there is one; in rule-name order.  ``report`` None with no ``write_report``
    means: never audited, and no write has been found violating it.  The level is :func:`reported_level`.
    ``reports`` and ``write_reports`` are callables giving ``{rule: report}`` (the session's :meth:`reports` and
    :meth:`write_reports`), called only when a rule is found."""
    from .compose import subtypes
    from .expressions import dependencies
    reads = _tree_reads(model, types, tree, select=False)
    caveats: dict = {}
    for type_name, entity in sorted(model["entities"].items()):
        if "roles" in entity:
            continue
        related = None
        for constraint in entity.get("constraints", ()):
            if "inherited_from" in constraint:
                continue
            level = reported_level(entity, constraint)
            if level == "structural":
                continue
            names = dependencies(constraint["expression"]["ast"])
            if related is None:
                related = subtypes(model, type_name) | {n for n in model["entities"] if type_name in subtypes(model, n)}
            paths = [read.path for read in reads.found if read.type_name in related and read.step in names]
            if paths:
                caveats[rule_name(type_name, constraint)] = {
                    "kind": "rule", "rule": rule_name(type_name, constraint), "level": level, "report": None,
                    "paths": list(dict.fromkeys(paths))}
    if not caveats:
        return []
    latest = reports()
    written = write_reports()
    return [{**caveats[rule], "report": latest.get(rule),
             **({"write_report": written[rule]} if rule in written else {})} for rule in sorted(caveats)]


# -- definition changes (issue #8, D105) ------------------------------------------------------------------------

#: The fields of a composed attribute or role that :func:`definition_changes` does **not** compare (D105, fix round 1).
#: Every other field is compared, so a field a later revision adds counts as part of the definition until it is
#: listed here (fail closed).  Presentation, which changes how an element is shown and never what a value is or how
#: it is computed: ``label`` and ``help`` (texts for people), ``synonyms`` (words that match it), ``examples``
#: (sample values), ``group`` and ``order`` (where a form shows it).  Identification and storage, which a rename or a
#: change of storage changes without changing what is read (the element is paired across the two catalogs by them):
#: ``name``, ``aliases`` (the names a rename left), ``storage`` (the storage key; a change of type that moves it also
#: changes ``value_type``, which is compared) and ``inherited_from`` (the type that declared it; the caveat names the
#: type it is read on when the copy differs).  ``provenance`` (who contributed) also lists the ids of the statements
#: that composed into the element, a ``pref_label`` included, so it is compared only for an element whose
#: implementation the catalog does not hold (a computed attribute in Python only, no ``expression``), and then only by
#: its module entries (fix round 3): a module that restates it supplies a new callable, the one trace of a new
#: implementation; a statement never does.  A module that restates only the label of such an attribute still counts.
PRESENTATION_FIELDS = frozenset({"label", "help", "synonyms", "examples", "group", "order"})
#: Governance (D105, fix round 2): fields that change who may read a value, how it is presented, or whether and how
#: strongly writes are checked, never what a stored or computed value means or which members a query counts.
#: ``sensitivity`` (who may read it), ``certification`` (who vouches for it), ``deprecated`` (advice to stop using it),
#: ``caveats`` (prose shown with it), ``required`` (whether a write must give it), ``transitions`` (which changes of
#: value a write may make), ``indexed`` (a physical access path), ``on_delete`` (what a write does when the target of
#: a role is deleted; it never redefines a stored value), and the enforcement and level markers (``enforced``, ``level`` and the ``*_enforced``
#: markers: whether a commit checks a declaration).  ``ext`` stays compared: its content is not known to the engine,
#: so it may change what a value means (fail closed).
GOVERNANCE_FIELDS = frozenset({"sensitivity", "certification", "deprecated", "caveats", "required", "transitions",
                               "indexed", "on_delete", "enforced", "level", "value_type_enforced", "values_enforced", "key_enforced",
                               "keys_enforced", "atoms_enforced", "invariants_enforced", "value_types_enforced"})
IDENTITY_FIELDS = frozenset({"name", "aliases", "storage", "inherited_from", "provenance"})


def _norm(value):
    """``value`` in a form two catalogs compare equal in: a stored catalog's frozen containers and tuples, and a
    composed one's lists and dicts, alike."""
    if isinstance(value, Mapping):
        return {key: _norm(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_norm(item) for item in value]
    return value


def definition_of(element: Mapping) -> dict:
    """The compared fields of ``element`` (every field but :data:`PRESENTATION_FIELDS`, :data:`GOVERNANCE_FIELDS` and
    :data:`IDENTITY_FIELDS`),
    normalized; for a computed attribute without an ``expression`` (Python only), the module entries of its
    ``provenance`` too (never the ids of the statements that composed into it, which a label alone adds)."""
    from .statements import is_statement_id
    out = {key: _norm(value) for key, value in element.items()
           if key not in PRESENTATION_FIELDS and key not in GOVERNANCE_FIELDS and key not in IDENTITY_FIELDS}
    if element.get("kind") in ("computed", "computed_stored") and "expression" not in element:
        out["provenance"] = [entry for entry in _norm(element.get("provenance") or ())
                             if not is_statement_id(entry)]
    return out


def _element(entities: Mapping, type_name: str, name: str, aliases=()):
    """The attribute or role of ``type_name`` named ``name`` in ``entities``, else the one whose ``aliases`` (the names a
    rename left, D78) hold ``name`` or one of ``aliases``; ``None`` when there is none."""
    entity = entities.get(type_name)
    if entity is None:
        return None
    elements = entity.get("attributes", []) + entity.get("roles", [])
    found = next((e for e in elements if e["name"] == name), None)
    if found is None:
        wanted = {name, *aliases}
        found = next((e for e in elements if not wanted.isdisjoint(e.get("aliases", ()))), None)
    if found is None and aliases:
        found = next((e for e in elements if e["name"] in aliases), None)
    return found


def qualified_definitions(entities: Mapping, items: Iterable[Mapping]) -> dict:
    """``{(type, element name): [(qualifiers, value), ...]}``: the ``definition`` statements in force among ``items``
    that state qualifiers (spec section 4.6), by the element their subject names in ``entities``, each as comparable
    data in a stable order.  What the aspect ``qualified_definitions`` of :func:`definition_changes` compares."""
    from .statements import in_force, plain, resolve_subject
    found: dict = {}
    for item in in_force(items):
        if item["kind"] != "definition" or not item.get("qualifiers"):
            continue
        resolved = resolve_subject(entities, item["subject"])
        if resolved is None or resolved[1] is None:
            continue
        entry = (sorted(plain(dict(item["qualifiers"])).items()), sorted(plain(dict(item["value"])).items()))
        found.setdefault((resolved[0], resolved[2]), []).append(entry)
    return {key: sorted(values, key=repr) for key, values in found.items()}


def _qualified_on(model: Mapping, qualified: Mapping, type_name: str, name: str) -> list:
    """The qualified definitions (:func:`qualified_definitions`) that reach the copy of ``name`` on ``type_name``: those
    stated on the type itself or on one of its supertypes."""
    from .compose import subtypes
    out = []
    for (owner, element), entries in qualified.items():
        if element == name and owner in model["entities"] and type_name in subtypes(model, owner):
            out += entries
    return sorted(out, key=repr)


class DefinitionChange(NamedTuple):
    """One element a query reads whose definition differs between two catalogs (:func:`definition_changes`):
    ``element`` its ``"Type.name"`` (its current name, on the type that declares it, or on the type it is read on when
    that type's copy of it is what differs), ``changed`` the fields that differ, sorted, by their catalog names
    (``qualified_definitions`` for the qualified definitions in force; ``["added"]`` or ``["removed"]`` when only one
    catalog has it), ``paths`` the slash paths of the query's terms that read it, and ``keys`` the ``(type, name)`` the
    element is known by in either catalog, by which the statements about it are found."""
    element: str
    changed: list
    paths: list
    keys: frozenset


def _from_reads(reads: "_Reads", tree: Mapping) -> None:
    """Record, in ``reads``, the role steps of a ``via`` origin from a cell whose name gives its type (R260), each at
    ``/from/<i>`` (the index of the step in the ``from`` list)."""
    origin = tree.get("from")
    if not (isinstance(origin, list) and len(origin) > 2 and origin[0] == "via" and isinstance(origin[1], list)
            and origin[1][:1] == ["cell"] and isinstance(origin[1][1], str)):
        return
    type_name = origin[1][1].rsplit("#", 1)[0]
    type_name = type_name if type_name in reads.entities else None
    for index, role in enumerate(origin[2:], start=2):
        type_name = reads._target(type_name, role, f"/from/{index}", None)


def _counterpart(home: Mapping, other: Mapping, home_qualified: Mapping, type_name: str, element: Mapping):
    """``(type, copy)``: for ``element``, the inherited copy on ``type_name``, a type the catalog ``home`` has and the
    catalog ``other`` lacks, the supertype it is compared through and that supertype's copy in ``other`` (``None`` when
    ``other`` has none).  The supertypes are taken in the C3 order of ``type_name`` in ``home`` (the order composition
    resolves them in), among those ``other`` has too: the first whose copy in ``home`` is the same definition, with the
    same qualified definitions, as ``element`` (the one it was inherited from, even past a nearer supertype that has a
    different copy, as under multiple inheritance); failing that, the first that has the element (the type restates
    it, a change named on it); ``(type_name, None)`` when none has it."""
    from .compose import linearization
    name, aliases = element["name"], tuple(element.get("aliases", ()))
    lineage = [t for t in linearization(home, type_name)[1:] if t in other["entities"]]
    mine = (definition_of(element), _qualified_on(home, home_qualified, type_name, name))
    copies = [(t, _element(home["entities"], t, name)) for t in lineage]
    copies = [(t, copy) for t, copy in copies if copy is not None]
    for t, copy in copies:
        if (definition_of(copy), _qualified_on(home, home_qualified, t, copy["name"])) == mine:
            return t, _element(other["entities"], t, name, aliases)
    if copies:
        return copies[0][0], _element(other["entities"], copies[0][0], name, aliases)
    return type_name, None


def definition_changes(model: Mapping, since_model: Mapping, types, tree: Mapping, qualified: Mapping,
                       since_qualified: Mapping) -> list:
    """The elements the query ``tree`` over members of ``types`` reads whose definition differs between the catalog
    ``since_model`` and the catalog ``model`` it reads, as :class:`DefinitionChange` items in element-name order (D105).

    The reads are the dependency walk of the rule caveats (:class:`_Reads`, D88: the ``where``, the aggregate's
    operand, ``group_by`` and ``order_by`` terms, here the selected paths and the role steps of a ``via`` origin too,
    through the expression of every computed attribute, aggregate or defined concept a step reads), walked over
    **both** catalogs and united, on every type a member may have (each of ``types`` and its subtypes in either
    catalog), so an element only one catalog declares, one only the earlier expression read, and a subtype's own
    restatement of an inherited element are compared too.  On a type only one catalog has (a subtype added or
    removed), an inherited copy is compared with the other catalog's copy on the supertype it takes it from
    (:func:`_counterpart`), so adding an empty subtype changes nothing, and the type's own elements count as added or removed.  An element is paired across the two catalogs by its name on
    the type it is read on, or by a name a rename left (its ``aliases``).  Every field is compared but the presentation
    and identity ones (:func:`definition_of`), and the qualified definitions in force that reach it (``qualified`` and
    ``since_qualified``, from :func:`qualified_definitions`)."""
    from .compose import subtypes
    members = set()
    for type_name in types:
        for current in (model, since_model):
            if type_name in current["entities"]:
                members |= subtypes(current, type_name)
    pairs: dict = {}
    for current in (model, since_model):
        reads = _tree_reads(current, members, tree, select=True)
        _from_reads(reads, tree)
        for read in reads.found:
            now = _element(model["entities"], read.type_name, read.step)
            then = _element(since_model["entities"], read.type_name, read.step,
                            () if now is None else tuple(now.get("aliases", ())))
            if now is None and then is not None:
                now = _element(model["entities"], read.type_name, then["name"])
            if now is None and then is None:
                continue
            # A type only one catalog has (a subtype added or removed, fix rounds 3 and 4): its inherited copy is
            # compared with the copy, in the other catalog, of the supertype it takes that copy from
            # (:func:`_counterpart`), so an element inherited unchanged is no change; its own elements (no
            # ``inherited_from``) count as added or removed.
            now_type = then_type = read.type_name
            if read.type_name not in since_model["entities"] and now is not None and now.get("inherited_from"):
                then_type, then = _counterpart(model, since_model, qualified, read.type_name, now)
            elif read.type_name not in model["entities"] and then is not None and then.get("inherited_from"):
                now_type, now = _counterpart(since_model, model, since_qualified, read.type_name, then)
            key = (read.type_name, (now or then)["name"])
            entry = pairs.setdefault(key, [now, then, [], now_type, then_type])
            entry[2].append(read.path)

    def same_as_owner(type_name, name, element, catalog, other_name) -> bool:
        owner = element.get("inherited_from")
        if owner is None:
            return True
        copy = _element(catalog["entities"], owner, other_name)
        return copy is not None and definition_of(copy) == definition_of(element)

    found: dict = {}
    for (type_name, name), (now, then, paths, now_type, then_type) in pairs.items():
        keys = {(type_name, name)}
        keys |= {(e.get("inherited_from", on), e["name"]) for e, on in ((now, now_type), (then, then_type))
                 if e is not None}
        keys |= {(type_name, e["name"]) for e in (now, then) if e is not None}
        if now is None or then is None:
            changed = ["removed" if now is None else "added"]
        else:
            ours, theirs = definition_of(now), definition_of(then)
            changed = sorted(field for field in set(ours) | set(theirs) if ours.get(field) != theirs.get(field))
            if _qualified_on(model, qualified, now_type, now["name"]) != \
                    _qualified_on(since_model, since_qualified, then_type, then["name"]):
                changed.append("qualified_definitions")
        if not changed:
            continue
        declared = now if now is not None else then
        # Named on the type that declares it, unless this type's copy differs from the declaring type's (a subtype's
        # own restatement): then on the type it is read on, where its definition changed.
        inherited = all(same_as_owner(on, name, e, c, e["name"])
                        and _qualified_on(c, q, on, e["name"]) ==
                        _qualified_on(c, q, e.get("inherited_from", on), e["name"])
                        for e, c, q, on in ((now, model, qualified, now_type),
                                            (then, since_model, since_qualified, then_type))
                        if e is not None)
        owner = declared.get("inherited_from", type_name) if inherited else type_name
        element = f"{owner}.{declared['name']}"
        entry = found.get(element)
        if entry is None:
            found[element] = DefinitionChange(element, sorted(set(changed)), list(dict.fromkeys(paths)),
                                              frozenset(keys))
        else:
            found[element] = DefinitionChange(element, sorted(set(entry.changed) | set(changed)),
                                              list(dict.fromkeys(entry.paths + paths)), entry.keys | keys)
    return [found[element] for element in sorted(found)]
