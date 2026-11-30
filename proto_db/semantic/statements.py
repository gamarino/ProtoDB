"""Statements about the model: the single primitive of model evolution (spec section 4; decisions D74, D76).

A statement is an attributed record about an element of the model (:class:`~proto_db.catalog.atoms.Statement`,
alias 36), kept in the root ``__semanticStatements`` (a Dictionary from statement id to Statement).  It is
written once and never edited: a change is a new statement that ``supersedes`` it.

Lifecycle
    ``propose`` writes a statement ``proposed``.  ``accept`` writes one ``accepted`` with the proposal's
    content, superseding it; ``replace`` writes one ``accepted`` with a new value, superseding a statement in
    force; ``retract`` writes one ``retracted`` superseding a statement in force; ``withdraw`` writes one
    ``superseded`` that closes a proposal without accepting it.  A statement is **in force** when its status is
    ``accepted`` and no statement supersedes it (:func:`in_force`); a proposal is **open** while its status is
    ``proposed`` and none supersedes it.  ``accept``, ``replace`` and ``retract`` change the in-force set, so
    the acceptance policy is evaluated for them (:func:`run_accept_policy`, spec section 4.8); ``propose`` and
    ``withdraw`` change nothing anyone reads, and the policy never sees them.

Commit order (spec section 4.3)
    Each stored statement carries ``transaction`` (the version of the DatabaseRoot its commit produced) and
    ``sequence`` (its position in that commit), written by the engine under the root lock.  The composition
    folds the statements in force sorted by ``(transaction, sequence)``: a total order stored in the data, so
    every process and every language composes the same catalog from the same version.  Never the key order:
    ids are random.

Composition (:func:`compose_statements`)
    The composed catalog is the fold of the code modules (layer 1, :func:`~proto_db.semantic.compose.compose_modules`)
    and then the statements in force (layer 3) in commit order; layer 2, data extensions, arrives with the kind
    ``data_extension``.  Of the kinds this revision knows, ``definition`` composes into the ``meaning`` of its
    subject (the ``und`` text, else the text of the smallest language tag), and into the copies of an element
    its subtypes inherit unless a more specific type redefines that element's meaning, in the code or by a
    definition in force (the most specific element wins, whatever the commit order).  A statement composes
    only into free fields, and its id joins the composed element's ``provenance`` after the modules.  A qualified
    statement composes into no unqualified view (spec section 4.6).  The stored ``SemanticCatalog`` keeps the
    code layer as ``code_entities`` when it differs from the full composition, so a reader verifies the code
    layer against its own code and layer 3 against the stored statements (spec section 4.4).

The composition is engine code over catalog records: it runs at commit under the root lock and evaluates no
expression and no user code (P-C).  The acceptance policy is user code: it runs when the status-changing call
is made, outside every lock.
"""
from __future__ import annotations

import copy
import uuid
from collections.abc import Callable, Iterable, Mapping

from ..catalog.atoms import STATEMENT_ID, STATEMENT_STATUSES, STATEMENTS_ROOT, Statement, statement_problem
from ..catalog.model import record_item
from ..core.atom import Atom
from ..errors import ProtoCorruptionError, ProtoValidationError
from ..purity import check_not_holding_root

__all__ = ["STATUSES", "STATEMENT_KINDS", "STATEMENT_FIELDS", "new_statement_id", "check_statement", "in_force",
           "compose_statements", "default_accept_policy", "run_accept_policy", "statement_items",
           "statement_record", "statement_view", "is_statement_id", "POLICY_REFUSAL"]

#: The statuses of a statement, in lifecycle order.
STATUSES = STATEMENT_STATUSES
#: The kinds this revision reads (spec section 4.2): a kind is added with its reader, never before (S2).
STATEMENT_KINDS = frozenset({"definition"})
#: The fields of a statement, in the order of the record (``ext`` is kept, never returned).
STATEMENT_FIELDS = tuple(name for name in Statement._fields if name != "ext")
#: The message of a status change the acceptance policy refuses.
POLICY_REFUSAL = "the acceptance policy refuses this statement"
#: The element collections of a composed entity, in the order a subject's element name is looked up.
_ELEMENT_FIELDS = ("attributes", "roles", "intents", "constraints")


def new_statement_id() -> str:
    """A new statement id: ``stmt#`` and the 32 hexadecimal digits of a random UUID."""
    return "stmt#" + uuid.uuid4().hex


# -- subjects -------------------------------------------------------------------------------------------

def _resolve(entities: Mapping, subject: str):
    """``(type name, element field, element name)`` of ``subject`` in the composed ``entities``: a type
    (``(type, None, None)``) or an element of one (``Type.name``, looked up in its attributes, roles, intents
    and constraints, in that order); ``None`` when the model has no such element.  A subject that names a type
    is the type, even when it could also be read as ``Type.name`` of another type (a type ``a.B`` and an
    element ``B`` of a type ``a``)."""
    if subject in entities:
        return subject, None, None
    type_name, dot, name = subject.rpartition(".")
    entity = entities.get(type_name) if dot else None
    if entity is None or not name:
        return None
    for field in _ELEMENT_FIELDS:
        if any(element["name"] == name for element in entity.get(field, ())):
            return type_name, field, name
    return None


# -- checking -------------------------------------------------------------------------------------------

def _invalid(detail: str) -> ProtoValidationError:
    return ProtoValidationError(f"Invalid statement: {detail}")


def _check_language_map(kind: str, value) -> None:
    if not isinstance(value, Mapping) or not value:
        raise _invalid(f"the value of a {kind!r} statement is a non-empty map from language tag to text, not "
                       f"{value!r}")
    for tag, text in value.items():
        if type(tag) is not str or not tag or type(text) is not str or not text:
            raise _invalid(f"the value of a {kind!r} statement maps a language tag to its text; {tag!r}: "
                           f"{text!r} is not one")


#: The check of the value of each kind's statements that state one (``proposed`` and ``accepted``).
_VALUE_CHECKS: dict = {"definition": _check_language_map}


def check_statement(model: Mapping, item: Mapping) -> None:
    """Check the statement ``item`` (a mapping of its fields; ``transaction`` and ``sequence`` are not needed)
    against the composed catalog ``model``: its kind is one of :data:`STATEMENT_KINDS`, its subject an element of
    the model, its value of the kind's shape (for a ``proposed`` or ``accepted`` statement), its ``qualifiers``
    a map from ``str``, its ``evidence`` a sequence of ``str``, and a ``retracted`` or ``superseded`` statement
    has a non-empty ``reason``.  ``ProtoValidationError`` otherwise.  A replacement's reason is required by
    :meth:`~proto_db.semantic.session.SemanticSession.replace`, which knows it replaces."""
    if not isinstance(item, Mapping):
        raise _invalid(f"a statement is a mapping of its fields, not a {type(item).__name__}")
    kind = item.get("kind")
    if kind not in STATEMENT_KINDS:
        raise _invalid(f"unknown kind {kind!r}; this revision reads the kinds {sorted(STATEMENT_KINDS)}")
    status = item.get("status")
    if status not in STATUSES:
        raise _invalid(f"status {status!r} is not one of {list(STATUSES)}")
    subject = item.get("subject")
    if type(subject) is not str or _resolve(model["entities"], subject) is None:
        raise _invalid(f"the subject {subject!r} is not an element of the model (a type, or a type's attribute, "
                       f"role, intent or constraint: 'Type.name')")
    if status in ("proposed", "accepted"):
        _VALUE_CHECKS[kind](kind, item.get("value"))
    qualifiers = item.get("qualifiers")
    if qualifiers is not None and (not isinstance(qualifiers, Mapping)
                                   or any(type(key) is not str or not key for key in qualifiers)):
        raise _invalid(f"qualifiers is a map from a non-empty str to a value, not {qualifiers!r}")
    evidence = item.get("evidence", ())
    if isinstance(evidence, (str, bytes)) or not isinstance(evidence, Iterable) or any(
            type(ref) is not str or not ref for ref in evidence):
        raise _invalid("evidence is a sequence of references, each a non-empty str")
    reason = item.get("reason")
    if reason is not None and type(reason) is not str:
        raise _invalid(f"reason is a str, not a {type(reason).__name__}")
    if status in ("retracted", "superseded") and not reason:
        raise _invalid(f"a {status} statement states its reason")


# -- commit order and the in-force set ----------------------------------------------------------------

def _order(item: Mapping) -> tuple:
    """The commit order of ``item``: ``(transaction, sequence)``; a statement still pending in a transaction
    (``transaction`` ``None``) orders after every stored one, by its position."""
    transaction = item.get("transaction")
    return (transaction is None, transaction or 0, item["sequence"])


def _retires(closer: Mapping, forced: Mapping) -> bool:
    """Whether ``closer`` retires the statement it supersedes: a retraction or a withdrawal always does; an
    acceptance or a replacement only while it is itself in force (``forced``, decided for every later
    statement; spec section 4.7)."""
    if closer["status"] in ("retracted", "superseded"):
        return True
    return closer["status"] == "accepted" and forced.get(closer["id"], True)


def in_force(items: Iterable[Mapping]) -> list:
    """The statements of ``items`` in force, as copies, in commit order (``(transaction, sequence)``): a statement
    is in force when its status is ``accepted`` and no statement of ``items`` that retires it supersedes it.  A
    retraction retires its target; a replacement retires its target only while the replacement is itself in
    force, so retracting a replacement restores the statement it replaced, recursively along the chain (spec
    section 4.7).  Decided from the last statement in commit order back to the first, since a statement only
    supersedes an earlier one."""
    ordered = sorted(items, key=_order)
    closers: dict = {}
    for item in ordered:
        if item.get("supersedes") is not None:
            closers.setdefault(item["supersedes"], []).append(item)
    forced: dict = {}
    for item in reversed(ordered):
        forced[item["id"]] = item["status"] == "accepted" and not any(
            _retires(closer, forced) for closer in closers.get(item["id"], ()))
    return [dict(item) for item in ordered if forced[item["id"]]]


# -- composition ----------------------------------------------------------------------------------------

def _text(value: Mapping) -> str:
    """The text a ``definition`` composes: its ``und`` text, else the text of the smallest language tag."""
    return value["und"] if "und" in value else value[min(value)]


def _joined(item: dict, statement_id: str) -> None:
    provenance = item.setdefault("provenance", [])
    if statement_id not in provenance:
        provenance.append(statement_id)


def _namespace(field: str) -> str:
    """The namespace of the element collection ``field``: constraints have their own (spec section 5)."""
    return "constraint" if field == "constraints" else "element"


class _Precedence:
    """What decides which definition of an inherited element reaches a type (MVP precedence: the most specific
    element wins).  A definition of ``T.n`` reaches the copy of ``n`` in a type ``E`` whose linearization holds
    ``T`` only when no type before ``T`` in it (``E`` included) redefines the meaning of ``n`` in the code (an
    Extension of it states ``meaning`` for ``n``) or is the subject of a definition of ``n`` in force: a more
    specific declaration or statement is never overwritten by a less specific one, whatever the commit order."""

    def __init__(self, model: Mapping, entities: Mapping, statements: list):
        self._entities = entities
        self._linearizations: dict = {}
        self.specific = set()       # (type, namespace, element name): a code redefinition of its meaning
        for module in model.get("modules", {}).values():
            for extension in module.get("extensions", ()):
                for element in extension.get("elements", ()):
                    if "meaning" in element:
                        namespace = "constraint" if "scope" in element else "element"
                        self.specific.add((extension["extends"], namespace, element["name"]))
        for statement in statements:
            if statement["kind"] == "definition":
                resolved = _resolve(entities, statement["subject"])
                if resolved is not None and resolved[1] is not None:
                    self.specific.add((resolved[0], _namespace(resolved[1]), resolved[2]))

    def linearization(self, type_name: str) -> list:
        found = self._linearizations.get(type_name)
        if found is None:
            from .compose import linearization
            found = self._linearizations[type_name] = linearization({"entities": self._entities}, type_name)
        return found

    def reaches(self, type_name: str, namespace: str, name: str, owner: str) -> bool:
        """Whether a definition of ``type_name``'s element ``name`` reaches the copy of it in ``owner``."""
        if owner == type_name:
            return True
        lin = self.linearization(owner)
        if type_name not in lin:
            return False
        return not any((node, namespace, name) in self.specific for node in lin[:lin.index(type_name)])


def _compose_definition(entities: dict, statement: Mapping, precedence: _Precedence) -> None:
    """A ``definition`` sets the ``meaning`` of its subject; on an element, also of the copies of it in the
    subject type's subtypes that it reaches (:class:`_Precedence`)."""
    resolved = _resolve(entities, statement["subject"])
    if resolved is None:
        raise ProtoValidationError(f"The statement {statement['id']} is about {statement['subject']!r}, which is "
                                   f"not an element of the model")
    _check_language_map("definition", statement.get("value"))
    text = _text(statement["value"])
    type_name, field, name = resolved
    if field is None:
        targets = [entities[type_name]]         # entity-level fields are never inherited
    else:
        namespace = _namespace(field)
        targets = [element for owner, entity in entities.items() for element in entity.get(field, ())
                   if element["name"] == name and precedence.reaches(type_name, namespace, name, owner)]
    for target in targets:
        target["meaning"] = text
        _joined(target, statement["id"])


#: How each kind composes into the composed entities (a kind its readers read from the statements is absent).
_COMPOSERS: dict = {"definition": _compose_definition}


def compose_statements(code_model: Mapping, items: Iterable[Mapping]) -> dict:
    """The catalog model of ``code_model`` (its ``entities`` the composition of its modules, the code layer)
    with the statements of ``items`` in force folded into ``entities`` in commit order (see the module
    docstring).  ``code_entities`` holds the code layer when the result differs from it, and is absent
    otherwise.  A statement in force whose subject is not in the model, or whose value is malformed, is
    ``ProtoValidationError``.  ``code_model`` is not changed."""
    model = {key: copy.deepcopy(value) for key, value in code_model.items() if key != "code_entities"}
    code_entities = model["entities"]
    entities = copy.deepcopy(code_entities)
    # A qualified statement composes into a qualified view only (spec section 4.6).
    statements = [statement for statement in in_force(items) if not statement.get("qualifiers")]
    precedence = _Precedence(model, entities, statements)
    for statement in statements:
        composer = _COMPOSERS.get(statement["kind"])
        if composer is not None:
            composer(entities, statement, precedence)
    if entities != code_entities:
        model["entities"] = entities
        model["code_entities"] = code_entities
    return model


# -- the acceptance policy -------------------------------------------------------------------------------

def default_accept_policy(statement: Mapping, attribution: Mapping | None) -> bool:
    """The default acceptance policy (spec section 4.8): a status change is accepted when its commit is
    attributed and its attribution has no ``on_behalf_of`` (a person acting for themselves); acceptance by an
    agent acting for someone, or by an unknown writer, is refused.  Attribution is declared, not authenticated:
    the policy guards against mistakes, not against an adversary."""
    return attribution is not None and "on_behalf_of" not in attribution


def run_accept_policy(policy: Callable, statement: Mapping, attribution: Mapping | None) -> None:
    """Evaluate the acceptance policy ``policy`` (user code) on copies of ``statement`` and ``attribution``;
    anything but ``True`` is ``ProtoValidationError`` (:data:`POLICY_REFUSAL`).  Refused with
    ``ProtoUnexpectedError`` when the thread holds the space root: no user code runs there (P-C)."""
    check_not_holding_root("The acceptance policy")
    if policy(dict(statement), None if attribution is None else dict(attribution)) is not True:
        raise ProtoValidationError(POLICY_REFUSAL)


# -- the records -------------------------------------------------------------------------------------------

def _corrupt(detail: str) -> ProtoCorruptionError:
    return ProtoCorruptionError(f"Semantic root {STATEMENTS_ROOT!r}: {detail}")


def statement_items(root) -> list:
    """The statements of the ``__semanticStatements`` value ``root`` (``None``: none) as items: dicts of the
    fields each record holds (``evidence`` a list, ``qualifiers`` a dict, a record ``value`` its model item;
    ``ext`` is kept in the record, never returned), unordered.  An entry that is not a Statement, a key that is
    not its id, or a malformed record is ``ProtoCorruptionError``."""
    if root is None:
        return []
    out = []
    for key, record in root.items():
        if not isinstance(record, Statement):
            raise _corrupt(f"the entry {key!r} is a {type(record).__name__}, not a {Statement.__type_name__}")
        state = record._state()
        problem = statement_problem(state)
        if problem is not None:
            raise _corrupt(f"the entry {key!r}: {problem}")
        if key != state["id"]:
            raise _corrupt(f"the entry {key!r} holds the statement {state['id']!r}")
        item = {}
        for name in STATEMENT_FIELDS:
            if name not in state:
                continue
            value = state[name]
            if name == "evidence":
                value = list(value)
            elif name == "qualifiers":
                value = dict(value)
            elif name == "value" and isinstance(value, Atom):
                value = record_item(value, f"{STATEMENTS_ROOT}[{key!r}].value")
            item[name] = value
        out.append(item)
    check_supersessions(out)
    return out


def check_supersessions(items: Iterable[Mapping]) -> None:
    """Refuse (``ProtoCorruptionError``) a stored statement of ``items`` that supersedes a statement which is not
    among ``items`` or was not written before it: the supersession graph the engine writes points only back
    in commit order, which is what lets :func:`in_force` decide it from the last statement back."""
    items = list(items)
    order = {item["id"]: _order(item) for item in items}
    for item in items:
        target = item.get("supersedes")
        if target is not None and (target not in order or order[target] >= order[item["id"]]):
            raise _corrupt(f"the statement {item['id']!r} supersedes {target!r}, which is not a statement written "
                           f"before it")


def statement_record(item: Mapping, context) -> Statement:
    """The :class:`~proto_db.catalog.atoms.Statement` of the item ``item`` (with its ``transaction`` and
    ``sequence``), not yet saved, through ``context``.  No field is written empty: absent ``qualifiers``,
    ``evidence``, ``supersedes`` and ``reason`` are omitted."""
    fields = {}
    for name in STATEMENT_FIELDS:
        if name not in item or (item[name] is None and name != "value"):
            continue
        value = item[name]
        if name == "evidence":
            value = tuple(value)
            if not value:
                continue
        elif name == "qualifiers":
            value = dict(value)
            if not value:
                continue
        fields[name] = value
    return Statement(context=context, **fields)


def statement_view(item: Mapping) -> dict:
    """``item`` with every field of :data:`STATEMENT_FIELDS`: an absent one is ``None`` (``qualifiers`` an empty
    dict and ``evidence`` an empty list)."""
    out = {}
    for name in STATEMENT_FIELDS:
        default = {} if name == "qualifiers" else [] if name == "evidence" else None
        value = item.get(name, default)
        out[name] = dict(value) if name == "qualifiers" else list(value) if name == "evidence" else value
    return out


def is_statement_id(value) -> bool:
    """Whether ``value`` has the form of a statement id."""
    return type(value) is str and STATEMENT_ID.fullmatch(value) is not None
