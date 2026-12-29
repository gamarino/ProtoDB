"""Diagnostics of a query tree against the catalog (spec section 8.2; D80): what the agent-facing ``check_query``
says before a query is run.

:func:`diagnose` reads the tree and the catalog of a :class:`~proto_db.semantic.session.SemanticSession` and
answers a list of findings, each ``{"code", "severity", "path", "element", "catalog", "repair"}``:

- ``path`` is the slash path of the node in the tree (``"/where/1"``; the tree's keys and list indexes);
- ``element`` is ``"Type.name"``, the catalog element involved;
- ``catalog`` holds what the catalog says about it, among ``meaning``, ``cardinality``, ``unit``, ``values``,
  ``level`` and ``caveats``;
- ``repair`` is a suggested change.

The codes are :data:`DIAGNOSTIC_CODES`:

``mixed_units`` (error, or a warning that the unit is not checked)
    A ``sum``, ``min``, ``max`` or ``avg`` term reads an attribute whose ``unit`` is ``<dimension>:<path>``,
    where ``<path>`` reaches an attribute of the member, and within one group (the whole answer when the query
    is not grouped) that attribute takes more than one value.  The values are found by one probing query on
    the session's version.  A unit the catalog cannot check is never passed in silence (Task 22f, ruling 7): it
    is a ``warning`` whose repair starts ``"unit not checked: "``, given when ``<path>`` reaches an entity, not an
    attribute, and the members of a group reach more than one such entity (the catalog does not state an
    entity's unit, such as a company's currency; members that reach one entity share its unit, which is a
    check), when ``<path>`` is not a path of the attribute's type (the catalog cannot say what each value is
    in), and when the probing query fails.  An aggregate term that reads a computed attribute declaring no unit of
    its own is judged by the units of the attributes its expression reads (D88: the dependency walk of the caveats,
    :func:`~proto_db.semantic.rules.term_reads`); one read through many members of it is a ``unit not checked``
    warning, since one probe cannot group its values.  A query that is not checked carries these findings beside its
    rows, never refused, probed through the query's own session so that they judge the data its rows read
    (:func:`unit_findings`; Task 22m, D102).
``undeclared_value`` (error when the filter can never match, else a warning)
    A comparison or ``in`` of an attribute that declares its ``values`` against a constant outside them (nil is never
    outside: it is how a field without a value reads).  When the list is enforced (the field names an enforced
    enumeration, :func:`~proto_db.semantic.compose.values_enforced`), no stored value lies outside it, so no stored
    value equals the constant.  An ``==`` with it, or an ``in`` whose every constant lies outside, then never holds;
    when the filter requires it (it is the ``where``, or one of its ``and`` conjuncts), the whole filter can never
    match, whatever is stored: an error, and every query over the catalog refuses the tree before anything is read
    (:func:`refuse_before_reading`).  Any other term still leaves the answer to the data (``!=``, an ordering, an
    ``in`` that also lists a declared value, a term under ``or`` or ``not``, a term outside the ``where``): a
    warning.  When the list is only described, a stored value may lie outside it: a warning.  A warning is
    carried in ``diagnostics`` beside the rows of every query answer, so a 0 is never silent (Task 22k, ruling 3;
    round 1).
``wrong_direction`` (error)
    A ``via`` or ``attr`` step the current type ``T`` does not declare, which is a role of some type ``U`` whose
    target is ``T``: the ``repair`` names ``T``'s inverse role of it.
``many_step`` (error)
    An ``attr`` path step, not the last, through a ``many`` or ``1..*`` end.  A query refuses the same step
    before reading, with the same text (:func:`~proto_db.semantic.entities.many_step_refusal`).
``caveat`` (warning)
    A term reads an attribute that carries ``caveats``.
``wrong_kind`` (error)
    An operator applied to declared kinds it cannot take (Task 22h, D93; :func:`~proto_db.semantic.kinds.query_refusals`):
    a comparison of two terms whose declared kinds are never equal or ordered (a date with a text; D28 makes it false
    for every value), arithmetic, ``sum`` or ``avg`` over a kind other than int and decimal, ``and``, ``or`` or
    ``not`` over a value that is not a boolean, an ``in`` whose list of constants holds a kind its term never equals.
    Static, from the declared kinds only: the finding never depends on
    what is stored.  Its ``catalog`` adds the element's ``value_type``.  Every query over the catalog refuses such a
    tree before anything is read (:func:`refuse_before_reading`: a program's ``SemanticSession.query`` and the
    agent's alike).

``not_computed`` (error)
    An ``attr`` step the type does not declare, which a qualified defined concept in force defines on that type, a
    supertype or a subtype: one stored before such statements were refused (D101).  Queries read the model without
    qualifiers, so no query computes it; a query refuses the tree (the refusal says the same), and the repair is to
    retract the concept and state it again without qualifiers.  Or one that two defined concepts in conflict define
    (in force at the same specificity with different expressions, so the composition applies neither; D130): the
    repair names the statements, and is to replace one with a reason or retract one.  Its ``catalog`` is empty: the
    model declares no such element.

:func:`before_reading` gives the static findings alone (``wrong_kind`` and ``undeclared_value``), with no probing
query, so nothing is read but the catalog: the one check every query runs before reading.

Diagnostics are advisory and never widen a transaction's conflict surface: the probing query of ``mixed_units``
runs on a read-only snapshot of the session's version, so a session over a transaction records no read (D73) and
the probe does not see the transaction's own uncommitted writes (nor its pending module installs).  The unit
findings a plain query carries are the exception (:func:`unit_findings`): they sit beside rows the query read through
the transaction, so their probe reads through it too, and enters its read set as the query does.  The agent
interface (:func:`proto_db.agent.operations.check_query`) screens the tree for withheld attributes before
calling this, and drops any finding about a withheld element; this function judges the catalog, not
sensitivity.

Only what the catalog declares is judged; a path whose type is not known (a root origin, a step after a field) is
not followed further, so a finding is never a guess.  Nothing is written, and a probing query that fails is
skipped (the query itself reports its failure).
"""
from __future__ import annotations

from collections.abc import Mapping

from ..errors import ProtoDBError, ProtoValidationError
from ..refusals import refused
from .compose import values_enforced
from .entities import many_step_refusal, single_end

__all__ = ["DIAGNOSTIC_CODES", "diagnose", "before_reading", "refuse_before_reading", "unit_findings"]

DIAGNOSTIC_CODES = ("mixed_units", "undeclared_value", "wrong_direction", "many_step", "caveat", "wrong_kind",
                    "not_computed")

#: The catalog keys a finding reports about its element.
_CATALOG_KEYS = ("meaning", "cardinality", "unit", "values", "level", "caveats")
_COMPARISONS = frozenset({"==", "!=", "<", "<=", ">", ">="})
_AGGREGATES = frozenset({"sum", "min", "max", "avg"})


def _catalog(element: Mapping) -> dict:
    return {key: element[key] for key in _CATALOG_KEYS if key in element}


def _is_node(value) -> bool:
    return isinstance(value, list) and bool(value) and isinstance(value[0], str)


class _Diagnosis:
    """One run of :func:`diagnose`: the findings so far and the catalog they are judged against."""

    def __init__(self, session, tree: Mapping, *, probe_in_place: bool = False):
        self.session = session
        self._probe_session = session if probe_in_place else None
        self.schema = session._operations().schema
        self.tree = tree
        self.found: list = []
        self._seen: set = set()
        self.base = self._origin_type()

    @property
    def probe_session(self):
        """The session the probing queries run on, opened on first need (:meth:`_unrecorded`)."""
        if self._probe_session is None:
            self._probe_session = self._unrecorded(self.session)
        return self._probe_session

    @staticmethod
    def _unrecorded(session):
        """A session over a read-only snapshot of ``session``'s version (the session itself when it is one)."""
        from ..transactions import Snapshot
        from .session import semantic
        source = session._source
        if isinstance(source, Snapshot):
            return session
        return semantic(source.database.snapshot_at(source.snapshot_ref))

    # -- findings ---------------------------------------------------------------------------------------------

    def report(self, code: str, severity: str, path: str, owner: str, element: Mapping, repair: str,
               catalog: Mapping | None = None) -> None:
        name = f"{owner}.{element['name']}"
        if (code, path, name) in self._seen:
            return
        self._seen.add((code, path, name))
        self.found.append({"code": code, "severity": severity, "path": path, "element": name,
                           "catalog": {**_catalog(element), **(catalog or {})}, "repair": repair})

    def wrong_kinds(self) -> None:
        """Report each operator of the tree applied to declared kinds it cannot take (``wrong_kind``)."""
        from .kinds import query_refusals
        for path, why, repair, (owner, element) in query_refusals(self.schema.model["entities"], self.base, self.tree):
            declared = {"value_type": element["value_type"]} if "value_type" in element else {}
            self.report("wrong_kind", "error", path, owner, element, f"{why}; instead, {repair}", declared)

    # -- types ------------------------------------------------------------------------------------------------

    def _declared(self, type_name: str, step: str):
        """``(owner type, element)`` of the attribute or role ``step`` of ``type_name``, or of one of its
        subtypes when the type itself does not declare it; ``None`` when nobody does."""
        element = self.schema.element(type_name, step)
        if element is not None:
            return type_name, element
        for sub in sorted(self.schema.subtypes(type_name)):
            element = self.schema.element(sub, step)
            if element is not None:
                return sub, element
        return None

    def _wrong_direction(self, path: str, type_name: str, step: str) -> None:
        """Report ``step`` if it is a role of some type whose target is ``type_name`` (the roles that point at it)."""
        for owner in sorted(self.schema.model["entities"]):
            element = self.schema.element(owner, step)
            if element is None or element.get("target") is None or not self.schema.is_a(type_name, element["target"]):
                continue
            inverse = element.get("inverse")
            if inverse is None or self.schema.element(type_name, inverse) is None:
                continue
            self.report("wrong_direction", "error", path, owner, element,
                        f"{type_name} has no {step!r}; {owner}.{step} points at {type_name}, which reaches "
                        f"{owner} through its own role {inverse!r} (the inverse): follow {inverse!r} instead")

    def _not_computed(self, path: str, type_name: str, step: str) -> None:
        """Report ``step``, which ``type_name`` does not declare, when a qualified defined concept in force defines it
        on that type, a supertype or a subtype (one stored before such statements were refused, D101): no query
        computes it, since queries read the model without qualifiers."""
        subject = self.session._qualified_subject((type_name, step))
        if subject is None:
            conflict = self.session._conflicting_concept((type_name, step))
            if conflict is not None:
                from .session import conflicting_concept_reason
                owner, _, name = conflict["subject"].rpartition(".")
                self.report("not_computed", "error", path, owner, {"name": name},
                            f"{conflict['subject']} {conflicting_concept_reason(conflict)[3:]}")
            return
        owner, _, name = subject.rpartition(".")
        self.report("not_computed", "error", path, owner, {"name": name},
                    f"{subject} is defined only by a defined concept stated under qualifiers, which no query "
                    f"computes: queries read the model without qualifiers; retract it and state it again without "
                    f"qualifiers")

    def _origin_type(self):
        """The type of the members the ``from`` reaches, diagnosing its steps, or ``None`` when not known."""
        origin = self.tree["from"]
        of_type = self.tree.get("of_type")
        if origin[0] == "extent":
            if not self.schema.has(origin[1]):
                return None
            return of_type if isinstance(of_type, str) and self.schema.has(of_type) else origin[1]
        if origin[0] != "via" or origin[1][0] != "cell":
            return None
        type_name = origin[1][1].rsplit("#", 1)[0]
        if not self.schema.has(type_name):
            return None
        for index, step in enumerate(origin[2:], start=2):
            declared = self._declared(type_name, step)
            if declared is None:
                self._wrong_direction(f"/from/{index}", type_name, step)
                return None
            element = declared[1]
            if "target" not in element or not self.schema.has(element["target"]):
                return None
            type_name = element["target"]
        return of_type if isinstance(of_type, str) and self.schema.has(of_type) else type_name

    # -- paths ------------------------------------------------------------------------------------------------

    def resolve(self, path: str, steps: list):
        """Follow an ``attr``'s ``steps`` from the members' type, diagnosing them; ``(owner type, element)`` of
        the last step when it is known, else ``None``."""
        type_name = self.base
        last = None
        for index, step in enumerate(steps):
            if type_name is None or not isinstance(step, str) or step.startswith("@"):
                return None
            here = f"{path}/{index + 1}"
            declared = self._declared(type_name, step)
            if declared is None:
                self._wrong_direction(here, type_name, step)
                self._not_computed(here, type_name, step)
                return None
            owner, element = declared
            last = (owner, element)
            if index == len(steps) - 1:
                return last
            if "target" not in element or not self.schema.has(element["target"]):
                return None
            if not single_end(element):
                self.report("many_step", "error", here, owner, element, many_step_refusal(owner, step))
            type_name = element["target"]
        return last

    def walk(self, path: str, node, owners: dict, required: bool = False) -> None:
        """Walk the expression ``node`` found at ``path``: resolve its ``attr`` paths, check its comparisons and
        report its caveats.  ``owners`` collects ``path -> (owner, element, steps)`` of every attribute read;
        ``required`` is whether every member the query reads must satisfy ``node``: the ``where`` itself, or a term
        reached from it through ``and`` alone (never through ``or``, ``not`` or another operator)."""
        if not _is_node(node) or node[0] == "const":
            return
        if node[0] == "attr":
            found = self.resolve(path, node[1:])
            if found is not None:
                owner, element = found
                owners[path] = (owner, element, node[1:])
                if "caveats" in element:
                    self.report("caveat", "warning", path, owner, element,
                                f"read the caveat before relying on {owner}.{element['name']}: "
                                f"{element['caveats']}")
            return
        if node[0] in _COMPARISONS or node[0] == "in":
            self._check_values(path, node, required)
        for index, child in enumerate(node[1:], start=1):
            self.walk(f"{path}/{index}", child, owners, required and node[0] == "and")

    def _check_values(self, path: str, node: list, required: bool = False) -> None:
        """Report a comparison or ``in`` of an attribute with declared ``values`` against a constant outside them (nil
        excepted).  An error only when the values are enforced and the whole filter can never match, whatever is
        stored: the term is ``required`` (:meth:`walk`: the ``where`` or one of its ``and`` conjuncts) and is an ``==``
        with a constant outside them, or an ``in`` whose every constant lies outside them.  A warning otherwise: over
        described values (a stored value may lie outside them), and over enforced ones when the filter still depends
        on the data (``!=``, an ordering, an ``in`` that also lists a declared value, a term under ``or`` or ``not``,
        a term outside the ``where``), where the constant only matches no stored value (Task 22k)."""
        if len(node) != 3:
            return
        sides = [(node[1], node[2]), (node[2], node[1])] if node[0] in _COMPARISONS else [(node[1], node[2])]
        for index, (attr, other) in zip((1, 2) if node[0] in _COMPARISONS else (1,), sides):
            if not (_is_node(attr) and attr[0] == "attr" and _is_node(other) and other[0] == "const"):
                continue
            found = self.resolve(f"{path}/{index}", attr[1:])    # the walk's own report is the same finding (deduplicated)
            if found is None or "values" not in found[1]:
                continue
            owner, element = found
            constants = other[1] if node[0] == "in" and isinstance(other[1], (list, tuple)) else [other[1]]
            outside = [value for value in constants if value is not None and value not in element["values"]]
            if not outside:
                continue
            name, listed, written = (f"{owner}.{element['name']}", ", ".join(map(repr, element["values"])),
                                     ", ".join(map(repr, outside)))
            if not values_enforced(self.schema.model, element):
                self.report("undeclared_value", "warning", path, owner, element,
                            f"{name} takes only {listed}; {written} is not one of them, but the values are "
                            f"described, not enforced, so a stored value may still be {written}: the query runs; "
                            f"check the spelling, or compare with one of them")
            elif required and (node[0] == "==" or (node[0] == "in" and len(outside) == len(constants))):
                self.report("undeclared_value", "error", path, owner, element,
                            f"{name} takes only {listed}, and the values are enforced (no stored value lies outside "
                            f"them); {written} is not one of them, so this comparison can never hold, whatever is "
                            f"stored, and the filter requires it: compare with one of them")
            else:
                self.report("undeclared_value", "warning", path, owner, element,
                            f"{name} takes only {listed}, and the values are enforced (no stored value lies outside "
                            f"them); {written} is not one of them, so no stored value equals {written}: the query "
                            f"runs, and its answer depends on the data; check the spelling, or compare with one of "
                            f"them")

    # -- units ------------------------------------------------------------------------------------------------

    def _unit_path(self, owner: str, element: Mapping):
        """``(steps, reaches an entity)`` of the ``<path>`` of the element's ``<dimension>:<path>`` unit, or
        ``None`` when it has no such unit or the path is not known."""
        unit = element.get("unit")
        if not isinstance(unit, str) or ":" not in unit:
            return None
        steps = unit.split(":", 1)[1].split(".")
        type_name, found = owner, None
        for index, step in enumerate(steps):
            declared = self._declared(type_name, step) if type_name is not None else None
            if declared is None:
                return None
            found = declared[1]
            if index < len(steps) - 1:
                if "target" not in found or not self.schema.has(found["target"]):
                    return None
                type_name = found["target"]
        return steps, "target" in found

    def _distinct_per_group(self, group_by: list, term: list):
        """Whether, in some group of the probe, ``term`` takes more than one value; ``None`` when the probe
        fails (the unit is then not checked)."""
        probe = {key: self.tree[key] for key in ("from", "of_type", "where") if key in self.tree}
        probe |= {"aggregate": ["count"], "group_by": [*group_by, term]}
        try:
            rows = self.probe_session.query(probe)["rows"]
        except ProtoDBError:
            return None
        values: dict = {}
        for row in rows:
            *group, value = row["group"]
            values.setdefault(repr(group), set()).add(repr(value))
        return any(len(group) > 1 for group in values.values())

    def _derived(self, path: str, term) -> list:
        """``(path, owner, element, steps)`` of the attributes with a unit that ``term`` (at ``path``) reads through
        the expression of a computed attribute it names (:func:`~proto_db.semantic.rules.term_reads`, the walk the
        caveats follow), the computed attribute declaring no unit of its own (its unit, when it states one, is what
        its values are in).  ``steps`` is the path from the member to the attribute, ``None`` through many members."""
        from .rules import term_reads
        out = []
        for read in term_reads(self.schema.model, self.base, term, path):
            if read.through is None or read.element is None or "unit" in read.through[1]:
                continue
            unit = read.element.get("unit")
            if isinstance(unit, str) and ":" in unit:
                out.append((path, read.type_name, read.element, read.steps))
        return out

    def mixed_units(self, owners: dict) -> None:
        aggregate = self.tree.get("aggregate")
        if not aggregate or aggregate[0] not in _AGGREGATES:
            return
        group_by = list(self.tree.get("group_by") or ())
        reads = [(path, owner, element, steps) for path, (owner, element, steps) in owners.items()]
        if len(aggregate) > 1:
            reads += self._derived("/aggregate/1", aggregate[1])
        for path, owner, element, steps in reads:
            unit = element.get("unit")
            if not path.startswith("/aggregate") or not isinstance(unit, str) or ":" not in unit:
                continue
            name = f"{owner}.{element['name']}"
            found = self._unit_path(owner, element)
            if found is None:
                source = unit.split(":", 1)[1]
                self.report("mixed_units", "warning", path, owner, element,
                            f"unit not checked: {name} is in {unit!r}, and {source!r} is not a path of {owner}, so "
                            f"the catalog does not say which unit each value is in: check that the values share "
                            f"one, or filter to one")
                continue
            unit_steps, entity = found
            source = ".".join(unit_steps)
            if steps is None:
                self.report("mixed_units", "warning", path, owner, element,
                            f"unit not checked: {name} is in {unit!r} and is read through a computed attribute over "
                            f"many members, so one probe cannot group its values by {source}: check that they "
                            f"share one")
                continue
            mixed = self._distinct_per_group(group_by, ["attr", *steps[:-1], *unit_steps])
            if mixed is None:
                self.report("mixed_units", "warning", path, owner, element,
                            f"unit not checked: the values of {source} could not be read to check {name}'s unit "
                            f"{unit!r}")
            elif not mixed:
                continue
            elif entity:
                self.report("mixed_units", "warning", path, owner, element,
                            f"unit not checked: the unit depends on {source}, which the catalog does not state: "
                            f"check that every group's members share it, or group by it")
            else:
                self.report("mixed_units", "error", path, owner, element,
                            f"{name} is in {unit!r}, and a group holds more than one {source}: group by {source} "
                            f"(or filter to one)")

    # -- the tree ---------------------------------------------------------------------------------------------

    def run(self) -> list:
        if self.base is None:
            return self.found
        owners = self.walk_tree()
        self.wrong_kinds()
        self.mixed_units(owners)
        return self.found

    def walk_tree(self) -> dict:
        """Walk every term of the tree (:meth:`walk`), with no probing query; ``path -> (owner, element, steps)`` of
        every attribute read."""
        tree, owners = self.tree, {}
        if tree.get("where") is not None:
            self.walk("/where", tree["where"], owners, required=True)
        aggregate = tree.get("aggregate")
        if aggregate and len(aggregate) > 1:
            self.walk("/aggregate/1", aggregate[1], owners)
        for index, term in enumerate(tree.get("group_by") or ()):
            self.walk(f"/group_by/{index}", term, owners)
        for index, (term, _) in enumerate(tree.get("order_by") or ()):
            if term != "aggregate":
                self.walk(f"/order_by/{index}/0", term, owners)
        for index, name in enumerate(tree.get("select") or ()):
            self.walk(f"/select/{index}", ["attr", *name.split(".")], owners)
        return owners


def diagnose(session, tree: Mapping) -> list[dict]:
    """The diagnostics of the query ``tree`` against the catalog of ``session``'s version (see the module
    docstring); an empty list when the catalog finds nothing to say.  The tree is assumed well formed
    (:func:`~proto_db.semantic.entities.check_query`)."""
    return _Diagnosis(session, {k: v for k, v in tree.items() if k != "as_of"}).run()


#: The codes of the findings a query is judged by before anything is read (:func:`before_reading`).
_BEFORE_READING = ("wrong_kind", "undeclared_value")


def before_reading(session, tree: Mapping) -> list[dict]:
    """The static findings of the query ``tree`` against the catalog of ``session``'s version (see the module
    docstring): ``wrong_kind`` (an error) and ``undeclared_value`` (an error when the filter can never match over enforced
    values, else a warning), errors first.  No probing query: nothing is read but the catalog, and the findings never depend
    on what is stored.  The one check every query over the catalog runs before reading (:func:`refuse_before_reading`;
    Task 22h, D93; Task 22k).  The tree is assumed well formed."""
    diagnosis = _Diagnosis(session, {k: v for k, v in tree.items() if k != "as_of"})
    if diagnosis.base is None:
        return []
    diagnosis.found = []          # the origin's own findings (a wrong direction) are diagnose's to report
    diagnosis.walk_tree()
    diagnosis.wrong_kinds()
    found = [finding for finding in diagnosis.found if finding["code"] in _BEFORE_READING]
    return sorted(found, key=lambda finding: (finding["severity"] != "error", finding["code"] != "wrong_kind"))


def unit_findings(session, tree: Mapping) -> list[dict]:
    """The ``mixed_units`` findings of the query ``tree`` against the catalog of ``session``'s version, as
    :func:`diagnose` gives them (one computation: :meth:`_Diagnosis.mixed_units`), its probing query run through
    ``session`` itself, so the findings judge the data a query of the session reads, a transaction's own writes
    included (the probe's reads enter its read set as the query's do): what a query that is not checked carries
    beside its rows, never a refusal, so a sum across currencies is never a silent number (Task 22m, D102).  A query
    whose aggregate reads no unit (none, or ``count``) costs nothing here.  The tree is assumed well formed."""
    aggregate = tree.get("aggregate")
    if not aggregate or aggregate[0] not in _AGGREGATES:
        return []
    diagnosis = _Diagnosis(session, {k: v for k, v in tree.items() if k != "as_of"}, probe_in_place=True)
    if diagnosis.base is None:
        return []
    owners = diagnosis.walk_tree()
    diagnosis.found = []          # the walk's own findings are the before-reading check's and diagnose's to report
    diagnosis.mixed_units(owners)
    return diagnosis.found


#: How a refusal names the part of a query tree, as the engine's evaluation failures name it.
_PARTS = {"where": "the query's 'where'", "aggregate": "the query's aggregate", "group_by": "the query's 'group_by'",
          "order_by": "the query's 'order_by'"}


#: The refusal code (D113) of an error finding of :func:`before_reading`, by the finding's code.
_REFUSAL_CODES = {"wrong_kind": "query.wrong_kind", "undeclared_value": "query.undeclared_value",
                  "many_step": "query.many_step"}


def refuse_before_reading(session, tree: Mapping, keep=None) -> list[dict]:
    """Refuse (``ProtoValidationError``) the query ``tree`` when :func:`before_reading` finds an error (with ``keep``,
    the first one ``keep(finding)`` accepts): one behaviour for every query over the catalog, decided by the catalog
    before anything is read, so it never depends on what is stored (Task 22h, D93; Task 22k).  Return the warnings
    ``keep`` accepts (a comparison with a value outside the declared values that still depends on the data), which
    the answer carries.  The message
    names the part of the tree and its path and the repair: the terms by their paths and kinds, a constant of a
    ``wrong_kind`` as "a constant", never its value; an ``undeclared_value`` names the constant the tree itself
    wrote and the declared values.  It holds no stored value, so it is marked ``semantic_plain`` and an agent
    boundary reports it as it is."""
    warnings = []
    for found in before_reading(session, tree):
        if keep is not None and not keep(found):
            continue
        if found["severity"] == "error":
            part = found["path"].split("/")[1]
            error = ProtoValidationError(f"{_PARTS.get(part, f'the query part {part!r}')} at {found['path']}: "
                                         f"{found['repair']}")
            error.semantic_plain = True
            refused(error, _REFUSAL_CODES.get(found["code"], "query.invalid"),
                    field=found["element"].rpartition(".")[2] if found.get("element") else None)
            raise error
        warnings.append(found)
    return warnings
