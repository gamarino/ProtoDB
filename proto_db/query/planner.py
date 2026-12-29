"""The query planner (spec section 10, decision D37).

:func:`plan_query` turns a source (a collection, or a plan), an optional
predicate, an optional order and an optional window into a physical plan built
from the nodes of :mod:`proto_db.query.plans`.  The returned plan is exactly
what runs: ``plan.explain()`` describes the very node tree ``plan.execute()``
executes, and nothing in the query path catches an exception to fall back.

Invariants
----------
* Every predicate is honoured: each conjunct is answered either by an index
  access path or by a residual :class:`~proto_db.query.plans.Filter`; none is
  ever dropped, so ``execute()`` returns the same multiset as a full scan
  filtered by :func:`~proto_db.query.expressions.evaluate`.
* ``near[]`` terms have no per-element semantics; they are answered only by a
  ``VectorSearch`` over an index that supports them, never by a filter.  A
  ``near[]`` term no index supports, or one under a negation, raises
  ``ProtoNotSupportedError`` (no silent fallback).
* ``near(k) AND P`` (one bare ``near[]`` term with ``k`` and other conjuncts)
  means the k nearest among the elements satisfying P (ruling R27): P is the
  residual predicate of the ``VectorSearch`` (``where`` in ``explain()``),
  never a post-filter, and an index that cannot restrict its search
  (``supports_filtered``) raises ``ProtoNotSupportedError``.  A threshold-only
  ``near[]`` term keeps the post-filter (both readings are equal), and several
  ``near[]`` conjuncts or a ``near[]`` term inside a disjunction keep the set
  semantics below (Intersect/Union of the searches over the whole collection).
* Planning is a pure function of its arguments: collections are immutable
  versions and nothing is cached between calls.

Normalisation (:func:`normalize`)
---------------------------------
And/Or are flattened; a negation is pushed through And/Or by De Morgan, which
is exact because :func:`evaluate` is two-valued (every term answers True or
False; MISSING simply fails comparisons).  A negated term is never rewritten
into a complementary operator (D36 amendment: ``Not(x == 5)`` is not
``x != 5`` because MISSING satisfies only the former), with the single exact
exception ``Not(?N)`` -> ``?!N`` and ``Not(?!N)`` -> ``?N``.

Access paths and cost
---------------------
Costs are the D30/D36 estimates of the candidate plan trees themselves
(``plan.estimate().cost``), so the residual filter is charged by the D36
``Filter`` model: one unit per source row it evaluates.  For a conjunction the
candidates are: a full scan with every conjunct as residual; and, for each
conjunct with an access path, the cheapest such path with the other conjuncts
as residual.  A conjunct's access path is the cheapest plan among the indexes
whose ``supports(term)`` accepts it (a ``VectorSearch`` for ``near[]``), or,
for a disjunction, the ``Union`` of index-only plans of every branch.
Conjuncts that cannot be residual (they hold a ``near[]`` term) are always
answered by their access paths, combined by ``Intersect`` when there are
several (a single ``near[]`` term with ``k`` takes the other conjuncts as its
residual predicate instead, see the invariants).  An ``Intersect`` of an extra
index plan is never a candidate: under the D36 model ``Intersect(a, b)`` costs
``cost(a) + rows(a) + cost(b) + rows(b)``, never less than ``Filter(a, b)`` at
``cost(a) + rows(a)``.

A disjunction is planned as a ``Union`` only if every branch has an index-only
plan (each branch is a conjunction planned recursively on the base
collection) and the Union is cheaper than a scan filtered by the whole
disjunction; or when a branch holds a ``near[]`` term, which forces the Union
(branches without an index path are then a filtered scan).  The Union output
is in first-seen order, not in collection order; ``order_by`` makes the order
deterministic.  Union (max multiplicity) and Intersect (min multiplicity) by
element identity (D36) equal OR and AND over the base collection's multiset
because every source plan yields, for each identity, either all of its
occurrences in the collection or none of them.

Ties between candidates of equal cost prefer index-based plans over scans,
then the lexicographically smaller tuple of index names, so the choice is
deterministic.

Order and window
----------------
``order_by`` with a single key may use an index whose ``supports_order``
accepts the key (``IndexOrderedScan``, ascending or descending) with the whole
predicate as a residual filter on top, when that is cheaper than sorting the
planned result; otherwise a ``Sort`` node orders it.  The two orders are
equal up to the order of ties (D36).  With several keys a ``Sort`` is always
used.  ``limit``/``offset`` add a ``Limit`` node on top, after ordering.

Reads of a linked collection (spec sections 6 and 7, B4)
--------------------------------------------------------
Planning a query over a collection a transaction got from a root is a read of it, recorded
once the plan is built (so a result the query cache serves for that plan records the same).
The planner consults the index definitions: ``Unit(INDEX_DEFS)``.  A plan whose every access
path is a key-group lookup -- an EqualityIndex or RangeIndex answering ``==`` or ``in``, under
any Filter, Sort, Limit, Union or Intersect -- reads only those groups: one
``Unit(INDEX_GROUP, root, index=name, key=k)`` per key, expecting the group the base collection
holds.  A RangeIndex range scan (``<``, ``<=``, ``>``, ``>=``, ``between``) reads the range of
index keys it scans: one ``KeyRange(root, index, low, high, ...)`` (R67, R68).  A positional
window over a Dictionary scan (``limit``/``offset`` without an order) reads from the first key
to the window's last one: ``KeyRange(root, None, None, last, ...)``, or the whole collection
when the window reaches the end (``Dictionary._record_window``).  Any other plan (a scan,
``!=``, ``?!N``, an ordered or a vector scan) records the whole collection.  Planning itself
(estimates, index lookups) records nothing.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from ..collections.base import IndexedCollection
from ..collections.linking import (engine_reading, engine_reads, link_of, record_range, record_read, record_whole,
                                   unit_key)
from ..errors import ProtoNotSupportedError, ProtoValidationError
from ..indexing.keyed import _RANGE_OPS, KeyGroupIndex
from ..indexing.keyspec import KeySpec
from ..indexing.range import RangeIndex
from ..preconditions import Unit, UnitKind
from .expressions import And, Expression, Not, Or, PythonPredicate, iter_terms
from .plans import (CollectionScanPlan, Filter, IndexPlan, Intersect, Limit, QueryPlan, Sort, Union, VectorSearch,
                    ordered_index_scan)
from .terms import EQ, IN, IS_NONE, NEAR, NOT_NONE, Term

__all__ = ["plan_query", "normalize"]

_PRESENCE_COMPLEMENT = {IS_NONE: NOT_NONE, NOT_NONE: IS_NONE}


def normalize(expr: Expression) -> Expression:
    """Push negations through And/Or (De Morgan) and flatten; only ``Not(?N)``/``Not(?!N)`` become terms.

    A negated ``near[]`` term raises ``ProtoNotSupportedError``.
    """
    if not isinstance(expr, Expression):
        raise ProtoValidationError(f"normalize needs an Expression, not {expr!r}")
    return _normalize(expr, False)


def _normalize(expr: Expression, negate: bool) -> Expression:
    if isinstance(expr, Term):
        if not negate:
            return expr
        if expr.op in _PRESENCE_COMPLEMENT:
            return Term(expr.path, _PRESENCE_COMPLEMENT[expr.op])
        if expr.op == NEAR:
            raise ProtoNotSupportedError(f"A negated 'near[]' term cannot be planned ({expr!r}): there is no "
                                         f"per-element semantics to complement a vector search")
        return Not(expr)
    if isinstance(expr, PythonPredicate):
        return Not(expr) if negate else expr
    if isinstance(expr, Not):
        return _normalize(expr.operand, not negate)
    if isinstance(expr, (And, Or)):
        operands = [_normalize(o, negate) for o in expr.operands]
        junction = type(expr) if not negate else (Or if isinstance(expr, And) else And)
        return junction(*operands)
    raise ProtoValidationError(f"Cannot normalise {expr!r}")


def _has_near(expr: Expression) -> bool:
    return any(t.op == NEAR for t in iter_terms(expr))


def _is_knn(conjunct: Expression) -> bool:
    """True for a bare ``near[]`` term with ``k`` (its answer depends on which elements compete)."""
    return isinstance(conjunct, Term) and conjunct.op == NEAR and conjunct.value.k is not None


def _conjuncts(expr: Expression) -> list:
    """The conjuncts of ``expr`` without duplicates (And is idempotent), in order."""
    operands = expr.operands if isinstance(expr, And) else (expr,)
    return list(dict.fromkeys(operands))


def _conjunction(conjuncts: list) -> Expression:
    return conjuncts[0] if len(conjuncts) == 1 else And(*conjuncts)


@dataclass(frozen=True)
class _Candidate:
    """A candidate plan with what ranks it: its cost, whether it scans, and the indexes it uses."""

    plan: QueryPlan
    indexes: tuple = ()
    scans: bool = False
    cost: float = field(init=False)

    def __post_init__(self):
        object.__setattr__(self, "cost", self.plan.estimate().cost)

    @property
    def rank(self) -> tuple:
        """Cheapest first; on equal cost index-only plans first, then by index names."""
        return self.cost, self.scans, self.indexes

    def wrap(self, plan: QueryPlan) -> "_Candidate":
        """The same access path under a new top node."""
        return _Candidate(plan, self.indexes, self.scans)


def _best(candidates: list):
    return min(candidates, key=lambda c: c.rank) if candidates else None


def _merge_names(candidates) -> tuple:
    return tuple(sorted({name for c in candidates for name in c.indexes}))


class _Planner:
    """Plans expressions over one base plan and the indexes (name, index) of its collection."""

    def __init__(self, base: QueryPlan, indexes: list):
        self.base = base
        self.indexes = indexes

    def with_residual(self, candidate: _Candidate, residual: list) -> _Candidate:
        if not residual:
            return candidate
        return candidate.wrap(Filter(candidate.plan, _conjunction(residual)))

    def plan(self, expr: Expression) -> _Candidate:
        """The cheapest plan of a normalised expression."""
        return self.conjunction(_conjuncts(expr), require_index=False)

    def conjunction(self, conjuncts: list, *, require_index: bool):
        """The cheapest plan of the conjunction (with ``require_index``, only index-only plans; may be None)."""
        conjuncts = list(dict.fromkeys(conjuncts))
        access = [self.access(c) for c in conjuncts]
        forced = [i for i, c in enumerate(conjuncts) if _has_near(c)]
        for i in forced:
            if access[i] is None:
                reasons = [reason for term in iter_terms(conjuncts[i]) if term.op == NEAR
                           for _, index in self.indexes
                           for reason in (getattr(index, "unsupported_reason", lambda t: None)(term),) if reason]
                if reasons:
                    raise ProtoNotSupportedError(
                        f"No index supports the 'near[]' term in {conjuncts[i]!r}: {'; '.join(reasons)} (D156)")
                raise ProtoNotSupportedError(
                    f"No index supports the 'near[]' term in {conjuncts[i]!r}, and a 'near[]' term cannot be "
                    f"evaluated by a filter; add a vector index on its path")
        if forced:
            rest = [c for i, c in enumerate(conjuncts) if i not in forced]
            if len(forced) == 1 and rest and _is_knn(conjuncts[forced[0]]):
                return self.filtered_knn(conjuncts[forced[0]], rest)
            parts = [access[i] for i in forced]
            base = parts[0] if len(parts) == 1 else _Candidate(
                Intersect(*(p.plan for p in parts)), _merge_names(parts), any(p.scans for p in parts))
            return self.with_residual(base, rest)
        candidates = []
        if not require_index:
            candidates.append(self.with_residual(_Candidate(self.base, (), True), conjuncts))
        for i, option in enumerate(access):
            if option is not None:
                candidates.append(self.with_residual(option, conjuncts[:i] + conjuncts[i + 1:]))
        return _best(candidates)

    def filtered_knn(self, term: Term, rest: list) -> _Candidate:
        """``near(k) AND rest``: the k nearest among the elements satisfying ``rest`` (ruling R27).

        The other conjuncts go into the vector plan as its residual predicate,
        never into a post-filter (which would return fewer than k elements).
        ``ProtoNotSupportedError`` when no index supporting the term can restrict it.
        """
        where = _conjunction(rest)
        options = [_Candidate(VectorSearch(index, term, where=where), (name,))
                   for name, index in self.indexes if index.supports(term) and index.supports_filtered(term)]
        if not options:
            raise ProtoNotSupportedError(
                f"'near[]' with k combined with other conjuncts means the k nearest among the elements "
                f"satisfying them, but no index supporting {term!r} can restrict its search to a predicate")
        return _best(options)

    def access(self, conjunct: Expression):
        """The cheapest access path answering ``conjunct`` exactly without a full scan, else None."""
        if isinstance(conjunct, Term):
            if conjunct.op == NEAR:
                for _, index in self.indexes:
                    check = getattr(index, "check_term", None)
                    if check is not None:
                        check(conjunct)                 # a vector of zeros under cosine is refused (D156)
                options = [_Candidate(VectorSearch(index, conjunct), (name,))
                           for name, index in self.indexes if index.supports(conjunct)]
            else:
                options = [_Candidate(index.plan(conjunct), (name,))
                           for name, index in self.indexes if index.supports(conjunct)]
            return _best(options)
        if isinstance(conjunct, Or):
            return self.union(conjunct)
        return None  # a negated term: residual only

    def union(self, disjunction: Or):
        """A Union of per-branch plans if every branch has an index-only plan (or ``near[]`` forces it)."""
        forced = _has_near(disjunction)
        branches = []
        for branch in disjunction.operands:
            planned = self.conjunction(_conjuncts(branch), require_index=True)
            if planned is None:
                if not forced:
                    return None
                planned = self.conjunction(_conjuncts(branch), require_index=False)
            branches.append(planned)
        return _Candidate(Union(*(b.plan for b in branches)), _merge_names(branches), any(b.scans for b in branches))

    def order(self, candidate: _Candidate, expr, keys: list) -> QueryPlan:
        """``candidate`` ordered by ``keys``: a Sort, or an ordered index scan plus the residual predicate."""
        if not keys:
            return candidate.plan
        if len(keys) == 1 and _in_key_order(candidate.plan, *keys[0]):
            return candidate.plan       # already in the order a stable Sort would give: no Sort (D157)
        options = [candidate.wrap(Sort(candidate.plan, keys))]
        if len(keys) == 1 and (expr is None or not _has_near(expr)):
            path, descending = keys[0]
            spec = KeySpec.for_term_path(path)
            for name, index in self.indexes:
                if index.supports_order(spec):
                    plan = ordered_index_scan(index, spec, descending)
                    options.append(_Candidate(plan if expr is None else Filter(plan, expr), (name,)))
        return _best(options).plan


def _in_key_order(plan: QueryPlan, path, descending: bool) -> bool:
    """Whether ``plan`` already yields its rows in the order a stable ascending :class:`Sort` by ``path`` gives
    them (D157): an :class:`IndexPlan` of a :class:`KeyGroupIndex` term whose index orders by that key, the
    operator anything but ``in`` (whose rows follow the operand order), under any number of :class:`Filter`
    nodes (a filter keeps the order of its source).  Such a plan yields the key groups ascending, unorderable keys
    last, each group's members in member order: what ``KeyGroupIndex._sorted_segments`` states the stable sort
    gives.  Descending is never assumed (a descending sort keeps ties in their input order)."""
    if descending:
        return False
    while isinstance(plan, Filter):
        plan = plan.source
    if not isinstance(plan, IndexPlan) or plan.term is None or plan.term.op == IN:
        return False
    index = plan.index
    return isinstance(index, KeyGroupIndex) and index.supports_order(KeySpec.for_term_path(path))


def _source(source) -> tuple:
    """``(base plan, indexes)`` of a planner source (the caller holds ``engine_reads`` for a
    collection: the reads are recorded by :func:`_record_reads` from the finished plan)."""
    if isinstance(source, IndexedCollection):
        collection, base = source, CollectionScanPlan(source)
    elif isinstance(source, CollectionScanPlan):
        collection, base = source.collection, source
    elif isinstance(source, QueryPlan):
        return source, []
    else:
        raise ProtoValidationError(f"plan_query needs an IndexedCollection or a QueryPlan source, "
                                   f"not {type(source).__name__}")
    return base, [(name, collection.get_index(name)) for name in sorted(collection.index_names())]


def _order_keys(order_by) -> list:
    """``[(path, descending)]`` from None, a path str, a ``(path, descending)`` pair, or a list of either."""
    if order_by is None:
        return []
    if isinstance(order_by, str):
        order_by = [(order_by, False)]
    elif isinstance(order_by, tuple) and len(order_by) == 2 and isinstance(order_by[1], bool):
        order_by = [order_by]
    if not isinstance(order_by, (list, tuple)) or not order_by:
        raise ProtoValidationError(f"order_by must be a path, a (path, descending) pair or a non-empty list of "
                                   f"them, not {order_by!r}")
    keys = []
    for item in order_by:
        if isinstance(item, str):
            item = (item, False)
        if not isinstance(item, tuple) or len(item) != 2:
            raise ProtoValidationError(f"order_by keys are a path or a (path, descending) pair, not {item!r}")
        path, descending = item
        if path is not None and not isinstance(path, str):
            raise ProtoValidationError(f"An order_by path must be a str or None, not {path!r}")
        if not isinstance(descending, bool):
            raise ProtoValidationError(f"An order_by descending flag must be a bool, not {descending!r}")
        keys.append((path, descending))
    return keys


def _range_scan(index, term) -> bool:
    """Whether ``index`` answers ``term`` by a scan of one range of its key groups (R68): a
    RangeIndex (whose plans and range are the engine's own) and an ordering or ``between``
    operator."""
    return (isinstance(index, RangeIndex) and term.op in _RANGE_OPS
            and type(index)._plan_parts is KeyGroupIndex._plan_parts and type(index)._range is KeyGroupIndex._range)


def _fine_reads(plan: QueryPlan, collection, reads: list) -> bool:
    """Collect into ``reads`` what ``plan`` reads of ``collection`` when its every access path is
    a key-group lookup for ``==``/``in`` (``("group", index, key)``, B4), a RangeIndex range
    scan (``("range", index, low, high, low inclusive, high inclusive)``, order keys, R68) or
    a positional window over a Dictionary scan (``("window", start, stop)``, R68); False
    otherwise (the whole collection)."""
    if isinstance(plan, IndexPlan):
        term = plan.term
        index = plan.index
        if term is None or collection.indexes.get(index.name) is not index:
            return False
        if term.op in (EQ, IN) and getattr(index, "group_token_data", None) is not None:
            keys = (term.value,) if term.op == EQ else term.value
            reads.extend(("group", index.name, key) for key in keys)
            return True
        if _range_scan(index, term):
            reads.append(("range", index.name) + index._range(term))
            return True
        return False
    if (isinstance(plan, Limit) and isinstance(plan.source, CollectionScanPlan)
            and plan.source.collection is collection and hasattr(type(collection), "_record_window")):
        reads.append(("window", plan.offset, None if plan.n is None else plan.offset + plan.n))
        return True
    if isinstance(plan, (Filter, Sort, Limit)):
        return _fine_reads(plan.source, collection, reads)
    if isinstance(plan, (Union, Intersect)):
        return all(_fine_reads(source, collection, reads) for source in plan.sources)
    return False


def _record_reads(collection, plan: QueryPlan) -> None:
    """Record what ``plan`` reads of the linked ``collection`` (module docstring, B4, R68)."""
    link = link_of(collection)
    if link is None or engine_reading():
        return
    collection._record_index_definitions()
    reads: list = []
    with engine_reads():
        whole = collection._whole or not _fine_reads(plan, collection, reads)
    if whole:
        record_whole(collection)
        return
    base = None
    for read in reads:
        if read[0] == "group":
            _, name, key = read
            if base is None:
                base = link.transaction._base_root_value(link.root)
            record_read(collection, Unit(UnitKind.INDEX_GROUP, link.root, key=unit_key(key), index=name),
                        base._index_group_token(name, key))
        elif read[0] == "range":
            record_range(collection, *read[1:])
        else:
            collection._record_window(read[1], read[2])


def plan_query(source, where=None, order_by=None, limit=None, offset=0) -> QueryPlan:
    """Plan a query (module docstring): the cheapest plan returning the multiset a scan would return.

    ``source`` is an ``IndexedCollection`` (its indexes are consulted), a
    ``CollectionScanPlan`` (its collection's indexes are consulted) or any
    other ``QueryPlan`` (no index; the predicate becomes a Filter on top).
    ``where`` is an Expression, the 0.1 prefix list syntax, or None.
    ``order_by`` is a path, a ``(path, descending)`` pair, or a list of
    either; ``limit`` an int >= 0 or None; ``offset`` an int >= 0.
    Raises ``ProtoValidationError`` for malformed arguments and
    ``ProtoNotSupportedError`` for a ``near[]`` term no index can answer.
    """
    collection = source if isinstance(source, IndexedCollection) else None
    expr = None if where is None else normalize(Expression.compile(where))
    keys = _order_keys(order_by)
    for name, value in (("limit", limit), ("offset", offset)):
        if value is None and name == "limit":
            continue
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ProtoValidationError(f"plan_query {name} must be an int >= 0, not {value!r}")
    with engine_reads():
        base, indexes = _source(source)
        planner = _Planner(base, indexes)
        candidate = _Candidate(base, (), True) if expr is None else planner.plan(expr)
        plan = planner.order(candidate, expr, keys)
        if limit is not None or offset:
            plan = Limit(plan, limit, offset)
    if collection is not None:
        _record_reads(collection, plan)
    elif isinstance(source, CollectionScanPlan):
        record_whole(source.collection)     # a scan given as the source reads the whole collection
    return plan
