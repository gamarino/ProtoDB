"""The evaluation budget of a call (agent-ready work, W7; decision D123).

A budget bounds what one call may cost: the **records** an evaluation visits and the **wall time** it runs.  It is
counted inside the evaluation, never by stopping a thread from outside: every member a query, a path, an aggregate or
a traversal reaches is reported to :func:`~proto_db.semantic.expressions.reached`, which charges the budget held in
this context (:func:`evaluation_budget`) one record and compares the clock with its deadline.  When either is spent,
the evaluation raises ``ProtoValidationError`` coded ``budget.exceeded`` (``retry: never``: the same call is refused
again), whose message names the budget and its limit, never what was read.

What counts
    A record counts when an evaluation reaches it and the caller's scope reads it (a member out of the scope of a
    scoped session is never read, so it is never charged: the figure, and whether a call is refused, do not depend
    on the slices the caller cannot see).  A record reached twice counts twice: the budget bounds work, not
    distinct records.  Work that reaches no record (composing the catalog, matching words, encoding an answer) is
    not charged, and the clock is compared only when a record is charged, so a call that reaches none is never
    refused for its time.

Cost
    Without a budget, :func:`~proto_db.semantic.expressions.reached` reads one more context variable per member
    reached (D123 measures it).  With one, each member reached adds an increment, a comparison and a read of the
    monotonic clock.
"""
from __future__ import annotations

import contextlib
import contextvars
import math
import time

from ..errors import ProtoValidationError
from ..refusals import refused

__all__ = ["Budget", "evaluation_budget", "current_budget", "check_limits"]

#: The budget of the call in progress in this context, or ``None`` (no budget: nothing is counted).
_BUDGET: contextvars.ContextVar = contextvars.ContextVar("proto_db_semantic_budget", default=None)


def check_limits(records, seconds) -> None:
    """Refuse (``argument.invalid``) a records limit that is not a positive int or a seconds limit that is not a
    positive finite number; ``None`` means unlimited."""
    if records is not None and (type(records) is not int or records < 1):
        raise refused(ProtoValidationError(f"A budget's records is a positive int or None, not {records!r}"),
                      "argument.invalid")
    if seconds is not None and (isinstance(seconds, bool) or not isinstance(seconds, (int, float))
                                or not math.isfinite(seconds) or seconds <= 0):
        raise refused(ProtoValidationError(f"A budget's seconds is a positive number or None, not {seconds!r}"),
                      "argument.invalid")


class Budget:
    """What one call may still spend: ``records`` (the records it may visit, ``None``: unlimited) and ``seconds``
    (its wall time from :meth:`start`, ``None``: unlimited).  ``visited`` counts the records charged so far."""

    __slots__ = ("records", "seconds", "visited", "deadline", "_limit")

    def __init__(self, records: int | None = None, seconds: float | None = None):
        check_limits(records, seconds)
        self.records = records
        self.seconds = seconds
        self.visited = 0
        self.deadline = math.inf
        self._limit = math.inf if records is None else records

    def start(self) -> "Budget":
        """Start the clock: the call may run ``seconds`` from now."""
        self.visited = 0
        self.deadline = math.inf if self.seconds is None else time.monotonic() + self.seconds
        return self

    def charge(self) -> None:
        """Charge one record visited; refuse the call (``budget.exceeded``) when it exceeds the records or the time."""
        self.visited += 1
        if self.visited > self._limit:
            raise self._exceeded("records", f"{self.records} records visited")
        if time.monotonic() > self.deadline:
            raise self._exceeded("seconds", f"{self.seconds:g} seconds of evaluation")

    @staticmethod
    def _exceeded(which: str, what: str) -> ProtoValidationError:
        error = ProtoValidationError(
            f"The call exceeded its evaluation budget of {what} and was stopped before it finished; nothing it read is "
            f"reported")
        error.semantic_plain = True         # names the budget only: reported as it is at the agent boundary
        return refused(error, "budget.exceeded", field=which)


@contextlib.contextmanager
def evaluation_budget(records: int | None = None, seconds: float | None = None):
    """While the block runs in this context, every record an evaluation reaches is charged to a new
    :class:`Budget` of ``records`` and ``seconds`` (each ``None``: unlimited), whose clock starts now; the block
    receives it.  With both ``None`` nothing is counted (the block receives ``None``)."""
    if records is None and seconds is None:
        yield None
        return
    budget = Budget(records, seconds).start()
    token = _BUDGET.set(budget)
    try:
        yield budget
    finally:
        _BUDGET.reset(token)


def current_budget() -> Budget | None:
    """The budget held in this context, or ``None``."""
    return _BUDGET.get()
