"""A dry run of any write (W3 of the agent-ready system of record, step 2; D134 to D137).

:meth:`proto_db.transactions.Database.dry_run` runs a function in a transaction and evaluates everything its commit
would evaluate, on the transaction's snapshot, without publishing and without writing:

- what the function's semantic operations check as they run (invariants, required fields, enumerations,
  lifecycles, keys, an intent's precondition, the scope rule of a session opened with a principal);
- what the commit checks before it takes the space root: the scope index it keeps (D119), the one audit of what
  the transaction makes stricter (D77, D84, the conversion audit of D106), the maintained aggregates a conversion
  recomputes (D128), the cardinality and the relationship keys of the entities written, the warned and audited
  rules (the commit report, D77) and the principal it is made as (D117);
- what the build does on the snapshot, in memory: the linked writes prepared, the registries, the reserved roots
  merged (the module list, the catalog recomposed for the statements, the statements themselves, the reports).

The answer is a :class:`DryRun`: the function's result, the commit report and the audit reports the commit would
store, the warnings it logs, the refusal in the shape of W2 (D113) and the version of the snapshot it ran on.

Nothing is written: the commit's two persisting steps, saving the written values and the candidate maps, are the
only steps a dry run leaves out (:meth:`~proto_db.transactions.Transaction._prepare_commit` with ``persist=False``),
and the root is never taken, so a dry run never waits for a real commit and never delays one (P4).  Nothing is
consumed: a cell name, a statement id and an object id are random (no counter has a gap), and a dry run's
transaction is never committed, so whatever the commit would record (the statements, the reports, an idempotency key
of W4) is recorded by no one.
"""
from __future__ import annotations

import contextlib
import logging
import threading
from typing import Any, Optional

from .refusals import refusal as _refusal

__all__ = ["DryRun"]

#: The logger whose records (and its descendants') a dry run reports as its warnings.
WARNING_LOGGER = "proto_db"


class DryRun:
    """What the commit of a function's transaction would do, as of the snapshot the transaction read
    (:meth:`proto_db.transactions.Database.dry_run`).  Read-only.

    - ``result``: what the function returned (``None`` when it was refused);
    - ``version``: the version of the snapshot the dry run read, and ``ref`` its reference
      (:meth:`~proto_db.transactions.Database.snapshot_at` reads it).  The answer is the answer as of that
      version: on the same snapshot, without a concurrent commit, the real commit answers the same; after a
      concurrent commit it may merge or conflict (P2, P4);
    - ``reports``: the commit report the commit would store (D77), as
      :meth:`~proto_db.semantic.session.SemanticSession.commit_report` reads it in the version it would produce;
    - ``audits``: the audit reports the commit would store, ``{rule: report}``, as
      :meth:`~proto_db.semantic.session.SemanticSession.reports` reads them (a promotion's audit, an install's);
    - ``warnings``: the messages the evaluation logged at ``WARNING`` or above (the scope keys a new scope index
      finds without a value, D119);
    - ``error``: the exception the real commit would raise (``None``: it would commit), and ``refusal`` the same
      in the shape of W2 (``{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}``, D113);
    - ``commits``: whether the real commit would publish a version (``False`` when refused, and when the
      transaction writes nothing, R23).
    """

    __slots__ = ("result", "version", "ref", "reports", "audits", "warnings", "error", "_publishes")

    def __init__(self, *, result: Any, version: int, ref: bytes, reports: list, audits: dict, warnings: tuple,
                 error: Optional[BaseException], publishes: bool):
        self.result = result
        self.version = version
        self.ref = ref
        self.reports = reports
        self.audits = audits
        self.warnings = warnings
        self.error = error
        self._publishes = publishes

    @property
    def refused(self) -> bool:
        """Whether the real commit would be refused."""
        return self.error is not None

    @property
    def refusal(self) -> Optional[dict]:
        """The refusal in the shape of W2 (D113), or ``None`` when the commit would not be refused."""
        if self.error is None:
            return None
        from .semantic.entities import is_evaluation_failure
        from .refusals import FALLBACK, kind_code
        # A conflict fn raised is coded by its kind, as the agent boundary codes one (store.conflict, retry later).
        return _refusal(self.error, default=FALLBACK if is_evaluation_failure(self.error) else kind_code(self.error))

    @property
    def commits(self) -> bool:
        """Whether the real commit would publish a version."""
        return self.error is None and self._publishes

    def __repr__(self):
        outcome = f"refused {self.refusal['code']}" if self.error is not None else (
            "commits" if self._publishes else "writes nothing")
        return f"<DryRun at version {self.version}: {outcome}, {len(self.reports)} report(s)>"


class _Captured(logging.Handler):
    """The records of one thread, at ``WARNING`` or above."""

    def __init__(self, thread: int):
        super().__init__(logging.WARNING)
        self.thread = thread
        self.messages: list = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.thread == self.thread:
            try:
                self.messages.append(record.getMessage())
            except Exception:       # noqa: BLE001 -- a record that cannot be formatted is reported by its template
                self.messages.append(str(record.msg))


@contextlib.contextmanager
def captured_warnings():
    """While the block runs, keep what this thread logs at ``WARNING`` or above under :data:`WARNING_LOGGER`; the
    block's value is the list the messages are appended to.  The logger's configuration is left as it was (its
    level too: changing it would change what every other thread logs), so the records still reach the handlers they
    reached before, and an application that raised the logger's level above ``WARNING`` gets no warnings here
    either."""
    logger = logging.getLogger(WARNING_LOGGER)
    handler = _Captured(threading.get_ident())
    logger.addHandler(handler)
    try:
        yield handler.messages
    finally:
        logger.removeHandler(handler)
