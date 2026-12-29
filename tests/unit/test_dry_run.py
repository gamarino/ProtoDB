"""A dry run of any write (W3 of the agent-ready system of record, step 2; D134 to D137).

Catches: a dry run whose answer differs from the real commit's on the same snapshot, for a rule of any kind (the
refusal, the commit report, the audit reports, the warnings, the function's result); a dry run that publishes a
version, appends a byte to the storage, or leaves a cell, a statement or a history entry behind (a structural rule
checked at commit, an install, a migration's acceptance, a raw write the scope index heals, a proposal); a dry run
that takes the root or otherwise waits for, or delays, a real commit (P4); a dry run's transaction that can be
committed; an answer that does not name the snapshot it read.

Red first: ``test_a_planted_publish_is_seen`` and ``test_a_planted_write_is_seen`` make the dry run publish, or save
its atoms, and see the guard of "nothing written" fail; ``test_a_planted_root_lock_delays_a_real_commit`` makes it hold
the root and sees the contention test fail.  They stay in the suite.
"""
from __future__ import annotations

import datetime
import logging
import os
import re
import sys
import threading
import time
from decimal import Decimal

import pytest

from proto_db import FileStorage, MemoryStorage, ObjectSpace
from proto_db.errors import ProtoDBError, ProtoUserError
from proto_db.refusals import refusal
from proto_db.semantic import scopes, semantic
from proto_db.transactions import Transaction
from proto_db.values import MutableObject
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(300)]

TUTORIAL = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "examples", "tutorial")
CARLA = {"agent": "carla"}


@pytest.fixture(autouse=True)
def tutorial_on_path():
    added = TUTORIAL not in sys.path
    if added:
        sys.path.insert(0, TUTORIAL)
    yield
    if added:
        sys.path.remove(TUTORIAL)


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


# -- the databases of the cases --------------------------------------------------------------------------------------

def erp(space, *modules, amounts=("12000", "3000", "8000")):
    """The ERP of the tutorial with ``modules`` installed after ``erp_model``, a user, a contact and one deal per
    amount, owned by the user."""
    db = space.new_database("erp")
    for name in ("erp_model", *modules):
        db.run(lambda tr, name=name: tr.install_module(name))

    def load(tr):
        s = semantic(tr)
        ann = s.create("erp.User", login="ann", name="Ann Lee")
        pat = s.create("erp.Person", name="Pat Doe", company="Globex")
        deals = [s.create("erp.Opportunity", number=n, title=f"deal {n}", amount=Decimal(amount), contact=pat,
                          owner=ann)
                 for n, amount in enumerate(amounts, 1)]
        return {"ann": ann, "pat": pat, "deals": deals}
    return db, db.run(load, attribution={"agent": "loader"})


def lc(space):
    db = space.new_database("lc")
    db.run(lambda tr: tr.install_module("acme_lc"))

    def load(tr):
        s = semantic(tr)
        basket = s.create("acme.lc.Basket", label="b")
        apple = s.create("acme.lc.Fruit", name="apple")
        s.relate("acme.lc.Slot", basket=basket, fruit=apple, position=1)
        return {"basket": basket, "apple": apple, "door": s.create("acme.lc.Door", state="locked")}
    return db, db.run(load)


def vt(space):
    db = space.new_database("vt")
    db.run(lambda tr: tr.install_module("acme_vt"))
    return db, db.run(lambda tr: {"ann": semantic(tr).create("acme.vt.Customer", name="ann")})


def scoped(space):
    """The ERP of chapter 16: a sales role and a principal bound to Ann's deals."""
    db, cells = erp(space, "erp_sales", "erp_scopes")

    def people(tr):
        s = semantic(tr)
        sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.User", "erp.Person"])
        return scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                       bindings={"owner": [cells["ann"]]})
    cells["assistant"] = db.run(people, attribution={"agent": "dana"})
    return db, cells


def collectors(space):
    """The invoices of chapter 16, one without a collector, before the collector is a scope key (D119)."""
    db, cells = erp(space, "erp_sales", "erp_scopes", "erp_collectors")

    def bill(tr):
        s = semantic(tr)
        unit = s.create("erp.BusinessUnit", name="North", sales_basis="orders")
        order = s.create("erp.SalesOrder", number=101, customer=s.create("erp.Company", name="Globex"),
                         contact=cells["pat"], opportunity=cells["deals"][0], business_unit=unit)
        s.relate("erp.OrderLine", order=order, product=s.create("erp.Product", name="Pump"), quantity=Decimal(1),
                 agreed_price=Decimal(10))
        return [s.create("erp.Invoice", number=n, amount=Decimal(10), order=order, business_unit=unit,
                         **({"collector": who} if who else {})) for n, who in ((1, "ann"), (2, None))]
    cells["invoices"] = db.run(bill)
    return db, cells


def declared_retype(space):
    """A proposed ``change_type`` of the deals' amount to ``int`` whose conversion fails on every deal (D106)."""
    db, cells = erp(space)
    cells["proposal"] = db.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "erp.Opportunity.amount", to={"value_type": "int"}, conversion=["attr", "amount"]),
        attribution=CARLA)
    return db, cells


def owner_of(tr, cells, deal: int):
    return semantic(tr).get(semantic(tr).get(cells["deals"][deal]).owner).pipeline


#: Each case: (name, the database and its cells, the function, the options of the run).  Together they cover every
#: kind of rule a write meets: the structural rules an operation checks (invariant, required, enumeration, lifecycle,
#: key, validity, an intent's precondition), those the commit checks (cardinality), the operational rules (warned,
#: audited: the commit report), the audits of what a transaction makes stricter (an install, a promotion, the
#: conversion of a migration, D106), a maintained aggregate, the scope index an install builds (D119) and the
#: authorization (a scoped session, a forged authenticated field, an unknown principal).
CASES = [
    ("commits", erp, lambda tr, c: semantic(tr).update(c["deals"][0], title="renamed"), {}),
    ("creates", erp, lambda tr, c: semantic(tr).create("erp.Opportunity", number=9, title="new", amount=Decimal(1),
                                                        owner=c["ann"], contact=c["pat"]) and None, {}),
    ("invariant", erp, lambda tr, c: semantic(tr).update(c["deals"][0], probability=Decimal(2)), {}),
    ("required", erp, lambda tr, c: semantic(tr).create("erp.Opportunity", title="no number", amount=Decimal(1)), {}),
    ("enumeration", erp, lambda tr, c: semantic(tr).update(c["deals"][0], stage="bogus"), {}),
    ("intent precondition", erp, lambda tr, c: [semantic(tr).update(c["deals"][0], stage="won"),
                                                semantic(tr).invoke(c["deals"][0], "move_to", stage="lost")], {}),
    ("cardinality", erp, lambda tr, c: semantic(tr).create("erp.Opportunity", number=9, title="no owner",
                                                           amount=Decimal(1), contact=c["pat"]) and None, {}),
    ("lifecycle", lc, lambda tr, c: semantic(tr).update(c["door"], state="open"), {}),
    ("key", lc, lambda tr, c: semantic(tr).relate("acme.lc.Slot", basket=c["basket"], fruit=c["apple"],
                                                  position=1), {}),
    ("validity", vt, lambda tr, c: semantic(tr).create("acme.vt.Contract", customer=c["ann"], number=1, fee=1,
                                                       valid_from=datetime.date(2026, 3, 1),
                                                       valid_to=datetime.date(2026, 3, 1)), {}),
    ("warned and audited rules",
     lambda space: erp(space, "erp_rules"),
     lambda tr, c: [semantic(tr).update(c["deals"][0], amount=Decimal("60000")),
                    semantic(tr).update(c["deals"][1], amount=Decimal("0"))], {}),
    ("install refused over stored violators", lambda space: erp(space, amounts=("12000", "0")),
     lambda tr, c: tr.install_module("erp_positive"), {}),
    ("install audited", erp, lambda tr, c: tr.install_module("erp_positive"), {}),
    ("promotion refused", lambda space: erp(space, "erp_positive_warned", amounts=("12000", "0")),
     lambda tr, c: semantic(tr).promote("erp.Opportunity.positive_amount", reason="positive deals"), CARLA),
    ("promotion audited", lambda space: erp(space, "erp_positive_warned"),
     lambda tr, c: semantic(tr).promote("erp.Opportunity.positive_amount", reason="positive deals") and None, CARLA),
    ("conversion of a migration (D106)", declared_retype,
     lambda tr, c: semantic(tr).accept(c["proposal"]) and None, CARLA),
    ("maintained aggregate", erp, lambda tr, c: [semantic(tr).update(c["deals"][0], amount=Decimal("500")),
                                                 owner_of(tr, c, 0)][1], {}),
    ("scope index of an install (D119)", collectors, lambda tr, c: tr.install_module("erp_collector_scope"), {}),
    ("scoped session", scoped,
     lambda tr, c: semantic(tr, principal=c["assistant"]).update(c["deals"][0], title="x"), {}),
    ("commit as a principal", scoped, lambda tr, c: semantic(tr).update(c["deals"][0], title="x"), "assistant"),
    ("unknown principal", erp, lambda tr, c: semantic(tr).update(c["deals"][0], title="x"),
     {"principal": MutableObject("proto.Principal#" + "0" * 32)}),
    ("forged authenticated field", erp, lambda tr, c: None, {"attribution": {"agent": "x", "principal": "y"}}),
]


_ID = re.compile(r"#[0-9a-f]{32}")


def _normal(value):
    """``value`` with every cell name and statement id made the same: a creation names a new cell at random."""
    if isinstance(value, str):
        return _ID.sub("#<id>", value)
    if isinstance(value, dict):
        return {key: _normal(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_normal(item) for item in value]
    return value


def _options(case_options, cells) -> dict:
    if case_options == "assistant":
        return {"principal": cells["assistant"]}
    if case_options is CARLA:
        return {"attribution": CARLA}
    return dict(case_options)


def _real(db, fn, options, caplog) -> dict:
    """What the real commit of ``fn`` did: its refusal, its commit report, the audit reports it stored, the warnings
    it logged, ``fn``'s result and the version it produced."""
    caplog.clear()
    before = _newest(db)
    error = result = None
    with caplog.at_level(logging.WARNING, logger="proto_db"):
        try:
            result = db.run(fn, retries=0, **options)
        except ProtoDBError as e:
            error = e
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING
                and r.name.startswith("proto_db")]
    published = _newest(db) != before
    tr = db.new_transaction()
    try:
        reports = semantic(tr).commit_report() if published else []
        audits = semantic(tr).reports() if published else {}
    finally:
        tr.abort()
    return {"error": error, "result": result, "reports": reports, "audits": audits, "warnings": warnings,
            "published": published}


def _newest(db) -> int:
    return db.history()[0].version


def _differences(space, caplog, build, fn, options) -> list:
    """Run the case as a dry run, then for real on the same snapshot; return what differs (``[]``: nothing)."""
    db, cells = build(space)
    options = _options(options, cells)
    work = lambda tr: fn(tr, cells)    # noqa: E731
    version = _newest(db)
    dry = db.dry_run(work, **options)
    assert dry.version == version == _newest(db)
    real = _real(db, work, options, caplog)
    found = []
    if (dry.error is None) != (real["error"] is None):
        return [("refused", dry.error, real["error"])]
    if real["error"] is not None:
        if type(dry.error) is not type(real["error"]) or _normal(dry.refusal) != _normal(refusal(real["error"])):
            found.append(("refusal", dry.refusal, refusal(real["error"])))
        if dry.commits or real["published"]:
            found.append(("published", dry.commits, real["published"]))
    else:
        stored = {rule for rule, report in real["audits"].items() if report["version"] == version}
        for what, mine, theirs in (
                ("published", dry.commits, real["published"]),
                ("result", _normal(dry.result), _normal(real["result"])),
                ("reports", _normal(dry.reports), _normal(real["reports"])),
                ("audits", dry.audits, {rule: real["audits"][rule] for rule in stored})):
            if mine != theirs:
                found.append((what, mine, theirs))
    if _normal(list(dry.warnings)) != _normal(real["warnings"]):
        found.append(("warnings", dry.warnings, real["warnings"]))
    return found


@pytest.mark.parametrize("name, build, fn, options", CASES, ids=[case[0] for case in CASES])
def test_the_dry_run_answers_as_the_real_commit_on_the_same_snapshot(space, caplog, name, build, fn, options):
    assert _differences(space, caplog, build, fn, options) == []


#: The cases whose answer the commit's own checks give (not the operations ``fn`` runs).
COMMIT_CHECKED = ("cardinality", "warned and audited rules",
                  "promotion refused", "promotion audited", "conversion of a migration (D106)",
                  "scope index of an install (D119)", "unknown principal")


def test_a_planted_skipped_commit_check_is_seen(caplog, monkeypatch):
    """Red first for the equality: a dry run that skips the checks the commit runs before it takes the root answers
    otherwise than the real commit, in every case those checks decide."""
    evaluate = Transaction._evaluate_commit

    def planted(self):
        if not self.dry_run:
            evaluate(self)
    monkeypatch.setattr(Transaction, "_evaluate_commit", planted)
    for name, build, fn, options in CASES:
        if name in COMMIT_CHECKED:
            with ObjectSpace(MemoryStorage(), modules_mapping=MAPPING) as own:
                assert _differences(own, caplog, build, fn, options), name


def test_the_cases_meet_what_they_are_named_for(space, caplog):
    """The table above covers what it says: each refusal has the code of its rule, and the answers that are not
    refusals carry what they are named for."""
    codes = {"invariant": "rule.invariant", "required": "rule.required", "enumeration": "rule.values",
             "intent precondition": "rule.requires", "cardinality": "rule.cardinality", "lifecycle": "rule.transition",
             "key": "rule.key", "validity": "rule.validity", "scoped session": "scope.read_only",
             "unknown principal": "scope.unknown_principal",
             "forged authenticated field": "attribution.authenticated_field",
             "conversion of a migration (D106)": "migration.conversion_failed"}
    answers = {}
    for name, build, fn, options in CASES:
        with ObjectSpace(MemoryStorage(), modules_mapping=MAPPING) as own:
            db, cells = build(own)
            answers[name] = db.dry_run(lambda tr: fn(tr, cells), **_options(options, cells))
    for name, code in codes.items():
        assert answers[name].refusal["code"] == code, (name, answers[name].refusal)
    assert answers["install refused over stored violators"].refused
    assert answers["promotion refused"].refused
    assert [r["rule"] for r in answers["warned and audited rules"].reports] == [
        "erp.Opportunity.amount_cap", "erp.Opportunity.positive_amount"]
    assert set(answers["promotion audited"].audits) == {"erp.Opportunity.positive_amount"}
    assert answers["install audited"].commits
    assert answers["maintained aggregate"].result == Decimal("11500")
    assert answers["scope index of an install (D119)"].warnings
    assert answers["commit as a principal"].commits and answers["commits"].commits


# -- nothing published, nothing written, nothing consumed ------------------------------------------------------------

def _bytes_on_disk(path) -> int:
    return sum(os.path.getsize(os.path.join(folder, name)) for folder, _, names in os.walk(path) for name in names)


def _cell_names(db) -> list:
    tr = db.new_transaction()
    try:
        return sorted(tr.mutable_names())
    finally:
        tr.abort()


def _statement_ids(db) -> list:
    tr = db.new_transaction()
    try:
        stored, _ = semantic(tr)._statement_items()
        return sorted(item["id"] for item in stored)
    finally:
        tr.abort()


def _state(db, path) -> dict:
    """What a dry run must leave as it found: the newest version, the bytes on disk, the cells, the statements and
    the history."""
    db.space.storage.flush()
    return {"version": _newest(db), "bytes": _bytes_on_disk(path), "cells": _cell_names(db),
            "statements": _statement_ids(db), "history": len(db.history())}


@pytest.fixture
def files(tmp_path):
    """A file space with the ERP, the operational rules, the scope declarations and a principal."""
    path = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(path, durability="flush", create=True))
    try:
        db, cells = scoped(space)
        db.run(lambda tr: tr.install_module("erp_rules"))
        yield db, cells, path
    finally:
        space.close()


def _writes(cells):
    """Dry runs of writes that each commit would publish: a creation, an update that warns, a raw write the scope
    index heals (D119), an install, a proposal, a promotion, the declaration and the acceptance of a migration."""
    def create(tr):
        return semantic(tr).create("erp.Opportunity", number=9, title="new", amount=Decimal(70000),
                                   owner=cells["ann"], contact=cells["pat"])

    def raw(tr):
        name = cells["deals"][0].name
        tr.set_mutable(name, tr.get_mutable(name).with_(owner=None))

    return [
        (create, {}),
        (lambda tr: semantic(tr).update(cells["deals"][0], amount=Decimal(90000)), {}),
        (raw, {}),
        (lambda tr: tr.install_module("erp_positive_warned"), {}),
        (lambda tr: semantic(tr).propose("definition", "erp.Opportunity", {"en": "A possible sale"}),
         {"attribution": CARLA}),
        (lambda tr: semantic(tr).declare_migration("rename", "erp.Opportunity.title", to={"name": "label"}),
         {"attribution": CARLA}),
        (create, {"principal": cells["assistant"]}),
    ]


def _check_nothing_written(db, path, cells) -> list:
    """Run every dry run of :func:`_writes`; return the ones after which the state differs (``[]``: none)."""
    found = []
    for position, (fn, options) in enumerate(_writes(cells)):
        before = _state(db, path)
        answer = db.dry_run(fn, **options)
        assert answer.commits, (position, answer.refusal)
        after = _state(db, path)
        if after != before:
            found.append((position, {key: (before[key], after[key]) for key in before if before[key] != after[key]}))
        created = answer.result if isinstance(answer.result, MutableObject) else None
        if created is not None and created.name in after["cells"]:
            found.append((position, "cell"))
        if isinstance(answer.result, str) and answer.result in after["statements"]:
            found.append((position, "statement"))
    return found


def test_a_dry_run_publishes_nothing_and_writes_nothing(files):
    db, cells, path = files
    assert _check_nothing_written(db, path, cells) == []


def test_every_write_of_the_check_would_commit_for_real(files):
    """The check above is only as good as its writes: each, run for real, publishes a version and grows the
    storage."""
    db, cells, path = files
    for fn, options in _writes(cells):
        before = _state(db, path)
        db.run(fn, **options)
        after = _state(db, path)
        assert after["version"] == before["version"] + 1 and after["bytes"] > before["bytes"]


def test_a_planted_publish_is_seen(files, monkeypatch):
    db, cells, path = files

    def planted(self):
        with self._lock:
            self._evaluate_commit()
            self._end("commit")
            self._commit()          # the defect: the dry run commits
            self._state = "committed"
        return self._objects
    monkeypatch.setattr(Transaction, "_dry_commit", planted)
    assert _check_nothing_written(db, path, cells)


def test_a_planted_write_is_seen(files, monkeypatch):
    db, cells, path = files
    prepare = Transaction._prepare_commit

    def planted(self, *, persist=True):
        prepare(self, persist=True)     # the defect: the dry run saves the written values
    monkeypatch.setattr(Transaction, "_prepare_commit", planted)
    found = _check_nothing_written(db, path, cells)
    assert found and all(isinstance(change, dict) and set(change) == {"bytes"} for _, change in found)


def test_a_dry_run_over_a_read_only_storage_evaluates_the_write(tmp_path):
    """A storage opened read-only refuses every append (D124): a dry run over it runs, so it appends nothing."""
    path = str(tmp_path / "space")
    with ObjectSpace(FileStorage(path, create=True)) as space:
        db, cells = erp(space, "erp_rules")
    with ObjectSpace(FileStorage(path, read_only=True)) as space:
        db = space.open_database("erp")
        answer = db.dry_run(lambda tr: semantic(tr).update(cells["deals"][0], amount=Decimal("60000")))
        assert answer.commits and [r["rule"] for r in answer.reports] == ["erp.Opportunity.amount_cap"]
        with pytest.raises(ProtoDBError):
            db.run(lambda tr: semantic(tr).update(cells["deals"][0], amount=Decimal("60000")))


def test_a_dry_run_consumes_nothing_a_later_commit_sees(space):
    """No counter: the cell a creation names and the id a proposal gets are random, and the real commit after a dry
    run is the next version, with no gap."""
    db, cells = erp(space)
    version = _newest(db)
    dry = db.dry_run(lambda tr: semantic(tr).propose("definition", "erp.Opportunity", {"en": "A sale"}),
                     attribution=CARLA)
    real = db.run(lambda tr: semantic(tr).propose("definition", "erp.Opportunity", {"en": "A sale"}),
                  attribution=CARLA)
    assert dry.result != real and _newest(db) == version + 1


# -- the transaction of a dry run ------------------------------------------------------------------------------------

def test_the_function_gets_a_transaction_that_says_it_is_dry_and_cannot_commit(space):
    db, cells = erp(space)
    seen = []

    def work(tr):
        seen.append(tr.dry_run)
        semantic(tr).update(cells["deals"][0], title="x")
        tr.commit()
    answer = db.dry_run(work)
    assert seen == [True] and isinstance(answer.error, ProtoUserError) and not answer.commits
    assert answer.refusal["code"] == "validation.refused"
    assert db.new_transaction().dry_run is False
    assert _newest(db) == answer.version


def test_a_function_that_aborts_commits_nothing(space):
    db, cells = erp(space)
    answer = db.dry_run(lambda tr: [semantic(tr).update(cells["deals"][0], title="x"), tr.abort()] and 7)
    assert answer.result == 7 and not answer.commits and not answer.refused


def test_a_function_that_writes_nothing_commits_nothing(space):
    db, _ = erp(space)
    answer = db.dry_run(lambda tr: 5)
    assert answer.result == 5 and not answer.commits and answer.error is None and answer.reports == []


def test_an_exception_that_is_no_refusal_propagates(space):
    db, _ = erp(space)
    with pytest.raises(KeyError):
        db.dry_run(lambda tr: {}["missing"])


def test_the_answer_names_the_snapshot_it_read_when_a_commit_lands_meanwhile(space):
    db, cells = erp(space)
    version = _newest(db)
    entered, release = threading.Event(), threading.Event()

    def slow(tr):
        semantic(tr).update(cells["deals"][0], amount=Decimal("100"))
        entered.set()
        assert release.wait(30)
        return owner_of(tr, cells, 0)
    answers = []
    thread = threading.Thread(target=lambda: answers.append(db.dry_run(slow)))
    thread.start()
    assert entered.wait(30)
    db.run(lambda tr: semantic(tr).update(cells["deals"][1], amount=Decimal("1")))
    release.set()
    thread.join(30)
    (answer,) = answers
    assert answer.version == version and answer.result == Decimal("11100")
    assert db.snapshot_at(answer.ref).version == version


# -- never blocking a real commit (P4) -------------------------------------------------------------------------------

def _paused_dry_run(db, cells, monkeypatch, *, hold_root=False):
    """Start a dry run that stops inside its build (the evaluation's last stage) until released; return
    ``(release, thread)``.  ``hold_root`` plants the defect: the dry run holds the root while it stops."""
    entered, release = threading.Event(), threading.Event()
    applied = Transaction._applied_maps

    def stopping(self, db_root, plan):
        if self.dry_run:
            entered.set()
            assert release.wait(60)
        return applied(self, db_root, plan)
    monkeypatch.setattr(Transaction, "_applied_maps", stopping)
    dry_commit = Transaction._dry_commit

    def holding(self):
        with self._database.space.storage.root_lock():
            return dry_commit(self)
    if hold_root:
        monkeypatch.setattr(Transaction, "_dry_commit", holding)
    thread = threading.Thread(target=lambda: db.dry_run(
        lambda tr: semantic(tr).update(cells["deals"][0], amount=Decimal("60000"))))
    thread.start()
    assert entered.wait(30)
    return release, thread


def _real_commit_seconds(db, cells, timeout: float) -> float | None:
    """The seconds a real commit takes from another thread, or ``None`` when it has not finished after
    ``timeout``."""
    done = threading.Event()
    started = time.perf_counter()
    thread = threading.Thread(target=lambda: [db.run(lambda tr: semantic(tr).update(cells["deals"][1],
                                                                                    title="real")), done.set()])
    thread.start()
    finished = done.wait(timeout)
    seconds = time.perf_counter() - started
    return seconds if finished else None


def test_a_dry_run_under_way_never_delays_a_real_commit(space, monkeypatch):
    db, cells = erp(space, "erp_rules")
    release, thread = _paused_dry_run(db, cells, monkeypatch)
    try:
        seconds = _real_commit_seconds(db, cells, 10)
        assert seconds is not None and seconds < 5
    finally:
        release.set()
        thread.join(30)


def test_a_planted_root_lock_delays_a_real_commit(space, monkeypatch):
    db, cells = erp(space, "erp_rules")
    release, thread = _paused_dry_run(db, cells, monkeypatch, hold_root=True)
    try:
        assert _real_commit_seconds(db, cells, 1) is None
    finally:
        release.set()
        thread.join(30)


def test_dry_runs_in_a_loop_never_fail_a_real_commit(space):
    """Dry runs of the same entity in another thread, as fast as they go: every real commit commits at once, never
    conflicting with them (a dry run records no precondition anyone checks)."""
    db, cells = erp(space)
    stop = threading.Event()
    counted = []

    def loop():
        while not stop.is_set():
            counted.append(db.dry_run(lambda tr: semantic(tr).update(cells["deals"][0], title="dry")))
    thread = threading.Thread(target=loop)
    thread.start()
    try:
        for i in range(20):
            db.run(lambda tr, i=i: semantic(tr).update(cells["deals"][0], title=f"real {i}"), retries=0)
    finally:
        stop.set()
        thread.join(30)
    assert counted and all(answer.commits for answer in counted)


def test_a_failure_that_is_no_refusal_propagates(space, monkeypatch):
    """A corruption met while evaluating means the dry run could not answer: it is raised, not answered."""
    from proto_db.errors import ProtoCorruptionError
    db, cells = erp(space)
    version = _newest(db)

    def corrupt(self, db_root, plan):
        raise ProtoCorruptionError("a record cannot be read")
    monkeypatch.setattr(Transaction, "_applied_maps", corrupt)
    with pytest.raises(ProtoCorruptionError):
        db.dry_run(lambda tr: semantic(tr).update(cells["deals"][0], title="x"))
    assert _newest(db) == version


def test_a_conflict_the_function_raises_is_answered_as_one(space):
    from proto_db.errors import ProtoConflictError
    db, _ = erp(space)

    def conflicting(tr):
        raise ProtoConflictError("a concurrent commit changed what this read")
    answer = db.dry_run(conflicting)
    assert answer.refusal["code"] == "store.conflict" and answer.refusal["retry"] == "later"
