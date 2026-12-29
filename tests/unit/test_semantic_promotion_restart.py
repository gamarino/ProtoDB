"""A promotion across a restart: the stored level stands, whatever the module file restates (Task 22g; D87).

The code module declares the shape of the model; how strongly the model holds its data (a field made required, a rule
made structural, a bound narrowed) is stored state, changed by audited promotions and accepted relaxations.  Catches:
a database that no longer opens with the unchanged module file after a promotion, or that opens with the promoted
level lost; a module file edited to state the promoted level that is refused as "code that differs from the stored
catalog"; a module file that states a level lower than the stored one and weakens the model in silence, or one that
states a stricter level than the stored one and makes stored data stricter without an audit.  Each edited file is
loaded in a process of its own, against the database the test process wrote and closed (a real reopen).
"""
from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
from collections import OrderedDict
from decimal import Decimal
from pathlib import Path

import pytest

from proto_db.catalog.atoms import semantic_catalog_root
from proto_db.catalog.model import from_atoms
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic, store
from proto_db.storage.memory import MemoryStorage
from proto_db.storage.file import FileStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

ROOT = Path(__file__).resolve().parents[2]
CUSTOMER = "acme.sales.Customer"
RULE = "acme.sales.Customer.promo_cap"
FIELD = "acme.sales.Customer.region"
PERSON = {"agent": "carla"}


def _space(path):
    return ObjectSpace(FileStorage(str(path), create=True), modules_mapping=MAPPING)


def _written(tmp_path, *, promoted: bool) -> Path:
    """A database with ``acme_promo`` installed and one customer that satisfies both of its rules; with ``promoted``,
    the field made required and the rule made structural.  Closed when returned."""
    path = tmp_path / "space"
    with _space(path) as space:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        db.run(lambda tr: tr.install_module("acme_promo"))

        def load(tr):
            s = semantic(tr)
            company = s.create("acme.core.Company", name="ACME")
            s.create(CUSTOMER, name="Bob", credit_limit=Decimal("1000"), company=company, region="north")
        db.run(load)
        if promoted:
            db.run(lambda tr: semantic(tr).promote(FIELD, reason="every customer has a region"), attribution=PERSON)
            db.run(lambda tr: semantic(tr).promote(RULE, reason="the cap is a hard limit"), attribution=PERSON)
    return path


def _levels(db) -> dict:
    """What ``describe`` states of the field and the rule."""
    tr = db.new_transaction()
    try:
        described = semantic(tr).describe(CUSTOMER)
    finally:
        tr.abort()
    region = next(a for a in described["attributes"] if a["name"] == "region")
    cap = next(c for c in described["constraints"] if c["name"] == "promo_cap")
    return {"required": bool(region.get("required")), "level": cap["level"]}


def _refusal_of_a_customer_without_region(db) -> str:
    def create(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="Other")
        s.create(CUSTOMER, name="Ann", credit_limit=Decimal("100"), company=company)
    try:
        db.run(create)
    except ProtoValidationError as error:
        return str(error)
    return ""


_CHILD = """
import json, sys
from decimal import Decimal
from proto_db.errors import ProtoDBError
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
space = ObjectSpace(FileStorage(sys.argv[1], create=True), modules_mapping={**MAPPING, "acme_promo": sys.argv[2]})
out = {}
try:
    db = space.open_database("db")
    tr = db.new_transaction()
    try:
        described = semantic(tr).describe("acme.sales.Customer")
    finally:
        tr.abort()
    region = next(a for a in described["attributes"] if a["name"] == "region")
    cap = next(c for c in described["constraints"] if c["name"] == "promo_cap")
    out["levels"] = {"required": bool(region.get("required")), "level": cap["level"]}
    def create(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="Other")
        s.create("acme.sales.Customer", name="Ann", credit_limit=Decimal("9000"), company=company)
    try:
        db.run(create)
        out["created"] = True
    except ProtoDBError as error:
        out["created"] = False
        out["create_error"] = type(error).__name__ + ": " + str(error)
except ProtoDBError as error:
    out["error"] = type(error).__name__ + ": " + str(error)
finally:
    space.close()
print(json.dumps(out))
"""


def _reopened_with(path: Path, module_file: str) -> dict:
    """Open the database at ``path`` in a new process whose ``acme_promo`` is the Python module ``module_file`` (a
    file of ``tests/unit/semantic_modules``), and report what it saw."""
    flag = ["-X", f"gil={int(sys._is_gil_enabled())}"] if hasattr(sys, "_is_gil_enabled") else []
    done = subprocess.run([sys.executable, *flag, "-c", _CHILD, str(path), f"tests.unit.semantic_modules.{module_file}"],
                          cwd=ROOT, capture_output=True, text=True, timeout=90,
                          env={**os.environ, "PYTHONPATH": str(ROOT)})
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout.strip().splitlines()[-1])


# -- the unchanged module file -------------------------------------------------------------------------------

def test_a_restart_with_the_unchanged_module_keeps_the_promoted_levels(tmp_path):
    path = _written(tmp_path, promoted=True)
    with _space(path) as space:                     # a new space over the same files: the stored catalog is read
        db = space.open_database("db")
        assert _levels(db) == {"required": True, "level": "structural"}
        assert "required fields ['region']" in _refusal_of_a_customer_without_region(db)


def test_a_new_process_with_the_unchanged_module_keeps_the_promoted_levels(tmp_path):
    path = _written(tmp_path, promoted=True)
    seen = _reopened_with(path, "acme_promo")
    assert "error" not in seen, seen
    assert seen["levels"] == {"required": True, "level": "structural"}
    assert seen["created"] is False and "required fields ['region']" in seen["create_error"]


# -- the module file edited to state the stored level ---------------------------------------------------------

def test_a_module_file_that_states_the_promoted_levels_opens_with_them(tmp_path):
    path = _written(tmp_path, promoted=True)
    seen = _reopened_with(path, "acme_promo_declared")
    assert "error" not in seen, seen
    assert seen["levels"] == {"required": True, "level": "structural"}
    assert seen["created"] is False and "required fields ['region']" in seen["create_error"]


def test_a_module_file_that_states_a_level_the_database_never_audited_is_refused(tmp_path):
    path = _written(tmp_path, promoted=False)
    seen = _reopened_with(path, "acme_promo_declared")
    assert "levels" not in seen
    assert seen["error"].startswith("ProtoValidationError")
    assert "stricter" in seen["error"] and "promote" in seen["error"]


def test_a_module_file_that_states_a_lower_level_than_the_stored_one_is_refused(tmp_path):
    path = _written(tmp_path, promoted=True)
    seen = _reopened_with(path, "acme_promo_lower")
    assert "levels" not in seen
    assert seen["error"].startswith("ProtoValidationError")
    assert "promo_cap" in seen["error"] and "structural" in seen["error"] and "audited" in seen["error"]
    assert "relax" in seen["error"]


def test_the_stored_catalog_is_never_rewritten_by_a_module_file_that_states_the_stored_levels(tmp_path):
    path = _written(tmp_path, promoted=True)
    assert "error" not in _reopened_with(path, "acme_promo_declared")
    with _space(path) as space:
        db = space.open_database("db")
        assert _levels(db) == {"required": True, "level": "structural"}
        tr = db.new_transaction()
        try:
            stored = from_atoms(semantic_catalog_root(tr._objects))
        finally:
            tr.abort()
        region = next(e for x in stored["modules"]["acme_promo"]["extensions"] for e in x["elements"]
                      if e["name"] == "region")
        assert not region.get("required")         # the Module item stays as its install stored it


# -- the other strengths: a type's abstraction, an end's bound (in process, the code's contributions patched) --------

def _restating(abstract: bool, members: str):
    """``module_contributions`` as a file of ``acme_uml`` edited to declare ``acme.uml.Vehicle`` abstract (when
    ``abstract``) and the bound ``members`` on ``acme.uml.Team.members``."""
    real = store.module_contributions

    def contributions(registry, name):
        item = copy.deepcopy(real(registry, name))
        if name == "acme_uml":
            for extension in item["extensions"]:
                if extension["extends"] == "acme.uml.Vehicle" and abstract:
                    extension["entity"] = {**extension.get("entity", {}), "abstract": True}
                for element in extension.get("elements", []):
                    if extension["extends"] == "acme.uml.Team" and element["name"] == "members":
                        element["cardinality"] = members
        return item
    return contributions


@pytest.fixture
def uml():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        database = space.new_database("uml")
        database.run(lambda tr: tr.install_module("acme_uml"))
        for subject, to in (("acme.uml.Vehicle", {"abstract": True}), ("acme.uml.Team.members", {"cardinality": "3..5"})):
            database.run(lambda tr: semantic(tr).promote(subject, reason="audited", to=to), attribution=PERSON)
        yield database
    finally:
        space.close()


def _uml_strengths(db) -> tuple:
    tr = db.new_transaction()
    try:
        s = semantic(tr)
        vehicle, team = s.describe("acme.uml.Vehicle"), s.describe("acme.uml.Team")
    finally:
        tr.abort()
    members = next(e for key in ("attributes", "roles", "relations") for e in team.get(key, ())
                   if e["name"] == "members")
    return bool(vehicle.get("abstract")), members["cardinality"]


def test_a_module_file_may_restate_a_promoted_abstraction_and_bound(uml, monkeypatch):
    assert _uml_strengths(uml) == (True, "3..5")
    monkeypatch.setattr(store, "_VERIFIED", OrderedDict())
    monkeypatch.setattr(store, "module_contributions", _restating(True, "3..5"))
    assert _uml_strengths(uml) == (True, "3..5")


def test_a_module_file_may_restate_one_promotion_and_keep_the_installed_other(uml, monkeypatch):
    monkeypatch.setattr(store, "_VERIFIED", OrderedDict())
    monkeypatch.setattr(store, "module_contributions", _restating(False, "3..5"))
    assert _uml_strengths(uml) == (True, "3..5")


def test_a_module_file_that_states_a_bound_of_its_own_is_refused(uml, monkeypatch):
    monkeypatch.setattr(store, "_VERIFIED", OrderedDict())
    monkeypatch.setattr(store, "module_contributions", _restating(True, "2..4"))
    with pytest.raises(ProtoValidationError,
                       match=r"acme\.uml\.Team\.members with cardinality '2\.\.4'.*'3\.\.5'") as refused:
        _uml_strengths(uml)
    # A bound is neither stricter nor looser than another (they cannot be ordered): the message says so, not a
    # direction, and names both ways to hold it in the database (Task 22g review M7, Task 24).
    message = str(refused.value)
    assert "stricter" not in message and "looser" not in message
    assert "A module file states the shape of the model, not a new strength" in message
    assert "promote, audited, or an accepted 'relax' migration" in message and message.endswith(".")


def test_a_file_with_another_difference_is_refused_for_that_difference_first(uml, monkeypatch):
    """Fix round 1, M1: a strength refusal would tell the developer to promote, after which the file would still be
    refused for its other difference; the other difference is named first."""
    restating = _restating(True, "2..4")

    def contributions(registry, name):
        item = restating(registry, name)
        if name == "acme_uml":
            for extension in item["extensions"]:
                if extension["extends"] == "acme.uml.Team":
                    extension["elements"] = [{**e, "meaning": "Edited"} if e["name"] == "name" else e
                                             for e in extension["elements"]]
        return item
    monkeypatch.setattr(store, "_VERIFIED", OrderedDict())
    monkeypatch.setattr(store, "module_contributions", contributions)
    with pytest.raises(ProtoValidationError, match=r"element 'name', field 'meaning'.*module evolution is designed"):
        _uml_strengths(uml)


# -- the rule's level as the file states it (Task 22k, ruling 4): exactly the install's record or the model's now ----

def _rule_level_file(level: str | None):
    """``module_contributions`` as a file of ``acme_promo`` edited to declare ``promo_cap`` at ``level`` (``None``:
    enforced, the structural form a promotion gives)."""
    real = store.module_contributions

    def contributions(registry, name):
        item = copy.deepcopy(real(registry, name))
        if name == "acme_promo":
            for extension in item["extensions"]:
                for constraint in extension.get("elements", []):
                    if constraint.get("name") == "promo_cap":
                        constraint.pop("level", None)
                        constraint.pop("enforced", None)
                        if level is not None:
                            constraint.update(enforced=False, level=level)
        return item
    return contributions


@pytest.fixture
def promo():
    """``acme_promo`` installed (its rule ``warned``) and one conforming customer, in memory; not promoted."""
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        db.run(lambda tr: tr.install_module("acme_promo"))

        def load(tr):
            s = semantic(tr)
            company = s.create("acme.core.Company", name="ACME")
            s.create(CUSTOMER, name="Bob", credit_limit=Decimal("1000"), company=company, region="north")
        db.run(load)
        yield db
    finally:
        space.close()


def _opened_with(db, monkeypatch, level):
    monkeypatch.setattr(store, "_VERIFIED", OrderedDict())
    monkeypatch.setattr(store, "module_contributions", _rule_level_file(level))
    return _levels(db)["level"]


def test_the_file_restates_the_install_record_or_the_level_now_and_nothing_between(promo, monkeypatch):
    promo.run(lambda tr: semantic(tr).promote(RULE, reason="the cap is a hard limit"), attribution=PERSON)
    assert _opened_with(promo, monkeypatch, "warned") == "structural"       # the install's record, unchanged
    assert _opened_with(promo, monkeypatch, None) == "structural"           # the model's level now
    with pytest.raises(ProtoValidationError) as between:
        _opened_with(promo, monkeypatch, "audited")
    message = str(between.value)
    assert "acme.sales.Customer.promo_cap at level 'audited'" in message
    assert "neither" in message and "at level 'warned'" in message and "at level 'structural'" in message
    assert "between" in message and "relax" in message
    assert "declare it at level 'structural' or at level 'warned'" in message
    assert "'relax' migration of acme.sales.Customer.promo_cap to level 'audited'" in message
    monkeypatch.undo()                                  # the path the message names, then the edited file opens
    proposal = promo.run(lambda tr: semantic(tr).declare_migration(
        "relax", RULE, to={"enforced": False, "level": "audited"}), attribution=PERSON)
    promo.run(lambda tr: semantic(tr).accept(proposal), attribution=PERSON)
    assert _opened_with(promo, monkeypatch, "audited") == "audited"


def test_a_level_below_both_names_both_levels_and_the_relax(promo, monkeypatch):
    promo.run(lambda tr: semantic(tr).promote(RULE, reason="the cap is a hard limit"), attribution=PERSON)
    with pytest.raises(ProtoValidationError) as below:
        _opened_with(promo, monkeypatch, "described")
    message = str(below.value)
    assert "looser than the stored model" in message and "at level 'warned'" in message
    assert "declare it at level 'structural' or at level 'warned'" in message and "relax" in message


def test_an_operational_level_of_its_own_names_the_rule_level_statement(promo, monkeypatch):
    """Not promoted: the file states 'audited' over the stored 'warned'.  The path is a rule_level statement, not a
    promotion (which would make the rule structural)."""
    with pytest.raises(ProtoValidationError) as higher:
        _opened_with(promo, monkeypatch, "audited")
    message = str(higher.value)
    assert "stricter than the stored model" in message and "rule_level" in message and "promote(" not in message
    monkeypatch.undo()                                  # the installed file again, to state the level in the database
    proposal = promo.run(lambda tr: semantic(tr).propose("rule_level", RULE, "audited"), attribution=PERSON)
    promo.run(lambda tr: semantic(tr).accept(proposal), attribution=PERSON)
    assert _opened_with(promo, monkeypatch, "audited") == "audited"
