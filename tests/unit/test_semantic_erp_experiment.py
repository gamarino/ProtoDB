"""The ERP schema of the agent experiment and its meaning-dependent questions (spec section 9; phase 0).

Catches: a schema smaller than 20 types, or one where an order reaches its contact by one path only (the
experiment needs several paths between the same entities); a build that is not deterministic; a question file
that lacks an axis (complexity, kind of meaning, questions the database cannot answer); a ground truth that is
zero or that two questions share (a wrong query could then pass); starting cells that do not mean what the
fixtures promise (a plain company with payments in two currencies, a key account's record in a company cell, an
active order with lines, a widget on none of its lines).
"""
import json
import os

import pytest

from proto_db.agent import operations

from benchmarks.semantic import agent_experiment as experiment
from docs.kit.semantic import erp_experiment
from proto_db import FileStorage, MutableObject, ObjectSpace
from proto_db.semantic import semantic

QUESTIONS = os.path.join(experiment.REPO, "benchmarks", "semantic", "questions-erp.json")


def role_paths(db, source: str, target: str, depth: int) -> list:
    """The role paths (tuples of role names) of the catalog from ``source`` to ``target`` of at most ``depth``
    steps, a breadth-first walk of the roles of each type and of its supertypes."""
    entities = semantic(db.new_transaction()).catalog()["entities"]

    def roles(type_name: str) -> list:
        entity = entities[type_name]
        found = [e for e in (*entity.get("attributes", ()), *entity.get("roles", ())) if "target" in e]
        for supertype in entity.get("supertypes", ()):
            found += roles(supertype)
        return found

    def is_a(type_name: str, wanted: str) -> bool:
        return type_name == wanted or any(is_a(s, wanted) for s in entities[type_name].get("supertypes", ()))
    paths, level = [], [((), source)]
    for _ in range(depth):
        level = [((*path, role["name"]), role["target"]) for path, type_name in level for role in roles(type_name)]
        paths += [path for path, type_name in level if is_a(type_name, target)]
    return paths


def ground_truths(db) -> dict:
    """The experiment's ground truth over ``questions-erp.json``: per question id, the expected answer."""
    questions = experiment.load_questions(QUESTIONS, erp=True)
    truth = experiment.ground_truth_in(db, questions, erp_experiment.question_cells(db), erp=True)
    return {q: t["expected"] for q, t in truth.items()}


def truths_of(path) -> dict:
    """Build the ERP at ``path`` and return its ground truths."""
    erp_experiment.build(str(path))
    space = ObjectSpace(FileStorage(str(path), create=True), modules_mapping=erp_experiment.MAPPING)
    try:
        return ground_truths(space.open_database(erp_experiment.DATABASE))
    finally:
        space.close()


def test_the_erp_schema_has_at_least_20_types(erp_db):
    assert len(semantic(erp_db.new_transaction()).catalog()["entities"]) == 26


def test_two_role_paths_connect_orders_and_persons(erp_db):
    assert {("contact",), ("opportunity", "contact")} <= set(role_paths(erp_db, "erp.SalesOrder", "erp.Person", depth=2))


def test_the_build_is_deterministic(tmp_path):
    assert truths_of(tmp_path / "a") == truths_of(tmp_path / "b")


def test_every_erp_question_has_its_axes():
    with open(QUESTIONS, encoding="utf-8") as f:
        qs = json.load(f)["questions"]
    assert len(qs) >= 16 and sum(q["ground_truth"] == "not_answerable" for q in qs) >= 4
    assert all(("answer" in q) == (q["ground_truth"] != "not_answerable") for q in qs)
    assert {q["complexity"] for q in qs} == {1, 2, 3}
    assert {q["meaning"] for q in qs} >= {"agreed_vs_current", "unit_dependent_term", "opaque_status", "implicit_unit"}


def test_every_erp_truth_is_non_zero_and_distinct(erp_db):
    truths = [t for t in ground_truths(erp_db).values() if t != "not_answerable"]
    assert all(t not in ("0", "0.00") for t in truths) and len(set(truths)) == len(truths)


def test_the_history_holds_two_redefinitions_with_an_order_between(erp_db):
    """The questions on evolution read this history (D107): booked_sales defined by the glossary, redefined by the
    credit policy, an order booked, the definition reverted by the sales director; each change attributed and
    with its reason."""
    statements = operations.history(erp_db, "erp.BusinessUnit.booked_sales")["statements"]
    decided = [(st["status"], st["attribution"]["agent"], st["version"]["number"]) for st in statements
               if st["status"] != "proposed"]
    assert [(status, agent) for status, agent, _ in decided] == [
        ("accepted", "sales-glossary"), ("replaced", "cfo"), ("replaced", "sales-director")]
    assert all(st["reason"] for st in statements if st["status"] == "replaced")
    first, credit, reversal = (number for _, _, number in decided)
    assert first < credit < reversal - 1         # a commit between the two redefinitions: the late order


def test_the_evolution_questions_tell_the_definitions_and_versions_apart(erp_db):
    """Each question on evolution has its own answer: the current definition, the previous one on today's data,
    and the figures as they stood at the first definition and at the credit policy; so an agent that reads the
    wrong version or the wrong definition is scored wrong."""
    truths = ground_truths(erp_db)
    evolution = [truths[q] for q in ("e10", "h02", "h03", "h04", "h05")]
    assert len(set(evolution)) == 5
    assert truths["h06"] == "not_answerable"


def test_the_loader_refuses_a_question_without_its_axes(tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"questions": [{"id": "x", "question": "How many?", "answer": "number",
                                              "ground_truth": {"query": "company_order_count"}}]}))
    with pytest.raises(experiment.ExperimentError, match="complexity"):
        experiment.load_questions(str(bad), erp=True)
    bad.write_text(json.dumps({"questions": [{"id": "x", "question": "How many?", "answer": "number", "complexity": 1,
                                              "meaning": None, "ground_truth": {"query": "no_such_query"}}]}))
    with pytest.raises(experiment.ExperimentError, match="no query"):
        experiment.load_questions(str(bad), erp=True)


def test_the_starting_cells_are_what_the_fixtures_promise(erp_db, erp_cells):
    s = semantic(erp_db.new_transaction())
    assert erp_cells["company"].startswith("erp.Company#") and type(s.get(MutableObject(erp_cells["company"]))
                                                                   .record).__name__ == "Company"
    key_account = erp_db.new_transaction().get_mutable(erp_cells["key_account"])
    assert erp_cells["key_account"].startswith("erp.Company#") and type(key_account).__name__ == "KeyAccount"
    order = s.get(MutableObject(erp_cells["order"]))
    assert order.state == "A" and len(list(order.lines)) >= 1
    assert erp_cells["widget"] not in {line.product.entity.name for line in order.lines}
    payments = s.query({"from": ["via", ["cell", erp_cells["company"]], "payments"]})["rows"]
    assert len({p.currency for p in payments}) == 2


def test_the_erp_states_what_sales_and_the_state_codes_mean(erp_db):
    s = semantic(erp_db.new_transaction())

    def total(**qualifiers):
        described = s.describe("erp.SalesOrder", qualifiers=qualifiers or None)
        return next(a for a in described["attributes"] if a["name"] == "total").get("meaning"), described

    assert total()[0] is None
    assert "invoices" in total(business_unit="Retail")[0] and "orders it books" in total(business_unit="Wholesale")[0]
    notes = s.describe("erp.SalesOrder")["notes"]
    assert {subject: kinds["value_meaning"]["en"].split(":")[0] for subject, kinds in notes.items()} == {
        "erp.SalesOrder.state=A": "Active", "erp.SalesOrder.state=H": "On hold for credit",
        "erp.SalesOrder.state=X": "Cancelled", "erp.SalesOrder.state=C": "Closed"}
