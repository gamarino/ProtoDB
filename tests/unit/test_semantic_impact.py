"""The impact report of a proposed model change (agent-ready system of record, step 2, W10; decisions D143 to D148).

Catches: a redefinition whose report does not name the verified queries whose figures move, or gives no figures
before and after (D107's booked-sales redefinition); a change that widens what a scoped caller reads, or that opens an
intent to agents, left out of the report, also when the budget is spent; a rule that gains offenders, or a migration
that converts or fails on stored records, left out or miscounted; a report whose budget ran out that presents a figure
as full or does not say which queries it did not run; a report that writes anything; a scoped agent's report that
differs with the slices it cannot see, or carries a section computed over every slice; ``propose`` asked for no
report that answers anything new.

Red first: ``test_a_planted_unscoped_figure_is_seen`` computes the agent's figures unscoped and sees the hidden slice
reach its report.
"""
from __future__ import annotations

import os
import shutil
import sys
from decimal import Decimal

import pytest

from proto_db import FileStorage, MemoryStorage, ObjectSpace
from proto_db.agent import operations
from proto_db.semantic import impact as impact_module
from proto_db.semantic import scopes, semantic
from proto_db.semantic.impact import impact_report
from proto_db.semantic.statements import in_force
from proto_db.values import MutableObject
from tests.support import demo_server
from tests.support.demo_server import build_demo
from tests.support.semantic_statements import ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(300)]

UNIT = "erp.BusinessUnit"
#: The demonstration's modules, and the one that opens two intents of ``erp.Opportunity`` to agents (chapter 17).
DEMO_MAPPING = {**build_demo.MAPPING, "erp_actions": "erp_actions"}


def booked(unit: str) -> dict:
    return {"question": f"What are {unit}'s booked sales?",
            "tree": {"from": ["extent", UNIT], "where": ["==", ["attr", "name"], ["const", unit]],
                     "aggregate": ["sum", ["attr", "booked_sales"]]}}


ORDERS = {"question": "How many orders are there?", "tree": {"from": ["extent", "erp.SalesOrder"],
                                                             "aggregate": ["count"]}}


@pytest.fixture(scope="module")
def demo(tmp_path_factory):
    out = str(tmp_path_factory.mktemp("demo"))
    facts = demo_server.build(out)
    return os.path.join(out, "space"), facts


@pytest.fixture
def db(demo, tmp_path):
    """A writable copy of the demonstration, with three verified queries: North's and South's booked sales, and the
    number of orders."""
    copy = str(tmp_path / "space")
    shutil.copytree(demo[0], copy)
    space = ObjectSpace(FileStorage(copy), modules_mapping=DEMO_MAPPING)
    try:
        database = space.open_database(build_demo.DATABASE)

        def verify(tr):
            s = semantic(tr)
            return {name: s.accept(s.propose("verified_query", subject, value))
                    for name, subject, value in (("north", UNIT, booked("North")), ("south", UNIT, booked("South")),
                                                 ("orders", "erp.SalesOrder", ORDERS))}
        database.verified = database.run(verify, attribution=build_demo.GLOSSARY)
        yield database
    finally:
        space.close()


def redefinition(expression=None):
    """The CFO's redefinition of ``booked_sales`` (D107): orders on hold are left out too."""
    expression = expression or ["sum", "orders", ["attr", "total"], build_demo.NOT_CANCELLED_NOR_ON_HOLD]

    def change(tr):
        s = semantic(tr)
        [current] = in_force(s.statements(subject="erp.BusinessUnit.booked_sales", kind="defined_concept"))
        s.replace(current["id"], expression, reason=build_demo.CREDIT_REASON)
    return change


def principal(db, name: str) -> MutableObject:
    from proto_db.agent.mcp_server import find_principal
    return find_principal(db, name)


def newest(db) -> int:
    return db.history()[0].version


# -- the verified queries (D107's redefinition) ----------------------------------------------------------------------

def test_the_booked_sales_redefinition_names_the_figures_that_move(db):
    version = newest(db)
    report = impact_report(db, redefinition(), attribution=build_demo.CREDIT_POLICY)
    moved = {entry["id"]: entry for entry in report["verified_queries"]}
    assert set(moved) == {db.verified["north"], db.verified["south"]}
    north = moved[db.verified["north"]]
    assert north["question"] == "What are North's booked sales?" and north["subject"] == UNIT
    assert north["before"] == {"rows": [{"sum": Decimal("1219.10")}]}
    assert north["after"] == {"rows": [{"sum": Decimal("725.70")}]}     # order 102, on hold (493.40), left out
    assert moved[db.verified["south"]]["before"] == {"rows": [{"sum": Decimal("740.00")}]}
    assert moved[db.verified["south"]]["after"] == {"rows": [{"sum": Decimal("668.00")}]}
    assert report["unchanged"] == [db.verified["orders"]]
    assert report["complete"] is True and report["not_run"] == []
    assert report["acceptance"] == {"evaluated": True, "refusal": None, "commits": True, "audits": {}}
    assert report["version"]["number"] == version and newest(db) == version      # nothing written
    assert report["scopes"] == [] and report["intents"] == [] and report["principals"] == []


def test_a_proposal_is_reported_by_its_id_and_the_report_is_recomputed_on_request(db):
    proposal = db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", {
        "question": "How many orders are on hold?", "tree": {"from": ["extent", "erp.SalesOrder"],
                                                             "where": ["==", ["attr", "state"], ["const", "H"]],
                                                             "aggregate": ["count"]}}), attribution=ann)
    first = impact_report(db, proposal)
    [added] = first["verified_queries"]
    assert added["id"] == proposal and added["before"] is None and added["after"] == {"rows": [{"count": 2}]}
    assert first["change"] == {"statement": proposal}

    def hold(tr):
        s = semantic(tr)
        [order] = s.query({"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "number"], ["const", 101]]},
                          members=True)["members"]
        s.update(order.entity, state="H")
    db.run(hold, attribution=build_demo.ORDER_DESK)
    again = impact_report(db, proposal)
    assert again["verified_queries"][0]["after"] == {"rows": [{"count": 3}]}
    assert again["version"]["number"] == first["version"]["number"] + 1


def test_the_acceptance_of_a_proposal_ignores_the_policy_but_is_never_committed(db):
    """The policy says who may accept; the report says what the acceptance would do, so it is evaluated without one and
    nothing is written."""
    proposal = db.run(lambda tr: semantic(tr).propose("example", UNIT, {"en": "North"}), attribution=ann)
    version = newest(db)
    report = impact_report(db, proposal)
    assert report["acceptance"]["refusal"] is None and newest(db) == version
    tr = db.new_transaction()
    try:
        assert any(item["id"] == proposal and item["status"] == "proposed"
                   for item in semantic(tr).statements(subject=UNIT))
    finally:
        tr.abort()


# -- what a scoped caller may read, and what agents may do -----------------------------------------------------------

def _reader_role(tr):
    [role] = semantic(tr).query({"from": ["extent", "proto.Role"], "where": ["==", ["attr", "name"],
                                                                             ["const", "demo-reader"]]},
                                members=True)["members"]
    return role.entity, list(role.record.readable)


def test_a_role_that_reads_one_more_type_widens_every_principal_holding_it(db):
    def widen(tr):
        role, readable = _reader_role(tr)
        semantic(tr).update(role, readable=readable + ["erp.Opportunity"])
    report = impact_report(db, widen, attribution=build_demo.ACCESS)
    widened = {entry["name"]: entry["widened"] for entry in report["principals"]}
    assert set(widened) == {"public-reader", "north-analyst", "south-analyst"}
    for found in widened.values():
        assert {"type_name": "erp.Opportunity", "reason": "readable"} in found


def test_a_binding_that_gains_a_value_is_listed(db):
    north = principal(db, "north-analyst")

    def bind(tr):
        s = semantic(tr)
        stored = s.get(north).bindings
        s.update(north, bindings={"company": [*stored["company"], "SOUTH"]})
    report = impact_report(db, bind, attribution=build_demo.ACCESS)
    [entry] = report["principals"]
    assert entry["name"] == "north-analyst" and entry["principal"] == north
    assert {"type_name": UNIT, "reason": "wider"} in entry["widened"]
    # A code matches only an attribute key (the unit's own code); the types keyed by the unit's handle read nothing
    # more, so they are not listed as wider.
    assert [w["type_name"] for w in entry["widened"]] == [UNIT]


def test_a_change_that_widens_is_listed_even_when_the_budget_is_spent(db):
    def widen(tr):
        role, readable = _reader_role(tr)
        semantic(tr).update(role, readable=readable + ["erp.Opportunity"])
    report = impact_report(db, widen, attribution=build_demo.ACCESS, records=1)
    assert len(report["principals"]) == 3 and report["complete"] is False


def test_an_install_that_gives_a_type_its_scope_widens_the_roles_that_list_it():
    """A role may list a type that declares no scope: no scoped caller reads it.  Declaring the scope opens it."""
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        db.run(lambda tr: tr.install_module("proto"))

        def people(tr):
            s = semantic(tr)
            role = scopes.create_role(s, "sales", ["acme.sales.Order"])
            company = s.create("acme.core.Company", name="North")
            return scopes.create_principal(s, "north-agent", kind="agent", roles=[role],
                                           bindings={"company": [company]})
        agent = db.run(people)
        report = impact_report(db, lambda tr: tr.install_module("acme_scoped"))
        [entry] = report["principals"]
        assert entry["principal"] == agent
        assert {"type_name": "acme.sales.Order", "reason": "readable"} in entry["widened"]
        shared = {entry["type_name"]: entry for entry in report["scopes"]}
        assert shared["acme.catalog.Product"]["became_shared"] is True
        assert shared["acme.sales.Order"]["before"] is None and shared["acme.sales.Order"]["widens"] is True
    finally:
        space.close()


def test_opening_an_intent_to_agents_is_listed_even_when_the_budget_is_spent(db):
    for budget in (None, 1):
        report = impact_report(db, lambda tr: tr.install_module("erp_actions"), records=budget)
        opened = {entry["intent"]: entry for entry in report["intents"]}
        assert opened["erp.Opportunity.reassess"] == {"intent": "erp.Opportunity.reassess", "before": None,
                                                      "after": "allowed", "opens": True, "runs_as_before": None,
                                                      "runs_as_after": "caller", "widens": False}
        assert opened["erp.Opportunity.win"]["after"] == "propose" and opened["erp.Opportunity.win"]["opens"]
        assert "erp.Opportunity.move_to" not in opened


# -- rules and migrations ---------------------------------------------------------------------------------------------

@pytest.fixture
def acme():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        db = space.new_database("db")
        for name in ("acme_sales", "acme_rules", "acme_qty", "acme_migrate"):
            db.run(lambda tr, name=name: tr.install_module(name))
        yield db
    finally:
        space.close()


def test_a_rule_that_gains_offenders_is_listed_with_how_many(acme):
    def load(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        return [s.create("acme.sales.Customer", name=name, credit_limit=Decimal(limit), company=company)
                for name, limit in (("Bob", 9000), ("Ann", 7000), ("Cid", 100))]
    bob, cid_ann, _ = acme.run(load)
    exempt = [acme.run(lambda tr, who=who: semantic(tr).accept(semantic(tr).propose(
        "rule_exception", "acme.sales.Customer.limit_cap", (who.name, "board approval"))), attribution=ann)
        for who in (bob, cid_ann)]
    report = impact_report(acme, lambda tr: [semantic(tr).retract(sid, reason="approvals lapsed") for sid in exempt],
                           attribution=ann)
    [rule] = report["rules"]
    assert rule["rule"] == "acme.sales.Customer.limit_cap" and rule["level"] == "warned"
    assert rule["gained"] == 2 and rule["before"]["violators"] == 0 and rule["after"]["violators"] == 2
    assert sorted(rule["sample"]) == sorted([bob.name, cid_ann.name])


def test_a_migration_lists_what_it_converts_and_what_it_fails_on(acme):
    items = acme.run(lambda tr: [semantic(tr).create("acme.inv.Item", qty=q, label=f"item {q}") for q in (3, 5)])
    failing = acme.run(lambda tr: semantic(tr).declare_migration(
        "change_type", "acme.inv.Item.qty", to={"value_type": "str"}, conversion=["attr", "qty"]))
    report = impact_report(acme, failing)
    [migration] = report["migrations"]
    assert migration["op"] == "change_type" and migration["subject"] == "acme.inv.Item.qty"
    assert migration["converted"] == 0 and migration["failed"] == 2
    assert sorted(f["cell"] for f in migration["failures"]) == sorted(item.name for item in items)
    assert report["acceptance"]["refusal"]["code"] == "migration.conversion_failed"     # D106's audit
    renamed = acme.run(lambda tr: semantic(tr).declare_migration("rename", "acme.inv.Item.label",
                                                                 to={"name": "title"}))
    [migration] = impact_report(acme, renamed)["migrations"]
    assert migration["converted"] == 2 and migration["failed"] == 0


# -- the budget -------------------------------------------------------------------------------------------------------

def test_a_report_whose_budget_is_spent_says_so_and_shows_no_partial_figure(db):
    report = impact_report(db, redefinition(), attribution=build_demo.CREDIT_POLICY, records=3)
    assert report["complete"] is False
    skipped = {entry["id"]: entry for entry in report["not_run"] if entry["section"] == "verified_queries"}
    shown = {entry["id"] for entry in report["verified_queries"]} | set(report["unchanged"])
    assert skipped and not set(skipped) & shown
    assert set(skipped) | shown == set(db.verified.values())
    assert all(entry["reason"] == "budget" and entry["field"] == "records" for entry in skipped.values())


def test_a_verified_query_with_parameters_is_not_run_and_says_why(db):
    db.run(lambda tr: semantic(tr).accept(semantic(tr).propose("verified_query", UNIT, {
        "question": "What are a unit's booked sales?", "parameters": {"unit": "str"},
        "tree": {"from": ["extent", UNIT], "where": ["==", ["attr", "name"], ["param", "unit"]],
                 "aggregate": ["sum", ["attr", "booked_sales"]]}})), attribution=build_demo.GLOSSARY)
    report = impact_report(db, redefinition(), attribution=build_demo.CREDIT_POLICY)
    [skipped] = report["not_run"]
    assert skipped["section"] == "verified_queries" and skipped["reason"] == "parameters"
    assert report["complete"] is False


# -- what a scoped agent sees -----------------------------------------------------------------------------------------

def _hide_more(db, count: int):
    """``count`` more South orders, on hold: they move every South figure and are out of North's slice."""
    def more(tr):
        s = semantic(tr)
        [south] = s.query({"from": ["extent", UNIT], "where": ["==", ["attr", "name"], ["const", "South"]]},
                          members=True)["members"]
        [order] = s.query({"from": ["extent", "erp.SalesOrder"], "where": ["==", ["attr", "number"], ["const", 201]]},
                          members=True)["members"]
        [widget] = s.query({"from": ["extent", "erp.Product"], "where": ["==", ["attr", "name"], ["const", "widget"]]},
                           members=True)["members"]
        for n in range(count):
            created = s.create("erp.SalesOrder", number=900 + n, state="H", customer=order.record.customer,
                               contact=order.record.contact, opportunity=order.record.opportunity,
                               business_unit=south.entity)
            s.relate("erp.OrderLine", order=created, product=widget.entity, quantity=Decimal(1),
                     agreed_price=Decimal("31.00"))
    db.run(more, attribution=build_demo.ORDER_DESK)


def _agent_view(db, proposal, who: str) -> dict:
    answer = operations.impact(db, proposal, principal=principal(db, who))
    answer.pop("version")
    return answer


def test_a_scoped_agent_reads_its_slice_of_the_report_and_nothing_else(db):
    proposal = db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", {
        "question": "How many orders are on hold?", "tree": {"from": ["extent", "erp.SalesOrder"],
                                                             "where": ["==", ["attr", "state"], ["const", "H"]],
                                                             "aggregate": ["count"]}}), attribution=ann)
    first = _agent_view(db, proposal, "north-analyst")
    [added] = first["verified_queries"]
    assert added["after"] == {"rows": [{"count": 1}]}            # North's order 102 only
    assert set(first["withheld"]) == {"acceptance", "rules", "migrations"}
    for section in first["withheld"]:
        assert section not in first
    unscoped = operations.impact(db, proposal)
    assert unscoped["verified_queries"][0]["after"] == {"rows": [{"count": 2}]}
    _hide_more(db, 1)
    assert _agent_view(db, proposal, "north-analyst") == first
    _hide_more(db, 10)
    assert _agent_view(db, proposal, "north-analyst") == first
    assert operations.impact(db, proposal)["verified_queries"][0]["after"] == {"rows": [{"count": 13}]}


def test_a_scoped_agents_figures_say_they_are_over_its_slice(db):
    """D151: a figure of the report computed in the caller's slice carries the caveat computed_in_slice; the
    unscoped report carries none."""
    proposal = db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", {
        "question": "How many orders are on hold?", "tree": {"from": ["extent", "erp.SalesOrder"],
                                                             "where": ["==", ["attr", "state"], ["const", "H"]],
                                                             "aggregate": ["count"]}}), attribution=ann)
    [added] = _agent_view(db, proposal, "north-analyst")["verified_queries"]
    assert added["caveats"] == [{"kind": "computed_in_slice", "types": ["erp.SalesOrder"],
                                 "note": operations.SLICE_NOTE}]
    assert all("caveats" not in entry for entry in operations.impact(db, proposal)["verified_queries"])


def test_a_scoped_caller_sees_only_its_own_widening(db):
    north = principal(db, "north-analyst")

    def widen(tr):
        role, readable = _reader_role(tr)
        semantic(tr).update(role, readable=readable + ["erp.Opportunity"])
    seen = impact_report(db, widen, attribution=build_demo.ACCESS, principal=north)
    assert [entry["name"] for entry in seen["principals"]] == ["north-analyst"]
    assert len(impact_report(db, widen, attribution=build_demo.ACCESS)["principals"]) == 3


def test_a_planted_unscoped_figure_is_seen(db, monkeypatch):
    """Red first for the leak test: computing the agent's figures without its scope shows the hidden slice."""
    proposal = db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", ORDERS | {
        "question": "How many orders, counted again?"}), attribution=ann)
    first = _agent_view(db, proposal, "north-analyst")
    monkeypatch.setattr(impact_module, "_viewing", lambda source, viewer: semantic(source))
    _hide_more(db, 3)
    assert _agent_view(db, proposal, "north-analyst") != first


# -- the agent interface ----------------------------------------------------------------------------------------------

AGENT = {"agent": "claude", "on_behalf_of": "carla", "activity": "propose"}


def test_propose_attaches_the_report_only_when_asked(db):
    statement = {"kind": "verified_query", "subject": "erp.SalesOrder", "value": {
        "question": "How many orders are closed?", "tree": {"from": ["extent", "erp.SalesOrder"],
                                                            "where": ["==", ["attr", "state"], ["const", "C"]],
                                                            "aggregate": ["count"]}}}
    plain = operations.propose(db, statement, attribution=AGENT)
    assert set(plain) == {"id"}
    answered = operations.propose(db, {**statement, "reason": "again"}, attribution=AGENT, impact=True)
    assert set(answered) == {"id", "impact"}
    assert answered["impact"]["change"] == {"statement": answered["id"]}
    assert answered["impact"]["verified_queries"][0]["after"] == {"rows": [{"count": 2}]}
    dry = operations.propose(db, {**statement, "reason": "dry"}, attribution=AGENT, dry_run=True, impact=True)
    assert dry["dry_run"] is True and dry["refusal"] is None
    assert dry["impact"]["verified_queries"][0]["after"] == {"rows": [{"count": 2}]}


def test_the_agent_report_is_json(db):
    import json
    report = operations.impact(db, db.run(lambda tr: semantic(tr).propose("example", UNIT, {"en": "x"}),
                                          attribution=ann))
    assert json.loads(json.dumps(report)) == report


def test_a_writing_server_offers_impact_and_a_read_only_one_does_not(db):
    import asyncio
    import json
    from proto_db.agent import mcp_server
    proposal = db.run(lambda tr: semantic(tr).propose("verified_query", "erp.SalesOrder", ORDERS | {
        "question": "How many orders, once more?"}), attribution=ann)
    server = mcp_server.build_server(db)
    assert "impact" in [tool.name for tool in asyncio.run(server.list_tools())]
    result = asyncio.run(server.call_tool("impact", {"statement": proposal}))
    blocks = result[0] if isinstance(result, tuple) else result
    answer = json.loads(blocks[0].text)
    assert answer["verified_queries"][0]["after"] == {"rows": [{"count": 8}]}
    read_only = mcp_server.build_server(db, read_only=True)
    assert "impact" not in [tool.name for tool in asyncio.run(read_only.list_tools())]


def test_raw_mode_has_no_impact_report(db):
    """Raw mode (the experiment's control group) has no catalog: the impact tool and propose refuse to report rather
    than serve the catalog's questions and figures.  Its server still offers the tool, as the catalog server does, so
    the control arm is told nothing about its arm (Task 12A ruling; D148 amendment)."""
    import asyncio
    from proto_db.agent import mcp_server
    raw = mcp_server.build_server(db, raw=True)
    assert "impact" in [tool.name for tool in asyncio.run(raw.list_tools())]
    with pytest.raises(Exception) as caught:
        operations.impact(db, "any", raw=True)
    assert operations.refusal(caught.value, db=db)["code"] == "mode.not_available"
    with pytest.raises(Exception) as caught:
        operations.propose(db, {"kind": "example", "subject": "erp.SalesOrder", "value": {"en": "order 7"}},
                           attribution=ann, raw=True, impact=True)
    assert operations.refusal(caught.value, db=db)["code"] == "mode.not_available"
