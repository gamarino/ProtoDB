"""History for agents, the trust of an answer and value grounding (Task 22i; decisions D95, D96, D97).

Catches: a ``history`` that reads another store than the statements, that misnames what a statement did, that loses
who proposed and who decided, or that shows what ``describe`` and ``query`` keep from an agent (a statement about a
withheld attribute, a hidden label, a verified query that reads a withheld attribute, a defined concept whose
expression reads one, also after it was retracted); a ``describe`` ``as_of`` that does not read the version it
names or that screens it under a looser policy than today's; a ``query`` answer whose trust is not the server's own
account of how it was produced (a caller-supplied marker, ``checked`` without a check, ``verified`` without a
verified query); a ``check_answerable`` that does not ground a word in an attribute's declared values; and any of
these offered in the experiment's baseline.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json

import pytest

from proto_db.agent import operations
from proto_db.agent.mcp_server import build_server
from proto_db.errors import ProtoValidationError
from proto_db.semantic import semantic
from proto_db.semantic.statements import in_force
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import Database, ObjectSpace
from tests.support.semantic_statements import MEANING, accepted, ann
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

AGENT = {"agent": "mcp-agent", "on_behalf_of": "operator", "activity": "propose"}
ORDER, CUSTOMER = "acme.sales.Order", "acme.sales.Customer"
NUMBER = f"{ORDER}.number"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    database = space.new_database("db")
    database.run(lambda tr: tr.install_module("acme_sales"))
    return database


@pytest.fixture
def cells(db):
    return {"company": _load(db)["company"].name}


def _propose(db, kind, subject, value, attribution=AGENT, **fields) -> str:
    return db.run(lambda tr: semantic(tr).propose(kind, subject, value, **fields), attribution=attribution)


def _decide(db, how: str, statement_id: str, *args, attribution=ann, **fields) -> str:
    return db.run(lambda tr: getattr(semantic(tr), how)(statement_id, *args, **fields), attribution=attribution)


# -- history (D95) ---------------------------------------------------------------------------------------------------

def test_history_tells_what_each_statement_did_who_did_it_and_when(db):
    first = _propose(db, "definition", NUMBER, {"en": "The order's number"}, reason="it had none",
                     evidence=["ticket 7"])
    accepting = _decide(db, "accept", first, reason="agreed")
    replacing = _decide(db, "replace", accepting, {"en": "Sequential per company"}, reason="sharper")
    second = _propose(db, "definition", NUMBER, {"en": "A number"})
    withdrawing = _decide(db, "withdraw", second, reason="vague")
    answer = operations.history(db, NUMBER)
    assert answer["subject"] == NUMBER and set(answer["version"]) == {"number", "ref"}
    entries = answer["statements"]
    assert [e["id"] for e in entries] == [first, accepting, replacing, second, withdrawing]
    assert [e["status"] for e in entries] == ["proposed", "accepted", "replaced", "proposed", "withdrawn"]
    assert [e["in_force"] for e in entries] == [False, False, True, False, False]
    assert [e["attribution"] for e in entries] == [AGENT, ann, ann, AGENT, ann]
    assert entries[0]["value"] == {"en": "The order's number"} and entries[0]["reason"] == "it had none"
    assert entries[0]["evidence"] == ["ticket 7"] and entries[0]["superseded_by"] == [accepting]
    assert entries[1]["supersedes"] == first and entries[1]["reason"] == "agreed"
    assert entries[2]["value"] == {"en": "Sequential per company"} and entries[2]["superseded_by"] == []
    numbers = [e["version"]["number"] for e in entries]
    assert numbers == sorted(numbers) and len(set(numbers)) == 5 and all(set(e["version"]) == {"number"}
                                                                          for e in entries)
    old = operations.describe(db, ORDER, as_of=entries[1]["version"]["number"])
    assert old["version"]["number"] == numbers[1]
    assert next(a for a in old["attributes"] if a["name"] == "number")["meaning"] == "The order's number"
    json.dumps(answer)


def test_a_retraction_is_in_the_history(db):
    accepting = accepted(db, "definition", CUSTOMER, {"en": MEANING})
    retracting = _decide(db, "retract", accepting, reason="the module's meaning was right")
    entries = operations.history(db, CUSTOMER)["statements"]
    assert [e["status"] for e in entries] == ["proposed", "accepted", "retracted"]
    assert entries[-1]["id"] == retracting and entries[-1]["reason"] == "the module's meaning was right"
    assert not any(e["in_force"] for e in entries)


def test_the_history_of_a_statement_is_its_chain(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"]}
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": tree})
    accepted(db, "scope_note", ORDER, {"en": "orders of every company"})
    chain = operations.history(db, vid)["statements"]
    assert [e["status"] for e in chain] == ["proposed", "accepted"] and chain[-1]["id"] == vid
    assert chain[-1]["value"]["question"] == "How many orders?"
    kinds = [e["kind"] for e in operations.history(db, ORDER)["statements"]]
    assert kinds == ["verified_query", "verified_query", "scope_note", "scope_note"]


def test_an_attributes_history_holds_the_meanings_of_its_values(db):
    accepted(db, "value_meaning", f"{ORDER}.state=open", {"en": "Still editable"})
    [proposal, acceptance] = operations.history(db, f"{ORDER}.state")["statements"]
    assert acceptance["subject"] == f"{ORDER}.state=open" and acceptance["value"] == {"en": "Still editable"}
    with pytest.raises(ProtoValidationError, match="history of the attribute"):
        operations.history(db, f"{ORDER}.state=open")


def test_a_statement_about_a_withheld_attribute_is_redacted(db):
    proposal = _propose(db, "example", f"{CUSTOMER}.name", {"en": "Bob Marley, 12 Main St"}, reason="Bob asked",
                        evidence=["mail from Bob"])
    _decide(db, "accept", proposal)
    entries = operations.history(db, f"{CUSTOMER}.name")["statements"]
    assert [e["status"] for e in entries] == ["proposed", "accepted"]
    assert "Bob" not in json.dumps(entries)
    reads = {"reads": {"type_name": CUSTOMER, "name": "name", "sensitivity": "personal"}}
    for entry in entries:
        assert entry["redacted"] == reads and entry["subject"] == f"{CUSTOMER}.name"
        assert not {"value", "reason", "evidence", "qualifiers"} & set(entry)
    assert entries[0]["attribution"] == AGENT and entries[1]["attribution"] == ann


def test_describe_redacts_the_notes_on_a_withheld_attribute_as_history_does(db):
    """Final review M1 (amends D95): a free-text note is where personal data gets typed; ``describe`` keeps the
    note's kind and says why it is redacted, exactly as ``history`` judges the statement, in every mode."""
    accepted(db, "example", f"{CUSTOMER}.name", {"en": "Bob Marley, 12 Main St"})
    accepted(db, "scope_note", f"{CUSTOMER}.name", {"en": "Bob's legal name"})
    accepted(db, "example", f"{ORDER}.number", {"en": "1042"})                     # not withheld: shown
    reads = {"redacted": {"reads": {"type_name": CUSTOMER, "name": "name", "sensitivity": "personal"}}}
    for answer in (operations.describe(db, CUSTOMER), operations.describe(db, CUSTOMER, baseline=True)):
        assert "Bob" not in json.dumps(answer)
        assert answer["notes"][f"{CUSTOMER}.name"] == {"example": reads, "scope_note": reads}
    assert operations.describe(db, ORDER)["notes"][f"{ORDER}.number"] == {"example": [{"en": "1042"}]}
    tr = db.new_transaction()
    try:          # a program reads its own database: the semantic session is not screened
        assert semantic(tr).describe(CUSTOMER)["notes"][f"{CUSTOMER}.name"]["example"] == \
            [{"en": "Bob Marley, 12 Main St"}]
    finally:
        tr.abort()


def test_a_hidden_label_is_never_shown(db):
    accepted(db, "hidden_label", ORDER, {"en": "purchase thingy"})
    entries = operations.history(db, ORDER)["statements"]
    assert all(e["redacted"] == {"hidden_label": True} for e in entries) and "thingy" not in json.dumps(entries)


def test_a_verified_query_that_reads_a_withheld_attribute_is_redacted(db, cells):
    tree = {"from": ["via", ["cell", cells["company"]], "customers"], "where": ["==", ["attr", "name"], ["const", "Bob"]]}
    vid = accepted(db, "verified_query", CUSTOMER, {"question": "Who is Bob?", "tree": tree})
    for subject in (CUSTOMER, vid):
        entries = operations.history(db, subject)["statements"]
        assert entries and all(e["redacted"] == {"withheld_query": True} for e in entries)
        assert "Bob" not in json.dumps(entries)


def test_a_defined_concept_that_reads_a_withheld_attribute_stays_redacted_after_retraction(db):
    concept = f"{CUSTOMER}.is_bob"
    acceptance = accepted(db, "defined_concept", concept, ["==", ["attr", "name"], ["const", "Bob"]])
    reads = {"reads": {"type_name": CUSTOMER, "name": "name", "sensitivity": "personal"}}
    assert all(e["redacted"] == reads for e in operations.history(db, concept)["statements"])
    _decide(db, "retract", acceptance, reason="a person's name is no concept")
    entries = operations.history(db, concept)["statements"]
    assert [e["status"] for e in entries] == ["proposed", "accepted", "retracted"]
    assert all(e["redacted"] == reads for e in entries) and "Bob" not in json.dumps(entries)


def test_a_rule_has_a_history_screened_by_what_it_reads(space):
    db = space.new_database("rules")
    db.run(lambda tr: tr.install_module("acme_sales"))
    db.run(lambda tr: tr.install_module("acme_rules"))
    rule = f"{CUSTOMER}.limit_cap"
    accepted(db, "scope_note", rule, {"en": "credit above 5000 waits for finance"})
    assert [e["value"] for e in operations.history(db, rule)["statements"]] == [
        {"en": "credit above 5000 waits for finance"}] * 2
    db.run(lambda tr: tr.install_module("acme_tighten"))       # credit_limit is secret from now on
    entries = operations.history(db, rule)["statements"]
    assert all(e["redacted"] == {"reads": {"type_name": CUSTOMER, "name": "credit_limit", "sensitivity": "secret"}}
               for e in entries)


@pytest.mark.parametrize("subject, message", [("acme.sales.Nothing", "neither"), (f"{ORDER}.colour", "neither"),
                                              ("stmt#" + "0" * 32, "no statement"), (7, "str")])
def test_history_refuses_what_names_nothing(db, subject, message):
    with pytest.raises(ProtoValidationError, match=message):
        operations.history(db, subject)


def test_raw_mode_has_no_history(db):
    with pytest.raises(ProtoValidationError, match="Raw mode"):
        operations.history(db, ORDER, raw=True)


# -- describe as of a version (D95) ----------------------------------------------------------------------------------

def test_describe_reads_the_model_as_of_a_version(db):
    ref = base64.b64encode(_current_ref(db)).decode("ascii")
    accepted(db, "definition", CUSTOMER, {"en": MEANING})
    assert operations.describe(db, CUSTOMER)["meaning"] == MEANING and "version" not in operations.describe(db, CUSTOMER)
    old = operations.describe(db, CUSTOMER, as_of=ref)
    assert old["meaning"] != MEANING and old["version"]["ref"] == ref
    with pytest.raises(ProtoValidationError, match="as_of"):
        operations.describe(db, CUSTOMER, as_of="not a ref!")
    for number in (-1, operations.describe(db, CUSTOMER, as_of=ref)["version"]["number"] + 99):
        with pytest.raises(ProtoValidationError, match="no version"):
            operations.describe(db, CUSTOMER, as_of=number)
    with pytest.raises(ProtoValidationError, match="baseline"):
        operations.describe(db, CUSTOMER, as_of=ref, baseline=True)


def test_describe_as_of_names_the_version_when_the_type_is_not_there(space):
    db = space.new_database("late")
    db.run(lambda tr: tr.install_module("acme_sales"))
    ref = base64.b64encode(_current_ref(db)).decode("ascii")
    db.run(lambda tr: tr.install_module("acme_rush"))
    assert operations.describe(db, "acme.sales.RushOrder")["type_name"] == "acme.sales.RushOrder"
    with pytest.raises(ProtoValidationError, match="version read"):
        operations.describe(db, "acme.sales.RushOrder", as_of=ref)


def test_describe_as_of_screens_under_todays_policy_too(space):
    db = space.new_database("tight")
    db.run(lambda tr: tr.install_module("acme_sales"))
    company = _load(db)["company"].name
    tree = {"from": ["via", ["cell", company], "customers"], "where": [">", ["attr", "credit_limit"], ["const", 500]],
            "aggregate": ["count"]}
    accepted(db, "verified_query", CUSTOMER, {"question": "How many big customers?", "tree": tree})
    ref = base64.b64encode(_current_ref(db)).decode("ascii")
    assert operations.describe(db, CUSTOMER, as_of=ref)["verified_queries"]
    db.run(lambda tr: tr.install_module("acme_tighten"))
    described = operations.describe(db, CUSTOMER, as_of=ref)
    assert "verified_queries" not in described
    assert next(a for a in described["attributes"] if a["name"] == "credit_limit")["sensitivity"] == "secret"


def test_a_required_fields_rule_is_screened_by_its_field(db):
    """``Type.field.required`` reads its field alone: withheld exactly when the field is (review 22i, minor 5)."""
    policy = operations._Withholding(operations._verified_catalog(semantic(db.snapshot_at(_current_ref(db))), "t"))
    assert not policy.rule_withheld(f"{NUMBER}.required")
    assert policy.rule_withheld(f"{CUSTOMER}.name.required")
    assert operations._Strictest(policy, policy).rule_withheld(f"{CUSTOMER}.name.required")
    assert operations._subject_finding(policy, f"{NUMBER}.required", {}) is None


def _current_ref(db) -> bytes:
    tr = db.new_transaction()
    try:
        return tr.snapshot_ref
    finally:
        tr.abort()


# -- the MCP tools and the baseline ----------------------------------------------------------------------------------

def _call(server, tool, arguments):
    result = asyncio.run(server.call_tool(tool, arguments))
    content = result[0] if isinstance(result, tuple) else result
    return content[0].text


def test_the_server_serves_history_and_describe_as_of(db):
    accepted(db, "definition", CUSTOMER, {"en": MEANING})
    server = build_server(db)
    tools = {t.name: t for t in asyncio.run(server.list_tools())}
    assert "history" in tools and "as_of" in tools["describe"].inputSchema["properties"]
    entries = json.loads(_call(server, "history", {"subject": CUSTOMER}))["statements"]
    assert [e["status"] for e in entries] == ["proposed", "accepted"]
    number = entries[0]["version"]["number"]
    assert json.loads(_call(server, "describe", {"type_name": CUSTOMER, "as_of": number}))["meaning"] != MEANING


def test_the_baseline_offers_none_of_it_and_its_texts_are_unchanged(db):
    """The baseline's tools, their descriptions and argument schemas are the 2026-11-18 interface's, byte for byte."""
    for checked, pinned in ((False, "97529e0de622b96b919162f792775117c2fb914798060fa4906e5a984aeb7f8a"),
                            (True, "f45bb36e8bfeb8eb9a300f58e385a7f69c78b4735c031ecaacb464a6b5f78d3c")):
        tools = asyncio.run(build_server(db, baseline=True, checked=checked).list_tools())
        text = json.dumps([[t.name, t.description, t.inputSchema] for t in tools], sort_keys=True)
        assert hashlib.sha256(text.encode("utf-8")).hexdigest() == pinned


# -- the trust of an answer (D96) ------------------------------------------------------------------------------------

def _count(cells) -> dict:
    return {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["count"]}


def test_an_answer_says_how_it_was_produced(db, cells):
    assert operations.query(db, _count(cells))["trust"] == {"basis": "unchecked"}
    assert operations.query(db, _count(cells), checked=True)["trust"] == {"basis": "checked"}
    assert operations.query(db, _count(cells), raw=True)["trust"] == {"basis": "unchecked"}
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count(cells)})
    accepted_in = db.history()[0].version        # the version the acceptance's commit produced
    db.run(lambda tr: None)
    for checked in (False, True):
        trust = operations.query(db, {"verified": vid}, checked=checked)["trust"]
        assert trust == {"basis": "verified", "verified_query": vid, "verified_by": ann,
                         "verified_in": {"number": accepted_in}}


def test_a_verified_query_retracted_between_two_reads_is_never_claimed_verified(db, cells, monkeypatch):
    """One call reads one version (review 22i I1): a retraction committed after the reference was resolved, at the
    very point a second read would have happened, leaves the answer on the version the query was in force in."""
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count(cells)})
    resolved_in = db.history()[0].version
    original, retracted = operations._screened, []

    def screened(*args, **kwargs):
        if not retracted:
            retracted.append(_decide(db, "retract", vid, reason="wrong"))
        return original(*args, **kwargs)
    monkeypatch.setattr(operations, "_screened", screened)
    answer = operations.query(db, {"verified": vid})
    assert retracted and db.history()[0].version > resolved_in
    assert answer["version"]["number"] == resolved_in and answer["trust"]["basis"] == "verified"
    read = semantic(db.snapshot_at(answer["version"]["ref"]))
    assert vid in {item["id"] for item in in_force(read.statements())}
    monkeypatch.undo()
    with pytest.raises(ProtoValidationError, match="not a verified query in force"):
        operations.query(db, {"verified": vid})


def test_history_and_trust_read_the_statement_records_not_the_commits(db, cells, monkeypatch):
    """Who wrote a statement and when are read from its record (review 22i I2): neither history nor the trust of a
    verified answer walks the commits, however many versions follow the statement."""
    unattributed = db.run(lambda tr: semantic(tr).propose("definition", NUMBER, {"en": "A number"}))
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count(cells)})
    for _ in range(30):
        db.run(lambda tr: None)
    stored = {item["id"]: item for item in semantic(db.snapshot_at(_current_ref(db))).statements()}
    assert stored[vid]["attribution"] == ann and stored[unattributed]["attribution"] == {}
    visited = []
    walk = Database._versions_back

    def counted(self, root):
        for entry in walk(self, root):
            visited.append(entry.version)
            yield entry
    monkeypatch.setattr(Database, "_versions_back", counted)
    monkeypatch.setattr(Database, "history", lambda self: pytest.fail("the whole history was read"))
    assert operations.query(db, {"verified": vid})["trust"]["verified_by"] == ann
    assert [e["attribution"] for e in operations.history(db, vid)["statements"]] == [ann, ann]
    assert [e["attribution"] for e in operations.history(db, NUMBER)["statements"]] == [None]
    assert visited == []


def test_a_record_without_its_attribution_walks_back_only_to_its_version(db, cells, monkeypatch):
    """A record written before it held its attribution: the commits are walked from the version read down to the
    one that wrote it, and no further."""
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count(cells)})
    for _ in range(5):
        db.run(lambda tr: None)
    snapshot = db.snapshot_at(_current_ref(db))
    [item] = [dict(i, attribution=None) for i in semantic(snapshot).statements() if i["id"] == vid]
    visited = []
    walk = Database._versions_back

    def counted(self, root):
        for entry in walk(self, root):
            visited.append(entry.version)
            yield entry
    monkeypatch.setattr(Database, "_versions_back", counted)
    assert operations._attributions(db, snapshot, [item]) == {vid: ann}
    assert visited == list(range(snapshot.version, item["transaction"] - 1, -1))


def test_a_warning_leaves_an_answer_checked_and_an_error_gives_no_answer(db, cells):
    total = {"from": ["via", ["cell", cells["company"]], "orders"], "aggregate": ["sum", ["attr", "total"]]}
    warned = operations.query(db, total, checked=True)
    assert warned["diagnostics"] and warned["trust"] == {"basis": "checked"}
    # A date compared with a text (wrong_kind): an error.  ("won" against the described values of state is a warning
    # since Task 22k, ruling 3.)
    wrong = {"from": ["via", ["cell", cells["company"]], "orders"], "where": ["==", ["attr", "date"], ["const", "won"]],
             "aggregate": ["count"]}
    refused = operations.query(db, wrong, checked=True)
    assert refused["ok"] is False and "trust" not in refused and "rows" not in refused


def test_the_caller_never_states_the_trust(db, cells):
    vid = accepted(db, "verified_query", ORDER, {"question": "How many orders?", "tree": _count(cells)})
    with pytest.raises(ProtoValidationError, match="trust"):
        operations.query(db, {**_count(cells), "trust": {"basis": "verified"}})
    with pytest.raises(ProtoValidationError, match="nothing else"):
        operations.query(db, {"verified": vid, "trust": {"basis": "verified"}})


def test_the_baseline_answer_has_no_trust(db, cells):
    assert "trust" not in operations.query(db, _count(cells), baseline=True)
    assert "trust" not in json.loads(_call(build_server(db, baseline=True, checked=True), "query",
                                           {"tree": _count(cells)}))
    assert json.loads(_call(build_server(db, checked=True), "query", {"tree": _count(cells)}))["trust"] == {
        "basis": "checked"}


# -- value grounding (D97) -------------------------------------------------------------------------------------------

STATE_OPEN = {"kind": "value", "type_name": ORDER, "name": "state", "value": "open", "values_enforced": False}


def test_a_word_that_is_a_declared_value_is_grounded_to_its_attribute(db):
    answer = operations.check_answerable(db, ["order", "Open", "shipped"])
    assert answer["matches"]["Open"] == [] and answer["grounded"] == {"Open": [STATE_OPEN]}
    assert answer["unmatched"] == ["shipped"] and set(answer["suggestions"]) == {"shipped"}
    assert answer["answerable"] is False
    assert operations.check_answerable(db, ["order", "open"])["answerable"] is True


def test_grounding_follows_the_values_the_model_declares(space):
    db = space.new_database("rush")
    db.run(lambda tr: tr.install_module("acme_sales"))
    db.run(lambda tr: tr.install_module("acme_rush"))
    grounded = operations.check_answerable(db, ["cancelled"])["grounded"]["cancelled"]
    assert {(g["type_name"], g["name"]) for g in grounded} == {(ORDER, "state"), ("acme.sales.RushOrder", "state")}


def test_the_baseline_grounds_nothing(db):
    answer = operations.check_answerable(db, ["order", "open"], baseline=True)
    assert "grounded" not in answer and answer["unmatched"] == ["open"] and answer["answerable"] is False
    served = json.loads(_call(build_server(db, baseline=True), "check_answerable", {"terms": ["open"]}))
    assert "grounded" not in served and served["unmatched"] == ["open"]
    assert json.loads(_call(build_server(db), "check_answerable", {"terms": ["open"]}))["grounded"] == {
        "open": [STATE_OPEN]}
