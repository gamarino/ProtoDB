"""The statement primitive (phase 3; spec section 4, decisions D74 and D76).

Catches: a proposal that rewrites ``__semanticCatalog`` (it would conflict every concurrent data write); statements
composed in key order instead of commit order (two processes would compose different catalogs once a later id
sorts first); an acceptance the default policy should refuse (no attribution, or an agent acting for someone);
an acceptance policy run under the root lock (P-C); a retraction or a withdrawal without a reason, or a withdrawal
of a statement that is not an open proposal; a loading rule that compares the whole stored composition with the
code instead of its code layer; a catalog without statements written with ``code_entities`` (its bytes would
differ from master's).
"""
from __future__ import annotations

import pytest

from proto_db.catalog.atoms import (STATEMENTS_ROOT, SEMANTIC_CATALOG_ROOT, Statement, semantic_catalog_root,
                                    statements_root)
from proto_db.catalog.model import canonical_form, from_atoms
from proto_db.core.atom import BUILTIN_TYPE_ALIASES, type_tag
from proto_db.errors import ProtoCorruptionError, ProtoUnexpectedError, ProtoValidationError
from proto_db.purity import HOLDING_ROOT
from proto_db.semantic import semantic, statements
from proto_db.storage import format as fmt
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace, Transaction
from tests.support.semantic_statements import MEANING, accepted, ann
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

CUSTOMER = "acme.sales.Customer"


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


def current_objects(db):
    tr = db.new_transaction()
    try:
        return tr._objects
    finally:
        tr.abort()


def catalog_pointer(db):
    return semantic_catalog_root(current_objects(db)).atom_pointer


def canonical_of(db) -> bytes:
    return canonical_form(from_atoms(semantic_catalog_root(current_objects(db))))


def describe(db, type_name: str = CUSTOMER) -> dict:
    tr = db.new_transaction()
    try:
        return semantic(tr).describe(type_name)
    finally:
        tr.abort()


@pytest.fixture
def tmp_space_with_policy():
    """Run a proposal and its acceptance in a space whose acceptance policy is ``policy``; return what the
    policy returned at each call."""
    spaces = []

    def run(policy):
        seen = []

        def recording(statement, attribution):
            result = policy(statement, attribution)
            seen.append(result)
            return result

        space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING, accept_policy=recording)
        spaces.append(space)
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        accepted(db, "definition", CUSTOMER, {"en": MEANING})
        return seen

    yield run
    for space in spaces:
        space.close()


@pytest.fixture
def file_db_with_statement(tmp_path):
    path = str(tmp_path / "space")
    with ObjectSpace(FileStorage(path), modules_mapping=MAPPING) as space:
        db = space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        accepted(db, "definition", CUSTOMER, {"en": MEANING})
    return path


# -- the brief's behaviours ------------------------------------------------------------------------------

def test_a_proposal_does_not_change_the_composition(db):
    before = catalog_pointer(db)
    db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}))
    assert catalog_pointer(db) == before


def test_an_accepted_definition_composes_into_meaning(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}))
    aid = db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)
    d = describe(db)
    assert d["meaning"] == MEANING and d["provenance"][-1] == aid


def test_retraction_restores_the_previous_composition(db):
    before = canonical_of(db)
    aid = accepted(db, "definition", CUSTOMER, {"en": MEANING})
    assert canonical_of(db) != before
    db.run(lambda tr: semantic(tr).retract(aid, reason="wrong unit"), attribution=ann)
    assert canonical_of(db) == before


def test_statements_compose_in_commit_order_not_key_order(db, monkeypatch):
    ids = iter(["stmt#" + "f" * 32, "stmt#" + "e" * 32, "stmt#" + "1" * 32, "stmt#" + "0" * 32])
    monkeypatch.setattr(statements, "new_statement_id", lambda: next(ids))
    accepted(db, "definition", CUSTOMER, {"en": "first"})
    accepted(db, "definition", CUSTOMER, {"en": "second"})
    assert describe(db)["meaning"] == "second"


def test_two_statements_in_one_commit_compose_by_sequence(db, monkeypatch):
    ids = iter(["stmt#" + "f" * 32, "stmt#" + "e" * 32, "stmt#" + "1" * 32, "stmt#" + "0" * 32])
    monkeypatch.setattr(statements, "new_statement_id", lambda: next(ids))

    def both(tr):
        s = semantic(tr)
        s.accept(s.propose("definition", CUSTOMER, {"en": "one"}))
        s.accept(s.propose("definition", CUSTOMER, {"en": "two"}))
    db.run(both, attribution=ann)
    assert describe(db)["meaning"] == "two"


def test_the_default_policy_refuses_acceptance_by_an_agent(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}))
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        db.run(lambda tr: semantic(tr).accept(sid), attribution={"agent": "mcp-agent", "on_behalf_of": "ann"})


def test_acceptance_without_attribution_is_refused(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}))
    with pytest.raises(ProtoValidationError, match="acceptance policy"):
        db.run(lambda tr: semantic(tr).accept(sid))


def test_a_custom_policy_runs_outside_the_root_lock(tmp_space_with_policy):
    seen = tmp_space_with_policy(lambda statement, attribution: not Transaction._holding_root_lock())
    assert seen == [True]


def test_retraction_needs_a_reason(db):
    aid = accepted(db, "definition", CUSTOMER, {"en": MEANING})
    with pytest.raises(ProtoValidationError, match="reason"):
        db.run(lambda tr: semantic(tr).retract(aid, reason=""), attribution=ann)


def test_withdraw_closes_only_a_proposal_and_needs_no_policy(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}))
    db.run(lambda tr: semantic(tr).withdraw(sid, reason="duplicate"),
           attribution={"agent": "mcp-agent", "on_behalf_of": "ann"})
    aid = accepted(db, "definition", CUSTOMER, {"en": MEANING})
    with pytest.raises(ProtoValidationError, match="proposed"):
        db.run(lambda tr: semantic(tr).withdraw(aid, reason="x"), attribution=ann)
    with pytest.raises(ProtoValidationError, match="proposed"):         # withdrawn: no longer open
        db.run(lambda tr: semantic(tr).accept(sid), attribution=ann)


def test_loading_verifies_the_code_layer_only(file_db_with_statement):
    path = file_db_with_statement
    with ObjectSpace(FileStorage(path), modules_mapping=MAPPING) as space:
        assert describe(space.open_database("db"))["meaning"] == MEANING


def test_a_catalog_without_statements_has_no_code_entities(db):
    assert "code_entities" not in semantic_catalog_root(current_objects(db))._state()
    assert statements_root(current_objects(db)) is None


# -- the record and the root ------------------------------------------------------------------------------

def test_statement_is_alias_36_of_the_feature_semantic_evolution():
    assert BUILTIN_TYPE_ALIASES[36] == Statement.__type_name__ == "proto_db.catalog.Statement"
    assert type_tag(Statement.__type_name__) == 36
    assert fmt.SEMANTIC_EVOLUTION_TYPES["proto_db.catalog.Statement"] == 36
    assert fmt.payload_features({"t": 36, "oid": b"\0" * 16, "s": {}}) == {"semantic_evolution"}
    assert Statement._format_features == {"semantic_evolution"}


def test_an_accepted_statement_is_stored_with_its_commit_order(db):
    aid = accepted(db, "definition", CUSTOMER, {"en": MEANING})
    objects = current_objects(db)
    root = statements_root(objects)
    items = {item["id"]: item for item in statements.statement_items(root)}
    acceptance = items[aid]
    proposal = items[acceptance["supersedes"]]
    assert (proposal["status"], acceptance["status"]) == ("proposed", "accepted")
    assert proposal["transaction"] + 1 == acceptance["transaction"] == db.history()[0].version
    assert acceptance["sequence"] == 0 and acceptance["value"] == {"en": MEANING}
    code_entities = semantic_catalog_root(objects)._state()["code_entities"]
    assert code_entities.get_at(CUSTOMER).meaning == "A customer of the company"


def test_a_malformed_statement_record_is_refused():
    with pytest.raises(ProtoValidationError, match="status"):
        Statement(id="stmt#" + "0" * 32, kind="definition", subject=CUSTOMER, status="maybe", transaction=1,
                  sequence=0)
    with pytest.raises(ProtoValidationError, match="transaction"):
        Statement(id="stmt#" + "0" * 32, kind="definition", subject=CUSTOMER, status="proposed")


def test_a_statements_root_of_another_type_is_corruption(db):
    def body(tr):
        tr._writes[STATEMENTS_ROOT] = tr.new_dictionary().set_at("x", 1)
    db.run(body)
    with pytest.raises(ProtoCorruptionError, match=STATEMENTS_ROOT):
        statements.statement_items(statements_root(current_objects(db)))


def test_a_stored_composition_that_disagrees_with_its_statements_is_corruption(db):
    accepted(db, "definition", CUSTOMER, {"en": MEANING})

    def forget_the_statements(tr):
        tr._writes[STATEMENTS_ROOT] = tr.new_dictionary()
    db.run(forget_the_statements)
    with pytest.raises(ProtoCorruptionError, match="statements"):
        describe(db)


# -- the lifecycle -----------------------------------------------------------------------------------------

def test_the_statements_listing_shows_the_pending_ones(db):
    sid = db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}, evidence=("doc:1",)),
                 attribution=ann)
    tr = db.new_transaction(attribution=ann)
    s = semantic(tr)
    aid = s.accept(sid, reason="agreed")
    listed = s.statements(subject=CUSTOMER)
    assert [(i["id"], i["status"], i["supersedes"]) for i in listed] == [(sid, "proposed", None),
                                                                          (aid, "accepted", sid)]
    assert listed[0]["transaction"] is not None and listed[1]["transaction"] is None
    assert listed[1]["evidence"] == ["doc:1"] and listed[1]["reason"] == "agreed"
    assert s.statements(status="accepted") == [listed[1]] and s.statements(kind="example") == []
    assert s.describe(CUSTOMER)["meaning"] == MEANING          # the transaction sees its own acceptance
    tr.abort()


def test_replace_supersedes_an_accepted_statement_with_a_new_value(db):
    def define_then_replace(tr):
        s = semantic(tr)
        accepted_draft = s.accept(s.propose("definition", CUSTOMER, {"en": "draft"}))
        return s.replace(accepted_draft, {"en": MEANING}, reason="name the orders")
    replacement = db.run(define_then_replace, attribution=ann)
    tr = db.new_transaction()
    s = semantic(tr)
    assert [(i["id"], i["sequence"]) for i in statements.in_force(s.statements())] == [(replacement, 2)]
    assert s.describe(CUSTOMER)["meaning"] == MEANING
    tr.abort()
    with pytest.raises(ProtoValidationError, match="reason"):
        db.run(lambda tr: semantic(tr).replace(replacement, {"en": "x"}, reason=""), attribution=ann)


def test_an_element_definition_composes_into_the_element(db):
    accepted(db, "definition", CUSTOMER + ".credit_limit", {"fr": "La limite", "de": "Das Limit"})
    attribute = next(a for a in describe(db)["attributes"] if a["name"] == "credit_limit")
    assert attribute["meaning"] == "Das Limit"                  # no ``und``: the smallest language tag
    accepted(db, "definition", CUSTOMER + ".credit_limit", {"en": "The limit", "und": "Le limit"})
    attribute = next(a for a in describe(db)["attributes"] if a["name"] == "credit_limit")
    assert attribute["meaning"] == "Le limit"


@pytest.mark.parametrize("kind, subject, value, match", [
    ("scope_note", CUSTOMER, {"en": "x"}, "kind"),
    ("definition", "acme.sales.Nobody", {"en": "x"}, "subject"),
    ("definition", CUSTOMER + ".nothing", {"en": "x"}, "subject"),
    ("definition", CUSTOMER, "a text", "value"),
    ("definition", CUSTOMER, {}, "value"),
    ("definition", CUSTOMER, {"en": 1}, "value"),
])
def test_a_proposal_is_checked_against_the_model(db, kind, subject, value, match):
    with pytest.raises(ProtoValidationError, match=match):
        db.run(lambda tr: semantic(tr).propose(kind, subject, value))


def test_only_an_open_proposal_is_accepted_and_only_a_statement_in_force_is_retracted(db):
    aid = accepted(db, "definition", CUSTOMER, {"en": MEANING})
    with pytest.raises(ProtoValidationError, match="proposed"):
        db.run(lambda tr: semantic(tr).accept(aid), attribution=ann)
    db.run(lambda tr: semantic(tr).retract(aid, reason="wrong"), attribution=ann)
    with pytest.raises(ProtoValidationError, match="in force"):
        db.run(lambda tr: semantic(tr).retract(aid, reason="again"), attribution=ann)
    with pytest.raises(ProtoValidationError, match="no statement"):
        db.run(lambda tr: semantic(tr).retract("stmt#" + "9" * 32, reason="x"), attribution=ann)


def test_a_session_over_a_snapshot_cannot_write_statements(db):
    from proto_db.errors import ProtoUserError
    snapshot = db.snapshot_at(db.history()[0])
    with pytest.raises(ProtoUserError, match="read-only"):
        semantic(snapshot).propose("definition", CUSTOMER, {"en": MEANING})


def test_the_policy_sees_the_statement_and_the_attribution(space):
    calls = []
    policy_space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING,
                               accept_policy=lambda statement, attribution: calls.append((statement, attribution))
                               or True)
    try:
        db = policy_space.new_database("db")
        db.run(lambda tr: tr.install_module("acme_sales"))
        sid = db.run(lambda tr: semantic(tr).propose("definition", CUSTOMER, {"en": MEANING}))
        db.run(lambda tr: semantic(tr).accept(sid))             # no attribution: this policy accepts it
        assert [(c[0]["status"], c[0]["supersedes"], c[1]) for c in calls] == [("accepted", sid, None)]
        assert describe(db)["meaning"] == MEANING
    finally:
        policy_space.close()
    with pytest.raises(ProtoValidationError, match="accept_policy"):
        ObjectSpace(MemoryStorage(), accept_policy="yes")


def test_the_acceptance_policy_refuses_to_run_with_the_space_root_held():
    with HOLDING_ROOT:
        with pytest.raises(ProtoUnexpectedError, match="space root held"):
            statements.run_accept_policy(statements.default_accept_policy, {}, ann)


def test_compose_statements_sets_code_entities_only_when_they_differ(db):
    tr = db.new_transaction()
    model = semantic(tr).catalog()
    tr.abort()
    assert statements.compose_statements(model, []) == model
    item = {"id": "stmt#" + "0" * 32, "kind": "definition", "subject": CUSTOMER, "value": {"en": MEANING},
            "status": "accepted", "transaction": 9, "sequence": 0}
    qualified = dict(item, id="stmt#" + "1" * 32, qualifiers={"unit": "retail"}, value={"en": "retail"})
    composed = statements.compose_statements(model, [item, qualified])
    assert composed["code_entities"] == model["entities"]
    assert composed["entities"][CUSTOMER]["meaning"] == MEANING          # the qualified one composes nowhere
    assert SEMANTIC_CATALOG_ROOT != STATEMENTS_ROOT
