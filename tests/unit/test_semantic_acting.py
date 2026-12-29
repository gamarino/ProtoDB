"""Agents act through intents (agent-ready work, step 2, W4; decisions D138 to D142).

Catches: an intent an agent may apply that its roles do not open, or one out of its slice, or one declared for people
only; a refusal that tells a missing target from one in another slice, or from an intent the caller's roles do not open;
an argument naming an entity of another slice that is accepted; ``intents`` saying an intent applies when
``apply_intent`` refuses it, or the converse; a structural check (an aggregate, an invariant) evaluated only over the
caller's slice; a request that is rewritten, decided twice, or accepted without its ``requires`` checked again; an
idempotency key that commits twice, answers another call, or is recorded by a dry run; any other write through a scoped
session that is no longer refused (``scope.read_only``); a promotion refusal without its code.

The idempotency test runs red first: without the key's unique cell (planted with ``monkeypatch``) two concurrent
applications with one key commit twice.
"""
from __future__ import annotations

import os
import sys
import threading
from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoConflictError, ProtoUserError, ProtoValidationError
from proto_db.refusals import REFUSALS, coded
from proto_db.semantic import intent, intents as acting, scopes, semantic
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.unit.semantic_modules import MAPPING

pytestmark = [pytest.mark.timeout(120)]

COMPANY, CUSTOMER, PRODUCT = "acme.core.Company", "acme.sales.Customer", "acme.catalog.Product"
ORDER, LINE = "acme.sales.Order", "acme.sales.OrderLine"
SALES = [ORDER, CUSTOMER, LINE, PRODUCT]
OPENED = [f"{ORDER}.{name}" for name in ("bump", "cancel", "reassign", "confirm", "add_line")]


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


def acting_database(space, name: str = "db"):
    """A database with ``acme_acting`` and :func:`load`'s data: what the agent-interface tests act on."""
    db = space.new_database(name)
    db.run(lambda tr: tr.install_module("acme_acting"))
    return db, load(db)


def load(db) -> dict:
    """North and South; Ana (North) and Bob (South); the product Pump (shared); order 1 (North, Ana), order 2 (South, Bob), order 3 (North, Ana,
    confirmed) and order 4 (South, for Ana).  Roles: ``acting`` reads the sales types and opens ``bump``, ``cancel``,
    ``reassign`` and ``confirm`` on orders; ``reading`` reads them and opens nothing.  Principals: ``agent`` (North,
    acting, answered for by ``nora``), ``nora`` (a North person, acting), ``south`` (a South agent, acting), ``reader``
    (a North agent, reading) and ``service`` (a North service, acting)."""
    def build(tr):
        s = semantic(tr)
        north, south = s.create(COMPANY, name="North"), s.create(COMPANY, name="South")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        bob = s.create(CUSTOMER, name="Bob", company=south, credit_limit=Decimal(1000))
        pump = s.create(PRODUCT, name="Pump", company=north, list_price=Decimal(10))
        orders = [s.create(ORDER, number=1, company=north, customer=ana, owner="alice"),
                  s.create(ORDER, number=2, company=south, customer=bob, owner="bruno"),
                  s.create(ORDER, number=3, company=north, customer=ana, owner="alice", state="confirmed"),
                  s.create(ORDER, number=4, company=south, customer=ana, owner="bruno")]
        role = scopes.create_role(s, "acting", SALES, intents=OPENED)
        reading = scopes.create_role(s, "reading", SALES)
        nora = scopes.create_principal(s, "nora", kind="person", roles=[role], bindings={"company": [north]})
        return {
            "north_co": north, "south_co": south, "ana": ana, "bob": bob, "pump": pump, "orders": orders, "nora": nora,
            "agent": scopes.create_principal(s, "north-agent", kind="agent", roles=[role],
                                             bindings={"company": [north]}, answerable=nora),
            "south": scopes.create_principal(s, "south-agent", kind="agent", roles=[role],
                                             bindings={"company": [south]}),
            "reader": scopes.create_principal(s, "reader", kind="agent", roles=[reading],
                                              bindings={"company": [north]}),
            "service": scopes.create_principal(s, "service", kind="service", roles=[role],
                                               bindings={"company": [north]}),
        }
    return db.run(build)


@pytest.fixture
def world(space):
    return acting_database(space)


def _touches(db, order) -> int:
    tr = db.new_transaction()
    try:
        return semantic(tr).get(order).touches
    finally:
        tr.abort()


def _invoke(db, principal, target, name, *, read=None, **arguments):
    """Apply ``name`` as ``principal`` in a transaction of its own; ``read(result)`` inside it, when given."""
    def run(tr):
        result = semantic(tr, principal=principal).invoke(target, name, **arguments)
        return result if read is None else read(result)
    return db.run(run)


def _refused(call) -> ProtoValidationError:
    with pytest.raises(ProtoValidationError) as caught:
        call()
    return caught.value


# -- the declaration and the catalog -----------------------------------------------------------------------------------

def test_an_intent_declares_who_may_apply_it_and_never_is_the_default():
    def plain(self):
        return self
    assert "agent" not in intent(meaning="m")(plain).__proto_intent__.element("plain")
    assert "agent" not in intent(meaning="m", agent="never")(plain).__proto_intent__.element("plain")
    for mode in ("propose", "allowed"):
        assert intent(meaning="m", agent=mode)(plain).__proto_intent__.element("plain")["agent"] == mode
    for wrong in ("always", "", True, 1):
        with pytest.raises(ProtoValidationError, match="agent"):
            intent(meaning="m", agent=wrong)(plain)


def test_describe_states_the_mode_only_where_it_is_declared(world):
    db, _ = world
    tr = db.new_transaction()
    try:
        described = {element["name"]: element for element in semantic(tr).describe(ORDER)["intents"]}
    finally:
        tr.abort()
    assert described["bump"]["agent"] == "allowed" and described["cancel"]["agent"] == "propose"
    assert "agent" not in described["confirm"] and "agent" not in described["add_line"]


def test_the_intent_record_carries_agent_in_format_9_and_never_is_written_as_before(space):
    from proto_db.catalog import atoms
    from proto_db.catalog.atoms import Intent
    from proto_db.storage import format as fmt
    from tests.unit.test_semantic_rule_hints import stored_version
    assert atoms.Intent._fields["agent"] == atoms.TEXT
    assert atoms.agent_ready_fields(Intent.__type_name__) == ("agent", "runs_as")
    plain, opened = Intent(name="bump", meaning="m"), Intent(name="bump", meaning="m", agent="allowed")
    assert plain._record_features() == {"catalog"} and opened._record_features() == {"catalog", "agent_ready"}
    db, _ = acting_database(space)
    catalog = db.new_transaction().get_root_object(atoms.SEMANTIC_CATALOG_ROOT)
    found = {record.name: record for record in catalog.entities.get_at(ORDER).intents}
    assert getattr(found["confirm"], "agent", None) is None and stored_version(found["confirm"])[1] == 6
    assert found["bump"].agent == "allowed" and stored_version(found["bump"]) == ({"catalog", "agent_ready"}, 9)
    assert fmt.FEATURE_VERSIONS["agent_ready"] == 9


def test_an_intent_declared_never_composes_as_one_that_states_nothing(space):
    from proto_db.catalog import atoms
    from tests.unit.test_semantic_rule_hints import stored_version
    db, _ = acting_database(space)
    tr = db.new_transaction()
    try:
        [look] = [element for element in semantic(tr).describe(ORDER)["intents"] if element["name"] == "look"]
    finally:
        tr.abort()
    assert "agent" not in look
    catalog = db.new_transaction().get_root_object(atoms.SEMANTIC_CATALOG_ROOT)
    [record] = [record for record in catalog.entities.get_at(ORDER).intents if record.name == "look"]
    assert stored_version(record) == ({"catalog"}, 6)


def test_a_role_lists_the_intents_it_opens(world):
    db, w = world
    snapshot = operations.snapshot_of(db)
    assert scopes.resolve_principal(snapshot, w["agent"]).intents == frozenset(OPENED)
    assert [role["intents"] for role in semantic(snapshot, principal=w["agent"]).whoami()["roles"]] == [OPENED]
    assert "intents" not in semantic(snapshot, principal=w["reader"]).whoami()["roles"][0]


# -- applying an intent as a principal -------------------------------------------------------------------------------

def test_an_agent_applies_an_allowed_intent_its_role_opens_in_its_slice(world):
    db, w = world
    assert _invoke(db, w["agent"], w["orders"][0], "bump", read=lambda v: v.touches) == 1
    assert _touches(db, w["orders"][0]) == 1
    entry = db.history()[0]
    assert entry.authenticated["principal"] == w["agent"].name
    assert entry.authenticated["answerable"] == w["nora"].name


def test_a_target_out_of_scope_a_missing_one_and_a_closed_intent_are_refused_alike(world):
    db, w = world
    missing = MutableObject(f"{ORDER}#" + "0" * 32)
    answers = []
    for principal, target in ((w["agent"], w["orders"][1]), (w["agent"], missing), (w["reader"], w["orders"][0])):
        error = _refused(lambda: _invoke(db, principal, target, "bump"))
        answers.append((coded(error), str(error).replace(target.name, "<cell>")))
    assert {code for code, _ in answers} == {"intent.unavailable"}
    assert len({message for _, message in answers}) == 1
    assert _touches(db, w["orders"][1]) == 0 and _touches(db, w["orders"][0]) == 0


def test_an_intent_the_type_does_not_declare_is_named_as_such_only_inside_the_slice(world):
    db, w = world
    assert coded(_refused(lambda: _invoke(db, w["agent"], w["orders"][0], "explode"))) == "intent.unknown"
    assert coded(_refused(lambda: _invoke(db, w["agent"], w["orders"][1], "explode"))) == "intent.unavailable"


def test_an_agent_never_applies_an_intent_for_people_and_requests_a_propose_one(world):
    db, w = world
    assert coded(_refused(lambda: _invoke(db, w["agent"], w["orders"][0], "confirm"))) == \
        "intent.reserved_to_people"
    assert coded(_refused(lambda: _invoke(db, w["agent"], w["orders"][0], "cancel", reason="x"))) == \
        "intent.propose_only"
    # A person, and a service, apply both under the same role.
    assert _invoke(db, w["nora"], w["orders"][0], "cancel", reason="duplicate", read=lambda v: v.state) == "cancelled"
    assert _invoke(db, w["service"], w["orders"][2], "reassign", customer=w["ana"],
                   read=lambda v: v.customer.name) == "Ana"


def test_the_requires_is_checked_in_the_slice_with_the_values_it_read(world):
    db, w = world
    error = _refused(lambda: _invoke(db, w["nora"], w["orders"][2], "bump"))
    assert coded(error) == "rule.requires"


def test_an_argument_naming_an_entity_of_another_slice_reads_as_absent(world):
    db, w = world
    error = _refused(lambda: _invoke(db, w["agent"], w["orders"][0], "reassign", customer=w["bob"]))
    assert coded(error) == "intent.unavailable" and w["bob"].name not in str(error)
    assert coded(_refused(lambda: _invoke(db, w["agent"], w["orders"][0], "bump", extra=1))) == "intent.arguments"
    assert _invoke(db, w["agent"], w["orders"][0], "reassign", customer=w["ana"],
                   read=lambda v: v.customer.name) == "Ana"


def test_every_other_write_of_a_scoped_session_stays_refused(world):
    db, w = world
    tr = db.new_transaction()
    try:
        s = semantic(tr, principal=w["nora"])
        for write in (lambda: s.create(ORDER, number=9, company=w["north_co"], customer=w["ana"]),
                      lambda: s.update(w["orders"][0], number=10),
                      lambda: s.propose("example", ORDER, {"en": "an order"}),
                      lambda: s.note(w["orders"][0], "seen", True)):
            assert coded(_refused(write)) == "scope.read_only"
    finally:
        tr.abort()


def test_a_scoped_session_over_a_snapshot_applies_nothing(world):
    db, w = world
    snapshot = operations.snapshot_of(db)
    with pytest.raises(ProtoUserError):
        semantic(snapshot, principal=w["nora"]).invoke(w["orders"][0], "bump")


def _big_south_line(db, w) -> None:
    """A line of 900 on order 4 (South, for Ana): Ana's ``committed`` is 900 of her limit of 1000, from a slice
    North does not read."""
    db.run(lambda tr: semantic(tr).relate(LINE, order=w["orders"][3], product=w["pump"], quantity=Decimal(1),
                                          price=Decimal(900)))


def test_an_enforced_invariant_reads_every_slice_not_the_callers(world):
    """Nora (North) adds a line of 200 to order 1: Ana's committed would be 1100, over her limit, through an order
    Nora does not read.  The invariant reads every slice and refuses; the refusal names the rule and none of the
    values it read."""
    db, w = world
    _big_south_line(db, w)
    error = _refused(lambda: _invoke(db, w["nora"], w["orders"][0], "add_line", product=w["pump"],
                                     quantity=Decimal(1), price=Decimal(200)))
    assert coded(error) == "rule.invariant"
    # What North reads of Ana's committed is 0 (order 4 is out of its slice): a check in the slice would have passed.
    tr = db.new_transaction()
    try:
        assert semantic(tr, principal=w["nora"]).get(w["ana"]).committed == 0
    finally:
        tr.abort()
    shape = operations.refusal(error, db=db, principal=w["nora"])
    assert not shape["values"] and shape["entity"] in (None, {"cell": w["ana"].name})
    for text in ("900", "1100", "100", w["orders"][3].name):
        assert text not in shape["message"], (text, shape["message"])


def test_a_maintained_aggregate_counts_every_slice_after_a_scoped_application(world):
    db, w = world
    _big_south_line(db, w)
    _invoke(db, w["nora"], w["orders"][0], "add_line", product=w["pump"], quantity=Decimal(1), price=Decimal(50))
    tr = db.new_transaction()
    try:
        assert semantic(tr).get(w["ana"]).committed == Decimal(950)
    finally:
        tr.abort()


# -- the agent interface --------------------------------------------------------------------------------------------

def test_intents_agrees_with_apply_intent_on_every_order_for_every_principal(world):
    db, w = world
    for who in ("agent", "south", "reader", "nora"):
        principal = w[who]
        for order in w["orders"]:
            try:
                listed = operations.intents(db, order.name, principal=principal)
            except ProtoValidationError as error:
                assert coded(error) == "intent.unavailable"
                for name in ("bump", "cancel", "reassign", "confirm", "add_line"):
                    found = _refused(lambda: operations.apply_intent(db, order.name, name, {}, dry_run=False,
                                                                     principal=principal))
                    assert coded(found) == "intent.unavailable"
                continue
            for entry in listed["intents"]:
                # An argument the caller reads: intents judges the target, apply_intent also the arguments.
                arguments = {"reason": "r"} if entry["name"] == "cancel" else \
                    {"customer": w["bob" if who == "south" else "ana"]} if entry["name"] == "reassign" else {}
                if entry["parameters"] and entry["name"] not in ("cancel", "reassign"):
                    continue            # add_line: its arguments are not what this test is about
                answer = operations.apply_intent(db, order.name, entry["name"], arguments, dry_run=True,
                                                 principal=principal)
                assert (answer["refusal"] is None) == entry["applicable"], (who, order, entry)
                if not entry["applicable"]:
                    assert answer["refusal"]["code"] == entry["refusal"]["code"], (who, entry)


def test_apply_intent_answers_the_version_that_holds_the_effect(world):
    db, w = world
    answer = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"])
    assert answer["applied"] and not answer["requested"] and not answer["replayed"]
    assert answer["intent"] == f"{ORDER}.bump" and answer["version"]["number"] == db.history()[0].version
    assert _touches(db, w["orders"][0]) == 1


def test_the_agent_interface_holds_every_caller_to_the_agent_mode(world):
    db, w = world
    error = _refused(lambda: operations.apply_intent(db, w["orders"][0].name, "confirm", principal=w["nora"]))
    assert coded(error) == "intent.reserved_to_people"
    error = _refused(lambda: operations.apply_intent(db, w["orders"][0].name, "bump"))
    assert coded(error) == "intent.principal_required"
    assert coded(_refused(lambda: operations.intents(db, w["orders"][0].name))) == "intent.principal_required"


def test_a_scoped_refusal_learns_nothing_about_another_slice(world):
    db, w = world
    hidden, missing = w["orders"][1].name, f"{ORDER}#" + "f" * 32
    shapes = []
    for target in (hidden, missing):
        for call in (lambda: operations.intents(db, target, principal=w["agent"]),
                     lambda: operations.apply_intent(db, target, "bump", principal=w["agent"]),
                     lambda: operations.apply_intent(db, target, "bump", principal=w["agent"], dry_run=True)):
            try:
                answer = call()
            except ProtoValidationError as error:
                shape = operations.refusal(error, db=db, principal=w["agent"])
            else:
                shape = answer["refusal"]
            shapes.append({**shape, "message": shape["message"].replace(target, "<cell>")})
    assert all(shape["code"] == "intent.unavailable" for shape in shapes)
    assert shapes[:3] == shapes[3:]
    assert all(shape["entity"] is None and shape["values"] is None for shape in shapes)


def test_a_refusal_raised_while_the_intent_runs_shows_no_value_of_another_slice(space):
    """An intent whose effect breaks a rule on a record of another slice: the caller is told the rule and its hint,
    not the record, nor what the rule read."""
    db, w = acting_database(space)
    tr = db.new_transaction()
    try:
        session = semantic(tr, principal=w["agent"])
        error = acting._contained(ProtoValidationError("Bob's limit is 1000"), session, "bump")
        assert "1000" not in str(error) and coded(error) == "validation.refused"
    finally:
        tr.abort()


# -- requests (D140) ------------------------------------------------------------------------------------------------

def test_an_agent_requests_a_propose_intent_and_a_person_accepts_it(world):
    db, w = world
    answer = operations.apply_intent(db, w["orders"][0].name, "cancel", {"reason": "duplicate"},
                                     principal=w["agent"], attribution={"agent": "assistant"})
    assert answer["requested"] and not answer["applied"]
    request = answer["request"]["cell"]
    tr = db.new_transaction()
    try:
        assert semantic(tr).get(w["orders"][0]).state == "open"
        [listed] = acting.requests(tr, status="open")
        assert listed["intent"] == f"{ORDER}.cancel" and listed["arguments"] == {"reason": "duplicate"}
        assert listed["principal"].name == w["agent"].name and listed["attribution"] == {"agent": "assistant"}
    finally:
        tr.abort()
    result = db.run(lambda tr: acting.accept_request(tr, request, principal=w["nora"], reason="checked").state)
    assert result == "cancelled"
    entry = db.history()[0]
    assert entry.authenticated["principal"] == w["nora"].name
    [mine] = operations.intent_requests(db, principal=w["agent"])["requests"]
    assert mine["status"] == "accepted" and mine["decided"]["by"] == {"cell": w["nora"].name}
    assert mine["decided"]["reason"] == "checked" and mine["decided"]["version"] == entry.version


def test_a_request_is_decided_once_and_never_rewritten(world):
    db, w = world
    request = operations.apply_intent(db, w["orders"][0].name, "cancel", {"reason": "r"},
                                      principal=w["agent"])["request"]["cell"]
    tr = db.new_transaction()
    try:
        before = tr.get_mutable(request)
    finally:
        tr.abort()
    db.run(lambda tr: acting.refuse_request(tr, request, principal=w["nora"], reason="the customer still wants it"))
    for decide in (lambda tr: acting.accept_request(tr, request, principal=w["nora"]),
                   lambda tr: acting.refuse_request(tr, request, principal=w["nora"], reason="again")):
        assert coded(_refused(lambda: db.run(decide))) == "intent.request_closed"
    tr = db.new_transaction()
    try:
        assert tr.get_mutable(request) == before and semantic(tr).get(w["orders"][0]).state == "open"
        [found] = acting.requests(tr, status="refused")
        assert found["decision"]["reason"] == "the customer still wants it"
    finally:
        tr.abort()


def test_accepting_checks_the_requires_again(world):
    db, w = world
    request = operations.apply_intent(db, w["orders"][0].name, "cancel", {"reason": "r"},
                                      principal=w["agent"])["request"]["cell"]
    db.run(lambda tr: semantic(tr).update(w["orders"][0], state="confirmed"))
    error = _refused(lambda: db.run(lambda tr: acting.accept_request(tr, request, principal=w["nora"])))
    assert coded(error) == "rule.requires"
    tr = db.new_transaction()
    try:
        assert acting.requests(tr)[0]["status"] == "open"
    finally:
        tr.abort()


def test_only_a_person_decides_and_only_under_its_own_scope(world):
    db, w = world
    request = operations.apply_intent(db, w["orders"][0].name, "cancel", {"reason": "r"},
                                      principal=w["agent"])["request"]["cell"]
    for who in ("agent", "service"):
        error = _refused(lambda: db.run(lambda tr: acting.accept_request(tr, request, principal=w[who])))
        assert coded(error) == "intent.person_required"
    db.run(lambda tr: _south_person(tr, w))
    error = _refused(lambda: db.run(lambda tr: acting.accept_request(tr, request, principal=w["sam"])))
    assert coded(error) == "intent.unavailable"
    assert coded(_refused(lambda: db.run(lambda tr: acting.accept_request(tr, f"{acting.REQUEST_TYPE}#x",
                                                                          principal=w["nora"])))) == \
        "intent.request_unknown"


def _south_person(tr, w):
    s = semantic(tr)
    role = scopes.create_role(s, "south-acting", SALES, intents=OPENED)
    w["sam"] = scopes.create_principal(s, "sam", kind="person", roles=[role], bindings={"company": [w["south_co"]]})


def test_an_agent_lists_only_its_own_requests(world):
    db, w = world
    operations.apply_intent(db, w["orders"][0].name, "cancel", {"reason": "north"}, principal=w["agent"])
    operations.apply_intent(db, w["orders"][1].name, "cancel", {"reason": "south"}, principal=w["south"])
    mine = operations.intent_requests(db, principal=w["agent"])["requests"]
    assert [item["arguments"] for item in mine] == [{"reason": "north"}]
    assert operations.intent_requests(db, "accepted", principal=w["agent"])["requests"] == []
    assert coded(_refused(lambda: operations.intent_requests(db))) == "intent.principal_required"


def test_a_request_that_could_not_apply_now_is_not_made(world):
    db, w = world
    error = _refused(lambda: operations.apply_intent(db, w["orders"][2].name, "cancel", {"reason": "r"},
                                                     principal=w["agent"]))
    assert coded(error) == "rule.requires"
    assert operations.intent_requests(db, principal=w["agent"])["requests"] == []


# -- idempotency keys (D141) ----------------------------------------------------------------------------------------

def test_a_repeated_call_with_a_key_answers_the_first_answer_and_applies_nothing(world):
    db, w = world
    first = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="k-1")
    again = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="k-1")
    assert again["replayed"] and not first["replayed"]
    assert {**again, "replayed": False} == first
    assert _touches(db, w["orders"][0]) == 1


def test_a_key_names_one_call(world):
    db, w = world
    operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="k-1")
    for target, name, arguments in ((w["orders"][2].name, "bump", {}),
                                    (w["orders"][0].name, "reassign", {"customer": w["ana"]})):
        error = _refused(lambda: operations.apply_intent(db, target, name, arguments, principal=w["agent"],
                                                         idempotency_key="k-1"))
        assert coded(error) == "intent.idempotency_mismatch"
    # The key is the principal's: another principal's same key is another key.
    tr = db.new_transaction()
    try:
        assert acting.key_cell(w["agent"].name, "k-1") != acting.key_cell(w["service"].name, "k-1")
    finally:
        tr.abort()


def test_a_dry_run_reads_a_used_key_and_never_records_one(world):
    db, w = world
    dry = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="k-2",
                                  dry_run=True)
    assert dry["dry_run"] and dry["applied"] and not dry["replayed"] and dry["refusal"] is None
    tr = db.new_transaction()
    try:
        assert acting.read_key(tr, w["agent"].name, "k-2") is None
    finally:
        tr.abort()
    assert _touches(db, w["orders"][0]) == 0
    operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="k-2")
    dry = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="k-2",
                                  dry_run=True)
    assert dry["replayed"] and dry["applied"]
    assert _touches(db, w["orders"][0]) == 1


def test_the_key_survives_a_reopen(tmp_path):
    from proto_db.storage.file import FileStorage
    directory = str(tmp_path / "space")
    space = ObjectSpace(FileStorage(directory, create=True), modules_mapping=MAPPING)
    try:
        db, w = acting_database(space)
        first = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"],
                                        idempotency_key="k-3")
    finally:
        space.close()
    space = ObjectSpace(FileStorage(directory), modules_mapping=MAPPING)
    try:
        db = space.open_database("db")
        again = operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"],
                                        idempotency_key="k-3")
        assert again["replayed"] and again["version"] == first["version"]
        assert _touches(db, w["orders"][0]) == 1
    finally:
        space.close()


def _race(db, w, key: str, calls: int = 2) -> list:
    """``calls`` applications of ``bump`` with one key, started together: each reads the key absent before any
    commits (a barrier inside the first read of the key holds them until all have read it)."""
    barrier = threading.Barrier(calls, timeout=30)
    original = acting.read_key
    seen = threading.local()

    def read_key(tr, principal, name):
        found = original(tr, principal, name)
        if not getattr(seen, "waited", False):
            seen.waited = True
            barrier.wait()
        return found
    answers, errors = [], []

    def call():
        try:
            answers.append(operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"],
                                                   idempotency_key=key))
        except Exception as error:      # noqa: BLE001 -- reported below
            errors.append(error)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(acting, "read_key", read_key)
        threads = [threading.Thread(target=call) for _ in range(calls)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(60)
    assert errors == []
    return answers


def test_concurrent_retries_with_one_key_commit_once(world):
    db, w = world
    answers = _race(db, w, "k-race")
    assert _touches(db, w["orders"][0]) == 1
    assert sorted(answer["replayed"] for answer in answers) == [False, True]
    assert len({answer["version"]["number"] for answer in answers}) == 1


def test_without_the_unique_key_cell_concurrent_retries_commit_twice(world, monkeypatch):
    """Red first: when each application records its key in a cell of its own, nothing makes two concurrent
    applications collide, and both commit."""
    db, w = world
    counter = iter(range(1000))
    monkeypatch.setattr(acting, "key_cell", lambda principal, key: f"{acting.KEY_TYPE}#planted{next(counter)}")
    _race(db, w, "k-planted")
    assert _touches(db, w["orders"][0]) == 2


def test_stamp_version_stamps_only_a_record_the_transaction_writes(world):
    db, w = world
    tr = db.new_transaction()
    try:
        with pytest.raises(ProtoValidationError, match="writes none"):
            tr.stamp_version(w["orders"][0].name)
        with pytest.raises(ProtoValidationError):
            tr.stamp_version(w["orders"][0].name, field="")
    finally:
        tr.abort()
    # The stamp is the version the commit produces, never visible to the transaction's own reads.
    def write(tr):
        cell = acting.record_key(tr, w["agent"].name, "stamped", intent=f"{ORDER}.bump", target=w["orders"][0].name,
                                 digest="d", answer={})
        return cell, tr.get_mutable(cell).version
    cell, seen = db.run(write)
    tr = db.new_transaction()
    try:
        assert seen is None and tr.get_mutable(cell).version == db.history()[0].version
    finally:
        tr.abort()


def test_a_conflict_on_the_key_is_an_ordinary_conflict(world):
    db, w = world
    first, second = db.new_transaction(), db.new_transaction()
    for tr in (first, second):
        assert acting.read_key(tr, w["agent"].name, "k-4") is None
        acting.record_key(tr, w["agent"].name, "k-4", intent=f"{ORDER}.bump", target=w["orders"][0].name,
                          digest="d", answer={"applied": True})
    first.commit()
    with pytest.raises(ProtoConflictError):
        second.commit()


# -- the MCP server --------------------------------------------------------------------------------------------------

def _key(db, principal) -> str:
    identifier, secret = db.run(lambda tr: scopes.issue_credential(semantic(tr), principal))
    return f"{identifier}:{secret}"


def _tools(server) -> set:
    import asyncio
    return {tool.name for tool in asyncio.run(server.list_tools())}


def test_a_server_with_a_principal_offers_the_intent_tools_and_a_read_only_one_does_not_apply(world):
    pytest.importorskip("mcp")
    import asyncio
    import json
    from proto_db.agent import mcp_server
    db, w = world
    key = _key(db, w["agent"])
    acting_server = mcp_server.build_server(db, key=key)
    assert {"intents", "apply_intent", "intent_requests"} <= _tools(acting_server)
    assert "apply_intent" in acting_server.instructions
    read_only = mcp_server.build_server(db, key=key, read_only=True)
    assert {"intents", "intent_requests"} <= _tools(read_only) and "apply_intent" not in _tools(read_only)
    assert "apply_intent" not in read_only.instructions
    unscoped = mcp_server.build_server(db)
    assert not {"intents", "apply_intent", "intent_requests"} & _tools(unscoped)
    result = asyncio.run(acting_server.call_tool("apply_intent", {"entity": w["orders"][0].name, "intent": "bump",
                                                                  "idempotency_key": "mcp-1"}))
    content = result[0] if isinstance(result, tuple) else result
    answer = json.loads(content[0].text)
    assert answer["applied"] and _touches(db, w["orders"][0]) == 1
    entry = db.history()[0]
    assert entry.authenticated["principal"] == w["agent"].name
    assert entry.attribution["activity"] == "apply_intent" and entry.attribution["agent"] == "mcp-agent"


# -- the refusals --------------------------------------------------------------------------------------------------

def _request_cell(db, w) -> str:
    return operations.apply_intent(db, w["orders"][0].name, "cancel", {"reason": "r"},
                                   principal=w["agent"])["request"]["cell"]


def _closed(db, w):
    request = _request_cell(db, w)
    db.run(lambda tr: acting.refuse_request(tr, request, principal=w["nora"], reason="no"))
    return db.run(lambda tr: acting.refuse_request(tr, request, principal=w["nora"], reason="no"))


def _mismatch(db, w):
    operations.apply_intent(db, w["orders"][0].name, "bump", principal=w["agent"], idempotency_key="m")
    return operations.apply_intent(db, w["orders"][2].name, "bump", principal=w["agent"], idempotency_key="m")


#: One call per ``intent.`` code: ``call(db, world)``.
INTENT_SCENARIOS = {
    "intent.unavailable": lambda db, w: operations.apply_intent(db, w["orders"][1].name, "bump",
                                                                principal=w["agent"]),
    "intent.unknown": lambda db, w: operations.apply_intent(db, w["orders"][0].name, "explode",
                                                            principal=w["agent"]),
    "intent.reserved_to_people": lambda db, w: operations.apply_intent(db, w["orders"][0].name, "confirm",
                                                                       principal=w["agent"]),
    "intent.propose_only": lambda db, w: _invoke(db, w["agent"], w["orders"][0], "cancel", reason="r"),
    "intent.arguments": lambda db, w: operations.apply_intent(db, w["orders"][0].name, "bump", {"n": 1},
                                                              principal=w["agent"]),
    "intent.idempotency_mismatch": _mismatch,
    "intent.principal_required": lambda db, w: operations.intents(db, w["orders"][0].name),
    "intent.request_unknown": lambda db, w: db.run(lambda tr: acting.accept_request(
        tr, f"{acting.REQUEST_TYPE}#none", principal=w["nora"])),
    "intent.request_closed": _closed,
    "intent.person_required": lambda db, w: db.run(lambda tr: acting.accept_request(
        tr, _request_cell(db, w), principal=w["agent"])),
}


def test_every_intent_code_has_a_scenario():
    assert set(INTENT_SCENARIOS) == {code for code in REFUSALS if code.startswith("intent.")}


@pytest.mark.parametrize("code", sorted(INTENT_SCENARIOS))
def test_each_intent_refusal_carries_its_code_and_hint(space, code):
    db, w = acting_database(space)
    with pytest.raises(ProtoValidationError) as caught:
        INTENT_SCENARIOS[code](db, w)
    shape = operations.refusal(caught.value, db=db, principal=w["agent"])
    assert shape["code"] == code and shape["hint"] == REFUSALS[code].hint and shape["retry"] == REFUSALS[code].retry


# -- the ERP example ---------------------------------------------------------------------------------------------------

TUTORIAL = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                        "examples", "tutorial")
STAGES = ("lead", "qualified", "proposal", "won", "lost")


@pytest.fixture
def erp(space):
    """The ERP of chapter 17: a deal of Ann's and one of Bob's at every stage; Ann's assistant (an agent bound to
    Ann's deals), Ann herself, Bob's assistant and an auditor that reads every deal and opens no intent."""
    sys.path.insert(0, TUTORIAL)
    try:
        db = space.new_database("erp")
        for name in ("erp_model", "erp_actions"):
            db.run(lambda tr, name=name: tr.install_module(name))
    finally:
        sys.path.remove(TUTORIAL)

    def load(tr):
        s = semantic(tr)
        ann = s.create("erp.User", login="ann", name="Ann Lee")
        bob = s.create("erp.User", login="bob", name="Bob Ruiz")
        pat = s.create("erp.Person", name="Pat Doe", company="Globex")
        deals = [s.create("erp.Opportunity", number=10 * i + j, title=f"deal {10 * i + j}", amount=Decimal(100),
                          owner=owner, contact=pat, stage=stage)
                 for i, owner in enumerate((ann, bob), 1) for j, stage in enumerate(STAGES)]
        sales = scopes.create_role(s, "sales", ["erp.Opportunity", "erp.User", "erp.Person"],
                                   intents=["erp.Opportunity.reassess", "erp.Opportunity.win",
                                            "erp.Opportunity.move_to"])
        audit = scopes.create_role(s, "audit", ["erp.Opportunity", "erp.User", "erp.Person"])
        ann_p = scopes.create_principal(s, "ann", kind="person", roles=[sales], bindings={"owner": [ann]})
        return {"deals": deals, "principals": {
            "ann-assistant": scopes.create_principal(s, "ann-assistant", kind="agent", roles=[sales],
                                                     bindings={"owner": [ann]}, answerable=ann_p),
            "ann": ann_p,
            "bob-assistant": scopes.create_principal(s, "bob-assistant", kind="agent", roles=[sales],
                                                     bindings={"owner": [bob]}),
            "auditor": scopes.create_principal(s, "auditor", kind="agent", roles=[audit])}}
    return db, db.run(load, attribution={"agent": "loader"})


ERP_ARGUMENTS = {"reassess": {"probability": Decimal("0.5")}, "win": {}, "move_to": {"stage": "qualified"}}


def test_intents_agrees_with_apply_intent_on_every_deal_of_the_erp_example(erp):
    db, cells = erp
    seen = set()
    for who, principal in cells["principals"].items():
        for deal in cells["deals"]:
            try:
                listed = operations.intents(db, deal.name, principal=principal)["intents"]
            except ProtoValidationError as error:
                assert coded(error) == "intent.unavailable"
                for name, arguments in ERP_ARGUMENTS.items():
                    answer = operations.apply_intent(db, deal.name, name, arguments, dry_run=True,
                                                     principal=principal)
                    assert answer["refusal"]["code"] == "intent.unavailable", (who, name)
                seen.add("hidden")
                continue
            assert {entry["name"] for entry in listed} == set(ERP_ARGUMENTS)
            for entry in listed:
                answer = operations.apply_intent(db, deal.name, entry["name"], ERP_ARGUMENTS[entry["name"]],
                                                 dry_run=True, principal=principal)
                assert (answer["refusal"] is None) == entry["applicable"], (who, deal, entry, answer)
                if entry["applicable"]:
                    assert answer["applied"] or answer["requested"]
                    seen.add("applied" if answer["applied"] else "requested")
                else:
                    assert answer["refusal"]["code"] == entry["refusal"]["code"], (who, entry, answer)
                    seen.add(entry["refusal"]["code"])
    # Every outcome is met at least once, so the agreement is shown on each.
    assert seen == {"hidden", "applied", "requested", "intent.unavailable", "intent.reserved_to_people",
                    "rule.requires"}
