"""Whose rights an intent runs with: ``runs_as="caller"`` (the default) or ``"definer"`` (agent-ready work, step 2,
M7b; decision D149, amending D139).

Catches: the body of a caller-mode intent that reads a record out of the caller's slice, through ``get``, through
navigation, through a maintained aggregate of a version it reads or of its own receiver; one that copies what it read
there into a record the caller reads; a definer-mode intent that no longer reads every record; a default other than
``caller``; ``runs_as`` persisted, or marking the format, for an intent that runs as its caller; a caller-mode commit
whose invariants or maintained aggregates are evaluated in the slice (a weakened guarantee), or whose refusal shows
what the rule read; an unscoped caller that sees a difference between the modes; an invocation path (the Python
``invoke``, the agent's ``apply_intent`` dry or not, a request a person accepts, an intent applied by the body
through a version it read) that ignores the declaration; ``describe``, ``whoami``, ``intents`` or the impact report
that does not say how an intent runs.

Red first: with the slice not applied to the body (``Operations.invoke`` given no ``caller``), the tests marked so in
their docstring fail.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from proto_db.agent import operations
from proto_db.errors import ProtoValidationError
from proto_db.refusals import coded
from proto_db.semantic import intent, intents as acting, scopes, semantic
from proto_db.semantic.impact import impact_report
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_semantic_acting import CUSTOMER, LINE, ORDER, PRODUCT, load

pytestmark = [pytest.mark.timeout(120)]

ORDER_INTENTS = ("peek", "peek_as_definer", "note_customer", "note_customer_as_definer", "note_committed",
                 "note_committed_as_definer", "bump_through_version", "note_credit", "note_credit_through_version",
                 "ask_peek", "ask_peek_as_definer", "bump")
CUSTOMER_INTENTS = ("note_own_committed", "note_own_committed_as_definer")
DEFINER = {"peek_as_definer", "note_customer_as_definer", "note_committed_as_definer", "ask_peek_as_definer",
           "note_own_committed_as_definer"}


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def world(space):
    """``acme_acting``'s world (:func:`~tests.unit.test_semantic_acting.load`) with ``acme_runs_as``; a line of 900 on
    order 4 (South, for Ana), so Ana's ``committed`` is 900 from a slice North does not read; order 5 (North, for
    Bob, a South customer); and a role ``peeking`` that opens every intent of ``acme_runs_as``, held by ``peeker`` (a
    North agent, answered for by Nora) and ``noor`` (a North person)."""
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_acting"))
    w = load(db)
    db.run(lambda tr: tr.install_module("acme_runs_as"))

    def more(tr):
        s = semantic(tr)
        s.relate(LINE, order=w["orders"][3], product=w["pump"], quantity=Decimal(1), price=Decimal(900))
        role = scopes.create_role(s, "peeking", [ORDER, CUSTOMER, LINE, PRODUCT],
                                  intents=[f"{ORDER}.{name}" for name in ORDER_INTENTS]
                                  + [f"{CUSTOMER}.{name}" for name in CUSTOMER_INTENTS])
        north = {"company": [w["north_co"]]}
        return {"order5": s.create(ORDER, number=5, company=w["north_co"], customer=w["bob"], owner="alice"),
                "peeker": scopes.create_principal(s, "peeker", kind="agent", roles=[role], bindings=north,
                                                  answerable=w["nora"]),
                "noor": scopes.create_principal(s, "noor", kind="person", roles=[role], bindings=north)}
    w.update(db.run(more))
    return db, w


def _apply(db, principal, target, name, **arguments):
    """Apply ``name`` through ``semantic(tr, principal=principal)`` (or unscoped, ``principal=None``) in a transaction
    of its own; the target's ``memo`` afterwards."""
    def run(tr):
        session = semantic(tr) if principal is None else semantic(tr, principal=principal)
        session.invoke(target, name, **arguments)
        return semantic(tr).get(target).memo
    return db.run(run)


def _refused(call) -> ProtoValidationError:
    with pytest.raises(ProtoValidationError) as caught:
        call()
    return caught.value


def _read(db, read):
    tr = db.new_transaction()
    try:
        return read(semantic(tr))
    finally:
        tr.abort()


def _content_free(error, *texts) -> None:
    for text in texts:
        assert text not in str(error), (text, str(error))


# -- the declaration and the catalog -----------------------------------------------------------------------------------

def test_runs_as_is_caller_unless_declared_definer_and_nothing_else_is_accepted():
    def plain(self):
        return self
    assert "runs_as" not in intent(meaning="m")(plain).__proto_intent__.element("plain")
    assert "runs_as" not in intent(meaning="m", runs_as="caller")(plain).__proto_intent__.element("plain")
    assert intent(meaning="m", runs_as="definer")(plain).__proto_intent__.element("plain")["runs_as"] == "definer"
    assert acting.runs_as({"name": "plain"}) == "caller"
    for wrong in ("owner", "", "Definer", True, 1):
        with pytest.raises(ProtoValidationError, match="runs_as"):
            intent(meaning="m", runs_as=wrong)(plain)


def test_runs_as_is_stored_and_marks_format_9_only_for_definer(world):
    from proto_db.catalog import atoms
    from proto_db.catalog.atoms import Intent
    from tests.unit.test_semantic_rule_hints import stored_version
    db, _ = world
    assert atoms.Intent._fields["runs_as"] == atoms.TEXT and "runs_as" in atoms.agent_ready_fields(Intent.__type_name__)
    assert Intent(name="n", meaning="m")._record_features() == {"catalog"}
    assert Intent(name="n", meaning="m", runs_as="definer")._record_features() == {"catalog", "agent_ready"}
    catalog = db.new_transaction().get_root_object(atoms.SEMANTIC_CATALOG_ROOT)
    found = {record.name: record for record in catalog.entities.get_at(CUSTOMER).intents}
    caller, definer = found["note_own_committed"], found["note_own_committed_as_definer"]
    assert getattr(caller, "runs_as", None) is None and stored_version(caller) == ({"catalog"}, 6)
    assert definer.runs_as == "definer" and stored_version(definer) == ({"catalog", "agent_ready"}, 9)


def test_describe_states_runs_as_where_it_is_definer(world):
    db, _ = world
    described = _read(db, lambda s: {e["name"]: e for e in s.describe(ORDER)["intents"]})
    for name in ORDER_INTENTS:
        assert described[name].get("runs_as") == ("definer" if name in DEFINER else None), name


# -- what the body reads ---------------------------------------------------------------------------------------------

def test_a_caller_intent_does_not_get_a_hidden_record_and_a_definer_one_does(world):
    """Red first."""
    db, w = world
    hidden = w["orders"][1].name                    # order 2, South
    error = _refused(lambda: _apply(db, w["peeker"], w["orders"][0], "peek", cell=hidden))
    assert coded(error) == "validation.refused"
    _content_free(error, "order 2", hidden)
    assert _read(db, lambda s: s.get(w["orders"][0]).memo) is None
    assert _apply(db, w["peeker"], w["orders"][0], "peek", cell=w["orders"][2].name) == "order 3"
    assert _apply(db, w["peeker"], w["orders"][0], "peek_as_definer", cell=hidden) == "order 2"


def test_a_caller_intent_navigates_in_the_slice_and_a_definer_one_reads_every_record(world):
    """Red first: order 5 is North and its customer, Bob, is South."""
    db, w = world
    assert _apply(db, w["peeker"], w["order5"], "note_customer") == "no customer"
    assert _apply(db, w["peeker"], w["order5"], "note_customer_as_definer") == "Bob"


def test_a_caller_intent_reads_an_aggregate_in_the_slice_not_its_stored_figure(world):
    """Red first: Ana's ``committed`` is 900, all of it from order 4, which North does not read."""
    db, w = world
    assert _apply(db, w["peeker"], w["orders"][0], "note_committed") == "0"
    assert _apply(db, w["peeker"], w["orders"][0], "note_committed_as_definer") == "900"


def test_a_caller_intent_reads_its_own_receivers_aggregate_in_the_slice(world):
    """Red first: ``self.committed`` on the receiver; the stored figure is left as it was."""
    db, w = world
    assert _apply(db, w["noor"], w["ana"], "note_own_committed") == "0"
    assert _read(db, lambda s: s.get(w["ana"]).committed) == Decimal(900)
    assert _apply(db, w["noor"], w["ana"], "note_own_committed_as_definer") == "900"


def test_a_caller_intent_copies_nothing_hidden_into_a_visible_record(world):
    """Red first: what every caller-mode intent wrote into records North reads holds nothing of South."""
    db, w = world
    for target, name, arguments in ((w["orders"][0], "note_committed", {}), (w["order5"], "note_customer", {}),
                                    (w["ana"], "note_own_committed", {})):
        _apply(db, w["noor"], target, name, **arguments)
    try:
        _apply(db, w["noor"], w["orders"][0], "peek", cell=w["orders"][1].name)
    except ProtoValidationError:
        pass
    seen = _read(db, lambda s: [s.get(h).memo for h in (w["orders"][0], w["order5"], w["ana"])])
    for memo in seen:
        assert memo is not None and "Bob" not in memo and "900" not in memo and "order 2" not in memo, seen


def test_an_unscoped_caller_reads_the_same_in_both_modes(world):
    db, w = world
    for caller_mode, definer_mode, target, arguments in (
            ("peek", "peek_as_definer", w["orders"][0], {"cell": w["orders"][1].name}),
            ("note_customer", "note_customer_as_definer", w["order5"], {}),
            ("note_committed", "note_committed_as_definer", w["orders"][0], {}),
    ):
        assert _apply(db, None, target, caller_mode, **arguments) == \
            _apply(db, None, target, definer_mode, **arguments)
    assert _apply(db, None, w["ana"], "note_own_committed") == "900"


def test_an_intent_applied_through_a_version_the_body_read_runs_in_the_same_slice(world):
    db, w = world
    _apply(db, w["peeker"], w["orders"][0], "bump_through_version")
    assert _read(db, lambda s: s.get(w["orders"][0]).touches) == 1


# -- what stays unscoped ---------------------------------------------------------------------------------------------

def test_an_invariant_over_hidden_records_refuses_a_caller_intent_without_its_values(world):
    """``add_line`` runs as its caller; the invariant on Ana's ``committed`` reads order 4 all the same."""
    db, w = world
    assert acting.runs_as(_read(db, lambda s: s._operations().schema.intent(ORDER, "add_line"))) == "caller"
    error = _refused(lambda: db.run(lambda tr: semantic(tr, principal=w["nora"]).invoke(
        w["orders"][0], "add_line", product=w["pump"], quantity=Decimal(1), price=Decimal(200))))
    assert coded(error) == "rule.invariant"
    shape = operations.refusal(error, db=db, principal=w["nora"])
    assert not shape["values"]
    for text in ("900", "1100", "100", w["orders"][3].name):
        assert text not in shape["message"], (text, shape["message"])


def test_a_caller_intent_maintains_aggregates_over_every_slice(world):
    db, w = world
    db.run(lambda tr: semantic(tr, principal=w["nora"]).invoke(w["orders"][0], "add_line", product=w["pump"],
                                                                quantity=Decimal(1), price=Decimal(50)))
    assert _read(db, lambda s: s.get(w["ana"]).committed) == Decimal(950)


def test_the_checks_of_a_write_the_body_makes_read_every_slice(world):
    """Red first (with the writes made inside the slice): ``note_credit``'s ``requires`` reads Bob, who is South, when
    the body of a caller-mode intent applies it to order 5; applied directly, it is checked in the slice."""
    db, w = world
    assert _apply(db, w["peeker"], w["order5"], "note_credit_through_version") == "credit known"
    error = _refused(lambda: _apply(db, w["peeker"], w["order5"], "note_credit"))
    assert coded(error) == "rule.requires"


# -- every path --------------------------------------------------------------------------------------------------------

def test_apply_intent_dry_or_not_applies_the_declaration(world):
    """Red first."""
    db, w = world
    hidden = w["orders"][1].name
    for dry_run in (True, False):
        error = None
        try:
            answer = operations.apply_intent(db, w["orders"][0].name, "peek", {"cell": hidden}, dry_run=dry_run,
                                             principal=w["peeker"])
        except ProtoValidationError as caught:
            error = operations.refusal(caught, db=db, principal=w["peeker"])
        else:
            error = answer["refusal"]
        assert error is not None and error["code"] == "validation.refused" and "order 2" not in error["message"]
    dry = operations.apply_intent(db, w["orders"][0].name, "peek_as_definer", {"cell": hidden}, dry_run=True,
                                  principal=w["peeker"])
    assert dry["refusal"] is None and dry["applied"]
    assert _read(db, lambda s: s.get(w["orders"][0]).memo) is None
    operations.apply_intent(db, w["orders"][0].name, "peek_as_definer", {"cell": hidden}, principal=w["peeker"])
    assert _read(db, lambda s: s.get(w["orders"][0]).memo) == "order 2"


def test_a_request_a_person_accepts_runs_as_the_intent_declares(world):
    """Red first: accepted by Noor (North), ``ask_peek`` runs in her slice and ``ask_peek_as_definer`` does not."""
    db, w = world
    hidden = w["orders"][1].name
    asked = {name: operations.apply_intent(db, w["orders"][0].name, name, {"cell": hidden},
                                           principal=w["peeker"])["request"]["cell"]
             for name in ("ask_peek", "ask_peek_as_definer")}
    error = _refused(lambda: db.run(lambda tr: acting.accept_request(tr, asked["ask_peek"], principal=w["noor"])))
    assert coded(error) == "validation.refused"
    _content_free(error, "order 2", hidden)
    db.run(lambda tr: acting.accept_request(tr, asked["ask_peek_as_definer"], principal=w["noor"]))
    assert _read(db, lambda s: s.get(w["orders"][0]).memo) == "order 2"


# -- what a caller is told ---------------------------------------------------------------------------------------------

def test_intents_and_whoami_say_how_each_intent_runs(world):
    db, w = world
    listed = {e["name"]: e for e in operations.intents(db, w["orders"][0].name, principal=w["peeker"])["intents"]}
    for name, entry in listed.items():
        assert entry["runs_as"] == ("definer" if name in DEFINER else "caller"), name
    [role] = operations.whoami(db, principal=w["peeker"])["roles"]
    assert role["runs_as"] == {f"{type_name}.{name}": "definer" if name in DEFINER else "caller"
                               for type_name, names in ((ORDER, ORDER_INTENTS), (CUSTOMER, CUSTOMER_INTENTS))
                               for name in names}
    [acting_role] = operations.whoami(db, principal=w["agent"])["roles"]
    assert set(acting_role["runs_as"].values()) == {"caller"}


def test_the_impact_report_lists_an_intent_that_runs_as_its_definer_as_a_widening(space):
    db = space.new_database("db")
    db.run(lambda tr: tr.install_module("acme_acting"))
    for budget in (None, 1):
        report = impact_report(db, lambda tr: tr.install_module("acme_runs_as"), records=budget)
        listed = {entry["intent"]: entry for entry in report["intents"]}
        for name in DEFINER:
            type_name = CUSTOMER if name.startswith("note_own") else ORDER
            entry = listed[f"{type_name}.{name}"]
            assert entry["runs_as_before"] is None and entry["runs_as_after"] == "definer" and entry["widens"]
        assert listed[f"{ORDER}.peek"]["runs_as_after"] == "caller" and not listed[f"{ORDER}.peek"]["widens"]
        assert listed[f"{ORDER}.peek"]["opens"]                 # listed for its agent mode, not for its rights
        assert f"{CUSTOMER}.note_own_committed" not in listed   # never, and caller: nothing to review
