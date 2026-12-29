"""The hint of a declared rule (agent-ready work, step 2): ``Invariant(..., hint=...)``, one sentence telling a caller
how to recover when the rule refuses, catalogued as the ``hint`` of its Constraint record (format 9, feature
``agent_ready``) and returned by the refusal shape in place of the table's.

Catches: a hint that does not reach ``describe``, the catalog record or the refusal; a rule without a hint whose
element, record or encoding is not exactly what it was before hints existed; a Constraint record that carries a hint
below format 9 (a reader of format 8 would read the rule without it instead of refusing it); a data module that
cannot state the hint of a rule the code declares, as it states its message.
"""
from __future__ import annotations

import os
import subprocess
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest import mock

import msgpack
import pytest

from proto_db.agent import operations
from proto_db.catalog import atoms
from proto_db.catalog.atoms import Constraint
from proto_db.core import codec
from proto_db.core.atom import AtomPointer, type_tag
from proto_db.errors import ProtoConstraintError, ProtoCorruptionError, ProtoNotSupportedError, ProtoValidationError
from proto_db.refusals import REFUSALS
from proto_db.semantic import Invariant, semantic
from proto_db.storage import format as fmt
from proto_db.storage.file import FileStorage
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from tests.conformance.generate import PTR_SEGMENT, saved_pointer, stub
from tests.support.semantic_statements import accepted_extension
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_agent_operations import _load

pytestmark = [pytest.mark.timeout(120)]

ROOT = Path(__file__).resolve().parents[2]
CUSTOMER, ORDER, LINE = "acme.sales.Customer", "acme.sales.Order", "acme.sales.OrderLine"
CREDIT_RULE = "committed <= credit_limit"
#: The hint ``acme_hinted`` declares on the credit-limit rule.
CREDIT_HINT = "Lower the order, or ask for a higher credit limit"


def _database(space, *modules):
    database = space.new_database("db")
    for name in ("acme_sales",) + modules:
        database.run(lambda tr, name=name: tr.install_module(name))
    return database


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


def _credit_rule(described: dict) -> dict:
    [rule] = [c for c in described["constraints"] if c["expression"]["ast"][0] == "<=" and
              c["expression"]["ast"][1] == ["attr", "committed"]]
    return rule


def _described(db) -> dict:
    tr = db.new_transaction()
    try:
        return semantic(tr).describe(CUSTOMER)
    finally:
        tr.abort()


def _stored_constraint(db):
    """The composed Constraint record of the credit-limit rule, from the stored catalog."""
    catalog = db.new_transaction().get_root_object(atoms.SEMANTIC_CATALOG_ROOT)
    name = _credit_rule(_described(db))["name"]
    [record] = [c for c in catalog.entities.get_at(CUSTOMER).constraints if c.name == name]
    return record


def stored_version(atom) -> tuple:
    """The format features and version the stored record of ``atom`` needs, from its bytes alone."""
    payload = atom.context.storage.get_atom(atom.atom_pointer)
    features = fmt.payload_features(payload)
    return features, fmt.atom_version(payload, features)


def _overspend(world):
    def write(tr):
        s = semantic(tr)
        order = s.create(ORDER, number=9, date=date(2026, 6, 2), company=world["company"], customer=world["ann"])
        s.relate(LINE, order=order, product=world["widget"], quantity=Decimal("100"), price=Decimal("10"))
    return write


# -- the declaration --------------------------------------------------------------------------------------------------

def test_an_invariant_declares_a_hint():
    rule = Invariant(CREDIT_RULE, meaning="Within the limit", hint=CREDIT_HINT)
    assert rule.hint == CREDIT_HINT and rule.element("entity")["hint"] == CREDIT_HINT


def test_an_invariant_without_a_hint_is_the_element_it_was():
    rule = Invariant(CREDIT_RULE, name="limit", meaning="Within the limit", message="Over by {excess}")
    assert rule.hint is None
    assert rule.element("entity") == {"name": "limit", "scope": "entity", "expression": {"ast": rule.tree},
                                      "meaning": "Within the limit", "message": "Over by {excess}"}


@pytest.mark.parametrize("hint", ["", 3, b"x", ["Lower it"]])
def test_a_hint_is_a_non_empty_str(hint):
    with pytest.raises(ProtoValidationError, match="hint"):
        Invariant(CREDIT_RULE, meaning="Within the limit", hint=hint)


# -- describe -----------------------------------------------------------------------------------------------------

def test_describe_shows_the_declared_hint(space):
    assert _credit_rule(_described(_database(space, "acme_hinted")))["hint"] == CREDIT_HINT


def test_a_later_module_states_the_hint_and_keeps_the_message(space):
    rule = _credit_rule(_described(_database(space, "acme_hinted")))
    assert rule["message"] == "The order exceeds the credit limit of {customer} by {excess}"
    assert rule["provenance"] == ["acme_sales", "acme_hinted"]


def test_a_rule_without_a_hint_is_described_as_before(space):
    assert "hint" not in _credit_rule(_described(_database(space)))


# -- the catalog record and its format --------------------------------------------------------------------------

def test_the_constraint_record_declares_the_hint_field():
    assert atoms.Constraint._fields["hint"] == atoms.TEXT
    assert atoms.agent_ready_fields(Constraint.__type_name__) == ("hint",)


def test_the_agent_ready_fields_agree_with_the_format():
    """The write side (``atoms.AGENT_READY_FIELDS``) and the read side (``format._AGENT_READY_FIELDS``, by alias and
    name) list the same fields for the same types, and every one is a field of its record type."""
    types = {cls.__type_name__: cls for cls in (*atoms.CATALOG_RECORD_TYPES, atoms.Attribution, atoms.Statement)}
    expected = {}
    for type_name, fields in atoms.AGENT_READY_FIELDS.items():
        alias = {**fmt.CATALOG_TYPES, **fmt.SEMANTIC_EVOLUTION_TYPES}[type_name]
        expected[type_name] = expected[alias] = fields
        assert all(name in types[type_name]._fields for name in fields)
    assert fmt._AGENT_READY_FIELDS == expected
    assert fmt.FEATURE_VERSIONS["agent_ready"] == 9 == fmt.FORMAT_VERSION


def _payload(record) -> dict:
    return {"t": type_tag(Constraint.__type_name__), "oid": bytes(16),
            "s": codec.encode_state(record._state(), saved_pointer)}


def test_a_record_with_a_hint_is_format_9_and_one_without_is_encoded_as_before():
    expression = stub(AtomPointer(PTR_SEGMENT, 40), "proto_db.catalog.Expression")
    fields = dict(name="limit", scope="entity", expression=expression, enforced=True, meaning="Within the limit",
                  message="Over by {excess}", provenance=("acme_sales",))
    plain, hinted = Constraint(**fields), Constraint(**fields, hint=CREDIT_HINT)
    assert plain._record_features() == {"catalog"} and "hint" not in plain._state()
    assert hinted._record_features() == {"catalog", "agent_ready"}
    plain_payload, hinted_payload = _payload(plain), _payload(hinted)
    assert fmt.payload_features(plain_payload) == {"catalog"} and fmt.atom_version(plain_payload, {"catalog"}) == 6
    assert fmt.payload_features(hinted_payload) == {"catalog", "agent_ready"}
    assert fmt.atom_version(hinted_payload, {"catalog", "agent_ready"}) == 9
    with pytest.raises(ProtoValidationError):
        fmt.atom_version(hinted_payload, {"catalog"})
    # The hint is one more key of the state: every other byte is the record without it.
    assert {k: v for k, v in hinted_payload["s"].items() if k != "hint"} == plain_payload["s"]
    assert msgpack.packb(plain_payload, use_bin_type=True) == msgpack.packb(
        {**plain_payload, "s": {k: v for k, v in hinted_payload["s"].items() if k != "hint"}}, use_bin_type=True)


def test_a_hint_beside_a_level_uses_both_later_features():
    expression = stub(AtomPointer(PTR_SEGMENT, 40), "proto_db.catalog.Expression")
    record = Constraint(name="limit", scope="entity", expression=expression, enforced=False, level="warned",
                        hint=CREDIT_HINT)
    assert record._record_features() == {"catalog", "semantic_evolution", "agent_ready"}
    payload = _payload(record)
    assert fmt.payload_features(payload) == {"catalog", "semantic_evolution", "agent_ready"}
    assert fmt.atom_version(payload, record._record_features()) == 9


def test_the_stored_constraint_record_with_a_hint_is_version_9(space):
    hinted = _stored_constraint(_database(space, "acme_hinted"))
    assert hinted.hint == CREDIT_HINT
    assert stored_version(hinted) == ({"catalog", "agent_ready"}, 9)


def test_the_stored_constraint_record_without_a_hint_keeps_its_version():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        plain = _stored_constraint(_database(space))
        assert getattr(plain, "hint", None) is None
        assert stored_version(plain) == ({"catalog"}, 6)
    finally:
        space.close()


def _hinted_file_space(directory: Path) -> None:
    space = ObjectSpace(FileStorage(str(directory), create=True), modules_mapping=MAPPING)
    try:
        _database(space, "acme_hinted")
    finally:
        space.close()


def test_a_reader_of_format_8_refuses_a_space_holding_a_hint(tmp_path):
    directory = tmp_path / "space"
    _hinted_file_space(directory)
    data = (directory / "space.root").read_bytes()
    assert fmt.decode_root(data).version == 9
    segment = next(f for f in directory.glob("*.seg") if int.from_bytes(f.read_bytes()[8:10], "little") == 9)
    with mock.patch.object(fmt, "READABLE_FORMAT_VERSIONS", frozenset({2, 3, 4, 5, 6, 7, 8})):
        for read in (lambda: fmt.decode_root(data), lambda: FileStorage(str(directory)).read_root(),
                     lambda: fmt.decode_segment_header(segment.read_bytes())):
            with pytest.raises(ProtoNotSupportedError) as raised:
                read()
            assert not isinstance(raised.value, ProtoCorruptionError)


def test_a_space_without_a_hint_stays_below_version_9(tmp_path):
    directory = tmp_path / "space"
    space = ObjectSpace(FileStorage(str(directory), create=True), modules_mapping=MAPPING)
    try:
        _database(space)
    finally:
        space.close()
    assert fmt.decode_root((directory / "space.root").read_bytes()).version < 9
    assert all(int.from_bytes(f.read_bytes()[8:10], "little") < 9 for f in directory.glob("*.seg"))


#: Open the space at ``sys.argv[1]``, print the hint ``describe`` states for the credit-limit rule, then the hint of
#: the refusal of an order above Ann's credit limit.
READ_BACK = """
import sys
from datetime import date
from decimal import Decimal
from proto_db.agent import operations
from proto_db.errors import ProtoConstraintError
from proto_db.semantic import semantic
from proto_db.storage.file import FileStorage
from proto_db.transactions import ObjectSpace
from tests.unit.semantic_modules import MAPPING
space = ObjectSpace(FileStorage(sys.argv[1]), modules_mapping=MAPPING)
try:
    db = space.open_database("db")
    tr = db.new_transaction()
    [rule] = [c for c in semantic(tr).describe("acme.sales.Customer")["constraints"] if "hint" in c]
    tr.abort()
    print(rule["hint"])
    def build(tr):
        s = semantic(tr)
        company = s.create("acme.core.Company", name="ACME")
        ann = s.create("acme.sales.Customer", name="Ann", credit_limit=Decimal("100"), company=company)
        widget = s.create("acme.catalog.Product", name="widget", list_price=Decimal("10"), company=company)
        order = s.create("acme.sales.Order", number=9, date=date(2026, 6, 2), company=company, customer=ann)
        s.relate("acme.sales.OrderLine", order=order, product=widget, quantity=Decimal("100"), price=Decimal("10"))
    try:
        db.run(build)
    except ProtoConstraintError as error:
        print(operations.refusal(error)["hint"])
finally:
    space.close()
"""


def test_a_fresh_process_reads_the_hint_back(tmp_path):
    directory = tmp_path / "space"
    _hinted_file_space(directory)
    flag = ["-X", f"gil={int(sys._is_gil_enabled())}"] if hasattr(sys, "_is_gil_enabled") else []
    out = subprocess.run([sys.executable, *flag, "-c", READ_BACK, str(directory)], cwd=ROOT, capture_output=True,
                         text=True, timeout=60, env={**os.environ, "PYTHONPATH": str(ROOT)})
    assert out.returncode == 0, out.stderr
    assert out.stdout.splitlines() == [CREDIT_HINT, CREDIT_HINT]


# -- the refusal ------------------------------------------------------------------------------------------------

def test_a_refusal_by_a_rule_with_a_hint_gives_the_declared_hint(space):
    db = _database(space, "acme_hinted")
    world = _load(db)
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(_overspend(world))
    shape = operations.refusal(caught.value)
    assert shape["code"] == "rule.invariant" and shape["hint"] == CREDIT_HINT


def test_a_refusal_by_a_rule_without_a_hint_gives_the_table_hint(space):
    db = _database(space)
    world = _load(db)
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(_overspend(world))
    shape = operations.refusal(caught.value)
    assert shape["code"] == "rule.invariant" and shape["hint"] == REFUSALS["rule.invariant"].hint


# -- data modules -----------------------------------------------------------------------------------------------

def test_a_data_module_states_the_hint_of_a_code_rule(space):
    """``hint`` is descriptive, as ``message`` is: a data extension may state it on a rule the code declares."""
    db = _database(space)
    rule = _credit_rule(_described(db))
    stated = {"name": rule["name"], "scope": rule["scope"], "expression": rule["expression"], "hint": "Ask sales"}
    accepted_extension(db, CUSTOMER, elements=[stated])
    assert _credit_rule(_described(db))["hint"] == "Ask sales"
    world = _load(db)
    with pytest.raises(ProtoConstraintError) as caught:
        db.run(_overspend(world))
    assert operations.refusal(caught.value)["hint"] == "Ask sales"


def test_a_data_module_declares_a_rule_with_a_hint(space):
    db = _database(space)
    rule = {"name": "limit_positive", "scope": "entity", "enforced": False,
            "expression": {"ast": [">", ["attr", "credit_limit"], ["const", 0]]},
            "meaning": "A credit limit is positive", "hint": "Give the customer a positive limit"}
    accepted_extension(db, CUSTOMER, elements=[rule])
    [found] = [c for c in _described(db)["constraints"] if c["name"] == "limit_positive"]
    assert found["hint"] == "Give the customer a positive limit"
