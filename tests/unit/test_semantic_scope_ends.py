"""The per-end scope index (agent-ready work, M9; decision D150).

Catches: a scoped ``via`` (or an aggregate over a ``many`` end, or a navigation, or a selected end) whose cost grows
with the members of the end that other slices hold; a bucket left stale by a link, an unlink, a relationship atom
related or unrelated, a change of a member's key (an attribute key, a role key, a ``through`` parent relinked or moved
to another slice), a reclassification, a write outside the semantic layer, or an install that declares a scope over
stored records; a database without a scope that writes a bucket.

After every write the test compares the stored buckets with the index computed from scratch (:func:`_assert_kept`), so
a maintenance case that is wrong fails where it happens.  The timing test runs red first: with the index unused, the
records a ``via`` tests grow with the hidden slice.
"""
from __future__ import annotations

from decimal import Decimal
from unittest import mock

import pytest

from proto_db.agent import operations
from proto_db.semantic import scopes, semantic
from proto_db.semantic.expressions import _identity, unwrap_entry
from proto_db.semantic.migrations import _family, family_cells
from proto_db.storage.memory import MemoryStorage
from proto_db.transactions import ObjectSpace
from proto_db.values import MutableObject
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_semantic_scopes import COMPANY, CUSTOMER, LINE, ORDER, PRODUCT, _as, _database, _load

pytestmark = [pytest.mark.timeout(300)]

BOARD, PIN = "acme.ends.Board", "acme.ends.Pin"


@pytest.fixture
def space():
    space = ObjectSpace(MemoryStorage(), modules_mapping=MAPPING)
    try:
        yield space
    finally:
        space.close()


@pytest.fixture
def db(space):
    return _database(space, "acme_scoped")


@pytest.fixture
def cells(db):
    found = _load(db)
    _assert_kept(db)
    return found


def _identities(elements) -> list:
    return [_identity(unwrap_entry(element)) for element in elements]


def _stored_index(tr) -> dict:
    return {name: _identities(tr.get_mutable(name).elements()) for name in tr.mutable_names()
            if name.startswith(scopes.END_PREFIX)}


def _computed_index(tr) -> dict:
    model = semantic(tr)._verified()
    names = tr.mutable_names()
    out = {}
    for plan in scopes.end_plans(model).values():
        prefixes, _ = _family(model, plan.owner)
        for name in family_cells(names, prefixes):
            record = tr.get_mutable(name)
            if record is None or getattr(type(record), "__type_name__", None) != plan.owner:
                continue
            found = scopes.wanted_buckets(model, plan, name, getattr(record, plan.end, None), tr.get_mutable)
            out.update({bucket: _identities(elements) for bucket, elements in found.items()})
    return out


def _assert_kept(db) -> None:
    """The stored per-end index is the one computed from scratch from the stored holders and members."""
    tr = db.new_transaction()
    try:
        stored, computed = _stored_index(tr), _computed_index(tr)
        assert stored == computed
    finally:
        tr.abort()


def _scoped_numbers(db, principal, tree) -> list:
    tr, s = _as(db, principal)
    try:
        return sorted(row["values"]["number"] if "values" in row else row["number"]
                      for row in s.query({**tree, "select": ["number"]})["rows"])
    finally:
        tr.abort()


def _ana_orders(db, cells, who) -> list:
    return _scoped_numbers(db, cells[who], {"from": ["via", ["cell", cells["ana"].name], "orders"]})


# -- what the index holds, and what a scoped via reads ------------------------------------------------------------

def test_the_index_files_the_members_of_each_end_whose_members_span_slices(db, cells):
    tr = db.new_transaction()
    try:
        model = semantic(tr)._verified()
        plans = scopes.end_plans(model)
        assert set(plans) == {(CUSTOMER, "orders"), (COMPANY, "orders"), (PRODUCT, "order_lines")}
        assert dict(plans[(CUSTOMER, "orders")].dims) == {"company": ("company",), "owner": ("owner",)}
        assert dict(plans[(COMPANY, "orders")].dims) == {"owner": ("owner",)}      # its company is the holder
        assert dict(plans[(PRODUCT, "order_lines")].dims) == {"company": ("order", "company"),
                                                              "owner": ("order", "owner")}
        north = scopes.end_bucket_name(cells["ana"].name, "orders", "company", cells["north_co"])
        south = scopes.end_bucket_name(cells["ana"].name, "orders", "company", cells["south_co"])
        assert len(tr.get_mutable(north).elements() and list(tr.get_mutable(north).elements())) == 2
        assert [h.name for h in tr.get_mutable(south).elements()] == [cells["orders"][3].name]
    finally:
        tr.abort()


def test_a_scoped_via_reads_the_callers_bucket_and_explain_says_so(db, cells):
    tr, s = _as(db, cells["north"])
    try:
        answer = s.query({"from": ["via", ["cell", cells["ana"].name], "orders"], "aggregate": ["count"]})
        assert answer["rows"] == [{"count": 2}]
        assert answer["explain"]["scope"] == [{"served_by": "end_index", "end": f"{CUSTOMER}.orders",
                                               "dimension": "company", "key": "company", "step": "via"}]
    finally:
        tr.abort()
    assert _ana_orders(db, cells, "north") == [1, 3]
    assert _ana_orders(db, cells, "south") == []          # Ana is a North customer: the origin is out of its slice
    assert _ana_orders(db, cells, "bruno") == [3, 4]
    assert _ana_orders(db, cells, "both") == [1]          # served by company, tested on owner too
    assert _ana_orders(db, cells, "manager") == [1, 3, 4]  # bound on nothing: the end as stored


def test_every_read_of_a_many_end_reads_the_bucket(db, cells):
    """A via hop, the last step, a selected end, a navigation, an aggregate in an expression and a maintained
    aggregate: none reads South's order 4, which Ana's orders hold, not even to test it."""
    ana, order4 = cells["ana"].name, cells["orders"][3].name
    tr, s = _as(db, cells["north"])
    read = []
    original = scopes.ScopeView.holds
    try:
        with mock.patch.object(scopes.ScopeView, "holds", lambda self, v, st="path": read.append(v) or
                               original(self, v, st)):
            assert s.query({"from": ["via", ["cell", ana], "orders", "lines"], "aggregate": ["count"]})["rows"] == \
                [{"count": 1}]
            row = s.query({"from": ["extent", CUSTOMER], "where": ["==", ["attr", "name"], ["const", "Ana"]],
                           "select": ["orders"]})["rows"][0]
            assert sorted(h.name for h in row["orders"]) == sorted(o.name for o in cells["orders"][:3:2])
            assert len(s.navigate(cells["ana"], "orders")) == 2
            assert s.query({"from": ["via", ["cell", cells["pump"].name], "order_lines"],
                            "aggregate": ["count"]})["rows"] == [{"count": 1}]
            committed = s.query({"from": ["extent", CUSTOMER], "where": ["==", ["attr", "name"], ["const", "Ana"]],
                                 "select": ["committed"]})["rows"][0]["committed"]
            assert committed == Decimal(5)          # order 1's line; order 3 has none; South's order 4 is not read
    finally:
        tr.abort()
    assert [v for v in read if getattr(type(v), "__type_name__", None) == ORDER and v.number == 4] == []
    del order4


# -- maintenance: every write keeps the index ---------------------------------------------------------------------

def test_creating_and_linking_files_a_member_under_its_key(db, cells):
    def add(tr):
        s = semantic(tr)
        return s.create(ORDER, number=7, company=cells["north_co"], customer=cells["ana"], owner="alice")
    db.run(add)
    _assert_kept(db)
    assert _ana_orders(db, cells, "north") == [1, 3, 7]
    assert _ana_orders(db, cells, "bruno") == [3, 4]


def test_unlinking_and_relinking_a_member_moves_it_between_holders(db, cells):
    order4 = cells["orders"][3]

    def move(tr):
        s = semantic(tr)
        s.unlink(order4, "customer", cells["ana"])
        s.link(order4, "customer", cells["bob"])
    db.run(move)
    _assert_kept(db)
    assert _ana_orders(db, cells, "bruno") == [3]
    assert _scoped_numbers(db, cells["south"], {"from": ["via", ["cell", cells["bob"].name], "orders"]}) == [2, 4]


def test_a_role_key_changed_moves_the_member_and_its_lines_between_buckets(db, cells):
    """Order 1 moves from North to South: its bucket in Ana's orders, and, through ``OrderLine.order``, its line's
    bucket in the pump's order lines."""
    order1 = cells["orders"][0]

    def move(tr):
        s = semantic(tr)
        s.unlink(order1, "company", cells["north_co"])
        s.link(order1, "company", cells["south_co"])
    db.run(move)
    _assert_kept(db)
    assert _ana_orders(db, cells, "north") == [3]
    assert _ana_orders(db, cells, "manager") == [1, 3, 4]
    pump = {"from": ["via", ["cell", cells["pump"].name], "order_lines"], "aggregate": ["count"]}
    for who, expected in (("north", 0), ("south", 1)):
        tr, s = _as(db, cells[who])
        try:
            assert s.query(pump)["rows"] == [{"count": expected}]
        finally:
            tr.abort()


def test_an_attribute_key_changed_moves_the_member(db, cells):
    db.run(lambda tr: semantic(tr).update(cells["orders"][0], owner="bruno"))
    _assert_kept(db)
    assert _ana_orders(db, cells, "bruno") == [1, 3, 4]
    db.run(lambda tr: semantic(tr).update(cells["orders"][0], owner=None))
    _assert_kept(db)
    assert _ana_orders(db, cells, "bruno") == [3, 4]


def test_relating_and_unrelating_an_atom_files_and_unfiles_it(db, cells):
    tree = {"from": ["via", ["cell", cells["valve"].name], "order_lines"], "aggregate": ["count"]}

    def counts():
        out = {}
        for who in ("north", "south"):
            tr, s = _as(db, cells[who])
            try:
                out[who] = s.query(tree)["rows"][0]["count"]
            finally:
                tr.abort()
        return out
    assert counts() == {"north": 0, "south": 2}
    db.run(lambda tr: semantic(tr).relate(LINE, order=cells["orders"][2], product=cells["valve"],
                                          quantity=Decimal(3), price=Decimal(4)))
    _assert_kept(db)
    assert counts() == {"north": 1, "south": 2}

    def drop(tr):
        s = semantic(tr)
        line = next(iter(s.navigate(cells["orders"][3], "lines")))
        s.unrelate(line)
    db.run(drop)
    _assert_kept(db)
    assert counts() == {"north": 1, "south": 1}


def test_hidden_records_created_and_removed_change_no_answer_and_keep_the_index(db, cells):
    before = _ana_orders(db, cells, "north")

    def hidden(tr):
        s = semantic(tr)
        made = [s.create(ORDER, number=100 + i, company=cells["south_co"], customer=cells["ana"]) for i in range(5)]
        for order in made:
            s.relate(LINE, order=order, product=cells["pump"], quantity=Decimal(1), price=Decimal(1))
        return made
    made = db.run(hidden)
    _assert_kept(db)
    assert _ana_orders(db, cells, "north") == before

    def remove(tr):
        s = semantic(tr)
        for order in made:
            for line in list(s.navigate(order, "lines")):
                s.unrelate(line)
            s.unlink(order, "customer", cells["ana"])      # an order needs a customer: it moves to Bob
            s.link(order, "customer", cells["bob"])
    db.run(remove)
    _assert_kept(db)
    assert _ana_orders(db, cells, "north") == before


# -- an ordered end ----------------------------------------------------------------------------------------------

@pytest.fixture
def boards(space):
    db = space.new_database("boards")
    db.run(lambda tr: tr.install_module("acme_scope_ends"))

    def build(tr):
        s = semantic(tr)
        board = s.create(BOARD, name="wall")
        pins = [s.create(PIN, label=f"p{i}", owner="ann" if i % 2 else "bob", board=board) for i in range(6)]
        role = scopes.create_role(s, "pins", [PIN, BOARD])
        ann = scopes.create_principal(s, "ann", kind="agent", roles=[role], bindings={"owner": ["ann"]})
        both = scopes.create_principal(s, "both", kind="agent", roles=[role], bindings={"owner": ["ann", "bob"]})
        return {"board": board, "pins": pins, "ann": ann, "both": both}
    return db, db.run(build)


def _labels(db, principal, board) -> tuple:
    tr, s = _as(db, principal)
    try:
        answer = s.query({"from": ["via", ["cell", board.name], "pins"], "select": ["label"]})
        return [row["label"] for row in answer["rows"]], answer["explain"]["scope"][0]["served_by"]
    finally:
        tr.abort()


def test_an_ordered_end_keeps_its_order_in_the_bucket(boards):
    db, c = boards
    _assert_kept(db)
    assert _labels(db, c["ann"], c["board"]) == (["p1", "p3", "p5"], "end_index")
    db.run(lambda tr: semantic(tr).update(c["pins"][4], owner="ann"))      # p4 joins ann's bucket, in its place
    _assert_kept(db)
    assert _labels(db, c["ann"], c["board"]) == (["p1", "p3", "p4", "p5"], "end_index")
    db.run(lambda tr: semantic(tr).update(c["pins"][1], owner="bob"))
    _assert_kept(db)
    assert _labels(db, c["ann"], c["board"]) == (["p3", "p4", "p5"], "end_index")


def test_an_ordered_end_read_through_two_buckets_tests_each_member(boards):
    """Two bound values of an ordered end: no merge of buckets keeps the end's order, so the end is read as stored
    (D150's stated limit)."""
    db, c = boards
    assert _labels(db, c["both"], c["board"]) == ([f"p{i}" for i in range(6)], "residual")


# -- the index keeps itself ---------------------------------------------------------------------------------------

def test_a_bucket_removed_outside_the_semantic_layer_is_restored_at_commit(db, cells):
    name = scopes.end_bucket_name(cells["ana"].name, "orders", "company", cells["north_co"])
    db.run(lambda tr: tr.remove_mutable(name))
    _assert_kept(db)
    assert _ana_orders(db, cells, "north") == [1, 3]


def test_a_forged_bucket_is_removed_at_commit(db, cells):
    name = scopes.end_bucket_name(cells["ana"].name, "orders", "company", "forged")

    def forge(tr):
        tr.new_mutable(name, tr.get_mutable(scopes.end_bucket_name(cells["ana"].name, "orders", "company",
                                                                   cells["south_co"])))
    db.run(forge)
    _assert_kept(db)


def test_a_member_rewritten_outside_the_semantic_layer_is_refiled_at_commit(db, cells):
    order4 = cells["orders"][3]

    def raw(tr):
        record = tr.get_mutable(order4.name)
        tr.set_mutable(order4.name, record.with_(company=cells["north_co"]))
    db.run(raw)
    _assert_kept(db)
    assert _ana_orders(db, cells, "north") == [1, 3, 4]


def test_a_holder_rewritten_outside_the_semantic_layer_is_refiled_at_commit(db, cells):
    def raw(tr):
        record = tr.get_mutable(cells["bob"].name)
        ana = tr.get_mutable(cells["ana"].name)
        tr.set_mutable(cells["bob"].name, record.with_(orders=getattr(ana, "orders")))
    db.run(raw)
    _assert_kept(db)


def test_declaring_a_scope_over_stored_records_builds_the_index(space):
    db = _database(space, "acme_sales")

    def build(tr):
        s = semantic(tr)
        north, south = s.create(COMPANY, name="North"), s.create(COMPANY, name="South")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        for number, company in ((1, north), (2, south), (3, north)):
            s.create(ORDER, number=number, company=company, customer=ana)
        return north, ana
    north, ana = db.run(build)
    tr = db.new_transaction()
    try:
        assert not [n for n in tr.mutable_names() if n.startswith(scopes.END_PREFIX)]     # no scope: nothing (S5)
    finally:
        tr.abort()
    db.run(lambda tr: tr.install_module("acme_scoped"))
    _assert_kept(db)
    tr = db.new_transaction()
    try:
        bucket = tr.get_mutable(scopes.end_bucket_name(ana.name, "orders", "company", north))
        assert bucket is not None and bucket.count == 2
    finally:
        tr.abort()


def test_a_database_without_a_scope_writes_no_bucket(space):
    db = _database(space, "acme_sales")

    def build(tr):
        s = semantic(tr)
        north = s.create(COMPANY, name="North")
        ana = s.create(CUSTOMER, name="Ana", company=north, credit_limit=Decimal(1000))
        s.create(ORDER, number=1, company=north, customer=ana)
    db.run(build)
    tr = db.new_transaction()
    try:
        assert not [n for n in tr.mutable_names() if n.startswith("~")]
    finally:
        tr.abort()


# -- the cost of a scoped via does not grow with the hidden members of the end -------------------------------------

def _via_tests(space, hidden: int, name: str) -> int:
    db = space.new_database(name)
    db.run(lambda tr: tr.install_module("acme_scoped"))
    found = _load(db)

    def grow(tr):
        s = semantic(tr)
        for i in range(hidden):
            order = s.create(ORDER, number=1000 + i, company=found["south_co"], customer=found["ana"], owner="carla")
            s.relate(LINE, order=order, product=found["pump"], quantity=Decimal(1), price=Decimal(1))
    db.run(grow)
    tested = []
    original = scopes.ScopeView.holds
    with mock.patch.object(scopes.ScopeView, "holds", lambda self, v, st="path": tested.append(1) or
                           original(self, v, st)):
        for tree in ({"from": ["via", ["cell", found["ana"].name], "orders"], "aggregate": ["count"]},
                     {"from": ["via", ["cell", found["pump"].name], "order_lines"], "aggregate": ["count"]},
                     {"from": ["extent", CUSTOMER], "select": ["orders"]}):
            operations.query(db, tree, principal=found["north"])
    return len(tested)


def test_a_scoped_via_tests_as_many_records_whatever_the_hidden_members(space):
    assert _via_tests(space, 3, "small") == _via_tests(space, 30, "large")


def test_red_first_without_the_index_the_records_tested_grow(space, monkeypatch):
    monkeypatch.setattr(scopes.ScopeView, "end_slice",
                        lambda self, holder, end, collection, holder_cell=None: (collection, None))
    assert _via_tests(space, 3, "small") < _via_tests(space, 30, "large")


# -- an end whose members are all in the holder's own slice ---------------------------------------------------------

DESK, CARD = "acme.ends.Desk", "acme.ends.Card"


def _desk_cards(space, extra: int, name: str):
    """The labels of each desk's cards read by a caller bound to desk ``one``, and the records it tested, with
    ``extra`` more cards on desk ``two``."""
    db = space.new_database(name)
    db.run(lambda tr: tr.install_module("acme_scope_ends"))

    def build(tr):
        s = semantic(tr)
        one, two = s.create(DESK, name="one"), s.create(DESK, name="two")
        for i in range(3 + extra):
            s.create(CARD, label=f"c{i}", desk=one if i < 2 else two)
        role = scopes.create_role(s, "cards", [DESK, CARD])
        return {"one": one, "two": two,
                "who": scopes.create_principal(s, "one", kind="agent", roles=[role], bindings={"company": [one]})}
    c = db.run(build)
    out, tested = {}, []
    original = scopes.ScopeView.holds
    with mock.patch.object(scopes.ScopeView, "holds", lambda self, v, st="path": tested.append(1) or
                           original(self, v, st)):
        tr, s = _as(db, c["who"])
        try:
            for desk in ("one", "two"):
                answer = s.query({"from": ["via", ["cell", c[desk].name], "cards"], "select": ["label"]})
                out[desk] = (sorted(row["label"] for row in answer["rows"]), answer["explain"]["scope"])
        finally:
            tr.abort()
    assert not [n for n in db.new_transaction().mutable_names() if n.startswith(scopes.END_PREFIX)]   # no bucket
    return out, len(tested)


def test_an_end_whose_key_is_its_inverse_is_served_whole_or_empty(space):
    """A desk's cards all have that desk as their key (``Desk.cards`` is the inverse of the key on ``company``): a
    caller bound on ``company`` reads the whole end of its own desk and nothing of another, with no bucket and without testing
    the other desk's cards, however many it holds."""
    small, small_tested = _desk_cards(space, 0, "small")
    large, large_tested = _desk_cards(space, 20, "large")
    explain = [{"served_by": "end_index", "end": f"{DESK}.cards", "dimension": "company", "key": "holder", "step": "via"}]
    assert small["one"] == large["one"] == (["c0", "c1"], explain)
    assert small["two"] == large["two"] == ([], explain)
    assert small_tested == large_tested


def test_red_first_without_the_owned_end_the_records_tested_grow(space, monkeypatch):
    monkeypatch.setattr(scopes.ScopeView, "_owned_slice", lambda self, *args: None)
    assert _desk_cards(space, 0, "small")[1] < _desk_cards(space, 20, "large")[1]
