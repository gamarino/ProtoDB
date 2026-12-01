"""The enforcement of a declared value type over stored data, against concurrent writes (Task 22e, part C; spec
sections 4.5 and 6.4; D73, D77, D84; P5).

Catches: a write of a value of another kind that slips in around a promotion or an install that enforces the value
type. Either it commits first, and the promotion or the install, whose audit read the cell names and every cell of the
type family through its transaction, conflicts and its retry is refused naming the violator; or the promotion commits
first, and the write, which holds ``__semanticCatalog`` as a ROOT precondition (R37), conflicts and its retry is refused
by the enforced value type. No sleep decides anything (R82).
"""
from __future__ import annotations

import threading

import pytest

from proto_db.errors import ProtoConflictError, ProtoConstraintError, ProtoValidationError
from proto_db.semantic import semantic
from tests.support.semantic_statements import ann
from tests.unit.test_semantic_value_types import (NUMBER, ORDER, base, field, old, order, promote_number,  # noqa
                                                  space)

pytestmark = [pytest.mark.freethreaded, pytest.mark.timeout(240)]


def stored_numbers(db) -> list:
    """The ``number`` each order of the current version stores, read directly."""
    tr = db.new_transaction()
    try:
        return [tr.get_mutable(name)._own_probe("number") for name in tr.mutable_names()
                if name.startswith(ORDER + "#")]
    finally:
        tr.abort()


def test_a_write_of_another_kind_committed_first_conflicts_the_promotion(old):
    cells = base(old)
    order(old, cells, 1)
    promoting = old.new_transaction(attribution=ann)
    promote_number(promoting)
    order(old, cells, "two")                    # described still: accepted, and it commits first
    with pytest.raises(ProtoConflictError):
        promoting.commit()
    with pytest.raises(ProtoValidationError, match="1 violator"):
        old.run(promote_number, attribution=ann)
    assert field(old, ORDER, "number")["value_type_enforced"] is False


def test_a_write_that_read_the_old_catalog_conflicts_after_the_promotion(old):
    cells = base(old)
    order(old, cells, 1)
    writing = old.new_transaction()
    semantic(writing).create(ORDER, number="two", company=cells["company"], customer=cells["customer"])
    old.run(promote_number, attribution=ann)
    with pytest.raises(ProtoConflictError):
        writing.commit()
    with pytest.raises(ProtoConstraintError, match=f"{NUMBER}.value_type"):
        order(old, cells, "two")
    assert stored_numbers(old) == [1]


def test_a_write_of_another_kind_committed_first_conflicts_the_install(old):
    cells = base(old)
    order(old, cells, 1)
    installing = old.new_transaction()
    installing.install_module("acme_typed")
    order(old, cells, "two")
    with pytest.raises(ProtoConflictError):
        installing.commit()
    with pytest.raises(ProtoValidationError, match="1 stored entity"):
        old.run(lambda tr: tr.install_module("acme_typed"))


@pytest.mark.parametrize("writers", [2, 8])
def test_no_value_of_another_kind_survives_a_promotion_under_any_schedule(old, writers):
    """Writers store numbers of both kinds while one transaction promotes the value type: whatever the schedule, when
    the promotion commits, every stored number is an int."""
    cells = base(old)
    start = threading.Barrier(writers + 1)
    errors: list = []
    promoted = []

    def write(i):
        try:
            start.wait()
            order(old, cells, i if i % 2 else f"n{i}")
        except (ProtoConstraintError, ProtoConflictError):
            pass                                # refused once the value type is enforced, or lost a race
        except BaseException as error:          # noqa: BLE001 - reported below
            errors.append(error)

    def promote():
        try:
            start.wait()
            old.run(promote_number, attribution=ann)
            promoted.append(True)
        except ProtoValidationError:
            pass                                # a value of another kind was stored first: the audit refuses
        except BaseException as error:          # noqa: BLE001 - reported below
            errors.append(error)

    threads = [threading.Thread(target=write, args=(i,)) for i in range(writers)]
    threads.append(threading.Thread(target=promote))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    numbers = stored_numbers(old)
    if promoted:
        assert field(old, ORDER, "number")["value_type_enforced"] is True
        assert all(type(number) is int for number in numbers)
    else:                                       # never vacuous: the only refusal is a value of another kind stored
        assert field(old, ORDER, "number")["value_type_enforced"] is False
        assert any(type(number) is not int for number in numbers)


def test_a_promotion_that_wins_the_race_refuses_every_later_value_of_another_kind(old):
    """The schedule where the promotion commits before any write of another kind: deterministic, so the property
    above is exercised on its promoted branch every run."""
    cells = base(old)
    order(old, cells, 1)
    old.run(promote_number, attribution=ann)
    start = threading.Barrier(4)
    outcomes: list = []

    def write(i):
        start.wait()
        try:
            order(old, cells, f"n{i}")
            outcomes.append("stored")
        except ProtoConstraintError:
            outcomes.append("refused")

    threads = [threading.Thread(target=write, args=(i,)) for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert outcomes == ["refused"] * 4 and stored_numbers(old) == [1]
