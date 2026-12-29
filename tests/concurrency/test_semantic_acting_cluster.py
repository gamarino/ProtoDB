"""Idempotency keys across two cluster nodes (agent-ready work, step 2, W4; D141).

An agent's client retries a call on another node: two applications of one intent with one idempotency key run at the
same time, one on each node.  Both read the key absent (a barrier inside the read of the key holds each until the
other has read it), so neither knows of the other; the key's cell, named by the principal and the key, is created by
both, and the cluster's commit validation makes the second creation an ordinary conflict.  Its retry reads the key the
first committed and answers the first answer.

Catches: two commits of one call across nodes (the intent applied twice); a retry that does not answer the first
answer; a key cell that does not replicate.  Red first: without the unique key cell (planted with ``monkeypatch``)
both nodes commit.  No sleep decides anything: the threads meet at a barrier, and waits are for conditions only.
"""
import threading

import pytest

from proto_db.agent import operations
from proto_db.semantic import intents as acting
from proto_db.semantic import semantic
from tests.support.cluster_load import await_condition
from tests.support.tiered_cluster import RUN_KW, TieredCluster
from tests.unit.semantic_modules import MAPPING
from tests.unit.test_semantic_acting import load

pytestmark = [pytest.mark.freethreaded, pytest.mark.timeout(240)]


def _touches(tc, node, order):
    tr = tc.db(node).new_transaction()
    try:
        found = tr.get_mutable(order.name)
        return None if found is None else semantic(tr).get(order).touches
    finally:
        tr.abort()


def _cluster(tmp_path):
    tc = TieredCluster(tmp_path, 2, space_kw={"modules_mapping": MAPPING})
    try:
        a, b = tc.ids
        tc.create_database(a)
        tc.db(a).run(lambda tr: tr.install_module("acme_acting"), **RUN_KW)
        world = load(tc.db(a))
        await_condition(lambda: _touches(tc, b, world["orders"][0]) == 0, what="the setup on the second node", tc=tc)
        return tc, world
    except BaseException:
        tc.close()
        raise


def _race(tc, world, key: str) -> list:
    """One application of ``bump`` with ``key`` on each node, started together."""
    barrier = threading.Barrier(len(tc.ids), timeout=30)
    original = acting.read_key
    seen = threading.local()

    def read_key(tr, principal, name):
        found = original(tr, principal, name)
        if not getattr(seen, "waited", False):
            seen.waited = True
            barrier.wait()
        return found
    answers, errors = [], []

    def call(node):
        try:
            answers.append(operations.apply_intent(tc.db(node), world["orders"][0].name, "bump",
                                                   principal=world["agent"], idempotency_key=key))
        except Exception as error:      # noqa: BLE001 -- reported below
            errors.append(error)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(acting, "read_key", read_key)
        threads = [threading.Thread(target=call, args=(node,)) for node in tc.ids]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(120)
    assert errors == []
    return answers


def test_concurrent_retries_on_two_nodes_commit_once(tmp_path):
    tc, world = _cluster(tmp_path)
    try:
        answers = _race(tc, world, "cluster-key")
        assert sorted(answer["replayed"] for answer in answers) == [False, True]
        assert len({answer["version"]["number"] for answer in answers}) == 1
        for node in tc.ids:
            await_condition(lambda node=node: _touches(tc, node, world["orders"][0]) == 1,
                            what=f"one application seen on {node}", tc=tc)
        # Later retries, on either node, answer the first answer.
        for node in tc.ids:
            again = operations.apply_intent(tc.db(node), world["orders"][0].name, "bump", principal=world["agent"],
                                            idempotency_key="cluster-key")
            assert again["replayed"] and again["version"] == answers[0]["version"]
        assert _touches(tc, tc.ids[0], world["orders"][0]) == 1
    finally:
        tc.close()


def test_without_the_unique_key_cell_both_nodes_commit(tmp_path, monkeypatch):
    """Red first: when each application records its key in a cell of its own, nothing makes the two collide."""
    tc, world = _cluster(tmp_path)
    try:
        counter = iter(range(1000))
        monkeypatch.setattr(acting, "key_cell", lambda principal, key: f"{acting.KEY_TYPE}#planted{next(counter)}")
        _race(tc, world, "cluster-planted")
        await_condition(lambda: _touches(tc, tc.ids[0], world["orders"][0]) == 2, what="two applications", tc=tc)
    finally:
        tc.close()
