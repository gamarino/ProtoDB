"""The demonstration answers its ten questions (W7; D125).

Catches: a question of ``examples/demo/questions.py`` whose tool calls no longer give its expected answer, in
process or over the Streamable HTTP transport, as its caller (the anonymous principal, or an analyst's key); a build
that is not deterministic (two builds answering a question differently); a question page,
``docs/demo/questions.md``, that drifted from the questions run here (a question missing, or an expected answer it
does not state); a question whose honest answer is "not answerable for this caller" answered from another slice.
"""
from __future__ import annotations

import asyncio
import json
import os

import pytest

from proto_db import FileStorage, ObjectSpace
from proto_db.agent import mcp_server
from tests.support import demo_server
from tests.support.demo_server import Client, build_demo, questions

pytestmark = [pytest.mark.timeout(300)]

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PAGE = os.path.join(REPO, "docs", "demo", "questions.md")


@pytest.fixture(scope="module")
def demo(tmp_path_factory):
    out = str(tmp_path_factory.mktemp("demo"))
    facts = demo_server.build(out)
    return out, facts


def _keys(facts) -> dict:
    return {"anonymous": None, "north": facts["keys"]["north-analyst"], "south": facts["keys"]["south-analyst"]}


def _in_process(out: str, facts: dict) -> dict:
    """Every question's answer, asked through the server's tools in process."""
    space = ObjectSpace(FileStorage(os.path.join(out, "space"), read_only=True), modules_mapping=build_demo.MAPPING)
    try:
        db = space.open_database(build_demo.DATABASE)
        server = mcp_server.build_server(db, presented=True, read_only=True,
                                         anonymous=mcp_server.find_principal(db, build_demo.ANONYMOUS),
                                         budget_records=10_000, budget_seconds=10)
        keys = _keys(facts)
        answers = {}
        for question in questions.QUESTIONS:
            def call(tool, **arguments):
                with mcp_server.presenting(keys[question.caller]):
                    result = asyncio.run(server.call_tool(tool, arguments))
                content = result[0] if isinstance(result, tuple) else result
                return json.loads(content[0].text)
            answers[question.id] = question.ask(call, facts)
        return answers
    finally:
        space.close()


def test_there_are_ten_questions_with_distinct_ids():
    assert len(questions.QUESTIONS) == 10
    assert len({q.id for q in questions.QUESTIONS}) == 10
    assert {q.caller for q in questions.QUESTIONS} == {"anonymous", "north", "south"}


def test_the_ten_questions_in_process(demo):
    out, facts = demo
    answers = _in_process(out, facts)
    assert answers == {q.id: q.expected for q in questions.QUESTIONS}


def test_the_ten_questions_over_http(demo):
    out, facts = demo
    keys = _keys(facts)
    with demo_server.running(os.path.join(out, "space")) as url:
        answers = {}
        for question in questions.QUESTIONS:
            with Client(url, keys[question.caller]) as client:
                answers[question.id] = question.ask(client.call, facts)
    assert answers == {q.id: q.expected for q in questions.QUESTIONS}


def test_the_not_answerable_question_is_answerable_in_the_other_slice(demo):
    """q09's empty slice is the scope, not missing data: South's analyst reads South's figure (q10)."""
    out, facts = demo
    by_id = {q.id: q for q in questions.QUESTIONS}
    assert by_id["q09"].caller == "anonymous" and by_id["q10"].caller == "south"
    assert by_id["q09"].expected["answer"] == "not answerable for this caller"
    assert by_id["q10"].expected not in (None, "0", "0.00")


def test_two_builds_answer_the_same(demo, tmp_path):
    out, facts = demo
    other = demo_server.build(str(tmp_path / "again"))
    assert {key: value for key, value in other.items() if key != "keys"} == \
        {key: value for key, value in facts.items() if key != "keys"}
    assert other["keys"] != facts["keys"]                  # keys are random; no answer depends on them
    assert _in_process(str(tmp_path / "again"), other) == _in_process(out, facts)


def test_the_question_page_states_every_question_and_its_answer(demo):
    _, facts = demo
    with open(PAGE, encoding="utf-8") as f:
        page = f.read()
    for question in questions.QUESTIONS:
        assert f"**{question.id}**" in page, question.id
        for shown in _shown(question.expected):
            assert shown in page, (question.id, shown)
    assert f"version {facts['before_correction']}" in page


def _shown(expected) -> list:
    """The values of an expected answer the page must state."""
    if isinstance(expected, str):
        return [expected]
    if isinstance(expected, (list, tuple)):
        return [shown for item in expected for shown in _shown(item)]
    if isinstance(expected, dict):
        return [shown for value in expected.values() for shown in _shown(value)]
    return [str(expected)]
