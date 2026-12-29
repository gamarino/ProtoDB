"""Every chapter of the complete and the queries tutorials has the parts a newcomer relies on.

The shape is the one of docs/superpowers/specs/2026-12-29-tutorial-immersion-design.md, section 5.1, after
protoBaseST's model track: a chapter starts from a problem, works three examples (simple, realistic, at an edge),
asks the database, shows the copy that drifts, ends with exercises and with what it does not do. A reader learns
where to look, and a chapter that lost a part fails here. The headings must appear in this order; a chapter may have
other sections between them.

Catches: a chapter added or rewritten without its problem, its exercises or its limits.
"""
import os
import re

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
COMPLETE = os.path.join(REPO, "docs", "tutorial")
QUERIES = os.path.join(COMPLETE, "queries")
CHAPTER = re.compile(r"^(\d\d)[a-z]?-[a-z0-9-]+\.md$")

#: The headings of a chapter of the complete tutorial, in order, as prefixes of the heading line.
COMPLETE_PARTS = ("## The problem", "## Examples", "### 1. Simple: ", "### 2. Realistic: ", "### 3. At an edge: ",
                  "## Ask the database", "## The copy that drifts", "## Exercises", "## What this does not do",
                  "## What to take away")
#: The headings every chapter of the queries tutorial has, in order.
QUERIES_PARTS = ("## The problem", "## Exercises", "## What this does not do")


def headings(path: str) -> list:
    """The heading lines of a Markdown file, outside fenced blocks."""
    found, fenced = [], False
    with open(path, encoding="utf-8") as f:
        for line in f.read().splitlines():
            if line.startswith("```"):
                fenced = not fenced
            elif not fenced and line.startswith("#"):
                found.append(line.rstrip())
    return found


def missing(path: str, parts: tuple) -> list:
    """The parts not found in order (an empty list when the chapter has them all)."""
    lines, at, lost = headings(path), 0, []
    for part in parts:
        index = next((i for i in range(at, len(lines)) if lines[i] == part or lines[i].startswith(part)), None)
        if index is None:
            lost.append(part)
        else:
            at = index + 1
    return lost


def _chapters(directory: str, low: int, high: int) -> list:
    return sorted(n for n in os.listdir(directory)
                  if CHAPTER.match(n) and low <= int(CHAPTER.match(n).group(1)) <= high)


@pytest.mark.parametrize("name", _chapters(COMPLETE, 1, 10))
def test_a_complete_tutorial_chapter_has_every_part(name):
    assert missing(os.path.join(COMPLETE, name), COMPLETE_PARTS) == []


@pytest.mark.parametrize("name", _chapters(QUERIES, 1, 99))
def test_a_queries_chapter_has_its_problem_exercises_and_limits(name):
    assert missing(os.path.join(QUERIES, name), QUERIES_PARTS) == []


def test_the_parts_are_found_in_order_only():
    assert COMPLETE_PARTS[2].startswith("### 1.")
    assert missing(os.path.join(COMPLETE, "README.md"), ("## The problem",)) == ["## The problem"]
