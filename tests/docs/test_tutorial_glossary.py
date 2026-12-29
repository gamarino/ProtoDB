"""The complete tutorial teaches its vocabulary in order (docs/tutorial/glossary.md).

After protoBaseST's ``tests/docs/model_glossary_order.sh``. The glossary holds one table whose header is
``| Term | Plain definition | Taught in | Nearest SQL or ORM idea |``. Rules:

1. The table parses: four cells a row, ``Taught in`` is a chapter number from 1 to 10, the last column is not empty,
   rows are sorted case-insensitively by term, and no term is listed twice.
2. A chapter ``docs/tutorial/NN-*.md`` (NN from 01 to 10) does not use, in its prose, a term taught by a later
   chapter. Prose is the text outside fenced blocks, inline code spans and HTML comments, without the targets of
   links. A match is case-insensitive and whole-word, of the term or of a variant listed after `` / `` in its cell,
   with the plural forms (-s, -es, -ies); a term of several words matches across a line break.
3. A term is used in the prose of the chapter that teaches it.

Escape, for the ordinary English word that happens to be a term: ``<!-- glossary-ok: term[, term...] -->`` exempts
those terms in the paragraph that holds the comment (a paragraph ends at a blank line). Never use it to name a
concept before its chapter: say the idea in plain words and name the chapter instead. A name in an escape that is
not a term of the glossary is an error.

Chapter 0 (the ideas), chapter 11 (where to go next), the README and the comparison pages are not checked: they map
what is to come. Run this file directly to list every finding at once::

    python tests/docs/test_tutorial_glossary.py
"""
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TUTORIAL = os.path.join(REPO, "docs", "tutorial")
GLOSSARY = os.path.join(TUTORIAL, "glossary.md")
HEADER = ["Term", "Plain definition", "Taught in", "Nearest SQL or ORM idea"]
CHAPTER = re.compile(r"^(\d\d)[a-z]?-[a-z0-9-]+\.md$")
ESCAPE = re.compile(r"<!--\s*glossary-ok:\s*(.*?)\s*-->", re.DOTALL)


def _cells(line: str) -> list:
    return [cell.strip() for cell in re.split(r"(?<!\\)\|", line.strip().strip("|"))]


def glossary() -> tuple:
    """``(rows, problems)``: each row is ``(term, variants, chapter)``."""
    with open(GLOSSARY, encoding="utf-8") as f:
        lines = f.read().splitlines()
    problems, rows = [], []
    start = next((i for i, line in enumerate(lines) if line.strip().startswith("|") and _cells(line) == HEADER), None)
    if start is None:
        return [], [f"glossary.md: no table with the header {HEADER}"]
    for number, line in enumerate(lines[start + 2:], start + 3):
        if not line.strip().startswith("|"):
            break
        cells = _cells(line)
        if len(cells) != 4:
            problems.append(f"glossary.md:{number}: {len(cells)} cells, not 4")
            continue
        term, definition, taught, nearest = cells
        if not re.fullmatch(r"(10|[1-9])", taught):
            problems.append(f"glossary.md:{number}: 'Taught in' is {taught!r}, not a chapter from 1 to 10")
            continue
        if not definition or not nearest:
            problems.append(f"glossary.md:{number}: an empty cell")
        variants = [v.strip() for v in term.split(" / ") if v.strip()]
        rows.append((variants[0], variants, int(taught)))
    names = [row[0].lower() for row in rows]
    if names != sorted(names):
        problems.append("glossary.md: the terms are not in alphabetical order")
    if len(set(names)) != len(names):
        problems.append("glossary.md: a term is listed twice")
    return rows, problems


def _pattern(variant: str) -> re.Pattern:
    words = [re.escape(word) for word in variant.split()]
    words[-1] = words[-1] + r"(?:s|es|ies)?" if not variant.endswith("y") else \
        re.escape(variant.split()[-1][:-1]) + r"(?:y|ies)"
    return re.compile(r"(?<![\w-])" + r"\s+".join(words) + r"(?![\w-])", re.IGNORECASE)


def paragraphs(text: str) -> list:
    """The prose paragraphs of a Markdown text as ``(first_line, prose, escaped_terms)``."""
    lines, kept, fenced = text.splitlines(), [], None
    for line in lines:
        match = re.match(r"^\s*(?:>\s*)?(`{3,}|~{3,})", line)
        if fenced:
            if match and match.group(1)[0] == fenced[0] and len(match.group(1)) >= len(fenced):
                fenced = None
            kept.append("")
            continue
        if match:
            fenced = match.group(1)
            kept.append("")
            continue
        kept.append(line)
    out, block, first = [], [], None
    for number, line in enumerate(kept + [""], 1):
        if line.strip():
            if first is None:
                first = number
            block.append(line)
            continue
        if block:
            raw = "\n".join(block)
            escaped = {name.strip().lower() for found in ESCAPE.findall(raw) for name in found.split(",") if name.strip()}
            prose = re.sub(r"<!--.*?-->", " ", raw, flags=re.DOTALL)
            prose = re.sub(r"(`+)(?:(?!\1).)+?\1", " ", prose, flags=re.DOTALL)
            prose = re.sub(r"\]\([^)]*\)", "]", prose)
            out.append((first, prose, escaped))
        block, first = [], None
    return out


def chapters() -> list:
    """The checked chapters as ``(number, file name)``, in order."""
    found = []
    for name in sorted(os.listdir(TUTORIAL)):
        match = CHAPTER.match(name)
        if match and 1 <= int(match.group(1)) <= 10:
            found.append((int(match.group(1)), name))
    return found


def findings() -> list:
    rows, problems = glossary()
    known = {variant.lower() for _, variants, _ in rows for variant in variants}
    patterns = [(term, [_pattern(v) for v in variants], taught) for term, variants, taught in rows]
    used = {term: False for term, _, _ in rows}
    numbers = {number for number, _ in chapters()}
    for term, _, taught in rows:
        if taught not in numbers:
            problems.append(f"glossary.md: {term!r} is taught in chapter {taught}, which does not exist")
    for number, name in chapters():
        with open(os.path.join(TUTORIAL, name), encoding="utf-8") as f:
            text = f.read()
        for line, prose, escaped in paragraphs(text):
            for unknown in sorted(escaped - known):
                problems.append(f"{name}:{line}: the escape names {unknown!r}, which is not a term of the glossary")
            for term, compiled, taught in patterns:
                if not any(p.search(prose) for p in compiled):
                    continue
                if taught == number:
                    used[term] = True
                elif taught > number and term.lower() not in escaped:
                    problems.append(f"{name}:{line}: uses {term!r}, which chapter {taught} teaches")
    for term, _, taught in rows:
        if not used[term] and taught in numbers:
            problems.append(f"glossary.md: {term!r} is never used in the prose of chapter {taught}, which teaches it")
    return problems


def test_the_glossary_parses_and_the_chapters_teach_in_order():
    problems = findings()
    assert not problems, "\n".join(problems)


def test_the_guard_sees_a_term_used_early(tmp_path):
    """A forward use is found, an escape exempts its paragraph only, and code is not prose."""
    sample = ("A pager is mentioned.\n\nAnother `pager` in code.\n\n<!-- glossary-ok: pager -->\nA pager, escaped.\n\n"
              "```python\npager = 1\n```\n")
    found = [(line, "pager" in prose.lower(), escaped) for line, prose, escaped in paragraphs(sample)]
    assert found[0] == (1, True, set())
    assert found[1][1] is False
    assert found[2][1:] == (True, {"pager"})
    assert _pattern("nearest neighbour").search("the nearest\nneighbours of it")
    assert _pattern("entity").search("two entities") and not _pattern("entity").search("identity")


if __name__ == "__main__":
    result = findings()
    print("\n".join(result) if result else "no findings")
    sys.exit(1 if result else 0)
