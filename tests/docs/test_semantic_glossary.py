"""The semantic model tutorial teaches its vocabulary in order (docs/tutorial/semantic-model/glossary.md).

The same guard as ``test_tutorial_glossary.py`` (after protoBaseST's ``tests/docs/model_glossary_order.sh``), for
the semantic tutorial's glossary, whose format is a heading per term. An entry is::

    ### term[, variant...][ (a qualifier)]
    The definition ... Taught in [N](NN-slug.md) ...

The heading names the term and its variants, separated by commas; a parenthesised qualifier is not matched. The
first link after ``Taught in`` names the chapter that teaches the term. Rules:

1. The glossary parses: every entry has a ``Taught in`` link to a chapter of the tutorial, the entries are sorted
   case-insensitively by term, and no term is listed twice.
2. A chapter ``NN[a]-*.md`` does not use, in its prose, a term taught by a later chapter, in the order of the file
   names (``01``, ``01a``, ``02``, ``02a`` ...). Prose, matches and the escape
   ``<!-- glossary-ok: term[, term...] -->`` are those of ``test_tutorial_glossary.py``: the escape is for the
   ordinary English word that happens to be a term, never to name a concept before its chapter. The text of a link
   to a chapter (``[2. Entities and relations](02-entities-and-relations.md)``) names the chapter and is not prose.
3. A term is used in the chapter that teaches it, in its prose or in an inline code span (many terms are names of
   the API, which the chapters write as code).

Chapter 0 (why a model) and the README are not checked: they map what is to come. Run this file directly to list
every finding at once::

    python tests/docs/test_semantic_glossary.py
"""
import os
import re
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from tests.docs.test_tutorial_glossary import _pattern, paragraphs  # noqa: E402

TUTORIAL = os.path.join(REPO, "docs", "tutorial", "semantic-model")
GLOSSARY = os.path.join(TUTORIAL, "glossary.md")
CHAPTER = re.compile(r"^(\d\d[a-z]?)-[a-z0-9-]+\.md$")
TAUGHT = re.compile(r"Taught\s+in\s+\[[^\]]*\]\(([^)#]+)(?:#[^)]*)?\)")
UNCHECKED = {"00-why-a-model.md"}
#: A link to a chapter (``[2. Entities and relations](02-entities-and-relations.md)``): its text names the chapter,
#: it does not use the terms in it.  Its text may wrap, but never spans a blank line (a link stays in its paragraph:
#: a ``[`` in a code block followed, paragraphs later, by a link would otherwise swallow the prose between them).
CHAPTER_LINK = re.compile(r"\[(?:[^\]\n]|\n(?![ \t]*\n))*\]\((?:\.\./)?(?:semantic-model/)?\d\d[a-z]?-[a-z0-9-]+\.md(?:#[^)]*)?\)")


def chapters() -> list:
    """The chapter files of the tutorial, in reading order (the order of their names)."""
    return sorted(name for name in os.listdir(TUTORIAL) if CHAPTER.match(name))


def glossary() -> tuple:
    """``(rows, problems)``: each row is ``(term, variants, chapter file)``."""
    with open(GLOSSARY, encoding="utf-8") as f:
        text = f.read()
    known = set(chapters())
    rows, problems = [], []
    for entry in re.split(r"^### ", text, flags=re.MULTILINE)[1:]:
        heading, _, body = entry.partition("\n")
        body = re.split(r"^#{1,3} ", body, flags=re.MULTILINE)[0]
        found = TAUGHT.search(body)
        if found is None:
            problems.append(f"glossary.md: {heading!r} has no 'Taught in' link to a chapter")
            continue
        if found.group(1) not in known:
            problems.append(f"glossary.md: {heading!r} is taught in {found.group(1)!r}, which is not a chapter")
            continue
        name = re.sub(r"\s*\([^)]*\)", "", heading).strip()
        variants = [v.strip() for v in name.split(",") if v.strip()]
        rows.append((variants[0], variants, found.group(1)))
    names = [row[0].lower() for row in rows]
    if names != sorted(names):
        problems.append("glossary.md: the terms are not in alphabetical order")
    if len(set(names)) != len(names):
        problems.append("glossary.md: a term is listed twice")
    return rows, problems


def _code(text: str) -> str:
    """The inline code spans of ``text`` outside fenced blocks, joined by spaces."""
    text = re.sub(r"^\s*(`{3,}|~{3,}).*?^\s*\1\s*$", " ", text, flags=re.MULTILINE | re.DOTALL)
    return " ".join(span for _, span in re.findall(r"(`+)((?:(?!\1).)+?)\1", text, flags=re.DOTALL))


def findings() -> list:
    rows, problems = glossary()
    files = chapters()
    rank = {name: position for position, name in enumerate(files)}
    known = {variant.lower() for _, variants, _ in rows for variant in variants}
    patterns = [(term, [_pattern(v) for v in variants], rank[taught]) for term, variants, taught in rows]
    used = {term: False for term, _, _ in rows}
    for position, name in enumerate(files):
        with open(os.path.join(TUTORIAL, name), encoding="utf-8") as f:
            text = f.read()
        code = _code(text)
        text = CHAPTER_LINK.sub(lambda link: "[a chapter]" + "\n" * link.group(0).count("\n"), text)
        for term, compiled, taught in patterns:
            if taught == position and any(p.search(code) for p in compiled):
                used[term] = True
        for line, prose, escaped in paragraphs(text):
            for unknown in sorted(escaped - known):
                problems.append(f"{name}:{line}: the escape names {unknown!r}, which is not a term of the glossary")
            for term, compiled, taught in patterns:
                if not any(p.search(prose) for p in compiled):
                    continue
                if taught == position:
                    used[term] = True
                elif taught > position and name not in UNCHECKED and term.lower() not in escaped:
                    problems.append(f"{name}:{line}: uses {term!r}, which {files[taught]} teaches")
    for term, _, taught in rows:
        if not used[term]:
            problems.append(f"glossary.md: {term!r} is never used in {taught}, which teaches it")
    return problems


def test_the_glossary_parses_and_the_chapters_teach_in_order():
    problems = findings()
    assert not problems, "\n".join(problems)


def test_the_guard_reads_the_heading_format():
    """An entry's variants and qualifier, and its first chapter link, are read as the guard documents."""
    entry = "### link, unlink (of ends)\nThe act ... Taught in [2](02-entities-and-relations.md); more in [5](x.md).\n"
    heading, _, body = entry[4:].partition("\n")
    assert TAUGHT.search(body).group(1) == "02-entities-and-relations.md"
    assert [v.strip() for v in re.sub(r"\s*\([^)]*\)", "", heading).split(",")] == ["link", "unlink"]
    assert _code("a `describe` call\n```python\nx = `no`\n```\n") == "describe"
    spanning = "x = [1,\n```\n\nThe agent surface, in [2. Entities](02-entities-and-relations.md)."
    assert [m.group(0) for m in CHAPTER_LINK.finditer(spanning)] == ["[2. Entities](02-entities-and-relations.md)"]
    assert CHAPTER_LINK.fullmatch("[2. Entities and\nrelations](02-entities-and-relations.md)")


if __name__ == "__main__":
    result = findings()
    print("\n".join(result) if result else "no findings")
    sys.exit(1 if result else 0)
