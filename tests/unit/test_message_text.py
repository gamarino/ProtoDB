"""Message text carries no decision-log or spec codes (Task 22f, ruling 3).

Catches: a refusal that tells a user or an agent "(D84)" or "(spec section 11, R283)", which names an internal
document instead of saying what is wrong.  Comments and docstrings keep the codes.
"""
import ast
import pathlib
import re

import proto_db
from proto_db.agent import mcp_server


def test_no_user_facing_message_in_proto_db_cites_a_decision_or_spec_code():
    """Every string literal under proto_db/ that is not documentation (a docstring or a bare string) is message text a
    user or an agent may read: none names a decision-log entry (D84), a ruling (R260), a review item, a task or a spec
    section; comments and docstrings keep them.  The experiment baseline's query help keeps its text unchanged, and
    a reference to the public storage format spec by section name is a reference, not a code."""
    code = re.compile(r"\b[DRE]\d{1,3}[a-z]?\b|\bspec section\b|\bTask \d|\bMVP\b|\bspec Q\d|\bruling\b|\breview I\d")
    baseline = {mcp_server._BASELINE_QUERY_HELP}
    found = []
    for path in sorted(pathlib.Path(proto_db.__file__).parent.rglob("*.py")):
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        documentation = {id(node.value) for node in ast.walk(tree) if isinstance(node, ast.Expr)
                         and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)}
        parts = {id(value) for node in ast.walk(tree) if isinstance(node, ast.JoinedStr) for value in node.values}
        for node in ast.walk(tree):
            if isinstance(node, ast.JoinedStr):
                text = "".join(v.value if isinstance(v, ast.Constant) else "{}" for v in node.values)
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in documentation \
                    and id(node) not in parts:
                text = node.value
            else:
                continue
            if code.search(text) and text not in baseline and not any(text in b for b in baseline):
                found.append(f"{path.name}:{node.lineno}: {text[:100]}")
    assert found == []
