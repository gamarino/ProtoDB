"""The MCP server of the agent interface (spec section 11; Task 7; ruling R266).

:func:`serve` exposes the operations of :mod:`proto_db.agent.operations` (the four reads, ``verified_queries``, ``propose`` and ``history``) as MCP tools of
the same names, over stdio, on one database of a :class:`~proto_db.storage.file.FileStorage` space.  Each tool
answers the operation's JSON as text; an error answers the tool error with the operation's message and, in a second
text block, the refusal as data, ``{"code", "rule", "field", "message", "hint", "entity", "values", "retry"}`` (D113;
the experiment's baseline answers the message only).  With
``checked=True`` the server also serves ``check_query`` and ``query`` diagnoses before it runs (mode C of the agent
experiment; the catalog mode only).  With ``raw=True`` every tool runs in raw mode (the agent experiment's control group: the stored structure only); the
server's name, instructions and tool descriptions are the same in every mode.

A live server follows the database (Task 22h): each call reads the newest version and composes its catalog, so a
module another process installs is described at once; when a call meets a module list the server's space is not
bound to, or one whose code it could not import before, the server rebuilds its registry
(``ObjectSpace.reload_registry``) and calls again, so proposing keeps working without a restart once the module's
code is where the server imports from.  Without that code, every tool answers that the server's operator must make
it importable (:func:`_following`).

The MCP SDK is the optional extra ``agent`` (``pip install proto_db[agent]``); it is imported when the
server is built, never when :mod:`proto_db.agent` is imported.

The operator's log (``logging.getLogger("proto_db.agent")``) keeps the original messages the agent is not
told, which may hold stored data.  :func:`serve` never lets it reach the server's stderr, which the MCP client
(the agent's host) collects: the logger does not propagate to the root logger (whose handlers FastMCP sets
up on stderr), and it writes to the file ``log`` names, or nowhere when ``log`` is ``None``.  When
:func:`serve` returns, the logger is as it found it.
"""
from __future__ import annotations

import collections
import contextlib
import contextvars
import functools
import json
import logging
import threading
import time
from collections.abc import Mapping

from ..errors import ProtoDBError, ProtoNotSupportedError, ProtoUserError, ProtoValidationError
from ..refusals import REFUSAL_ATTRIBUTE, refused
from ..semantic.budget import check_limits, evaluation_budget
from ..semantic.scopes import authenticate
from . import operations

__all__ = ["serve", "build_server", "presenting", "RateLimit", "find_principal"]

_LOG = logging.getLogger("proto_db.agent")

#: How many times one call rebuilds the registry for a module list another process installed before giving up (each
#: rebuild follows a newer install; more than this in one call is a pathological install storm).
_FOLLOW_ATTEMPTS = 3

_INSTRUCTIONS = (
    "A proto_db database that describes itself.  Start with list_entities and describe to learn its entities, "
    "their attributes and roles, what each means and which module defined it.  check_answerable says whether "
    "the catalog names every term of a question, and grounds a word that is a value an attribute declares; a word "
    "it neither matches nor grounds is not a term of the model: settle it from what describe states (a meaning), or "
    "do not answer that part and say so (suggestions are only suggestions, never matches).  query runs a query tree "
    "on one version and answers its rows, explain(), the version read, the catalog terms used and its trust "
    "(verified, checked or unchecked: say which); personal and secret attributes are never "
    "returned; it refuses, rather than answering as empty, a comparison between values of different kinds and "
    "a root or a cell that does not exist in the version read.  Agents write only proposals: propose states a "
    "statement for a person to accept (an agent never accepts); verified_queries lists the questions a person "
    "verified, which query runs by reference.  history says who proposed and who accepted each statement about an "
    "element, and why; describe takes as_of to read the model as an earlier version declared it.")

#: :data:`_INSTRUCTIONS` of a read-only server (no ``propose``): the sentence about proposals says it cannot write.
_READ_ONLY_INSTRUCTIONS = _INSTRUCTIONS.replace(
    "Agents write only proposals: propose states a statement for a person to accept (an agent never accepts); ",
    "This server is read-only: nothing you do changes the database; ")
assert _READ_ONLY_INSTRUCTIONS != _INSTRUCTIONS

#: :data:`_INSTRUCTIONS` of a server that reads as a principal and writes (W4, D139): it also offers apply_intent.
_ACTING_INSTRUCTIONS = _INSTRUCTIONS + (
    "  You also change business data, only through intents: intents lists, for an entity you read, the intents your "
    "roles open and whether each applies now (and why not), and apply_intent applies one, or records a request a "
    "person decides for an intent declared propose.  Try one first with dry_run true, and give an idempotency_key when "
    "you may retry.")

#: The instructions of the 2026-11-18 interface, which the experiment's baseline serves (spec section 9).
_BASELINE_INSTRUCTIONS = (
    "A proto_db database that describes itself.  Start with list_entities and describe to learn its entities, "
    "their attributes and roles, what each means and which module defined it.  check_answerable says whether "
    "the catalog names every term of a question; a term it does not match cannot be answered from this "
    "database (suggestions are only suggestions).  query runs a query tree on one version and answers its "
    "rows, explain(), the version read and the catalog terms used; personal and secret attributes are never "
    "returned; it refuses, rather than answering as empty, a comparison between values of different kinds and "
    "a root or a cell that does not exist in the version read.  Agents never write.")

#: The description of the query tool of the interface the experiment's baseline serves (spec section 9): the
#: value kinds of D83 are not in it, so the baseline's text stays as it was before them.
_BASELINE_QUERY_HELP = (
    "Run a query tree (spec section 11): {\"from\": [\"via\", [\"cell\", <cell name>], <role>, ...] or "
    "[\"root\", <name>], \"of_type\": <type name>? (subtypes included), \"where\": <expression>?, "
    "\"select\": [<attribute path>, ...]?, \"aggregate\": [\"count\"] | [\"sum\" | \"min\" | \"max\" | \"avg\", <expression>]?, "
    "\"group_by\": [<expression>, ...]? (needs an aggregate; one row {\"group\": [...], <op>: value} per group), "
    "\"order_by\": [[<expression>, \"asc\" | \"desc\"], ...]? (over groups: a group expression or \"aggregate\"), "
    "\"limit\": <int >= 1>? (the first rows after the order; a missing value sorts last, and a group of missing values has the group value null), "
    "\"as_of\": <the 'ref' of a version an earlier answer gave>?}.  Expressions are lists: [\"attr\", step, ...], "
    "[\"const\", value], [\"==\" | \"!=\" | \"<\" | \"<=\" | \">\" | \">=\", a, b], [\"+\" | \"-\" | \"*\" | \"/\", a, b], [\"in\", a, [\"const\", [...]]], [\"is_missing\", a], "
    "[\"and\", ...], [\"or\", ...], [\"not\", a].  A constant that JSON cannot spell is a one-key object: "
    "{\"decimal\": \"10.50\"}, {\"date\": \"2026-06-01\"}, {\"datetime\": ...}, {\"time\": ...}, {\"cell\": name}.  "
    "A comparison between values of different kinds (a date with a text: spell a date as {\"date\": ...}) and a "
    "[\"root\", name] or [\"cell\", name] that does not exist in the version read are refused, never answered "
    "as false or empty.  "
    "Answers decimals as strings and dates in ISO 8601.  'terms' lists the catalog elements the query used, each "
    "with its own 'sensitivity' (public, internal, personal or secret); one whose values were kept from you adds "
    "\"withheld\": true and 'withheld_because': {\"reads\": {type_name, name, sensitivity}} or "
    "{\"python_only\": true}.")

#: The description of the query tool: the baseline's, with the type extents (Task 22e) and the value kinds of D83,
#: and without the spec reference the baseline keeps (a code in a message, Task 22f).
_QUERY_HELP = _BASELINE_QUERY_HELP.replace(
    "Run a query tree (spec section 11): ", "Run a query tree: ").replace(
    "[\"root\", <name>], \"of_type\"",
    "[\"root\", <name>] or [\"extent\", <type name>] (every current entity of the type and its subtypes, in cell "
    "name order: \"all the orders\"), \"of_type\"").replace(
    "\"as_of\": <the 'ref' of a version an earlier answer gave>?}.  ",
    "\"as_of\": <the 'ref' of a version an earlier answer gave>?, \"since\": <the version a series started at: "
    "its 'ref', or a version number from history>?, \"valid_at\": <an instant in ISO 8601, \"2026-06-01\" or "
    "\"2026-06-01T10:00:00\", of the kind of the periods the query reads: read the world as it was then>?}.  ").replace(
    "[\"and\", ...], [\"or\", ...], [\"not\", a].  ",
    "[\"is_unknown\", a], [\"has_no_value\", a], [\"and\", ...], [\"or\", ...], [\"not\", a].  "
    "A field that opts in may hold {\"unknown\": true} (exists, not known) or {\"no_value\": true} (known not to "
    "exist): every comparison with either is false, and an aggregate skips both and reports the unknown ones it "
    "skipped as a caveat {\"kind\": \"skipped_unknown\", \"skipped\": n, \"path\"}.  ") + (
    "  A rule caveat {\"kind\": \"rule\", \"rule\", \"level\", \"report\", \"paths\"} names a rule over what "
    "the query reads: 'report' is its latest audit (null: never audited), and 'write_report', when present, the "
    "latest write that found it violated since that audit.  A comparison with a value outside a field's enforced "
    "values that the filter requires ('==', or an 'in' listing only such values, as the 'where' or one of its "
    "'and' conjuncts) can never match and is refused before anything is read; any other comparison with a value "
    "outside the field's values runs, and the answer carries an undeclared_value warning in 'diagnostics'.  A "
    "sum, min, max or avg over a field with a unit (\"currency:currency\") runs too, and carries in 'diagnostics' "
    "the mixed_units finding check_query gives: values in more than one unit within a group, or a unit the catalog "
    "cannot check; group by the unit, or filter to one, before reporting the number.  With 'since', each element "
    "the query reads whose definition differs between that version and the version read carries a caveat "
    "{\"kind\": \"definition_changed\", \"element\", \"since\", \"version\", \"changed\": [the catalog "
    "fields that differ, or added or removed], \"paths\", \"statements\": [who changed it, when and why]}: in a series "
    "of answers, pass the first point's version as 'since' to every point, and a point that carries it is not "
    "comparable with the earlier ones (the definition changed, not the business).  A type whose describe states a "
    "'validity' has records that hold for a period ({\"start\", \"end\", \"kind\"}: from the start field, until "
    "before the end field, open while the end is absent); with 'valid_at' a query reads only the records whose period "
    "holds at that instant (and composes with 'as_of': what the database knew then, about the world at that "
    "instant); without it, the query reads every period and carries a caveat {\"kind\": "
    "\"valid_time_unrestricted\", \"type_name\"} for each such type, so a sum over it adds every period (a type "
    "it read only through a role bound by lineage carries {\"kind\": \"valid_time_now\", \"type_name\"} instead: that "
    "hop was read at the current date, so the same query may answer otherwise another day).  "
    "[\"valid_at\", [\"const\", {\"date\": \"2026-06-01\"}]] is the same test, as a predicate on the record read.  "
    "A role whose describe states \"binding\": \"lineage\" follows what succeeded its target in the world: a path "
    "or a via through it reads the record of the target's lineage whose period holds at 'valid_at' (at the current "
    "date when the query gives none), and nothing when none holds then; a role bound by identity keeps the record it "
    "was given.") + (
    "  'trust' says how the answer was produced, decided by the server: {\"basis\": \"verified\", "
    "\"verified_query\": id, \"verified_by\": attribution, \"verified_in\": version} for a verified query run by "
    "reference, {\"basis\": \"checked\"} when this call checked the tree and found no error (check_query's "
    "diagnostics), else {\"basis\": \"unchecked\"}.")


#: What the query tool says, to a caller with a key, of the caveat ``computed_in_slice`` (D151).
_SLICE_QUERY_HELP = (
    "  You read a slice of the data: an answer whose figures range over records you may not all read (an "
    "aggregate or a count, a maintained total such as a pipeline, a selected list of members) carries the caveat "
    "{\"kind\": \"computed_in_slice\", \"types\", \"note\"}, whether or not anything was left out.  Such a figure "
    "is over your slice, not the whole company: a 0 means none that you may read, not none at all.  Report it as "
    "such (\"none that I can see\"), never as a fact about everyone's records.")

#: The description of the check_query tool (mode C) of the interface the experiment's baseline serves (spec section 9).
_BASELINE_CHECK_QUERY_HELP = (
    "Check a query tree against the catalog without running it: {\"ok\": bool, \"diagnostics\": [...]}, each "
    "diagnostic with a code (mixed_units, undeclared_value, wrong_direction, many_step or caveat), a severity (error "
    "or warning), the path in the tree, the catalog element, what the catalog says of it and a repair.  query "
    "answers the same diagnostics instead of rows when one is an error.")

#: The description of the check_query tool: the baseline's, with the codes of Task 22h (D93) and Task 22m (D101).
_CHECK_QUERY_HELP = _BASELINE_CHECK_QUERY_HELP.replace(
    "many_step or caveat)", "many_step, caveat, wrong_kind: a comparison of two kinds that are never equal, or "
    "arithmetic or a sum over a kind it does not take, or not_computed: a name that only a definition stated under "
    "qualifiers gives, which no query computes)")


#: The description of the describe tool of the interface the experiment's baseline serves (spec section 9).
_BASELINE_DESCRIBE_HELP = ("The composed entity type_name: its attributes, roles, intents, constraints, the module "
                           "that defined or modified each element (provenance), certification and sensitivity.")

#: The description of the describe tool: the baseline's, with the version it reads (Task 22i, D95).
_DESCRIBE_HELP = _BASELINE_DESCRIBE_HELP + (
    "  as_of (the 'ref' of a version a query answer gave, or a version number: a statement's in history) describes "
    "the model as that version declared it, and the answer adds that \"version\".")

#: The description of the check_answerable tool of the interface the experiment's baseline serves (spec section 9).
_BASELINE_CHECK_ANSWERABLE_HELP = (
    "Whether the catalog names every term of a question: per term its exact matches (case-folded, on name, label or "
    "synonym), the unmatched terms, and suggestions by substring for those (only suggestions, never matches).")

#: The description of the check_answerable tool: the baseline's, with the declared values (Task 22i, D97).
_CHECK_ANSWERABLE_HELP = _BASELINE_CHECK_ANSWERABLE_HELP + (
    "  'grounded' maps a term that is a value an attribute declares (case-folded) to that attribute and value, with "
    "values_enforced; a grounded term is not unmatched (it is a value of the model, written as a constant, not a "
    "term).  Stored values are never searched.")

#: The description of the history tool (Task 22i, D95).
_HISTORY_HELP = (
    "Who changed the model and why: the statements about subject over time, in commit order.  subject is an element "
    "path (Type, Type.name: an attribute, a role, an intent, a rule, a defined concept) or a statement id (its chain: "
    "a verified query's proposal, acceptance, replacements).  Each statement: id, kind, subject, status (proposed, "
    "accepted, replaced, retracted or withdrawn: what it did), supersedes, superseded_by, in_force, version "
    "({number}: describe takes the number as as_of), attribution (who proposed it, or who decided), and "
    "what it states: value, qualifiers, reason, evidence.  A statement about what agents may not read (a personal or "
    "secret attribute, or what reads one) keeps all but what it states, and says why in \"redacted\".")


def _dump(value) -> str:
    return json.dumps(value, ensure_ascii=False)


#: The key the call in progress presented (D122): ``identifier:secret``, ``""`` for a key that is not one (a malformed
#: header: never read as no key), or ``None`` for none.  Set per call by the HTTP transport from the request's header,
#: or by :func:`presenting` (an in-process caller); read by a server built with ``presented=True``.
_PRESENTED: contextvars.ContextVar = contextvars.ContextVar("proto_db_agent_presented", default=None)


@contextlib.contextmanager
def presenting(key: str | None):
    """While the block runs in this context, the tool calls of a server built with ``presented=True`` present ``key``
    (``identifier:secret``; ``None``: no key, the anonymous principal when the server has one).  What the HTTP
    transport does per request, for an in-process caller (tests, an application embedding the server)."""
    token = _PRESENTED.set(key)
    try:
        yield
    finally:
        _PRESENTED.reset(token)


def _split_key(key: str) -> tuple:
    """``(identifier, secret)`` of a key ``identifier:secret``; ``("", "")`` for anything else, which no credential
    authenticates (one refusal for every way a key fails, D116)."""
    if not isinstance(key, str):
        return "", ""
    identifier, separator, secret = key.partition(":")
    return (identifier, secret) if separator and identifier and secret else ("", "")


class RateLimit:
    """At most ``per_minute`` calls per key in any sliding window of 60 seconds (D123).  :meth:`take` refuses the call
    over it (``budget.rate_exceeded``, ``retry: later``).  The key is what the caller presented, before it is
    authenticated (a credential's identifier, ``anonymous`` for no key), so guessing secrets is bounded too.  At
    most ``max_keys`` keys are remembered: when more are, the ones idle for a minute are forgotten first, and if none
    is, the call is refused rather than remembered (a flood of new identifiers cannot grow the table)."""

    def __init__(self, per_minute: int, *, max_keys: int = 10_000, clock=time.monotonic):
        if type(per_minute) is not int or per_minute < 1:
            raise refused(ValueError(f"A rate is a positive int of calls per minute, not {per_minute!r}"),
                          "argument.invalid")
        self.per_minute = per_minute
        self.max_keys = max_keys
        self._clock = clock
        self._calls: dict = {}
        self._lock = threading.Lock()

    def take(self, key: str) -> None:
        now = self._clock()
        with self._lock:
            calls = self._calls.get(key)
            if calls is None:
                if len(self._calls) >= self.max_keys:
                    for idle in [k for k, v in self._calls.items() if not v or v[-1] <= now - 60]:
                        del self._calls[idle]
                if len(self._calls) >= self.max_keys:
                    raise refused(ProtoUserError("The server is answering too many keys at once; this call was not "
                                                 "run"), "budget.rate_exceeded")
                calls = self._calls[key] = collections.deque()
            while calls and calls[0] <= now - 60:
                calls.popleft()
            if len(calls) >= self.per_minute:
                raise refused(ProtoUserError(f"This key made {self.per_minute} calls in the last minute, the most "
                                             f"this server allows; this call was not run"), "budget.rate_exceeded")
            calls.append(now)


def find_principal(db, name: str):
    """The handle of the one ``proto.Principal`` named ``name`` in the current version of ``db``, read unscoped (the
    operator's choice of the anonymous principal, D122).  Refused (``scope.unknown_principal``) when none or more
    than one is."""
    from ..semantic import semantic
    from ..semantic.scopes import PRINCIPAL_TYPE
    tr = db.new_transaction()
    try:
        session = semantic(tr)
        if PRINCIPAL_TYPE not in session._verified()["entities"]:
            found = []
        else:
            found = session.query({"from": ["extent", PRINCIPAL_TYPE],
                                   "where": ["==", ["attr", "name"], ["const", name]]}, members=True)["members"]
    finally:
        tr.abort()
    if len(found) != 1:
        raise refused(ProtoValidationError(f"The database holds {len(found)} principals named {name!r}; the anonymous "
                                           f"principal is exactly one"), "scope.unknown_principal")
    return found[0].entity


def _following(db, call):
    """``call()``, over the modules the database lists at the version it reads (Task 22h, ruling 6).  Each operation
    reads the newest version, whose catalog it composes afresh, so reads follow an install by another process at
    once; a commit (``propose``) resolves through the space's registry, which spec Q2 never rebuilds by itself (a
    module-list mismatch), and a list whose code could not be imported is remembered.  The server holds no object
    across calls, so on such an error (marked ``listed_modules``) it makes the explicit rebuild,
    ``ObjectSpace.reload_registry``, and calls again: no restart is needed once the code is where the server imports
    from.  When the code is not there, the agent is told what to do (tell the operator) and the original error goes
    to the operator's log; the message names the modules the database lists, which ``describe`` shows anyway."""
    for _ in range(_FOLLOW_ATTEMPTS):
        try:
            return call()
        except ProtoDBError as error:
            listed = getattr(error, "listed_modules", None)
            if listed is None:
                raise
        try:
            db.space.reload_registry(db.name)
        except ProtoNotSupportedError as error:
            _LOG.error("The server cannot load the modules database %r lists (%s); the agent was told to ask the "
                       "operator", db.name, type(error).__name__, exc_info=error)
            raise refused(ProtoNotSupportedError(
                f"The database {db.name!r} now lists the modules {list(listed)}, and this server cannot load the "
                f"code of one of them, so it answers nothing about the database: ask the server's operator to make "
                f"that code importable where the server runs (the server then loads it at its next call, without a "
                f"restart), and try again after that"), "server.modules_unavailable") from None
    return call()


def _refusal_text(error: BaseException, db=None, caller=None) -> str:
    """The refusal shape of a tool's ``error`` as JSON text (D113): :func:`~proto_db.agent.operations.refusal`, inside
    the scope of the caller's principal when ``caller`` (a function that gives it) gives one (D116).  An evaluation
    failure no raise coded never passed an operation's boundary (the MCP SDK's validation of the tool's arguments), so
    its code is ``argument.invalid``."""
    if getattr(error, REFUSAL_ATTRIBUTE, None) is None and operations.is_evaluation_failure(error):
        error = refused(ProtoUserError(str(error)), "argument.invalid")
    principal = None
    if caller is not None:
        try:
            principal = caller()
        except ProtoDBError:            # the key no longer authenticates: nothing about any record is shown
            return _dump({**operations.refusal(error), "entity": None, "values": None})
    return _dump(operations.refusal(error, db=db, principal=principal))


def _refusing(base, structured: bool, text=_refusal_text, presented_from=None):
    """The ``FastMCP`` subclass :func:`build_server` builds (D113): over the protocol, a tool error answers, as before,
    an error result whose first text block is the SDK's text (``Error executing tool <name>: <message>``, or ``Unknown
    tool: <name>``), and, when ``structured``, a second text block with the refusal's shape as JSON
    (:func:`_refusal_text`).  The experiment's baseline is not ``structured``: its errors answer as the 2026-11-18
    interface did.  ``call_tool`` itself (the in-process call) still raises the SDK's ``ToolError``.

    ``presented_from`` (the HTTP transport, D122) is a function of the protocol request (a Starlette ``Request``, or
    ``None``) that gives the key it presents: the call runs presenting it (:func:`presenting`)."""
    from mcp.server.fastmcp.exceptions import ToolError
    from mcp.types import CallToolResult, TextContent

    class RefusingServer(base):
        def _setup_handlers(self) -> None:
            super()._setup_handlers()
            self._mcp_server.call_tool(validate_input=False)(self.answer_tool)

        async def answer_tool(self, name, arguments):
            """The protocol's tool call: :meth:`call_tool`, a tool error answered as an error result."""
            token = None
            if presented_from is not None:
                try:
                    request = self._mcp_server.request_context.request
                except LookupError:
                    request = None
                token = _PRESENTED.set(presented_from(request))
            try:
                return await self.call_tool(name, arguments)
            except ToolError as error:
                content = [TextContent(type="text", text=str(error))]
                if structured:
                    cause = error.__cause__
                    if cause is None:       # the SDK's own refusal: the only one it raises without a cause
                        cause = refused(ProtoUserError(str(error)), "tool.unknown")
                    content.append(TextContent(type="text", text=text(cause)))
                return CallToolResult(content=content, isError=True)
            finally:
                if token is not None:
                    _PRESENTED.reset(token)
    return RefusingServer


def _usage_recorder(usage_log: str | None, log_trees: bool = False, structured: bool = False, text=_refusal_text):
    """A decorator for the tool functions: with ``usage_log`` each call appends one JSON line
    ``{"tool", "request_bytes", "response_bytes"}`` to that file (the UTF-8 bytes of the JSON arguments and of the
    answer, or of the error message when the tool fails, with the refusal's shape when ``structured``, as the agent
    receives it: :func:`_refusing`); without it the function is returned as it is.  With
    ``log_trees`` (opt-in: a tree may hold constants a user typed) a ``query`` line also holds ``tree`` (the tree the
    agent sent, as it sent it), ``trust`` (the trust its answer stated, D96) and ``version`` (``{"number", "ref"}``
    of the version its answer read), both ``None`` for a refusal and the trust for diagnostics instead of rows or in
    the baseline: what an evaluation re-runs and reports (:mod:`proto_db.agent.evaluate`, D98).  A line never holds a
    row.  The agent experiment counts tool calls and context size from this log, on the server side."""
    def decorate(function):
        if usage_log is None:
            return function

        @functools.wraps(function)
        def logged(**arguments):
            answer = ""
            try:
                answer = function(**arguments)
                return answer
            except Exception as error:
                answer = str(error) + (text(error) if structured else "")
                raise
            finally:
                line = {"tool": function.__name__, "request_bytes": len(_dump(arguments).encode("utf-8")),
                        "response_bytes": len(answer.encode("utf-8"))}
                if log_trees and function.__name__ == "query":
                    line.update(tree=arguments.get("tree"), **_stated(answer))
                with open(usage_log, "a", encoding="utf-8") as f:
                    f.write(json.dumps(line) + "\n")
        return logged
    return decorate


def _stated(answer: str) -> dict:
    """``{"trust", "version"}`` a query's JSON ``answer`` stated, each ``None`` when it stated none (an error message;
    no trust for diagnostics or in the baseline)."""
    try:
        found = json.loads(answer)
    except ValueError:
        found = None
    if not isinstance(found, dict):
        return {"trust": None, "version": None}
    return {"trust": found.get("trust"), "version": found.get("version")}


def build_server(db, *, raw: bool = False, checked: bool = False, usage_log: str | None = None,
                 agent_name: str = "mcp-agent", on_behalf_of: str = "operator", baseline: bool = False,
                 log_trees: bool = False, max_open_proposals: int = operations.OPEN_PROPOSALS_LIMIT,
                 read_only: bool = False, key: str | None = None, presented: bool = False, anonymous=None,
                 budget_records: int | None = None, budget_seconds: float | None = None,
                 max_request_bytes: int | None = None, rate: int | None = None, presented_from=None,
                 **settings):
    """The MCP server (a ``FastMCP``) whose tools run the operations on ``db``: the four reads, ``verified_queries``,
    ``history`` (the statements about an element over time, Task 22i; ``describe`` then also takes ``as_of``) and
    ``propose``, the agent interface's only write (spec section 8.3), which the server always attributes
    to ``{"agent": agent_name, "on_behalf_of": on_behalf_of, "activity": "propose"}``: the agent cannot choose it,
    so it cannot present itself as a person, and no tool accepts (spec section 4.8).  With ``baseline`` the server
    is exactly the 2026-11-18 interface (four tools, its instructions, its ``describe`` answers) that the agent
    experiment's modes compare against (spec section 9): no ``propose``, no ``verified_queries``, no ``history``,
    no ``as_of`` on ``describe``; with ``checked`` (catalog mode
    only) ``query`` runs :func:`~proto_db.agent.operations.check_query` first and ``check_query``, one more tool,
    says what it found without running the query (mode C of the agent experiment).  ``usage_log`` names a file
    each tool call appends its usage line to, with each query's tree, trust and version when ``log_trees`` (see
    :func:`_usage_recorder`); ``None``: not measured.  ``max_open_proposals`` bounds the open proposals the server's
    attribution may hold (:func:`~proto_db.agent.operations.propose`, D104); a positive int, checked here.  With
    ``read_only`` the server offers no ``propose``: nothing an agent does through it writes to the database (the
    agent experiment's ``evolving`` arm, whose runs all read one database, D107).

    ``key`` (D116; ``identifier:secret``, a credential :func:`~proto_db.semantic.scopes.issue_credential` gave) makes
    every call a scoped one: each call authenticates the key (so an expired or removed credential stops at once,
    ``scope.unauthenticated``) and reads as its principal, which also adds ``whoami``.  A proposal's commit then
    records that principal as its authenticated author, beside the declared attribution.  Without a key the server
    reads unscoped, as before: whoever reaches it sees everything (the enforcement boundary).

    ``presented`` (D122; the HTTP transport's mode) makes every call read as the principal of the key *that call*
    presents (:func:`presenting`, or the request's header over HTTP), authenticated at each call; a call that
    presents no key reads as ``anonymous`` (a ``proto.Principal`` handle, :func:`find_principal`) when the operator
    gave one, and is refused (``scope.unauthenticated``) otherwise.  A server with an anonymous principal is
    ``read_only`` (it offers no write tool to anyone).

    The limits of one call (D123; ``None``: none, as before): ``budget_records`` and ``budget_seconds`` bound what
    the evaluation of a call may visit and how long it may run (:func:`~proto_db.semantic.budget.evaluation_budget`;
    over them the call is refused, ``budget.exceeded``); ``max_request_bytes`` bounds the UTF-8 bytes of a call's
    JSON arguments (``budget.request_too_large``); ``rate`` bounds the calls per minute of each key
    (:class:`RateLimit`, ``budget.rate_exceeded``).  ``settings`` go to ``FastMCP`` (the HTTP transport's host, port,
    path and body limit), and ``presented_from`` to :func:`_refusing`."""
    from mcp.server.fastmcp import FastMCP

    if type(max_open_proposals) is not int or max_open_proposals < 1:
        raise refused(ValueError(f"max_open_proposals is a positive int, not {max_open_proposals!r}"),
                      "argument.invalid")
    check_limits(budget_records, budget_seconds)
    if max_request_bytes is not None and (type(max_request_bytes) is not int or max_request_bytes < 1):
        raise refused(ValueError(f"max_request_bytes is a positive int, not {max_request_bytes!r}"), "argument.invalid")
    limiter = None if rate is None else RateLimit(rate)

    caller = None
    if key is not None or presented:
        if raw or baseline:
            raise refused(ValueError("A server with a key reads in its principal's scope, through the model: it "
                                     "serves neither raw mode nor the experiment's baseline"), "scope.raw_refused")
    if key is not None and presented:
        raise refused(ValueError("A server reads as one key (key=...) or as the key each call presents "
                                 "(presented=True), not both"), "argument.invalid")
    if anonymous is not None and not (presented and read_only):
        raise refused(ValueError("An anonymous principal reads a server whose calls present their keys "
                                 "(presented=True) and that writes nothing (read_only=True)"), "argument.invalid")
    if key is not None:
        identifier, separator, secret = key.partition(":")
        if not separator or not identifier or not secret:
            raise refused(ValueError("A key is 'identifier:secret', as issue_credential gave them"),
                          "argument.invalid")

        def caller():
            return authenticate(db, identifier, secret)

        def bucket():
            return identifier
    elif presented:
        def caller():
            given = _PRESENTED.get()
            if given is None:
                if anonymous is None:
                    raise refused(ProtoValidationError("This server reads as the key a call presents, and this call "
                                                       "presented none"), "scope.unauthenticated")
                return anonymous
            return authenticate(db, *_split_key(given))

        def bucket():
            given = _PRESENTED.get()
            return "anonymous" if given is None else "key:" + _split_key(given)[0]
    else:
        def bucket():
            return "server"
    text = functools.partial(_refusal_text, db=db, caller=caller)
    recorded = _usage_recorder(usage_log, log_trees, structured=not baseline, text=text)
    budgeted = budget_records is not None or budget_seconds is not None

    def scoped(operation):
        """``operation`` called as the caller's principal, when the server has one, inside the call's evaluation
        budget, when it has one (the principal is authenticated first, outside the budget)."""
        if caller is None and not budgeted:
            return operation

        @functools.wraps(operation)
        def call(*args, **kwargs):
            if caller is not None:
                kwargs["principal"] = caller()
            with evaluation_budget(budget_records, budget_seconds):
                return operation(*args, **kwargs)
        return call

    def limited(function):
        """The tool ``function`` behind the request size and the rate of its key, when the server has them."""
        if max_request_bytes is None and limiter is None:
            return function

        @functools.wraps(function)
        def call(**arguments):
            if limiter is not None:         # first: every call counts against its key's rate, refused or not
                limiter.take(bucket())
            if max_request_bytes is not None and len(_dump(arguments).encode("utf-8")) > max_request_bytes:
                raise refused(ProtoUserError(f"The call's arguments are larger than the {max_request_bytes} bytes "
                                             f"this server accepts; it was not run"), "budget.request_too_large")
            return function(**arguments)
        return call

    def recorded_limited(function):
        return recorded(limited(function))
    # Raw mode reads the stored structure without the modules' code, so it has no registry to follow.
    follow = (lambda call: call()) if raw else functools.partial(_following, db)

    # The same name, instructions and tool descriptions in every mode: the agent experiment's control arm is
    # told nothing about its arm (Task 12A ruling).
    server = _refusing(FastMCP, structured=not baseline, text=text, presented_from=presented_from)(
        "proto_db", instructions=_BASELINE_INSTRUCTIONS if baseline else
        _READ_ONLY_INSTRUCTIONS if read_only else _ACTING_INSTRUCTIONS if caller is not None else _INSTRUCTIONS,
        log_level="WARNING", **settings)

    @server.tool(name="list_entities", description="Where to start: the entity types of the database, with label "
                 "and meaning, and per type the names of the cells holding its entities (a query starts at "
                 "[\"cell\", name]).  An optional filter keeps the types whose name, label, synonyms or meaning "
                 "contain it.  At most 'limit' cell names per answer; pass the answer's 'next' as 'after' for the "
                 "next page (it reads the same version).")
    @recorded_limited
    def list_entities(filter: str | None = None, limit: int = operations.LIST_LIMIT, after: str | None = None) -> str:
        return _dump(follow(lambda: scoped(operations.list_entities)(db, filter, limit=limit, after=after, raw=raw)))

    if baseline:
        @server.tool(name="describe", description=_BASELINE_DESCRIBE_HELP)
        @recorded_limited
        def describe(type_name: str) -> str:
            return _dump(follow(lambda: scoped(operations.describe)(db, type_name, raw=raw, baseline=True)))
    else:
        @server.tool(name="describe", description=_DESCRIBE_HELP)
        @recorded_limited
        def describe(type_name: str, as_of: str | int | None = None) -> str:
            return _dump(follow(lambda: scoped(operations.describe)(db, type_name, raw=raw, as_of=as_of)))

        @server.tool(name="history", description=_HISTORY_HELP)
        @recorded_limited
        def history(subject: str) -> str:
            return _dump(follow(lambda: scoped(operations.history)(db, subject, raw=raw)))

    if not baseline:
        @server.tool(name="verified_queries", description="The questions a person verified about the entity type_name, "
                     "each with its id, the question, its query tree and, when it takes any, its \"parameters\" "
                     "({name: value kind}; the tree reads each as [\"param\", name]).  query runs one by reference: "
                     "{\"verified\": id, \"parameters\": {name: value}} (every declared parameter, no other, each "
                     "a value of its kind, spelled as in a query's constants).")
        @recorded_limited
        def verified_queries(type_name: str) -> str:
            return _dump(follow(lambda: scoped(operations.verified_queries)(db, type_name, raw=raw)))

    if not baseline and not read_only:
        @server.tool(name="propose", description="Propose a statement for a person to accept; you cannot accept "
                     "one.  {\"kind\": definition | pref_label | alt_label | hidden_label | scope_note | example | "
                     "value_meaning | not_to_confuse_with | mapping | defined_concept | origin | verified_query, "
                     "\"subject\": an element path (Type, Type.name, Type.attr=value), \"value\": what the kind "
                     "states (a definition is {language tag: text}), \"qualifiers\"?: {...}, \"evidence\"?: "
                     "[reference, ...], \"reason\"?: text}.  A new entity type is kind data_type, subject its type "
                     "name (such as acme.service.Visit), value {\"supertypes\"?: [type name, ...], \"elements\": "
                     "[fields, computed attributes by expression, roles, rules], \"entity\"?: {\"meaning\", "
                     "\"label\", ...}}.  Answers {\"id\"}.  The proposal changes nothing anyone reads until "
                     "accepted.  With dry_run true nothing is written: the answer is {\"dry_run\": true, \"version\", "
                     "\"refusal\"}, the refusal the proposal would meet on the version read (null: it would be "
                     "stored), so you can correct a proposal before making it.  With impact true the answer also "
                     "carries the proposal's impact report, as the impact tool gives it.")
        @recorded_limited
        def propose(statement: dict, dry_run: bool = False, impact: bool = False) -> str:
            return _dump(follow(lambda: scoped(operations.propose)(db, operations.from_json(statement), raw=raw, attribution={
                "agent": agent_name, "on_behalf_of": on_behalf_of, "activity": "propose"},
                max_open=max_open_proposals, dry_run=dry_run, impact=impact)))

        if not raw:     # raw mode has no catalog to report on (operations.impact refuses it)
            @server.tool(name="impact", description="What accepting an open proposal would do, computed now on "
                         "the current data (statement: the id propose answered): the verified queries whose figures "
                         "move, with the figure before and after; the types whose scope changes; the principals whose "
                         "view widens (yours only, when you have a key); the intents whose agent mode changes, or that "
                         "now run with their definer's rights (widens); and the "
                         "rules and migrations it affects, for a caller without a key.  " + (
                             "A figure computed over your slice carries the caveat computed_in_slice: it is not the "
                             "whole company's.  " if caller is not None else "") + "complete is false when the "
                         "call's budget stopped it: not_run names what it did not run and why, and no figure it did "
                         "not finish is shown.  Nothing is written; ask again to recompute it.")
            @recorded_limited
            def impact(statement: str) -> str:
                return _dump(follow(lambda: scoped(operations.impact)(db, statement, raw=raw)))

    @server.tool(name="check_answerable",
                 description=_BASELINE_CHECK_ANSWERABLE_HELP if baseline else _CHECK_ANSWERABLE_HELP)
    @recorded_limited
    def check_answerable(terms: list[str]) -> str:
        return _dump(follow(lambda: scoped(operations.check_answerable)(db, terms, raw=raw, baseline=baseline)))

    @server.tool(name="query", description=_BASELINE_QUERY_HELP if baseline else
                 _QUERY_HELP + (_SLICE_QUERY_HELP if caller is not None else ""))
    @recorded_limited
    def query(tree: dict) -> str:
        return _dump(follow(lambda: scoped(operations.query)(db, operations.from_json(tree), raw=raw, checked=checked,
                                                     baseline=baseline)))

    if caller is not None:
        @server.tool(name="whoami", description="Who you read as: your principal, the person who answers for you, "
                     "your roles and the entity types they let you read, the key values you are bound to per "
                     "dimension (company, owner; a dimension you are not bound on is unrestricted), and the "
                     "sensitivities never served to agents.  Records outside your scope read as absent.")
        @recorded_limited
        def whoami() -> str:
            return _dump(follow(lambda: scoped(operations.whoami)(db)))

    if caller is not None:
        @server.tool(name="intents", description="The intents of an entity you read (entity: its cell, as "
                     "{\"cell\": name} or the name) and whether you may apply each one there now: name, intent "
                     "(Type.name), meaning, parameters ([[name, kind]]), agent (never: people only; propose: applying "
                     "it records a request a person decides; allowed: you apply it), runs_as (caller: it reads only what "
                     "you read; definer: it reads every record), applicable, and for one that is "
                     "not, the refusal apply_intent would meet (its code, hint and, for a requires that does not hold, "
                     "the values it read).  Ask this before apply_intent: you never need to try an intent to learn it "
                     "does not apply.")
        @recorded_limited
        def intents(entity: str | dict) -> str:
            return _dump(follow(lambda: scoped(operations.intents)(db, entity)))

        @server.tool(name="intent_requests", description="The requests you made for intents declared propose, "
                     "oldest first, each with its target, intent, arguments, status (open, accepted or refused) and, "
                     "once decided, who decided, why and in which version.  status keeps those of one status.")
        @recorded_limited
        def intent_requests(status: str | None = None) -> str:
            return _dump(follow(lambda: scoped(operations.intent_requests)(db, status)))

    if caller is not None and not read_only:
        @server.tool(name="apply_intent", description="Change business data: apply an intent your roles open to an "
                     "entity you read, {\"entity\": its cell, \"intent\": its name, \"arguments\": {parameter: "
                     "value} (typed values as in a query's constants)}.  It is refused before it runs when the entity "
                     "does not exist or you do not read it, or your roles do not open the intent (intent.unavailable, "
                     "one answer for all three), when the intent is for people only, or when its requires does not "
                     "hold.  An intent declared propose is not applied: a request is recorded for a person, and the "
                     "answer names it (intent_requests follows it).  Answers {applied, requested, intent, entity, "
                     "request, version, reports, idempotency_key, replayed}.  Give an idempotency_key when you may "
                     "retry: the call then applies at most once, and a repeated call answers the first answer with "
                     "replayed true.  With dry_run true nothing is written: the answer says what the call would do, "
                     "or the refusal it would meet, on the version read.")
        @recorded_limited
        def apply_intent(entity: str | dict, intent: str, arguments: dict | None = None, dry_run: bool = False,
                         idempotency_key: str | None = None) -> str:
            return _dump(follow(lambda: scoped(operations.apply_intent)(
                db, entity, intent, operations.from_json(arguments or {}), dry_run=dry_run,
                idempotency_key=idempotency_key,
                attribution={"agent": agent_name, "on_behalf_of": on_behalf_of, "activity": "apply_intent"})))

    if checked:
        @server.tool(name="check_query", description=_BASELINE_CHECK_QUERY_HELP if baseline else _CHECK_QUERY_HELP)
        @recorded_limited
        def check_query(tree: dict) -> str:
            return _dump(follow(lambda: scoped(operations.check_query)(db, operations.from_json(tree), raw=raw)))

    return server


@contextlib.contextmanager
def _operator_log(log: str | None):
    """While the block runs, route the operator's log of a served server to the file ``log`` (appended), or
    nowhere for ``None``, and never to the root logger's handlers (see the module docstring).  Afterwards the
    'proto_db.agent' logger is as it was: its handler removed and closed, its propagation and level restored."""
    logger = logging.getLogger("proto_db.agent")
    propagate, level = logger.propagate, logger.level
    if log is None:
        handler: logging.Handler = logging.NullHandler()
    else:
        handler = logging.FileHandler(log, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
        logger.setLevel(logging.WARNING)
    logger.addHandler(handler)
    logger.propagate = False
    try:
        yield
    finally:
        logger.removeHandler(handler)
        handler.close()
        logger.propagate, logger.level = propagate, level


def serve(path: str, database: str, *, mapping: Mapping[str, str] | None = None, raw: bool = False,
          checked: bool = False, log: str | None = None, usage_log: str | None = None,
          agent_name: str = "mcp-agent", on_behalf_of: str = "operator", baseline: bool = False,
          log_trees: bool = False, max_open_proposals: int = operations.OPEN_PROPOSALS_LIMIT,
          read_only: bool = False, key: str | None = None, budget_records: int | None = None,
          budget_seconds: float | None = None, max_request_bytes: int | None = None, rate: int | None = None) -> None:
    """Serve the database ``database`` of the file space at ``path`` over stdio until the client closes it.
    ``mapping`` is the space's ``modules_mapping`` (registry module name -> import path of its code); ``log``
    the file the operator's log is appended to (``None``: the log is discarded; never the server's stderr);
    ``usage_log`` the file the usage line of each tool call is appended to (``None``: not measured), with each
    query's tree, trust and version when ``log_trees``;
    ``agent_name`` and ``on_behalf_of`` the attribution of the proposals the server writes (see :func:`build_server`); ``baseline`` serves the 2026-11-18 interface only;
    ``max_open_proposals`` the open proposals that attribution may hold (D104); ``read_only`` offers no ``propose`` and opens the storage
    read-only (``FileStorage(path, read_only=True)``, D124), so the process cannot write the space;
    ``key`` the credential key every call reads as (D116; :func:`build_server`); ``budget_records``,
    ``budget_seconds``, ``max_request_bytes`` and ``rate`` what one call may cost (D123; :func:`build_server`).
    The same database over Streamable HTTP: :func:`proto_db.agent.http.serve_http`."""
    from ..storage.file import FileStorage
    from ..transactions import ObjectSpace

    with _operator_log(log):
        storage = FileStorage(path, read_only=read_only)
        space = ObjectSpace(storage, modules_mapping=dict(mapping) if mapping else None)
        try:
            server = build_server(space.open_database(database), raw=raw, checked=checked,
                                  usage_log=usage_log, agent_name=agent_name, on_behalf_of=on_behalf_of, baseline=baseline,
                                  log_trees=log_trees, max_open_proposals=max_open_proposals, read_only=read_only,
                                  key=key, budget_records=budget_records, budget_seconds=budget_seconds,
                                  max_request_bytes=max_request_bytes, rate=rate)
            server.run("stdio")
        finally:
            space.close()
