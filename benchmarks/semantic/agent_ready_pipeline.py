"""The registry module ``agent_ready_pipeline``: the sales pipeline's steps an agent may take, for the agent-ready
evidence runs (E6; ``benchmarks/semantic/agent_ready.py``).

It extends ``erp.Opportunity`` (``examples/tutorial/erp_model.py``) after ``erp_actions`` (``reassess``, allowed, and
``win``, propose) with three intents an agent may apply, each applicable only from one stage, so that a task can
need one intent before another:

* ``qualify()``: a lead becomes qualified;
* ``present()``: a qualified deal moves to proposal (where ``win`` applies);
* ``lose()``: an open deal is marked lost (after which no intent applies).

It is benchmark code: the server of the evidence runs imports it through ``--mapping``.
"""
from proto_db.registry import module
from proto_db.semantic import Extension, intent

import erp_actions  # noqa: F401  (registers the modules this one depends on)

module("agent_ready_pipeline", depends=("erp_actions",))


class OpportunityPipeline(Extension):
    __extends__ = "erp.Opportunity"
    __registry_module__ = "agent_ready_pipeline"

    @intent(meaning="Qualify a lead: the deal moves from lead to qualified", agent="allowed",
            requires="stage == 'lead'")
    def qualify(self):
        return self.with_(stage="qualified")

    @intent(meaning="Present an offer on a qualified deal: it moves to the proposal stage", agent="allowed",
            requires="stage == 'qualified'")
    def present(self):
        return self.with_(stage="proposal")

    @intent(meaning="Mark an open deal lost: it is closed for good", agent="allowed",
            requires="stage != 'won' and stage != 'lost'")
    def lose(self):
        return self.with_(stage="lost")
