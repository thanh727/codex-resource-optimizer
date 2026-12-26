"""Offline integration tests for plugin dispatch and quality boundaries."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import time
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "plugins/cro/tools"))
from cro_observe_store import atomic_write
from cro_plugin_worker import ScopedTextWorker, TextPacket
from cro_plugin_workflow import Capability, Decision, Execution, Review, Task, orchestrate, resource_summary, validate_graph
from cro_workflow import default_policy, digest, encode
from cro_execution_authority import intent_digest


class Client:
    revision = "offline-protocol-check"
    capabilities = (
        Capability("local", "local", "producer", ("core",)),
        Capability("model", "model", "model-producer", ("core",)),
        Capability("reviewer", "foreground", "reviewer", ("review",), True),
    )
    tasks = (
        Task("produce", "Produce evidence", (), ("model", "local"), ("core",), ("output",)),
        Task("review", "Independently validate", ("produce",), ("reviewer",), ("review",),
             ("quality",), complexity="high", independent=True, correction="model"),
    )

    def __init__(self):
        self.calls = []
        self.verdict = "REVISE"
        self.evidence_preserved = True
        self.runtime_status = "COMPLETED"

    def execute(self, task, decision, dependencies, feedback, deadline):
        self.calls.append((decision, tuple(dependencies), feedback))
        receipt = {"method": decision.method, "actor": decision.actor}
        if decision.settings:
            receipt |= {"configured": decision.settings, "turn_id": "offline-protocol",
                        "usage": {"inputTokens": 5}}
        return Execution(self.runtime_status, {"candidate": task.id}, receipt)

    def validate(self, task, execution, dependencies, correction):
        if task.id == "review" and correction is None and self.verdict != "PASS":
            return Review(self.verdict, {"quality": False}, {"local": "finding"}, "needs attention", True)
        return Review("PASS", dict.fromkeys(task.criteria, True), {"local": "checked"})

    def evidence_valid(self, item):
        return self.evidence_preserved

    def reopen(self, task, execution, dependencies):
        return ()

    def discover(self, task, result):
        if task.id == "review":
            return [Task("publish", "Finish verified bundle", ("review",), ("local",), ("core",), ("bundle",))]
        return []


class GraphTests(unittest.TestCase):
    def setUp(self):
        self.addCleanup((folder := TemporaryDirectory()).cleanup)
        self.directory = Path(folder.name)
        self.deadline = time() + 120
        self.client = Client()

    def execute_graph(self, max_dispatches=12):
        return orchestrate(self.client, self.directory, max_dispatches=max_dispatches, deadline=self.deadline)

    def test_data_driven_ready_order_quality_correction_and_discovery(self):
        state = self.execute_graph()
        self.assertEqual(state["status"], "COMPLETE")
        calls = self.client.calls
        self.assertEqual([d.capability for d, _, _ in calls], ["local", "reviewer", "model", "reviewer", "local"])
        self.assertEqual(calls[1][1], ("produce",))
        self.assertEqual(calls[2][0].settings, {"model": "gpt-6.2-sol", "reasoning": "high"})
        self.assertEqual(calls[2][2]["reason"], "needs attention")
        self.assertIn("correction", calls[3][2])
        self.assertEqual(calls[4][1], ("review",))
        self.assertEqual(self.execute_graph()["count"], len(calls))
        self.assertEqual(len(self.client.calls), 5)

    def test_hold_does_not_rerun_a_completed_dispatch(self):
        self.client.verdict = "HOLD"
        self.assertEqual(self.execute_graph()["status"], "HOLD")
        self.assertEqual(len(self.client.calls), 2)
        self.client.verdict = "PASS"
        self.assertEqual(self.execute_graph()["status"], "COMPLETE")
        self.assertEqual(len(self.client.calls), 3)
        self.client.evidence_preserved = False
        self.assertEqual(self.execute_graph()["status"], "HOLD")

    def test_cycle_missing_skill_and_unverified_independence(self):
        cap = {c.id: c for c in self.client.capabilities}
        tasks = self.client.tasks
        with self.assertRaisesRegex(ValueError, "cycle"):
            validate_graph((replace(tasks[0], needs=("review",)), tasks[1]), cap)
        with self.assertRaisesRegex(ValueError, "unsupported specialist or skill"):
            validate_graph((replace(tasks[0], skills=("missing",)), tasks[1]), cap)
        self.client.capabilities = tuple(replace(c, actor="producer") if c.independent else c
                                         for c in self.client.capabilities)
        self.assertIn("independent specialist", self.execute_graph()["reason"])
        self.assertEqual(len(self.client.calls), 1)

    def test_execution_budget_and_unknown_worker_outcomes_fail_closed(self):
        self.client.runtime_status = "UNCERTAIN"
        self.assertEqual(self.execute_graph()["status"], "UNCERTAIN")
        self.assertEqual(self.execute_graph()["status"], "UNCERTAIN")
        self.assertEqual(len(self.client.calls), 1)

    def test_reopened_prerequisite_invalidates_all_dependent_gates(self):
        self.client.reopen = lambda *_: ("produce",)
        previous = self.client.validate
        self.client.validate = lambda task, execution, dependencies, correction: previous(
            task, execution, dependencies, correction if len(self.client.calls) < 5 else {"corrected": True})
        state = self.execute_graph()
        self.assertEqual(state["status"], "COMPLETE")
        self.assertEqual([d.attempt for d, _, _ in self.client.calls if d.capability == "local"], [1, 2, 1])
        self.assertEqual(state["accepted"]["review"]["decision"]["attempt"], 3)
        reopened = next(event for event in state["events"] if event["kind"] == "reopen")
        self.assertEqual(reopened["affected"], ["produce", "review"])
        self.assertIsNone(resource_summary(state)["provider_request_count"])

    def test_dispatch_limit_preserves_required_review(self):
        result = self.execute_graph(max_dispatches=1)
        self.assertEqual(result["status"], "HOLD")
        self.assertEqual(result["reason"], "dispatch budget reached")
        self.assertNotIn("review", result["accepted"])

    def test_blocked_approval_can_resume_without_charging_a_dispatch(self):
        self.client.runtime_status = "BLOCKED"
        self.assertEqual(self.execute_graph()["count"], 0)
        self.client.runtime_status = "COMPLETED"
        self.assertEqual(self.execute_graph()["status"], "COMPLETE")


    def test_next_step_escalation_follows_verified_feedback(self):
        task = Task("produce", "Produce evidence", (), ("model",), ("core",), ("output",),
                    complexity="high", correction="model")
        self.client.tasks = (task,)
        attempt_count = iter((False, True))
        self.client.validate = lambda *_: (
            Review("PASS", {"output": True}, {"local": "checked"}) if next(attempt_count)
            else Review("REVISE", {"output": False}, {"local": "finding"}, "known defect", True)
        )
        self.assertEqual(self.execute_graph()["status"], "COMPLETE")
        self.assertEqual([decision.settings["reasoning"] for decision, *_ in self.client.calls],
                         ["high", "xhigh"])


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.addCleanup((folder := TemporaryDirectory()).cleanup)
        self.root = Path(folder.name).resolve()
        self.state = self.root / "state"
        self.state.mkdir(mode=0o700)
        (self.root / "approved.txt").write_text("approved non-sensitive text", encoding="utf-8")
        self.policy = default_policy() | {"mode": "active", "timeout_seconds": 10, "skills": ["core"],
                                         "worker": {"binary": "/fixture", "sha256": "a" * 64}}
        atomic_write(self.state / "workflow-policy.json", encode(self.policy))
        self.grants = {}
        self.worker = ScopedTextWorker(self.state, self.root, "lesson", self.grants.get)
        self.decision = Decision("script", 1, "script", "model", "script-author", ("core",),
                                 {"model": "gpt-6.2-sol", "reasoning": "medium"})
        self.packet = TextPacket("Draft approved content", ("approved.txt",), ("segments",))

    def test_only_bound_authorized_dispatch_and_native_receipt(self):
        key = intent_digest(self.worker.intent(self.decision, self.packet))
        receipt = {"status": "COMPLETED", "configured": self.decision.settings, "effective": None,
                   "native_isolation_confirmed": True, "result_contract_passed": True, "turn_accepted": True,
                   "turn_id": "bound-turn", "thread_id": "bound-thread", "usage": {"inputTokens": 55},
                   "result": {"segments": ["test"]}}
        with patch("cro_workflow.dispatch_model", return_value=receipt) as dispatch:
            self.assertEqual(self.worker.run(self.decision, self.packet, time() + 40).status, "BLOCKED")
            dispatch.assert_not_called()
            self.grants[key] = {"intent_sha256": key, "revoked": False, "allow_codex_transfer": True,
                                "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()}
            result = self.worker.run(self.decision, self.packet, time() + 40)
            self.assertEqual(result.status, "COMPLETED")
            self.assertEqual(result.receipt["turn_id"], "bound-turn")
            self.assertIsNone(result.receipt["effective"])
            self.assertEqual(result.artifacts["result"], {"segments": ["test"]})
            args = dispatch.call_args
            self.assertEqual(args.args[4], self.decision.settings)
            self.assertEqual(digest(encode(self.policy)), digest((self.state / "workflow-policy.json").read_bytes()))


if __name__ == "__main__":
    unittest.main()
