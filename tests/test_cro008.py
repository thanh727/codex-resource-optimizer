"""Controlled checks for CRO-008 compaction decisions and CEE custody."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from test_cro007 import example_checkpoint, POLICY, STAMP
from cro_checkpoint import prepare
from cro_compaction import BLOCKERS, decide
from cro_cee_outbox import Outbox


class CompactionTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.workspace = Path(directory.name)
        self.record = {
            "schema": 1,
            "context": {
                "schema": 2, "safe_phase_boundary": True, "quality_at_risk": False,
                "work_remaining": True, "evidence_preserved": True,
                "context_metrics": {
                    "measurement_basis": "active_context_runtime", "active_context": 4000,
                    "effective_limit": 8000, "recent_context_growth": 300, "prior_compactions": 0,
                    "conservative_uncached_input_avoided": 1000, "compaction_token_cost": 100,
                    "reread_and_rework_tokens": 100, "cache_loss_tokens": 100,
                },
            },
            "checkpoint": prepare(example_checkpoint(self.workspace), self.workspace),
            "operations": dict.fromkeys(BLOCKERS, False),
            "recent_compaction": False,
        }

    def decide(self):
        return decide(self.record, workspace=self.workspace, policy_sha256=POLICY, as_of=STAMP)

    def test_recommend_with_real_checkpoint_without_dispatch(self):
        result = self.decide()
        self.assertEqual(result["decision"], "COMPACT_RECOMMENDED")
        self.assertFalse(result["execution_permitted"])

    def test_pending_operation_and_cooldown(self):
        self.record["operations"]["approval_pending"] = True
        self.assertEqual(self.decide()["reasons"], ["approval_pending"])
        self.record["operations"]["approval_pending"] = False
        self.record["recent_compaction"] = True
        self.assertEqual(self.decide()["reasons"], ["cooldown"])

    def test_invalid_recovery_and_cumulative_counter(self):
        self.record["context"]["context_metrics"]["measurement_basis"] = "cumulative"
        self.assertEqual(self.decide()["decision"], "INSUFFICIENT_EVIDENCE")
        self.record["context"]["transition_observed"] = True
        self.assertEqual(self.decide()["decision"], "RESTORE_CHECKPOINT")
        self.record["checkpoint"]["goal"] = "changed"
        self.assertEqual(self.decide()["decision"], "VERIFY_RECOVERY")


class OutboxTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "private"
        self.outbox = Outbox(self.path)
        self.record = {
            "schema": "cro.cee.outbox.v1", "workspace": "alpha", "package": "fixture",
            "skill": "fixture", "version": "0.1.8", "correlation_id": "run-1",
            "evidence_ref": "capture-1", "kind": "compaction", "basis": "controlled",
            "source_sha256": "a" * 64,
        }

    def test_restart_replay_and_workspace_scope(self):
        result = self.outbox.enqueue(self.record)
        self.assertEqual(result["status"], "queued")
        restarted = Outbox(self.path)
        self.assertEqual(restarted.enqueue(self.record), result | {"status": "duplicate"})
        self.assertEqual(restarted.pending("beta"), [])
        self.assertEqual(restarted.pending("alpha"), [{"id": result["id"], "evidence": self.record}])

    def test_reject_transcript_traversal_and_unknown_version(self):
        for change in ({"prompt": "content"}, {"evidence_ref": "../private"}, {"schema": 2}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.outbox.enqueue(self.record | change)
        self.assertEqual(self.outbox.pending("alpha"), [])

    def test_delivery_defers_untrusted_and_restarts_with_same_id(self):
        result = self.outbox.enqueue(self.record)
        calls = []

        class Consumer:
            identity = "cee-fixture"
            protocol = "cro.cee.outbox.v1"

            def accept(self, event_id, evidence):
                calls.append(event_id)
                if len(calls) == 1:
                    raise TimeoutError
                return {"id": event_id, "workspace": evidence["workspace"],
                        "status": "accepted", "reference": "fixture-ack"}

        consumer = Consumer()
        self.assertEqual(self.outbox.deliver_one("alpha", consumer, authorize=lambda *_: False)["status"],
                         "deferred")
        self.assertEqual(calls, [])
        self.assertEqual(self.outbox.deliver_one("alpha", consumer, authorize=lambda *_: True)["status"],
                         "deferred")
        restarted = Outbox(self.path)
        self.assertEqual(restarted.deliver_one("alpha", consumer, authorize=lambda *_: True)["status"],
                         "accepted")
        self.assertEqual(calls, [result["id"], result["id"]])
        self.assertEqual(restarted.pending("alpha"), [])
        self.assertEqual(restarted.enqueue(self.record)["status"], "duplicate")

    def test_wrong_workspace_ack_is_quarantined_and_learning_conflict_is_retained(self):
        from cro_cee_outbox import learning_reference
        self.outbox.enqueue(self.record)

        class Consumer:
            identity = "cee-fixture"
            protocol = "cro.cee.outbox.v1"

            def accept(self, event_id, evidence):
                return {"id": event_id, "workspace": "wrong", "status": "accepted", "reference": "ack"}

        outcome = self.outbox.deliver_one("alpha", Consumer(), authorize=lambda *_: True)
        self.assertEqual(outcome["status"], "quarantined")
        self.assertEqual(self.outbox.pending("alpha"), [])
        self.assertEqual(self.outbox.enqueue(self.record)["status"], "duplicate")
        record = {"schema": "cee.cro.learning.v1", "workspace": "alpha", "lesson_ref": "lesson",
                  "evidence_sha256": "a" * 64, "policy_sha256": "b" * 64}
        self.assertEqual(learning_reference(record, workspace="alpha", policy_sha256="c" * 64,
                                            validate=lambda _: True)["status"], "policy_conflict")
        self.assertFalse(learning_reference(record, workspace="alpha", policy_sha256="b" * 64,
                                            validate=lambda _: True)["automatic_policy_change"])
