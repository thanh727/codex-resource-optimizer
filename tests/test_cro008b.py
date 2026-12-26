"""Offline executable adapter, authority and native recovery fixtures."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import monotonic
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins/cro/tools"))
from cro_app_transport import AppTransport
from cro_compaction_recovery import RecoveryJournal, compact
from cro_dispatch import worker
from cro_execution_authority import authorized, intent_digest
from cro_execution_state import ExecutionLedger, chain_receipt, execute_once, reconcile_attempt


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.now = datetime.now(timezone.utc)
        self.ledger = ExecutionLedger(self.root / "private")
        self.prompt = "confidential-fixture-output"
        self.artifact = self.root / "input"
        self.artifact.write_text("fixture")
        self.intent = {
            "schema": "cro.execution.intent.v1", "workspace": str(self.root), "execution": "execution",
            "task": "fixture", "adapter": "codex_app_server", "resource": "configured-code",
            "operation": "codex_worker", "sensitivity": "public",
            "input": [{"path": "input", "sha256": sha256(b"fixture").hexdigest()}],
            "prompt_sha256": sha256(self.prompt.encode()).hexdigest(),
            "settings": {"model": "fixture", "reasoning": "medium"}, "budget_seconds": 3,
        }
        self.grant = {"intent_sha256": intent_digest(self.intent), "revoked": False,
                      "expires_at": (self.now + timedelta(minutes=1)).isoformat(), "allow_codex_transfer": True}

    def binary(self, code):
        executable = self.root / "mock-codex"
        executable.write_text(f"#!{sys.executable}\n" + code)
        executable.chmod(0o700)
        return executable

    def test_mock_stdio_execution_correlates_and_retains_minimal_receipt(self):
        binary = self.binary("""import json, sys
def reply(row):
    print(json.dumps(row), flush=True)
for line in sys.stdin:
    row = json.loads(line)
    method = row.get("method")
    if method == "initialize":
        reply({"id": row["id"], "result": {"userAgent": "fixture"}})
    if method == "thread/start":
        assert row["params"]["sandbox"] == "read-only"
        assert row["params"]["modelProvider"] == "openai"
        reply({"id": row["id"], "result": {"thread": {"id": "owned"}, "model": "fixture", "reasoningEffort": "medium", "modelProvider": "openai"}})
    if method == "turn/start":
        assert row["params"]["threadId"] == "owned"
        reply({"id": row["id"] + 20, "result": {"turn": {"id": "wrong"}}})
        reply({"method": "item/completed", "params": {"threadId": "owned", "turnId": "turn",
            "item": {"type": "agentMessage", "text": row["params"]["input"][0]["text"]}}})
        reply({"id": row["id"], "result": {"turn": {"id": "turn"}}})
        reply({"method": "turn/completed", "params": {"threadId": "owned",
            "turn": {"id": "turn", "status": "completed"}}})
""")
        result = worker(self.intent, workspace=self.root, executable=binary, prompt=self.prompt,
                        ledger=self.ledger, governing_lookup=lambda _: self.grant, available=lambda *_: True,
                        budget=lambda _: True, cancelled=lambda: False, review=lambda _: self.fail("effective unknown"))
        self.assertEqual(result["status"], "SETTINGS_UNVERIFIED")
        self.assertEqual(result["answer"], self.prompt)
        self.assertEqual(result["configured"], self.intent["settings"])
        self.assertNotIn(self.prompt, str(chain_receipt(self.ledger, "execution")))

    def test_owned_thread_boundary_and_deadline_cleanup(self):
        executable = self.binary("""import json,sys,time
for line in sys.stdin:
    row=json.loads(line)
    if row.get("method") == "initialize":
        print(json.dumps({"id":row["id"], "result": {}}),flush=True)
    if row.get("method") == "thread/start":
        time.sleep(10)
""")
        with AppTransport(executable, self.root, deadline=monotonic()+3, activated_worker=True) as transport:
            with self.assertRaisesRegex(ValueError, "outside"):
                transport.request("turn/start", {"threadId": "unrelated"}, monotonic()+1)
            with self.assertRaises(TimeoutError):
                transport.request("thread/start", {"cwd": str(self.root), "ephemeral": True,
                                  "sandbox": "read-only", "approvalPolicy": "never", "model": "fixture",
                                  "config": {"model_reasoning_effort": "medium"}}, monotonic()+0.05)
        self.assertIsNotNone(transport.process.poll())
        self.assertTrue(transport.process.stdout.closed)

    def test_authority_checks_binding_revocation_and_symlink(self):
        def allowed(intent=None, **kwargs):
            return authorized(intent or self.intent, **(
                {"workspace": self.root, "governing_lookup": lambda _: self.grant,
                 "available": lambda *_: True, "now": self.now, "prompt": self.prompt} | kwargs))

        self.assertTrue(allowed())
        self.assertFalse(allowed(self.intent | {"resource": "other"}))
        self.assertFalse(allowed(available=lambda *_: False))
        self.assertFalse(allowed(prompt="unauthorized"))
        self.assertFalse(allowed(now=self.now + timedelta(minutes=5)))
        self.assertFalse(allowed(governing_lookup=lambda _: self.grant | {"revoked": True}))
        self.assertFalse(allowed(governing_lookup=lambda _: self.grant | {"allow_codex_transfer": False}))
        with TemporaryDirectory() as other:
            self.assertFalse(allowed(workspace=other))
        data = self.root / "replacement"
        self.artifact.rename(data)
        self.artifact.symlink_to(data)
        self.assertFalse(allowed())

    def test_restart_requires_explicit_reconciliation_and_acceptance(self):
        self.ledger.append("crashed", None, "PLANNED")
        self.ledger.append("crashed", "PLANNED", "AUTHORIZED")
        self.ledger.append("crashed", "AUTHORIZED", "DISPATCHED")
        reopened = ExecutionLedger(self.root / "private")
        options = {"owner_inactive": lambda *_: True, "independently_accept": lambda *_: None}
        self.assertEqual(reconcile_attempt(reopened, "crashed", **options), "RECOVERY_REQUIRED")
        with self.assertRaisesRegex(RuntimeError, "lost reviewer"):
            execute_once(reopened, "completed", plan={"execution_mode": "LOCAL"},
                         authorize=lambda _: True, budget=lambda _: True,
                         dispatch=lambda: {"status": "COMPLETED", "usage": {"input_tokens": 3,
                                                                             "private": self.prompt}},
                         verify=lambda _: (_ for _ in ()).throw(RuntimeError("lost reviewer")))
        self.assertEqual(reconcile_attempt(reopened, "completed", **options), "ACCEPTANCE_PENDING")
        self.assertEqual(reconcile_attempt(reopened, "completed", **(options | {
            "independently_accept": lambda *_: True,
        })), "VERIFIED")
        self.assertNotIn(self.prompt, str(chain_receipt(reopened, "completed")))
        from cro_execution_state import resolve_no_effect
        self.assertFalse(resolve_no_effect(reopened, "crashed", independently_verify=lambda *_: False))
        self.assertTrue(resolve_no_effect(reopened, "crashed", independently_verify=lambda *_: True))
        self.assertEqual(reconcile_attempt(reopened, "crashed", **options), "UNAVAILABLE")


class CompactionTests(unittest.TestCase):
    def setUp(self):
        from test_cro007 import POLICY, STAMP
        from test_cro008 import CompactionTests as DecisionFixture

        self.fixture = DecisionFixture()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.workspace.resolve()
        self.policy, self.stamp = POLICY, STAMP
        self.journal = RecoveryJournal(ExecutionLedger(self.root / "private"))
        self.as_of = datetime.fromisoformat(STAMP)
        self.intent = {
            "schema": "cro.execution.intent.v1", "workspace": str(self.root), "execution": "compaction",
            "task": "fixture", "adapter": "native_compaction", "resource": "owned",
            "operation": "native_compaction", "sensitivity": "private", "input": [],
            "prompt_sha256": None, "settings": None, "budget_seconds": 5,
            "checkpoint_sha256": self.fixture.record["checkpoint"]["state_sha256"],
        }
        self.grant = {"intent_sha256": intent_digest(self.intent), "revoked": False,
                      "expires_at": (self.as_of + timedelta(minutes=1)).isoformat()}

    def invoke(self, messages, **overrides):
        stamp = self.stamp

        class Connection:
            sent = []

            def owns_active_control(self, thread):
                return thread == "owned"

            def send(self, message, _):
                self.sent.append(message)

            def receive(self, _):
                return next(messages, None)

            def recovery_timestamp(self):
                return stamp

        connection = Connection()
        options = dict(intent=self.intent, thread_id="owned", request_id=1, workspace=self.root,
                       policy_sha256=self.policy, snapshot_provider=lambda *_: self.fixture.record,
                       governing_lookup=lambda _: self.grant, available=lambda *_: True,
                       wall_clock=lambda: self.as_of, monotonic=lambda: 0, evidence_basis="controlled",
                       event_matches=lambda request, params: params.get("turnId") == f"turn-{request}",
                       restore_context=lambda *_: True, attest=lambda witness: witness)
        return compact(self.journal, connection, **(options | overrides)), connection.sent

    def event(self, turn):
        return {"method": "item/completed", "params": {"threadId": "owned", "turnId": turn,
                "item": {"type": "contextCompaction", "id": "item"}}}

    def test_compaction_correlated_then_independently_verified(self):
        from cro_checkpoint import workspace_binding
        from cro_observe_store import pseudonym
        import json

        key = b"f" * 32
        result, sent = self.invoke(iter([self.event("stale"), {"id": 1, "result": {}}, self.event("turn-1")]),
                                   observe_key=key)
        self.assertEqual(len(sent), 1)
        self.assertEqual(result["status"], "RECOVERY_VERIFIED")
        self.assertEqual(result["basis"], "controlled")
        self.assertNotIn("restored_state", result)
        history = dict(self.journal.history(workspace_binding(self.root), "compaction"))
        binding = json.loads(history["CHECKPOINT_REVALIDATED"])["lifecycle_reference"]
        self.assertEqual(binding["item"], pseudonym(key, "item", "item"))
        self.assertNotIn("turn-1", str(history))

    def test_ack_only_pauses_and_restart_cannot_redispatch(self):
        from cro_checkpoint import workspace_binding

        result, sent = self.invoke(iter([{"id": 1, "result": {}}]))
        self.assertEqual(len(sent), 1)
        self.assertEqual(result["status"], "PAUSED_AFTER_FAILURE")
        self.journal = RecoveryJournal(ExecutionLedger(self.root / "private"))
        states = [row[0] for row in self.journal.history(workspace_binding(self.root), "compaction")]
        self.assertIn("COMPACTION_ACKNOWLEDGED", states)
        self.assertNotIn("COMPACTION_OBSERVED", states)
        replay, sent = self.invoke(iter([]))
        self.assertEqual(replay["status"], "PAUSED_OR_DUPLICATE")
        self.assertEqual(sent, [])

    def test_unavailable_snapshot_and_operation_blocker_prevent_requests(self):
        result, sent = self.invoke(iter([]), snapshot_provider=lambda *_: None)
        self.assertEqual((result["status"], sent), ("INSUFFICIENT_EVIDENCE", []))
        self.fixture.record["operations"]["approval_pending"] = True
        result, sent = self.invoke(iter([]))
        self.assertEqual((result["status"], sent), ("DEFERRED", []))

    def test_recovery_failure_and_interrupted_journal(self):
        from cro_checkpoint import workspace_binding

        result, _ = self.invoke(iter([{"id": 1, "result": {}}, self.event("turn-1")]),
                                attest=lambda evidence: evidence | {"decisions_preserved": False})
        self.assertEqual(result["status"], "RECOVERY_REQUIRED")
        scope = workspace_binding(self.root)
        states = [row[0] for row in self.journal.history(scope, "compaction")]
        self.assertEqual(states[-3:], ["CONTEXT_RESTORED", "RECOVERY_REQUIRED", "PAUSED_AFTER_FAILURE"])
        self.assertTrue(self.journal.reserve("different-scope", "interrupted", 1))
        for state in ("COMPACTION_RECOMMENDED", "COMPACTION_AUTHORIZED", "COMPACTION_REQUESTED"):
            self.assertTrue(self.journal.append("different-scope", "interrupted", state))
        self.assertEqual(self.journal.reconcile("different-scope", "interrupted",
                                               confirmed_owner_inactive=lambda *_: False), "OWNER_ACTIVITY_UNKNOWN")
        self.assertEqual(self.journal.reconcile("different-scope", "interrupted",
                                               confirmed_owner_inactive=lambda *_: True), "PAUSED_AFTER_FAILURE")


class FollowupTests(unittest.TestCase):
    def test_bound_fallback_preserves_quality_resource_and_accounting(self):
        from cro_execution_state import execute_followup, reserve_followup
        with TemporaryDirectory() as directory:
            ledger = ExecutionLedger(Path(directory) / "private")
            contract = {"side_effects": "repeat-safe", "capabilities": ["verify"],
                        "quality_gates": ["independent"], "independent_review": True}
            outcome = execute_once(ledger, "root", plan={"execution_mode": "LOCAL"},
                                   authorize=lambda _: True, budget=lambda _: True, chain_contract=contract,
                                   dispatch=lambda: {"status": "COMPLETED", "usage": {"output_tokens": 2}},
                                   verify=lambda _: False)
            self.assertEqual(outcome["status"], "QUALITY_REJECTED")
            plan = contract | {"execution_mode": "LOCAL", "followup_kind": "fallback",
                               "selected_resource": "fixture-local", "remaining_budget_ms": 100}
            options = dict(chain="root", execution="followup", parent="root", contract=contract,
                           reason="quality", settings=None, authorize=lambda *_: True, budget=lambda *_: True)
            self.assertFalse(reserve_followup(ledger, **options, followup_plan=plan | {"quality_gates": []}))
            self.assertTrue(reserve_followup(ledger, **options, followup_plan=plan))
            resumed = ExecutionLedger(Path(directory) / "private")
            args = dict(contract=contract, authorize=lambda _: True, budget=lambda _: True,
                        dispatch=lambda: {"status": "COMPLETED", "usage": {"output_tokens": 1}},
                        verify=lambda _: True)
            self.assertEqual(execute_followup(resumed, "followup", **args,
                                              plan=plan | {"selected_resource": "other"})["status"], "BLOCKED")
            self.assertEqual(execute_followup(resumed, "followup", **args, plan=plan)["status"], "VERIFIED")
            self.assertEqual(execute_followup(resumed, "followup", **args, plan=plan)["status"], "DUPLICATE")
            report = chain_receipt(resumed, "root")
            self.assertEqual([row["state"] for row in report["attempts"]], ["QUALITY_REJECTED", "VERIFIED"])
            self.assertEqual(report["attempts_with_usage"], 2)


class ForegroundAuthorizationTests(unittest.TestCase):
    def test_handoff_review_changes_invalidate_authority(self):
        from cro_dispatch import foreground
        from cro_foreground import handoff_digest

        with TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            path = root / "evidence"
            path.write_bytes(b"fixture")
            artifact = {"path": "evidence", "sha256": sha256(b"fixture").hexdigest()}
            task = {"schema": "cro.foreground.v1", "task": "fixture", "workspace": str(root),
                    "adapter": "in_place", "capabilities": ["review"], "budget_seconds": 3,
                    "deliverable": "checked", "quality_gates": ["independent-check"],
                    "independent_review": True, "requested_worker": None, "artifacts": [artifact]}
            intent = {
                "schema": "cro.execution.intent.v1", "workspace": str(root), "task": "fixture",
                "execution": "native-fixture", "adapter": "in_place", "resource": "current-session",
                "operation": "foreground", "sensitivity": "private", "input": [artifact],
                "handoff_sha256": handoff_digest(task), "prompt_sha256": None,
                "settings": None, "budget_seconds": 3,
            }
            grant = {"intent_sha256": intent_digest(intent), "revoked": False,
                     "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()}
            kwargs = dict(workspace=root, ledger=ExecutionLedger(root / "state"),
                          governing_lookup=lambda _: grant, available=lambda *_: True,
                          reviewed=lambda *_: {"quality_accepted": True}, cancelled=lambda: False)
            deliverable = foreground(intent, task, **kwargs)
            self.assertFalse(deliverable["dispatched"])
            receipt = {"handoff_id": deliverable["handoff_id"], "artifact": artifact,
                       "effective": {"model": "claim", "reasoning": "high"}}
            self.assertEqual(foreground(intent, task | {"independent_review": False}, **kwargs)["status"], "BLOCKED")
            accepted = foreground(intent, task, **kwargs, receipt=receipt)
            self.assertEqual(accepted["status"], "VERIFIED")
            self.assertIsNone(accepted["effective"])


class TransportFailureTests(unittest.TestCase):
    def test_inflight_cancel_and_closed_pipe(self):
        from cro_app_transport import WorkerCancelled

        with TemporaryDirectory() as directory:
            root = Path(directory)
            executable = root / "mock-codex"
            executable.write_text(f"#!{sys.executable}\n" + """import json,sys
for line in sys.stdin:
    row=json.loads(line)
    if row.get("method")=="initialize":
        print(json.dumps({"id":row["id"], "result":{}}),flush=True)
    elif row.get("method")=="thread/start":
        break
""")
            executable.chmod(0o700)
            cancel = False
            with AppTransport(executable, root, deadline=monotonic()+3, activated_worker=True,
                              cancelled=lambda: cancel) as transport:
                cancel = True
                with self.assertRaises(WorkerCancelled):
                    transport.receive(monotonic()+1)
                cancel = False
                with self.assertRaisesRegex(OSError, "pipe closed"):
                    transport.request("thread/start", {"cwd": str(root.resolve()), "ephemeral": True,
                                      "sandbox": "read-only", "approvalPolicy": "never", "model": "fixture",
                                      "config": {"model_reasoning_effort": "medium"}}, monotonic()+2)
            self.assertIsNotNone(transport.process.poll())
            self.assertTrue(transport.process.stdin.closed)
