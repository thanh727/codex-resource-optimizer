"""Run CLI execution paths without starting a model."""

from pathlib import Path
from tempfile import TemporaryDirectory
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins/cro/tools"))
from cro_execution import cli_request, run_cli


class CLITests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.binary = self.root / "mock-codex"
        self.options = {
            "workspace": self.root, "prompt": "fixture prompt", "model": "fixture",
            "reasoning": "medium", "timeout": 3, "authorize": lambda *_: True,
            "cancelled": lambda: False,
        }

    def script(self, body):
        self.binary.write_text(f"#!{sys.executable}\n" + body)
        self.binary.chmod(0o700)

    def run_fixture(self, **overrides):
        return run_cli(self.binary, **(self.options | overrides))

    def test_flags_prompt_and_unknown_effective_settings(self):
        self.script("""import json, sys
assert '--ephemeral' in sys.argv and '--json' in sys.argv
assert sys.argv[sys.argv.index('--model') + 1] == 'fixture'
assert 'model_reasoning_effort="medium"' in sys.argv
assert sys.stdin.read() == 'fixture prompt'
print(json.dumps({'type':'item.completed','item':{'type':'agent_message','text':'ok'}}))
print(json.dumps({'type':'turn.completed','usage':{'input_tokens':15,'output_tokens':2}}))
""")
        result = self.run_fixture()
        self.assertEqual(result["status"], "COMPLETED")
        self.assertEqual(result["answer"], "ok")
        self.assertEqual(result["usage"], {"input_tokens": 15, "output_tokens": 2})
        self.assertIsNone(result["effective"])
        self.assertIsNone(result["quality"])

    def test_authorization_and_missing_runtime(self):
        self.assertEqual(self.run_fixture(authorize=lambda *_: False)["status"], "BLOCKED")
        self.assertEqual(self.run_fixture()["status"], "UNAVAILABLE")
        with self.assertRaises(ValueError):
            cli_request(self.binary, model="--bad", reasoning="medium")

    def test_timeout_and_cancellation(self):
        self.script("import time\ntime.sleep(30)\n")
        self.assertEqual(self.run_fixture(timeout=0.05)["status"], "TIMEOUT")
        polls = iter((False, False, True))
        self.assertEqual(self.run_fixture(cancelled=lambda: next(polls, True))["status"], "CANCELLED")

    def test_malformed_and_excessive_output(self):
        self.script("print('not JSON')\n")
        self.assertEqual(self.run_fixture()["status"], "RECOVERY_REQUIRED")
        self.script("print('x' * (600 * 1024))\n")
        self.assertEqual(self.run_fixture()["status"], "RECOVERY_REQUIRED")


class NativeCompactionTests(unittest.TestCase):
    def setUp(self):
        from test_cro008 import CompactionTests
        self.fixture = CompactionTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def execute(self, messages, *, authorized=True, activated=True):
        from test_cro007 import POLICY, STAMP
        from cro_native_compaction import run

        class Transport:
            sent = None

            def owns_active_control(self, thread_id):
                return activated and thread_id == "owned"

            def send(self, message, deadline):
                self.sent = message

            def receive(self, deadline):
                return next(messages, None)

            def recovery_timestamp(self):
                return STAMP

        transport = Transport()
        result = run(transport, thread_id="owned", request_id=1, snapshot=self.fixture.record,
                     workspace=self.fixture.workspace, policy_sha256=POLICY, as_of=STAMP,
                     authorize=lambda *_: authorized, now=lambda: 0)
        return result, transport.sent

    def test_request_and_completion_notification(self):
        event = {"method": "item/completed", "params": {
            "threadId": "owned", "turnId": "turn", "item": {"id": "item", "type": "contextCompaction"},
        }}
        result, sent = self.execute(iter([event, event, {"id": 1, "result": {}}]))
        self.assertEqual(sent, {"id": 1, "method": "thread/compact/start", "params": {"threadId": "owned"}})
        self.assertEqual(result["status"], "CHECKPOINT_REVALIDATED")
        self.assertEqual(result["restored_state"], self.fixture.record["checkpoint"])

    def test_unsupported_and_missing_completion(self):
        for kwargs in ({"authorized": False}, {"activated": False}):
            result, sent = self.execute(iter([]), **kwargs)
            self.assertEqual(result["status"], "BLOCKED")
            self.assertIsNone(sent)
        result, sent = self.execute(iter([{"id": 1, "result": {}}]))
        self.assertEqual(result["status"], "RECOVERY_REQUIRED")
        self.assertIsNotNone(sent)


class ExecutionLedgerTests(unittest.TestCase):
    def setUp(self):
        from cro_execution_state import ExecutionLedger
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.ledger = ExecutionLedger(Path(directory.name) / "ledger")

    def run_attempt(self, mode, dispatch, **overrides):
        from cro_execution_state import execute_once
        options = dict(plan={"execution_mode": mode}, authorize=lambda _: True, budget=lambda _: True,
                       dispatch=dispatch, verify=lambda _: True)
        return execute_once(self.ledger, "execution-a", **(options | overrides))

    def test_verified_local_result_and_duplicate_attempt(self):
        calls = []

        def dispatch():
            calls.append(True)
            return {"status": "COMPLETED", "answer": "private output"}

        self.assertEqual(self.run_attempt("LOCAL", dispatch)["status"], "VERIFIED")
        self.assertEqual(self.run_attempt("LOCAL", dispatch)["status"], "DUPLICATE")
        self.assertEqual(calls, [True])
        history = self.ledger.history("execution-a")
        self.assertEqual([row["state"] for row in history],
                         ["PLANNED", "AUTHORIZED", "DISPATCHED", "RUNNING", "COMPLETED", "VERIFIED"])
        self.assertNotIn("private output", str(history))

    def test_unknown_worker_identity_prevents_acceptance(self):
        result = self.run_attempt("DELEGATE", lambda: {
            "status": "COMPLETED", "requested": {"model": "fixture"}, "effective": None,
        })
        self.assertEqual(result["status"], "SETTINGS_UNVERIFIED")

    def test_budget_gate_prevents_dispatch(self):
        result = self.run_attempt("LOCAL", lambda: self.fail("unexpected dispatch"), budget=lambda _: False)
        self.assertEqual(result["status"], "BUDGET_BLOCKED")


class AppWorkerTests(unittest.TestCase):
    def execute(self, *, model="fixture", events=()):
        from cro_app_worker import run
        calls = []
        notifications = iter(events)

        class Transport:
            activated_worker = True

            def request(self, name, params, deadline):
                calls.append((name, params))
                if name == "thread/start":
                    return {"thread": {"id": "owned"}, "model": model, "reasoningEffort": "medium"}
                return {"turn": {"id": "turn"}}

            def receive(self, deadline):
                return next(notifications, None)

            def close(self):
                calls.append(("close", {}))

        with TemporaryDirectory() as workspace:
            output = run(Transport(), workspace=workspace, prompt="fixture", model="fixture",
                         reasoning="medium", timeout=1, authorize=lambda *_: True, cancelled=lambda: False)
        return output, calls

    def test_correlated_completion_and_configured_settings(self):
        output, calls = self.execute(events=[
            {"method": "turn/completed", "params": {"threadId": "unrelated", "turn": {"id": "turn", "status": "failed"}}},
            {"method": "item/completed", "params": {"threadId": "owned", "turnId": "turn",
                                                   "item": {"type": "agentMessage", "text": "ok"}}},
            {"method": "turn/completed", "params": {"threadId": "owned", "turn": {"id": "turn", "status": "completed"}}},
        ])
        self.assertEqual(output["status"], "COMPLETED")
        self.assertEqual(output["answer"], "ok")
        self.assertIsNone(output["effective"])
        self.assertEqual([name for name, _ in calls], ["thread/start", "turn/start", "close"])

    def test_delta_stream_longer_than_old_notification_limit(self):
        params = {"threadId": "owned", "turnId": "turn"}
        events = [{"method": "item/reasoning/summaryTextDelta", "params": params}] * 1200
        events.extend((
            {"method": "thread/tokenUsage/updated", "params": params | {
                "tokenUsage": {"total": {"inputTokens": 150, "outputTokens": 40}}}},
            {"method": "item/completed", "params": params | {"item": {"type": "agentMessage", "text": "result"}}},
            {"method": "turn/completed", "params": params | {"turn": {"id": "turn", "status": "completed"}}},
        ))
        receipt, calls = self.execute(events=events)
        self.assertEqual(receipt["status"], "COMPLETED")
        self.assertEqual(receipt["native_event_count"], 1203)
        self.assertEqual(receipt["usage"]["inputTokens"], 150)
        self.assertEqual(receipt["answer"], "result")
        self.assertNotIn("turn/interrupt", [name for name, _ in calls])

    def test_settings_mismatch_prevents_prompt_dispatch(self):
        output, calls = self.execute(model="substitute")
        self.assertEqual(output["status"], "SETTINGS_MISMATCH")
        self.assertEqual([name for name, _ in calls], ["thread/start", "close"])

    def test_missing_completion_interrupts_owned_turn(self):
        output, calls = self.execute()
        self.assertEqual(output["status"], "RECOVERY_REQUIRED")
        self.assertEqual(calls[-2], ("turn/interrupt", {"threadId": "owned", "turnId": "turn"}))


class ReportTests(unittest.TestCase):
    def test_latest_state_and_unavailable_source(self):
        from cro_execution_state import ExecutionLedger
        from cro_orchestration_report import report
        with TemporaryDirectory() as directory:
            root = Path(directory)
            ledger = ExecutionLedger(root / "execution")
            ledger.append("run", None, "PLANNED")
            ledger.append("run", "PLANNED", "BLOCKED")
            result = report(root / "execution", root / "absent", "fixture", cohort="controlled")
            self.assertEqual(result["execution_latest_states_in_store"], {"BLOCKED": 1})
            self.assertIsNone(result["cee_delivery"])
            self.assertIsNone(result["execution_chain_resources"])
