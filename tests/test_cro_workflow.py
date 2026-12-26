"""Focused offline regressions for the opt-in workflow path."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins/cro/tools"))
from cro_active_runtime import PublicWorkerTransport, DISABLED, PROFILE
from cro_app_transport import AppTransport
from cro_execution_state import ExecutionLedger, accept_stage_result, reconcile_attempt
from cro_observe_store import atomic_write
from cro_workflow import (TASK, default_policy, digest, encode, execution_id,
                          plan_stage, run_stage, validate_policy)


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.addCleanup((folder := TemporaryDirectory()).cleanup)
        root = Path(folder.name).resolve()
        self.state, self.workspace = root / "state", root / "workspace"
        self.state.mkdir(mode=0o700)
        self.workspace.mkdir(mode=0o700)
        self.source = self.workspace / "artifact.json"
        self.source.write_bytes(b'{"count":3,"extra":true}')
        self.task = {"schema": TASK, "workflow": "workflow", "id": "stage", "kind": "artifact_projection",
                     "objective": "Read the record count", "inputs": ["artifact.json"], "dependencies": {},
                     "skills": [], "signals": [], "sensitivity": "restricted", "result_keys": ["/count"],
                     "requires_review": False, "owner_effort": None}
        self.policy = default_policy() | {"mode": "active"}
        self.configure(self.policy)

    def configure(self, policy):
        atomic_write(self.state / "workflow-policy.json", encode(validate_policy(policy)))

    def approval(self, task=None):
        plan, _ = plan_stage(task or self.task, self.policy, self.workspace)
        return digest(encode(plan))

    @staticmethod
    def grant(intent_hash):
        return {"intent_sha256": intent_hash, "revoked": False, "allow_codex_transfer": True,
                "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()}

    def test_local_once_even_with_concurrent_requests(self):
        approval = self.approval()
        with patch("cro_workflow.dispatch_model") as model_dispatch:
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(lambda _: run_stage(self.state, self.workspace, self.task, approval), range(2)))
        model_dispatch.assert_not_called()
        self.assertEqual(sorted(result["status"] for result in results), ["DUPLICATE", "VERIFIED"])
        accepted = next(result for result in results if result["status"] == "VERIFIED")
        self.assertEqual(accepted["dispatch"]["result"], {"/count": 3})
        self.assertFalse(accepted["benefit_verified"])

    def test_mode_and_input_changes_invalidate_approval(self):
        approval = self.approval()
        self.configure(self.policy | {"mode": "observe"})
        self.assertEqual(run_stage(self.state, self.workspace, self.task, approval)["status"], "OBSERVE")
        self.configure(self.policy)
        self.source.write_bytes(b'{"count":4}')
        self.assertEqual(run_stage(self.state, self.workspace, self.task, approval)["status"], "BLOCKED")
        self.assertFalse((self.state / "workflow-ledger").exists())

    def test_symlinks_and_model_policy_are_rejected(self):
        (self.workspace / "alias.json").symlink_to(self.source)
        with self.assertRaises(OSError):
            self.approval(self.task | {"inputs": ["alias.json"]})
        for override in ({"default_model": "gpt-6.3-astra"}, {"max_effort": "max"}, {"allow_models": ["gpt-6.3-astra"]}):
            with self.assertRaises(ValueError):
                validate_policy(self.policy | override)

    def test_planner_uses_stage_requirements_and_respects_owner_effort(self):
        task = self.task | {"kind": "interpretation", "sensitivity": "public"}
        for kind, signals, override, level in (
                ("interpretation", [], None, "low"), ("implementation", [], None, "medium"),
                ("implementation", ["interacting_constraints"], None, "high"),
                ("interpretation", [], "xhigh", "xhigh")):
            plan, _ = plan_stage(task | {"kind": kind, "signals": signals, "owner_effort": override},
                                 self.policy, self.workspace)
            self.assertEqual(plan["settings"], {"model": "gpt-6.2-sol", "reasoning": level})
        restricted = task | {"sensitivity": "unattributed"}
        self.assertEqual(run_stage(self.state, self.workspace, restricted, self.approval(restricted))["status"], "BLOCKED")

    def test_unreviewed_or_uncertain_stages_do_not_unlock_dependencies(self):
        initial = self.task | {"requires_review": True}
        self.assertEqual(run_stage(self.state, self.workspace, initial, self.approval(initial))["status"], "REVIEW_REQUIRED")
        expected_result = digest(encode({"/count": 3}))
        later = self.task | {"id": "later", "dependencies": {"stage": expected_result}}
        self.assertEqual(run_stage(self.state, self.workspace, later, self.approval(later))["reason"], "dependency_unverified")
        ledger = ExecutionLedger(self.state / "workflow-ledger")
        status = reconcile_attempt(ledger, execution_id(digest(bytes(str(self.workspace), "utf-8")), initial),
                                   owner_inactive=lambda _: True, independently_accept=lambda *_: True)
        self.assertEqual(status, "REVIEW_REQUIRED")
        execution = execution_id(digest(bytes(str(self.workspace), "utf-8")), initial)
        self.assertFalse(accept_stage_result(ledger, execution, "0" * 64, independently_review=lambda *_: True))
        self.assertTrue(accept_stage_result(ledger, execution, expected_result, independently_review=lambda *_: True))
        self.assertEqual(run_stage(self.state, self.workspace, later, self.approval(later))["status"], "VERIFIED")

    def test_known_bad_result_escalates_once_but_unknown_settings_stay_unknown(self):
        self.policy |= {"allow_escalation": True, "worker": {"binary": "/fixture", "sha256": "a" * 64}}
        self.configure(self.policy)
        task = self.task | {"kind": "interpretation", "sensitivity": "public"}
        calls = []
        result_digest = digest(encode({"/count": 3}))

        def receipt(_state, _policy, _task, _payloads, settings, _approval, *, deadline, grant, repair=False):
            calls.append(settings["reasoning"])
            return {"status": "COMPLETED", "configured": settings, "turn_accepted": True,
                    "result_contract_passed": repair, "effective": None,
                    "result_sha256": result_digest if repair else None}

        with patch("cro_workflow.dispatch_model", side_effect=receipt):
            result = run_stage(self.state, self.workspace, task, self.approval(task), governing_lookup=self.grant)
        self.assertEqual(calls, ["low", "medium"])
        self.assertEqual(result["status"], "SETTINGS_UNVERIFIED")
        self.assertIsNone(result["dispatch"]["effective"])
        self.assertTrue(accept_stage_result(ExecutionLedger(self.state / "workflow-ledger"),
                                            result["escalation"]["execution"], result_digest,
                                            independently_review=lambda *_: True))
        dependent = self.task | {"id": "after-repair", "dependencies": {"stage": result_digest}}
        self.assertEqual(run_stage(self.state, self.workspace, dependent, self.approval(dependent))["status"], "VERIFIED")

    def test_timeout_is_never_retried(self):
        self.policy |= {"allow_escalation": True, "worker": {"binary": "/fixture", "sha256": "a" * 64}}
        self.configure(self.policy)
        task = self.task | {"kind": "interpretation", "sensitivity": "public"}
        with patch("cro_workflow.dispatch_model", return_value={"status": "TIMEOUT"}) as dispatch:
            for state in ("TIMEOUT", "DUPLICATE"):
                self.assertEqual(run_stage(self.state, self.workspace, task, self.approval(task),
                                           governing_lookup=self.grant)["status"], state)
        dispatch.assert_called_once()

    def test_plan_hash_does_not_authorize_codex_transfer(self):
        self.policy |= {"worker": {"binary": "/fixture", "sha256": "a" * 64}}
        self.configure(self.policy)
        task = self.task | {"kind": "interpretation", "sensitivity": "public"}
        with patch("cro_workflow.dispatch_model") as dispatch:
            self.assertEqual(run_stage(self.state, self.workspace, task, self.approval(task))["reason"],
                             "trusted_host_or_release_profile")
            self.assertEqual(run_stage(self.state, self.workspace, task, self.approval(task),
                                       governing_lookup=lambda _: None)["reason"], "host_grant_required")
            with patch("cro_workflow.installed_restricted", return_value=True):
                self.assertEqual(run_stage(self.state, self.workspace, task, self.approval(task),
                                           governing_lookup=self.grant)["reason"], "trusted_host_or_release_profile")
            dispatch.assert_not_called()

    def test_enabled_hooks_prevent_worker_activation(self):
        transport = object.__new__(PublicWorkerTransport)
        transport.workspace = self.workspace
        config = {"features": dict.fromkeys(DISABLED, False), "web_search": "disabled",
                  "agents": {"enabled": False}, "skills": {"bundled": {"enabled": False}},
                  "default_permissions": PROFILE,
                  "permissions": {PROFILE: {"filesystem": {":minimal": "read"}, "network": {"enabled": False}}}}
        hooks = {"data": [{"cwd": str(self.workspace), "hooks": [{"enabled": True}]}]}
        transport.activated_worker = False
        with patch.object(transport, "_request", side_effect=[{"config": config}, hooks]) as rpc:
            self.assertEqual(transport.preflight({"model": "gpt-6.2-sol", "reasoning": "low"}, 10),
                             "ambient_or_unattributed_managed_hooks")
        self.assertFalse(transport.activated_worker)
        self.assertEqual([call.args[0] for call in rpc.call_args_list], ["config/read", "hooks/list"])

    def test_bound_prompt_checked_at_turn_boundary(self):
        transport = object.__new__(PublicWorkerTransport)
        transport.checked_settings = {"model": "gpt-6.2-sol", "reasoning": "low"}
        transport.governing_check = lambda: True
        transport.approved_prompt_sha256 = digest(b"approved prompt")
        transport.isolated_thread = True
        with patch.object(transport, "_request") as rpc:
            with self.assertRaisesRegex(ValueError, "does not match"):
                transport.request("turn/start", {"model": "gpt-6.2-sol", "effort": "low",
                                                  "input": [{"text": "outdated prompt"}]}, 10)
        rpc.assert_not_called()

    def test_native_worker_that_omits_isolation_receipt_cannot_send_turn(self):
        transport = object.__new__(PublicWorkerTransport)
        transport.workspace = self.workspace
        transport.checked_settings = {"model": "gpt-6.2-sol", "reasoning": "low"}
        transport.governing_check = lambda: True
        transport.isolated_thread = False
        response = {"cwd": str(self.workspace), "approvalPolicy": "never", "instructionSources": [],
                    "activePermissionProfile": {"id": PROFILE, "extends": None},
                    "sandbox": {"type": "readOnly", "networkAccess": False}}
        with patch.object(AppTransport, "request", return_value=response) as rpc:
            with self.assertRaisesRegex(ValueError, "isolation or permission profile"):
                transport.request("thread/start", {"model": "gpt-6.2-sol", "config": {"model_reasoning_effort": "low"}}, 10)
            with self.assertRaisesRegex(ValueError, "isolated thread was not verified"):
                transport.request("turn/start", {"model": "gpt-6.2-sol", "effort": "low"}, 10)
        rpc.assert_called_once()


if __name__ == "__main__":
    unittest.main()
