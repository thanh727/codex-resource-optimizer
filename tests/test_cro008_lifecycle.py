from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins/cro/tools"))
from cro_lifecycle import hook_configuration, project_hook, record_hook


class LifecycleTests(unittest.TestCase):
    def test_projection_deduplication_and_supported_registration(self):
        payload = {"hook_event_name": "SessionStart", "source": "resume", "session_id": "session-a",
                   "cwd": "/private/workspace", "transcript_path": "/private/transcript"}
        self.assertEqual(project_hook(payload),
                         {"event": "SessionStart", "source": "resume", "session": "session-a", "turn": None})
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            self.assertTrue(record_hook(root, payload))
            self.assertFalse(record_hook(root, payload))
            self.assertTrue(record_hook(root, payload | {"source": "startup"}))
            hooks = hook_configuration(sys.executable, Path(__file__), root, {"sessionStart", "postCompact"})
            self.assertEqual(set(hooks["hooks"]), {"SessionStart", "PostCompact"})

    def test_hook_malformed_input_does_not_interfere_with_runtime(self):
        handler = Path(__file__).resolve().parents[1] / "plugins/cro/tools/cro_lifecycle.py"
        with tempfile.TemporaryDirectory() as temporary:
            result = subprocess.run([sys.executable, str(handler), temporary], input=b"malformed",
                                    capture_output=True, timeout=3, check=True)
            self.assertEqual((result.stdout, result.stderr), (b"", b""))


class ForegroundTests(unittest.TestCase):
    def test_local_handoff_and_required_acceptance(self):
        from hashlib import sha256
        from cro_execution_state import ExecutionLedger
        from cro_foreground import execute_local
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            (root / "fixture").write_bytes(b"evidence")
            document = {"schema": "cro.foreground.v1", "task": "fixture-task", "workspace": str(root),
                        "adapter": "local_verify_artifacts", "capabilities": ["artifact-verification"],
                        "budget_seconds": 1, "deliverable": "artifact-verification-receipt",
                        "quality_gates": ["independent-check"], "independent_review": True,
                        "requested_worker": None, "artifacts": [
                            {"path": "fixture", "sha256": sha256(b"evidence").hexdigest()}
                        ]}
            ledger = ExecutionLedger(root / "state")
            options = {"authorize": lambda _: True, "verify": lambda *_: True, "cancelled": lambda: False}
            self.assertEqual(execute_local(document, root, ledger, **options)["status"], "VERIFIED")
            self.assertEqual(execute_local(document, root, ledger, **options)["status"], "DUPLICATE")
            self.assertEqual(execute_local(document | {"task": "rejected"}, root, ledger,
                                           **(options | {"verify": lambda *_: False}))["status"],
                             "QUALITY_REJECTED")

    def test_followup_requires_known_failure_auth_and_immutable_contract(self):
        from cro_execution_state import ExecutionLedger, execute_once, reserve_followup
        with tempfile.TemporaryDirectory() as temporary:
            ledger = ExecutionLedger(Path(temporary) / "state")
            contract = {"side_effects": "repeat-safe", "capabilities": ["verify"],
                        "quality_gates": ["independent"]}
            self.assertEqual(execute_once(
                ledger, "root", plan={"execution_mode": "LOCAL"}, authorize=lambda _: True,
                budget=lambda _: True, dispatch=lambda: {"status": "COMPLETED"},
                verify=lambda _: False, chain_contract=contract,
            )["status"], "QUALITY_REJECTED")
            options = {"chain": "root", "execution": "second", "parent": "root", "contract": contract,
                       "reason": "quality-rejection", "settings": None, "authorize": lambda *_: True,
                       "budget": lambda *_: True}
            self.assertFalse(reserve_followup(ledger, **(options | {"authorize": lambda *_: False})))
            self.assertFalse(reserve_followup(ledger, **(options | {"contract": contract | {"quality_gates": []}})))
            self.assertTrue(reserve_followup(ledger, **options))
            self.assertFalse(reserve_followup(ledger, **options))
            from cro_execution_state import execute_followup
            calls = []
            def dispatch():
                calls.append("ran")
                return {"status": "COMPLETED", "usage": {"input_tokens": 1}}
            attempt = {"contract": contract, "plan": {"execution_mode": "LOCAL"},
                       "authorize": lambda _: True, "budget": lambda _: True,
                       "dispatch": dispatch, "verify": lambda _: True}
            self.assertEqual(execute_followup(ledger, "unknown", **attempt)["status"], "BLOCKED")
            self.assertEqual(execute_followup(ledger, "second", **attempt)["status"], "VERIFIED")
            self.assertEqual(execute_followup(ledger, "second", **attempt)["status"], "DUPLICATE")
            self.assertEqual(calls, ["ran"])

    def test_production_reporting_excludes_controlled_store(self):
        from cro_orchestration_report import production_snapshot
        payload = {"hook_event_name": "Stop", "session_id": "secret-session", "turn_id": "turn-a"}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            controlled = root / "controlled"
            controlled.mkdir(mode=0o700)
            record_hook(controlled, payload)
            self.assertIsNone(production_snapshot(root)["lifecycle"])
            production = root / "orchestration-production"
            production.mkdir(mode=0o700)
            record_hook(production, payload)
            report = production_snapshot(root)
            self.assertEqual(report["lifecycle"], {"Stop": 1})
            self.assertNotIn("secret-session", str(report))
            self.assertIsNone(report["execution_attempts"])

    def test_revalidation_is_not_restoration(self):
        from cro_native_compaction import verify_restoration
        result = {"status": "CHECKPOINT_REVALIDATED", "turn_id": "turn",
                  "restored_state": {"state_sha256": "a" * 64}}
        paused = []
        failed = verify_restoration(result, restore_context=lambda *_: True,
                                    attest=lambda expected: expected | {"approvals_preserved": False},
                                    pause=paused.append)
        self.assertEqual(failed["status"], "RECOVERY_REQUIRED")
        self.assertEqual(paused, ["a" * 64])
        passed = verify_restoration(result, restore_context=lambda *_: True,
                                    attest=lambda expected: expected, pause=paused.append)
        self.assertEqual(passed["status"], "RECOVERY_VERIFIED")

    def test_occurrences_preserve_repeated_resumes_and_passive_forks(self):
        from cro_lifecycle import reconcile_notification
        import sqlite3
        from contextlib import closing
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            payload = {"hook_event_name": "SessionStart", "session_id": "thread", "source": "resume"}
            self.assertTrue(record_hook(root, payload, occurrence="resume-1"))
            self.assertFalse(record_hook(root, payload, occurrence="resume-1"))
            self.assertTrue(record_hook(root, payload, occurrence="resume-2"))
            note = {"method": "thread/started", "params": {"thread": {"id": "child", "forkedFromId": "parent"}}}
            self.assertTrue(reconcile_notification(root, note, occurrence="fork-1"))
            self.assertFalse(reconcile_notification(root, note, occurrence="fork-1"))
            with closing(sqlite3.connect(root / "lifecycle.sqlite")) as db:
                self.assertEqual(db.execute("SELECT count(*) FROM lifecycle_events").fetchone()[0], 3)
                fork = db.execute("SELECT record FROM lifecycle_events WHERE record LIKE '%fork-1%'").fetchone()[0]
            self.assertIn('"source":"fork"', fork)
            self.assertNotIn('"parent"', fork)

    def test_daily_lifecycle_uses_local_calendar_window(self):
        from cro_orchestration_report import production_snapshot
        import sqlite3
        from contextlib import closing
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            store = root / "orchestration-production"
            store.mkdir(mode=0o700)
            for i in range(3):
                record_hook(store, {"hook_event_name": "Stop", "session_id": "thread"}, occurrence=str(i))
            with closing(sqlite3.connect(store / "lifecycle.sqlite")) as db, db:
                for i, stamp in enumerate(("2026-12-19 16:59:59", "2026-12-19 17:00:00", "2026-12-20 17:00:00")):
                    db.execute("UPDATE lifecycle_events SET recorded_at=? WHERE rowid=?", (stamp, i+1))
            result = production_snapshot(root, day="2026-12-20")
            self.assertEqual(result["lifecycle"], {"Stop": 3})
            self.assertEqual(result["daily_activity"]["lifecycle"], {"Stop": 1})
            self.assertIsNone(result["daily_activity"]["execution_attempts"])

    def test_native_handoff_uses_independent_settings_and_quality_witness(self):
        from hashlib import sha256
        from cro_foreground import accept_native_receipt, native_handoff
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            (root / "fixture").write_bytes(b"evidence")
            artifact = {"path": "fixture", "sha256": sha256(b"evidence").hexdigest()}
            settings = {"model": "fixture", "reasoning": "medium"}
            task = {"schema": "cro.foreground.v1", "task": "native-task", "workspace": str(root),
                    "adapter": "native_agent", "capabilities": ["review"], "budget_seconds": 10,
                    "deliverable": "review", "quality_gates": ["independent-check"],
                    "independent_review": True, "requested_worker": settings, "artifacts": [artifact]}
            proposal = native_handoff(task, root, selected_resource="agent")
            self.assertFalse(proposal["dispatched"])
            receipt = {"handoff_id": proposal["handoff_id"], "artifact": artifact, "effective": settings}
            options = {"selected_resource": "agent", "receipt": receipt, "authorize": lambda _: True}
            missing = accept_native_receipt(task, root, **options, review=lambda *_: {"quality_accepted": True})
            self.assertEqual(missing["status"], "SETTINGS_UNVERIFIED")
            verified = accept_native_receipt(task, root, **options,
                                            review=lambda *_: {"quality_accepted": True, "verified_effective": settings})
            self.assertEqual(verified["status"], "VERIFIED")
            image = native_handoff(task | {"adapter": "native_imagegen", "requested_worker": None},
                                   root, selected_resource="imagegen")
            self.assertFalse(image["dispatched"])

    def test_isolated_registration_collision_and_reversal(self):
        from cro_lifecycle import register_isolated, unregister_isolated
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            config = {"hooks": {"Stop": []}}
            digest = register_isolated(root, config)
            initial = (root / "hooks.json").read_bytes()
            with self.assertRaises(FileExistsError):
                register_isolated(root, {"hooks": {"SessionEnd": []}})
            self.assertEqual((root / "hooks.json").read_bytes(), initial)
            with self.assertRaises(ValueError):
                unregister_isolated(root, "a" * 64)
            self.assertEqual((root / "hooks.json").read_bytes(), initial)
            unregister_isolated(root, digest)
            self.assertFalse((root / "hooks.json").exists())
