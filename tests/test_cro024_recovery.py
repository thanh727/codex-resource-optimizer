"""Verify recovery using the real collector and isolated Codex state."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest

import test_cro009 as baseline
from cro_lifecycle_health import MAX_AGE_SECONDS, RECEIPT, inspect
from cro_lifecycle_recovery import start_refresh
from cro_observe import ADAPTER_REVISION, tick
from cro_observe_store import atomic_write, connect, set_setting
from cro_runtime_hook import VERSION, handle


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.state = self.root / "observe"
        self.home = self.root / "codex"
        self.registry = self.root / "registry"
        for directory in (self.state, self.home, self.registry):
            directory.mkdir(mode=0o700)
        self.activation()
        baseline.runtime.prepare_global(self.registry, self.state, self.home)
        self.config = json.loads((self.registry / "runtime.json").read_bytes())

    def activation(self, phase="active"):
        atomic_write(self.state / "enabled", b"enabled\n")
        atomic_write(self.state / "deployment.json", json.dumps({
            "version": VERSION, "phase": phase, "attempt": "recovery-fixture",
        }).encode())

    def event(self, identity, *, agent=False):
        fields = {"session_id": identity, "cwd": str(self.root)}
        if agent:
            return fields | {"hook_event_name": "SubagentStart", "agent_id": "fixture-agent"}
        return fields | {"hook_event_name": "SessionStart", "source": "startup"}

    def signal(self, identity, *, agent=False):
        return handle(self.event(identity, agent=agent), self.registry, self.config)

    def test_missing_receipt_starts_observe_and_activates(self):
        self.assertEqual(inspect(self.state)[1], "receipt_missing")
        self.assertEqual(self.signal("session")["systemMessage"], "CRO-FIRST is activated.")
        self.assertTrue((self.state / "observe.sqlite3").exists())
        self.assertEqual(inspect(self.state)[1], "clean_scan")

    def test_stale_and_future_clock_receipts_are_replaced(self):
        for offset, reason in ((-MAX_AGE_SECONDS - 1, "receipt_stale"), (3600, "clock_discontinuity")):
            with self.subTest(reason=reason):
                (self.state / "collector-refresh-at").unlink(missing_ok=True)
                tick(self.state, self.home)
                receipt = self.state / RECEIPT
                record = json.loads(receipt.read_bytes())
                record["completed_at"] = int(time.time()) + offset
                atomic_write(receipt, json.dumps(record).encode())
                self.assertEqual(inspect(self.state)[1], reason)
                output = self.signal(reason, agent=True)
                self.assertNotIn("systemMessage", output)
                self.assertEqual(output["hookSpecificOutput"]["hookEventName"], "SubagentStart")
                self.assertEqual(inspect(self.state)[1], "clean_scan")

    def test_bad_records_are_counted_then_next_clean_scan_recovers(self):
        from cro_observe_ingest import MAX_LINE

        folder = self.home / "sessions"
        folder.mkdir(mode=0o700)
        path = folder / "rollout-2026-01-01T00-01-00-586b9907-34ac-45c0-b39c-fa7be287f281.jsonl"
        path.write_bytes(b"{invalid-fixture}\n" + b"x" * (MAX_LINE + 4) + b"\n")
        stats = tick(self.state, self.home)
        self.assertEqual(stats["rejections"], {"oversized": 1, "unparseable": 1})
        self.assertEqual(inspect(self.state), (None, "data_rejected"))
        self.assertEqual(self.signal("after-degraded")["systemMessage"], "CRO-FIRST is activated.")
        self.assertEqual(inspect(self.state)[1], "clean_scan")
        self.assertNotIn("invalid-fixture", (self.state / RECEIPT).read_text())

    def test_failed_collector_can_recover_without_manually_starting_it(self):
        with connect(self.state) as db, db:
            set_setting(db, "first_day", "bad-test-fixture")
            set_setting(db, "adapter_revision", ADAPTER_REVISION)
        output = self.signal("same-session")
        self.assertEqual(output["systemMessage"], "CRO-FIRST is unavailable.")
        self.assertEqual(inspect(self.state)[1], "collector_error")
        with connect(self.state) as db, db:
            db.execute("DELETE FROM settings WHERE key='first_day'")
        atomic_write(self.state / "collector-refresh-at", str(time.time() - 60).encode())
        self.assertEqual(self.signal("same-session")["systemMessage"], "CRO-FIRST is activated.")

    def test_unenrolled_source_and_invalid_receipt_fail_closed(self):
        for state in ("pending", "disabled", "invalid"):
            with self.subTest(state=state):
                self.activation("pending" if state == "pending" else "active")
                if state == "disabled":
                    (self.state / "enabled").unlink()
                elif state == "invalid":
                    atomic_write(self.state / RECEIPT, b"{")
                result = self.signal(state)
                self.assertNotEqual(result.get("systemMessage"), "CRO-FIRST is activated.")
                self.assertFalse((self.state / "collector-refresh-at").exists())

    def test_parallel_refresh_admits_one_process(self):
        def refresh(_):
            try:
                reason, process = start_refresh(self.state, self.home)
            except BlockingIOError:
                return "coalesced"
            if process is not None:
                self.assertEqual(process.wait(timeout=12), 0)
            return reason

        with ThreadPoolExecutor(max_workers=6) as executor:
            results = list(executor.map(refresh, range(12)))
        self.assertEqual(results.count("started"), 1)
        self.assertEqual(inspect(self.state)[1], "clean_scan")
        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(lambda i: self.signal(f"parallel-{i}", agent=i % 2), range(8)))
        for index, result in enumerate(results):
            self.assertIn("hookSpecificOutput", result)
            if index % 2:
                self.assertNotIn("systemMessage", result)
