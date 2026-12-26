"""Global lifecycle correlation and observer cursor regression fixtures."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "plugins/cro/tools"))
from cro_lifecycle import record_enrolled_hook
from cro_lifecycle_reconcile import coverage, drain_hooks
from cro_observe_store import connect, insert, pseudonym, secret


class GlobalLifecycleTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name).resolve()
        self.spool = self.home / "orchestration-production"
        self.spool.mkdir(mode=0o700)
        self.key = secret(self.home)
        self.now = datetime(2026, 12, 20, tzinfo=timezone.utc)

    def hook(self, occurrence, *, event="Interrupt", workspace="/private/work", turn="turn"):
        return record_enrolled_hook(self.spool, {"hook_event_name": event, "session_id": "session",
                                                "turn_id": turn, "cwd": workspace, "source": "resume"},
                                    occurrence=occurrence)

    def passive(self, db, *, workspace="/private/work", turn="turn", status="interrupted"):
        identity = pseudonym(self.key, "event", f"{workspace}/{turn}/{status}")
        return insert(db, identity, self.now, pseudonym(self.key, "session", "session"),
                      pseudonym(self.key, "project", workspace), pseudonym(self.key, "turn", turn),
                      "turn", {"status": status})

    def test_out_of_order_exact_interrupt_and_workspace_isolation(self):
        self.hook("interrupt")
        with connect(self.home) as db, db:
            self.assertEqual(drain_hooks(db, self.spool)["accepted"], 1)
            self.assertEqual(coverage(db)["hook_only"], 1)
            self.assertEqual(self.passive(db, workspace="/another"), 1)
            self.assertEqual(coverage(db)["correlated"], 0)
            self.assertEqual(self.passive(db), 1)
            self.assertEqual(self.passive(db), 0)
            self.assertEqual(coverage(db)["correlated"], 1)
            self.assertEqual(coverage(db)["passive_only"], 1)
            scoped = coverage(db, pseudonym(self.key, "project", "/another"))
            self.assertEqual(scoped["sources"], {"observer": 1})
            self.assertNotIn("/private/work", str(list(db.execute("SELECT * FROM lifecycle_evidence"))))

    def test_cursor_rolls_back_with_evidence_and_restart_replays(self):
        self.assertTrue(self.hook("resume-1", event="SessionStart"))
        self.assertFalse(self.hook("resume-1", event="SessionStart"))
        self.assertTrue(self.hook("resume-2", event="SessionStart"))
        with connect(self.home) as db:
            with self.assertRaises(RuntimeError), db:
                self.assertEqual(drain_hooks(db, self.spool, limit=1)["accepted"], 1)
                raise RuntimeError("interrupted before commit")
            self.assertEqual(coverage(db)["sources"], {})
        for _ in range(2):
            with connect(self.home) as db, db:
                self.assertEqual(drain_hooks(db, self.spool, limit=1)["accepted"], 1)
        with connect(self.home) as db, db:
            self.assertEqual(drain_hooks(db, self.spool)["processed"], 0)
            self.assertEqual(coverage(db)["identity_unknown"], 2)

    def test_passive_completion_does_not_invent_stop_hook_occurrence(self):
        self.hook("stop", event="Stop")
        with connect(self.home) as db, db:
            self.passive(db, status="completed")
            drain_hooks(db, self.spool)
            summary = coverage(db)
            self.assertEqual(summary["correlated"], 0)
            self.assertEqual(summary["identity_unknown"], 2)
            self.assertEqual(summary["passive_only"], 1)

    def test_concurrent_hook_replay(self):
        # Create the spool before the concurrent replay check.
        self.hook("initial")
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.hook("same"), range(8)))
        self.assertEqual(sum(results), 1)
        with connect(self.home) as db, db:
            self.assertEqual(drain_hooks(db, self.spool)["accepted"], 2)
            self.assertEqual(coverage(db)["sources"], {"hook": 2})

    def test_replaced_spool_is_detected_without_resetting_cursor(self):
        self.hook("first")
        with connect(self.home) as db, db:
            drain_hooks(db, self.spool)
        (self.spool / "lifecycle.sqlite").rename(self.spool / "old.sqlite")
        self.hook("second")
        with connect(self.home) as db, db:
            self.assertEqual(drain_hooks(db, self.spool)["state"], "source_changed")
            self.assertEqual(coverage(db)["sources"], {"hook": 1})

    def test_rollout_projection_recognizes_fork_and_native_compaction(self):
        from cro_observe_ingest import project_event
        state = {}
        session = "child"
        meta = {"type": "session_meta", "payload": {"id": session, "cwd": "/private/work",
                                                       "forked_from_id": "parent"}}
        kind, _, data = project_event(meta, state, self.key, session, "offset")
        compaction = {"type": "event_msg", "payload": {"type": "item_completed", "thread_id": session,
                     "turn_id": "turn", "item": {"type": "ContextCompaction", "id": "item"}}}
        compact_kind, _, compact_data = project_event(compaction, state, self.key, session, "other-offset")
        with connect(self.home) as db, db:
            session_key = pseudonym(self.key, "session", session)
            insert(db, "fork-fixture", self.now, session_key, state["project"], None, kind, data)
            insert(db, "compact-fixture", self.now, session_key, state["project"], compact_data["turn"],
                   compact_kind, compact_data)
            kinds = {row[0] for row in db.execute("SELECT kind FROM lifecycle_evidence")}
            self.assertEqual(kinds, {"fork", "compaction_observed"})
            self.assertEqual(coverage(db)["passive_only"], 2)

    def test_tick_reuses_rollout_cursor_and_reconciles_two_distinct_forks(self):
        from cro_observe import tick
        from cro_observe_store import ZONE

        codex = self.home / "codex"
        sessions = codex / "sessions"
        sessions.mkdir(parents=True)
        for i in (1, 2):
            child = f"586b9907-34ac-45c0-b39c-fa7be287f28{i}"
            rollout = sessions / f"rollout-2026-12-20T03-31-00-{child}.jsonl"
            payload = {"id": child, "cwd": "/private/work", "forked_from_id": "parent"}
            rollout.write_text(json.dumps({"type": "session_meta", "timestamp": "2026-12-20T03:31:00+07:00",
                                           "payload": payload}) + "\n")
            record_enrolled_hook(self.spool, {"hook_event_name": "SessionStart", "session_id": child,
                                             "cwd": "/private/work", "source": "fork"}, occurrence=f"fork-{i}")
        now = datetime(2026, 12, 20, 7, tzinfo=ZONE)
        self.assertEqual(tick(self.home, codex, now=now, force=True)["lifecycle_ingest"]["accepted"], 2)
        self.assertEqual(tick(self.home, codex, now=now, force=True)["lifecycle_ingest"]["processed"], 0)
        with connect(self.home) as db:
            self.assertEqual(coverage(db)["correlated"], 2)
            self.assertEqual(coverage(db)["sources"], {"hook": 2, "observer": 2})

    def test_malformed_spool_rows_do_not_prevent_later_processing(self):
        self.hook("first")
        with closing(sqlite3.connect(self.spool / "lifecycle.sqlite")) as source, source:
            source.execute("INSERT INTO lifecycle_events(digest,event,record) VALUES (?,?,?)",
                           ("malformed", "SessionStart", "{invalid"))
        self.hook("next")
        with connect(self.home) as db, db:
            summary = drain_hooks(db, self.spool)
            self.assertEqual((summary["accepted"], summary["skipped"]), (2, 1))
            self.assertEqual(drain_hooks(db, self.spool)["processed"], 0)

    def test_hook_storage_lock_surfaces_failure_then_recovers(self):
        self.hook("existing")
        handler = ROOT / "plugins/cro/tools/cro_lifecycle.py"
        payload = json.dumps({"hook_event_name": "SessionEnd", "session_id": "session",
                              "cwd": "/private/work", "transcript_path": "/sensitive/file"})
        command = [sys.executable, str(handler), str(self.spool)]
        with closing(sqlite3.connect(self.spool / "lifecycle.sqlite")) as db, db:
            db.execute("BEGIN IMMEDIATE")
            failed = subprocess.run(command, input=payload, text=True, capture_output=True, timeout=3)
        retried = subprocess.run(command, input=payload, text=True, capture_output=True, timeout=3, check=True)
        self.assertEqual(failed.returncode, 1)
        self.assertEqual((failed.stdout, failed.stderr, retried.stdout, retried.stderr), ("", "", "", ""))
        with connect(self.home) as db, db:
            self.assertEqual(drain_hooks(db, self.spool)["accepted"], 2)
            row = db.execute("SELECT session,workspace FROM lifecycle_evidence WHERE kind='session_end'").fetchone()
            self.assertEqual(tuple(row), (pseudonym(self.key, "session", "session"),
                                          pseudonym(self.key, "project", "/private/work")))

    def test_concurrent_drains_share_one_checkpoint(self):
        for i in range(6):
            self.hook(f"resume-{i}", event="SessionStart")

        def scan(_):
            with connect(self.home) as db, db:
                db.execute("BEGIN IMMEDIATE")
                return drain_hooks(db, self.spool, limit=2)["accepted"]

        with ThreadPoolExecutor(max_workers=3) as pool:
            self.assertEqual(sum(pool.map(scan, range(6))), 6)
        with connect(self.home) as db:
            self.assertEqual(coverage(db)["sources"], {"hook": 6})

    def test_unsupported_hook_and_turn_schema_are_not_attributed(self):
        with self.assertRaisesRegex(ValueError, "unsupported lifecycle event"):
            self.hook("unsupported", event="FutureLifecycle")
        with connect(self.home) as db, db:
            self.passive(db, status="future_status")
            self.assertEqual(coverage(db)["sources"], {})
