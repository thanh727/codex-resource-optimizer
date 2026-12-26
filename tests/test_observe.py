from datetime import datetime, date
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

TOOLS = Path(__file__).resolve().parents[1] / "plugins/cro/tools"
sys.path.insert(0, str(TOOLS))
from cro_observe import collection_lock, tick
from cro_observe_ingest import ingest, ingest_file, token_usage
from cro_observe_report import daily, export
from cro_observe_store import ZONE, connect, cro_identity, insert_cro, pseudonym, secret, set_setting

DAY = date(2026, 6, 4)
AT = "2026-06-03T20:31:00Z"
SESSION = "586b9907-34ac-45c0-b39c-fa7be287f281"
SECOND = "16da54e4-dcd2-4a82-817c-33fbfb5259a0"
PRIVATE = "PRIVATE_PROMPT_MANUSCRIPT_CREDENTIAL_fixture"
COUNTERS = dict(input_tokens=100, cached_input_tokens=75, output_tokens=20,
                reasoning_output_tokens=9, total_tokens=120)


def line(kind, **payload):
    return json.dumps(dict(timestamp=AT, type=kind, payload=payload)).encode() + b"\n"


def event(kind, **values):
    return line("event_msg", type=kind, **values)


def start(session=SESSION, cwd="/private/example", **extra):
    return line("session_meta", id=session, cwd=cwd, cli_version="0.178.0-alpha.5",
                base_instructions=PRIVATE, **extra)


def model(response="resp-1", session=SESSION, usage=COUNTERS):
    return line("token_usage_record", thread_id=session, response_id=response, usage=usage, model="gpt-6.2-sol")


def command(ident="item-1", session=SESSION, **extra):
    item = dict(type="CommandExecution", id=ident, command=[PRIVATE],
                aggregated_output=PRIVATE, status="completed", exit_code=0, cwd="/private/example",
                parsed_cmd=[dict(type="read", path="/private/manuscript.txt")])
    return event("item_completed", item=item | extra, thread_id=session,
                 started_at_ms=100, completed_at_ms=115)


class Observe(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory(prefix="cro-observe-test-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.home = self.root / "state"
        self.codex = self.root / "codex"
        self.logs = self.codex / "sessions"
        self.logs.mkdir(parents=True)

    def rollout(self, session=SESSION, content=None):
        path = self.logs / f"rollout-2026-06-04T03-31-00-{session}.jsonl"
        if content is not None:
            path.write_bytes(content)
        return path

    def scan(self, db):
        return ingest(db, self.codex, secret(self.home), DAY, DAY)

    def test_mixed_rollout_is_observed_once_with_no_private_text(self):
        raw = (start() + line("turn_context", turn_id="turn", model="gpt-6.2-sol", effort="high", prompt=PRIVATE)
               + event("task_started", turn_id="turn") + model() + model()
               + event("token_count", info={"last_token_usage": COUNTERS})
               + event("raw_response_completed", response_id="resp-1", guardian={"model": "gpt-6.2-sol"}, token_usage=COUNTERS)
               + command() + command("item-2") + line("compacted", window_id="w1", message=PRIVATE)
               + event("item_completed", item={"type": "ContextCompaction", "id": "ci"}, thread_id=SESSION)
               + event("task_complete", turn_id="turn", last_agent_message=PRIVATE))
        path = self.rollout(content=raw)
        with connect(self.home) as db:
            first = self.scan(db)
            self.assertEqual(first["ingested"], 8)
            self.assertEqual(self.scan(db)["ingested"], 0)
            self.assertEqual(self.scan(db)["bytes_read"], 0)
            report = daily(db, DAY.isoformat())
            self.assertEqual(report["usage"]["total_tokens"]["known"], 120)
            self.assertEqual(report["usage"]["uncached_input_tokens"]["known"], 25)
            self.assertEqual(report["repeated_operations"], 1)
            self.assertEqual(report["compactions"], 1)
            self.assertEqual(report["turns"], {"completed": 1})
            self.assertEqual(report["tools"][0]["known_duration_ms"], 30)
            self.assertEqual(report["tools"][0]["known_output_bytes"], len(PRIVATE) * 2)
            wire = json.dumps(report) + "\n".join(" ".join(str(x) for x in row) for row in db.execute("SELECT * FROM events"))
            for private in (PRIVATE, SESSION, "/private/example", "manuscript.txt", "resp-1"):
                self.assertNotIn(private, wire)
            public = json.dumps(export(report))
            self.assertNotIn(report["projects"][0]["id"], public)
            self.assertNotIn(report["high_usage_sessions"][0]["id"], public)
            self.assertEqual(path.read_bytes(), raw)

    def test_incremental_line_and_archive_move(self):
        raw = start() + model()
        path = self.rollout(content=raw[:-5])
        with connect(self.home) as db:
            self.assertEqual(self.scan(db)["ingested"], 1)
            fd = path.open("ab")
            with fd:
                fd.write(raw[-5:])
            self.assertEqual(self.scan(db)["ingested"], 1)
            archived = self.codex / "archived_sessions"
            archived.mkdir()
            path.rename(archived / path.name)
            self.assertEqual(self.scan(db)["ingested"], 0)
            self.assertEqual(daily(db, DAY.isoformat())["sessions"], 1)

    def test_concurrent_rollouts_and_inherited_responses(self):
        self.rollout(content=start() + model())
        self.rollout(SECOND, start(SECOND, "/private/other", parent_thread_id=SESSION)
                     + model(session=SESSION) + model("resp-2", SECOND))
        with connect(self.home) as db:
            self.scan(db)
            r = daily(db, DAY.isoformat())
            self.assertEqual(r["sessions"], 2)
            self.assertEqual(len(r["projects"]), 2)
            self.assertEqual(r["worker_session_starts"], 1)
            self.assertEqual(r["usage"]["total_tokens"]["known"], 240)

    def test_unknown_metrics_and_failed_interrupted_recovered_turns(self):
        path = self.rollout(content=start() + event("task_started", turn_id="before")
                            + event("turn_aborted", turn_id="before", reason="interrupted")
                            + event("task_started", turn_id="after")
                            + model(usage={"input_tokens":100, "output_tokens":20})
                            + event("task_complete", turn_id="after", error={"message": PRIVATE})
                            + event("task_started", turn_id="open"))
        with connect(self.home) as db:
            self.scan(db)
            r = daily(db, DAY.isoformat())
            self.assertEqual(r["continued_after_interrupt"], 1)
            self.assertEqual(r["turns"], {"interrupted": 1, "failed": 1, "running": 1})
            self.assertEqual(r["usage"]["total_tokens"]["known"], 120)
            self.assertIsNone(r["usage"]["cached_input_tokens"]["known"])
            self.assertIsNone(r["model_requests"]["attempts"])
            self.assertIsNone(r["coverage"]["terminal_session_events"])
        self.assertIn(PRIVATE.encode(), path.read_bytes())

    def test_malformed_counters_do_not_become_zero(self):
        self.assertIsNone(token_usage(COUNTERS | {"input_tokens": True})["total_tokens"])
        self.assertIsNone(token_usage(COUNTERS | {"cached_input_tokens": 101})["cached_input_tokens"])
        self.assertIsNone(token_usage(COUNTERS | {"total_tokens": 40})["total_tokens"])
        self.assertEqual(token_usage({"input_tokens": 0, "output_tokens": 0})["total_tokens"], 0)

    def test_invalid_line_and_worker_failure_are_counted(self):
        self.rollout(content=start() + b"{oops}\n" + command(exit_code=1) + model())
        with connect(self.home) as db:
            metrics = self.scan(db)
            self.assertEqual(metrics["rejected_lines"], 1)
            self.assertEqual(metrics["ingested"], 3)
            self.assertEqual(daily(db, DAY.isoformat())["tools"][0]["failed"], 1)

    def test_budget_resumes_from_committed_cursor(self):
        path = self.rollout(content=start() + model() + command())
        with connect(self.home) as db:
            key = secret(self.home)
            first = ingest_file(db, path, key, DAY, DAY, 1)
            second = ingest_file(db, path, key, DAY, DAY, 100000)
            self.assertEqual((first[0], second[0]), (1, 2))
            self.assertEqual(ingest_file(db, path, key, DAY, DAY, 100000), (0, 0, 0))

    def test_schedule_cutoff_and_catchup(self):
        self.rollout(content=start() + event("task_started", turn_id="missing"))
        result = tick(self.home, self.codex, now=datetime(2026, 6, 5, 0, 4, tzinfo=ZONE), force=True)
        self.assertEqual(result["reports_generated"], 0)
        later = tick(self.home, self.codex, now=datetime(2026, 6, 7, 0, 5, tzinfo=ZONE), force=True)
        self.assertEqual(later["reports_generated"], 3)
        report = json.loads((self.home / "reports/2026-06-04.json").read_text())
        self.assertEqual(report["sessions"], 1)
        self.assertEqual(report["timezone"], "Asia/Saigon")
        self.assertTrue({r["finding_id"] for r in report["learning"]}.issuperset({"usage-gap", "open-turn"}))
        self.assertEqual(tick(self.home, self.codex, now=datetime(2026, 6, 7, 0, 6, tzinfo=ZONE), force=True)["reports_generated"], 0)

    def test_recurring_findings_consolidate_and_retention_prunes(self):
        for session, when in ((SESSION, AT), (SECOND, "2026-06-04T20:32:00Z")):
            raw = start(session) + command(session=session, aggregated_output="x" * 17000)
            self.rollout(session, raw.replace(AT.encode(), when.encode()))
        now = datetime(2026, 6, 6, 5, 0, tzinfo=ZONE)
        tick(self.home, self.codex, now=now, force=True, backfill=2)
        r = json.loads((self.home / "reports/2026-06-05.json").read_text())
        finding, = r["learning"]
        self.assertEqual(finding["finding_id"], "large-tool-output")
        self.assertEqual(finding["days_observed"], 2)
        self.assertEqual(finding["frequency"], 2)
        with connect(self.home) as db, db:
            set_setting(db, "retention_days", 1)
        tick(self.home, self.codex, now=now, force=True)
        self.assertFalse((self.home / "reports/2026-06-04.json").exists())
        with connect(self.home) as db:
            self.assertEqual(db.execute("SELECT MIN(day) FROM events").fetchone()[0], "2026-06-05")

    def test_lock_and_private_database_permissions(self):
        with collection_lock(self.home):
            with self.assertRaises(BlockingIOError):
                with collection_lock(self.home):
                    pass
        with connect(self.home) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertEqual((self.home / "observe.sqlite3").stat().st_mode & 0o777, 0o600)
        self.home.chmod(0o755)
        with self.assertRaises(PermissionError):
            with connect(self.home):
                pass

    def test_concurrent_invocations_and_fail_open(self):
        self.home.mkdir(mode=0o700)
        (self.home / "enabled").touch()
        path = self.root / "report.json"
        path.write_text(json.dumps({"status": "ok", "body": PRIVATE}))
        cmd = [sys.executable, "-B", str(TOOLS / "cro.py"), "json-select", str(path), "--pointer", "/status"]
        env = dict(os.environ, CRO_HOME=str(self.home), CODEX_THREAD_ID=SESSION)
        with connect(self.home):
            key = secret(self.home)
        jobs = [subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env) for _ in range(6)]
        for job in jobs:
            stdout, stderr = job.communicate(timeout=8)
            self.assertEqual((job.returncode, stderr), (0, b""))
            self.assertEqual(json.loads(stdout)["selected"]["/status"], "ok")
        with connect(self.home) as db:
            rows = db.execute("SELECT * FROM events").fetchall()
            self.assertGreaterEqual(len(rows), 1)
            self.assertTrue(all(r["session"] == pseudonym(key, "session", SESSION) for r in rows))
            self.assertNotIn(PRIVATE, str([r["data"] for r in rows]))
            db.execute("BEGIN IMMEDIATE")
            blocked = subprocess.run(cmd, env=env, capture_output=True, timeout=3)
            self.assertEqual((blocked.returncode, blocked.stderr), (0, b""))
            self.assertTrue((self.home / "observation-health.json").is_file())

    def test_guardian_outcome_and_legacy_snapshot_not_counted(self):
        a = event("raw_response_completed", response_id="guardian", guardian={"incomplete_error": True},
                  token_usage=COUNTERS)
        self.rollout(content=start() + a + a + event("token_count", info={"last_token_usage": COUNTERS}))
        with connect(self.home) as db:
            self.scan(db)
            counted = daily(db, DAY.isoformat())["model_requests"]
            self.assertEqual((counted["observed_responses"], counted["recorded_incomplete_responses"]), (1, 1))

    def test_sandboxed_cro_fallback_uses_literal_shell_and_deduplicates(self):
        captured = json.dumps(dict(input_bytes=144, source_sha256="a"*64, selected={"status": PRIVATE}))
        script = "python3 -B '/home/u/plugins/cache/cro-local/cro/0.1.3/tools/cro.py' json-select /secret --pointer /status"
        observed = command("call-observed", command=["/bin/zsh", "-lc", script], aggregated_output=captured)
        ignored = command("call-compound", command=["/bin/zsh", "-lc", "echo ok; " + script],
                          aggregated_output=captured)
        self.rollout(content=start() + observed + ignored)
        with connect(self.home) as db:
            self.scan(db)
            report = daily(db, DAY.isoformat())
            self.assertEqual(report["cro"]["invocations"], 1)
            self.assertEqual(report["cro"]["invocation_sources"], {"rollout_cli": 1})
            self.assertEqual(report["cro"]["observed_shell_ms"], 15)
            self.assertIsNone(report["cro"]["processing_ms"])
            key = secret(self.home)
            native = db.execute("SELECT data FROM events WHERE kind='cro'").fetchone()
            self.assertNotIn(PRIVATE, native["data"])
            identity = cro_identity(key, SESSION, "call-observed")
            same = json.loads(native["data"]) | {"evidence": "direct", "duration_ms": 7, "shell_duration_ms": None}
            with db:
                for _ in range(2):  # two direct launches associated with one shell call
                    insert_cro(db, identity, datetime(2026, 6, 4, 3, 31, tzinfo=ZONE),
                               pseudonym(key, "session", SESSION), pseudonym(key, "project", "/private/example"), same)
            report = daily(db, DAY.isoformat())
            self.assertEqual(report["cro"]["invocation_sources"], {"direct": 2})
            self.assertEqual(report["cro"]["processing_ms"], 14)
