from collections import Counter
from datetime import date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
from contextlib import closing
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "plugins/cro/tools"
sys.path.insert(0, str(TOOLS))

from cro_knowledge import create, list_records, transition
from cro_learning import evaluate, learning, snapshot
from cro_observe import _prune, tick
from cro_observe_ingest import cro_command, ingest
from cro_observe_report import _findings, bound_coverage
from cro_observe_store import ZONE, connect, insert, insert_cro, set_setting
from cro_retrieval import account, advise
from cro_version import VERSION

DAY = date(2026, 6, 4)
AT = datetime(2026, 6, 4, 12, tzinfo=ZONE)
SID = "00000000-0000-4000-8000-000000000125"
CAP = "/synthetic/plugins/cache/cro-local/cro/0.1.4"
ERROR = '{"error": "selected output exceeds byte limit; select narrower fields"}\n'


def response_data():
    return {"input_tokens": 100, "cached_input_tokens": 80, "uncached_input_tokens": 20,
            "output_tokens": 10, "total_tokens": 110, "runtime": "1.2.3"}


def extraction(**values):
    return dict(command="json-select", view="projection", exit=0, inspection="scope",
                inspection_complete=True, source_bytes=20000, output_bytes=5592, output_cap=10000,
                source="versioned", source_path="opaque", selector="known") | values


class Retrieval(unittest.TestCase):
    def test_raise_bound_is_not_a_near_default_or_configured_limit(self):
        calls = [extraction(), extraction(output_cap=6000), extraction(output_cap=4096, output_bytes=3400),
                 extraction(output_cap=None), extraction(output_cap=4096, exit=2, diagnostic="output_limit")]
        facts = bound_coverage(calls)
        self.assertEqual(facts, dict(near_output_bound=2, near_default_bound=1, output_cap_observations=3,
                                     unknown_output_cap=1, bound_diagnostic_exits=1))

    def test_rollout_recognizes_diagnostic_control_and_invocation_version(self):
        base = dict(cwd="/synthetic", command=["python3", CAP + "/tools/cro.py", "json-select",
                    "private.json", "--pointer=/field", "--max-bytes=10000", "--inspection=scope", "--controlled"],
                    exit_code=2, aggregated_output=ERROR)
        result = cro_command(base, b"synthetic-key", 12, SID)
        self.assertEqual(result["invocation_version"], "0.1.4")
        self.assertEqual(result["collector_version"], VERSION)
        self.assertEqual(result["output_cap"], 10000)
        self.assertEqual(result["invocation_class"], "controlled")
        self.assertEqual(result["output_bytes"], len(ERROR))
        self.assertEqual(result["diagnostic"], "output_limit")
        self.assertFalse(result["inspection_complete"])
        self.assertNotIn("private.json", json.dumps(result))
        self.assertIsNone(cro_command(base | {"aggregated_output": '{"error":"unrecognized"}'}, b"k", 12)
                          ["diagnostic"])

    def test_recovery_counts_diagnostic_and_fallback_only_with_known_source_and_closure(self):
        limit = extraction(exit=2, diagnostic="output_limit", inspection_complete=False, output_bytes=72)
        success = extraction(output_bytes=401)
        row = lambda data: {"data": data}
        scoped = account([row(limit), row(success)])
        self.assertEqual((scoped["byte_difference"], scoped["comparable_bound_diagnostics"]), (19527, 1))
        self.assertIsNone(account([row(limit | {"source": None}), row(success)])["byte_difference"])
        self.assertIsNone(account([row(limit), row(success | {"source": "changed"})])["byte_difference"])
        self.assertIsNone(account([row(limit), row(success | {"inspection_complete": False})])["byte_difference"])
        fallback = success | {"view": "full_fallback", "output_bytes": 20000}
        counted = account([row(limit), row(success | {"inspection_complete": False}), row(fallback)])
        self.assertEqual(counted["byte_difference"], -473)
        self.assertEqual(counted["full_fallbacks_observed"], 1)

    def test_range_union_requires_same_digest_and_contiguous_prior_evidence(self):
        with TemporaryDirectory() as folder:
            source = Path(folder) / "log"
            source.write_text("unchanged\n" * 40)
            previous = hashlib.sha256(source.read_bytes()).hexdigest()
            args = dict(intent="diagnostics", source_type="log", previous_hash=previous, ranges=["8-12"])
            self.assertEqual(advise(source, **args, prior_ranges=["1-9", "10-20"])["strategy"],
                             "reuse_prior_selection")
            self.assertEqual(advise(source, **args, prior_ranges=["1-9", "11-20"])["strategy"],
                             "diagnostic_lines")
            with self.assertRaises(ValueError):
                advise(source, **args, prior_ranges=["9-8"])
            source.write_text("changed\n" * 40)
            self.assertEqual(advise(source, **args, prior_ranges=["1-20"])["strategy"], "diagnostic_lines")

    def test_real_cli_keeps_error_and_output_contract_and_records_complete_recovery(self):
        with TemporaryDirectory() as folder:
            state = Path(folder) / "state"
            state.mkdir(mode=0o700)
            (state / "enabled").touch()
            source = Path(folder) / "report.json"
            content = {"required": {"status": "ok", "notes": "x" * 7000}, "large": "y" * 20000}
            source.write_text(json.dumps(content))
            runner = [sys.executable, "-B", str(TOOLS / "cro.py"), "json-select", str(source),
                      "--inspection", "case", "--inspection-complete", "--controlled"]
            env = os.environ | {"CRO_HOME": str(state), "CODEX_THREAD_ID": SID}
            fail = subprocess.run(runner + ["--pointer", "/required"], env=env, capture_output=True)
            self.assertEqual((fail.returncode, fail.stdout, fail.stderr.decode()), (2, b"", ERROR))
            retry = subprocess.run(runner + ["--pointer", "/required/status"], env=env, capture_output=True)
            self.assertEqual(json.loads(retry.stdout)["selected"], {"/required/status": "ok"})
            self.assertEqual(retry.returncode, 0)
            with snapshot(state) as db:
                rows = [{"data": json.loads(r["data"])} for r in db.execute("SELECT data FROM events ORDER BY at")]
            self.assertFalse(rows[0]["data"]["inspection_complete"])
            self.assertEqual(rows[0]["data"]["diagnostic"], "output_limit")
            self.assertEqual(rows[0]["data"]["invocation_class"], "controlled")
            self.assertEqual(account(rows)["combined_bytes"], len(fail.stderr) + len(retry.stdout))


class DailyLearning(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name) / "state"
        self.state.mkdir(mode=0o700)
        self.codex = Path(self.tmp.name) / "codex"
        self.codex.mkdir()
        self.root = self.state / "cro-first-review"
        (self.root / "reviews").mkdir(parents=True)
        (self.root / "tracking.json").write_text(json.dumps({"activation": AT.isoformat(), "verification_event": "smoke"}))

    def test_ingests_only_allowlisted_policy_and_skill_markers(self):
        sessions = self.codex / "sessions"
        sessions.mkdir()
        file = sessions / f"rollout-{DAY}T12-00-00-{SID}.jsonl"
        policy = (ROOT / "scripts/observe_macos.py").read_text().split('BLOCK = b"""', 1)[1].split('"""', 1)[0]
        command = dict(type="CommandExecution", id="call1", cwd="/synthetic", command=["cat", "path"],
                       parsed_cmd=[{"type": "read", "path": CAP + "/skills/resource-director/SKILL.md"}],
                       exit_code=0, aggregated_output="not-for-storage")
        records = [
            ("response_item", {"type": "message", "role": "assistant",
                               "content": [{"text": "# AGENTS.md instructions\n" + policy}]}),
            ("response_item", {"type": "message", "role": "user",
                               "content": [{"text": "# AGENTS.md instructions\n" + policy + "private text"}]}),
            ("response_item", {"type": "message", "role": "developer",
                               "content": [{"text": "- cro:resource-director: (file: alias)"}]}),
            ("event_msg", {"type": "item_completed", "thread_id": SID, "item": command}),
        ]
        file.write_text("".join(json.dumps(dict(type=kind, payload=payload, timestamp=AT.isoformat())) + "\n"
                                for kind, payload in records))
        with connect(self.state) as db:
            ingest(db, self.codex, b"fixture", DAY, DAY)
            data = list(db.execute("SELECT kind,data FROM events"))
            self.assertEqual(Counter(row["kind"] for row in data), Counter(policy=1, skill_listed=1, skill_read=1, tool=1))
            self.assertTrue(all("private text" not in row["data"] and "not-for-storage" not in row["data"] for row in data))
            self.assertEqual(json.loads(next(row["data"] for row in data if row["kind"] == "skill_read"))["skill_version"], "0.1.4")

    def test_evaluation_splits_deployment_and_policy_and_counts_crossing_once(self):
        start, end = AT - timedelta(hours=1), AT + timedelta(hours=1)
        shift = AT + timedelta(minutes=25)
        with connect(self.state) as db, db:
            set_setting(db, "deployment_history", [{"version": "0.1.4", "at": start.isoformat()},
                                                   {"version": VERSION, "at": shift.isoformat()}])
            insert(db, "response", start, "a", "private-project", None, "response", response_data())
            insert(db, "response-new", shift, "a", "private-project", None, "response", response_data())
            insert(db, "policy", AT, "a", "private-project", None, "policy", {})
            insert(db, "candidate", shift, "b", "private-project", None, "tool",
                   dict(operation="private-lookup", output_bytes=17000, status="success"))
            insert_cro(db, "smoke", AT, "a", "private-project", extraction(inspection="test"))
            insert_cro(db, "scope-start", AT, "a", "private-project", extraction(
                inspection_complete=False, invocation_version="0.1.4", output_bytes=700))
            insert_cro(db, "scope-end", shift, "a", "private-project", extraction(
                invocation_version=VERSION, collector_version=VERSION, output_bytes=240))
            insert_cro(db, "outside", end, "a", "private-project", extraction())
        with snapshot(self.state) as db:
            result = evaluate(db, self.state, start, end)
        self.assertEqual([r["deployment_version"] for r in result["periods"]], ["0.1.4", "0.1.4", VERSION])
        self.assertEqual([r["policy_revision"] for r in result["periods"]], ["pre_cro_first", "cro-first-1", "cro-first-1"])
        self.assertEqual(result["sessions_crossing_period_boundaries"], 1)
        total = result["cumulative"]
        self.assertEqual(total["adoption"]["controlled_invocations"], 1)
        self.assertEqual(total["adoption"]["policy_before_bounded_use_sessions"], 1)
        self.assertEqual(total["adoption"]["candidates_without_bounded_use_in_window"], 1)
        self.assertIsNone(total["adoption"]["eligible_opportunities"])
        self.assertEqual(total["usage"]["input_tokens"]["known"], 200)
        self.assertEqual(total["invocation_versions"], {"0.1.4": 1, VERSION: 1})
        self.assertEqual(total["collection_versions_for_invocations"], {VERSION: 1, "unknown": 1})
        self.assertEqual(total["retrieval"]["comparable_inspections"], 0)
        self.assertNotIn("private-project", json.dumps(result))

    def test_verified_verdict_has_strict_gate_and_survives_retention(self):
        items = [
            dict(observed_event_key="op-1", at=AT.isoformat(), eligibility="verified_miss",
                 policy_loaded_verified=True, eligible_nonuse_verified=True,
                 equivalent_evidence_comparison={"byte_difference": 112}),
            dict(observed_event_key="op-2", at=AT.isoformat(), eligibility="verified_reuse",
                 policy_loaded_verified=True, eligible_nonuse_verified=False,
                 equivalent_evidence_comparison={"byte_difference": 68}),
            dict(observed_event_key="op-3", at=AT.isoformat(), eligibility="full_evidence"),
        ]
        (self.root / "reviews" / "local.json").write_text(json.dumps({"events": items}))
        with connect(self.state) as db, db:
            _prune(db, self.state, "2026-06-07")
        with snapshot(self.state) as db:
            result = learning(db, self.state, DAY)["cumulative"]["adoption"]
        self.assertEqual(result["verified_policy_misses"], 1)
        self.assertEqual(result["potential_replay_bytes"], 180)
        self.assertEqual(result["necessary_full_inspections"], 1)
        self.assertEqual(result["size_candidates"], 0)

    def test_knowledge_lesson_is_durable_and_prioritized(self):
        record = dict(kind="confirmed_defect", discovery_source="offline", affected_versions=["0.1.4"],
                      category="reporting", evidence_references=["private source"], confidence="high",
                      measured_impact={"observations": 1}, suspected_impact=None, recommended_action="use actual cap",
                      lesson={"key": "reported-cap", "discovered_on": DAY.isoformat(), "reproducibility": "reproduced",
                              "verification_criteria": "configured cap determines status",
                              "priority": {"impact": 2, "effort": 1, "risk": 1}})
        with connect(self.state) as db, db:
            ident = create(db, record, DAY.isoformat())
            self.assertEqual(ident, create(db, record, DAY.isoformat()))
            with self.assertRaises(ValueError):
                create(db, record | {"recommended_action": "different"}, DAY.isoformat())
            transition(db, ident, "confirmed", DAY.isoformat())
            self.assertNotIn("private source", json.dumps(list_records(db, minimized=True)))
            _prune(db, self.state, "2026-06-07")
        with snapshot(self.state) as db:
            result = learning(db, self.state, DAY)
            self.assertEqual(result["prioritized_lessons"], [ident])
            self.assertEqual(result["durable_lessons"][0]["lesson"]["reproducibility"], "reproduced")

    def test_tick_generates_after_cutoff_and_preserves_native_report_on_learning_error(self):
        (self.root / "tracking.json").write_text("{broken")
        (self.state / "enabled").touch()
        before = tick(self.state, self.codex, now=AT.replace(day=5, hour=0, minute=4))
        self.assertEqual(before["reports_generated"], 0)
        first = tick(self.state, self.codex, now=AT.replace(day=5, hour=0, minute=5))
        self.assertEqual(first["learning_reports_pending"], 1)
        self.assertTrue((self.state / "reports" / f"{DAY}.md").is_file())
        (self.root / "tracking.json").write_text("{}")
        retry = tick(self.state, self.codex, now=AT.replace(day=5, hour=0, minute=6))
        self.assertEqual((retry["learning_reports_pending"], retry["learning_reports_generated"]), (0, 1))
        self.assertTrue((self.state / "reports/learning" / f"{DAY}.json").is_file())

    def test_knowledge_version_attribution_requires_known_full_day(self):
        earlier = AT - timedelta(days=2)
        with connect(self.state) as db, db:
            set_setting(db, "deployment_history", [{"version": "0.1.4", "at": earlier.isoformat()},
                                                   {"version": VERSION, "at": AT.isoformat()}])
            _findings(db, DAY.isoformat(), {"mixed": (1, {})})
            _findings(db, (DAY + timedelta(days=1)).isoformat(), {"current": (1, {})})
            lessons = {r["id"]: r["affected_versions"] for r in list_records(db)}
            self.assertEqual(lessons, {"finding-current": [VERSION], "finding-mixed": []})

    def test_legacy_abi_and_query_only_evaluation(self):
        with connect(self.state) as db, db:
            insert(db, "legacy", AT, "s", "p", None, "response", response_data())
        uri = (self.state / "observe.sqlite3").as_uri()
        with closing(sqlite3.connect(uri + "?mode=ro", uri=True)) as raw:
            self.assertEqual(raw.execute("PRAGMA user_version").fetchone()[0], 1)
        with snapshot(self.state) as db:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("DELETE FROM events")
            report = evaluate(db, self.state, AT, AT + timedelta(hours=1))
            self.assertEqual(report["cumulative"]["usage"]["output_tokens"]["known"], 10)
            self.assertEqual(report["cumulative"]["adoption"]["policy_present_sessions"], 0)
            self.assertIsNone(report["periods"][0]["deployment_version"])
        for closed in (raw, db):
            with self.assertRaisesRegex(sqlite3.ProgrammingError, "closed database"):
                closed.execute("SELECT 1")
