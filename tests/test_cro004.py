from collections import Counter
from datetime import datetime, timedelta
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
TOOLS = ROOT / "plugins/cro/tools"
FIXTURES = ROOT / "tests/fixtures/cro004"
sys.path.insert(0, str(TOOLS))
from cro import usage
from cro_benchmark import validate_live_plan
from cro_knowledge import create, daily_knowledge, list_records, transition
from cro_logs import compact_unittest, select_lines
from cro_observe import _prune, candidate_state, record_read
from cro_observe_ingest import project_event
from cro_observe_report import cro_metrics, daily, export, tool_metrics
from cro_observe_store import ZONE, connect, insert, insert_response
from cro_reports import profile
from cro_retrieval import account, advise
from cro_telemetry import merge_response, normalize

DAY = "2026-06-04"
STAMP = datetime.fromisoformat(DAY).replace(tzinfo=ZONE)
TOKENS = dict(input_tokens=100, cached_input_tokens=75, output_tokens=20,
              reasoning_output_tokens=9, total_tokens=120, uncached_input_tokens=25)


class RobustLogs(unittest.TestCase):
    def index(self, fixture, code=None):
        return compact_unittest(io.BytesIO((FIXTURES / fixture).read_bytes()), code)

    def test_onnx_interleaves_one_result_and_five_warnings(self):
        result = self.index("com300-unittest.txt", 0)
        self.assertEqual((result["observed_test_results"], result["reported_test_total"]), (3, 3))
        self.assertEqual(result["warning_locations"]["locations"], [[n, n] for n in range(2, 7)])
        self.assertEqual(result["recovered_results"], 1)
        self.assertEqual(result["verification_status"], "verified")
        self.assertEqual(result["diagnostic_locations"]["count"], 0)

    def test_seb_chain_and_exact_source_ranges(self):
        raw = (FIXTURES / "seb-unittest.txt").read_bytes()
        result = self.index("seb-unittest.txt", 1)
        self.assertEqual(result["diagnostic_locations"]["locations"][0]["traceback_range"], [7, 15])
        selected = json.loads(select_lines(io.BytesIO(raw), ["7-15"]))
        self.assertEqual("".join(selected["selected"][0]["lines"]).encode(), b"".join(raw.splitlines(keepends=True)[6:15]))
        self.assertEqual(result["verification_status"], "verified")

    def test_interrupted_conflicting_and_compact_progress(self):
        for raw, code, reason in (
            (b"test_a ...\n/usr/a.py:3: UserWarning: example\n  detail\n", 130, "unresolved_test_output"),
            (b"...F\nRan 4 tests in 1s\nFAILED (failures=1)\n", 0, "test_tally_mismatch"),
            (b"test_a ... ok\nRan 1 test in 1s\nOK\nFAILED\n", 0, "multiple_terminal_summaries"),
            (b"test_a ... ok\nRan 1 test in 1s\nOK\n", 1, "exit_summary_mismatch"),
        ):
            result = compact_unittest(io.BytesIO(raw), code)
            self.assertEqual(result["verification_status"], "uncertain")
            self.assertIn(reason, result["verification_reasons"])
        self.assertEqual(compact_unittest(io.BytesIO(raw), None)["execution_status"], "unknown")

    def test_carriage_return_csi_and_multiline_warning(self):
        raw = (b"\x1b[?25lprogress 20%\rtest_a ... \n"
               b"fixture.py:7: UserWarning: detail\n  detail\nok\nRan 1 test in 1s\nOK\n")
        result = compact_unittest(io.BytesIO(raw))
        self.assertEqual(result["warning_locations"]["locations"], [[2, 3]])
        self.assertEqual(result["observed_test_results"], 1)
        self.assertEqual(result["verification_status"], "log_consistent")

    def test_unknown_interleave_cannot_create_status(self):
        raw = b"test_a ... \nnoise\nok\nRan 1 test in 1s\nOK\n"
        result = compact_unittest(io.BytesIO(raw))
        self.assertEqual(result["observed_test_results"], 0)
        self.assertIn("unresolved_test_output", result["verification_reasons"])


class Integrity(unittest.TestCase):
    def test_native_duplicate_conflict_is_sticky_and_partial(self):
        raw, issues = normalize(TOKENS)
        self.assertEqual(issues, [])
        a = raw | dict(source="response_record", outcome="response")
        b = normalize(TOKENS | {"input_tokens": 101, "total_tokens": 121, "uncached_input_tokens": 26})[0]
        b |= dict(source="guardian_response", outcome="incomplete")
        for first, second in ((a, b), (b, a)):
            result = merge_response(merge_response(first, second), a)
            self.assertEqual(result["telemetry_status"], "conflict")
            self.assertEqual(result["conflicted_fields"], ["input_tokens"])
            self.assertIsNone(result["total_tokens"])
            self.assertEqual(result["output_tokens"], 20)
            self.assertEqual(result["outcome"], "incomplete")
            self.assertEqual(result["sources"], ["guardian_response", "response_record"])

    def test_missing_unsupported_invalid_and_zero_are_distinct(self):
        fields, issues = normalize(dict(input_tokens=0, cached_input_tokens=0, output_tokens=0,
                                        reasoning_output_tokens=0, total_tokens=0))
        self.assertEqual((fields["total_tokens"], issues), (0, []))
        self.assertIsNone(normalize({"input_tokens":"UNAVAILABLE"})[0]["total_tokens"])
        self.assertIn("total_tokens", normalize(TOKENS | {"total_tokens": 121})[1])
        self.assertIn("cached_input_tokens", normalize(TOKENS | {"cached_input_tokens": 101})[1])
        session = "00000000-0000-0000-0000-000000000001"
        row = {"type": "event_msg", "payload":{"type": "token_count", "info":{"total_token_usage": TOKENS}}}
        self.assertEqual(project_event(row, {}, b"x"*32, session, "fixture")[0], "cumulative_presence")

    def test_conflict_summary_and_pseudonym_free_export(self):
        with TemporaryDirectory() as temp, connect(Path(temp)) as db, db:
            first = normalize(TOKENS)[0] | {"runtime": "0.178.0", "model": "gpt-6.2-sol", "reasoning": "high",
                                           "outcome": "response", "source": "response_record"}
            second = first | {"output_tokens": 15, "total_tokens":115, "source":"guardian_response"}
            insert_response(db, "a", STAMP, "private-session", "private-project", "turn", first)
            insert_response(db, "a", STAMP, "private-session", "private-project", "turn", second)
            insert(db, "snapshot", STAMP, "private-session", "private-project", None, "cumulative_presence", {})
            report = daily(db, DAY)
            self.assertEqual(report["model_requests"]["observed_responses"], 1)
            self.assertEqual(report["telemetry_integrity"]["per_response"], {"conflict":1})
            self.assertEqual(report["telemetry_integrity"]["cumulative_snapshot_sessions"], 1)
            self.assertEqual(report["telemetry_integrity"]["dimensions"]["reasoning"], {"high":{"conflict":1}})
            self.assertIsNone(report["usage"]["total_tokens"]["known"])
            shared = json.dumps(export(report))
            self.assertNotIn("private", shared)
            self.assertNotIn("gpt-6.2-sol", shared)

    def test_profile_preserves_known_failed_and_rejected_usage(self):
        with TemporaryDirectory() as dirpath:
            root = Path(dirpath)
            (root / "run.jsonl").write_text("\n".join(map(json.dumps, [
                {"type":"thread.started","thread_id":"fixture"},
                {"type":"turn.started"}, {"type":"turn.failed","usage":TOKENS},
            ])))
            (root / "receipt.json").write_text(json.dumps(dict(status="FAILED", exit_code=0,
                event_stream_sha256="a"*64, reported_tokens={"input_tokens":100,"output_tokens":20,
                    "cached_input_tokens":75,"reasoning_tokens":9})))
            records = [dict(run_id="exec", project="p",workflow="w",stage="s",exit_code=1,
                            source={"kind":"codex-jsonl","path":"run.jsonl"}),
                       dict(run_id="receipt",project="p",workflow="w",stage="s",
                            source={"kind":"seb-receipt","path":"receipt.json"})]
            path = root/"batch.json"
            path.write_text(json.dumps({"schema_version":2,"runs":records}))
            out = profile(path, usage, budget=300, details=True)
            self.assertEqual(out["status"], "incomplete")
            self.assertEqual(out["totals"]["known_total_tokens"], 240)
            self.assertEqual(out["runs"][1]["process_status"], "exited_zero")
            self.assertEqual(out["runs"][1]["application_status"], "rejected")
            self.assertEqual(out["coverage"]["telemetry_status"], {"incomplete":1, "measured":1})
            self.assertIsNone(out["over_budget"])


class Retrieval(unittest.TestCase):
    def test_advice_respects_evidence_cost_and_previous_version(self):
        with TemporaryDirectory() as folder:
            path = Path(folder)/"sample.json"
            raw = b'{"ok":1}'
            path.write_bytes(raw)
            self.assertEqual(advise(path, intent="fields", source_type="json", pointers=["/ok"])["strategy"], "direct")
            self.assertEqual(advise(path, intent="full", source_type="json", pointers=["/ok"])["strategy"], "full_source")
            path.write_bytes(raw+b" "*2000)
            changed = advise(path, intent="fields", source_type="json", threshold=128, pointers=["/ok"],
                             prior_pointers=["/ok"], previous_hash=hashlib.sha256(raw).hexdigest())
            self.assertTrue(changed["source_changed"])
            self.assertEqual(changed["strategy"], "json_projection")
            same = advise(path, intent="fields", source_type="json", threshold=128, pointers=["/ok"],
                          prior_pointers=["/ok"], previous_hash=hashlib.sha256(path.read_bytes()).hexdigest())
            self.assertEqual(same["strategy"], "reuse_prior_selection")
            self.assertEqual(advise(path,intent="diagnostics",source_type="unittest",ranges=["2-3"])["strategy"],"diagnostic_lines")

    def test_bound_accounting_includes_fallback_and_ignores_unrelated_chains(self):
        def entry(scope, *, version="a", view="index", selector="idx", size=10, complete=False):
            return {"day":DAY, "data":dict(inspection=scope,source_path="path",source=version,view=view,
                     selector=selector,output_bytes=size,source_bytes=100,exit=0,inspection_complete=complete)}
        rows = [entry("scope-a"), entry("scope-a"), entry("scope-a",view="lines",selector="2",size=5),
                entry("scope-a",view="full_fallback",selector="full",size=100,complete=True),
                entry("scope-b",complete=True), entry("scope-c"), entry("scope-c",version="b",complete=True),
                entry(None)]
        m = account(rows, day=DAY)
        self.assertEqual((m["original_bytes"],m["combined_bytes"],m["byte_difference"]),(200,135,65))
        self.assertEqual(m["confirmed_same_version_retrievals"], 1)
        self.assertEqual(m["changed_inspections"], 1)
        self.assertIsNone(m["unobserved_fallbacks"])
        self.assertIsNone(m["suspected_redundancy"])

    def test_fallback_receipt_requires_current_measured_bytes(self):
        with TemporaryDirectory() as temp:
            p = Path(temp)/"source"
            p.write_bytes(b"actual")
            state = Path(temp)/"state"
            sha = hashlib.sha256(p.read_bytes()).hexdigest()
            with self.assertRaises(ValueError):
                record_read(state,p,"scope",sha,1,True)
            self.assertEqual(record_read(state,p,"scope",sha,6,True)["status"],"recorded")
            with connect(state) as db:
                row = json.loads(db.execute("SELECT data FROM events").fetchone()[0])
            self.assertEqual((row["view"],row["output_bytes"]),("full_fallback",6))
            self.assertNotIn(str(p),json.dumps(row))

    def test_source_versions_across_distinct_scopes_do_not_combine(self):
        def row(name, version):
            return {"day":DAY, "session":"s", "data":dict(inspection=name,source_path="p",source=version,
                    view="projection",selector="x",output_bytes=10,source_bytes=100,exit=0,inspection_complete=True)}
        report = account([row("a","one"), row("b","one"), row("c","two")])
        self.assertEqual(report["same_version_across_inspections"], 1)
        self.assertEqual(report["changes_between_inspections"], 1)
        self.assertEqual(report["confirmed_same_version_retrievals"], 0)
        self.assertEqual((report["comparable_inspections"], report["original_bytes"]), (3, 300))

    def test_threshold_is_configurable_and_metric_unknown(self):
        row = {"session":"x","data":{"category":"command","tool":"test","operation":None,"output_bytes":800,
                                       "duration_ms":None,"status":None}}
        self.assertEqual(tool_metrics([row],128)[0][0]["large_outputs"],1)
        self.assertEqual(tool_metrics([row],1000)[0][0]["large_outputs"],0)
        self.assertIsNone(cro_metrics([])["source_minus_output_bytes"])


class KnowledgeAndPlans(unittest.TestCase):
    def test_additive_migration_preserves_v1_and_survives_expiration(self):
        with TemporaryDirectory() as folder:
            state=Path(folder)
            with connect(state) as db, db:
                db.execute("DROP TABLE knowledge_actions")
                db.execute("DROP TABLE knowledge_observations")
                db.execute("DROP TABLE knowledge")
                db.execute("DELETE FROM settings WHERE key='knowledge_schema'")
                db.execute("INSERT INTO findings VALUES ('usage-gap',?,3,?)",(DAY,'{"count":3,"projects":["PRIVATE"]}'))
                insert(db,"turn",STAMP,"s","p","t","turn",{"status":"running"})
                db.execute("INSERT INTO settings VALUES ('legacy_owned','123')")
            with connect(state) as db, db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],1)
                self.assertEqual(db.execute("SELECT value FROM settings WHERE key='legacy_owned'").fetchone()[0],"123")
                migrated = list_records(db)[0]
                self.assertEqual(migrated["affected_versions"],["0.1.3"])
                self.assertEqual(migrated["recurrence"],3)
                transition(db,migrated["id"],"confirmed",DAY)
                transition(db,migrated["id"],"resolved",DAY,"0.1.4")
                _prune(db,state,"2026-07-06")
                self.assertFalse(db.execute("SELECT * FROM events").fetchall())
                self.assertEqual(list_records(db,minimized=True)[0]["status"],"resolved")
                self.assertEqual(list_records(db)[0]["recurrence"],3)
                self.assertEqual(len(daily_knowledge(db,DAY)["resolved"]),1)

    def test_knowledge_export_only_copies_verified_safe_fields(self):
        with TemporaryDirectory() as folder, connect(Path(folder)) as db, db:
            record = dict(kind="benchmark_result",discovery_source="/private/input",category="private label",
                affected_versions=["0.1.4"],evidence_references=["/private/report"],confidence="medium",
                measured_impact={"operations":2},suspected_impact="private note",recommended_action="private action")
            ident=create(db,record,DAY)
            self.assertEqual(list_records(db,minimized=True),[])
            with self.assertRaises(ValueError):
                transition(db,ident,"resolved",DAY)
            transition(db,ident,"confirmed",DAY)
            shared=json.dumps(list_records(db,minimized=True))
            self.assertIn(ident,shared)
            self.assertNotIn("private",shared)

    def test_candidate_refuses_previous_active_state(self):
        with TemporaryDirectory() as folder:
            state=Path(folder)
            (state/"deployment.json").write_text('{"version":"0.1.3"}')
            with self.assertRaises(ValueError):
                candidate_state(state)
            self.assertFalse((state/"observe.sqlite3").exists())

    def test_live_benchmark_manifest_validation_never_runs_arms(self):
        conditions=dict(task="fixture",input_sha256="a"*64,model="example-model",reasoning="high",
                        quality_sha256="b"*64,cache_condition="cold")
        a=dict(method="direct",conditions=conditions,measurements=None)
        b=dict(method="cro_assisted",conditions=conditions.copy(),measurements=None)
        plan=dict(schema="cro-live-benchmark-1",pairs=[dict(id="case",A=a,B=b)])
        result=validate_live_plan(plan)
        self.assertEqual(result["mode"],"validation_only")
        self.assertIsNone(result["pairs"][0]["measured_total_token_difference"])
        b["conditions"]["cache_condition"]="warm"
        with self.assertRaisesRegex(ValueError,"identical"):
            validate_live_plan(plan)
