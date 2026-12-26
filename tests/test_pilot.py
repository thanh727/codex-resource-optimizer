import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

TOOLS = Path(__file__).resolve().parents[1] / "plugins/cro/tools"
sys.path.insert(0, str(TOOLS))
from cro import usage
from cro_logs import compact_unittest, select_lines
from cro_reports import profile


class ReceiptProfile(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.manifest = self.root / "profile.json"

    def record(self, name, kind, obj=None, **fields):
        path = self.root / name
        if isinstance(obj, bytes):
            path.write_bytes(obj)
        elif obj is not None:
            path.write_text(json.dumps(obj))
        return dict(run_id=name, project="SEB", workflow="review", stage="reader",
                    source=dict(kind=kind, path=name), **fields)

    def report(self, *records, **options):
        self.manifest.write_text(json.dumps(dict(schema_version=2, runs=records)))
        return profile(self.manifest, usage, **options)

    def receipt(self, **fields):
        data = dict(status="ACCEPTED", exit_code=0, event_stream_sha256="a" * 64,
                    capture_timed_out=False, capture_limit=False, raw_response="private response",
                    reported_tokens=dict(input_tokens=10, output_tokens=5, cached_input_tokens=8, reasoning_tokens=3))
        return data | fields

    def stream(self, thread="demo"):
        events = [{"type": "thread.started", "thread_id": thread}, {"type": "turn.started"},
                  {"type": "turn.completed", "usage": dict(input_tokens=9, output_tokens=2,
                                                           cached_input_tokens=5, reasoning_output_tokens=1)}]
        return "".join(json.dumps(event) + "\n" for event in events).encode()

    def test_mixed_totals_and_provenance(self):
        a = self.record("a.json", "seb-receipt", self.receipt(prompt_sha256="B" * 64))
        b = self.record("b.jsonl", "codex-jsonl", self.stream(), exit_code=0)
        c = self.record("c.json", "legacy-cli", dict(exit_code=0, tokens_used_reported=123,
                                                    stderr_excerpt="private stderr"))
        result = self.report(a, b, c, details=True, budget=25)
        self.assertEqual(result["status"], "complete")
        self.assertEqual(result["budget_scope"], "structured")
        self.assertTrue(result["over_budget"])
        self.assertEqual(result["telemetry_sources"], {"seb-receipt": 1, "codex-jsonl": 1, "legacy-cli": 1})
        totals = result["totals"]
        fields = ("runs", "measured_runs", "input_tokens", "output_tokens", "total_tokens",
                  "cached_input_tokens", "reasoning_output_tokens", "legacy_aggregate_tokens")
        self.assertEqual(tuple(totals[key] for key in fields), (3, 3, 19, 7, 26, 13, 4, 123))
        self.assertEqual([r["telemetry"] for r in result["runs"]],
                         ["receipt_reported", "verified_jsonl", "aggregate_reported"])
        self.assertEqual(result["runs"][0]["source_sha256"], hashlib.sha256((self.root / "a.json").read_bytes()).hexdigest())
        self.assertEqual(result["runs"][0]["hashes"]["prompt_sha256"], "b" * 64)
        self.assertEqual(result["runs"][0]["source"], a["source"])
        self.assertNotIn("private", json.dumps(result))

    def test_missing_counter_and_subset_unknowns(self):
        a = self.record("a.json", "seb-receipt", self.receipt(reported_tokens={
            "input_tokens": 10, "output_tokens": "UNAVAILABLE", "reasoning_tokens": None}))
        result = self.report(a, summary=True, budget=12)
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["totals"]["unknown_usage_runs"], 1)
        self.assertEqual(result["totals"]["input_tokens"], 10)
        for key in ("output_tokens", "total_tokens", "reasoning_output_tokens", "known_total_tokens"):
            self.assertIsNone(result["totals"][key])
        self.assertIsNone(result["over_budget"])
        detail = self.report(a, details=True)["runs"][0]
        self.assertIsNone(detail["usage"]["cached_input_tokens"])

    def test_zero_and_unknown_are_distinct(self):
        a = self.record("a.json", "seb-receipt", self.receipt(reported_tokens={
            "input_tokens": 10, "output_tokens": 0, "reasoning_tokens": 0}))
        totals = self.report(a, summary=True)["totals"]
        self.assertEqual((totals["total_tokens"], totals["reasoning_output_tokens"]), (10, 0))
        self.assertIsNone(totals["cached_input_tokens"])

    def test_worker_failure_and_incomplete_capture_remain_visible(self):
        a = self.record("a.json", "seb-receipt", self.receipt(status="FAILED", exit_code=0))
        b = self.record("b.json", "seb-receipt", self.receipt(exit_code=-9, capture_timed_out=True,
                                                            event_stream_sha256="b" * 64))
        c = self.record("c.json", "seb-receipt", dict(status="RESERVED"))
        result = self.report(a, b, c, details=True, budget=29)
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["totals"]["failed_worker_runs"], 1)
        self.assertEqual(result["totals"]["incomplete_execution_runs"], 3)
        self.assertEqual(result["totals"]["known_total_tokens"], 30)
        self.assertTrue(result["over_budget"])
        self.assertEqual([run["exit_code"] for run in result["runs"]], [0, -9, None])
        self.assertEqual([run["receipt_status"] for run in result["runs"]], ["FAILED", "ACCEPTED", "RESERVED"])

    def test_aggregate_only_cannot_pass_structured_budget(self):
        a = self.record("a.json", "legacy-cli", dict(exit_code=0, tokens_used_reported=120))
        b = self.record("b.json", "legacy-cli", dict(exit_code=0, tokens_used_reported="UNAVAILABLE"))
        out = self.report(a, b, budget=1, summary=True)
        self.assertIsNone(out["totals"]["total_tokens"])
        self.assertIsNone(out["totals"]["legacy_aggregate_tokens"])
        self.assertEqual(out["totals"]["known_legacy_aggregate_tokens"], 120)
        self.assertEqual(out["totals"]["unknown_usage_runs"], 1)
        self.assertIsNone(out["over_budget"])

    def test_bad_structured_receipts(self):
        for data in (b'{"exit_code":0,"exit_code":2}', [], {}, self.receipt(status="unknown"),
                     self.receipt(reported_tokens=[]), self.receipt(reported_tokens={"total_tokens": 15}),
                     self.receipt(reported_tokens={"input_tokens": 1, "cached_input_tokens": 2}),
                     self.receipt(reported_tokens={"output_tokens": 1, "reasoning_tokens": 2}),
                     self.receipt(reported_tokens={"input_tokens": True}), self.receipt(exit_code=True),
                     self.receipt(event_stream_sha256="wrong"), self.receipt(event_stream_sha256=None),
                     self.receipt(capture_limit=1), self.receipt(input_sha256={"../data": "b" * 64})):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.report(self.record("bad.json", "seb-receipt", data))

    def test_bad_legacy_receipts(self):
        for data in ({}, {"exit_code": 0, "tokens_used_reported": -1},
                     {"exit_code": 0, "tokens_used_reported": "100"},
                     self.receipt()):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.report(self.record("bad.json", "legacy-cli", data))

    def test_duplicate_stream_hash_detected_in_both_orders(self):
        data = self.stream()
        a = self.record("a.json", "seb-receipt",
                        self.receipt(event_stream_sha256=hashlib.sha256(data).hexdigest().upper()))
        b = self.record("b.jsonl", "codex-jsonl", data, exit_code=0)
        for records in ((a, b), (b, a)):
            with self.assertRaisesRegex(ValueError, "duplicate"):
                self.report(*records)

    def test_duplicate_thread_detects_reserialized_stream(self):
        a = self.record("a.json", "seb-receipt", self.receipt(thread_sha256=hashlib.sha256(b"demo").hexdigest()))
        b = self.record("b.jsonl", "codex-jsonl", self.stream(), exit_code=0)
        with self.assertRaisesRegex(ValueError, "thread"):
            self.report(a, b)

    def test_receipt_partial_capture_identity_and_duplicate_copies(self):
        data = self.receipt(exit_code=1, status="FAILED", capture_timed_out=True,
                            reported_tokens=None, event_stream_sha256="d" * 64)
        a = self.record("a.json", "seb-receipt", data)
        for other in (data, data | {"raw_response": "different serialization"}):
            b = self.record("b.json", "seb-receipt", other)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                self.report(a, b)

    def test_empty_capture_hash_is_provenance_for_distinct_failed_workers(self):
        empty = hashlib.sha256(b"").hexdigest()
        a = self.record("a.json", "seb-receipt", dict(status="FAILED", exit_code=1, event_stream_sha256=empty))
        b = self.record("b.json", "seb-receipt", dict(status="FAILED", exit_code=2, event_stream_sha256=empty))
        out = self.report(a, b, details=True)
        self.assertEqual(out["totals"]["failed_worker_runs"], 2)
        self.assertEqual([run["hashes"]["event_stream_sha256"] for run in out["runs"]], [empty, empty])
        with self.assertRaisesRegex(ValueError, "empty capture"):
            self.report(self.record("a.json", "seb-receipt", self.receipt(event_stream_sha256=empty)))

    def test_missing_file_and_invalid_manifest_conventions(self):
        a = self.record("a.json", "seb-receipt")
        self.assertEqual(self.report(a, details=True)["runs"][0]["telemetry"], "missing")
        for record in (a | {"exit_code": 0},
                       a | {"source": {"kind": "legacy-cli", "path": "../legacy"}},
                       a | {"source": {"kind": "unknown", "path": "x"}}):
            with self.assertRaises(ValueError):
                self.report(record)

    def test_summary_remains_bounded_for_missing_v1_runs(self):
        records = [dict(run_id=f"run{i}", project="SEB", workflow="audit", stage="worker",
                        stream=f"missing{i}.jsonl", exit_code=0) for i in range(200)]
        self.manifest.write_text(json.dumps(dict(schema_version=1, runs=records)))
        cmd = [sys.executable, "-B", str(TOOLS / "cro.py"), "profile", str(self.manifest)]
        proc = subprocess.run(cmd + ["--summary"], capture_output=True)
        self.assertEqual(proc.returncode, 2)
        report = json.loads(proc.stdout)
        self.assertLess(len(proc.stdout), 4096)
        self.assertEqual(report["totals"]["unknown_usage_runs"], 200)
        self.assertIsNone(report["totals"]["known_total_tokens"])
        self.assertFalse(report.keys() & {"groups", "runs", "unavailable_run_ids"})
        conflict = subprocess.run(cmd + ["--details", "--summary"], capture_output=True)
        self.assertEqual(conflict.returncode, 2)


class UnittestCompact(unittest.TestCase):
    def compact(self, raw):
        return compact_unittest(io.BytesIO(raw))

    def test_success_skip_and_warning(self):
        raw = (b"test_expected_failure (demo.Suite) ... ok\n"
               b"test_error_handler (demo.Suite) ... ok\n"
               b"test_blocked (demo.Suite) ... skipped 'reason'\n"
               b"demo.py:7: UserWarning: sensitive warning\n"
               b"  warn('...')\n\n----------\nRan 3 tests in 0.005s\n\nOK (skipped=1)\n")
        result = self.compact(raw)
        self.assertEqual(result["cases"]["count"], 0)
        self.assertEqual(result["summary"]["tests"], 3)
        self.assertEqual(result["outcome"]["counts"], {"skipped": 1})
        self.assertEqual(result["skipped"]["locations"], [3])
        self.assertEqual(result["warnings"]["locations"], [4])
        self.assertEqual(result["source_sha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(result["verdict"], "requires_source_check")
        self.assertNotIn("sensitive", json.dumps(result))

    def test_multiple_tracebacks_and_failed_outcome(self):
        raw = (b"test_a (demo.Test) ... FAIL\n"
               b"==========\nFAIL: test_a\n----------\nTraceback (most recent call last):\n"
               b"AssertionError: first\n\n==========\nERROR: setUpClass\n----------\n"
               b"Traceback (most recent call last):\nRuntimeError: inner\n\n"
               b"Traceback (most recent call last):\nRuntimeError: outer\n\n"
               b"----------\nRan 1 test in 0.005s\n\nFAILED (failures=1, errors=1)\n")
        result = self.compact(raw)
        self.assertEqual(result["cases"]["locations"], [{"line": 1, "kind": "fail"}])
        self.assertEqual(result["diagnostics"]["locations"], [
            {"kind": "fail", "range": [3, 6], "traceback_range": [5, 6]},
            {"kind": "error", "range": [9, 15], "traceback_range": [11, 15]}])
        self.assertEqual(result["outcome"]["counts"], {"failures": 1, "errors": 1})
        self.assertEqual(result["verdict"], "requires_source_check")

    def test_unexpected_success_and_truncated_traceback(self):
        result = self.compact(b"E.u\nUNEXPECTED SUCCESS: test_u\nTraceback (most recent call last):\n")
        self.assertIsNone(result["summary"])
        self.assertIsNone(result["outcome"])
        self.assertEqual(result["diagnostics"]["locations"],
                         [{"kind": "unexpected_success", "range": [2, 3], "traceback_range": [3, 3]}])

    def test_colored_outcome_and_skip_reason_containing_ok(self):
        log = (b"OK\n"
               b"test_demo (demo.Test) ... \x1b[33mskipped 'detail ... ok'\x1b[0m\n"
               b"Ran 1 test in 0.004s\n\x1b[32mOK (skipped=1)\x1b[0m\n")
        report = self.compact(log)
        self.assertEqual(report["skipped"]["locations"], [2])
        self.assertEqual(report["outcome"]["line"], 4)
        self.assertIsNone(self.compact(log + b"Ran 1 test in 0.003s\n")["outcome"])

    def test_warnings_and_diagnostics_have_bounded_indexes(self):
        raw = b"WARNING: hidden\n" * 14 + b"ERROR: test_failure\n----------\nbad\n==========\n" * 12
        result = self.compact(raw)
        self.assertEqual(result["warnings"]["omitted"], 4)
        self.assertEqual(result["diagnostics"]["omitted"], 2)
        self.assertEqual(result["diagnostics"]["locations"][-1]["range"], [59, 61])

    def test_line_selection_is_exact_and_hashed(self):
        raw = b"encoded \xc3\xa9\r\nsecret\nlast"
        report = json.loads(select_lines(io.BytesIO(raw), ["3", "1"]))
        self.assertEqual(report["source_sha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(report["selected"], [{"start": 1, "end": 1, "lines": ["encoded é\r\n"]},
                                              {"start": 3, "end": 3, "lines": ["last"]}])
        self.assertNotIn("secret", str(report))
        for ranges in (["1", "1-2"], ["0"], ["3-2"], ["4"], ["1-101"], ["1"] * 9):
            with self.subTest(ranges=ranges), self.assertRaises(ValueError):
                select_lines(io.BytesIO(raw), ranges)

    def test_compact_default_and_bound_failure_at_cli(self):
        with tempfile.TemporaryDirectory() as folder:
            log = Path(folder) / "log"
            data = b"WARNING " + b"x" * 5000
            log.write_bytes(data)
            cmd = [sys.executable, "-B", str(TOOLS / "cro.py"), "compact", str(log)]
            implicit = subprocess.check_output(cmd)
            self.assertEqual(implicit, subprocess.check_output(cmd + ["--format", "generic"]))
            fail = subprocess.run(cmd + ["--lines", "1"], capture_output=True)
            self.assertEqual((fail.returncode, fail.stdout), (2, b""))
            self.assertNotIn(b"xxxx", fail.stderr)
            self.assertEqual(log.read_bytes(), data)

    def test_json_escaping_also_counts_toward_output_bound(self):
        with self.assertRaisesRegex(ValueError, "byte limit"):
            select_lines(io.BytesIO(("é" * 40).encode()), ["1"], 256)
