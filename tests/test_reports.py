import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

TOOLS = Path(__file__).resolve().parents[1] / "plugins/cro/tools"
sys.path.insert(0, str(TOOLS))
from cro import usage
from cro_reports import json_select, profile


class Reports(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.manifest = self.root / "profile.json"
        self.json = self.root / "report.json"

    def stream(self, name, tokens=1000, output=100, cached=500, reasoning=50,
               missing_cached=False, invalid=False):
        data = dict(input_tokens=tokens, output_tokens=output, cached_input_tokens=cached,
                    reasoning_output_tokens=reasoning)
        if missing_cached:
            data.pop("cached_input_tokens")
        events = [{"type": "thread.started", "thread_id": name},
                  {"type": "turn.started"},
                  {"type": "turn.completed", "usage": data}]
        if invalid:
            events.pop()
        (self.root / name).write_text("\n".join(map(json.dumps, events)) + "\n")

    def record(self, name, project="APS", stage="review", code=0):
        return dict(run_id=name, project=project, workflow="benchmark",
                    stage=stage, stream=name+".jsonl", exit_code=code)

    def manifest_write(self, *records):
        self.manifest.write_text(json.dumps({"schema_version": 1, "runs": records}))
        return self.manifest

    def defaults(self):
        self.stream("a.jsonl")
        self.stream("b.jsonl", tokens=2000, cached=1500)
        return self.manifest_write(self.record("a"), self.record("b", project="SEB"))

    def test_aggregate(self):
        out = profile(self.defaults(), usage, 3200, True)
        self.assertEqual(out["status"], "complete")
        self.assertEqual(out["totals"]["total_tokens"], 3200)
        self.assertEqual(out["totals"]["cached_input_tokens"], 2000)
        self.assertEqual(out["totals"]["uncached_input_tokens"], 1000)
        self.assertEqual(out["totals"]["reasoning_output_tokens"], 100)
        self.assertEqual(out["groups"][0]["project"], "APS")
        self.assertFalse(out["over_budget"])
        self.assertEqual(out["runs"][0]["stream_sha256"],
                         hashlib.sha256((self.root/"a.jsonl").read_bytes()).hexdigest())

    def test_over_budget(self):
        self.assertTrue(profile(self.defaults(), usage, 3199)["over_budget"])

    def test_missing_and_failed_stream(self):
        self.stream("a.jsonl")
        self.stream("bad.jsonl", invalid=True)
        self.manifest_write(self.record("a"), self.record("missing", code=1),
                            self.record("bad"))
        out = profile(self.manifest, usage, 2000)
        self.assertEqual(out["status"], "incomplete")
        self.assertEqual(out["totals"]["unknown_usage_runs"], 2)
        self.assertEqual(out["totals"]["known_total_tokens"], 1100)
        self.assertIsNone(out["totals"]["total_tokens"])
        self.assertIsNone(out["over_budget"])
        self.assertTrue(profile(self.manifest, usage, 1000)["over_budget"])
        self.assertEqual(out["unavailable_run_ids"], ["missing", "bad"])

    def test_worker_error_even_when_usage_available(self):
        self.stream("a.jsonl")
        result = profile(self.manifest_write(self.record("a", code=1)), usage)
        self.assertEqual(result["totals"]["total_tokens"], 1100)
        self.assertEqual(result["totals"]["failed_worker_runs"], 1)
        self.assertEqual(result["status"], "incomplete")

    def test_unknown_cache_preserves_total(self):
        self.stream("a.jsonl", missing_cached=True)
        out = profile(self.manifest_write(self.record("a")), usage)
        self.assertEqual(out["totals"]["total_tokens"], 1100)
        self.assertIsNone(out["totals"]["cached_input_tokens"])
        self.assertIsNone(out["totals"]["uncached_input_tokens"])

    def test_duplicate_id_path_and_bytes(self):
        self.stream("a.jsonl")
        a = self.record("a")
        (self.root/"b.jsonl").write_bytes((self.root/"a.jsonl").read_bytes())
        for duplicate in (a, {**a, "run_id": "other"}, {**a, "stream":"b.jsonl"}, self.record("b")):
            with self.assertRaises(ValueError):
                profile(self.manifest_write(a, duplicate), usage)

    def test_path_escape(self):
        for path in ("../a", "/a", "./a", "a//b", "C:/data", "a\\b"):
            with self.assertRaises(ValueError):
                profile(self.manifest_write({**self.record("a"), "stream": path}), usage)

    def test_symlink(self):
        self.stream("a.jsonl")
        (self.root/"b.jsonl").symlink_to(self.root/"a.jsonl")
        with self.assertRaises(ValueError):
            profile(self.manifest_write(self.record("b")), usage)

    def test_schema_rejection(self):
        for obj in ({}, {"schema_version": True, "runs": [self.record("a")]},
                    {"schema_version": 1, "runs": []},
                    {"schema_version": 1, "runs": [self.record("a", code=True)]}):
            self.manifest.write_text(json.dumps(obj))
            with self.assertRaises(ValueError):
                profile(self.manifest, usage)

    def test_profile_cli_codes(self):
        cmd = [sys.executable, str(TOOLS/"cro.py"), "profile", str(self.defaults())]
        for extra, expected in (([], 0), (["--budget", "1"], 3)):
            proc = subprocess.run(cmd+extra, capture_output=True)
            self.assertEqual(proc.returncode, expected)
            json.loads(proc.stdout)
        self.manifest_write(self.record("nonexistent"))
        proc = subprocess.run(cmd, capture_output=True)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(json.loads(proc.stdout)["status"], "incomplete")

    def test_projection_exact_numbers_and_escapes(self):
        raw = b'{"meta":{"a/b":{"~v":1.234567890123456789E-10}},"slides":[{"id":9007199254740993}],"private":"secret"}'
        self.json.write_bytes(raw)
        out = json_select(self.json, ["/meta/a~1b/~0v", "/slides/0/id"])
        self.assertIn("1.234567890123456789E-10", out)
        self.assertIn("9007199254740993", out)
        self.assertNotIn("secret", out)
        self.assertEqual(json.loads(out)["source_sha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(self.json.read_bytes(), raw)

    def test_pointer_fail_closed(self):
        self.json.write_text('{"a":[1,2],"x":null}')
        for pointers in ([""], ["a"], ["/missing"], ["/a/01"], ["/a/-"], ["/a/2"],
                         ["/~2"], ["/x/a"], ["/a","/a"], []):
            with self.assertRaises(ValueError):
                json_select(self.json, pointers)
        self.assertIsNone(json.loads(json_select(self.json, ["/x"]))["selected"]["/x"])

    def test_oversize_no_partial_output(self):
        self.json.write_text(json.dumps({"a":"x"*5000}))
        proc = subprocess.run([sys.executable, str(TOOLS/"cro.py"), "json-select",
                               str(self.json), "--pointer", "/a"], capture_output=True)
        self.assertEqual(proc.returncode, 2)
        self.assertEqual(proc.stdout, b"")
        self.assertNotIn(b"xxxxx", proc.stderr)

    def test_invalid_json(self):
        for raw in (b'{"a":1,"a":2}', b'{"a": NaN}', b'{"a": Infinity}', b'{', b'\xff'):
            self.json.write_bytes(raw)
            with self.assertRaises(ValueError):
                json_select(self.json, ["/a"])
