import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"plugins/cro/tools"))
from cro import audit, compact, usage

DEMO = (Path(__file__).resolve().parents[1]/"examples/demo.jsonl").read_bytes().splitlines()


class Check(unittest.TestCase):
    def test_totals(self):
        data = usage(DEMO)
        self.assertEqual((data["uncached_input_tokens"], data["total_tokens"]), (250, 1120))

    def test_budget(self):
        self.assertFalse(usage(DEMO, 1120)["over_budget"])
        self.assertTrue(usage(DEMO, 1119)["over_budget"])

    def test_missing_optional(self):
        turn = json.loads(DEMO[-1])
        del turn["usage"]["cached_input_tokens"]
        data = usage(DEMO + [DEMO[1], json.dumps(turn)])
        self.assertEqual(data["total_tokens"], 2240)
        self.assertIsNone(data["uncached_input_tokens"])

    def test_incomplete(self):
        for lines in ([], DEMO[:-1], DEMO*2, DEMO+[DEMO[-1]], DEMO+[b"{"],
                      DEMO+[b'{"type":"turn.failed"}']):
            with self.assertRaises(ValueError):
                usage(lines)

    def test_ambiguous_json_events_rejected(self):
        for line in (b'{"type":"item.completed","type":"turn.completed"}',
                     b'{"type":"item.completed","value":NaN}'):
            with self.assertRaises(ValueError):
                usage(DEMO[:2]+[line]+DEMO[2:])

    def test_invalid_counts(self):
        for value in (True, -1, 1001, "750"):
            event = json.loads(DEMO[-1])
            event["usage"]["cached_input_tokens"] = value
            with self.assertRaises(ValueError):
                usage(DEMO[:2]+[json.dumps(event)])

    def test_diagnostics(self):
        out = compact(io.BytesIO(b"OK\n"+b"ERROR secret\n"*15+b"warning\n"))
        self.assertEqual(out["omitted_flags"], 6)
        self.assertEqual(out["flagged_lines"][-1], 17)
        self.assertNotIn("secret", str(out))

    def test_clean_log_is_not_verdict(self):
        self.assertEqual(compact([b"ok"])["verdict"], "requires_source_check")

    def test_read_only(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            p = root/"source.py"
            body = "print(json.dumps(secret))\nraise Exception()"
            p.write_text(body)
            (root/"copy.py").symlink_to(p)
            out = audit(root)
            self.assertEqual(out["scanned"], 1)
            self.assertEqual(out["signals"][0]["signal"], "json_stdout")
            self.assertNotIn("secret", str(out))
            self.assertEqual(p.read_text(), body)
