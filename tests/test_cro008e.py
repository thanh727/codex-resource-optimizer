"""Restricted release refuses worker dispatch and elective compaction before side effects."""

from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins/cro/tools"))

from cro_execution import run_cli
from cro_native_compaction import run
from cro_release_profile import MARKER, installed_restricted


class RestrictedReleaseTests(unittest.TestCase):
    def test_installed_boundary_fails_closed_before_callbacks(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            tools = root / "tools"
            tools.mkdir()
            (root / MARKER).touch()
            with patch("cro_release_profile.__file__", str(tools / "cro_release_profile.py")):
                self.assertTrue(installed_restricted())
                cli = run_cli(None, workspace=None, prompt=None, model=None, reasoning=None, timeout=None,
                              authorize=None, cancelled=None)
                self.assertEqual(cli["status"], "BLOCKED")
                compact = run(None, thread_id=None, request_id=None, snapshot=None, workspace=None,
                              policy_sha256=None, as_of=None, authorize=None, now=None)
                self.assertEqual(compact["status"], "SAFE_DEFERRED")
                self.assertEqual(compact["native_compaction"], "unchanged")

    def test_duplicate_enqueue_is_counted_without_duplicate_evidence(self):
        from cro_cee_outbox import Outbox

        with TemporaryDirectory() as tmp:
            outbox = Outbox(Path(tmp) / "store")
            event = {"schema": "cro.cee.outbox.v1", "workspace": "fixture", "package": "cro",
                     "skill": "resource-director", "version": "0.1.8", "correlation_id": "fixture",
                     "evidence_ref": "resource", "kind": "routing", "basis": "controlled",
                     "source_sha256": "a" * 64}
            self.assertEqual(outbox.enqueue(event)["status"], "queued")
            self.assertEqual(outbox.enqueue(event)["status"], "duplicate")
            with outbox._connect() as db:
                self.assertEqual(dict(db.execute("SELECT event,count FROM exchange_activity")),
                                 {"enqueue_queued": 1, "enqueue_duplicate": 1})
                self.assertEqual(db.execute("SELECT count(*) FROM pending_evidence").fetchone()[0], 1)

    def test_supported_lifecycle_with_actual_cee(self):
        import json
        from datetime import datetime
        from hashlib import sha256
        import test_cro008c as integration
        from test_cro007 import route_request
        from cro_router_v2 import plan
        from cro_observe import tick
        from cro_observe_store import ZONE, connect
        from cro_foreground import handoff_digest
        from cro_dispatch import foreground
        from cro_execution_authority import intent_digest
        from cro_execution_state import ExecutionLedger

        if not integration.RELEASE:
            self.skipTest("CRO_CEE_RELEASE required")
        integration.ExchangeTests.setUpClass()
        fixture = integration.ExchangeTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        state = fixture.root / "observe"
        state.mkdir(mode=0o700)
        sessions = fixture.root / "codex" / "sessions"
        sessions.mkdir(parents=True)
        session = "586b9907-34ac-45c0-b39c-fa7be287f281"
        rollout = sessions / f"rollout-2026-06-04T00-01-00-{session}.jsonl"
        policy = ("# AGENTS.md instructions\n\n## CRO-FIRST Resource Policy\n"
                  "Use `$cro:resource-director` by default for eligible resource-intensive inspection tasks.")
        rows = [("session_meta", {"id": session, "cwd": str(fixture.root)}),
                ("response_item", {"type": "message", "role": "user", "content": [{"text": policy}]})]
        rollout.write_text("".join(json.dumps({"type": kind, "payload": data,
                                                "timestamp": "2026-06-04T00:01:00+07:00"}) + "\n"
                                   for kind, data in rows))
        now = datetime(2026, 6, 5, 8, tzinfo=ZONE)
        self.assertEqual(plan(route_request())["execution_mode"], "LOCAL")
        item = fixture.root / "evidence"
        item.write_bytes(b"controlled artifact")
        ledger = ExecutionLedger(state / "orchestration-production")
        handoff = {"schema": "cro.foreground.v1", "task": "verified", "workspace": str(fixture.root),
                   "adapter": "local_verify_artifacts", "capabilities": ["artifact-verification"],
                   "budget_seconds": 3, "deliverable": "artifact-verification-receipt",
                   "quality_gates": ["independent"], "independent_review": True, "requested_worker": None,
                   "artifacts": [{"path": "evidence", "sha256": sha256(item.read_bytes()).hexdigest()}]}
        intent = {"schema": "cro.execution.intent.v1", "workspace": str(fixture.root),
                  "task": "verified", "execution": "verified", "adapter": handoff["adapter"],
                  "operation": "local_read", "sensitivity": "private", "resource": "artifact-verifier",
                  "input": handoff["artifacts"], "settings": None, "prompt_sha256": None,
                  "budget_seconds": 3, "handoff_sha256": handoff_digest(handoff)}
        grant = {"intent_sha256": intent_digest(intent), "revoked": False,
                 "expires_at": fixture.expiry.isoformat()}
        options = dict(workspace=fixture.root, ledger=ledger, governing_lookup=lambda _: grant,
                       available=lambda *_: True, reviewed=lambda *_: True,
                       cancelled=lambda: False, clock=lambda: fixture.now)
        self.assertEqual(foreground(intent, handoff, **(options | {
            "governing_lookup": lambda _: grant | {"revoked": True},
        }))["status"], "BLOCKED")
        self.assertEqual(foreground(intent | {"resource": "unapproved"}, handoff, **options)["status"],
                         "BLOCKED")
        receipt = foreground(intent, handoff, **options)
        self.assertEqual(receipt["status"], "VERIFIED")
        with ledger.connect() as db:
            db.execute("UPDATE execution_events SET recorded_at='2026-06-03 17:02:00'")
        fixture.test_failure_then_review_then_advisory_and_recurrence()
        first = tick(state, sessions.parent, now=now, force=True)
        self.assertEqual(first["status"], "ok")
        report = json.loads((state / "reports" / "2026-06-04.json").read_bytes())
        self.assertEqual(report["sessions"], 1)
        self.assertEqual(report["orchestration"]["windowed"]["execution"]["attempts"], {"VERIFIED": 1})
        self.assertEqual(tick(state, sessions.parent, now=now, force=True)["status"], "ok")
        with connect(state) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM events WHERE kind='policy'").fetchone()[0], 1)
