"""CRO-008D production-format reporting fixtures, without production writes."""

from datetime import timedelta
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from test_observe import TOOLS
from cro_cee_outbox import Outbox
from cro_compaction_recovery import RecoveryJournal
from cro_execution_state import ExecutionLedger, execute_once, reserve_followup, execute_followup
from cro_observe import _daily_report
from cro_observe_report import export, markdown, publish
from cro_observe_store import connect, insert
from cro_orchestration_report import inspect_chain, observation_window, production_snapshot, window_snapshot

DAY = "2026-06-04"
STAMP = "2026-06-03 17:00:00"


class UnifiedReportingTests(unittest.TestCase):
    def setUp(self):
        location = TemporaryDirectory()
        self.addCleanup(location.cleanup)
        self.root = Path(location.name).resolve()
        self.state = self.root / "orchestration-production"
        self.ledger = ExecutionLedger(self.state)
        self.start, self.end = observation_window(DAY)

    def stamp(self, table, stamp=STAMP):
        with self.ledger.connect() as db:
            db.execute(f"UPDATE {table} SET recorded_at=?", (stamp,))

    def report(self):
        return window_snapshot(self.root, self.start, self.end)

    @staticmethod
    def dispatch():
        return {"status": "COMPLETED", "adapter": "local_verify_artifacts",
                "usage": {"input_tokens": 9, "cached_input_tokens": 3, "output_tokens": 2}}

    def test_deduplicated_chain_usage_and_boundaries(self):
        contract = {"side_effects": "repeat-safe", "capabilities": ["verify"],
                    "quality_gates": ["independent"], "independent_review": True}
        options = {"plan": {"execution_mode": "LOCAL"}, "authorize": lambda *_: True,
                   "budget": lambda *_: True, "dispatch": self.dispatch}
        first = execute_once(self.ledger, "root", **options, verify=lambda _: False, chain_contract=contract)
        self.assertEqual(first["status"], "QUALITY_REJECTED")
        plan = contract | options["plan"] | {"selected_resource": "fixture", "followup_kind": "fallback",
                                            "remaining_budget_ms": 10}
        self.assertTrue(reserve_followup(self.ledger, chain="root", parent="root", execution="followup",
                                        reason="quality", settings=None, contract=contract,
                                        authorize=lambda *_: True, budget=lambda *_: True, followup_plan=plan))
        self.assertEqual(execute_followup(self.ledger, "followup", contract=contract,
                                         **(options | {"plan": plan}), verify=lambda _: True)["status"], "VERIFIED")
        self.stamp("execution_events")
        self.stamp("execution_chains")
        daily = self.report()["execution"]
        self.assertEqual(daily["followups"], {"fallback": 1})
        self.assertEqual(daily["attribution_coverage"]["effective_model"], 0)
        self.assertEqual(daily["usage"]["uncached_input_tokens"]["known"], 12)
        self.assertEqual(daily["complete_chain_usage"]["known_worker_subtotal"]["input_tokens"], 18)
        self.assertEqual(daily["attempts"], {"QUALITY_REJECTED": 1, "VERIFIED": 1})
        diagnostic = inspect_chain(self.root, "root", limit=2)
        self.assertTrue(diagnostic["truncated"])
        self.assertEqual([row["state"] for row in diagnostic["transitions"]], ["PLANNED", "AUTHORIZED"])
        with self.ledger.connect() as db:
            db.execute("UPDATE execution_events SET recorded_at=? WHERE execution='root'", ("2026-06-03 16:59:59",))
        self.assertIsNone(self.report()["execution"]["complete_chain_usage"]["known_worker_subtotal"])

    def test_compaction_basis_and_safe_deferred_not_native_occurrence(self):
        journal = RecoveryJournal(self.ledger)
        journal.record_safe_deferred("scope", "execution", "runtime_unknown")
        journal.record_safe_deferred("scope", "execution", "runtime_unknown")
        self.assertTrue(journal.reserve("scope", "other", 1))
        self.assertTrue(journal.append("scope", "other", "COMPACTION_RECOMMENDED", {"basis": "controlled"}))
        self.stamp("compaction_advice")
        self.stamp("compaction_events")
        result = self.report()
        self.assertEqual(result["safe_deferred_decisions"], {"runtime_unknown": 1})
        self.assertEqual(result["execution"]["compaction_stages_by_basis"]["controlled"], {"COMPACTION_RECOMMENDED": 1})
        self.assertNotIn("COMPACTION_OBSERVED", result["execution"]["compaction_stages_by_basis"]["controlled"])

    def test_historical_or_inaccessible_source_stays_unknown(self):
        with self.ledger.connect() as db:
            db.execute("DROP TABLE execution_events")
            db.execute("CREATE TABLE execution_events(seq INTEGER, execution TEXT, state TEXT, metadata TEXT)")
            db.execute("INSERT INTO execution_events VALUES (1, 'legacy', 'VERIFIED', '{}')")
        self.assertEqual(self.report()["sources"]["execution"], "legacy_untimed")
        self.assertEqual(production_snapshot(self.root, day=DAY)["execution_attempts"], {"VERIFIED": 1})
        self.ledger.path.rename(self.state / "old.sqlite")
        self.ledger.path.write_text("invalid")
        self.assertEqual(self.report()["sources"]["execution"], "unavailable")
        self.ledger.path.unlink()
        (self.state / "old.sqlite").rename(self.ledger.path)
        self.assertEqual(self.report()["sources"]["execution"], "legacy_untimed")

    def test_cee_cohort_and_local_decision_use_distinct_window(self):
        outbox = Outbox(self.state)
        envelope = {"workspace": "fixture", "package": "cro", "skill": "resource", "version": "0.1.8",
                    "source_sha256": "a" * 64, "kind": "routing", "correlation_id": "request",
                    "basis": "controlled", "evidence_ref": "local-reference", "schema": "cro.cee.outbox.v1"}
        identity = outbox.enqueue(envelope)["id"]
        with outbox._connect() as db:
            db.execute("UPDATE pending_evidence SET recorded_at=?", (STAMP,))
            db.execute("""INSERT INTO delivery_receipts(digest,consumer,status,acknowledgement,recorded_at)
                          VALUES (?,?,?,?,?)""", (identity, "local", "accepted", "ref", "2026-06-04 17:00:00"))
        self.assertEqual(self.report()["cee"]["queued_by_cohort"], {"controlled": 1})
        self.assertEqual(self.report()["cee"]["decisions_by_cohort"], {})
        following = window_snapshot(self.root, self.end, self.end + timedelta(days=1))
        self.assertEqual(following["cee"]["decisions_by_cohort"], {"controlled": {"accepted": 1}})
        self.assertIsNone(following["cee"]["independently_authenticated_portable_acks"])

    def test_daily_markdown_export_and_existing_historical_report(self):
        folder = self.root / "reports"
        folder.mkdir(mode=0o700)
        prior = folder / f"{DAY}.json"
        original = b'{"report_processor_version":"0.1.7"}\n'
        prior.write_bytes(original)
        with connect(self.root) as db, db:
            insert(db, "marker", self.start, "a" * 32, "b" * 32, None, "compaction", {})
            result = _daily_report(db, self.root, DAY)
            publish(self.root, result)
        self.assertEqual(prior.read_bytes(), original)
        self.assertEqual(result["context_observe"]["markers"], 1)
        self.assertIsNone(result["context_observe"]["active_context_tokens"])
        self.assertEqual(result["orchestration"]["lifecycle_coverage"]["passive_only"], 1)
        exported = export(result)
        self.assertEqual(exported["orchestration"], result["orchestration"]["windowed"])
        self.assertIn("Orchestration and exchange", markdown(result))
        self.assertIn("Latest attempt states in window: none recorded", markdown(result))

    def test_conflicting_aliases_and_untimed_metadata_are_not_counted(self):
        self.ledger.append("one", None, "PLANNED")
        with self.ledger.connect() as db:
            data = {"adapter": "codex_app_server", "requested": {"model": "fixture", "reasoning": "medium"},
                    "effective": None, "usage": {"input_tokens": 10, "inputTokens": 12, "cached_input_tokens": 2}}
            db.execute("INSERT INTO execution_events(execution,state,metadata,recorded_at) VALUES (?,?,?,?)",
                       ("one", "COMPLETED", json.dumps(data), STAMP))
            db.execute("UPDATE execution_events SET recorded_at=NULL WHERE state='PLANNED'")
        result = self.report()["execution"]
        self.assertEqual(result["legacy_untimed_rows"], 1)
        self.assertEqual(result["usage"]["input_tokens"]["conflicting"], 1)
        self.assertIsNone(result["usage"]["input_tokens"]["known"])
        self.assertIsNone(result["usage"]["uncached_input_tokens"]["known"])
        self.assertEqual(result["attribution_coverage"]["requested_model"], 1)
        self.assertEqual(result["attribution_coverage"]["effective_model"], 0)

    def test_evaluation_uses_observation_and_deployment_boundaries(self):
        from cro_learning import evaluate
        from cro_observe_store import set_setting

        with connect(self.root) as db, db:
            set_setting(db, "deployment_history", [
                {"at": (self.start - timedelta(hours=1)).isoformat(), "version": "0.1.7"},
                {"at": (self.start + timedelta(hours=1)).isoformat(), "version": "0.1.8"},
            ])
            for i, stamp in enumerate((self.start - timedelta(seconds=1), self.start + timedelta(hours=2), self.end)):
                insert(db, f"response-{i}", stamp, "shared", "fixture", None, "response",
                       {"total_tokens": 10, "input_tokens": 8, "cached_input_tokens": 3,
                        "uncached_input_tokens": 5, "output_tokens": 2, "outcome": "response"})
            evaluation = evaluate(db, self.root, self.start - timedelta(seconds=1), self.end)
        self.assertEqual(evaluation["cumulative"]["observed_sessions"], 1)
        self.assertEqual(evaluation["cumulative"]["usage"]["input_tokens"]["known"], 16)
        self.assertEqual(evaluation["sessions_crossing_period_boundaries"], 1)
        self.assertEqual(set(evaluation["deployment_rollup"]), {"0.1.7", "0.1.8"})

    def test_repeated_advisory_observation_stays_separate_from_adoption(self):
        outbox = Outbox(self.state)
        self.assertTrue(outbox.record_advisory_observation("one", "controlled", "reference_available"))
        self.assertFalse(outbox.record_advisory_observation("one", "controlled", "reference_available"))
        self.assertTrue(outbox.record_advisory_observation("two", "controlled", "validation_required"))
        with outbox._connect() as db:
            db.execute("UPDATE advisory_observations SET recorded_at=?", (STAMP,))
        counts = self.report()["cee"]
        self.assertEqual(counts["advisory_checks_by_cohort"],
                         {"controlled": {"reference_available": 1, "validation_required": 1}})
        self.assertIsNone(counts["confirmed_adoption"])
        self.assertIn("verified_reasoning", counts["unrepresented_cee_fields"])
