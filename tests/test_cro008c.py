"""Run with CRO_CEE_RELEASE pointing to the verified real CEE checkout or installation."""

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "plugins/cro/tools"))
from cro_cee_outbox import Outbox
from cro_cee_peer import LocalCEE, advisory, submit_resource

RELEASE = os.getenv("CRO_CEE_RELEASE")


@skipUnless(RELEASE, "set CRO_CEE_RELEASE for actual isolated counterpart acceptance")
class ExchangeTests(TestCase):
    @classmethod
    def setUpClass(cls):
        cls.release = Path(RELEASE).resolve(strict=True)
        sys.path.insert(0, str(cls.release))
        from cee import cro008
        if Path(cro008.__file__).resolve().parent.parent != cls.release:
            raise RuntimeError("incorrect CEE counterpart loaded")

    def setUp(self):
        from cee.registry import Registry
        from cee.trust import enroll

        location = TemporaryDirectory()
        self.addCleanup(location.cleanup)
        self.root = Path(location.name).resolve()
        self.registry = Registry(self.root / "cee")
        self.outbox = Outbox(self.root / "cro")
        self.scope = {"workspace": "fixture", "package": "cro", "skill": "resource-director",
                      "version": "0.1.8", "source_digest": "a" * 64}
        self.writer = self.root / "writer"
        self.reviewer = self.root / "reviewer"
        for file, byte in ((self.writer, b"1"), (self.reviewer, b"2")):
            file.touch(mode=0o600)
            file.write_bytes(byte * 32)
        enroll(self.registry, "cro-observer", "observer", self.scope, ["controlled"], self.writer)
        enroll(self.registry, "cee-reviewer", "reviewer", self.scope, ["controlled"], self.reviewer)
        self.now = datetime.now(timezone.utc)
        self.expiry = self.now + timedelta(hours=1)
        self.peer = self.new_peer()

    def new_peer(self, **changes):
        options = dict(scope=self.scope, basis="controlled", actor="cro-observer", credential=self.writer,
                       expires_at=self.expiry, active=lambda: True, clock=lambda: self.now)
        return LocalCEE(self.registry, **(options | changes))

    def evidence(self, **changes):
        return ({key: value for key, value in self.scope.items() if key != "source_digest"}
                | {"schema": "cro.cee.outbox.v1", "kind": "routing", "basis": "controlled",
                   "source_sha256": self.scope["source_digest"], "correlation_id": "run",
                   "evidence_ref": "route-fixture"} | changes)

    def count(self, table):
        with self.registry.connection() as db:
            return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    def test_actual_signed_delivery_unknowns_and_cohort(self):
        from cee import learning
        import json

        event = self.evidence()
        identity = self.outbox.enqueue(event)["id"]
        self.assertEqual(self.peer.deliver(self.outbox), {"status": "accepted", "id": identity})
        self.assertEqual(self.peer.deliver(self.outbox)["status"], "empty")
        self.assertEqual(self.count("cro008_receipts"), 1)
        from cee.store import now
        submit_resource(self.peer, identity="known-retrieval", at=now(), category="retrieval",
                        reference="route-fixture", receipt={"status": "VERIFIED", "effective": {"model": "claim"},
                                                            "usage": {"retrieved_bytes": 32, "input_tokens": 14,
                                                                      "raw_prompt": "must-not-transfer"}})
        self.assertEqual(learning.process(self.registry)["processed"], 2)
        self.assertEqual(learning.process(self.registry)["processed"], 0)
        self.assertEqual(self.count("lessons"), 0)
        with self.registry.connection() as db:
            rows = db.execute("SELECT basis,payload FROM evidence").fetchall()
        self.assertTrue(all(row[0] == "controlled" for row in rows))
        for _, raw in rows:
            payload = json.loads(raw)
            self.assertIsNone(payload["effective_model"])
            self.assertEqual(payload["quality_acceptance"], "unknown")
        self.assertNotIn("must-not-transfer", str(rows))

    def test_expiry_cohort_scope_revocation_and_invalid_credential(self):
        expired = self.new_peer(expires_at=self.now - timedelta(seconds=1))
        self.assertEqual(expired.deliver(self.outbox)["status"], "deferred")
        for changes in ({"basis": "observed"}, {"package": "other"}):
            item = self.evidence(**changes)
            identity = self.outbox.enqueue(item)["id"]
            with self.assertRaises(ValueError):
                self.peer.accept(identity, item)
            self.assertEqual(self.peer.deliver(self.outbox)["status"], "empty")
        self.outbox.enqueue(self.evidence(workspace="other"))
        self.assertEqual(self.peer.deliver(self.outbox)["status"], "empty")
        other = self.new_peer(scope=self.scope | {"workspace": "other"})
        self.assertEqual(other.deliver(self.outbox)["status"], "quarantined")
        self.outbox.enqueue(self.evidence(evidence_ref="bad-key"))
        invalid = self.new_peer(credential=self.reviewer)
        self.assertEqual(invalid.deliver(self.outbox)["status"], "quarantined")
        with self.registry.connection() as db:
            db.execute("UPDATE producers SET active=0 WHERE id='cro-observer'")
        self.outbox.enqueue(self.evidence(evidence_ref="revoked"))
        self.assertEqual(self.peer.deliver(self.outbox)["status"], "quarantined")
        self.assertEqual(self.count("evidence"), 0)

    def test_lost_ack_reopens_both_registries_and_deduplicates(self):
        from cee.registry import Registry

        identity = self.outbox.enqueue(self.evidence())["id"]
        accepted = self.peer._contract.accept

        def lost(*args):
            accepted(*args)
            raise TimeoutError("fixture lost the reply")

        with patch.object(self.peer._contract, "accept", side_effect=lost):
            self.assertEqual(self.peer.deliver(self.outbox)["status"], "deferred")
        self.assertEqual(self.count("evidence"), 1)
        self.registry = Registry(self.registry.directory)
        self.outbox = Outbox(self.root / "cro")
        self.peer = self.new_peer()
        self.assertEqual(self.peer.deliver(self.outbox)["status"], "empty")
        self.now += timedelta(seconds=16)
        self.assertEqual(self.peer.deliver(self.outbox), {"status": "accepted", "id": identity})
        self.assertEqual(self.count("evidence"), 1)

    def test_corruption_and_bad_ack_quarantine_with_actual_peer(self):
        identity = self.outbox.enqueue(self.evidence())["id"]
        with self.outbox._connect() as db:
            db.execute("UPDATE pending_evidence SET payload='{}' WHERE digest=?", (identity,))
        self.assertEqual(self.peer.deliver(self.outbox)["reason"], "invalid_envelope")
        self.outbox.enqueue(self.evidence(evidence_ref="bad-ack"))
        original = self.peer._contract.accept

        def misbound(*args):
            return original(*args) | {"workspace": "other"}

        with patch.object(self.peer._contract, "accept", side_effect=misbound):
            self.assertEqual(self.peer.deliver(self.outbox)["status"], "quarantined")
        self.assertEqual(self.count("evidence"), 1)

    def submit(self, actor, kind, identity, payload, credential):
        from cee.intake import receive
        from cee.learning import process
        from cee.store import now
        from cee.trust import sign

        record = {"schema": "cee.evidence.v2", "scope": self.scope, "basis": "controlled",
                  "actor": actor, "kind": kind, "id": identity, "at": now(), "payload": payload}
        result = receive(self.registry, record, sign(record, credential), credential)
        process(self.registry)
        return result

    def test_failure_then_review_then_advisory_and_recurrence(self):
        from cee import cro008, learning
        from cee.store import now

        self.outbox.enqueue(self.evidence(kind="retrieval"))
        self.assertEqual(self.peer.deliver(self.outbox)["status"], "accepted")
        receipt = {"status": "FAILED", "usage": {"retrieved_bytes": 5, "source_bytes": 7}}
        options = dict(identity="deterministic-failure", at=now(), category="retrieval",
                       reference="route-fixture", receipt=receipt)
        self.assertEqual(submit_resource(self.peer, **options)["status"], "recorded")
        self.assertEqual(submit_resource(self.peer, **options)["status"], "duplicate")
        learning.process(self.registry)
        self.assertEqual(self.count("lessons"), 1)
        with self.registry.connection() as db:
            lesson = db.execute("SELECT id FROM lessons").fetchone()[0]
        decision = {"lesson": lesson, "revision": 1, "reference": "independent-review-fixture"}
        policy = "b" * 64
        applicability = {"task_family": "bounded_retrieval", "environment": "codex_local",
                         "facts": ["retrieval_failed"], "basis": "controlled"}
        defaults = dict(actor="cee-reviewer", credential=self.reviewer, lesson=lesson, policy=policy, **applicability)
        with self.assertRaises(ValueError):
            cro008.return_reference(self.registry, self.scope, **defaults)
        self.submit("cee-reviewer", "validate", "independent-review", decision, self.reviewer)
        signed = cro008.return_reference(self.registry, self.scope, **defaults)

        def read(record=signed, **overrides):
            params = dict(scope=self.scope, policy=policy, **applicability) | overrides
            return advisory(self.registry, record, self.reviewer, **params)

        result = read()
        self.assertEqual(result["guidance_reference"], "use_native_fallback_and_diagnose")
        self.assertEqual(result["validation"], "validated")
        self.assertFalse(result["automatic_policy_change"])
        self.assertEqual(read(policy="d" * 64)["status"], "policy_conflict")
        self.assertEqual(read(basis="observed")["status"], "out_of_scope")
        self.assertEqual(read(facts=[])["status"], "out_of_scope")
        self.assertEqual(read(signed | {"signature": "0" * 64})["status"], "validation_required")
        submit_resource(self.peer, identity="outcome-fixture", at=now(), category="retrieval",
                        reference=result["lesson_ref"], receipt={"status": "COMPLETED", "usage": {"retrieved_bytes": 3}})
        learning.process(self.registry)
        self.assertEqual(self.count("lessons"), 1)
        self.submit("cro-observer", "recurrence", "observed-fixture-recurrence", decision, self.writer)
        self.assertEqual(read()["status"], "validation_required")

    def test_conflicting_reviewed_guidance_is_rejected(self):
        from cee import cro008

        applicability = {"task_family": "retrieval", "environment": "local", "facts": ["logs"],
                         "basis": "controlled"}
        options = dict(actor="cee-reviewer", credential=self.reviewer, policy="c" * 64, **applicability)
        for i, guidance in enumerate(("prefer_targeted", "prefer_full")):
            proposal = {"topic": "retrieval", "category": "failure_pattern", "finding": "oversized",
                        "guidance": guidance, "authority": "fixture",
                        "applicability": {"task_family": "retrieval", "environment": "local", "requires": ["logs"]}}
            self.submit("cro-observer", "candidate", f"candidate-{i}", proposal, self.writer)
            with self.registry.connection() as db:
                lesson = db.execute("SELECT id FROM lessons WHERE json_extract(proposal,'$.guidance')=?",
                                    (guidance,)).fetchone()[0]
            self.submit("cee-reviewer", "validate", f"review-{i}",
                        {"lesson": lesson, "revision": 1, "reference": "fixture"}, self.reviewer)
            if i == 0:
                signed = cro008.return_reference(self.registry, self.scope, lesson=lesson, **options)
        self.assertEqual(advisory(self.registry, signed, self.reviewer, scope=self.scope,
                                  policy=options["policy"], **applicability)["status"], "validation_required")

    def test_cee_rollback_before_commit_and_bounded_retry(self):
        from cee import cro008

        self.outbox.enqueue(self.evidence())
        original = cro008.append

        def crash(*args, **kwargs):
            original(*args, **kwargs)
            raise TimeoutError("interrupted before CEE COMMIT")

        with patch.object(cro008, "append", side_effect=crash):
            self.assertEqual(self.peer.deliver(self.outbox)["status"], "deferred")
        self.assertEqual(self.count("evidence"), 0)
        self.now += timedelta(seconds=16)
        self.assertEqual(self.peer.deliver(self.outbox)["status"], "accepted")
        self.outbox.enqueue(self.evidence(correlation_id="unavailable"))
        with patch.object(cro008, "accept", side_effect=TimeoutError):
            for _ in range(4):
                self.assertEqual(self.peer.deliver(self.outbox)["status"], "deferred")
                self.now += timedelta(minutes=3)
            self.assertEqual(self.peer.deliver(self.outbox)["reason"], "retry_limit")
        self.assertEqual(self.count("evidence"), 1)

    def test_protocol_mismatch_preserves_queue(self):
        from cee import cro008

        self.outbox.enqueue(self.evidence())
        with patch.object(cro008, "RETURN", "cee.cro.learning.v2"):
            with self.assertRaisesRegex(ValueError, "incompatible"):
                self.new_peer()
        self.assertEqual(len(self.outbox.pending("fixture")), 1)

    def test_local_commit_failure_replays_existing_cee_receipt(self):
        import sqlite3

        identity = self.outbox.enqueue(self.evidence())["id"]
        with self.outbox._connect() as db:
            db.execute("""CREATE TRIGGER fail_commit BEFORE INSERT ON delivery_receipts
                          BEGIN SELECT RAISE(ABORT,'CRO receipt injection'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "CRO receipt injection"):
            self.peer.deliver(self.outbox)
        self.assertEqual(self.count("evidence"), 1)
        self.assertEqual(len(self.outbox.pending("fixture")), 1)
        with self.outbox._connect() as db:
            db.execute("DROP TRIGGER fail_commit")
        result = self.peer.deliver(Outbox(self.root / "cro"))
        self.assertEqual(result, {"status": "accepted", "id": identity})
        self.assertEqual(self.count("cro008_receipts"), 1)

    def test_attested_effective_and_quality_use_separate_local_authority(self):
        from cee.store import now
        import json

        receipt = {"status": "COMPLETED", "requested": {"model": "request", "reasoning": "high"},
                   "effective": {"model": "self-claimed", "reasoning": "low"}}
        result = submit_resource(self.peer, identity="execution-attested", at=now(),
                                 category="routing", reference="route-fixture", receipt=receipt,
                                 verify_attestation=lambda *_: {"effective_model": "verified-worker",
                                                                 "quality_reference": "review-receipt"})
        self.assertEqual(result["quality_reference"]["status"], "recorded")
        with self.registry.connection() as db:
            rows = [json.loads(row[0]) for row in db.execute("SELECT payload FROM evidence")]
        self.assertEqual({row["reference"] for row in rows}, {"route-fixture", "review-receipt"})
        self.assertTrue(all(row["effective_model"] == "verified-worker" for row in rows))
        self.assertTrue(all(row["task_result"] == "unknown" for row in rows))
        self.assertNotIn("self-claimed", str(rows))

    def test_dual_workspace_peers_leave_unrelated_pending(self):
        from cee.trust import enroll

        other_scope = self.scope | {"workspace": "separate"}
        key = self.root / "separate-key"
        key.touch(mode=0o600)
        key.write_bytes(b"3" * 32)
        enroll(self.registry, "second-observer", "observer", other_scope, ["controlled"], key)
        other = self.new_peer(scope=other_scope, actor="second-observer", credential=key)
        first = self.outbox.enqueue(self.evidence())["id"]
        second = self.outbox.enqueue(self.evidence(workspace="separate"))["id"]
        self.assertEqual(other.deliver(self.outbox)["id"], second)
        self.assertEqual(self.peer.deliver(self.outbox)["id"], first)
        self.assertEqual(self.count("evidence"), 2)

    def test_workspace_optout_and_legacy_outbox_state(self):
        from cee.selective import opt_out

        # Existing outboxes contain these two tables and no retry state.
        with self.outbox._connect() as db:
            self.assertIsNone(db.execute(
                "SELECT name FROM sqlite_master WHERE name='delivery_retry'",
            ).fetchone())
        identity = self.outbox.enqueue(self.evidence())["id"]
        opt_out(self.registry, self.scope["workspace"], disabled=True)
        result = self.peer.deliver(Outbox(self.root / "cro"))
        self.assertEqual(result, {"id": identity, "status": "rejected"})
        self.assertEqual(self.count("evidence"), 0)
        with self.outbox._connect() as db:
            self.assertEqual(db.execute("PRAGMA quick_check").fetchone()[0], "ok")
            self.assertEqual(db.execute("SELECT count(*) FROM pending_evidence").fetchone()[0], 1)
        opt_out(self.registry, self.scope["workspace"], disabled=False)
        self.assertEqual(self.peer.accept(identity, self.evidence())["status"], "rejected")

    def test_durable_typed_delivery_recovers_between_two_cee_commits(self):
        from cee import intake
        from cee.store import now

        event = self.evidence(kind="retrieval")
        receipt = {"status": "FAILED", "usage": {"retrieved_bytes": 12, "transcript": "private fixture"}}
        at = now()
        identity = self.peer.queue_resource(self.outbox, event, at=at, category="retrieval", receipt=receipt)["id"]
        self.assertEqual(self.peer.queue_resource(self.outbox, event, at=at, category="retrieval",
                                                  receipt=receipt)["status"], "duplicate")
        with patch.object(intake, "receive", side_effect=TimeoutError("before typed commit")):
            self.assertEqual(self.peer.deliver(self.outbox)["status"], "deferred")
        self.assertEqual(self.count("evidence"), 1)
        self.now += timedelta(seconds=16)
        result = self.peer.deliver(Outbox(self.root / "cro"))
        self.assertEqual(result, {"status": "accepted", "id": identity})
        self.assertEqual(self.count("evidence"), 2)
        self.assertEqual(self.count("cro008_receipts"), 1)
