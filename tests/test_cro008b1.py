"""Failure injection for recovery and fail-closed worker boundaries."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import unittest

import test_cro008b as fixtures
from cro_compaction_recovery import PROGRESS, RecoveryJournal, compact
from cro_dispatch import worker
from cro_execution_authority import authorized, intent_digest


class RecoverySafetyTests(unittest.TestCase):
    def setUp(self):
        from tempfile import TemporaryDirectory
        from cro_execution_state import ExecutionLedger

        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.ledger = ExecutionLedger(Path(directory.name) / "journal")
        self.journal = RecoveryJournal(self.ledger)

    def test_out_of_order_duplicates_and_terminal_are_immutable(self):
        a = "a" * 64
        self.assertTrue(self.journal.reserve("workspace", "execution", 2, binding=a))
        def record(state, **changes):
            args = {"scope": "workspace", "execution": "execution", "request": 2, "binding": a}
            return self.journal.append(state=state, **(args | changes))

        self.assertFalse(record("CHECKPOINT_REVALIDATED"))
        self.assertFalse(record("COMPACTION_RECOMMENDED", scope="other"))
        self.assertFalse(record("COMPACTION_RECOMMENDED", request=3))
        self.assertFalse(record("COMPACTION_RECOMMENDED", binding="b" * 64))
        for state in PROGRESS[1:]:
            self.assertTrue(record(state))
            self.assertFalse(record(state))
        history = self.journal.history("workspace", "execution")
        self.assertEqual([row[0] for row in history], list(PROGRESS))
        self.assertEqual(self.journal.pause("workspace", "execution", request=2, binding=a), "RECOVERY_VERIFIED")
        self.assertEqual(self.journal.history("workspace", "execution"), history)

    def test_restart_at_every_transition_never_sends_again(self):
        for index, phase in enumerate(PROGRESS[:-1]):
            scope = f"workspace-{index}"
            with self.subTest(phase=phase):
                self.assertTrue(self.journal.reserve(scope, "attempt", 1))
                for state in PROGRESS[1:index + 1]:
                    self.assertTrue(self.journal.append(scope, "attempt", state))
                reopened = RecoveryJournal(self.ledger)
                self.assertEqual(reopened.reconcile(scope, "attempt", confirmed_owner_inactive=lambda *_: True),
                                 "PAUSED_AFTER_FAILURE")
                self.assertFalse(reopened.reserve(scope, "attempt", 1))
                self.assertFalse(reopened.reserve(scope, "other-attempt", 2))

    def test_pause_is_atomic_when_second_insert_fails(self):
        self.journal.reserve("scope", "attempt", 1)
        with self.ledger.connect() as db:
            db.execute("""CREATE TRIGGER inject_failure BEFORE INSERT ON compaction_events
                WHEN NEW.state='PAUSED_AFTER_FAILURE' BEGIN
                    SELECT RAISE(ABORT, 'injected pause failure');
                END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "injected pause failure"):
            self.journal.reconcile("scope", "attempt", confirmed_owner_inactive=lambda *_: True)
        self.assertEqual([row[0] for row in self.journal.history("scope", "attempt")], ["RESERVED"])
        with self.ledger.connect() as db:
            db.execute("DROP TRIGGER inject_failure")
        self.assertEqual(self.journal.reconcile("scope", "attempt", confirmed_owner_inactive=lambda *_: True),
                         "PAUSED_AFTER_FAILURE")

    def test_concurrent_reservation_and_reconciliation(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda i: self.journal.reserve("scope", f"attempt-{i}", i+1), range(4)))
        self.assertEqual(sum(results), 1)
        execution = f"attempt-{results.index(True)}"
        with ThreadPoolExecutor(max_workers=4) as pool:
            states = list(pool.map(lambda _: self.journal.reconcile(
                "scope", execution, confirmed_owner_inactive=lambda *_: True,
            ), range(4)))
        self.assertEqual(states, ["PAUSED_AFTER_FAILURE"] * 4)
        self.assertEqual([row[0] for row in self.journal.history("scope", execution)],
                         ["RESERVED", "RECOVERY_REQUIRED", "PAUSED_AFTER_FAILURE"])

    def test_pause_cannot_overwrite_concurrent_completion(self):
        self.journal.reserve("scope", "attempt", 1)
        for phase in PROGRESS[1:-1]:
            self.assertTrue(self.journal.append("scope", "attempt", phase))

        def concurrent_completion(scope, execution):
            self.assertTrue(self.journal.append(scope, execution, "RECOVERY_VERIFIED"))
            return True

        self.assertEqual(self.journal.reconcile("scope", "attempt", confirmed_owner_inactive=concurrent_completion),
                         "RECOVERY_VERIFIED")


class FallbackTests(unittest.TestCase):
    def test_observed_compaction_defers_before_host_callbacks(self):
        fixture = fixtures.CompactionTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)

        def forbidden(*_):
            self.fail("production compaction should defer before signaling any host callback")

        result = compact(fixture.journal, None, intent=fixture.intent, thread_id="owned",
                         request_id=1, workspace=fixture.root, policy_sha256=fixture.policy,
                         snapshot_provider=forbidden, governing_lookup=forbidden, available=forbidden,
                         wall_clock=forbidden, monotonic=forbidden, event_matches=forbidden,
                         restore_context=forbidden, attest=forbidden, evidence_basis="observed")
        self.assertEqual(result["status"], "SAFE_DEFERRED")
        self.assertEqual(result["native_compaction"], "unchanged")

    def test_nonpublic_dispatch_denied_despite_exact_transfer_grant(self):
        fixture = fixtures.ExecutionTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        for adapter in ("codex_cli", "codex_app_server"):
            for sensitivity in ("operational", "private"):
                with self.subTest(adapter=adapter, sensitivity=sensitivity):
                    intent = fixture.intent | {"adapter": adapter, "sensitivity": sensitivity}
                    grant = fixture.grant | {"intent_sha256": intent_digest(intent)}
                    self.assertFalse(authorized(intent, workspace=fixture.root, governing_lookup=lambda _: grant,
                                                available=lambda *_: True, now=fixture.now, prompt=fixture.prompt))
                    output = worker(intent, workspace=fixture.root, executable=None, prompt=fixture.prompt,
                                    ledger=fixture.ledger, governing_lookup=lambda _: grant, available=lambda *_: True,
                                    budget=lambda _: True, review=lambda _: True, cancelled=lambda: False)
                    self.assertEqual(output["status"], "BLOCKED")
        self.assertEqual(fixture.ledger.history(fixture.intent["execution"]), [])

    def test_conflicting_early_correlated_events_and_forged_ack_do_not_restore(self):
        fixture = fixtures.CompactionTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        first = fixture.event("turn-1")
        second = fixture.event("turn-1")
        second["params"]["item"]["id"] = "distinct-item"
        result, sent = fixture.invoke(iter([{"id": True, "result": {}}, first, first, second,
                                           {"id": 1, "result": {}}]))
        self.assertEqual(len(sent), 1)
        self.assertEqual(result["status"], "PAUSED_AFTER_FAILURE")
