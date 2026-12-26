from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "plugins/cro/tools"), str(ROOT / "scripts")]
import cro_manifest as manifest
import cro_runtime as runtime
import cro_runtime_hook as hook


class Fixtures(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        self.state, self.workspace, self.other, self.home = (
            root / name for name in ("state", "project", "other", "home"))
        for path in (self.state, self.workspace, self.other, self.home):
            path.mkdir(mode=0o700)
        self.file = self.workspace / "fixture.jsonl"
        self.line = b'{"id":"wanted","content":"synthetic evidence"}\n'
        self.file.write_bytes(self.line + b'{"id":"noise","content":"' + b'x' * 300 + b'"}\n')
        lower = patch.object(manifest, "MIN_BYTES", 1)
        lower.start()
        self.addCleanup(lower.stop)

    def prepare(self, cue=False):
        runtime.prepare(self.state, self.workspace, self.file.name, cue)
        return json.loads((self.state / "runtime.json").read_bytes())

    def build(self):
        manifest.build(self.state, self.workspace, self.file.name)

    def query(self, *ids, workspace=None):
        return manifest.query(self.state, workspace or self.workspace, self.file.name, ids)

    def test_preserve_content_duplicates_and_requested_order(self):
        with self.file.open("ab") as output:
            output.write(b'{"id":"wanted","other":1}\n')
        self.build()
        selected = self.line + b'{"id":"wanted","other":1}\n'
        self.assertEqual(self.query("wanted", "unseen", "wanted"), selected * 2)
        self.assertEqual(self.query("unseen"), b"")
        self.assertNotIn(b"synthetic evidence", (self.state / manifest.INDEX).read_bytes())

    def test_invalidated_on_change_and_atomic_failed_rebuild(self):
        self.build()
        original = (self.state / manifest.INDEX).read_bytes()
        old_time = self.file.stat()
        self.file.write_bytes(b"!" + self.file.read_bytes()[1:])
        os.utime(self.file, ns=(old_time.st_atime_ns, old_time.st_mtime_ns))
        with self.assertRaises(manifest.NativeRequired):
            self.query("wanted")
        with self.assertRaises(ValueError):
            self.build()
        self.assertEqual((self.state / manifest.INDEX).read_bytes(), original)
        self.assertFalse(list(self.state.glob(".manifest-*")))

    def test_replacement_after_open_and_mutation_during_read_are_rejected(self):
        self.build()
        replacement = self.workspace / "replacement"
        replacement.write_bytes(self.file.read_bytes())
        with self.assertRaises(manifest.NativeRequired):
            with manifest.source(self.workspace, self.file.name):
                replacement.replace(self.file)
        self.build()
        with self.assertRaises(manifest.NativeRequired):
            with manifest.source(self.workspace, self.file.name):
                self.file.write_bytes(self.line)

    def test_wrong_scope_nonregular_private_and_mutable_sources_rejected(self):
        self.build()
        unrelated = self.other / self.file.name
        unrelated.write_bytes(self.file.read_bytes())
        with self.assertRaises(manifest.NativeRequired):
            self.query("wanted", workspace=self.other)
        self.file.chmod(0o622)
        with self.assertRaises(manifest.NativeRequired):
            self.build()
        self.file.chmod(0o600)
        unrelated.unlink()
        os.link(self.file, unrelated)
        with self.assertRaises(manifest.NativeRequired):
            self.build()
        unrelated.unlink()
        unrelated.symlink_to(self.file)
        with self.assertRaises(manifest.NativeRequired):
            self.query("wanted", workspace=self.other)
        self.file.unlink()
        os.mkfifo(self.file)
        with self.assertRaises(manifest.NativeRequired):
            self.build()
        self.state.chmod(0o755)
        with self.assertRaises(PermissionError):
            self.query("wanted")

    def test_bounds_fail_without_partial_success(self):
        self.build()
        with patch.object(manifest, "MAX_RESULT", len(self.line) - 1), self.assertRaises(manifest.NativeRequired):
            self.query("wanted")
        with patch.object(manifest, "MIN_BYTES", 8192), self.assertRaises(manifest.NativeRequired):
            self.query("wanted")
        for line in (b'{"id":"a","id":"b"}\n', b'{"id":"a","v":NaN}\n', b'{"id":"a"}', b'{"id":4}\n'):
            self.file.write_bytes(line)
            with self.assertRaises(ValueError):
                self.build()

    def test_concurrent_reads_and_atomic_rebuild(self):
        self.build()
        with ThreadPoolExecutor(max_workers=5) as pool:
            writes = pool.submit(self.build)
            reads = list(pool.map(lambda _: self.query("wanted"), range(20)))
            writes.result()
        self.assertEqual(reads, [self.line] * 20)

    def test_registration_preserves_unrelated_hooks_and_restores_exact_bytes(self):
        self.prepare()
        path = self.home / "hooks.json"
        prior = b' { "hooks" : {"Stop": [{"hooks": [{"command":"echo CEE fixture"}]}]}}\n'
        runtime.atomic_write(path, prior)
        runtime.register(self.state, self.home)
        self.assertEqual(json.loads(path.read_text())["hooks"]["Stop"], json.loads(prior)["hooks"]["Stop"])
        self.assertFalse((self.home / "config.toml").exists())
        with self.assertRaises(ValueError):
            runtime.register(self.state, self.home)
        runtime.rollback(self.state, self.home)
        self.assertEqual(path.read_bytes(), prior)

    def test_rollback_preserves_later_edits_and_rejects_symlink(self):
        self.prepare()
        path = self.home / "hooks.json"
        original = self.workspace / "unchanged"
        original.write_text("{}")
        path.symlink_to(original)
        with self.assertRaises(PermissionError):
            runtime.register(self.state, self.home)
        path.unlink()
        runtime.register(self.state, self.home)
        path.write_text("{}\n")
        with self.assertRaises(ValueError):
            runtime.rollback(self.state, self.home)
        self.assertEqual(path.read_text(), "{}\n")
        self.assertEqual(original.read_text(), "{}")

    def test_failed_registration_can_recover_from_saved_original(self):
        self.prepare()
        write = runtime.atomic_write

        def fail_publish(path, data):
            if path.name == "hooks.json":
                raise OSError("injected publish failure")
            write(path, data)

        with patch.object(runtime, "atomic_write", side_effect=fail_publish), self.assertRaises(OSError):
            runtime.register(self.state, self.home)
        runtime.rollback(self.state, self.home)
        self.assertFalse((self.home / "hooks.json").exists())

    def test_hook_scope_concurrent_delivery_and_preserve_repeat_resume(self):
        config = self.prepare(cue=True)
        self.build()
        start = dict(hook_event_name="SessionStart", cwd=str(self.workspace), source="startup", session_id="synthetic")
        self.assertEqual(hook.handle(start | {"cwd": str(self.other)}, self.state, config), {})
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(lambda _: hook.handle(start, self.state, config), range(8)))
        self.assertEqual(sum(bool(response) for response in responses), 1)
        resume = start | {"source": "resume"}
        self.assertEqual(hook.handle(resume, self.state, config), {})
        self.assertEqual(hook.handle(resume, self.state, config), {})
        with closing(sqlite3.connect(self.state / "runtime-v1.sqlite3")) as db:
            self.assertEqual(db.execute("SELECT event,count(*) FROM receipts GROUP BY event").fetchall(),
                             [("resume_observed", 2), ("startup_observed", 1)])

    def test_hook_ignores_unsupported_and_does_not_retain_raw_fields(self):
        config = self.prepare()
        event = dict(hook_event_name="PostToolUse", tool_name="Bash", cwd=str(self.workspace),
                     session_id="raw-session", turn_id="raw-turn", tool_use_id="raw-tool",
                     tool_input={"command": "jq -c --arg id secret-id 'select(.id == $id)' fixture.jsonl"},
                     tool_response="private-output", transcript_path="private-transcript")
        nonevent = event | {"tool_input": {"command": "cat fixture.jsonl"}}
        self.assertEqual(hook.handle(nonevent, self.state, config), {})
        self.assertFalse((self.state / "runtime-v1.sqlite3").exists())
        self.assertEqual(hook.handle(event, self.state, config), {})
        self.assertEqual(hook.handle(event, self.state, config), {})
        with closing(sqlite3.connect(self.state / "runtime-v1.sqlite3")) as db:
            self.assertEqual(db.execute("SELECT event FROM receipts").fetchall(), [("native_lookup_observed",)])
        raw = (self.state / "runtime-v1.sqlite3").read_bytes()
        for value in ("secret-id", "private-output", "private-transcript", "raw-session"):
            self.assertNotIn(value.encode(), raw)

    def test_hook_fails_open_after_lock_and_bad_input(self):
        config = self.prepare()
        hook.record(self.state, "fixture", b"fixture")
        event = dict(hook_event_name="SessionStart", cwd=config["workspace"], source="startup", session_id="fixture")
        cmd = [sys.executable, "-B", str(ROOT / "plugins/cro/tools/cro_runtime_hook.py"), str(self.state),
               hashlib.sha256((self.state / "runtime.json").read_bytes()).hexdigest()]
        with closing(sqlite3.connect(self.state / "runtime-v1.sqlite3")) as db:
            db.execute("BEGIN EXCLUSIVE")
            failed = subprocess.run(cmd, input=json.dumps(event), capture_output=True, text=True, timeout=1)
        for raw in ('{"bad', " " * (hook.MAX_INPUT + 1)):
            trial = subprocess.run(cmd, input=raw, capture_output=True, text=True, timeout=1)
            self.assertEqual((trial.returncode, trial.stdout.strip(), trial.stderr), (0, "{}", ""))
        self.assertEqual((failed.returncode, failed.stdout.strip(), failed.stderr), (0, "{}", ""))


    def setup_signals(self, enabled=True):
        runtime.prepare(self.state, self.workspace, self.file.name, enabled, activation_signals=True)
        config = json.loads((self.state / "runtime.json").read_bytes())
        startup = {"hook_event_name": "SessionStart", "source": "startup",
                   "cwd": config["workspace"], "session_id": "private-session"}
        return config, startup

    def test_activation_receipt_precedes_one_visible_success_and_resume_has_no_second_cue(self):
        cfg, start = self.setup_signals()
        self.build()
        with ThreadPoolExecutor(max_workers=4) as pool:
            outputs = list(pool.map(lambda _: hook.handle(start, self.state, cfg), range(8)))
        signaled = [value for value in outputs if value]
        self.assertEqual(len(signaled), 1)
        self.assertEqual(signaled[0]["systemMessage"], "CRO-FIRST is activated.")
        self.assertIn("hookSpecificOutput", signaled[0])
        record = runtime.activation_summary(self.state, start["session_id"])
        self.assertEqual(record["supervisor"]["outcome"], "activated")
        self.assertEqual(record["supervisor"]["version"], hook.VERSION)
        self.assertGreater(record["supervisor"]["timestamp_unix"], 0)
        self.assertIsInstance(record["supervisor"]["receipt"], int)
        self.assertEqual(record["supervisor"]["method"], "codex_lifecycle_hook")
        self.assertNotIn(start["session_id"].encode(), (self.state / "runtime-v1.sqlite3").read_bytes())
        resumed = start | {"source": "resume"}
        self.assertEqual(hook.handle(resumed, self.state, cfg), {"systemMessage": "CRO-FIRST is activated."})
        self.assertEqual(hook.handle(resumed, self.state, cfg), {})

    def test_activation_unavailable_failed_and_recovery(self):
        cfg, start = self.setup_signals()
        self.assertEqual(hook.handle(start, self.state, cfg), {"systemMessage": "CRO-FIRST is unavailable."})
        self.build()
        resumed = start | {"source": "resume"}
        self.assertIn("hookSpecificOutput", hook.handle(resumed, self.state, cfg))
        (self.state / manifest.INDEX).write_bytes(b"not a database")
        self.assertEqual(hook.handle(resumed, self.state, cfg), {"systemMessage": "CRO-FIRST activation failed."})
        self.assertEqual(hook.handle(resumed, self.state, cfg), {})
        self.build()
        self.assertEqual(hook.handle(resumed, self.state, cfg), {"systemMessage": "CRO-FIRST is activated."})
        with self.file.open("ab") as output:
            output.write(b'{"id":"new"}\n')
        self.assertEqual(hook.handle(resumed, self.state, cfg), {"systemMessage": "CRO-FIRST is unavailable."})
        self.assertEqual(runtime.activation_summary(self.state, start["session_id"])["supervisor"]["decision"],
                         "missing_or_stale_index")

    def test_disabled_plan_and_scope_and_registration_have_no_false_signal(self):
        cfg, start = self.setup_signals(enabled=False)
        self.build()
        self.assertEqual(hook.handle(start | {"cwd": str(self.other)}, self.state, cfg), {})
        self.assertEqual(hook.handle(start, self.state, cfg), {"systemMessage": "CRO-FIRST is unavailable."})
        self.assertEqual(runtime.activation_summary(self.state, start["session_id"])["supervisor"]["decision"],
                         "planning_disabled")
        self.assertEqual(set(runtime.definitions(self.state)), {"SessionStart", "SubagentStart"})
        self.assertEqual(runtime.activation_summary(self.state, "other")["status"], "no_activation_receipt")

    def test_subagents_emit_no_status_and_supervisor_gets_one_summary(self):
        cfg, start = self.setup_signals()
        self.build()
        agent = start | {"hook_event_name": "SubagentStart", "agent_id": "children-id"}
        first = hook.handle(agent, self.state, cfg)
        self.assertEqual(set(first), {"hookSpecificOutput"})
        self.assertEqual(first["hookSpecificOutput"]["hookEventName"], "SubagentStart")
        self.assertEqual(hook.handle(agent, self.state, cfg), {})
        self.assertNotIn("systemMessage", hook.handle(agent | {"agent_id": "second"}, self.state, cfg))
        summary = runtime.activation_summary(self.state, start["session_id"])
        self.assertEqual(summary["subagents"], {"activated": 2})
        self.assertIsNone(summary["supervisor"])

    def test_no_success_without_commit_or_unchanged_reviewed_settings(self):
        cfg, start = self.setup_signals()
        self.build()
        with patch.object(hook, "activation_receipt", side_effect=sqlite3.OperationalError("locked")):
            self.assertEqual(hook.handle(start, self.state, cfg), {"systemMessage": "CRO-FIRST activation failed."})
        self.assertEqual(runtime.activation_summary(self.state, start["session_id"])["status"], "no_activation_receipt")
        argv = [sys.executable, "-B", str(ROOT / "plugins/cro/tools/cro_runtime_hook.py"),
                str(self.state), "0" * 64, "--signal-scope", str(self.workspace)]
        result = subprocess.run(argv, input=json.dumps(start), text=True, capture_output=True, check=True, timeout=3)
        self.assertEqual(json.loads(result.stdout), {"systemMessage": "CRO-FIRST activation failed."})



class GlobalLifecycle(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        self.state, self.observe, self.home = (root / name for name in ("registry", "observe", "codex"))
        for path in (self.state, self.observe, self.home):
            path.mkdir(mode=0o700)
        self.manifest = self.observe / "deployment.json"
        self.enabled = self.observe / "enabled"
        self.deployment = {"version": hook.VERSION, "phase": "active", "attempt": "fixture-1"}
        self.write_deployment()
        runtime.atomic_write(self.enabled, b"observe\n")
        runtime.prepare_global(self.state, self.observe)
        self.config = json.loads((self.state / "runtime.json").read_bytes())
        self.event = {"hook_event_name": "SessionStart", "source": "startup", "cwd": "/private/project-a",
                      "session_id": "session-fixture"}

    def write_deployment(self):
        runtime.atomic_write(self.manifest, json.dumps(self.deployment).encode())

    def collector_tick(self):
        from cro_observe import tick
        return tick(self.observe, self.home, backfill=0)

    def signal(self, **fields):
        return hook.handle(self.event | fields, self.state, self.config).get("systemMessage")

    def test_real_collector_tick_drives_two_projects_without_reading_either(self):
        self.assertEqual(self.collector_tick()["status"], "ok")
        for project, identity in (("/private/project-a", "one"), ("/private/project-b", "two")):
            self.assertEqual(self.signal(cwd=project, session_id=identity), "CRO-FIRST is activated.")
            summary = runtime.activation_summary(self.state, identity)["supervisor"]
            self.assertEqual(summary["decision"]["collector_version"], hook.VERSION)
            self.assertEqual(len(summary["decision"]["collector_receipt_sha256"]), 64)
        local_state = (self.state / "runtime-v1.sqlite3").read_bytes()
        self.assertNotIn(b"/private/project-a", local_state)
        self.assertNotIn(b"/private/project-b", local_state)
        self.assertEqual(len(list(self.observe.glob("observe.sqlite3"))), 1)

    def test_missing_pending_incompatible_and_disabled_collector_are_unavailable(self):
        self.assertEqual(self.signal(), "CRO-FIRST is unavailable.")
        self.collector_tick()
        self.deployment["phase"] = "pending"
        self.write_deployment()
        self.assertEqual(self.signal(source="resume"), "CRO-FIRST is unavailable.")
        self.deployment.update(version="0.1.8", phase="active")
        self.write_deployment()
        self.assertEqual(self.signal(session_id="different"), "CRO-FIRST is unavailable.")
        self.deployment["version"] = hook.VERSION
        self.write_deployment()
        self.enabled.unlink()
        self.assertEqual(self.signal(session_id="new"), "CRO-FIRST is unavailable.")

    def test_stale_wrong_attempt_and_invalid_health_never_activate(self):
        from cro_lifecycle_health import MAX_AGE_SECONDS, RECEIPT
        self.collector_tick()
        health = self.observe / RECEIPT
        original = json.loads(health.read_bytes())
        runtime.atomic_write(health, json.dumps(original | {"completed_at": int(time.time()) - MAX_AGE_SECONDS - 1}).encode())
        self.assertEqual(self.signal(), "CRO-FIRST is unavailable.")
        runtime.atomic_write(health, json.dumps(original | {"attempt": "fixture-prior"}).encode())
        self.assertEqual(self.signal(session_id="replacement"), "CRO-FIRST is unavailable.")
        runtime.atomic_write(health, b"{invalid")
        self.assertEqual(self.signal(source="resume"), "CRO-FIRST activation failed.")
        self.collector_tick()
        self.assertEqual(self.signal(source="resume"), "CRO-FIRST is activated.")

    def test_health_publish_is_bound_to_verified_collector_attempt_and_clean_scan(self):
        from cro_lifecycle_health import RECEIPT, publish
        self.collector_tick()
        health = self.observe / RECEIPT
        before = health.read_bytes()
        now = int(time.time())
        metrics = {"status": "ok", "file_failures": 1, "rejected_lines": 0}
        publish(self.observe, "older-attempt", now, metrics, runtime.atomic_write)
        self.assertEqual(health.read_bytes(), before)
        publish(self.observe, self.deployment["attempt"], now, metrics, runtime.atomic_write)
        self.assertEqual(self.signal(), "CRO-FIRST is unavailable.")

    def test_global_definition_includes_fork_clear_and_subagents_without_tool_hooks(self):
        definitions = runtime.definitions(self.state)
        self.assertEqual(set(definitions), {"SessionStart", "SubagentStart"})
        self.assertEqual(definitions["SessionStart"][0]["matcher"], "^(startup|resume|fork|clear)$")
        self.collector_tick()
        self.assertEqual(self.signal(source="fork"), "CRO-FIRST is activated.")
        self.assertIsNone(self.signal(source="fork"))
        self.assertEqual(self.signal(source="clear"), "CRO-FIRST is activated.")
        self.assertIsNone(self.signal(source="compact"))
        agent = self.event | {"hook_event_name": "SubagentStart", "agent_id": "fixture-agent"}
        self.assertNotIn("systemMessage", hook.handle(agent, self.state, self.config))
        self.assertEqual(runtime.activation_summary(self.state, self.event["session_id"])["subagents"],
                         {"activated": 1})



class ModelPolicy(unittest.TestCase):
    def test_route_rejects_astra_fallback_and_chooses_independent_minimum(self):
        from cro_model_policy import SOL
        from cro_router_v2 import plan
        from test_cro007 import task, resource, route_request

        rows = [
            resource("fast", "app_server", "gpt-6.3-astra", ["medium"], independent_agent=True),
            resource("sol", "app_server", SOL, ["low", "medium", "high", "xhigh", "max"], independent_agent=True),
            resource("parent", "existing_session", SOL, ["high"]),
        ]
        ordinary = task() | {"parent": {"model": SOL, "reasoning": "high"}, "allow_fallback": True}
        request = route_request(ordinary, rows)
        decision = plan(request, enforce_model_policy=True)
        self.assertEqual(decision["recommended_settings"], {"model": SOL, "reasoning": "medium"})
        self.assertEqual(decision["selected_resource"], "sol")
        self.assertEqual(decision["alternatives"], [])
        self.assertEqual(plan(route_request(ordinary, rows[:1]), enforce_model_policy=True)["execution_mode"],
                         "BLOCKED")
        self.assertEqual(plan(route_request(ordinary | {"complexity": "high", "independent_review": True}, rows),
                              enforce_model_policy=True)["recommended_settings"], {"model": SOL, "reasoning": "high"})

    def test_cli_advisory_rejects_unapproved_model_and_exact_effort_overrides(self):
        from cro_model_policy import SOL
        from test_cro007 import task, resource, route_request

        rows = [resource("astra", "app_server", "gpt-6.3-astra", ["medium"]),
                resource("sol", "app_server", SOL, ["medium", "high", "xhigh", "max"])]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "route.json"
            for model, effort in (("gpt-6.3-astra", "medium"), (SOL, "max"), ("gpt-6.2-sol-instant", "low")):
                request = task() | {"requested_worker": {"model": model, "reasoning": effort}}
                path.write_text(json.dumps(route_request(request, rows)))
                result = subprocess.run([sys.executable, "-B", str(ROOT / "plugins/cro/tools/cro.py"),
                                         "route-advice", str(path), "--controlled"], check=True,
                                        capture_output=True, text=True, timeout=5)
                self.assertEqual(json.loads(result.stdout)["execution_mode"], "BLOCKED")

    def test_escalation_stops_at_xhigh_and_cannot_skip_missing_level(self):
        from cro_model_policy import EFFORT_LADDER, next_effort, disallowed_explicit

        self.assertEqual(next_effort("low", EFFORT_LADDER), "medium")
        self.assertEqual(next_effort("medium", EFFORT_LADDER), "high")
        self.assertEqual(next_effort("high", EFFORT_LADDER), "xhigh")
        self.assertIsNone(next_effort("xhigh", ["max", "ultra"]))
        self.assertIsNone(next_effort("medium", ["medium", "xhigh"]))
        self.assertTrue(disallowed_explicit({"model": "provider/GPT-6.3-ASTRA", "reasoning": "medium"}))


if __name__ == "__main__":
    unittest.main()
