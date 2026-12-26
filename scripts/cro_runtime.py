"""Prepare, register or roll back an explicitly authorized CRO-009 hook in a Codex home."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import sqlite3
import sys
import time
from contextlib import closing

TOOLS = Path(__file__).resolve().parents[1] / "plugins/cro/tools"
sys.path.insert(0, str(TOOLS))
from cro_manifest import private_dir, private_file
from cro_runtime_hook import GLOBAL_STAGES, SCOPED_STAGES, token
from cro_observe_store import atomic_write
from cro_platform import exclusive_lock, open_regular, private_regular


MAX_CONFIG = 512 * 1024


def raw_file(path):
    try:
        private_file(path)
    except FileNotFoundError:
        return None
    with os.fdopen(open_regular(path), "rb") as handle:
        private_regular(path, handle.fileno())
        data = handle.read(MAX_CONFIG + 1)
    if len(data) > MAX_CONFIG:
        raise ValueError("configuration exceeds registration bound")
    return data


def pairs(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("configuration contains duplicate keys")
    return result


def lock(home):
    return exclusive_lock(home / ".cro-009-registration.lock")


def prepare(state, workspace, filename, cue, activation_signals=False):
    state = private_dir(state)
    workspace = workspace.resolve(strict=True)
    if (not workspace.is_dir() or Path(filename).name != filename
            or not filename.endswith(".jsonl") or len(filename) > 128
            or not all(ch.isascii() and (ch.isalnum() or ch in "_.-") for ch in filename)
            or filename.startswith("-")):
        raise ValueError("invalid workspace or manifest filename")
    words = [sys.executable, "-B", str(TOOLS / "cro_manifest.py"), "--state", str(state), "query", filename]
    config = dict(workspace=str(workspace), filename=filename, cue=cue, salt=os.urandom(32).hex(),
                  activation_signals=activation_signals,
                  query_words=words, query_prefix=shlex.join(words))
    write_settings(state, config)


def prepare_global(state, observe_state, recovery_codex_home=None):
    """Bind one user-environment registry to the existing collector's local state."""
    state = private_dir(state)
    observe_state = private_dir(observe_state)
    settings = {"profile": "global", "activation_signals": True,
                "observe_state": str(observe_state), "salt": os.urandom(32).hex()}
    if recovery_codex_home is not None:
        settings["recovery_codex_home"] = str(private_dir(recovery_codex_home))
    write_settings(state, settings)


def write_settings(state, config):
    payload = json.dumps(config, indent=2).encode()
    if len(payload) > 8192:
        raise ValueError("configuration exceeds hook bound")
    path = state / "runtime.json"
    if raw_file(path) is not None:
        raise FileExistsError("use fresh hook state for a new scope")
    fd = open_regular(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    with os.fdopen(fd, "wb") as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())


def definitions(state):
    config = raw_file(state / "runtime.json")
    if config is None:
        raise ValueError("prepare the state first")
    settings = json.loads(config)
    command = [sys.executable, "-B", str(TOOLS / "cro_runtime_hook.py"), str(state),
               hashlib.sha256(config).hexdigest()]
    signaling = settings.get("activation_signals") is True
    global_profile = settings.get("profile") == "global"
    if global_profile:
        command.append("--global")
    elif signaling:
        command.extend(["--signal-scope", settings["workspace"]])
    handler = [{"type": "command", "command": shlex.join(command),
                "timeout": 3 if global_profile and "recovery_codex_home" in settings else 1}]
    extra = {"SubagentStart": [{"hooks": handler}]} if signaling else {
        "PostToolUse": [{"matcher": "^Bash$", "hooks": handler}]}
    stages = GLOBAL_STAGES if global_profile else SCOPED_STAGES
    matcher = "^(" + "|".join(stages) + ")$"
    return {"SessionStart": [{"matcher": matcher, "hooks": handler}]} | extra


def register(state, home):
    if raw_file(state / "runtime.json") is None:
        raise ValueError("prepare the state first")
    path = home / "hooks.json"
    receipt = home / ".cro-009-registration.json"
    with lock(home):
        if raw_file(receipt) is not None:
            raise ValueError("resolve the existing CRO registration first")
        prior = raw_file(path)
        current = json.loads(prior or b"{}", object_pairs_hook=pairs)
        if not isinstance(current, dict):
            raise ValueError("unsupported hook configuration")
        hooks = current.setdefault("hooks", {})
        if not isinstance(hooks, dict):
            raise ValueError("unsupported hook configuration")
        for event, entries in definitions(state).items():
            existing = hooks.setdefault(event, [])
            if not isinstance(existing, list) or any(entries_item in existing for entries_item in entries):
                raise ValueError("unsupported or already registered hook")
            existing.extend(entries)
        updated = (json.dumps(current, indent=2) + "\n").encode()
        backup = json.dumps({"state": str(state), "prior": None if prior is None else prior.decode(),
                             "updated": updated.decode()}).encode()
        if len(backup) > MAX_CONFIG:
            raise ValueError("registration backup exceeds configuration bound")
        atomic_write(receipt, backup)
        if raw_file(path) != prior:
            receipt.unlink()
            raise ValueError("hooks changed concurrently")
        atomic_write(path, updated)


def rollback(state, home):
    path = home / "hooks.json"
    receipt = home / ".cro-009-registration.json"
    with lock(home):
        backup = json.loads(raw_file(receipt) or b"{}")
        if backup.get("state") != str(state):
            raise ValueError("no matching CRO registration")
        prior = None if backup["prior"] is None else backup["prior"].encode()
        current = raw_file(path)
        if current == backup["updated"].encode():
            if prior is None:
                path.unlink()
            else:
                atomic_write(path, prior)
        elif current != prior:
            raise ValueError("hooks changed since registration; review the saved configuration")
        receipt.unlink()



def activation_summary(state, session_id):
    raw = raw_file(state / "runtime.json")
    if raw is None:
        raise ValueError("prepare the state first")
    config = json.loads(raw)
    if not 0 < len(session_id) <= 128:
        raise ValueError("expected the Codex session identifier")
    session = token(config, "session", session_id)
    result = {"session": session, "supervisor": None, "subagents": {}, "status": "no_activation_receipt"}
    path = state / "runtime-v1.sqlite3"
    try:
        private_file(path)
    except FileNotFoundError:
        return result
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.05)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        has_table = db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='activations'").fetchone()
        if not has_table:
            return result
        supervisor = db.execute("""SELECT id,stage,version,at,outcome,method,decision FROM activations
                                    WHERE session=? AND actor='supervisor' ORDER BY id DESC LIMIT 1""",
                                (session,)).fetchone()
        if supervisor:
            fields = ("receipt", "stage", "version", "timestamp_unix", "outcome", "method", "decision")
            result["supervisor"] = dict(zip(fields, supervisor))
            if supervisor[-1].startswith("{"):
                result["supervisor"]["decision"] = json.loads(supervisor[-1])
        result["subagents"] = dict(db.execute("""SELECT outcome,COUNT(*) FROM activations
              WHERE session=? AND actor<>'supervisor' AND id IN
              (SELECT MAX(id) FROM activations WHERE session=? AND actor<>'supervisor' GROUP BY actor)
              GROUP BY outcome""", (session, session)))
    if result["supervisor"] or result["subagents"]:
        result["status"] = "observed"
    return result


def status(state):
    path = state / "runtime-v1.sqlite3"
    try:
        private_file(path)
    except FileNotFoundError:
        return {"status": "no_receipts", "account_attribution": "unknown"}
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.05)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if "receipts" not in tables:
            return {"status": "observed" if "activations" in tables else "no_receipts",
                    "account_attribution": "unknown", "model_application": "unknown",
                    "activation_receipts": db.execute("SELECT COUNT(*) FROM activations").fetchone()[0]
                    if "activations" in tables else 0}
        receipt_totals = dict(db.execute("SELECT event, COUNT(*) FROM receipts WHERE at >= ? GROUP BY event",
                                         (int(time.time()) - 86400,)))
        retained = db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0]
    return {"status": "observed", "last_24h_deliveries": receipt_totals, "retained_rows": retained,
            "account_attribution": "unknown", "model_application": "unknown"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    setup = sub.add_parser("prepare")
    setup.add_argument("--workspace", type=Path, required=True)
    setup.add_argument("--file", required=True)
    setup.add_argument("--cue", action="store_true")
    setup.add_argument("--activation-signals", action="store_true",
                       help="register session and subagent hooks instead of the Bash observation hook")
    global_setup = sub.add_parser("prepare-global")
    global_setup.add_argument("--observe-state", required=True, type=Path)
    global_setup.add_argument("--recovery-codex-home", type=Path)
    sub.add_parser("hook-config", help="render the exact hook definitions for administrative review")
    for action in ("register", "rollback"):
        sub.add_parser(action).add_argument("--codex-home", required=True, type=Path)
    sub.add_parser("status")
    summary = sub.add_parser("activation-summary")
    summary.add_argument("--session", required=True)
    summary.add_argument("--format", choices=("text", "json"), default="text")
    args = parser.parse_args()
    try:
        state = private_dir(args.state)
        if args.action == "prepare":
            prepare(state, args.workspace, args.file, args.cue, args.activation_signals)
        elif args.action == "prepare-global":
            prepare_global(state, args.observe_state, args.recovery_codex_home)
        elif args.action == "hook-config":
            print(json.dumps({"hooks": definitions(state)}, indent=2))
        elif args.action == "status":
            print(json.dumps(status(state)))
        elif args.action == "activation-summary":
            report = activation_summary(state, args.session)
            if args.format == "json":
                print(json.dumps(report))
            else:
                supervisor = report["supervisor"]
                if supervisor is None:
                    print("No CRO-FIRST supervisor activation receipt for this session.")
                else:
                    print(f"Last recorded CRO-FIRST supervisor outcome was {supervisor['outcome']}.")
                if report["subagents"]:
                    counts = ", ".join(f"{count} {kind}" for kind, count in report["subagents"].items())
                    print(f"CRO-FIRST subagents ({counts}).")
        else:
            {"register": register, "rollback": rollback}[args.action](state, private_dir(args.codex_home))
    except (OSError, ValueError, TypeError, RecursionError, sqlite3.Error) as exc:
        parser.exit(1, f"CRO runtime configuration unchanged or recoverable: {exc}\n")


if __name__ == "__main__":
    main()
