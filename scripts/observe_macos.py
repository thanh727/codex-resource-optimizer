"""Install, pause, or roll back this user's CRO Observe integration on macOS."""

import argparse
from contextlib import closing, contextmanager
from contextlib import suppress
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import plistlib
import shutil
import sqlite3
import subprocess
import sys
from time import sleep
from uuid import uuid4

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "plugins/cro/tools"))
from cro_observe_store import ZONE, atomic_write, connect, private_directory, default_home, setting, set_setting
from cro_version import POLICY_REVISION
from cro_evolution import ensure
from cro_release_profile import MARKER, PROFILE

LABEL = "org.local.cro-observe"
PLAN = "pending-cro-upgrade.json"
MARKET = "cro-local"
PLUGIN = "cro@cro-local"
VERSION = json.loads((REPO / "plugins/cro/.codex-plugin/plugin.json").read_text())["version"]
PREVIOUS_VERSION = "0.1.9"
BLOCK = b"""

<!-- CRO Observe managed instructions -->
## CRO-FIRST Resource Policy

Use `$cro:resource-director` by default for eligible resource-intensive inspection tasks.

- Prefer bounded CRO retrieval for large logs, test outputs, structured reports, manifests and usage profiles.
- Use compact, json-select and profile --summary instead of unnecessary full-source reads.
- Reuse verified evidence when the source remains unchanged.
- Read small files directly. Use advise only when the appropriate retrieval method is unclear.
- Retrieve additional or complete evidence whenever required for correctness, safety or quality.
- Never skip scientific review, testing, diagnostics or acceptance gates to save tokens.
- If CRO is unavailable or unsuccessful, continue with native tools.
<!-- End CRO Observe managed instructions -->
"""


def plist(python, observer, state, codex_home):
    return plistlib.dumps(dict(
        Label=LABEL, ProgramArguments=[str(python), "-B", str(observer), "--state", str(state),
                                        "--codex-home", str(codex_home), "tick"],
        RunAtLoad=True, StartInterval=60, Nice=10, ProcessType="Background",
        EnvironmentVariables={"CRO_QUIET": "1", "PYTHONDONTWRITEBYTECODE": "1"},
        StandardOutPath="/dev/null", StandardErrorPath="/dev/null",
    ))


def add_block(path):
    original = path.read_bytes() if path.is_file() else b""
    if BLOCK in original:
        return
    if b"<!-- CRO Observe managed instructions -->" in original or path.is_symlink():
        raise ValueError("inspect existing CRO instruction block")
    atomic_write(path, original + BLOCK)


def remove_block(path, existed):
    if not path.exists():
        return
    original = path.read_bytes()
    if BLOCK not in original:
        raise ValueError("CRO instruction block changed")
    restored = original.replace(BLOCK, b"", 1)
    if restored or existed:
        atomic_write(path, restored)
    else:
        path.unlink()


def codex(args, path, home):
    env = os.environ | {"CODEX_HOME": str(home)}
    return subprocess.check_output(["codex", "plugin", *args], cwd=path, env=env, text=True)


def switch_market(path, home, *, remove=True):
    if remove:
        codex(["marketplace", "remove", MARKET], path, home)
    codex(["marketplace", "add", "."], path, home)
    codex(["add", PLUGIN], path, home)
    return codex(["list", "-m", MARKET], path, home)


def verify_cache(source, target):
    for file in source.rglob("*"):
        if file.is_file() and "__pycache__" not in file.parts:
            copy = target / file.relative_to(source)
            if file.read_bytes() != copy.read_bytes():
                raise ValueError("installed CRO files differ from source")


def launcher(action, path):
    domain = f"gui/{os.getuid()}"
    args = ([domain, str(path)] if action == "bootstrap" else [f"{domain}/{LABEL}"])
    return subprocess.run(["launchctl", action, *args], check=action != "bootout",
                          capture_output=True, text=True)


def install(state, home, agent, previous, *, load_agent=True):
    private_directory(state)
    if agent.exists() or (state / "deployment.json").exists():
        raise FileExistsError("CRO Observe deployment already exists")
    py = Path(sys.executable)
    cache = home / "plugins/cache" / MARKET / "cro"
    previous_manifest = json.loads((previous / "plugins/cro/.codex-plugin/plugin.json").read_text())
    old_version = previous_manifest["version"]
    prior = cache / old_version
    if prior == cache / VERSION:
        raise ValueError("previous marketplace must use another version")
    verify_cache(previous / "plugins/cro", prior)
    config = home / "config.toml"
    user_instructions = home / "AGENTS.md"
    if (home / "AGENTS.override.md").exists():
        raise ValueError("global AGENTS.override.md takes precedence; review before installing")
    instruction_existed = user_instructions.exists()
    if user_instructions.is_symlink():
        raise ValueError("global instructions must be a regular file")
    backup = private_directory(state / "rollback")
    if any(backup.iterdir()):
        backup.rename(state / ("rollback-" + uuid4().hex))
        backup = private_directory(state / "rollback")
    shutil.copytree(prior, backup / f"cro-{old_version}")
    recovery_market = private_directory(backup / "marketplace")
    marketplace = recovery_market / ".agents/plugins"
    marketplace.mkdir(parents=True)
    shutil.copyfile(previous / ".agents/plugins/marketplace.json", marketplace / "marketplace.json")
    (recovery_market / "plugins").mkdir()
    shutil.copytree(prior, recovery_market / "plugins/cro")
    atomic_write(backup / "config.toml", config.read_bytes())
    if instruction_existed:
        atomic_write(backup / "AGENTS.md", user_instructions.read_bytes())
    deployment = dict(version=VERSION, previous_version=old_version, previous_marketplace=str(previous),
                      candidate_marketplace=str(REPO), codex_home=str(home), agent=str(agent),
                      instructions_existed=instruction_existed, launcher=load_agent)
    atomic_write(state / "deployment.json", json.dumps(deployment).encode())
    try:
        listed = switch_market(REPO, home)
        root = cache / VERSION
        if VERSION not in listed or "installed, enabled" not in listed:
            raise ValueError("CRO marketplace did not enable candidate")
        verify_cache(REPO / "plugins/cro", root)
        add_block(user_instructions)
        atomic_write(agent, plist(py, root / "tools/cro_observe.py", state, home))
        atomic_write(state / "enabled", b"observe\n")
        if load_agent:
            launcher("bootstrap", agent)
    except BaseException:
        # The deployment record and backups remain available if a partial
        # failure prevents automated rollback.
        with suppress(OSError, ValueError, subprocess.SubprocessError):
            rollback(state)
        raise
    return deployment


def disable(state):
    record = json.loads((state / "deployment.json").read_text())
    (state / "enabled").unlink(missing_ok=True)
    if record["launcher"]:
        launcher("bootout", Path(record["agent"]))


def enable(state):
    record = json.loads((state / "deployment.json").read_text())
    agent = Path(record["agent"])
    if record["launcher"]:
        launcher("bootout", agent)
    atomic_write(state / "enabled", b"observe\n")
    try:
        if record["launcher"]:
            launcher("bootstrap", agent)
    except subprocess.SubprocessError:
        (state / "enabled").unlink(missing_ok=True)
        raise


def rollback(state):
    plan = state / PLAN
    record = json.loads((state / "deployment.json").read_text())
    if plan.is_file():
        pending=json.loads(plan.read_bytes())
        phase(state,pending,"deployment_failed")
        return rollback_upgrade(state,pending)
    if record.get("upgrade_backup"):
        return rollback_upgrade(state, record)
    disable(state)
    home = Path(record["codex_home"])
    agent = Path(record["agent"])
    # Do not overwrite unrelated changes made since installation.
    if agent.exists():
        contents = plistlib.loads(agent.read_bytes())
        if contents.get("Label") != LABEL or str(state) not in contents.get("ProgramArguments", []):
            raise ValueError("LaunchAgent no longer matches CRO deployment")
    instructions = home / "AGENTS.md"
    if instructions.exists() and BLOCK in instructions.read_bytes():
        remove_block(instructions, record["instructions_existed"])
    elif instructions.exists() and b"<!-- CRO Observe managed instructions -->" in instructions.read_bytes():
        raise ValueError("CRO instruction block changed")
    previous = Path(record["previous_marketplace"])
    if not (previous / ".agents/plugins/marketplace.json").is_file():
        previous = state / "rollback/marketplace"
    marketplaces = codex(["marketplace", "list"], previous, home)
    configured = any(line.split(maxsplit=1)[0] == MARKET for line in marketplaces.splitlines() if line.split())
    switch_market(previous, home, remove=configured)
    verify_cache(state / "rollback" / ("cro-" + record["previous_version"]),
                 home / "plugins/cache" / MARKET / "cro" / record["previous_version"])
    agent.unlink(missing_ok=True)
    (state / "deployment.json").rename(state / "rolled-back-deployment.json")
    return {"status": "rolled_back", "restored": record["previous_version"]}


def note_deployment(state, version, action):
    with connect(state) as db, db:
        db.execute("BEGIN IMMEDIATE")
        history = setting(db, "deployment_history", [])
        at = datetime.now(ZONE).isoformat()
        history.append({"version": version, "at": at, "action": action, "verified": True,
                        "policy_revision": POLICY_REVISION})
        set_setting(db, "deployment_history", history)
        return at


@contextmanager
def deployment_lock(state):
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(private_directory(state) / "deployment.lock", flags, 0o600)
    with os.fdopen(fd, "rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def phase(state, plan, name):
    with connect(state) as db, db:
        db.execute("BEGIN IMMEDIATE")
        history = setting(db, "deployment_attempts", [])
        at = datetime.now(ZONE).isoformat()
        history.append({"attempt": plan["attempt"], "candidate": plan["version"], "at": at, "phase": name})
        set_setting(db, "deployment_attempts", history)
    return at


def verify_database(state):
    with connect(state) as db, db:
        if db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise ValueError("Observe database integrity check failed")
        schema = setting(db, "resource_schema")
        if schema not in (None, 1):
            raise ValueError("unsupported resource schema")
        if schema is None:
            set_setting(db, "resource_schema", 1)
        if setting(db,"evolution_schema") not in (None,1):
            raise ValueError("unsupported evolution schema")
        ensure(db)
        set_setting(db,"evolution_schema",1)


def save_database(state, backup):
    source = (state / "observe.sqlite3").as_uri() + "?mode=ro"
    target = backup / "observe.sqlite3"
    with closing(sqlite3.connect(source, uri=True, timeout=8)) as origin, closing(sqlite3.connect(target)) as copy:
        origin.backup(copy)
        if copy.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise ValueError("backup database integrity check failed")
    target.chmod(0o600)


def _service(target):
    result = subprocess.run(["launchctl", "print", f"gui/{os.getuid()}/{LABEL}"],
                            capture_output=True, text=True, check=True)
    return str(target) in result.stdout and "last exit code = 0" in result.stdout


def verify_collector(state, record, *, minimum):
    if not record["prior_enabled"]:
        raise ValueError("Observe must be enabled for verified activation")
    if not (state/"enabled").is_file():
        raise ValueError("collector observation marker missing")
    if record["launcher"]:
        home=Path(record["codex_home"])
        target=home/"plugins/cache"/MARKET/"cro"/record["version"]/"tools/cro_observe.py"
        if not _service(target):
            raise ValueError("scheduled collector runtime verification failed")
    with connect(state) as db:
        health=setting(db,"last_scan",{})
    if (health.get("status")!="ok" or health.get("collector_version")!=record["version"]
        or health.get("last_tick","")<minimum or health.get("file_failures")!=0
        or health.get("rejected_lines")!=0):
        raise ValueError("no clean collector scan for candidate runtime")


def _replace_companion(state, backup, target):
    original = state/"cro-first-review/daily_review.py"
    if original.is_file():
        if original.is_symlink():
            raise ValueError("companion entry point must be a regular file")
        atomic_write(backup/"companion.py",original.read_bytes())
        wrapper = "import runpy, sys\np = " + repr(str(target)) + "\nsys.path.insert(0, p.rsplit('/', 1)[0])\n"
        wrapper += "runpy.run_path(p, run_name='__main__')\n"
        atomic_write(original,wrapper.encode())


def upgrade(state, previous):
    """Take a verified backup, stage a candidate, and await runtime activation."""
    previous=previous.resolve(strict=True)
    deployment_file=state/"deployment.json"
    old=json.loads(deployment_file.read_bytes())
    plan_file=state/PLAN
    if plan_file.exists():
        raise ValueError("an interrupted upgrade requires verified rollback")
    if old["version"]!=PREVIOUS_VERSION or Path(old["candidate_marketplace"]).resolve()!=previous:
        raise ValueError("expected the matching previous deployed marketplace")
    home, agent=Path(old["codex_home"]),Path(old["agent"])
    hooks = home / "hooks.json"
    if ((home / ".cro-009-registration.json").exists() or hooks.is_symlink()
            or (hooks.is_file() and b"cro_runtime_hook.py" in hooks.read_bytes())):
        raise ValueError("review and migrate existing CRO lifecycle hook trust before upgrading the collector")
    cache=home/"plugins/cache"/MARKET/"cro"
    prior=cache/old["version"]
    verify_cache(previous/"plugins/cro",prior)
    instructions=home/"AGENTS.md"
    if ((home/"AGENTS.override.md").exists() or not instructions.is_file() or instructions.is_symlink()
        or instructions.read_bytes().count(BLOCK.strip())!=1):
        raise ValueError("review the existing managed CRO-FIRST policy")
    old_agent=plistlib.loads(agent.read_bytes())
    args=old_agent.get("ProgramArguments",[])
    previous_observer=str(prior/"tools/cro_observe.py")
    if old_agent.get("Label")!=LABEL or str(state) not in args or args.count(previous_observer)!=1:
        raise ValueError("existing LaunchAgent does not match this deployment")
    backup=private_directory(state/("upgrade-"+uuid4().hex))
    marketplace=backup/"marketplace/.agents/plugins"
    marketplace.mkdir(parents=True)
    shutil.copyfile(previous/".agents/plugins/marketplace.json",marketplace/"marketplace.json")
    (backup/"marketplace/plugins").mkdir()
    shutil.copytree(prior,backup/"marketplace/plugins/cro")
    for source,name in ((deployment_file,"deployment.json"),(agent,"agent.plist"),
                        (instructions,"AGENTS.md"),(home/"config.toml","config.toml")):
        atomic_write(backup/name,source.read_bytes())
    for name in ("reports","cro-first-review"):
        if (state/name).is_dir():
            shutil.copytree(state/name,backup/name)
    save_database(state,backup)
    new=old|{"version":VERSION,"candidate_marketplace":str(REPO),"upgrade_backup":backup.name,
             "attempt":backup.name,"prior_enabled":(state/"enabled").is_file(),"phase":"pending"}
    atomic_write(plan_file,json.dumps(new).encode())
    try:
        phase(state,new,"requested")
        phase(state,new,"started")
        disable(state)
        atomic_write(deployment_file,json.dumps(new).encode())
        listed=switch_market(REPO,home)
        if VERSION not in listed or "installed, enabled" not in listed:
            raise ValueError("CRO marketplace did not enable candidate")
        target=cache/VERSION
        verify_cache(REPO/"plugins/cro",target)
        atomic_write(target / MARKER, (PROFILE + "\n").encode())
        new["release_profile"] = PROFILE
        phase(state,new,"candidate_installed")
        verify_database(state)
        args[args.index(previous_observer)]=str(target/"tools/cro_observe.py")
        atomic_write(agent,plistlib.dumps(old_agent))
        _replace_companion(state,backup,target/"tools/cro_companion.py")
        since=phase(state,new,"collector_startup_pending")
        new["pending_since"]=since
        atomic_write(plan_file,json.dumps(new).encode())
        atomic_write(deployment_file,json.dumps(new).encode())
        if new["prior_enabled"]:
            enable(state)
    except BaseException:
        with suppress(OSError,ValueError,sqlite3.Error,subprocess.SubprocessError):
            phase(state,new,"deployment_failed")
        rollback_upgrade(state,new)
        raise
    return new


def activate(state):
    plan_file=state/PLAN
    record=json.loads(plan_file.read_bytes())
    if record.get("version")!=VERSION or record.get("phase")!="pending":
        raise ValueError("no pending candidate")
    verify_collector(state,record,minimum=record["pending_since"])
    phase(state,record,"collector_startup_verified")
    # The operator runs the remaining isolated and live validation before this explicit boundary.
    with connect(state) as db, db:
        db.execute("BEGIN IMMEDIATE")
        history=setting(db,"deployment_history",[])
        transitions=setting(db,"deployment_attempts",[])
        previous = next((item for item in history if item.get("attempt") == record["attempt"]
                         and item.get("action") == "activation_verified"), None)
        stamp=previous["at"] if previous else datetime.now(ZONE).isoformat()
        active={"at":stamp,"version":VERSION,"verified":True,"action":"activation_verified",
                "attempt":record["attempt"],"policy_revision":POLICY_REVISION}
        if not previous:
            history.append(active)
            transitions.append({"at":stamp,"candidate":VERSION,"phase":"activation_verified","attempt":record["attempt"]})
            set_setting(db,"deployment_history",history)
            set_setting(db,"deployment_attempts",transitions)
    record.update(phase="active",activation_verified_at=stamp)
    atomic_write(state/"deployment.json",json.dumps(record).encode())
    plan_file.unlink(missing_ok=True)
    return record


def rollback_upgrade(state,record):
    if record["version"]!=VERSION:
        raise ValueError("use the installer for the currently deployed version")
    backup=state/record["upgrade_backup"]
    old=json.loads((backup/"deployment.json").read_bytes())
    home,agent=Path(old["codex_home"]),Path(old["agent"])
    phase(state,record,"rollback_started")
    disable(state)
    previous=Path(old["candidate_marketplace"])
    if not (previous/".agents/plugins/marketplace.json").is_file():
        previous=backup/"marketplace"
        old["candidate_marketplace"]=str(previous)
    marketplaces=codex(["marketplace","list"],previous,home)
    configured=any(line.split(maxsplit=1)[0]==MARKET for line in marketplaces.splitlines() if line.split())
    switch_market(previous,home,remove=configured)
    target=home/"plugins/cache"/MARKET/"cro"/old["version"]
    verify_cache(backup/"marketplace/plugins/cro",target)
    atomic_write(agent,(backup/"agent.plist").read_bytes())
    if (backup/"companion.py").is_file():
        atomic_write(state/"cro-first-review/daily_review.py",(backup/"companion.py").read_bytes())
    atomic_write(state/"deployment.json",json.dumps(old).encode())
    if record["prior_enabled"]:
        enable(state)
        if old["launcher"]:
            for _ in range(24):
                if _service(target/"tools/cro_observe.py"):
                    break
                sleep(0.5)
            else:
                raise ValueError("prior LaunchAgent recovery not yet verified")
    phase(state,record,"rollback_verified")
    note_deployment(state,old["version"],"rollback_verified")
    (state/PLAN).unlink(missing_ok=True)
    return {"status":"rolled_back","restored":old["version"],"knowledge_preserved":True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, default=default_home())
    sub = parser.add_subparsers(dest="command", required=True)
    setup = sub.add_parser("install")
    setup.add_argument("--previous", type=Path, required=True)
    setup.add_argument("--codex-home", type=Path, default=Path.home() / ".codex")
    setup.add_argument("--agent", type=Path, default=Path.home() / "Library/LaunchAgents" / f"{LABEL}.plist")
    setup.add_argument("--no-launch", action="store_true", help="validate installation without registering a scheduler")
    promote = sub.add_parser("upgrade")
    promote.add_argument("--previous", type=Path, required=True)
    for action in ("disable", "enable", "rollback", "activate"):
        sub.add_parser(action)
    args = parser.parse_args()
    state = args.state.resolve()
    if args.command == "install":
        result = install(state, args.codex_home.resolve(), args.agent.resolve(), args.previous.resolve(),
                         load_agent=not args.no_launch)
    elif args.command in ("rollback", "upgrade", "activate"):
        with deployment_lock(state):
            if args.command == "rollback":
                result=rollback(state)
            elif args.command=="activate":
                result=activate(state)
            else:
                result=upgrade(state,args.previous.resolve())
    else:
        {"disable": disable, "enable": enable}[args.command](state)
        result = {"status": args.command + "d"}
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
