"""Validate the native Codex package lifecycle in a temporary Codex home."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
from queue import Queue
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic

MARKET = "cro-local"
PLUGIN = f"cro@{MARKET}"
SKILL = "cro:resource-director"


def launch_cli(binary, environment, *args):
    subprocess.run([binary, "plugin", *args], env=environment, check=True, timeout=45,
                   capture_output=True, text=True)


def install(binary, environment, root):
    launch_cli(binary, environment, "marketplace", "add", str(root))
    launch_cli(binary, environment, "add", PLUGIN)


def uninstall(binary, environment):
    launch_cli(binary, environment, "remove", PLUGIN)
    launch_cli(binary, environment, "marketplace", "remove", MARKET)


def version(root):
    return json.loads((root / "plugins/cro/.codex-plugin/plugin.json").read_bytes())["version"]


@contextmanager
def app_server(binary, environment, workspace):
    flags = ["--disable", "remote_plugin", "--disable", "plugin_discovery_prefetch"]
    with subprocess.Popen([binary, "app-server", "--listen", "stdio://", *flags],
                          env=environment, cwd=workspace, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                          encoding="utf-8") as process:
        messages = Queue()
        def read_messages():
            for line in process.stdout:
                messages.put(json.loads(line))
        reader = Thread(target=read_messages, daemon=True)
        reader.start()
        sequence = 0

        def request(method, params, notify=False):
            nonlocal sequence
            sequence += 1
            payload = {"method": method, "params": params}
            if not notify:
                payload["id"] = sequence
            process.stdin.write(json.dumps(payload) + "\n")
            process.stdin.flush()
            if notify:
                return None
            deadline = monotonic() + 30
            while True:
                message = messages.get(timeout=max(0.01, deadline - monotonic()))
                if message.get("id") == sequence:
                    if "error" in message:
                        raise RuntimeError(f"{method}: {message['error'].get('message')}")
                    return message["result"]

        try:
            request("initialize", {
                "clientInfo": {"name": "cro-native-package-check", "version": "1"},
                "capabilities": {"experimentalApi": True},
            })
            request("initialized", {}, notify=True)
            yield request
        finally:
            process.terminate()
            process.wait(timeout=8)
            reader.join(timeout=2)


def verify(binary, environment, workspace, home, expected, *, control):
    with app_server(binary, environment, workspace) as request:
        result = request("skills/list", {"cwds": [str(workspace)], "forceReload": True})
        skills = [row for group in result["data"] for row in group["skills"]
                  if row["name"] in ("resource-director", SKILL) and row["enabled"]]
        if expected is None:
            assert not skills
            return
        root = home / "plugins/cache" / MARKET / "cro" / expected
        assert len(skills) == 1
        assert Path(skills[0]["path"]).resolve() == (root / "skills/resource-director/SKILL.md").resolve()
        if control:
            data = workspace / "input.json"
            result = request("command/exec", {
                "command": [sys.executable, "-B", str(root / "tools/cro.py"), "json-select",
                            str(data), "--pointer", "/value"],
                "cwd": str(workspace),
            })
            assert result["exitCode"] == 0, result.get("stderr")
            assert json.loads(result["stdout"])["selected"] == {"/value": 73}


def registration_cycle(candidate, workspace, home):
    registry, state = workspace / "registry", workspace / "observe"
    for directory in (registry, state):
        directory.mkdir(mode=0o700)
    script = candidate / "scripts/cro_runtime.py"
    prior = (home / "hooks.json").read_bytes() if (home / "hooks.json").exists() else None

    def call(*args):
        result = subprocess.run([sys.executable, "-B", str(script), "--state", str(registry), *args],
                                timeout=15, text=True, capture_output=True)
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return result.stdout

    call("prepare-global", "--observe-state", str(state), "--recovery-codex-home", str(home))
    definitions = json.loads(call("hook-config"))["hooks"]
    assert set(definitions) == {"SessionStart", "SubagentStart"}
    call("register", "--codex-home", str(home))
    assert json.loads((home / "hooks.json").read_bytes())["hooks"] == definitions
    call("rollback", "--codex-home", str(home))
    assert ((home / "hooks.json").read_bytes() if (home / "hooks.json").exists() else None) == prior


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--codex", type=Path, required=True)
    parser.add_argument("--desktop-backend", type=Path)
    parser.add_argument("--prior", type=Path)
    args = parser.parse_args()
    candidate = Path(__file__).resolve().parents[1]
    cli = str(args.codex.resolve(strict=True))
    backends = [cli]
    if args.desktop_backend:
        backends.append(str(args.desktop_backend.resolve(strict=True)))
    with TemporaryDirectory(prefix="cro-native-") as temporary:
        base = Path(temporary).resolve()
        home, workspace = base / "home", base / "workspace"
        home.mkdir(mode=0o700)
        workspace.mkdir(mode=0o700)
        fixture = workspace / "input.json"
        fixture.write_text('{"value":73}', encoding="utf-8")
        environment = os.environ | {"CODEX_HOME": str(home)}

        def check(expected):
            for backend in backends:
                verify(backend, environment, workspace, home, expected, control=True)

        check(None)
        install(cli, environment, candidate)
        check(version(candidate))
        registration_cycle(candidate, workspace, home)
        uninstall(cli, environment)
        check(None)
        if args.prior:
            prior = args.prior.resolve(strict=True)
            install(cli, environment, prior)
            check(version(prior))
            uninstall(cli, environment)
            install(cli, environment, candidate)
            check(version(candidate))
            uninstall(cli, environment)
            install(cli, environment, prior)
            check(version(prior))
        else:
            install(cli, environment, candidate)
            check(version(candidate))
        uninstall(cli, environment)
        check(None)
    print(json.dumps({"version": version(candidate), "prior": version(prior) if args.prior else None,
                      "platform": sys.platform, "backends": len(backends),
                      "package_lifecycle": "PASS", "hook_registration_rollback": "PASS"}))


if __name__ == "__main__":
    main()
