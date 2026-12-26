from pathlib import Path
import plistlib
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from observe_macos import BLOCK, LABEL, add_block, disable, enable, plist, remove_block


class GlobalObserve(unittest.TestCase):
    def test_launch_agent_has_no_codex_or_model_command(self):
        task = plistlib.loads(plist("/usr/bin/python3", "/plugin/tools/cro_observe.py", "/state", "/home"))
        self.assertEqual(task["Label"], LABEL)
        self.assertEqual(task["ProgramArguments"], [
            "/usr/bin/python3", "-B", "/plugin/tools/cro_observe.py", "--state", "/state",
            "--codex-home", "/home", "tick",
        ])
        self.assertEqual(task["StartInterval"], 60)
        self.assertTrue(task["RunAtLoad"])
        self.assertEqual(task["StandardOutPath"], "/dev/null")
        self.assertEqual(task["StandardErrorPath"], "/dev/null")

    def test_instruction_upgrade_is_reversible_and_preserves_later_edits(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "AGENTS.md"
            original = b"# Owner instructions\n\nKeep this.\n"
            path.write_bytes(original)
            add_block(path)
            add_block(path)
            self.assertEqual(path.read_bytes(), original + BLOCK)
            later = b"\n### Added after deployment\n"
            path.write_bytes(path.read_bytes() + later)
            remove_block(path, True)
            self.assertEqual(path.read_bytes(), original + later)

    def test_first_global_instruction_file_can_be_removed_safely(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "AGENTS.md"
            add_block(path)
            remove_block(path, False)
            self.assertFalse(path.exists())

    def test_disable_and_enable_preserve_everything_except_observation_marker(self):
        with TemporaryDirectory() as folder:
            state = Path(folder)
            (state / "deployment.json").write_text('{"launcher":true,"agent":"a.plist"}')
            (state / "enabled").touch()
            with patch("observe_macos.launcher") as launcher:
                disable(state)
                self.assertFalse((state / "enabled").exists())
                enable(state)
                self.assertTrue((state / "enabled").exists())
            self.assertEqual([entry.args[0] for entry in launcher.call_args_list],
                             ["bootout", "bootout", "bootstrap"])
