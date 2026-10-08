#!/usr/bin/env python3
"""Local tooling contracts; fake Cargo is not broker compatibility evidence."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[2]


class ToolingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="kascada tooling ")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        for name in ("dev-build", "preflight-clippy.sh"):
            shutil.copy2(SOURCE / "scripts" / name, self.repo / "scripts" / name)
        subprocess.run(["git", "init", "-q", str(self.repo)], check=True)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        for name in ("bash", "dirname", "git", "flock"):
            (self.bin / name).symlink_to(shutil.which(name))
        self.env = dict(os.environ, PATH=str(self.bin), HOME=str(self.root / "home"))
        self.env.pop("RUST_BUILD_QUEUE_HELD", None)
        self.log = self.root / "argv.json"
        self.env["TOOL_LOG"] = str(self.log)

    def executable(self, path, text):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        path.chmod(0o755)

    def recorder(self, path, status=0):
        self.executable(path, f'''#!{shutil.which("python3")}
import json, os, sys
with open(os.environ["TOOL_LOG"], "w") as f:
    json.dump([os.getcwd(), sys.argv[1:]], f)
sys.exit({status})
''')

    def run_script(self, name, *args):
        return subprocess.run([str(self.repo / "scripts" / name), *args],
                              env=self.env, cwd=self.root, capture_output=True, text=True)

    def test_usage_and_unknown_preflight_arguments(self):
        for name in ("dev-build",):
            self.assertEqual(self.run_script(name).returncode, 2)
        self.assertEqual(self.run_script("preflight-clippy.sh", "--help").returncode, 0)
        self.assertEqual(self.run_script("preflight-clippy.sh", "-p", "other").returncode, 2)
        self.assertFalse(self.log.exists())

    def test_queue_path_preserves_arguments_cwd_and_failure(self):
        self.recorder(self.bin / "rust-build", 17)
        result = self.run_script("dev-build", "cargo", "test", "argument with spaces", "")
        self.assertEqual(result.returncode, 17)
        self.assertEqual(json.loads(self.log.read_text()),
                         [str(self.root), ["cargo", "test", "argument with spaces", ""]])

    def test_queue_home_fallback(self):
        self.recorder(Path(self.env["HOME"]) / ".local/bin/rust-build", 19)
        self.assertEqual(self.run_script("dev-build", "cargo", "check").returncode, 19)
        self.assertEqual(json.loads(self.log.read_text())[1], ["cargo", "check"])

    def test_direct_command_without_queue(self):
        self.recorder(self.bin / "cargo", 23)
        self.assertEqual(self.run_script("dev-build", "cargo", "check").returncode, 23)
        self.assertEqual(json.loads(self.log.read_text())[1], ["check"])
        self.assertEqual(self.run_script("dev-build", "missing-command").returncode, 127)

    def test_preflight_uses_queue_root_and_exact_flags(self):
        self.recorder(self.bin / "rust-build", 29)
        self.assertEqual(self.run_script("preflight-clippy.sh").returncode, 29)
        self.assertEqual(json.loads(self.log.read_text()), [str(self.repo),
            ["cargo", "clippy", "--locked", "--all-targets", "--", "-D", "warnings"]])

    def test_kas_default_does_not_suppress_old_prs(self):
        # Explicitly test the Kascada default, independent of upstream fixtures'
        # intentionally supplied Kyomi numbering-restart boundary.
        env = dict(self.env, PATH=str(self.bin) + os.pathsep + os.environ["PATH"],
                   GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        env.pop("KEY_RESTART_CUTOFF", None)
        env.pop("KASCADA_STALE_TOOLING_STRICT", None)
        remote = self.root / "remote.git"
        subprocess.run(["git", "init", "--bare", "-q", str(remote)], env=env, check=True)
        subprocess.run(["git", "-C", str(self.repo), "remote", "add", "origin", str(remote)],
                       env=env, check=True)
        self.executable(self.bin / "gh", "#!/usr/bin/env bash\nprintf '1\\tMERGED\\t2026-01-01T00:00:00Z\\tjason/kas-42-old\\t0\\n'\n")
        result = subprocess.run([str(SOURCE / "scripts/check-ticket-in-flight.sh"), "KAS-42"],
                                cwd=self.repo, env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("IN FLIGHT", result.stdout)

    def test_preflight_package_selection_retains_complete_gate(self):
        self.recorder(self.bin / "rust-build")
        self.assertEqual(self.run_script("preflight-clippy.sh", "-p", "kascada").returncode, 0)
        self.assertEqual(json.loads(self.log.read_text())[1],
            ["cargo", "clippy", "--locked", "--all-targets", "--", "-D", "warnings"])


if __name__ == "__main__":
    unittest.main()
