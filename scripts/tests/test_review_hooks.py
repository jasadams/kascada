#!/usr/bin/env python3
"""Hook behavior tested in isolated repositories without review signing."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[2]


class ReviewHooksTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="kascada review ")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="Test", GIT_AUTHOR_EMAIL="test@example.invalid",
                        GIT_COMMITTER_NAME="Test", GIT_COMMITTER_EMAIL="test@example.invalid")
        self.call("git", "init", "-q", "-b", "main", check=True)
        self.call("git", "config", "core.hooksPath", ".githooks", check=True)
        (self.root / ".githooks").mkdir()
        for name in ("pre-commit", "pre-push"):
            path = self.root / ".githooks" / name
            path.write_text((SOURCE / ".githooks" / name).read_text())
            path.chmod(0o755)
        (self.root / ".git/info/exclude").write_text(".githooks/\n")
        (self.root / "file.txt").write_text("reviewed\n")
        self.call("git", "add", "file.txt", check=True)

    def call(self, *args, check=False, input=None):
        return subprocess.run(args, cwd=self.root, env=self.env, input=input,
                              capture_output=True, text=True, check=check)

    def test_commit_passes_without_approval_artifact(self):
        self.assertEqual(self.call("git", "commit", "-qm", "reviewed").returncode, 0)

    def test_unrelated_work_is_preserved(self):
        (self.root / "unrelated.txt").write_text("untracked\n")
        self.assertEqual(self.call("git", "commit", "-qm", "reviewed").returncode, 0)
        self.assertEqual((self.root / "unrelated.txt").read_text(), "untracked\n")

    def test_staged_whitespace_error_is_refused(self):
        (self.root / "file.txt").write_text("trailing space \n")
        self.call("git", "add", "file.txt", check=True)
        self.assertNotEqual(self.call("git", "commit", "-qm", "bad whitespace").returncode, 0)

    def test_pre_push_protects_remote_main_only(self):
        for local, remote, expected in (("refs/heads/feature", "refs/heads/main", 1),
                                       ("refs/heads/main", "refs/heads/feature", 0)):
            result = self.call("bash", ".githooks/pre-push", input=f"{local} {'1'*40} {remote} {'0'*40}\n")
            self.assertEqual(result.returncode, expected)

    def test_setup_configures_relative_hook_path_and_refuses_nonexecutable(self):
        setup = str(SOURCE / "scripts/setup-hooks.sh")
        self.call("git", "config", "--unset", "core.hooksPath", check=True)
        self.assertEqual(self.call("bash", setup).returncode, 0)
        self.assertEqual(self.call("git", "config", "core.hooksPath").stdout.strip(), ".githooks")
        self.call("git", "config", "--unset", "core.hooksPath", check=True)
        (self.root / ".githooks/pre-commit").chmod(0o644)
        self.assertNotEqual(self.call("bash", setup).returncode, 0)
        self.assertNotEqual(self.call("git", "config", "core.hooksPath").returncode, 0)


if __name__ == "__main__":
    unittest.main()
