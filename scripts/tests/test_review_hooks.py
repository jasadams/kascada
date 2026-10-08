#!/usr/bin/env python3
"""Signatures/hooks tested with ephemeral keys, never the actual reviewer key."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[2]
CANONICAL_PUBLIC = "MCowBQYDK2VwAyEApRtsZODQxaUNP383HB/iqLHSlrf92Fe3UB43Bc2TaG0="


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
        self.call("openssl", "genpkey", "-algorithm", "ed25519", "-out", "key.pem", check=True)
        self.key = (self.root / "key.pem").read_text()
        self.call("openssl", "pkey", "-in", "key.pem", "-pubout", "-out", "pub.pem", check=True)
        public = (self.root / "pub.pem").read_text().splitlines()[1]
        for name in ("pre-commit", "pre-push"):
            path = self.root / ".githooks" / name
            path.write_text((SOURCE / ".githooks" / name).read_text().replace(CANONICAL_PUBLIC, public))
            path.chmod(0o755)
        (self.root / ".git/info/exclude").write_text(
            "key.pem\npub.pem\n.githooks/\n.review-approval\n.review-range-approval\n")
        (self.root / "file.txt").write_text("reviewed\n")
        self.call("git", "add", "file.txt", check=True)
        self.signer = str(SOURCE / "scripts/sign-review.sh")

    def call(self, *args, check=False, input=None):
        return subprocess.run(args, cwd=self.root, env=self.env, input=input,
                              capture_output=True, text=True, check=check)

    def sign(self, *args):
        return self.call("bash", self.signer, self.key, *args)

    def hook(self):
        return self.call("bash", ".githooks/pre-commit")

    def test_unsigned_commit_is_refused_and_signed_commit_passes(self):
        self.assertNotEqual(self.call("git", "commit", "-qm", "unsigned").returncode, 0)
        self.assertEqual(self.sign().returncode, 0)
        self.assertEqual(self.call("git", "commit", "-qm", "reviewed").returncode, 0)

    def test_changed_staged_diff_invalidates_signature(self):
        self.assertEqual(self.sign().returncode, 0)
        (self.root / "file.txt").write_text("changed\n")
        self.call("git", "add", "file.txt", check=True)
        self.assertNotEqual(self.hook().returncode, 0)

    def test_unstaged_and_untracked_changes_require_signed_acknowledgement(self):
        for change in ("tracked", "new"):
            with self.subTest(change=change):
                self.assertEqual(self.sign().returncode, 0)
                path = self.root / ("file.txt" if change == "tracked" else "new.txt")
                path.write_text("unreviewed\n")
                self.assertNotEqual(self.hook().returncode, 0)
                self.assertNotEqual(self.sign().returncode, 0)
                self.assertEqual(self.sign("--allow-unstaged", "separate work reviewed").returncode, 0)
                self.assertEqual(self.hook().returncode, 0)
                if change == "tracked":
                    path.write_text("reviewed\n")
                else:
                    path.unlink()

    def test_unsigned_acknowledgement_cannot_be_appended(self):
        self.assertEqual(self.sign().returncode, 0)
        with (self.root / ".review-approval").open("a") as approval:
            approval.write("ALLOW-UNSTAGED:forged\n")
        self.assertNotEqual(self.hook().returncode, 0)

    def test_signed_acknowledgement_cannot_be_modified(self):
        self.assertEqual(self.sign("--allow-unstaged", "reviewed reason").returncode, 0)
        approval = self.root / ".review-approval"
        approval.write_text(approval.read_text().replace("reviewed reason", "forged reason"))
        self.assertNotEqual(self.hook().returncode, 0)

    def test_malformed_approval_and_wrong_key_are_refused(self):
        self.assertEqual(self.sign().returncode, 0)
        approval = self.root / ".review-approval"
        original = approval.read_text()
        for text in (original + "extra\n", "not-a-hash\nnot-a-signature\n"):
            approval.write_text(text)
            self.assertNotEqual(self.hook().returncode, 0)
        approval.write_text(original)
        hook = self.root / ".githooks/pre-commit"
        hook.write_text(hook.read_text().replace(
            (self.root / "pub.pem").read_text().splitlines()[1], CANONICAL_PUBLIC))
        self.assertNotEqual(self.hook().returncode, 0)

    def test_reviewer_captured_hash_refuses_changed_index(self):
        import hashlib
        diff = self.call("git", "diff", "--cached", check=True).stdout
        reviewed_hash = hashlib.sha256(diff.encode()).hexdigest()
        self.assertEqual(self.sign("--reviewed-hash", reviewed_hash).returncode, 0)
        (self.root / "file.txt").write_text("changed after review\n")
        self.call("git", "add", "file.txt", check=True)
        self.assertNotEqual(self.sign("--reviewed-hash", reviewed_hash).returncode, 0)
        self.assertNotEqual(self.sign("--reviewed-hash", "bad").returncode, 0)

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
