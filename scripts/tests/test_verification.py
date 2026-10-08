#!/usr/bin/env python3
"""Verification approvals use ephemeral keys and fake GitHub; never merge live PRs."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[2]
WRAPPER = Path.home() / ".local/bin/gh"
PUBLIC = "MCowBQYDK2VwAyEAQi6v9qiU7z8S88hmj+VR/TII6z8Ct7O3mTKJMDQsIok="
HEAD = "1" * 40
OTHER = "2" * 40


class VerificationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="verification tooling ")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.scratch = self.root / "temporary signing files"
        self.scratch.mkdir()
        self.env = dict(os.environ, PATH=str(self.bin) + os.pathsep + os.environ["PATH"],
                        GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="Test", GIT_AUTHOR_EMAIL="test@example.invalid",
                        GIT_COMMITTER_NAME="Test", GIT_COMMITTER_EMAIL="test@example.invalid",
                        MOCK_ROOT=str(self.root), TMPDIR=str(self.scratch))
        self.run_cmd("git", "init", "-q", "-b", "main", check=True)
        self.run_cmd("git", "config", "core.hooksPath", "/dev/null", check=True)
        self.run_cmd("git", "remote", "add", "origin", "git@github.com:jasadams/kascada.git", check=True)
        self.run_cmd("openssl", "genpkey", "-algorithm", "ed25519", "-out", str(self.root / "key"), check=True)
        self.run_cmd("openssl", "pkey", "-in", str(self.root / "key"), "-pubout", "-out", str(self.root / "pub"), check=True)
        self.key = (self.root / "key").read_text()
        self.responses([f"OPEN\t{HEAD}", f"OPEN\t{HEAD}"])
        self.write_executable(self.bin / "gh", f'''#!{shutil.which("python3")}
import json, os, pathlib, sys
root=pathlib.Path(os.environ["MOCK_ROOT"])
with (root/"calls").open("a") as f: f.write(json.dumps(sys.argv[1:])+"\\n")
if sys.argv[1:3]==["pr", "merge"]:
    (root/"merged").write_text("stub only")
    sys.exit(0)
rows=json.loads((root/"responses").read_text())
row=rows.pop(0) if len(rows)>1 else rows[0]
(root/"responses").write_text(json.dumps(rows))
if row=="ERROR": sys.exit(7)
if "--json" in sys.argv and sys.argv[sys.argv.index("--json")+1]=="headRefOid":
    print(row.split("\\t")[-1])
else: print(row)
''')
        self.approval = self.repo / ".git/verification-approvals/pr-1"

    def run_cmd(self, *args, check=False, cwd=None):
        return subprocess.run(args, cwd=cwd or self.repo, env=self.env, capture_output=True, text=True, check=check)

    def write_executable(self, path, text):
        path.write_text(text)
        path.chmod(0o755)

    def responses(self, values):
        (self.root / "responses").write_text(json.dumps(values))

    def sign(self, *args, key=None, cwd=None, number="1"):
        return self.run_cmd("bash", str(SOURCE / "scripts/sign-verification.sh"), number,
                        self.key if key is None else key, *args, cwd=cwd)

    def assert_failure_clean(self, result):
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertFalse(self.approval.exists())
        self.assertEqual(list(self.scratch.iterdir()), [], "private-key workspace was not cleaned")
        directory = self.approval.parent
        if directory.exists():
            self.assertEqual(list(directory.iterdir()), [])

    def test_exact_format_signature_and_explicit_repository(self):
        self.assertEqual(self.sign("--repo", "jasadams/kascada", "--verified-head", HEAD).returncode, 0)
        lines = self.approval.read_text().splitlines()
        self.assertEqual(lines[:2], ["1", HEAD])
        self.assertEqual(len(lines), 3)
        import base64
        (self.root / "sig").write_bytes(base64.b64decode(lines[2], validate=True))
        (self.root / "sha").write_text(HEAD)
        self.run_cmd("openssl", "pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", str(self.root / "pub"),
                 "-in", str(self.root / "sha"), "-sigfile", str(self.root / "sig"), check=True)
        self.assertEqual(self.approval.stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(self.scratch.iterdir()), [], "private-key workspace was not cleaned")
        calls = [json.loads(row) for row in (self.root / "calls").read_text().splitlines()]
        self.assertEqual(len(calls), 2)
        for call in calls:
            self.assertEqual(call[call.index("--repo") + 1], "jasadams/kascada")

    def test_sha_changed_before_or_during_signing(self):
        self.assert_failure_clean(self.sign("--verified-head", OTHER))
        self.responses([f"OPEN\t{HEAD}", f"OPEN\t{OTHER}"])
        self.assert_failure_clean(self.sign())

    def test_repository_mismatch_and_invalid_origins(self):
        self.assert_failure_clean(self.sign("--repo", "someone/other"))
        for remote in ("/tmp/repo", "https://github.com/owner/repo/extra", "https://elsewhere/owner/repo"):
            self.run_cmd("git", "remote", "set-url", "origin", remote, check=True)
            self.assert_failure_clean(self.sign())
        self.assertFalse((self.root / "calls").exists())

    def test_https_and_ssh_origin_inference(self):
        for remote in ("https://github.com/jasadams/kascada.git", "ssh://git@github.com/jasadams/kascada"):
            self.run_cmd("git", "remote", "set-url", "origin", remote, check=True)
            self.assertEqual(self.sign().returncode, 0)

    def test_bad_arguments(self):
        for args in (("--unknown",), ("--repo",), ("--verified-head", "bad"),
                     ("--repo", "a/b", "--repo", "a/b"), ("--verified-head", HEAD, "--verified-head", HEAD)):
            self.assertEqual(self.sign(*args).returncode, 2)
        for number in ("0", "01", "../2", "-1"):
            self.assertEqual(self.sign(number=number).returncode, 2)
        self.assertEqual(self.sign(key="").returncode, 2)
        self.assertEqual(self.run_cmd("bash", str(SOURCE / "scripts/sign-verification.sh")).returncode, 2)
        self.assertFalse((self.root / "calls").exists())

    def test_lookup_signing_and_malformed_responses_fail_closed(self):
        for rows in (["ERROR"], [f"CLOSED\t{HEAD}"], [f"MERGED\t{HEAD}"], ["OPEN\tbad"],
                     [f"OPEN\t{HEAD}\textra"], [f"OPEN\t{HEAD}\nOPEN\t{HEAD}"],
                     [f"OPEN\t{HEAD}", "ERROR"], [f"OPEN\t{HEAD}", f"CLOSED\t{HEAD}"]):
            self.responses(rows)
            self.assert_failure_clean(self.sign())
        self.responses([f"OPEN\t{HEAD}"])
        self.assert_failure_clean(self.sign(key="not a key"))
        self.write_executable(self.bin / "openssl", "#!/bin/sh\nexit 9\n")
        self.assert_failure_clean(self.sign())

    def test_failure_preserves_existing_approval_and_cleans_temps(self):
        self.approval.parent.mkdir()
        self.approval.write_text("existing approval\n")
        self.responses([f"OPEN\t{HEAD}", f"OPEN\t{OTHER}"])
        self.assertNotEqual(self.sign().returncode, 0)
        self.assertEqual(self.approval.read_text(), "existing approval\n")
        self.assertEqual(list(self.approval.parent.iterdir()), [self.approval])

    def test_worktree_writes_shared_common_directory(self):
        self.run_cmd("git", "commit", "--allow-empty", "-qm", "fixture", check=True)
        worktree = self.root / "linked"
        self.run_cmd("git", "worktree", "add", "-q", "-b", "feature", str(worktree), check=True)
        self.assertEqual(self.sign(cwd=worktree).returncode, 0)
        self.assertTrue(self.approval.exists())
        self.assertFalse((worktree / ".git/verification-approvals").exists())

    def test_existing_wrapper_accepts_signature_and_rejects_stale_head(self):
        # Private copy only: replace public key and real gh path with fixtures.
        # The production wrapper and verifier key are never modified or used.
        if not WRAPPER.exists():
            self.skipTest("machine gh wrapper unavailable")
        wrapper = WRAPPER.read_text()
        public = (self.root / "pub").read_text().splitlines()[1]
        self.assertIn(PUBLIC, wrapper)
        self.assertIn('REAL_GH="/usr/bin/gh"', wrapper)
        wrapper = wrapper.replace(PUBLIC, public).replace('REAL_GH="/usr/bin/gh"', f'REAL_GH="{self.bin / "gh"}"')
        path = self.root / "wrapper"
        self.write_executable(path, wrapper)
        self.assertEqual(self.sign().returncode, 0)
        self.assertEqual(self.run_cmd(str(path), "pr", "merge", "1", "--repo", "jasadams/kascada").returncode, 0)
        self.assertTrue((self.root / "merged").exists())
        (self.root / "merged").unlink()
        self.responses([f"OPEN\t{OTHER}"])
        self.assertNotEqual(self.run_cmd(str(path), "pr", "merge", "1", "--repo", "jasadams/kascada").returncode, 0)
        self.assertFalse((self.root / "merged").exists())


if __name__ == "__main__":
    unittest.main()
