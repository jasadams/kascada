"""Read-only KAS-62 inherited-evidence audit; run from the repository root."""
import hashlib
import json
import pathlib
import re
import subprocess

ROOT = pathlib.Path.cwd()
CHILD = "345284a21288c8af95ed1f5080db2c82937c5ee7"
INPUTS = ["src", "tests", "tools", "vendor", "Cargo.toml", "Cargo.lock"]


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


paths = git("ls-files", *INPUTS).splitlines()
assert len(paths) == 560
subprocess.run(["git", "diff", "--exit-code", CHILD, "HEAD", "--", *INPUTS], check=True)
subprocess.run(["git", "diff", "--exit-code", "HEAD", "--", *INPUTS], check=True)
digest = hashlib.sha256()
for name in paths:
    digest.update(name.encode() + b"\0")
    digest.update(hashlib.sha256(pathlib.Path(name).read_bytes()).digest())
results = []
for manifest in ("native-final-artifact-inventory.json", "polling-repeat-artifact-inventory.json"):
    data = json.loads((ROOT / "docs/evidence/kas-79" / manifest).read_text())
    totals = [0, 0, 0]
    for item in data["results"]:
        assert item["exit"] == 0
        artifact = pathlib.Path(item["artifact"])
        assert hashlib.sha256(artifact.read_bytes()).hexdigest() == item["sha256"]
        log = pathlib.Path(item["log"]).read_text()
        for summary in item["summary"]:
            assert summary in log
            match = re.search(r"(\d+) passed; (\d+) failed; (\d+) ignored", summary)
            assert match
            totals = [a + int(b) for a, b in zip(totals, match.groups())]
    assert len(data["results"]) == 29 and totals == [756, 0, 4]
    results.append({"manifest": manifest, "targets": 29, "totals": totals,
                    "artifact_hashes_and_log_summaries_verified": True})
print(json.dumps({"base": git("rev-parse", "HEAD"), "child_head": CHILD,
                  "input_count": len(paths), "inputs_equal_child": True,
                  "audit_source_sha256": digest.hexdigest(),
                  "audit_hash_encoding": "git-ls-files order: path UTF-8, NUL, raw SHA256(content)",
                  "inventories": results}, indent=2))
