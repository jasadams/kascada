#!/usr/bin/env python3
"""Verify the current compiled artifact, then run independent foreground scenarios."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs/evidence/kas-71"
BINARY = ROOT / "target/debug/deps/kascada-07c43374dd3a3027"
prefix, expected = sys.argv[1:3]
actual = hashlib.sha256(BINARY.read_bytes()).hexdigest()
if actual != expected:
    raise SystemExit("artifact hash mismatch")
env = os.environ.copy()
env["KASCADA_KAFKA_CLIENT_CLASSPATH"] = subprocess.check_output(
    ["python3", "tools/produce/prepare_java.py", "--output", "/tmp/kascada-java3.4"], cwd=ROOT, text=True).strip()
filters = [("protocol", "protocol::"), ("metadata-wire", "kafka_metadata9_two_listener"),
           ("metadata-epoch", "kafka_metadata9_actual_java"), ("discovery", "kafka_discovery"), ("positions", "kafka_positions")]
if len(sys.argv) > 3 and sys.argv[3] == "epoch":
    filters = [filters[2]]
rows = []
sources = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for folder in ["src/protocol", "src/bootstrap", "tools/metadata"] for p in (ROOT / folder).rglob("*") if p.is_file() and p.suffix in [".rs", ".java"]}
for backend in ["polling", "native"]:
    env["KASCADA_TEST_DRIVER"] = backend
    for name, filter_name in filters:
        command = [str(BINARY), filter_name, "--nocapture"]
        logfile = prefix + backend + "-" + name + ".log"
        with (OUT / logfile).open("w") as output:
            result = subprocess.run(command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT, check=False)
        rows.append({"backend": backend, "name": name, "command": command, "exit": result.returncode, "log": logfile})
        (OUT / (prefix + "direct-inventory.json")).write_text(json.dumps({"artifact_sha256": actual, "artifact": str(BINARY), "source_sha256": sources, "results": rows}, indent=2)+"\n")
        print(backend, name, result.returncode, flush=True)
raise SystemExit(1 if any(row["exit"] for row in rows) else 0)
