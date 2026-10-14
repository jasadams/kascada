#!/usr/bin/env python3
"""Foreground queue-backed independent KAS-71 failure inventory."""
import json
import os
from pathlib import Path
import subprocess
import time
import sys
ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs/evidence/kas-71"
env = os.environ.copy()
env["CARGO_TARGET_DIR"] = str(ROOT / "target")
env["KASCADA_KAFKA_CLIENT_CLASSPATH"] = subprocess.check_output(
    ["python3", "tools/produce/prepare_java.py", "--output", "/tmp/kascada-java3.4"], cwd=ROOT, text=True).strip()
results = []
prefix = sys.argv[1] if len(sys.argv) > 1 else ""
commands = [("fmt", [str(ROOT / "scripts/dev-build"), "cargo", "fmt", "--all", "--", "--check"]),
            ("check", [str(ROOT / "scripts/dev-build"), "cargo", "check", "--locked", "--all-targets", "-p", "kascada"]),
            ("clippy", [str(ROOT / "scripts/preflight-clippy.sh"), "-p", "kascada"])]
for backend in ["polling", "native"]:
    for name, filters in [("protocol", "protocol::"), ("metadata-wire", "kafka_metadata9_two_listener"),
                          ("metadata-epoch", "kafka_metadata9_actual_java"), ("discovery", "kafka_discovery"), ("positions", "kafka_positions")]:
        commands.append((backend + "-" + name, [str(ROOT / "scripts/dev-build"), "cargo", "test", "--locked", "--no-fail-fast", "-p", "kascada", "--lib", filters, "--", "--nocapture"]))
for name, command in commands:
    if name.startswith("polling-") or name.startswith("native-"):
        env["KASCADA_TEST_DRIVER"] = name.split("-")[0]
    started = time.time()
    with (OUT / (prefix + name + ".log")).open("w") as output:
        result = subprocess.run(command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exit": result.returncode, "seconds": round(time.time()-started,3), "log": prefix + name + ".log"})
    (OUT / (prefix + "inventory.json")).write_text(json.dumps(results, indent=2)+"\n")
    print(name, result.returncode, flush=True)
raise SystemExit(1 if any(row["exit"] for row in results) else 0)
