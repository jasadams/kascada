#!/usr/bin/env python3
"""Foreground isolated KAS-22 inventory; retain every independent nonzero exit."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[3]
OUT = ROOT / "docs/evidence/kas-22"
env = os.environ.copy()
env["CARGO_TARGET_DIR"] = str(ROOT / "target")
env["KASCADA_KAFKA_CLIENT_CLASSPATH"] = subprocess.check_output(
    ["python3", "tools/produce/prepare_java.py", "--output", "/tmp/kascada-java3.4"],
    cwd=ROOT, text=True).strip()
results = []
for name, command in [
    ("fmt", [str(ROOT / "scripts/dev-build"), "cargo", "fmt", "--all", "--", "--check"]),
    ("check", [str(ROOT / "scripts/dev-build"), "cargo", "check", "--locked", "--all-targets", "-p", "kascada"]),
    ("clippy", [str(ROOT / "scripts/preflight-clippy.sh"), "-p", "kascada"]),
]:
    log = OUT / f"{name}.log"
    with log.open("w") as output:
        result = subprocess.run(command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT)
    results.append({"scenario": name, "command": command, "exit": result.returncode, "log": str(log.relative_to(ROOT))})
    (OUT / "inventory.json").write_text(json.dumps(results, indent=2)+"\n")
    print(f"{name}: exit {result.returncode}", flush=True)
for backend in ["polling", "native"]:
    env["KASCADA_TEST_DRIVER"] = backend
    scenarios = [
        ("bootstrap", ["--lib", "bootstrap::"]),
        ("protocol", ["--lib", "protocol::"]),
        ("readback", ["--lib", "readback"]),
        ("contracts", ["--test", "transport_contract", "--test", "replies_contract",
                       "--test", "resource_contract", "--test", "routing_contract"]),
    ]
    for scenario, args in scenarios:
        command = [str(ROOT / "scripts/dev-build"), "cargo", "test", "--locked",
                   "--no-fail-fast", "-p", "kascada", *args, "--", "--nocapture"]
        log = OUT / f"{backend}-{scenario}-qualification.log"
        started = time.time()
        with log.open("w") as output:
            process = subprocess.run(command, cwd=ROOT, env=env, stdout=output,
                                     stderr=subprocess.STDOUT, check=False)
        results.append({"backend": backend, "scenario": scenario, "command": command,
                        "exit": process.returncode, "seconds": round(time.time()-started, 3),
                        "log": str(log.relative_to(ROOT)),
                        "log_sha256": hashlib.sha256(log.read_bytes()).hexdigest()})
        (OUT / "inventory.json").write_text(json.dumps(results, indent=2)+"\n")
        print(f"{backend} {scenario}: exit {process.returncode}", flush=True)
raise SystemExit(1 if any(row["exit"] for row in results) else 0)
