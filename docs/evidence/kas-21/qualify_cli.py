"""Reproduce KAS-21 CLI evidence with the already-built actual broker binary."""
from pathlib import Path
import hashlib
import json
import sqlite3
import subprocess
import tempfile

WORKSPACE = Path(__file__).resolve().parents[3]
BINARY = WORKSPACE / "target/debug/kascada"
TEMPLATE = """mode format
root ROOT
identity 0000000000000000000000000000000b 00000000000000000000000000000016 00000000000000000000000000000021 9
internal 0000000000000000000000000000002c
topic coordinators 0000000000000000000000000000002c 01010101010101010101010101010101 2 100 1048576 16777216 3600000
topic events 00000000000000000000000000000037 02020202020202020202020202020202 2 100 1048576 16777216 3600000
listener internal 0.0.0.0:9092 broker 9092
listener outside 0.0.0.0:19092 localhost 19092
"""
results = []


def encode(value):
    if isinstance(value, bytes):
        return {"hex": value.hex()}
    raise TypeError(type(value))


with tempfile.TemporaryDirectory(prefix="kascada-kas21-cli-") as temporary:
    directory = Path(temporary)
    root = directory / "root"
    root.mkdir()

    def run(label, text, driver, expected):
        definition = directory / (label + ".txt")
        definition.write_text(text)
        argv = [str(BINARY), "provision", str(definition), driver]
        result = subprocess.run(argv, capture_output=True, text=True, timeout=45)
        results.append(dict(case=label, driver=driver, argv=argv,
                            definition_bytes=len(text.encode()),
                            definition_sha256=hashlib.sha256(text.encode()).hexdigest(),
                            definition=text if len(text) < 2048 else "See runner for exact generated input",
                            exit=result.returncode, stdout=result.stdout,
                            stderr=result.stderr))
        assert result.returncode == expected, results[-1]

    def snapshot():
        with sqlite3.connect(root / "catalog.sqlite") as connection:
            results[-1]["durable_sql"] = {
                table: connection.execute("SELECT * FROM " + table).fetchall()
                for table in ["authority", "topics", "partitions", "prepared"]
            }

    text = TEMPLATE.replace("ROOT", str(root))
    run("format-polling", text, "polling", 0)
    snapshot()
    initial = results[-1]["durable_sql"]
    existing = text.replace("mode format", "mode existing")
    run("reopen-native", existing, "native", 0)
    run("reopen-polling", existing, "polling", 0)
    snapshot()
    repeated = results[-1]["durable_sql"]
    assert initial["authority"][0][1:5] == repeated["authority"][0][1:5]
    assert initial["topics"] == repeated["topics"]
    assert initial["prepared"] == repeated["prepared"]
    assert [row[:9] for row in initial["partitions"]] == [row[:9] for row in repeated["partitions"]]
    with sqlite3.connect(root / "catalog.sqlite") as connection:
        assert connection.execute("SELECT count(*) FROM topics WHERE active=1").fetchone() == (2,)
        assert connection.execute("SELECT count(*),min(assigned_epoch),max(assigned_epoch) FROM partitions").fetchone() == (4, 2, 2)
        assert connection.execute("SELECT count(*) FROM partitions WHERE ready_boot=4").fetchone() == (4,)
        assert connection.execute("SELECT bootstrap FROM authority").fetchone() == (1,)
    run("identity-conflict", existing.replace("00000000000000000000000000000016", "00000000000000000000000000000017"), "polling", 1)
    run("config-conflict", existing.replace("1048576", "1048575"), "native", 1)
    missing = root / "topic-00000000000000000000000000000037-partition-0000000000" / "partition.state"
    missing.unlink()
    run("missing-active-file", existing, "polling", 1)
    assert not missing.exists()
    snapshot()
    refused = results[-1]["durable_sql"]
    assert initial["authority"][0][1:5] == refused["authority"][0][1:5]
    assert initial["topics"] == refused["topics"]
    assert initial["prepared"] == refused["prepared"]
    negatives = {
        "oversize-input": TEMPLATE + "#" + ("x" * 65536),
        "nine-listeners": TEMPLATE + "".join(f"listener extra{i} 127.0.0.1:{20000+i} host {20000+i}\n" for i in range(7)),
        "too-many-topics": TEMPLATE + "".join(f"topic extra{i} {100+i:032x} {1000+i:032x} 1 100 1048576 16777216 3600000\n" for i in range(63)),
        "too-many-partitions": TEMPLATE.replace(" 2 100", " 65 100"),
        "invalid-advertisement": TEMPLATE.replace("localhost 19092", "localhost 0"),
        "duplicate-listener": TEMPLATE + "listener outside 127.0.0.1:20000 host 20000\n",
        "long-advertised-host": TEMPLATE.replace("localhost", "x" * 254),
    }
    for label, negative in negatives.items():
        fresh = directory / label
        fresh.mkdir()
        run(label, negative.replace("ROOT", str(fresh)), "polling", 1)
        assert list(fresh.iterdir()) == [], label
    payload = {
        "source": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=WORKSPACE, text=True).strip(),
        "binary_sha256": hashlib.sha256(BINARY.read_bytes()).hexdigest(),
        "results": results,
        "assertions": "Expected exits, Active/ready epoch SQL, missing file absence and empty invalid-input roots passed",
    }
    (Path(__file__).parent / "cli-results.json").write_text(json.dumps(payload, indent=2, default=encode) + "\n")
    print(f"CLI qualification passed: {len(results)} cases; source {payload['source']}; binary {payload['binary_sha256']}")
