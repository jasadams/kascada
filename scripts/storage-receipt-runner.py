#!/usr/bin/env python3
"""Observe canonical test actor receipts outside its process/root and verify restart.

Build once: scripts/dev-build cargo test --locked -p kascada --lib --no-run
Pass the resulting test executable explicitly; no blanket ignored-test execution.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import selectors
import signal
import struct
import subprocess
import sys
import time

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "tools"))
import storage_oracle as oracle
import checkpoint_oracle as checkpoint_oracle

TEST = "storage::append::receipt_runner_tests::receipt_runner_child"
DIRECTORY = "topic-02020202020202020202020202020202-partition-0000000000"
CASES = ("clean", "kill", "interrupted", "lost", "publication", "pressure", "write-error", "unsealed", "concurrent", "ordinary", "emergency")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def persist(path, value):
    # The observer owns this file, outside the child data root; each observed
    # committed receipt is flushed before any subsequent kill action.
    with path.open("a", encoding="utf-8") as out:
        out.write(json.dumps(value, sort_keys=True) + "\n")
        out.flush()
        os.fsync(out.fileno())


def child(binary, directory, phase, codec, shard, case, driver, timeout, partition=0):
    env = dict(os.environ, KASCADA_RECEIPT_ROOT=str((directory / "broker").resolve(strict=True)),
               KASCADA_RECEIPT_PHASE=phase, KASCADA_RECEIPT_CODEC=codec,
               KASCADA_RECEIPT_SHARD=str(shard), KASCADA_RECEIPT_CASE=case,
               KASCADA_TEST_DRIVER=driver, KASCADA_RECEIPT_PARTITION=str(partition))
    events = []
    killed = False
    deadline = time.monotonic() + timeout
    log = directory / f"{phase}.log"
    concurrent = case == "concurrent" and phase == "write"
    saved_exit = False
    with log.open("wb") as output:
        proc = subprocess.Popen([str(binary), "--exact", TEST, "--nocapture", "--test-threads=1"],
                                env=env, cwd=REPO, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        selector = selectors.DefaultSelector()
        selector.register(proc.stdout, selectors.EVENT_READ)
        buffer = b""
        try:
            while selector.get_map():
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"{phase} exceeded {timeout}s")
                for key, _ in selector.select(min(0.5, deadline - time.monotonic())):
                    block = os.read(key.fd, 8192)
                    if not block:
                        selector.unregister(key.fileobj)
                        continue
                    output.write(block)
                    output.flush()
                    buffer += block
                    if len(buffer) > 1024 * 1024:
                        raise ValueError("bounded child output line exceeded")
                    while b"\n" in buffer:
                        line, buffer = buffer.split(b"\n", 1)
                        prefix = b"KASCADA_RECEIPT_EVENT "
                        if prefix not in line:
                            continue
                        event = json.loads(line.split(prefix, 1)[1])
                        events.append(event)
                        persist(directory / "events.jsonl", dict(phase=phase, **event))
                        if event["kind"] == "receipt":
                            target = directory / f"owner-{event['shard']}" if concurrent else directory
                            persist(target / "receipts.jsonl", {"codec":codec, "shard":shard, **event})
                        if event["kind"] == "kill_gate":
                            assert phase == "write" and case in ("kill", "interrupted", "unsealed")
                            proc.kill()  # exact owned Popen child; actual SIGKILL
                            killed = True
            code = proc.wait(timeout=max(0.1, deadline - time.monotonic()))
            persist(directory / "exits.jsonl", dict(phase=phase, exit=code, killed=killed))
            saved_exit = True
            assert code == (-signal.SIGKILL if killed else 0), f"{phase} exit {code}; see {log}"
            if concurrent:
                validate_concurrent(events)
            else:
                assert any(e["kind"] == "owner" and e["shard"] == shard for e in events)
            assert killed or any(e["kind"] == "done" for e in events), "missing drained completion"
            if case == "emergency" or (case == "ordinary" and phase == "write"):
                validate_reserve(events, case)
            return events
        finally:
            selector.close()
            if proc.poll() is None:
                proc.kill()
            cleanup_exit = proc.wait()
            if not saved_exit:
                persist(directory / "exits.jsonl", dict(phase=phase, exit=cleanup_exit, killed=killed, cleanup=True, error=str(sys.exc_info()[1])))
            proc.stdout.close()


def compare_observations(receipts, retained, reads, group_hashes):
    assert reads == retained, "fresh-process canonical readback differs from independent retained bytes"
    operations = set()
    for receipt in receipts:
        assert receipt["operation"] not in operations, "duplicate ledger operation"
        operations.add(receipt["operation"])
        key = (receipt["base"], receipt["last"])
        assert retained.get(key) == receipt["content_sha256"], "observed receipt content missing/corrupt"
        assert group_hashes.get((receipt["source_generation"], receipt["group_sequence"])) == bytes(receipt["image_sha256"]).hex(), "observed committed image hash missing/corrupt"


def verify(directory, codec, recovery_events, readback_events=None, partition=0):
    if readback_events is None:
        readback_events = recovery_events
    root = directory / "broker" / (DIRECTORY[:-10] + f"{partition:010}")
    original = (REPO / f"tools/codec-fixtures/vectors/java-{codec}.batch").read_bytes()
    evidence = json.loads((REPO / "tools/codec-fixtures/vectors/java-decoder-evidence.json").read_text())
    # This original is pinned to independent Java decode evidence. Only assigned
    # base/leader epoch differ on disk; no Python LZ4 decoder is substituted.
    reference = next(e for e in evidence["valid"] if e["source_sha256"] == sha(original))
    restored_c = next(e["restored_c"] for e in recovery_events if e["kind"] == "recovered")
    derivative = bytearray(original)
    struct.pack_into(">i", derivative, 53, 2147483646 if restored_c == 0 else 1)
    struct.pack_into(">I", derivative, 17, oracle.crc32c(derivative[21:]))
    derivative = bytes(derivative)
    source_path = directory / "restart-client.batch"
    source_path.write_bytes(derivative)
    command = list(evidence["command"])
    command[-2] = str(REPO / "tools/codec-fixtures/Decode.java")
    command[-1] = str(source_path)
    decoded = subprocess.run(command, capture_output=True, text=True, timeout=30, check=True)
    restart_reference = dict(source_sha256=sha(derivative), decoded_original=json.loads(decoded.stdout))
    (directory / "restart-java.json").write_text(json.dumps(restart_reference, sort_keys=True)+"\n")
    refs = oracle.NativeReferences([(original, reference), (derivative, restart_reference)])
    journals = [p.read_bytes() for p in sorted(root.glob("segment-*.log"))]
    chain = oracle.native_inventory_chain(journals, refs)
    reduced = chain[-1]
    retained = {}
    group_hashes = {}
    for journal, view in zip(journals, chain):
        for group in view["groups"]:
            group_hashes[(view["header"]["generation"], group["sequence"])] = sha(journal[group["previous_end"]:group["end"]])
        at = 160
        while at < len(journal):
            kind, length = struct.unpack_from("<H", journal, at + 4)[0], struct.unpack_from("<Q", journal, at + 8)[0]
            end = at + 32 + length
            assert end <= len(journal), "incomplete frame after recovery"
            if kind == 1:
                native = journal[at + 32:end]
                base = struct.unpack_from(">q", native)[0]
                last = base + struct.unpack_from(">i", native, 23)[0]
                retained[(base, last)] = sha(native[61:])
            at = end
    ledger = directory / "receipts.jsonl"
    receipts = [json.loads(line) for line in ledger.read_text().splitlines()] if ledger.exists() else []
    reads = {(e["base"], e["last"]): e["content_sha256"] for e in readback_events if e["kind"] == "readback"}
    compare_observations(receipts, retained, reads, group_hashes)
    recovered = next(e for e in recovery_events if e["kind"] == "recovered")
    assert recovered["c"] == reduced["c"]
    state = checkpoint_oracle.state_control((root / "partition.state").read_bytes())
    cp = (root / f"checkpoint-{state['state']['checkpoint_generation']:016d}").read_bytes()
    checkpoint_oracle.verify_source_chain(cp, journals, refs)
    assert state["state"]["checkpoint_sha256"] == sha(cp)
    # Negative controls preserve the successful files. A valid-CRC altered
    # reducer snapshot must fail source projection; corrupted retained bytes
    # must fail framing/source qualification independently of the actor.
    corrupt_cp = bytearray(cp)
    at = 112
    while at < len(corrupt_cp):
        field, length = struct.unpack_from("<H", corrupt_cp, at)[0], struct.unpack_from("<I", corrupt_cp, at + 4)[0]
        if field == 5:
            struct.pack_into("<i", corrupt_cp, at + 8 + 16, 99)
            break
        at += 8 + length
    else:
        raise AssertionError("checkpoint producer projection missing")
    struct.pack_into("<I", corrupt_cp, 104, oracle.crc32c(corrupt_cp[112:]))
    struct.pack_into("<I", corrupt_cp, 108, oracle.crc32c(corrupt_cp[:108]))
    try:
        checkpoint_oracle.verify_source_chain(bytes(corrupt_cp), journals, refs)
    except oracle.Invalid:
        pass
    else:
        raise AssertionError("altered valid-CRC reducer checkpoint accepted")
    corrupt_journals = list(journals)
    altered = bytearray(corrupt_journals[0])
    altered[253] ^= 1
    corrupt_journals[0] = bytes(altered)
    try:
        oracle.native_inventory_chain(corrupt_journals, refs)
    except oracle.Invalid:
        pass
    else:
        raise AssertionError("corrupted retained source accepted")
    return dict(negative_controls=2, observed_receipts=len(receipts), retained_ranges=len(retained),
                unknown_ranges=len(set(retained) - {(r["base"], r["last"]) for r in receipts}), c=reduced["c"],
                independent_reducer=reduced, state=state)




def validate_reserve(events, case):
    pressure = [e for e in events if e["kind"] == "reserve_exhaustion"]
    assert len(pressure) == 1, "missing reserve exhaustion observation"
    if case == "ordinary":
        assert pressure[0]["outcome"] == "prewrite-Pressure-native-returned"
        assert pressure[0]["a"] == pressure[0]["c"] == 0
        prefix = next(e for e in events if e["kind"] == "retained_prefix")
        assert prefix["c"] == 3 and prefix["retained_log_bytes"] > 0
        assert prefix["root_inode"] > 0 and len(prefix["content_sha256"]) == 64
    else:
        assert pressure[0]["bytes"] > 0 and pressure[0]["objects"] > 0
        assert pressure[0]["funded_mutation"] == "unavailable-no-storage-consumer"
        refunds = [e for e in events if e["kind"] == "reserve_refund"]
        assert len(refunds) == 1 and refunds[0]["bytes"] == 0, "missing exact pending reserve refund"

def validate_concurrent(events):
    """Observer rejects absence/reordering/fabricated completion of required boundaries."""
    assert {e["shard"] for e in events if e["kind"] == "owner"} == {0, 1}, "missing concurrent owner"
    kinds = [e["kind"] for e in events]
    hot = next(e for e in events if e["kind"] == "hot_pressure")
    assert hot["shard"] == 0 and 0 < hot["accepted"] <= 32
    assert hot["preaccept_refusals"] > 0 and hot["accepted"] + hot["preaccept_refusals"] == hot["attempts"]
    cold = next(e for e in events if e["kind"] == "cold_progress")
    assert cold["shard"] == 1 and cold["hot_pending"] and cold["committed"] == 3, "missing cold committed progress"
    assert kinds.index("hot_pressure") < kinds.index("cold_progress") < kinds.index("closing_stall") < kinds.index("joined"), "invalid concurrent boundary order"
    stall = next(e for e in events if e["kind"] == "closing_stall")
    assert stall["a"] == 3 and stall["c"] == 0 and stall["native_bytes"] > 0 and stall["file_jobs"] > 0
    joined = next(e for e in events if e["kind"] == "joined")
    assert joined["owners"] == 2 and joined["volatile_count_bytes_zero"], "missing aggregate join reconciliation"
    receipts = [e for e in events if e["kind"] == "receipt"]
    assert sum(e["shard"] == 0 for e in receipts) == hot["accepted"], "hot terminal receipts missing"
    assert sum(e["shard"] == 1 for e in receipts) == 1
    assert all(e["shard"] != 0 for e in events[:kinds.index("closing_stall")] if e["kind"] == "receipt"), "hot acknowledged during hold"
    assert {e["shard"] for e in events if e["kind"] == "timings"} == {0, 1}
    for observation in (e for e in events if e["kind"] == "timings"):
        assert len(observation["queue_write_hold_sync_ns"]) == 4
        assert all(isinstance(n, int) and n >= 0 for n in observation["queue_write_hold_sync_ns"])
        assert observation["group"] == "unavailable-no-collector-hook"


def concurrent(binary, output, codec, driver, timeout):
    directory = output / f"{codec}-concurrent"
    directory.mkdir()
    (directory / "broker").mkdir()
    for shard in (0, 1):
        (directory / f"owner-{shard}").mkdir()
    result = dict(codec=codec, case="concurrent", shards=[0, 1])
    try:
        writes = child(binary, directory, "write", codec, 0, "concurrent", driver, timeout)
        result["concurrent_events"] = writes
        result["owners"] = []
        for shard in (0, 1):
            owner = directory / f"owner-{shard}"
            # Ledger stays outside broker roots; recovery is a new actual process.
            (owner / "broker").symlink_to(directory / "broker", target_is_directory=True)
            events = child(binary, owner, "recover", codec, shard, "clean", driver, timeout, partition=shard)
            observed = verify(owner, codec, events, partition=shard)
            second = child(binary, owner, "verify", codec, shard, "clean", driver, timeout, partition=shard)
            again = verify(owner, codec, events, second, partition=shard)
            assert again["independent_reducer"] == observed["independent_reducer"]
            assert again["state"] == observed["state"]
            assert next(e["restored_c"] for e in second if e["kind"] == "recovered") == observed["c"]
            result["owners"].append(dict(shard=shard, second_actual_reopen=True, **observed))
        result["passed"] = True
    except Exception as error:
        result.update(passed=False, error=f"{type(error).__name__}: {error}")
    print(json.dumps({k:v for k,v in result.items() if k not in ("owners", "concurrent_events")}), flush=True)
    return [result]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--driver", choices=("native", "polling"), default="polling")
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--timeout", type=float, default=40)
    args = parser.parse_args()
    assert args.timeout > 0
    binary = args.binary.resolve(strict=True)
    args.output.mkdir(parents=True, exist_ok=False)
    source = {str(p.relative_to(REPO)): sha(p.read_bytes()) for p in sorted((REPO / "src").rglob("*.rs"))}
    provenance = dict(binary=str(binary), binary_sha256=sha(binary.read_bytes()), source_sha256=source,
                      driver=args.driver, command=sys.argv, base=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip(),
                      scope="supplied-authority engine fixture; process crash, not physical power loss; sequential cases plus explicit concurrent shared-Foundation case")
    provenance["runner_sha256"] = sha(Path(__file__).read_bytes())
    (args.output / "provenance.json").write_text(json.dumps(provenance, sort_keys=True, indent=2) + "\n")
    results = []
    for codec in ("none", "lz4"):
        for shard in (0, 1):
            for case in args.cases:
                if case == "concurrent":
                    if shard == 0:
                        results.extend(concurrent(binary, args.output, codec, args.driver, args.timeout))
                    continue
                directory = args.output / f"{codec}-owner-{shard}-{case}"
                directory.mkdir()
                (directory / "broker").mkdir()
                result = dict(codec=codec, shard=shard, case=case)
                try:
                    writes = child(binary, directory, "write", codec, shard, case, args.driver, args.timeout)
                    if case == "unsealed":
                        path = directory / "broker" / DIRECTORY / "segment-0000000000000001.log"
                        before = path.read_bytes()
                        # The killed child has completed all canonical frame writes.
                        # Independently identify/validate its terminal seal before this
                        # explicit stopped-fixture mutation; never modify a live root.
                        terminal = oracle.frame(before[-104:])
                        assert terminal["kind"] == 3
                        assert terminal["payload"]["end"] == len(before)
                        assert terminal["payload"]["previous_end"] == 320
                        assert terminal["payload"]["next_c"] == 3
                        with path.open("r+b") as image:
                            image.truncate(len(before) - 104)
                            image.flush()
                            os.fsync(image.fileno())
                        persist(directory / "events.jsonl", dict(phase="host-fixture", kind="unsealed_tail",
                            mechanism="stopped-fixture-terminal-seal-removal-after-actual-presync-SIGKILL",
                            preimage_sha256=sha(before), preimage_bytes=len(before), bytes=len(before)-104,
                            terminal_seal=terminal))
                    if case == "write-error":
                        fault = next(e for e in writes if e["kind"] == "write_fault")
                        before = (directory / "broker" / DIRECTORY / "segment-0000000000000001.log").read_bytes()
                        assert len(before) == fault["attempt_offsets"][0] + 2 and before[-2:] == b"KF"
                        (directory / "partial-write.json").write_text(json.dumps(dict(bytes=len(before), sha256=sha(before), **fault),sort_keys=True)+"\n")
                    result["roll_preflight_pressure_refusals"] = sum(e["preflight_pressure_refusals"] for e in writes if e["kind"] == "rolled")
                    events = child(binary, directory, "recover", codec, shard, case, args.driver, args.timeout)
                    result["readback_preadmission_pressure_refusals"] = sum(e["kind"] == "readback_refusal" for e in events)
                    assert any(e["kind"] == "restart_rolled" for e in events)
                    result.update(verify(directory, codec, events))
                    second = child(binary, directory, "verify", codec, shard, case, args.driver, args.timeout)
                    assert not any(e["kind"] == "receipt" for e in second)
                    result["second_reopen_readback_refusals"] = sum(e["kind"] == "readback_refusal" for e in second)
                    result["restart_roll_preflight_refusals"] = sum(e["kind"] == "roll_refusal" for e in events)
                    second_oracle = verify(directory, codec, events, second)
                    assert second_oracle["independent_reducer"] == result["independent_reducer"]
                    assert second_oracle["state"] == result["state"]
                    assert next(e["restored_c"] for e in second if e["kind"] == "recovered") == result["c"]
                    result.update(second_actual_reopen=True, passed=True)
                except Exception as error:
                    result.update(passed=False, error=f"{type(error).__name__}: {error}")
                results.append(result)
                print(json.dumps({k: v for k, v in result.items() if k not in ("independent_reducer", "state")}), flush=True)
    (args.output / "results.json").write_text(json.dumps(results, sort_keys=True, indent=2) + "\n")
    return int(any(not r["passed"] for r in results))


if __name__ == "__main__":
    sys.exit(main())
