#!/usr/bin/env python3
"""Real pinned clients, bounded transparent wire capture, external observed-ACK ledger.

All successful ledger entries require client delivery callbacks AND an actual
successful Produce7 response matching captured immutable native bytes. Captured
responses alone, engine receipts, failed callbacks and lost replies never count.
The ledger uses storage-runner's operation/base/last/content_sha256 fields; source
seals/group/image fields are deliberately unknown in client observations.
"""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import selectors
import signal
import socket
import struct
import subprocess
import sys
import threading
import time

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "tools"))
import storage_oracle as oracle
spec = importlib.util.spec_from_file_location("storage_receipt_runner", REPO / "scripts/storage-receipt-runner.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
persist = runner.persist
sha = runner.sha


def exact(sock, count):
    out = bytearray()
    while len(out) < count:
        block = sock.recv(count - len(out))
        if not block:
            raise EOFError()
        out.extend(block)
    return bytes(out)


def frame(sock):
    prefix = exact(sock, 4)
    size = struct.unpack(">i", prefix)[0]
    if not 4 <= size <= 2 * 1024 * 1024:
        raise ValueError("bounded capture frame")
    return prefix, exact(sock, size)


class Reader:
    def __init__(self, body):
        self.body, self.at = body, 0

    def take(self, count):
        if count < 0 or self.at + count > len(self.body):
            raise ValueError("capture framing")
        value = self.body[self.at:self.at + count]
        self.at += count
        return value

    def number(self, code):
        return struct.unpack(code, self.take(struct.calcsize(code)))[0]

    def string(self):
        count = self.number(">h")
        return None if count == -1 else self.take(count).decode()


def request(body):
    r = Reader(body)
    api, version, correlation = r.number(">h"), r.number(">h"), r.number(">i")
    r.string()
    if api != 0:
        return api, version, correlation, None, []
    assert version == 7 and r.string() is None, f"real non-idempotent Produce7 required; received Produce{version}"
    acks, timeout = r.number(">h"), r.number(">i")
    assert acks in (-1, 1) and timeout > 0
    parts = []
    topics = r.number(">i")
    assert 0 < topics <= 128
    for _ in range(topics):
        topic, count = r.string(), r.number(">i")
        assert 0 < count <= 128
        for _ in range(count):
            index, native = r.number(">i"), r.take(r.number(">i"))
            assert len(native) >= 61 and struct.unpack_from(">q", native, 43)[0] == -1
            parts.append((topic, index, native))
    assert r.at == len(body) and len(parts) <= 128
    return api, version, correlation, acks, parts


def response(body, correlation):
    r = Reader(body)
    assert r.number(">i") == correlation
    results = {}
    for _ in range(r.number(">i")):
        topic = r.string()
        for _ in range(r.number(">i")):
            index, error, base = r.number(">i"), r.number(">h"), r.number(">q")
            append_time, start = r.number(">q"), r.number(">q")
            assert append_time == -1 and start == 0
            results[(topic, index)] = (error, base)
    assert r.number(">i") == 0 and r.at == len(body)
    return results


class Proxy:
    """At most16 live/32 lifetime connections/256 frames/128 native batches; no wire rewrites."""
    def __init__(self, backend, max_frames=256):
        assert max_frames in (256, 512)
        self.backend = backend
        self.max_frames = max_frames
        self.socket = socket.socket()
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(("127.0.0.1", 0))
        self.port = self.socket.getsockname()[1]
        self.socket.listen(16)
        self.socket.settimeout(0.1)
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.slots = threading.BoundedSemaphore(16)
        self.threads, self.sockets, self.captured, self.errors = [], [], [], []
        self.frames = 0
        self.drop_produce_reply = False
        self.thread = threading.Thread(target=self.accept)
        self.thread.start()

    def count_frame(self):
        with self.lock:
            if self.frames >= self.max_frames:
                raise ValueError("capture request bound")
            self.frames += 1

    def accept(self):
        while not self.stop.is_set():
            try:
                sock, _ = self.socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if len(self.threads) >= 32:
                sock.close()
                self.errors.append("capture lifetime connection bound")
                self.stop.set()
                break
            if not self.slots.acquire(blocking=False):
                sock.close()
                self.errors.append("capture connection bound")
                continue
            with self.lock:
                self.sockets.append(sock)
            work = threading.Thread(target=self.handle, args=(sock,))
            self.threads.append(work)
            work.start()

    def handle(self, front):
        back = None
        try:
            front.settimeout(15)
            back = socket.create_connection(("127.0.0.1", self.backend), timeout=15)
            with self.lock:
                self.sockets.append(back)
            while not self.stop.is_set():
                prefix, body = frame(front)
                api, version, correlation, acks, parts = request(body)
                self.count_frame()
                back.sendall(prefix + body)
                prefix, body = frame(back)
                if api == 0:
                    results = response(body, correlation)
                    with self.lock:
                        for topic, partition, native in parts:
                            if len(self.captured) >= 128:
                                raise ValueError("capture native bound")
                            code, base = results[(topic, partition)]
                            self.captured.append(dict(topic=topic, partition=partition, native=native, error=code, base=base, acks=acks))
                if api == 0 and self.drop_produce_reply:
                    break
                front.sendall(prefix + body)
        except (EOFError, ConnectionResetError, BrokenPipeError):
            pass
        except Exception as error:
            if not self.stop.is_set():
                self.errors.append(repr(error))
        finally:
            front.close()
            if back:
                back.close()
            self.slots.release()

    def close(self):
        self.stop.set()
        self.socket.close()
        self.thread.join(timeout=5)
        with self.lock:
            for sock in self.sockets:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        for thread in self.threads:
            thread.join(timeout=5)
            assert not thread.is_alive(), "capture drain"
        assert not self.thread.is_alive()
        assert not self.errors, self.errors


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start(args, definition, phase):
    process = subprocess.Popen([args.broker, "serve", str(definition), args.driver, "2"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if selector.select(timeout=0.1):
                output = os.read(process.stdout.fileno(), 65536).decode()
                print(output.rstrip(), flush=True)
                if "Kafka discovery ready" in output:
                    return process
            if process.poll() is not None:
                raise RuntimeError(process.stderr.read())
        raise TimeoutError("broker start")
    except Exception:
        process.kill()
        process.communicate(timeout=5)
        raise
    finally:
        selector.close()


def decode(args, source, output):
    path = output / (sha(source) + ".batch")
    path.write_bytes(source)
    result = subprocess.run(["java", "-cp", args.jars, str(REPO / "tools/codec-fixtures/Decode.java"), str(path)], capture_output=True, text=True, timeout=30)
    persist(output / "decoders.jsonl", dict(source_sha256=sha(source), exit=result.returncode, stderr=result.stderr))
    assert result.returncode == 0, result.stderr
    value = json.loads(result.stdout)
    assert value["producer_id"] == value["producer_epoch"] == value["base_sequence"] == -1
    records = value["records"]
    assert len(records) == 3
    first = records[0]["timestamp"]
    assert [r["timestamp"] for r in records] == [first, first - 5, first + 10]
    assert value["max_timestamp"] == first + 10
    assert [r["key_hex"] for r in records] == ["6b6579", None, ""]
    assert [r["value_bytes"] for r in records] == [5, -1, args.payload_bytes]
    assert all(r["headers"] == [["647570", None], ["647570", ""]] for r in records)
    return dict(source_sha256=sha(source), decoded_original=value)


def verify(args, root, ledger, sources, output):
    references = oracle.NativeReferences([(source, decode(args, source, output)) for source in sources.values()])
    report = {}
    for partition in (0, 1):
        directory = root / f"topic-00000000000000000000000000000037-partition-{partition:010}"
        journals = [p.read_bytes() for p in sorted(directory.glob("segment-*.log"))]
        chain = oracle.native_inventory_chain(journals, references)
        retained = {}
        for journal in journals:
            at = 160
            while at < len(journal):
                kind = struct.unpack_from("<H", journal, at + 4)[0]
                length = struct.unpack_from("<Q", journal, at + 8)[0]
                end = at + 32 + length
                assert end <= len(journal)
                if kind == 1:
                    native = journal[at + 32:end]
                    base = struct.unpack_from(">q", native)[0]
                    last = base + struct.unpack_from(">i", native, 23)[0]
                    retained[(base, last)] = sha(native[61:])
                at = end
        for observed in ledger:
            if observed["partition"] == partition:
                assert retained.get((observed["base"], observed["last"])) == observed["content_sha256"], "client-observed success missing/corrupt after recovery"
        report[str(partition)] = dict(c=chain[-1]["c"], observed=sum(e["partition"] == partition for e in ledger), retained=len(retained))
    persist(output / "verification.jsonl", report)


def record_observations(output, operation, client, codec, acks, captured, observed, ledger, sources):
    """Persist each proven batch independently; missing/partial outcomes stay unknown.

    Client exit and whole-scenario cardinality checks happen after this function,
    so a failure on another partition cannot erase an already observed success.
    """
    qualification_errors = []
    for partition in (0, 1):
        partition_callbacks = [row for row in observed if row["partition"] == partition]
        offsets = [row["offset"] for row in partition_callbacks]
        captures = [row for row in captured if row["partition"] == partition]
        if not captures:
            qualification_errors.append(f"partition{partition}: missing captured wire response")
            persist(output / "unknown.jsonl", dict(
                kind="unknown", operation=f"{operation}-p{partition}",
                partition=partition, wire_error=None, source_sha256=None,
                observed_callback_offsets=sorted(offsets),
                reason="Missing captured wire response; callbacks cannot bind native bytes"))
            continue
        for capture in captures:
            source = capture["native"]
            sources[sha(source)] = source
            base = capture["base"]
            last_delta = struct.unpack_from(">i", source, 23)[0] if len(source) >= 61 else -1
            callbacks = (partition_callbacks if len(captures) == 1 else
                         [row for row in partition_callbacks if base <= row["offset"] <= base + last_delta])
            offsets = [row["offset"] for row in callbacks]
            magic = source[16] if len(source) >= 61 else None
            attributes = struct.unpack_from(">h", source, 21)[0] if magic == 2 else None
            actual_codec = ({0: "none", 1: "gzip", 2: "snappy", 3: "lz4", 4: "zstd"}.get(attributes & 7, "unknown")
                            if attributes is not None else "unknown")
            if magic != 2 or attributes not in (0, 3) or actual_codec != codec:
                qualification_errors.append(f"partition{partition}: requested {codec}, captured magic={magic} attributes={attributes} codec={actual_codec}")
            # Unsupported magic cannot authorize native-header interpretation.
            # Successful callbacks still prove their assigned wire ranges, with
            # the complete captured source hash and explicit hash scope.
            last = (base + struct.unpack_from(">i", source, 23)[0]
                    if magic == 2 else max(offsets, default=base - 1))
            proven = (capture["topic"] == "produce-events"
                      and capture["error"] == 0
                      and len(offsets) == len(set(offsets))
                      and set(offsets) == set(range(base, last + 1))
                      and {row["record"] for row in callbacks} == {0, 1, 2})
            if not proven:
                qualification_errors.append(f"partition{partition}: callback/wire batch observation unproven")
                persist(output / "unknown.jsonl", dict(
                    kind="unknown", operation=f"{operation}-p{partition}",
                    partition=partition, wire_error=capture["error"],
                    observed_callback_offsets=sorted(offsets), source_sha256=sha(source),
                    reason="No complete successful callback/wire-response observation; do not upgrade from broker receipts"))
                continue
            entry = dict(
                kind="wire_ack", observation="successful-client-delivery-callback-and-wire-response",
                operation=f"{operation}-p{partition}-base{base}", client=client, codec=actual_codec,
                requested_codec=codec, magic=magic, attributes=attributes,
                content_hash_scope="native-payload" if magic == 2 else "complete-wire-source",
                shard=partition, partition=partition, base=base, last=last,
                content_sha256=sha(source[61:] if magic == 2 else source), source_sha256=sha(source), acks=acks,
                image_sha256=None, group_sequence=None, source_generation=None)
            persist(output / "receipts.jsonl", entry)
            ledger.append(entry)
    return qualification_errors


def verify_client(args, proxy, expected, phase):
    command = ["java", "-cp", args.jars, str(Path(__file__).with_name("Readback.java")),
               f"127.0.0.1:{proxy.port}", str(expected), str(args.payload_bytes)]
    if getattr(args, "current_epoch", None) is not None:
        command += [str(args.current_epoch), str(args.continued_from)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    persist(args.output / "readbacks.jsonl", dict(phase=phase, command=command,
            exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("READBACK_OK ") == 2
    print(phase, "actual Java readback passed", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--broker", required=True)
    p.add_argument("--librdkafka-client", required=True)
    p.add_argument("--jars", required=True)
    p.add_argument("--clients", choices=("java", "both"), default="both")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--driver", choices=("polling", "native"), default="polling")
    p.add_argument("--readback", action="store_true", help="actual Java full retained readback and public seeks")
    p.add_argument("--rounds", type=int, choices=range(1, 9), default=1)
    p.add_argument("--payload-bytes", type=int, default=2048)
    args = p.parse_args()
    assert 2048 <= args.payload_bytes <= 700000
    assert args.clients == "java" or (args.rounds == 1 and args.payload_bytes == 2048), "rolling profile is actual Java only"
    args.output.mkdir(parents=True, exist_ok=False)
    root = args.output / "broker"
    root.mkdir()
    ledger, sources, failures = [], {}, []
    batch_index = 0
    for phase in ("fresh", "restart"):
        phase_rounds = 1 if args.readback and phase == "restart" else args.rounds
        backend = free_port()
        proxy = Proxy(backend, 512 if args.readback else 256)
        definition = args.output / "definition.txt"
        definition.write_text(f"""mode {'format' if phase == 'fresh' else 'existing'}
root {root.resolve()}
identity 0000000000000000000000000000000b 00000000000000000000000000000016 00000000000000000000000000000021 9
internal 0000000000000000000000000000002c
topic produce-coordinators 0000000000000000000000000000002c 01010101010101010101010101010101 2 100 1048576 16777216 3600000
topic produce-events 00000000000000000000000000000037 02020202020202020202020202020202 2 100 1048576 16777216 3600000
listener produce 127.0.0.1:{backend} 127.0.0.1 {proxy.port}
""")
        broker = None
        try:
            broker = start(args, definition, phase)
            if phase == "restart" and args.readback:
                verify_client(args, proxy, batch_index * 3, "after-kill-before-append")
            for client in (("java",) if args.clients == "java" else ("java", "librdkafka")):
                for codec in ("none", "lz4"):
                    for acks in ("1", "all"):
                        before = len(proxy.captured)
                        operation = f"{phase}-{client}-{codec}-{acks}"
                        endpoint = f"127.0.0.1:{proxy.port}"
                        command = (["java", "-cp", args.jars, str(Path(__file__).with_name("Produce.java")), endpoint, codec, acks, str(phase_rounds), str(args.payload_bytes), str(1000 + batch_index * 1000)] if client == "java" else [args.librdkafka_client, endpoint, codec, acks])
                        batch_index += phase_rounds
                        try:
                            result = subprocess.run(command, capture_output=True, text=True, timeout=25)
                            persist(args.output / "clients.jsonl", dict(operation=operation, command=command, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
                            observed = [json.loads(line[4:]) for line in result.stdout.splitlines() if line.startswith("ACK ")]
                            captured = proxy.captured[before:]
                            qualification_errors = record_observations(args.output, operation, client, codec, acks, captured, observed, ledger, sources)
                            assert not qualification_errors, qualification_errors
                            assert len({(r["partition"], r["offset"]) for r in observed}) == len(observed)
                            assert len(captured) == 2 * phase_rounds, "one real client batch per partition required"
                            assert result.returncode == 0, result.stderr
                            assert len(observed) == 6 * phase_rounds
                            print(operation, "passed", flush=True)
                        except Exception as error:
                            failure=dict(operation=operation,error=repr(error))
                            failures.append(failure)
                            persist(args.output / "failures.jsonl",failure)
                            print(operation,"FAILED",repr(error),flush=True)
                        finally:
                            for capture in proxy.captured[before:]:
                                source=capture["native"]
                                sources[sha(source)]=source
            if args.readback:
                verify_client(args, proxy, batch_index * 3, phase)
            # Every successful receipt is externally fsynced before this actual kill.
            broker.kill() if phase == "fresh" else broker.send_signal(signal.SIGTERM)
            output, error = broker.communicate(timeout=30)
            expected = -signal.SIGKILL if phase == "fresh" else 0
            persist(args.output / "exits.jsonl", dict(phase=phase, exit=broker.returncode, killed=phase == "fresh", stdout=output, stderr=error))
            assert broker.returncode == expected
        finally:
            if broker is not None and broker.poll() is None:
                broker.kill()
                broker.communicate(timeout=5)
            proxy.close()
        if phase == "restart":
            verify(args, root, ledger, sources, args.output)
    persist(args.output / "summary.jsonl", dict(status="failed" if failures else "passed", clients=args.clients, driver=args.driver, client_runs=8 if args.clients == "java" else 16, fresh_rounds=args.rounds, restart_rounds=1 if args.readback else args.rounds, payload_bytes=args.payload_bytes, acknowledged_batches=len(ledger), broker_sha256=sha(Path(args.broker).read_bytes()), librdkafka_client_sha256=sha(Path(args.librdkafka_client).read_bytes()), unknown_policy="No callback or ledger fsync: unknown; engine receipts never upgrade wire evidence", power_loss="Not qualified: SIGKILL leaves kernel cache alive"))

    assert not failures, failures

if __name__ == "__main__":
    main()
