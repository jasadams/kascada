#!/usr/bin/env python3
"""Finite KAS-73 actual Java early-roll ACK/fault/readback composition using the existing observer."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import selectors
import signal
import struct
import subprocess
import time
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location("produce_observer", Path(__file__).with_name("run.py"))
observer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(observer)
ROOT = observer.REPO
CHILD = "bootstrap::tests::readback_tests::kafka_readback_qualification_child"

def marker(process, text, output, timeout=40):
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    collected = bytearray()
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if selector.select(timeout=.1):
                block = os.read(process.stdout.fileno(), 65536)
                collected.extend(block)
                if text.encode() in collected:
                    observer.persist(output / "child-events.jsonl", dict(marker=text, stdout=collected.decode()))
                    return collected.decode()
            if process.poll() is not None:
                raise AssertionError(f"child exited {process.returncode}: {collected.decode()} {process.stderr.read().decode()}")
        raise TimeoutError(text)
    finally:
        selector.close()

def definition(path, root, backend, proxy, phase):
    path.write_text(f"""mode {'format' if phase == 'fresh' else 'existing'}
root {root}
identity 0000000000000000000000000000000b 00000000000000000000000000000016 00000000000000000000000000000021 9
internal 0000000000000000000000000000002c
topic produce-coordinators 0000000000000000000000000000002c 01010101010101010101010101010101 2 100 1048576 16777216 3600000
topic produce-events 00000000000000000000000000000037 02020202020202020202020202020202 2 100 1048576 16777216 3600000
listener produce 127.0.0.1:{backend} 127.0.0.1 {proxy.port}
""")

def start(args, path, fault, output):
    env = os.environ.copy()
    env["KASCADA_TEST_DRIVER"] = args.driver
    env["KASCADA_READBACK_CHILD_DEFINITION"] = str(path)
    env.pop("KASCADA_READBACK_CHILD_FAULT", None)
    if fault:
        env["KASCADA_READBACK_CHILD_FAULT"] = fault
    command = [args.test_binary, "--exact", CHILD, "--nocapture", "--test-threads=1"]
    process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    observer.persist(output / "commands.jsonl", dict(command=command, driver=args.driver, definition=str(path), fault=fault))
    try:
        marker(process, "Kafka discovery ready", output)
        return process
    except BaseException:
        if process.poll() is None: process.kill()
        stdout, stderr = process.communicate(timeout=30)
        observer.persist(output / "exits.jsonl", dict(phase="startup-failed", exit=process.returncode, stdout=stdout.decode(), stderr=stderr.decode()))
        raise

def stop(process, output, phase, kill=False):
    if kill:
        process.kill()
    else:
        process.stdin.write(b"stop\n");process.stdin.flush()
    stdout, stderr = process.communicate(timeout=30)
    observer.persist(output / "exits.jsonl", dict(phase=phase, exit=process.returncode, killed=kill, stdout=stdout.decode(), stderr=stderr.decode()))
    assert process.returncode == (-signal.SIGKILL if kill else 0), stderr.decode()

def produce(args, proxy, ledger, sources, name, timestamp=1000, expect_failure=False):
    before = len(proxy.captured)
    command = ["java", "-cp", args.jars, str(ROOT / "tools/produce/Produce.java"), f"127.0.0.1:{proxy.port}", args.codec, "all", "1", "2048", str(timestamp)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=30)
    observer.persist(args.output / "clients.jsonl", dict(operation=name, command=command, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
    callbacks = [json.loads(line[4:]) for line in result.stdout.splitlines() if line.startswith("ACK ")]
    errors = observer.record_observations(args.output, name, "java", args.codec, "all", proxy.captured[before:], callbacks, ledger, sources)
    if expect_failure:
        assert result.returncode != 0 and not callbacks, "lost response must not yield delivery success"
        assert errors and len(proxy.captured[before:]) == 2
    else:
        assert result.returncode == 0 and not errors and len(callbacks) == 6, (result.stderr, errors)


def case(args, name, fault):
    args.output.mkdir()
    root = args.output / "broker"; root.mkdir()
    ledger, sources = [], {}
    expected = 3
    process = None
    backend = observer.free_port();proxy = observer.Proxy(backend)
    path = args.output / "definition.txt"
    try:
        definition(path, root.resolve(), backend, proxy, "fresh")
        process = start(args, path, fault, args.output)
        produce(args, proxy, ledger, sources, "before-fault")
        assert len(ledger) == 2
        if fault:
            command = fault.split(':')[0]
            process.stdin.write((command + "\n").encode());process.stdin.flush()
            marker(process, "FAULT_RESULT", args.output)
        if name == "lost":
            proxy.drop_produce_reply = True
            produce(args, proxy, ledger, sources, "lost-response", 2000, True)
            assert len(ledger) == 2, "unknown outcomes cannot become ACK receipts"
            expected = 6
        stop(process, args.output, "fault", kill=name in ("lost", "short-tail"));process = None
    finally:
        if process is not None and process.poll() is None:
            process.kill();stdout,stderr=process.communicate(timeout=30)
            observer.persist(args.output / "exits.jsonl", dict(phase="cleanup",exit=process.returncode,stdout=stdout.decode(),stderr=stderr.decode()))
        proxy.close()
    if name == "short-tail":
        active = root / "topic-00000000000000000000000000000037-partition-0000000000" / "segment-0000000000000001.log"
        before = active.read_bytes()
        with active.open("ab") as file:file.write(b"KF");file.flush();os.fsync(file.fileno())
        observer.persist(args.output / "mutations.jsonl", dict(kind="stopped-fixture-short-tail-after-SIGKILL", before_sha256=observer.sha(before), after_sha256=observer.sha(active.read_bytes())))
    backend = observer.free_port();proxy = observer.Proxy(backend,512)
    try:
        definition(path, root.resolve(), backend, proxy, "restart")
        process = start(args, path, None, args.output)
        args.current_epoch=1;args.continued_from=3
        observer.verify_client(args, proxy, expected, "after-fault-recovery")
        produce(args,proxy,ledger,sources,"continued-append",2000)
        observer.verify_client(args,proxy,6,"continued-append-readback")
        expected=6
        assert len(ledger)==4
        stop(process, args.output, "recovery");process=None
    finally:
        if process is not None and process.poll() is None:
            process.kill();stdout,stderr=process.communicate(timeout=30)
            observer.persist(args.output / "exits.jsonl", dict(phase="recovery-cleanup",exit=process.returncode,stdout=stdout.decode(),stderr=stderr.decode()))
        proxy.close()
    observer.verify(args, root, ledger, sources, args.output)
    return dict(name=name, codec=args.codec, observed_batches=len(ledger), retained_offsets=expected, exit=0)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--test-binary',required=True)
    parser.add_argument('--jars',required=True)
    parser.add_argument('--driver',choices=('native','polling'),required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();args.output.mkdir(exist_ok=False)
    args.payload_bytes=2048
    inventory=[]
    scenarios=[(f'roll-{stage}',f'roll:{stage}') for stage in (0,1)]
    for codec in ('none','lz4'):
        for name,fault in scenarios:
            local=SimpleNamespace(**vars(args));local.codec=codec;local.output=args.output / (codec+'-'+name)
            try:row=case(local,name,fault)
            except Exception as error:row=dict(name=name,codec=codec,exit=1,error=repr(error))
            inventory.append(row);(args.output/'inventory.json').write_text(json.dumps(inventory,indent=2)+'\n');print(args.driver,codec,name,row['exit'],row.get('error',''),flush=True)
    raise SystemExit(1 if any(row['exit'] for row in inventory) else 0)
if __name__=='__main__':main()
