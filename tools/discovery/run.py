#!/usr/bin/env python3
"""Run real pinned discovery clients against the production executable.

Pass --broker (already built), --librdkafka-client (already linked), and --java-jar.
Builds remain foreground operations outside this harness. Every spawned broker
is owned here, receives SIGTERM, and is physically waited before cleanup.
"""
import argparse
import os
from pathlib import Path
import selectors
import signal
import socket
import subprocess
import tempfile
import time


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", required=True)
    parser.add_argument("--librdkafka-client", required=True)
    parser.add_argument("--java-jar", required=True)
    parser.add_argument("--slf4j-jar", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="kascada-kas55-") as temporary:
        root = Path(temporary) / "data"
        root.mkdir()
        first, second = free_port(), free_port()
        while first == second:
            second = free_port()
        definition = Path(temporary) / "definition.txt"
        definition.write_text(f"""mode format
root {root}
identity 0000000000000000000000000000000b 00000000000000000000000000000016 00000000000000000000000000000021 9
internal 0000000000000000000000000000002c
topic discovery-coordinators 0000000000000000000000000000002c 01010101010101010101010101010101 2 100 1048576 16777216 3600000
topic discovery-events 00000000000000000000000000000037 02020202020202020202020202020202 2 100 1048576 16777216 3600000
listener internal 127.0.0.1:{first} 127.0.0.1 {first}
listener outside 127.0.0.1:{second} localhost {second}
""")
        for restart in (False, True):
            if restart:
                definition.write_text(definition.read_text().replace("mode format", "mode existing"))
            broker = subprocess.Popen([args.broker, "serve", str(definition), "polling", "2"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                selector = selectors.DefaultSelector()
                selector.register(broker.stdout, selectors.EVENT_READ)
                deadline = time.monotonic() + 30
                ready = False
                while time.monotonic() < deadline:
                    if selector.select(timeout=0.1):
                        line = os.read(broker.stdout.fileno(), 65536).decode()
                        print(line.rstrip(), flush=True)
                        if "Kafka discovery ready" in line:
                            ready = True
                            break
                    if broker.poll() is not None:
                        raise RuntimeError(broker.stderr.read())
                selector.close()
                if not ready:
                    raise RuntimeError("broker readiness timed out")
                for port, host in [(first, "127.0.0.1"), (second, "localhost")]:
                    subprocess.run([args.librdkafka_client, f"127.0.0.1:{port}", str(port), host], check=True, timeout=20)
                    subprocess.run(["java", "-cp", os.pathsep.join([args.java_jar, args.slf4j_jar]), str(Path(__file__).with_name("Discovery.java")), f"127.0.0.1:{port}", str(port), host], check=True, timeout=25)
            finally:
                if broker.poll() is None:
                    broker.send_signal(signal.SIGTERM)
                try:
                    output, error = broker.communicate(timeout=30)
                except subprocess.TimeoutExpired:
                    broker.kill()
                    broker.communicate(timeout=5)
                    raise RuntimeError("broker shutdown timed out; owned process killed and waited")
                print(output, end="")
                if error:
                    print(error, end="")
                if broker.returncode != 0:
                    raise RuntimeError(f"broker exit {broker.returncode}")
    print("Pinned Java3.4/librdkafka2.12.1 discovery: both listeners, fresh + same-root restart passed")

if __name__ == "__main__":
    main()
