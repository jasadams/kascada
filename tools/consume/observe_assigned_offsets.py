#!/usr/bin/env python3
"""Bounded transparent test-only Kafka frame capture; stdin EOF stops and joins."""
import hashlib
import json
import os
import select
from pathlib import Path
import socket
import struct
import sys
import threading
import time

upstream, destination = int(sys.argv[1]), Path(sys.argv[2])
destination.mkdir(parents=True, exist_ok=False)
stop = threading.Event()
lock = threading.Lock()
events, sockets, workers = [], [], []
bytes_seen = 0
failure = []


def exact(stream, size):
    data = bytearray()
    while len(data) < size:
        chunk = stream.recv(size-len(data))
        if not chunk:
            if not data:
                return None
            raise EOFError('partial frame')
        data.extend(chunk)
    return bytes(data)


def forward(source, target, connection, direction):
    global bytes_seen
    try:
        while not stop.is_set():
            prefix = exact(source, 4)
            if prefix is None:
                break
            size, = struct.unpack('>i', prefix)
            assert 4 <= size <= 8*1024*1024, 'frame bound'
            body = exact(source, size)
            assert body is not None
            frame = prefix+body
            with lock:
                assert len(events) < 512 and bytes_seen+len(frame) <= 32*1024*1024, 'capture bound'
                index = len(events)
                name = f'{index:04}-{connection}-{direction}.bin'
                (destination/name).write_bytes(frame)
                event = dict(connection=connection, direction=direction, file=name,
                             sha256=hashlib.sha256(frame).hexdigest(), forwarded=False,
                             correlation=struct.unpack('>i', body[4:8] if direction == 'request' else body[:4])[0])
                events.append(event)
                bytes_seen += len(frame)
            target.sendall(frame)
            with lock:
                event['forwarded'] = True
    except (OSError, EOFError) as error:
        if not stop.is_set():
            with lock:
                events.append(dict(connection=connection, direction=direction, transport_end=repr(error)))
    except BaseException as error:
        with lock:
            failure.append(repr(error))
        stop.set()
    finally:
        try:
            target.shutdown(socket.SHUT_WR)
        except OSError:
            pass


listener = socket.socket()
listener.bind(('127.0.0.1', 0))
listener.listen(12)
listener.settimeout(.05)
print(listener.getsockname()[1], flush=True)
end = time.monotonic()+90
connections = 0
try:
    while not stop.is_set():
        if select.select([sys.stdin.buffer], [], [], 0)[0] and not os.read(0, 1):
            break
        assert time.monotonic() < end, 'finite observer workload lifetime'
        try:
            client, _ = listener.accept()
        except socket.timeout:
            continue
        assert connections < 12, 'connection/task bound'
        server = socket.create_connection(('127.0.0.1', upstream), timeout=10)
        for stream in (client, server):
            stream.settimeout(10)
            sockets.append(stream)
        connection = connections
        connections += 1
        for source, target, direction in [(client, server, 'request'), (server, client, 'response')]:
            worker = threading.Thread(target=forward, args=(source,target,connection,direction))
            workers.append(worker)
            worker.start()
finally:
    stop.set()
    listener.close()
    for stream in sockets:
        try:
            stream.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        stream.close()
    joined_deadline = time.monotonic()+11
    for worker in workers:
        worker.join(timeout=max(0, joined_deadline-time.monotonic()))
    if any(worker.is_alive() for worker in workers):
        failure.append('forwarding worker failed finite join')
    (destination/'capture.json').write_text(json.dumps(dict(events=events, failures=failure,
        connections=connections, bytes=bytes_seen, joined_workers=len(workers)), indent=2)+'\n')
if any(worker.is_alive() for worker in workers):
    os._exit(1)
assert not failure, failure
