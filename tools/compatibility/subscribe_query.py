#!/usr/bin/env python3
"""Activate real query subscriptions; log protocol metadata, never payloads.

Requires websockets 15.x. This exercises application demand without changing
Kafka client settings. A connection_ack confirms connection initialization;
subscription_started means the subscribe frame was sent, not server acceptance.
"""

import argparse
import asyncio
import json
import signal
import time
from collections import Counter

from websockets.asyncio.client import connect


SUBSCRIPTIONS = {
    "profiles": "subscription { profileUpdates { tenantId } }",
    "events": "subscription { liveEvents { tenantId } }",
}


class ProtocolError(Exception):
    pass


class SubscriptionRejected(Exception):
    pass


def emit(event, **metadata):
    print(json.dumps({"event": event, "time_unix_ns": time.time_ns(), **metadata}),
          flush=True)


def decode(raw):
    message = json.loads(raw)
    if not isinstance(message, dict) or not isinstance(message.get("type"), str):
        raise ProtocolError()
    return message


async def receive(ws):
    message = decode(await ws.recv())
    if message["type"] == "ping":
        # No payload is needed for the protocol pong.
        await ws.send(json.dumps({"type": "pong"}))
    return message


async def session(url, counts):
    async with connect(url, subprotocols=["graphql-transport-ws"], proxy=None,
                       open_timeout=10, close_timeout=3, max_size=65536,
                       max_queue=16) as ws:
        if ws.subprotocol != "graphql-transport-ws":
            raise ProtocolError()
        await ws.send(json.dumps({"type": "connection_init"}))
        async with asyncio.timeout(10):
            while True:
                message = await receive(ws)
                if message["type"] == "connection_ack":
                    break
                if message["type"] not in {"ping", "pong"}:
                    raise ProtocolError()
        counts["connection_acks"] += 1
        emit("connection_ack", count=counts["connection_acks"])
        for subscription_id, query in SUBSCRIPTIONS.items():
            await ws.send(json.dumps({"id": subscription_id, "type": "subscribe",
                                      "payload": {"query": query}}))
            emit("subscription_started", subscription=subscription_id)
        next_report = asyncio.get_running_loop().time() + 10
        while True:
            try:
                message = await asyncio.wait_for(receive(ws), 10)
            except TimeoutError:
                message = None
            if message:
                kind = message["type"]
                if kind in {"next", "error", "complete"}:
                    subscription_id = message.get("id")
                    if subscription_id not in SUBSCRIPTIONS:
                        raise ProtocolError()
                    if kind == "next":
                        payload = message.get("payload")
                        if not isinstance(payload, dict):
                            raise ProtocolError()
                        if payload.get("errors"):
                            counts["graphql_errors"] += 1
                            emit("error", error_class="GraphQLExecutionError")
                        if payload.get("data") is not None:
                            counts[f"{subscription_id}_data_messages"] += 1
                    elif kind == "error":
                        counts["graphql_errors"] += 1
                        raise SubscriptionRejected()
                    else:
                        raise ProtocolError()
                elif kind not in {"ping", "pong"}:
                    raise ProtocolError()
            now = asyncio.get_running_loop().time()
            if now >= next_report:
                emit("data_message_counts", **dict(counts))
                next_report = now + 10


async def run(args):
    counts = Counter(connection_acks=0, profiles_data_messages=0,
                     events_data_messages=0, graphql_errors=0, connection_errors=0)
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, task.cancel)
    reason = "deadline"
    try:
        async with asyncio.timeout(args.seconds):
            while True:
                try:
                    await session(args.url, counts)
                except (OSError, ValueError, ProtocolError, SubscriptionRejected) as exc:
                    counts["connection_errors"] += 1
                    emit("error", error_class=type(exc).__name__)
                except Exception as exc:
                    # websockets exceptions have distinct classes; omit their
                    # text because close reasons can contain application data.
                    counts["connection_errors"] += 1
                    emit("error", error_class=type(exc).__name__)
                await asyncio.sleep(2)
    except TimeoutError:
        pass
    except asyncio.CancelledError:
        reason = "signal"
    finally:
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(sig)
        emit("subscription_stop", reason=reason, **dict(counts))


def positive_seconds(value):
    seconds = float(value)
    if not 0 < seconds < float("inf"):
        raise argparse.ArgumentTypeError("seconds must be finite and positive")
    return seconds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--seconds", type=positive_seconds, default=150)
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
