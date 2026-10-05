import asyncio
import json
import signal
import sys
import tempfile
from pathlib import Path
import struct
import unittest

from kafka_trace_proxy import DecodeError, Proxy, api_versions, offset_commit_errors, read_frame, request_metadata


def packet(body):
    return struct.pack('>i', len(body)) + body


def request(key, version, correlation, body=b''):
    return struct.pack('>hhi', key, version, correlation) + struct.pack('>h', 6) + b'secret' + body


class DecoderTests(unittest.TestCase):
    def test_produce_no_response(self):
        info, expected = request_metadata(request(0, 3, 77, struct.pack('>hh', -1, 0)))
        self.assertFalse(expected)
        self.assertEqual(info['acks'], 0)
        self.assertNotIn('secret', json.dumps(info))
        flexible = request(0, 9, 78, b'\x00\x00\x00\x00')
        self.assertFalse(request_metadata(flexible)[1])

    def test_fetch_isolation_classic_and_flexible(self):
        body = struct.pack('>iiiib', -1, 500, 1, 1000000, 1)
        for version, header_tags in ((11, b''), (12, b'\x00')):
            info, expected = request_metadata(request(1, version, 9, header_tags + body))
            self.assertTrue(expected)
            self.assertEqual(info['isolation'], 'read_committed')
        invalid, _ = request_metadata(request(1, 11, 9, body[:-1] + b'\x02'))
        self.assertIn('body_metadata_error', invalid)

    def test_produce_batch_headers_without_topics_or_payload(self):
        # magic-2 fixed batch header with deliberately secret record bytes.
        tail = struct.pack('>ibihiqqqhii', 0, 2, 0, 3, 1, 100, 101, 12345, 2, 0, 2) + b'secretpayload'
        records = struct.pack('>qi', 0, len(tail)) + tail
        classic = (struct.pack('>hhii', -1, -1, 1000, 1) + struct.pack('>h', 11) + b'secrettopic'
                   + struct.pack('>iii', 1, 0, len(records)) + records)
        # All compact lengths here are single-byte unsigned varints.
        flexible = (b'\x00\x00' + struct.pack('>hi', -1, 1000) + b'\x02\x0csecrettopic\x02'
                    + struct.pack('>i', 0) + bytes([len(records) + 1]) + records + b'\x00\x00\x00')
        for version, body in ((7, classic), (8, classic), (9, flexible)):
            info, expected = request_metadata(request(0, version, 8, body))
            self.assertTrue(expected)
            self.assertNotIn('body_metadata_error', info)
            batch = info['record_batches'][0]
            self.assertEqual(batch['producer_id'], 12345)
            self.assertEqual(batch['producer_epoch'], 2)
            self.assertEqual(batch['record_count'], 2)
            self.assertEqual(batch['compression'], 'lz4')
            self.assertNotIn('secret', json.dumps(info))
        malformed, _ = request_metadata(request(0, 8, 8, classic[:-1]))
        self.assertIn('body_metadata_error', malformed)

    def test_offset_commit_response_errors_without_topic_names(self):
        partitions = struct.pack('>ihih', 0, 0, 1, 22)
        classic = (struct.pack('>iii', 20, 0, 1) + struct.pack('>h', 11)
                   + b'secrettopic' + struct.pack('>i', 2) + partitions)
        flexible = (struct.pack('>i', 20) + b'\x00' + struct.pack('>i', 0)
                    + b'\x02\x0csecrettopic\x03' + partitions[:6] + b'\x00'
                    + partitions[6:] + b'\x00\x00\x00')
        for version, frame in ((7, classic), (8, flexible)):
            result = offset_commit_errors(frame, version)
            self.assertEqual(result['aggregate_partition_error_codes'], [
                dict(error_code=0, partition_count=1), dict(error_code=22, partition_count=1)])
            self.assertNotIn('secret', json.dumps(result))
            with self.assertRaises(DecodeError):
                offset_commit_errors(frame[:-1], version)

    def test_api_versions_classic_and_flexible(self):
        item = struct.pack('>hhh', 0, 3, 9)
        classic = struct.pack('>ihi', 42, 0, 1) + item + struct.pack('>i', 0)
        flexible = struct.pack('>ih', 43, 0) + b'\x02' + item + b'\x00' + struct.pack('>i', 0) + b'\x00'
        for frame, version in ((classic, 1), (flexible, 3)):
            self.assertEqual(api_versions(frame, version)['api_ranges'],
                             [dict(api_key=0, min_version=3, max_version=9)])
            with self.assertRaises(DecodeError):
                api_versions(frame[:-1], version)
        v0 = struct.pack('>ihi', 44, 0, 1) + item
        self.assertEqual(api_versions(v0, 0)['error_code'], 0)


class ProxyTests(unittest.IsolatedAsyncioTestCase):
    async def test_fragmented_pipeline_no_ack_and_out_of_order_responses(self):
        received, events = [], []
        bodies = [request(0, 3, 1, struct.pack('>hh', -1, 0)),
                  request(3, 0, 2), request(3, 0, 3)]
        responses = [struct.pack('>i', 3) + b'first', struct.pack('>i', 2) + b'second',
                     struct.pack('>i', 999) + b'unmatched']
        async def upstream(reader, writer):
            try:
                for _ in bodies:
                    prefix, body = await read_frame(reader, 10000)
                    received.append(prefix + body)
                for body in responses:
                    raw = packet(body)
                    for part in (raw[:1], raw[1:5], raw[5:]):
                        writer.write(part)
                        await writer.drain()
                        await asyncio.sleep(0)
                await reader.read()  # verify half-close drains replies
            finally:
                writer.close()
                await writer.wait_closed()
        target = await asyncio.start_server(upstream, '127.0.0.1', 0)
        proxy = Proxy(('127.0.0.1', target.sockets[0].getsockname()[1]), events.append)
        listener = await asyncio.start_server(proxy.handle, '127.0.0.1', 0)
        try:
            reader, writer = await asyncio.open_connection('127.0.0.1', listener.sockets[0].getsockname()[1])
            wire = b''.join(map(packet, bodies))
            for part in (wire[:2], wire[2:9], wire[9:]):
                writer.write(part)
                await writer.drain()
            writer.write_eof()
            actual = await asyncio.wait_for(reader.read(), 3)
            self.assertEqual(actual, b''.join(map(packet, responses)))
            self.assertEqual(received, list(map(packet, bodies)))
            opened = next(e for e in events if e['event'] == 'connection_open')
            self.assertEqual(opened['peer_ip'], '127.0.0.1')
            records = [e for e in events if e['event'] == 'response']
            self.assertEqual([e['correlation_id'] for e in records], [3, 2, 999])
            self.assertEqual([e['matched'] for e in records], [True, True, False])
            self.assertEqual([e for e in events if e['event'] == 'request'][0]['expects_response'], False)
            self.assertNotIn('secret', json.dumps(events))
            writer.close()
            await writer.wait_closed()
        finally:
            listener.close()
            target.close()
            await listener.wait_closed()
            await target.wait_closed()
            await proxy.close()

    async def test_signal_shutdown_with_active_connection(self):
        ready = asyncio.Event()
        async def upstream(reader, writer):
            ready.set()
            try:
                await reader.read()
            finally:
                writer.close()
                await writer.wait_closed()
        target = await asyncio.start_server(upstream, '127.0.0.1', 0)
        # Select a free local port; the child must own its listening socket.
        probe = await asyncio.start_server(lambda r, w: w.close(), '127.0.0.1', 0)
        port = probe.sockets[0].getsockname()[1]
        probe.close()
        await probe.wait_closed()
        process = None
        writer = None
        try:
            with tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'trace.jsonl'
                process = await asyncio.create_subprocess_exec(
                    sys.executable, str(Path(__file__).with_name('kafka_trace_proxy.py')),
                    '--listen', f'127.0.0.1:{port}',
                    '--target', f'127.0.0.1:{target.sockets[0].getsockname()[1]}',
                    '--output', str(output), stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE)
                for _ in range(100):
                    if output.exists() and 'proxy_start' in output.read_text():
                        break
                    await asyncio.sleep(0.02)
                reader, writer = await asyncio.open_connection('127.0.0.1', port)
                await asyncio.wait_for(ready.wait(), 2)
                process.send_signal(signal.SIGTERM)
                await asyncio.wait_for(process.wait(), 8)
                self.assertEqual(process.returncode, 0, (await process.stderr.read()).decode())
                records = [json.loads(line) for line in output.read_text().splitlines()]
                self.assertEqual(records[-1]['event'], 'proxy_stop')
                self.assertTrue(any(r['event'] == 'connection_cancelled' for r in records))
                self.assertEqual(await asyncio.wait_for(reader.read(), 1), b'')
        finally:
            if process and process.returncode is None:
                process.kill()
                await process.wait()
            if writer:
                writer.close()
                await writer.wait_closed()
            target.close()
            await target.wait_closed()

    async def test_frame_limits_and_truncation(self):
        for data in (struct.pack('>i', 10001), b'\x00\x00', struct.pack('>i', 8) + b'abc'):
            reader = asyncio.StreamReader()
            reader.feed_data(data)
            reader.feed_eof()
            with self.assertRaises(DecodeError):
                await read_frame(reader, 10000)


if __name__ == '__main__':
    unittest.main()
