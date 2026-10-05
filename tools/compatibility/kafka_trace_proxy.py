#!/usr/bin/env python3
"""Bounded plaintext Kafka diagnostic proxy. Never writes payloads or client IDs.

Metadata/advertised addresses are NOT rewritten: point broker advertised endpoints
at this proxy to capture subsequent client connections. TLS and SASL opaque frames
are unsupported. This harness is not evidence of broker compatibility.
"""
import argparse
import asyncio
import hashlib
import json
import signal
import struct
import time


class DecodeError(ValueError):
    pass


class Decoder:
    def __init__(self, data):
        self.data, self.pos = data, 0

    def take(self, n):
        if n < 0 or n > len(self.data) - self.pos:
            raise DecodeError("truncated field")
        value = self.data[self.pos:self.pos + n]
        self.pos += n
        return value

    def number(self, fmt):
        return struct.unpack(fmt, self.take(struct.calcsize(fmt)))[0]

    def uvarint(self):
        value = 0
        for shift in range(0, 35, 7):
            b = self.number('>B')
            if shift == 28 and b > 15:
                raise DecodeError("invalid unsigned varint")
            value |= (b & 127) << shift
            if b < 128:
                return value
        raise DecodeError("invalid unsigned varint")

    def tags(self):
        count = self.uvarint()
        if count > len(self.data) - self.pos:
            raise DecodeError("invalid tag count")
        previous = -1
        for _ in range(count):
            tag = self.uvarint()
            if tag <= previous:
                raise DecodeError("unordered tags")
            previous = tag
            self.take(self.uvarint())


def request_metadata(frame):
    d = Decoder(frame)
    key, version, correlation = d.number('>h'), d.number('>h'), d.number('>i')
    size = d.number('>h')
    if size < -1:
        raise DecodeError("invalid client ID length")
    client_id = d.take(size) if size >= 0 else None
    info = dict(api_key=key, api_version=version, correlation_id=correlation,
                frame_length=len(frame))
    if client_id is not None:
        info['client_id_sha256'] = hashlib.sha256(client_id).hexdigest()
    expects_response = True
    if key == 0:
        if version < 0 or version > 13:
            raise DecodeError("unsupported Produce version for ACK inspection")
        if version >= 9:
            d.tags()  # flexible request header; client_id remains classic nullable string
        if version >= 3:
            if version >= 9:
                size = d.uvarint()
                if size:
                    d.take(size - 1)
            else:
                size = d.number('>h')
                if size < -1:
                    raise DecodeError("invalid transactional ID length")
                if size >= 0:
                    d.take(size)
        acks = d.number('>h')
        if acks not in (-1, 0, 1):
            raise DecodeError("invalid Produce ACK mode")
        info['acks'] = acks
        expects_response = acks != 0
    try:
        if key == 1 and 4 <= version <= 14:
            if version >= 12:
                d.tags()
            d.take(16)  # replica_id, max_wait_ms, min_bytes, max_bytes
            isolation = d.number('>b')
            if isolation not in (0, 1):
                raise DecodeError('invalid Fetch isolation level')
            info['isolation_level'] = isolation
            info['isolation'] = 'read_committed' if isolation else 'read_uncommitted'
        elif key == 0 and version in (7, 8, 9):
            d.take(4)  # timeout_ms; ACK inspection above consumed acks
            info['record_batches'] = produce_batches(d, version >= 9)
    except DecodeError as exc:
        # Optional metadata inspection never changes the forwarding contract.
        info['body_metadata_error'] = str(exc)
    return info, expects_response


def produce_batches(d, flexible):
    def count(minimum):
        value = d.uvarint() - 1 if flexible else d.number('>i')
        if value < 0 or value > (len(d.data) - d.pos) // minimum:
            raise DecodeError('invalid Produce array count')
        return value
    batches = []
    for _ in range(count(2)):
        size = d.uvarint() - 1 if flexible else d.number('>h')
        if size < 0:
            raise DecodeError('null Produce topic name')
        d.take(size)  # Never store or log topic names.
        for _ in range(count(5)):
            partition = d.number('>i')
            size = d.uvarint() - 1 if flexible else d.number('>i')
            if size < -1:
                raise DecodeError('invalid Produce records length')
            records = Decoder(d.take(size) if size >= 0 else b'')
            while records.pos < len(records.data):
                if len(batches) >= 1024:
                    raise DecodeError('record batch metadata limit exceeded')
                records.take(8)  # original base offset
                length = records.number('>i')
                if length < 49:
                    raise DecodeError('invalid record batch length')
                batch = Decoder(records.take(length))
                batch.take(4)  # partition leader epoch
                if batch.number('>b') != 2:
                    raise DecodeError('unsupported record batch magic')
                batch.take(4)  # CRC; this harness does not validate payloads
                attributes = batch.number('>h')
                batch.take(20)  # last offset delta and two timestamps
                producer_id = batch.number('>q')
                producer_epoch = batch.number('>h')
                batch.take(4)  # base sequence
                record_count = batch.number('>i')
                if record_count < 0:
                    raise DecodeError('invalid record count')
                codec = attributes & 7
                batches.append(dict(partition_id=partition, record_count=record_count,
                                    compression_codec=codec,
                                    compression={0: 'none', 1: 'gzip', 2: 'snappy', 3: 'lz4', 4: 'zstd'}.get(codec, 'unknown'),
                                    producer_id=producer_id, producer_epoch=producer_epoch,
                                    transactional=bool(attributes & 16)))
            if flexible:
                d.tags()
        if flexible:
            d.tags()
    if flexible:
        d.tags()
    if d.pos != len(d.data):
        raise DecodeError('trailing Produce bytes')
    return batches


def api_versions(frame, version):
    # ApiVersions always uses response header v0, including flexible body v3+.
    if version not in (0, 1, 2, 3, 4):
        raise DecodeError("unsupported ApiVersions response version")
    d = Decoder(frame)
    d.number('>i')
    error = d.number('>h')
    count = d.uvarint() - 1 if version >= 3 else d.number('>i')
    if count < 0 or count > (len(frame) - d.pos) // 6:
        raise DecodeError("invalid API range count")
    ranges = []
    for _ in range(count):
        key, low, high = d.number('>h'), d.number('>h'), d.number('>h')
        if low < 0 or high < low:
            raise DecodeError("invalid API version range")
        ranges.append(dict(api_key=key, min_version=low, max_version=high))
        if version >= 3:
            d.tags()
    throttle = d.number('>i') if version >= 1 else None
    if version >= 3:
        d.tags()
    if d.pos != len(frame):
        raise DecodeError("trailing ApiVersions bytes")
    result = dict(error_code=error, api_ranges=ranges)
    if throttle is not None:
        result['throttle_time_ms'] = throttle
    return result


def offset_commit_errors(frame, version):
    if version not in (7, 8):
        raise DecodeError('unsupported OffsetCommit response version')
    flexible = version == 8
    d = Decoder(frame)
    d.number('>i')
    if flexible:
        d.tags()  # response header v1
    throttle = d.number('>i')
    def count(minimum):
        value = d.uvarint() - 1 if flexible else d.number('>i')
        if value < 0 or value > (len(d.data) - d.pos) // minimum:
            raise DecodeError('invalid OffsetCommit array count')
        return value
    errors = {}
    partitions = 0
    for _ in range(count(2)):
        size = d.uvarint() - 1 if flexible else d.number('>h')
        if size < 0:
            raise DecodeError('null OffsetCommit topic name')
        d.take(size)
        for _ in range(count(6)):
            partitions += 1
            if partitions > 65536:
                raise DecodeError('OffsetCommit metadata limit exceeded')
            d.number('>i')  # partition index; intentionally not logged
            error = d.number('>h')
            errors[error] = errors.get(error, 0) + 1
            if flexible:
                d.tags()
        if flexible:
            d.tags()
    if flexible:
        d.tags()
    if d.pos != len(d.data):
        raise DecodeError('trailing OffsetCommit bytes')
    return dict(throttle_time_ms=throttle, aggregate_partition_error_codes=[
        dict(error_code=code, partition_count=count) for code, count in sorted(errors.items())])


async def read_frame(reader, limit):
    try:
        prefix = await reader.readexactly(4)
    except asyncio.IncompleteReadError as exc:
        if not exc.partial:
            return None
        raise DecodeError("truncated frame prefix") from None
    size = struct.unpack('>i', prefix)[0]
    if size < 4 or size > limit:
        raise DecodeError("frame length outside configured limit")
    try:
        return prefix, await reader.readexactly(size)
    except asyncio.IncompleteReadError:
        raise DecodeError("truncated frame body") from None


class Proxy:
    def __init__(self, target, emit, max_frame=100 * 1024 * 1024,
                 max_connections=32, max_pending=1024):
        self.target, self.emit = target, emit
        self.max_frame, self.max_connections, self.max_pending = max_frame, max_connections, max_pending
        self.tasks, self.next_id = set(), 0

    async def handle(self, reader, writer):
        if len(self.tasks) >= self.max_connections:
            self.emit(dict(event='connection_rejected', reason='connection_limit'))
            await close_streams([writer])
            return
        task = asyncio.current_task()
        self.tasks.add(task)
        self.next_id += 1
        connection = self.next_id
        pending = {}
        upstream = None
        def log(event, **fields):
            self.emit(dict(event=event, connection_id=connection, **fields))
        async def requests(destination):
            while (packet := await read_frame(reader, self.max_frame)) is not None:
                prefix, frame = packet
                info, expected = request_metadata(frame)
                cid = info['correlation_id']
                if cid in pending:
                    raise DecodeError('duplicate outstanding correlation ID')
                if expected:
                    if len(pending) >= self.max_pending:
                        raise DecodeError('outstanding request limit exceeded')
                    pending[cid] = info
                log('request', expects_response=expected, **info)
                destination.write(prefix)
                destination.write(frame)
                await destination.drain()
            # Preserve TCP half-close: allow outstanding replies to drain.
            if destination.can_write_eof():
                destination.write_eof()
                await destination.drain()
            await asyncio.Future()  # response EOF/error or shutdown cancels us
        async def responses(source):
            while (packet := await read_frame(source, self.max_frame)) is not None:
                prefix, frame = packet
                cid = struct.unpack('>i', frame[:4])[0]
                info = pending.pop(cid, None)
                fields = dict(correlation_id=cid, frame_length=len(frame), matched=info is not None)
                if info:
                    fields.update(api_key=info['api_key'], api_version=info['api_version'])
                    if info['api_key'] == 18:
                        try:
                            fields['api_versions'] = api_versions(frame, info['api_version'])
                        except DecodeError as exc:
                            fields['decode_error'] = str(exc)
                    elif info['api_key'] == 8 and info['api_version'] in (7, 8):
                        try:
                            fields['offset_commit'] = offset_commit_errors(frame, info['api_version'])
                        except DecodeError as exc:
                            fields['decode_error'] = str(exc)
                log('response', **fields)
                writer.write(prefix)
                writer.write(frame)
                await writer.drain()
        pumps = []
        try:
            source, upstream = await asyncio.open_connection(*self.target, limit=65536)
            peer = writer.get_extra_info('peername')
            log('connection_open', peer_ip=peer[0] if peer else None, peer_port=peer[1] if peer else None)
            pumps = [asyncio.create_task(requests(upstream)), asyncio.create_task(responses(source))]
            done, _ = await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
            for completed in done:
                completed.result()
        except asyncio.CancelledError:
            log('connection_cancelled')
            raise
        except (DecodeError, OSError) as exc:
            # Exception classes/canned decoder messages only; never exception payloads.
            log('connection_error', error=str(exc) if isinstance(exc, DecodeError) else type(exc).__name__)
        finally:
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)
            log('connection_close', outstanding_requests=len(pending))
            try:
                await close_streams(s for s in (upstream, writer) if s)
            finally:
                self.tasks.discard(task)

    async def close(self):
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        try:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 3)
        except asyncio.TimeoutError:
            self.emit(dict(event='shutdown_timeout', reason='connection_cleanup'))


async def close_streams(streams):
    streams = list(streams)
    for stream in streams:
        stream.close()
    try:
        await asyncio.wait_for(
            asyncio.gather(*(s.wait_closed() for s in streams), return_exceptions=True), 2)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        for stream in streams:
            stream.transport.abort()
        if asyncio.current_task().cancelling():
            raise


def address(value):
    host, separator, port = value.rpartition(':')
    if not separator or not host:
        raise argparse.ArgumentTypeError('expected host:port')
    try:
        port = int(port)
        if not 1 <= port <= 65535:
            raise ValueError()
    except ValueError:
        raise argparse.ArgumentTypeError('invalid port') from None
    return host.strip('[]'), port


def positive(value):
    value = int(value)
    if value <= 0:
        raise argparse.ArgumentTypeError('must be positive')
    return value


async def run(args):
    with open(args.output, 'a', encoding='utf-8', buffering=1) as output:
        def emit(record):
            record['time_unix_ns'] = time.time_ns()
            output.write(json.dumps(record, separators=(',', ':')) + '\n')
        proxy = Proxy(args.target, emit, args.max_frame_bytes, args.max_connections, args.max_pending)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        server = await asyncio.start_server(proxy.handle, *args.listen, limit=65536)
        emit(dict(event='proxy_start', max_frame_bytes=args.max_frame_bytes,
                  max_connections=args.max_connections, max_pending=args.max_pending))
        try:
            await stop.wait()
        finally:
            server.close()
            # Python 3.13+ wait_closed waits for active transports: close them first.
            await proxy.close()
            try:
                await asyncio.wait_for(server.wait_closed(), 3)
            except asyncio.TimeoutError:
                emit(dict(event='shutdown_timeout', reason='listener_cleanup'))
            emit(dict(event='proxy_stop'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--listen', type=address, default=('0.0.0.0', 9092))
    parser.add_argument('--target', type=address, required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--max-frame-bytes', type=positive, default=100 * 1024 * 1024)
    parser.add_argument('--max-connections', type=positive, default=32)
    parser.add_argument('--max-pending', type=positive, default=1024)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
