#!/usr/bin/env python3
"""Finite raw synthetic Kafka capture; limits abort as INCOMPLETE, never truncate."""
import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import signal
import struct
import time


class Incomplete(RuntimeError):
    pass


class Capture:
    def __init__(self, output, byte_limit=64*1024*1024, frame_limit=4096):
        self.output = Path(output)
        self.output.mkdir(exist_ok=False)
        self.byte_limit, self.frame_limit = byte_limit, frame_limit
        self.claimed, self.frames = 65536+4096, 0  # fixed control/terminal reserve
        self.failure = None
        self.no_reply_unknown = 0
        self.rows = (self.output/'frames.jsonl').open('wb')
        self.forwarding=(self.output/'forwarding.jsonl').open('wb')
        self.allowance={}
        self.control_remaining=65536

    def claim(self, size):
        # No await between global check and debit; all calls belong to one loop.
        cost = size + 4 + 2048
        if self.frames >= self.frame_limit or self.claimed + cost > self.byte_limit:
            raise Incomplete('global capture limit')
        self.claimed += cost
        self.frames += 1
        self.allowance[self.frames]=2048
        return self.frames

    def record(self, ordinal, packet, fields):
        name = f'{ordinal:05}.frame'
        row = dict(fields, monotonic_ns=time.monotonic_ns(), raw=name, sha256=hashlib.sha256(packet).hexdigest(), bytes=len(packet))
        encoded = json.dumps(row,sort_keys=True).encode()+b'\n'
        if len(encoded)>self.allowance[ordinal]:
            raise Incomplete('index allowance')
        self.allowance[ordinal]-=len(encoded)
        (self.output/name).write_bytes(packet)
        self.rows.write(encoded)
        self.rows.flush()

    def receipt(self,ordinal,**fields):
        encoded=json.dumps(dict(ordinal=ordinal,monotonic_ns=time.monotonic_ns(),**fields),sort_keys=True).encode()+b'\n'
        remaining=self.control_remaining if ordinal is None else self.allowance[ordinal]
        if len(encoded)>remaining:raise Incomplete('forwarding receipt allowance')
        if ordinal is None:self.control_remaining-=len(encoded)
        else:self.allowance[ordinal]-=len(encoded)
        self.forwarding.write(encoded);self.forwarding.flush()

    def finish(self, status):
        self.rows.close()
        self.forwarding.close()
        result=dict(status=status, failure=self.failure, claimed_bytes=self.claimed,
                    frames=self.frames, no_reply_unknown=self.no_reply_unknown, limits=dict(bytes=self.byte_limit,frames=self.frame_limit,connections=getattr(self,'connection_limits',None)))
        (self.output/'result.json').write_text(json.dumps(result,indent=2)+'\n')


class WholeBoundaryLoss(ConnectionError):
    pass


async def read_frame(reader, capture, maximum):
    async def exact(n,boundary):
        value=bytearray()
        while len(value)<n:
            try:part=await reader.read(n-len(value))
            except ConnectionResetError as error:
                if boundary and not value:raise WholeBoundaryLoss('RST at whole-frame boundary') from error
                raise Incomplete('RST after partial frame') from error
            if not part:
                if boundary and not value:return None
                raise Incomplete('EOF after partial frame')
            value.extend(part)
        return bytes(value)
    prefix=await exact(4,True)
    if prefix is None:return None
    size=struct.unpack('>i',prefix)[0]
    if not 4<=size<=maximum:raise Incomplete('frame size')
    ordinal=capture.claim(size)
    body=await exact(size,False)
    return ordinal,prefix+body


class Proxy:
    def __init__(self, target, capture, max_frame=2*1024*1024, connections=32, pending=32, connection_lifetime=4096):
        self.target,self.capture=target,capture
        self.max_frame,self.connections,self.pending=max_frame,connections,pending
        self.connection_lifetime=connection_lifetime
        self.capture.connection_limits=dict(active=connections,lifetime=connection_lifetime)
        self.tasks=set()
        self.finishing=set()
        self.serial=0
        self.stop=asyncio.Event()
        self.failed=False

    def fail(self, error):
        self.failed=True
        self.capture.failure=type(error).__name__+':'+str(error)[:120]
        self.stop.set()

    def accept(self, reader, writer):
        # Synchronous accept guard: rejected peers never allocate a handler task.
        if len(self.tasks)>=self.connections or self.serial>=self.connection_lifetime:
            writer.transport.abort()
            self.fail(Incomplete('active connection limit' if len(self.tasks)>=self.connections else 'lifetime connection limit'))
            return
        self.serial+=1
        task=asyncio.create_task(self.handle(reader,writer,self.serial))
        self.tasks.add(task)

    async def handle(self, reader, writer, connection):
        task=asyncio.current_task()
        upstream=None
        pumps=[]
        try:
            response_reader,upstream=await asyncio.wait_for(asyncio.open_connection(*self.target,limit=65536),5)
            upstream.transport.set_write_buffer_limits(high=65536,low=16384)
            writer.transport.set_write_buffer_limits(high=65536,low=16384)
            outstanding={}

            async def next_frame(source,direction):
                try:return await read_frame(source,self.capture,self.max_frame)
                except WholeBoundaryLoss:
                    self.capture.receipt(None,connection=connection,direction=direction,stage='read',boundary='whole-frame',outcome='peer-loss UNKNOWN')
                    return None

            async def forward(destination,ordinal,packet,direction):
                self.capture.receipt(ordinal,connection=connection,direction=direction,stage='captured',boundary='whole-frame',outcome='not yet forwarded')
                try:
                    destination.write(packet)
                    self.capture.receipt(ordinal,connection=connection,direction=direction,stage='write_returned',boundary='whole-frame',outcome='transport accepted; peer receipt unknown')
                    await destination.drain()
                except OSError as error:
                    self.capture.receipt(ordinal,connection=connection,direction=direction,stage='write_or_drain_error',boundary='uncertain-forward',outcome=type(error).__name__)
                    raise Incomplete('uncertain frame forwarding') from error
                self.capture.receipt(ordinal,connection=connection,direction=direction,stage='drain_returned',boundary='whole-frame',outcome='drained; no durability claim')

            async def requests():
                while (item:=await next_frame(reader,'request')) is not None:
                    ordinal,packet=item
                    if len(packet)<12:
                        raise Incomplete('request header')
                    key,version,correlation=struct.unpack('>hhi',packet[4:12])
                    if correlation in outstanding:
                        raise Incomplete('duplicate correlation')
                    if len(outstanding)>=self.pending:
                        raise Incomplete('pending limit')
                    # Target transactional flows require replies (Produce acks=all).
                    # Acks0 is not silently miscorrelated: any such frame makes this
                    # declared capture profile incomplete during offline audit.
                    outstanding[correlation]=(key,version)
                    self.capture.record(ordinal,packet,dict(connection=connection,direction='request',
                        correlation=correlation,api_key=key,api_version=version))
                    await forward(upstream,ordinal,packet,'request')
                if upstream.can_write_eof():
                    try:
                        upstream.write_eof();await upstream.drain()
                    except (ConnectionResetError,BrokenPipeError):
                        self.capture.receipt(None,connection=connection,direction='request',stage='half_close',boundary='whole-frame',outcome='peer-loss UNKNOWN')

            async def responses():
                while (item:=await next_frame(response_reader,'response')) is not None:
                    ordinal,packet=item
                    correlation=struct.unpack('>i',packet[4:8])[0]
                    if correlation not in outstanding:
                        raise Incomplete('unmatched response')
                    key,version=outstanding.pop(correlation)
                    self.capture.record(ordinal,packet,dict(connection=connection,direction='response',
                        correlation=correlation,api_key=key,api_version=version))
                    await forward(writer,ordinal,packet,'response')
                # Whole-frame EOF may be a deliberate lost response/worker kill.
                # Retained request rows stay UNKNOWN in offline correlation;
                # never infer success or stop independent recovery connections.
                self.capture.no_reply_unknown += len(outstanding)

            pumps=[asyncio.create_task(requests()),asyncio.create_task(responses())]
            # Request half-close does NOT cancel responses. Response EOF/error
            # terminates the connection; failed requests abort immediately.
            done,_=await asyncio.wait(pumps,return_when=asyncio.FIRST_COMPLETED)
            for p in done:
                p.result()
            if pumps[0] in done and not pumps[1].done():
                await pumps[1]
        except asyncio.CancelledError:
            raise
        except (Incomplete,OSError,asyncio.TimeoutError) as e:
            self.fail(e)
        finally:
            self.finishing.add(task)
            for p in pumps:
                p.cancel()
            await asyncio.gather(*pumps,return_exceptions=True)
            for stream in (upstream,writer):
                if stream:
                    stream.close()
            for stream in (upstream,writer):
                if stream:
                    try:
                        await asyncio.wait_for(stream.wait_closed(),2)
                    except (OSError,asyncio.TimeoutError):
                        stream.transport.abort()
            self.tasks.discard(task)
            self.finishing.discard(task)

    async def close(self):
        tasks=list(self.tasks)
        for t in tasks:
            # A failed handler already owns finite cleanup. Do not inject a
            # second cancellation into its finally and strand its streams.
            if t not in self.finishing:
                t.cancel()
        if tasks:
            await asyncio.wait_for(asyncio.gather(*tasks,return_exceptions=True),5)
        if self.tasks:
            raise Incomplete('unjoined connection tasks')


class Fields:
    def __init__(self,data,flexible):
        self.data,self.pos,self.flexible=data,0,flexible
    def take(self,n):
        if n<0 or n>len(self.data)-self.pos:raise Incomplete('decode bounds')
        v=self.data[self.pos:self.pos+n];self.pos+=n;return v
    def number(self,fmt):return struct.unpack(fmt,self.take(struct.calcsize(fmt)))[0]
    def varint(self):
        value=0
        for shift in range(0,35,7):
            b=self.number('>B')
            if shift==28 and b>15:raise Incomplete('varint')
            value|=(b&127)<<shift
            if b<128:return value
        raise Incomplete('varint')
    def string(self):
        n=self.varint()-1 if self.flexible else self.number('>h')
        if n==-1:return None
        return self.take(n).decode('utf-8',errors='strict')
    def count(self):
        n=self.varint()-1 if self.flexible else self.number('>i')
        if n<0 or n>len(self.data)-self.pos:raise Incomplete('array count')
        return n
    def tags(self):
        if not self.flexible:return
        previous=-1
        for _ in range(self.varint()):
            tag=self.varint()
            if tag<=previous:raise Incomplete('tag order')
            previous=tag;self.take(self.varint())


def transaction_fields(packet,row):
    # Kafka3.4.0 primary request/response schemas; no production broker decoder.
    key,version=row['api_key'],row['api_version']
    bounds={10:4,22:4,24:3,26:3,32:4}
    if key==0 and row['direction']=='request':
        if not 3<=version<=9:raise Incomplete('unqualified Produce schema')
        d=Fields(packet[12:],version>=9)
        client_length=d.number('>h')
        if client_length < -1:raise Incomplete('Produce client ID')
        if client_length>=0:d.take(client_length)
        d.tags()
        transactional_id=d.string()
        from kafka_trace_proxy import request_metadata
        metadata,_=request_metadata(packet[4:])
        return dict(transactional_id=transactional_id,acks=metadata['acks'],
            batches=metadata.get('record_batches'),scope='request metadata; raw payload retained, CRC not qualified here')
    if key not in bounds:return dict(scope='raw frame retained; separate API decoder required')
    if not 0<=version<=bounds[key]:raise Incomplete('unqualified schema version')
    flexible=version>={10:3,22:2,24:3,26:3,32:4}[key]
    d=Fields(packet[4:],flexible);result={}
    request=row['direction']=='request'
    if request:
        d.take(8)
        # Request header client ID remains classic nullable, even header2.
        client_length=d.number('>h')
        if client_length < -1:raise Incomplete('client ID')
        if client_length>=0:d.take(client_length)
        d.tags()
    else:
        d.take(4);d.tags()
    if key==10:
        if request:
            if version<4:result['keys']=[d.string()]
            result['key_type']=d.number('>b') if version>=1 else 0
            if version>=4:result['keys']=[d.string() for _ in range(d.count())]
        else:
            if version>=1:result['throttle_ms']=d.number('>i')
            if version<4:
                result['error']=d.number('>h')
                if version>=1:result['error_message']=d.string()
                result.update(node=d.number('>i'),host=d.string(),port=d.number('>i'))
            else:
                rows=[]
                for _ in range(d.count()):
                    rows.append(dict(key=d.string(),node=d.number('>i'),host=d.string(),port=d.number('>i'),error=d.number('>h'),error_message=d.string()));d.tags()
                result['coordinators']=rows
    elif key==22:
        if request:
            result.update(transactional_id=d.string(),timeout_ms=d.number('>i'))
            if version>=3:result.update(producer_id=d.number('>q'),epoch=d.number('>h'))
        else:result.update(throttle_ms=d.number('>i'),error=d.number('>h'),producer_id=d.number('>q'),epoch=d.number('>h'))
    elif key==26:
        if request:result.update(transactional_id=d.string(),producer_id=d.number('>q'),epoch=d.number('>h'),commit=d.number('>b'))
        else:result.update(throttle_ms=d.number('>i'),error=d.number('>h'))
    elif key==24:
        if request:result.update(transactional_id=d.string(),producer_id=d.number('>q'),epoch=d.number('>h'))
        else:result['throttle_ms']=d.number('>i')
        topics=[]
        for _ in range(d.count()):
            topic=dict(name=d.string(),partitions=[])
            for _ in range(d.count()):
                part=dict(index=d.number('>i'))
                if not request:part['error']=d.number('>h');d.tags()
                topic['partitions'].append(part)
            d.tags();topics.append(topic)
        result['topics']=topics
    elif key==32:
        if request:
            resources=[]
            for _ in range(d.count()):
                resource=dict(type=d.number('>b'),name=d.string())
                n=d.varint()-1 if flexible else d.number('>i')
                if n < -1 or n>len(d.data)-d.pos:raise Incomplete('config selection')
                resource['config_names']=None if n==-1 else [d.string() for _ in range(n)]
                d.tags();resources.append(resource)
            result['resources']=resources
            if version>=1:result['include_synonyms']=d.number('>b')
            if version>=3:result['include_documentation']=d.number('>b')
        else:
            result['throttle_ms']=d.number('>i');resources=[]
            for _ in range(d.count()):
                resource=dict(error=d.number('>h'),error_message=d.string(),type=d.number('>b'),name=d.string(),configs=[])
                for _ in range(d.count()):
                    config=dict(name=d.string(),value=d.string(),read_only=d.number('>b'),source_or_default=d.number('>b'),sensitive=d.number('>b'))
                    if version>=1:
                        config['synonyms']=[]
                        for _ in range(d.count()):
                            config['synonyms'].append(dict(name=d.string(),value=d.string(),source=d.number('>b')));d.tags()
                    if version>=3:config.update(type=d.number('>b'),documentation=d.string())
                    d.tags();resource['configs'].append(config)
                d.tags();resources.append(resource)
            result['resources']=resources
    d.tags()
    if d.pos!=len(d.data):raise Incomplete('trailing transaction/config bytes')
    return result


def audit(folder):
    folder=Path(folder)
    rows=[json.loads(line) for line in (folder/'frames.jsonl').read_text().splitlines()]
    if len(rows)>4096:raise Incomplete('audit frame bound')
    pending={};decoded=[]
    for row in rows:
        packet=(folder/row['raw']).read_bytes()
        if len(packet)>2*1024*1024+4 or hashlib.sha256(packet).hexdigest()!=row['sha256']:raise Incomplete('raw pin')
        if struct.unpack('>i',packet[:4])[0]!=len(packet)-4:raise Incomplete('raw framing')
        if row['direction']=='request':
            if struct.unpack('>hhi',packet[4:12])!=(row['api_key'],row['api_version'],row['correlation']):raise Incomplete('request index binding')
        elif struct.unpack('>i',packet[4:8])[0]!=row['correlation']:raise Incomplete('reply index binding')
        pair=(row['connection'],row['correlation'])
        if row['direction']=='request':
            if pair in pending:raise Incomplete('duplicate audit correlation')
            pending[pair]=row
        else:
            if pair not in pending:raise Incomplete('unmatched audit reply')
            req=pending.pop(pair)
            if (req['api_key'],req['api_version'])!=(row['api_key'],row['api_version']):raise Incomplete('audit schema binding')
        decoded.append(dict(row,fields=transaction_fields(packet,row)))
    forwarding=[json.loads(line) for line in (folder/'forwarding.jsonl').read_text().splitlines()]
    if len(forwarding)>4096*3+384:raise Incomplete('forwarding count bound')
    return dict(status='DECODED_REQUIRES_SEMANTIC_REVIEW',frames=decoded,forwarding_receipts=forwarding,
        no_reply_unknown=list(pending.values()),scope='No missing response is inferred successful; readback/phase ledger required')


async def serve(args):
    capture=Capture(args.output)
    proxy=Proxy((args.target_host,args.target_port),capture)
    loop=asyncio.get_running_loop()
    # Signal is an explicit supervisor stop, not a claim all protocol work passed.
    for sig in (signal.SIGTERM,signal.SIGINT):
        loop.add_signal_handler(sig,proxy.stop.set)
    status='INCOMPLETE'
    try:
        server=await asyncio.start_server(proxy.accept,'0.0.0.0',args.port,limit=65536,backlog=32)
        async with server:
            await asyncio.wait_for(proxy.stop.wait(),args.seconds)
        await proxy.close()
        if proxy.failed:
            raise Incomplete(capture.failure)
        status='CAPTURED_REQUIRES_AUDIT'
    finally:
        await proxy.close()
        capture.finish(status)
    return 0


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--target-host',required=True)
    p.add_argument('--target-port',type=int,default=9093)
    p.add_argument('--port',type=int,default=9092)
    p.add_argument('--seconds',type=int,choices=range(1,901),default=840)
    raise SystemExit(asyncio.run(serve(p.parse_args())))
