#!/usr/bin/env python3
"""Bounded real TCP-stream tests; no broker or transaction support claim."""
import asyncio
import hashlib
import json
from pathlib import Path
import struct
import tempfile
import socket
import sys
from unittest.mock import patch
import unittest
from transaction_trace import Capture, Incomplete, Proxy, read_frame, transaction_fields
from transaction_contract import Owned, ProfileFailure, run_profiles, finalize, capture


def request(correlation=7):
    body=struct.pack('>hhi',26,3,correlation)+b'\xff\xff'+b'owned-test'
    return struct.pack('>i',len(body))+body


def response(correlation=7):
    body=struct.pack('>i',correlation)+b'\x00\x00'
    return struct.pack('>i',len(body))+body


class Streams(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.capture=Capture(Path(self.tmp.name)/'capture')
        self.proxy=None
        self.servers=[]
        self.peers=[]
        self.backend_tasks=set()

    async def asyncTearDown(self):
        if self.proxy:
            await self.proxy.close()
            self.assertFalse(self.proxy.tasks)
        for s in self.servers:
            s.close()
            await s.wait_closed()
        for writer in self.peers:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(),1)
            except (OSError,TimeoutError):
                writer.transport.abort()
        for t in self.backend_tasks:
            t.cancel()
        await asyncio.gather(*self.backend_tasks,return_exceptions=True)
        self.capture.finish('TEST_ONLY')
        self.tmp.cleanup()

    async def start(self, handler, **limits):
        def accept(r,w):
            async def run():
                try:
                    await handler(r,w)
                finally:
                    w.close()
            task=asyncio.create_task(run())
            self.backend_tasks.add(task)
        backend=await asyncio.start_server(accept,'127.0.0.1',0)
        self.servers.append(backend)
        self.proxy=Proxy(('127.0.0.1',backend.sockets[0].getsockname()[1]),self.capture,**limits)
        server=await asyncio.start_server(self.proxy.accept,'127.0.0.1',0,limit=65536)
        self.servers.append(server)
        r,w=await asyncio.open_connection('127.0.0.1',server.sockets[0].getsockname()[1])
        self.peers.append(w)
        return r,w,server.sockets[0].getsockname()[1]

    async def test_exact_forwarding_and_half_close_drains_reply(self):
        seen=[]
        async def backend(r,w):
            seen.append(await r.readexactly(len(request())))
            self.assertEqual(await r.read(),b'')
            w.write(response());await w.drain()
        r,w,_=await self.start(backend)
        w.write(request());await w.drain();w.write_eof()
        self.assertEqual(await asyncio.wait_for(r.readexactly(len(response())),2),response())
        self.assertEqual(await asyncio.wait_for(r.read(),2),b'')
        self.assertEqual(seen,[request()])
        rows=[json.loads(x) for x in (self.capture.output/'frames.jsonl').read_text().splitlines()]
        self.assertEqual([x['direction'] for x in rows],['request','response'])
        self.assertEqual(rows[0]['connection'],rows[1]['connection'])
        for row,packet in zip(rows,[request(),response()]):
            self.assertEqual((self.capture.output/row['raw']).read_bytes(),packet)
            self.assertEqual(row['sha256'],hashlib.sha256(packet).hexdigest())
        self.assertFalse(self.proxy.failed)
        receipts=[json.loads(line) for line in (self.capture.output/'forwarding.jsonl').read_text().splitlines()]
        self.assertEqual([r['stage'] for r in receipts],['captured','write_returned','drain_returned']*2)

    async def test_global_limit_refuses_before_forward(self):
        self.capture.byte_limit=self.capture.claimed+len(request())+2048-1
        seen=[]
        async def backend(r,w):
            seen.append(await r.read())
        r,w,_=await self.start(backend)
        w.write(request());await w.drain()
        await asyncio.wait_for(self.proxy.stop.wait(),2)
        self.assertTrue(self.proxy.failed)
        self.assertEqual(self.capture.frames,0)
        await self.proxy.close()
        await asyncio.sleep(0)
        self.assertTrue(all(x==b'' for x in seen))

    async def test_duplicate_correlation_refuses_without_forwarding_duplicate(self):
        seen=[]
        async def backend(r,w):
            seen.append(await r.readexactly(len(request())))
            seen.append(await r.read())
        r,w,_=await self.start(backend)
        w.write(request()+request());await w.drain()
        await asyncio.wait_for(self.proxy.stop.wait(),2)
        await self.proxy.close();await asyncio.sleep(0)
        self.assertIn('duplicate correlation',self.capture.failure)
        self.assertEqual(seen[0],request())
        self.assertTrue(all(x==b'' for x in seen[1:]))

    async def test_upstream_lost_reply_retains_unknown_without_stopping_recovery(self):
        async def backend(r,w):
            await r.readexactly(len(request()))
        r,w,_=await self.start(backend)
        w.write(request());await w.drain()
        self.assertEqual(await asyncio.wait_for(r.read(),2),b'')
        self.assertEqual(self.capture.no_reply_unknown,1)
        self.assertFalse(self.proxy.failed)
        self.assertFalse(self.proxy.stop.is_set())

    async def test_frame_and_pending_limits(self):
        async def backend(r,w):
            await r.read()
        r,w,_=await self.start(backend,pending=1)
        w.write(request(1)+request(2));await w.drain()
        await asyncio.wait_for(self.proxy.stop.wait(),2)
        self.assertIn('pending limit',self.capture.failure)

    async def test_connection_limit_allocates_no_extra_handler(self):
        async def backend(r,w):
            await r.read()
        r,w,port=await self.start(backend,connections=1)
        r2,w2=await asyncio.open_connection('127.0.0.1',port);self.peers.append(w2)
        await asyncio.wait_for(self.proxy.stop.wait(),2)
        self.assertLessEqual(len(self.proxy.tasks),1)
        self.assertIn('connection limit',self.capture.failure)

    async def test_closed_connections_refund_active_slots_but_keep_lifetime_bound(self):
        async def backend(r,w):
            return
        r,w,port=await self.start(backend,connections=1,connection_lifetime=3)
        async def drained():
            while self.proxy.tasks:
                await asyncio.sleep(0.001)
        for index in range(3):
            if index:
                r,w=await asyncio.open_connection('127.0.0.1',port)
                self.peers.append(w)
            self.assertEqual(await asyncio.wait_for(r.read(),2),b'')
            await asyncio.wait_for(drained(),2)
            self.assertFalse(self.proxy.failed)
        self.assertEqual(self.proxy.serial,3)
        r,w=await asyncio.open_connection('127.0.0.1',port)
        self.peers.append(w)
        await asyncio.wait_for(self.proxy.stop.wait(),2)
        self.assertEqual(self.proxy.serial,3)
        self.assertFalse(self.proxy.tasks)
        self.assertIn('lifetime connection limit',self.capture.failure)

    async def test_failed_container_cleanup_preserves_network_dependency(self):
        import subprocess
        folder=Path(self.tmp.name)/'failed-container';folder.mkdir()
        owner=Owned(folder)
        owner.resources=[('network','network'),('container','container')]
        original=subprocess.Popen
        info=json.dumps([dict(Id='exact-id',Config=dict(Labels={'io.kascada.kas80-capture':owner.token}))])
        calls=[]
        def spawn(args,**kwargs):
            calls.append(args)
            code='print('+repr(info)+')' if 'inspect' in args else 'raise SystemExit(1)'
            return original([sys.executable,'-c',code],**kwargs)
        with patch('transaction_contract.subprocess.Popen',side_effect=spawn):
            with self.assertRaisesRegex(AssertionError,'cleanup incomplete'):
                owner.cleanup()
        self.assertFalse(any(args[:3]==['podman','network','rm'] for args in calls))
        rows=json.loads((folder/'cleanup.json').read_text())
        self.assertEqual(rows[0]['status'],'FAILED')
        self.assertEqual(rows[1]['status'],'PRESERVED container cleanup incomplete')

    async def test_partial_body_keeps_conservative_preclaim(self):
        baseline=self.capture.claimed
        r=asyncio.StreamReader();r.feed_data(struct.pack('>i',20)+b'x');r.feed_eof()
        with self.assertRaises(Incomplete):
            await read_frame(r,self.capture,32)
        self.assertEqual(self.capture.frames,1)
        self.assertEqual(self.capture.claimed,baseline+20+4+2048)
        self.assertFalse(list(self.capture.output.glob('*.frame')))

    async def test_whole_boundary_tcp_reset_is_unknown_not_global_failure(self):
        async def backend(r,w):
            w.get_extra_info('socket').setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack('ii',1,0))
            w.transport.abort()
        r,w,_=await self.start(backend)
        self.assertEqual(await asyncio.wait_for(r.read(),2),b'')
        self.assertFalse(self.proxy.failed)
        receipts=[json.loads(line) for line in (self.capture.output/'forwarding.jsonl').read_text().splitlines()]
        self.assertTrue(any(x['boundary']=='whole-frame' and x['outcome']=='peer-loss UNKNOWN' for x in receipts))

    async def test_partial_tcp_reset_is_incomplete(self):
        async def backend(r,w):
            w.write(struct.pack('>i',32)+b'x');await w.drain()
            w.get_extra_info('socket').setsockopt(socket.SOL_SOCKET,socket.SO_LINGER,struct.pack('ii',1,0))
            w.transport.abort()
        r,w,_=await self.start(backend)
        await asyncio.wait_for(self.proxy.stop.wait(),2)
        self.assertIn('partial frame',self.capture.failure)
        self.assertTrue(self.proxy.failed)

    async def test_hard_collector_never_retains_over_limit(self):
        folder=Path(self.tmp.name)/'collector';folder.mkdir()
        owner=Owned(folder)
        with self.assertRaises(ProfileFailure):
            owner.call([sys.executable,'-c','import sys;sys.stdout.write("x"*65536)'],limit=128)
        self.assertLessEqual((folder/'command-000.stdout').stat().st_size,128)
        self.assertEqual(owner.commands[0]['refusal'],'hard output limit')

    async def test_cleanup_has_reserved_capacity_after_work_exhaustion(self):
        import subprocess
        folder=Path(self.tmp.name)/'reserved';folder.mkdir()
        owner=Owned(folder);owner.retained=owner.retention_limit
        owner.resources=[('container','owned')]
        original=subprocess.Popen
        info=json.dumps([dict(Id='exact-id',Config=dict(Labels={'io.kascada.kas80-capture':owner.token}))])
        calls=[]
        def spawn(args,**kwargs):
            calls.append(args)
            text=info if 'inspect' in args else 'removed'
            return original([sys.executable,'-c','print('+repr(text)+')'],**kwargs)
        with patch('transaction_contract.subprocess.Popen',side_effect=spawn):owner.cleanup()
        self.assertEqual(calls[-1],['podman','container','rm','--force','--time','0','exact-id'])
        self.assertEqual(owner.retained,owner.retention_limit)
        self.assertGreater(owner.cleanup_retained,0)
        self.assertLessEqual(owner.cleanup_retained,owner.cleanup_limit)
        self.assertTrue(all(r['budget']=='cleanup' for r in owner.commands))
        self.assertEqual(json.loads((folder/'cleanup.json').read_text())[0]['status'],'removed')

    async def test_setup_failure_journals_all_selected_profiles(self):
        folder=Path(self.tmp.name)/'setup-failure'
        with patch.dict('os.environ',{'RUST_BUILD_QUEUE_HELD':'1'}), patch('transaction_contract.sha',side_effect=ValueError('pin mismatch')):
            with self.assertRaises(ValueError):capture(folder,True)
        rows=json.loads((folder/'profiles.json').read_text())
        self.assertEqual([r['profile'] for r in rows],['java','flink-connector','str-patched'])
        self.assertTrue(all(r['status']=='UNRUN' and 'prerequisite' in r['reason'] for r in rows))
        self.assertEqual(json.loads((folder/'cleanup.json').read_text()),[])

    async def test_independent_profiles_continue_after_client_failure(self):
        seen=[]
        def java():seen.append('java');raise ProfileFailure('client error')
        def flink():seen.append('flink')
        def native():seen.append('str')
        rows=run_profiles(java,flink,native,lambda:None)
        self.assertEqual(seen,['java','flink','str'])
        self.assertEqual([r['status'] for r in rows],['FAILED','attempted successful','attempted successful'])

    async def test_fatal_observer_marks_remaining_profiles_unrun(self):
        seen=[]
        def guard():raise RuntimeError('observer failed')
        rows=run_profiles(lambda:seen.append('java'),lambda:seen.append('flink'),lambda:seen.append('str'),guard)
        self.assertFalse(seen)
        self.assertEqual([r['status'] for r in rows],['UNRUN']*3)
        self.assertTrue(all('unsafe observer' in r['reason'] for r in rows))

    async def test_result_and_cleanup_failures_both_preserved(self):
        class Owner:
            output=Path(self.tmp.name)
            cleaned=False
            def cleanup(self):self.cleaned=True;raise ValueError('cleanup failed')
        owner=Owner()
        with patch('transaction_contract.write',side_effect=OSError('disk full')):
            with self.assertRaisesRegex(RuntimeError,'result write OSError; cleanup ValueError'):
                finalize(owner,{})
        self.assertTrue(owner.cleaned)

    async def test_result_write_failure_still_cleans(self):
        class Owner:
            output=Path(self.tmp.name)
            cleaned=False
            def cleanup(self):self.cleaned=True
        owner=Owner()
        with patch('transaction_contract.write',side_effect=OSError('disk full')):
            with self.assertRaises(OSError):finalize(owner,{})
        self.assertTrue(owner.cleaned)

    async def test_primary_endtxn3_literal_and_config0_literal(self):
        # Kafka3.4 EndTxn3: classic nullable client header, header tags,
        # compact txid, PID/epoch/commit, body tags; no copied broker response.
        body=bytes.fromhex('001a000300000007ffff00')+b'\x03tx'+struct.pack('>qhB',123,4,1)+b'\x00'
        packet=struct.pack('>i',len(body))+body
        row=dict(api_key=26,api_version=3,direction='request')
        self.assertEqual(transaction_fields(packet,row),dict(transactional_id='tx',producer_id=123,epoch=4,commit=1))
        reply=bytes.fromhex('000000070000000000000000')
        self.assertEqual(transaction_fields(struct.pack('>i',len(reply))+reply,dict(row,direction='response')),dict(throttle_ms=0,error=0))
        def string(s):return struct.pack('>h',len(s))+s
        body=struct.pack('>iii',7,0,1)+struct.pack('>hhb',0,-1,2)+string(b'marker')+struct.pack('>i',1)+string(b'cleanup.policy')+string(b'compact')+b'\x00\x00\x00'
        value=transaction_fields(struct.pack('>i',len(body))+body,dict(api_key=32,api_version=0,direction='response'))
        self.assertEqual(value['resources'][0]['configs'][0]['value'],'compact')
        self.assertEqual(value['resources'][0]['error'],0)

    async def test_oversize_refused_without_allocation(self):
        r=asyncio.StreamReader();r.feed_data(struct.pack('>i',33));r.feed_eof()
        with self.assertRaises(Incomplete):
            await read_frame(r,self.capture,32)
        self.assertEqual(self.capture.frames,0)


if __name__=='__main__':
    unittest.main()
