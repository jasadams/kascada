#!/usr/bin/env python3
"""Control-plane fault fixtures only: no real container or foundation evidence."""
import json
import importlib.util
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from types import SimpleNamespace

SCRIPT = Path(__file__).with_name('qualify_foundation.py')
FAKE = r'''
import json, os, pathlib, sys, time
root=pathlib.Path(os.environ['FAKE_ROOT']); statepath=root/'state.json'
state=json.loads(statepath.read_text()) if statepath.exists() else {}
args=sys.argv[1:]; mode=os.environ['FAKE_MODE']
def save(): statepath.write_text(json.dumps(state))
if args[0]=='create':
 state={'name':args[args.index('--name')+1],'label':args[args.index('--label')+1],'exists':True,'inspects':0}
 save();print('fixture-owned-id')
elif args[0]=='inspect':
 state['inspects']+=1;save()
 if state['inspects']>1 and mode=='inspect':sys.exit(125)
 label,value=state['label'].split('=',1)
 print(json.dumps([{'Id':'fixture-owned-id','Name':'/'+state['name'],'Config':{'Labels':{label:value}}}]))
elif args[0]=='start':
 if mode=='signal':
  print('partial control stdout',flush=True);(root/'started').write_text('yes');time.sleep(120)
 (root/'started').write_text('yes')
 if mode=='invalidate':pathlib.Path(os.environ['FAKE_ARTIFACT']).write_text('changed')
 report={'event':'collector_result','pass':True,'limits':{'cpu_max':'100000 100000','memory_max':str(768*1024**2)}}
 print(json.dumps(report))
elif args[0]=='ps':
 assert args[args.index('--filter')+1]=='label='+state['label']
 print('fixture-owned-id '+state['name'])
elif args[0]=='rm':
 assert args[-1]=='fixture-owned-id';state['exists']=False;state['removed']=True;save()
elif args[:2]==['container','exists']:sys.exit(0 if state.get('exists') else 1)
else:raise AssertionError(args)
'''

class HarnessControlContracts(unittest.TestCase):
    def run_case(self, mode):
        with tempfile.TemporaryDirectory(prefix='kas11-control-') as directory:
            root = Path(directory)
            artifact = root/'fixture'
            artifact.write_text('fixed diagnostic artifact')
            command_dir = root/'commands'
            command_dir.mkdir()
            podman = command_dir/'podman'
            podman.write_text('#!'+sys.executable+'\n'+FAKE)
            podman.chmod(0o755)
            file = command_dir/'file'
            file.write_text('#!'+sys.executable+'\nprint("fixture: statically linked")\n')
            file.chmod(0o755)
            environment = dict(os.environ, PATH=str(command_dir)+os.pathsep+os.environ['PATH'],
                               FAKE_ROOT=str(root), FAKE_MODE=mode, FAKE_ARTIFACT=str(artifact))
            process = subprocess.Popen([sys.executable,str(SCRIPT),'--driver','polling',
                                        '--memory-mib','768','--artifact',str(artifact),
                                        '--output',str(root/'result')], env=environment,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                if mode == 'signal':
                    deadline=time.monotonic()+10
                    while not (root/'started').exists():
                        self.assertLess(time.monotonic(),deadline,'control fixture did not start')
                        time.sleep(.02)
                    process.send_signal(signal.SIGTERM)
                stdout,stderr=process.communicate(timeout=15)
            finally:
                if process.poll() is None:
                    process.kill();process.communicate(timeout=5)
            record=json.loads((root/'result'/'verification.json').read_text())
            state=json.loads((root/'state.json').read_text())
            self.assertTrue(state['removed'], (stdout,stderr,record))
            self.assertFalse(state['exists'])
            self.assertEqual(record['cleanup_exists_exit'],1)
            return process.returncode,record,(root/'result'/'stdout.txt').read_text()

    def test_cleanup_inspect_failure_recovers_exact_owned_label_and_name(self):
        code,record,_=self.run_case('inspect')
        self.assertEqual(code,0)
        self.assertTrue(record['cleanup_diagnostics'])
        self.assertEqual(record['cleanup_remove_exit'],0)

    def test_sigterm_records_partial_output_and_removes_owned_container(self):
        code,record,output=self.run_case('signal')
        self.assertEqual(code,143)
        self.assertIn('SystemExit(143)',record['error'])
        self.assertIn('partial control stdout',output)

    def test_artifact_replacement_invalidates_even_passing_collector(self):
        code,record,_=self.run_case('invalidate')
        self.assertNotEqual(code,0)
        self.assertIn('artifacts changed',record['cleanup_error'])
        self.assertNotEqual(record['artifact_sha256'],record['artifact_sha256_after'])

class ScratchOracleContracts(unittest.TestCase):
    def check(self, corrupt=False, corrupt_command=False):
        spec=importlib.util.spec_from_file_location('qualification',SCRIPT)
        module=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        code=module.INNER[module.INNER.index("oracle={'scope'"):module.INNER.index("report={'event':'collector_result'")]
        with tempfile.TemporaryDirectory(prefix='kas11-oracle-') as directory:
            root=Path(directory)
            # Independently form one private fixture record. Its known first
            # payload byte is73, and every slot after the first must be empty.
            header=bytes.fromhex('7fff000100000001000000000000000000000001000004000000000000000000')
            payload=bytes((31+17*i)%251 for i in range(32,1024))
            self.assertEqual(payload[0],73)
            record=bytearray(header+payload)
            if corrupt:
                record[100]^=1
            if corrupt_command:
                record[8]=3
            (root/'partition-0.bin').write_bytes(record)
            result={'expected_slots':[[1]+[0]*255]+[[0]*256 for _ in range(3)],
                    'expected_slot_commands':[[[0,0] for _ in range(256)] for _ in range(4)]}
            scope={'root':root,'result':result,'errors':[]}
            exec(compile(code,'scratch-oracle','exec'),scope)
            return scope['errors'],scope['oracle']

    def test_independent_oracle_reads_written_and_unwritten_fixed_slots(self):
        errors,oracle=self.check()
        self.assertEqual(errors,[])
        self.assertEqual(oracle['verified_written_slots'],1)
        self.assertEqual(oracle['verified_empty_slots'],1023)

    def test_registry_validation_cannot_replace_reported_cgroup_limits(self):
        spec=importlib.util.spec_from_file_location('qualification',SCRIPT)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        # Execute the actual registry validation loop, then the actual emitted
        # collector-result expression: this reproduces the former variable leak.
        registries={'Ingress':(32,256),'Native':(64,256),'Validation':(64,4),'Response':(48,256),
                    'Producer':(32,16384),'Coordinator':(32,65536),'Catalog':(32,1024),'Checkpoint':(32,65536)}
        counts={'Connections':128,'Requests':256}
        memory=[{'pool':key,'bytes':0,'items':0,'high_bytes':0,'high_items':0,
                 'limit_bytes':limit[0]*1024**2,'limit_items':limit[1]} for key,limit in registries.items()]
        counters=[{'count':key,'bytes':0,'items':0,'high_bytes':0,'high_items':0,
                   'limit_items':limit} for key,limit in counts.items()]
        expected={'cpu_max':'100000 100000','memory_max':str(768*1024**2)}
        scope={'pools':registries,'counts':counts,'result':{'memory':memory,'counts':counters},
               'cgroup_limits':dict(expected),'limits':dict(expected),
               'bounded_int':lambda value,maximum: value}
        code=module.INNER[module.INNER.index(" for kind,key,limits in"):module.INNER.index(" observations=result")]
        import textwrap
        exec(compile(textwrap.dedent(code),'registry-validator','exec'),scope)
        scope.update(errors=[],process=SimpleNamespace(returncode=0),ready_received=1,
                     summaries=[],slope=None,postwarm=[],samples=[],cycles=3,validated_probe=None,
                     initial_events={},final_events={},stderr_bytes=0,buffers={'stderr':b''},oracle={})
        code=module.INNER[module.INNER.index("report={'event':'collector_result'"):module.INNER.index('emit(report)')]
        exec(compile(code,'emitted-result','exec'),scope)
        self.assertEqual(scope['report']['limits'],expected)
        self.assertNotEqual(scope['limits'],expected,'must actually execute the registry loop')

    def test_ordinary_cancel_requires_both_published_owner_outcomes(self):
        spec=importlib.util.spec_from_file_location('qualification',SCRIPT)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        code=module.INNER[module.INNER.index('def validate_cancellation_probe'):module.INNER.index('try:\n def bounded_int')]
        scope={};exec(compile(code,'ordinary-cancel-validator','exec'),scope)
        valid={'event':'cancellation_probe','sequence':41,'owner_errors':[0,0],'completed':2}
        result={'accepted_target_sequence':77}
        scope['validate_cancellation_probe']([valid],result)
        # Later shutdown completions may raise this aggregate; both ordinary
        # owner outcomes must independently remain successful.
        scope['validate_cancellation_probe']([dict(valid,completed=4)],result)
        cases=[[],[valid,valid],[dict(valid,owner_errors=[0,-2147483648])],
               [dict(valid,owner_errors=[0,-12])],[dict(valid,completed=1)],
               [dict(valid,sequence=77)]]
        for events in cases:
            with self.subTest(events=events),self.assertRaises(RuntimeError):
                scope['validate_cancellation_probe'](events,result)

    def test_unrelated_admissions_or_one_owner_cannot_prove_shutdown_target(self):
        spec=importlib.util.spec_from_file_location('qualification',SCRIPT)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        code=module.INNER[module.INNER.index('def validate_shutdown'):module.INNER.index('try:\n def bounded_int')]
        scope={};exec(compile(code,'shutdown-validator','exec'),scope)
        valid={'accepted_target_sequence':71,'accepted_target_owners':3,
               'cancelled_completed':2,'cancelled_terminal':4,'admitted':999,'pass':True}
        scope['validate_shutdown'](valid)
        for change in ({'accepted_target_owners':1},{'accepted_target_sequence':0},
                       {'cancelled_completed':1},{'cancelled_terminal':1}):
            with self.subTest(change=change),self.assertRaises(RuntimeError):
                scope['validate_shutdown'](dict(valid,**change))

    def test_passing_flag_without_required_semantics_is_rejected(self):
        spec=importlib.util.spec_from_file_location('qualification',SCRIPT)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        code=module.INNER[module.INNER.index('try:\n def bounded_int'):module.INNER.index("oracle={'scope'")]
        scope={'validate_shutdown':lambda result: None,'result':{'pass':True},'memory':'768','driver':'polling','root':Path('/fixture'), 'errors':[]}
        exec(compile(code,'semantic-validator','exec'),scope)
        self.assertTrue(scope['errors'])
        self.assertIn('semantic checks',scope['errors'][0])

    def test_valid_but_wrong_command_byte_is_rejected(self):
        errors,_=self.check(corrupt_command=True)
        self.assertTrue(errors)
        self.assertIn('header',errors[0])

    def test_payload_corruption_cannot_pass_fixture_self_report(self):
        errors,_=self.check(corrupt=True)
        self.assertTrue(errors)
        self.assertIn('payload mismatch',errors[0])

if __name__ == '__main__':
    unittest.main()
