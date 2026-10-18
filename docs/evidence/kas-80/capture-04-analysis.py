"""Read-only reference audit; raw trace/case export are retained separately."""
import collections
import hashlib
import json
import os
from pathlib import Path
import struct
import tarfile

raw = Path('/tmp/kascada-kas80-capture-04-20261018')
frames = json.loads((raw/'wire-decoded.json').read_text())['frames']
commands = json.loads((raw/'commands.json').read_text())
responses = {(x['connection'], x['correlation']): x for x in frames if x['direction']=='response'}
requests = [x for x in frames if x['direction']=='request']
matrix = collections.defaultdict(set)
for row in requests:
    packet = (raw/'wire'/row['raw']).read_bytes()
    size = struct.unpack('>h', packet[12:14])[0]
    client = packet[14:14+size].decode() if size >= 0 else ''
    matrix[client].add((row['api_key'], row['api_version']))

export = raw/next(x['stdout'] for x in commands if x['command'][:2]==['podman','cp'])
with tarfile.open(export) as archive:
    def contents(name):
        member = archive.getmember('str-before/'+name)
        assert member.isfile() and member.size <= 4*1024*1024
        return archive.extractfile(member).read()
    selected = json.loads(contents('selected-transactions.json'))
    workers = json.loads(contents('replacement-workers.json'))
    assert len(workers)==1
    restart = int(workers[0]['start'])*1_000_000_000//os.sysconf('SC_CLK_TCK')
    expected_bytes = contents('expected.json')
    expected = json.loads(expected_bytes)
    pins = json.loads((Path(__file__).parent/'artifact-pins-04.json').read_text())
    expected_pin = next(x['sha256'] for x in pins['str_capture_fixture'] if x['path'].endswith('/expected.json'))
    assert hashlib.sha256(expected_bytes).hexdigest()==expected_pin
    readback=[]
    for output in range(2):
        prefix=contents(f'prefix-{output}.tsv')
        before=contents(f'before-loss-{output}.tsv')
        recovered=contents(f'recovered-prefix-{output}.tsv')
        final=contents(f'final-{output}.tsv')
        assert prefix==before and recovered.startswith(prefix) and final.startswith(recovered)
        lines=[x.split('\t',2) for x in final.decode().splitlines()]
        offsets=[int(x[1]) for x in lines]
        assert all(x[0]=='0' for x in lines)
        assert all(a<b for a,b in zip(offsets,offsets[1:]))
        assert [json.loads(x[2]) for x in lines]==expected
        counts=[len(x.splitlines()) for x in [prefix,recovered,final]]
        assert counts==[1,2,4]
        readback.append(dict(output=output,physical_counts=counts,offsets=offsets,final_sha256=hashlib.sha256(final).hexdigest()))

def completion(identity, lower):
    tid,pid,epoch=identity
    ends=[x for x in requests if x['api_key']==26 and x['monotonic_ns']>=lower
          and x['fields'].get('transactional_id')==tid and x['fields'].get('producer_id')==pid
          and x['fields'].get('epoch')==epoch and x['fields'].get('commit')==1]
    assert ends
    end=ends[0]
    reply=responses[(end['connection'],end['correlation'])]
    assert reply['fields']['error']==0
    window=[x for x in requests if lower<=x['monotonic_ns']<=reply['monotonic_ns']]
    assert not any(x['api_key']==22 and x['fields'].get('transactional_id')==tid for x in window)
    assert not any(x['api_key']==0 and any(b['producer_id']==pid and b['producer_epoch']==epoch for b in x['fields']['batches']) for x in window)
    prepared=[x for x in requests if x['api_key']==0 and x['monotonic_ns']<lower
              and any(b['producer_id']==pid and b['producer_epoch']==epoch and b['transactional'] for b in x['fields']['batches'])]
    assert prepared
    return dict(transactional_id=tid,producer_id=pid,epoch=epoch,window_lower_monotonic_ns=lower,
                end_request=end['raw'],end_response=reply['raw'],end_error=0,
                prior_transactional_produce=[x['raw'] for x in prepared],
                no_init_or_payload_replay_in_resume_window=True)

native=[completion((x['transactional_id'],x['producer_id'],x['producer_epoch']),restart) for x in selected]
resume=next(x for x in commands if x['command'][:2]==['podman','run'] and any(str(a).endswith('-flink-resume') for a in x['command']))
flink_end=next(x for x in requests if x['api_key']==26 and x['fields'].get('transactional_id','').endswith('-flink'))
ff=flink_end['fields']
flink=completion((ff['transactional_id'],ff['producer_id'],ff['epoch']),resume['started_monotonic_ns'])
report=dict(scope='Reference protocol/recovery contract only; no Kascada/full Flink job/frozen65 workload qualification',
            status='ROOT_AUDIT_PASSED_REQUIRES_INDEPENDENT_REVIEW',
            api_matrix={k:[list(v) for v in sorted(values)] for k,values in matrix.items()},
            native_resume=native,flink_resume=flink,independent_str_readback=readback,
            native_restart_clock_basis='actual /proc worker start ticks and shared kernel monotonic clock; no time namespace configured',
            no_reply_unknown=json.loads((raw/'wire-decoded.json').read_text())['no_reply_unknown'])
print(json.dumps(report,indent=2,sort_keys=True))
