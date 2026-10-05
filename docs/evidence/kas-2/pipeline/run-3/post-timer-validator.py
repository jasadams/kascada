#!/usr/bin/env python3
"""Independent supplemental validation against this run's owned, live artifacts."""
import collections, hashlib, json, os, signal, subprocess, time, urllib.request
from pathlib import Path
OUT=Path(__file__).resolve().parent
BROKER='kascada-kas2-pipeline-broker'
LONG_WS_PID=1555576

def command(*args):
    return subprocess.check_output(['podman',*map(str,args)],text=True,timeout=90)
def rpk(*args):return command('exec',BROKER,'rpk',*args)
def snapshot(topic):
    parts=json.loads(rpk('topic','describe',topic,'-p','--format','json'))[0]['partitions']
    records=[]
    for part in parts:
        if part['high_watermark']:
            raw=rpk('topic','consume',topic,'-p',part['partition'],'-o','0','-n',part['high_watermark'],'--format','%k\t%v\n')
            records += [(key,json.loads(payload)) for key,payload in (line.split('\t',1) for line in raw.splitlines())]
    return records
port=command('port','kascada-kas2-pipeline-flaredb','8099/tcp').strip().rsplit(':',1)[1]
def sql(query):
    req=urllib.request.Request('http://127.0.0.1:'+port+'/query/sql',data=json.dumps({'sql':query}).encode(),headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=15) as response:return json.load(response)['result_table']['rows']
raw=snapshot('raw-events');unified=snapshot('unified-events')
expected_sessions=collections.Counter(x['session_id'] for _,x in raw)
expected_profiles={(x['tenant_id'],x['canonical_id']) for _,x in unified}
phase_ids={'backfill':{x['session_id'] for _,x in raw if x['event_time'].startswith('2026-10-01')},'normal':{x['session_id'] for _,x in raw if x['event_time'].startswith('2026-10-03')}}
result={'started_unix_ns':time.time_ns(),'source':'independent finite Kafka highwatermark snapshots; DB identifiers queried directly',
        'expected_raw_records':len(raw),'expected_unique_sessions':len(expected_sessions),'expected_profile_identities':len(expected_profiles)}
progress=open(OUT/'post-timer-validator-progress.jsonl','w',buffering=1)
try:
    deadline=time.monotonic()+2000
    database_sessions=set()
    while time.monotonic()<deadline:
        database_sessions={r[0] for r in sql('SELECT session_id FROM sessions LIMIT 1000000')}
        progress.write(json.dumps({'time_unix_ns':time.time_ns(),'database_unique_sessions':len(database_sessions),'matched':len(database_sessions & expected_sessions.keys()),'expected':len(expected_sessions)})+'\n')
        if set(expected_sessions)<=database_sessions:break
        time.sleep(20)
    sessions=snapshot('session-events');profiles=snapshot('profile-updates')
    actual_sessions=collections.Counter(x['session_id'] for _,x in sessions if x['session_id'] in expected_sessions)
    actual_profiles={(x['tenant_id'],x['canonical_id']) for _,x in profiles}
    database_profiles={tuple(r) for r in sql('SELECT tenant_id, canonical_id FROM profiles LIMIT 1000000')}
    result.update(finished_unix_ns=time.time_ns(),database_unique_sessions=len(database_sessions),
        database_unique_profiles=len(database_profiles),session_records=sum(actual_sessions.values()),
        session_counts_match=all(x['event_count']==expected_sessions[x['session_id']] for _,x in sessions if x['session_id'] in expected_sessions),
        missing_database_sessions=sorted(set(expected_sessions)-database_sessions),
        missing_database_profiles=sorted(expected_profiles-database_profiles),
        missing_profile_output_identities=sorted(expected_profiles-actual_profiles),
        profile_keys_match=all(key==x['canonical_id'] for key,x in profiles),
        per_phase={k:{'expected_unique_sessions':len(ids),'database_verified':len(ids&database_sessions),'output_verified':len(ids&actual_sessions.keys())} for k,ids in phase_ids.items()},
        raw_ids_sha256=hashlib.sha256('\n'.join(sorted(x['event_id'] for _,x in raw)).encode()).hexdigest(),
        session_ids_sha256=hashlib.sha256('\n'.join(sorted(expected_sessions)).encode()).hexdigest())
    # End the added WS test before the intentional Query API restart.
    # Verify ownership from its exact command and local port before terminating.
    argv=Path('/proc/'+str(LONG_WS_PID)+'/cmdline').read_bytes().split(b'\0')
    if any(b'subscribe_query.py' in a for a in argv) and b'2400' in argv:
        os.kill(LONG_WS_PID,signal.SIGTERM)
    time.sleep(2)
    rows=[json.loads(line) for line in (OUT/'subscriptions-full-timer.jsonl').read_text().splitlines() if line.startswith('{')]
    ws=next((x for x in reversed(rows) if x.get('event')=='subscription_stop'),{})
    result['websocket_before_intentional_query_restart']=ws
    result['checks']={'database_sessions_nonempty_and_all_expected':bool(database_sessions) and not result['missing_database_sessions'],
        'database_profiles_nonempty_and_all_expected':bool(database_profiles) and not result['missing_database_profiles'],
        'session_topic_counts_and_both_phases':result['session_counts_match'] and all(x['expected_unique_sessions']==x['output_verified'] and x['expected_unique_sessions']>0 for x in result['per_phase'].values()),
        'profile_topic_identities_keys':not result['missing_profile_output_identities'] and result['profile_keys_match'],
        'active_websocket_no_errors':ws.get('events_data_messages',0)>0 and ws.get('profiles_data_messages',0)>0 and ws.get('graphql_errors',0)==0 and ws.get('connection_errors',0)==0}
    result['status']='passed' if all(result['checks'].values()) else 'failed_checks'
except Exception as exc:
    result['status']='error';result['error']={'class':type(exc).__name__,'message':str(exc)}
finally:
    progress.close()
    (OUT/'post-timer-independent-business-check.json').write_text(json.dumps(result,indent=2)+'\n')
    print(result['status'],result.get('checks'),flush=True)
