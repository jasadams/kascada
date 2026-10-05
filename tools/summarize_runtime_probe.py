#!/usr/bin/env python3
"""Summarize retained KAS-3 evidence without ranking noisy-host throughput."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent/'benchmark'))
from summarize_baseline import resource_window


def summarize(directory):
    report = json.loads((directory/'fixture/result.json').read_text())
    execution = json.loads((directory/'execution.json').read_text())
    cleanup = json.loads((directory/'cleanup.json').read_text())
    rows = [json.loads(line) for line in (directory/'resources.jsonl').read_text().splitlines()]
    usable = [r for r in rows if 'cpu.stat' in r and 'process_status' in r]
    phases = []
    for phase in report['phases']:
        item = {k:phase[k] for k in ['scenario','backend_actual','pass','elapsed_seconds','acknowledged','ack_latency_ms','budget','partition_budgets','file_verified_records','file_bytes']}
        item['resources_approximate'] = resource_window(rows,phase['production_start_unix_ns'],phase['production_end_unix_ns'])
        phases.append(item)
    interior = resource_window(rows,usable[0]['time_unix_ns'],usable[-1]['time_unix_ns']) if len(usable)>1 else {'available':False}
    accepted = report['pass'] and execution['exit_code'] == 0 and not execution['timed_out'] and execution.get('independent_report_validation') is True and cleanup['errors'] == []
    return {'directory':str(directory),'probe_checks_passed':report['pass'],'accepted_execution':accepted,'config':report['config'],
            'phases':phases,'sampled_process_interval':interior,
            'sampled_thread_counts':sorted({int(r['process_status']['Threads']) for r in usable}),
            'cpu_limits':sorted({r.get('cpu.max','unavailable') for r in usable}),
            'memory_limits':sorted({r.get('memory.max','unavailable') for r in usable}),
            'host_load_samples':[r['host_load'] for r in usable],
            'sample_count':len(rows),'usable_samples':len(usable),'sampling_error_count':sum('sample_error' in r for r in rows),
            'oom_observed':any(r.get('oom_killed') or r.get('memory.events',{}).get('oom_kill',0) for r in rows),
            'note':'Short phases may lack bracketing samples. Process interval includes setup/verification; idle/light have long steady windows. No portable speed claim.'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directories',type=Path,nargs='+')
    parser.add_argument('--output',type=Path,required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error('output must be new')
    args.output.write_text(json.dumps([summarize(p) for p in args.directories],indent=2)+'\n')
