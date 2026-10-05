#!/usr/bin/env python3
"""Summarize captured trials without treating setup/verification as production."""
import argparse
import json
from pathlib import Path
import statistics


def memory(row, key):
    try:
        return int(row[key]) / (1024 ** 2)
    except (KeyError, ValueError):
        return None


def resource_window(rows, start, end):
    # Nearest boundary samples bracket short runs approximately; report coverage.
    valid = [r for r in rows if 'cpu.stat' in r and 'memory.current' in r]
    inside = [r for r in valid if start <= r['time_unix_ns'] <= end]
    before = [r for r in valid if r['time_unix_ns'] <= start]
    after = [r for r in valid if r['time_unix_ns'] >= end]
    if not before or not after:
        return {'available': False, 'inside_samples': len(inside)}
    first, last = before[-1], after[0]
    if any(first.get(key) != last.get(key) for key in ['pid', 'started_at', 'cgroup_path']):
        return {'available': False, 'reason': 'container lifetime changed across window'}
    elapsed = (last.get('monotonic_ns', last['time_unix_ns']) - first.get('monotonic_ns', first['time_unix_ns'])) / 1e9
    used = last['cpu.stat']['usage_usec'] - first['cpu.stat']['usage_usec']
    if elapsed <= 0 or used < 0:
        return {'available': False, 'reason': 'counter reset or invalid interval'}
    selected = [first, *inside, last]
    rss = [int(r['process_status']['VmRSS'].split()[0]) / 1024 for r in selected
           if 'process_status' in r and 'VmRSS' in r['process_status']]
    def io(row):
        # Sum each device once. Raw device counters remain the authority.
        result = {}
        for line in row.get('io.stat', '').splitlines():
            for field in line.split()[1:]:
                key, value = field.split('=')
                result[key] = result.get(key, 0) + int(value)
        return result
    old, new = io(first), io(last)
    return {
        'available': True, 'inside_samples': len(inside),
        'sample_interval_seconds': elapsed,
        'boundary_padding_seconds': ((last['time_unix_ns']-first['time_unix_ns'])-(end-start))/1e9,
        'cpu_percent_of_one_core': used / (elapsed * 10000),
        'nr_throttled_delta': last['cpu.stat'].get('nr_throttled', 0)-first['cpu.stat'].get('nr_throttled', 0),
        'rss_mib_max_sampled': max(rss) if rss else None,
        'cgroup_memory_mib_max_sampled': max(memory(r, 'memory.current') for r in selected),
        'io_delta': {key: new[key]-old.get(key, 0) for key in new},
        'network_delta': {key: last.get('net_bytes', {}).get(key, 0)-first.get('net_bytes', {}).get(key, 0)
                          for key in ['rx','tx']},
        'note': 'Bracketing periodic samples include boundary padding; not exact per-trial CPU/IO. io.stat can count stacked devices; see raw device rows.'
    }


def summarize(directory):
    rows = [json.loads(line) for line in (directory/'resources.jsonl').read_text().splitlines()]
    trials = []
    for item in json.loads((directory/'results.json').read_text()):
        result = item.get('result', {})
        prod = result.get('production') or {}
        trial = {'label': item['label'], 'exit_code': item.get('exit_code'), 'pass': result.get('pass', False),
                 'throughput': result.get('throughput'), 'ack_latency_ms': prod.get('ack_latency_ms'),
                 'delivered': prod.get('delivered'), 'errors': prod.get('errors'),
                 'verification': result.get('verification')}
        batches = prod.get('client_batch_windows', {})
        windows = batches.get('windows', [])
        trial['client_batch_estimates'] = {
            'scope': batches.get('scope'), 'windows': len(windows),
            'dropped_windows': batches.get('dropped_windows'),
            'observed_window_ranges': {field: {key: [min(w[field][key] for w in windows), max(w[field][key] for w in windows)]
                                      for key in ['min', 'max', 'p50', 'p95', 'p99']}
                                      for field in ['batch_message_count', 'batch_bytes']} if windows else {}
        }
        if 'start_unix_ns' in prod and 'end_unix_ns' in prod:
            trial['resources_approximate'] = resource_window(rows, prod['start_unix_ns'], prod['end_unix_ns'])
        trials.append(trial)
    idle = [r for r in rows if r.get('phase') == 'idle']
    # Ignore first five samples after startup/configuration.
    idle = idle[5:]
    idle_stats = resource_window(rows, idle[0]['time_unix_ns'], idle[-1]['time_unix_ns']) if len(idle)>1 else None
    output = {'profile': directory.name, 'trials': trials, 'idle_after_first_five_samples': idle_stats,
              'scope': 'Finite independently verified bursts, shared developer host; synthetic producer. Full application pipeline is separate.',
              'cgroup_memory_peak_scope': 'Lifetime since cgroup creation, not reset for each trial.'}
    for mode in ['serial', 'bulk']:
        matching = [t for t in trials if t['label'].startswith(mode+'-') and t['pass'] and t['exit_code'] == 0]
        if matching:
            output[mode+'_repeated_summary'] = {
                'repetitions': len(matching),
                'records_per_second_median': statistics.median(t['throughput']['verified_records_per_second'] for t in matching),
                'records_per_second_min': min(t['throughput']['verified_records_per_second'] for t in matching),
                'records_per_second_max': max(t['throughput']['verified_records_per_second'] for t in matching),
                'median_of_trial_ack_percentiles_ms': {key: statistics.median(t['ack_latency_ms'][key] for t in matching) for key in ['p50', 'p95', 'p99']},
                'ack_p99_ms_range': [min(t['ack_latency_ms']['p99'] for t in matching), max(t['ack_latency_ms']['p99'] for t in matching)]}
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output.write_text(json.dumps(summarize(args.directory), indent=2)+'\n')


if __name__ == '__main__':
    main()
