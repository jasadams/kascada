#!/usr/bin/env python3
"""Summarize metadata-only traces; never infer identities from client IDs."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import gzip
import hashlib
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--scenario', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    peers = defaultdict(list)
    if args.scenario:
        for line in args.scenario.read_text().splitlines():
            row = json.loads(line)
            if row.get('peer_ip'):
                peers[row['peer_ip']].append((row['time_unix_ns'], row['role']))
    for assignments in peers.values():
        assignments.sort()
    def stats():
        return dict(requests=Counter(), isolation=Counter(), compression=Counter(),
                    record_counts=[], batches_with_producer_id=0, commit_errors=Counter(),
                    commit_responses=0)
    components = defaultdict(stats)
    all_stats = stats()
    errors, events = Counter(), Counter()
    connections = {}
    epoch = 0
    opener = gzip.open if args.trace.suffix == '.gz' else open
    trace_hash = hashlib.sha256()
    with opener(args.trace, 'rb') as trace:
        for raw in trace:
            trace_hash.update(raw)
            row = json.loads(raw)
            events[row['event']] += 1
            if row['event'] == 'proxy_start':
                epoch += 1
            cid = (epoch, row.get('connection_id'))
            if row['event'] == 'connection_open':
                assignments = peers.get(row.get('peer_ip'), [])
                position = bisect_right(assignments, (row['time_unix_ns'], chr(0x10FFFF))) - 1
                connections[cid] = assignments[position][1] if position >= 0 else 'unmapped'
            component = components[connections.get(cid, 'unmapped')]
            for error in ['error', 'decode_error', 'body_metadata_error', 'offset_commit_decode_error']:
                if row.get(error):
                    errors[row[error]] += 1
            for target in [component, all_stats]:
                if row['event'] == 'request':
                    target['requests'][(row['api_key'], row['api_version'])] += 1
                    if 'isolation' in row:
                        target['isolation'][row['isolation']] += 1
                    for batch in row.get('record_batches', []):
                        target['compression'][batch['compression']] += 1
                        target['record_counts'].append(batch['record_count'])
                        target['batches_with_producer_id'] += batch['producer_id'] >= 0
                if 'offset_commit' in row:
                    target['commit_responses'] += 1
                    for item in row['offset_commit']['aggregate_partition_error_codes']:
                        target['commit_errors'][item['error_code']] += item['partition_count']
    def serialize(s):
        counts = s['record_counts']
        return dict(api_versions=[dict(api_key=k, api_version=v, requests=n) for (k, v), n in sorted(s['requests'].items())],
                    fetch_isolation=dict(s['isolation']), batch_compression=dict(s['compression']),
                    batch_record_count=dict(min=min(counts), max=max(counts)) if counts else None,
                    batches_with_producer_id=s['batches_with_producer_id'], decoded_offset_commit_responses=s['commit_responses'],
                    offset_commit_partition_error_counts=dict(s['commit_errors']))
    output = dict(trace_sha256=trace_hash.hexdigest(), events=dict(events), errors=dict(errors),
                  all=serialize(all_stats), components={k:serialize(v) for k,v in sorted(components.items())},
                  mapping_limits='Peer identity uses the latest recorded address assignment at or before connection_open; earlier or missing assignments remain unmapped. Connection IDs are scoped by proxy_start. Producer ID headers establish intent, not idempotence correctness.')
    args.output.write_text(json.dumps(output, indent=2) + '\n')
    print(json.dumps(dict(request_count=sum(all_stats['requests'].values()), errors=dict(errors),
                         commit_errors=dict(all_stats['commit_errors']), components=list(sorted(components)))))


if __name__ == '__main__':
    main()
