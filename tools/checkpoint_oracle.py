#!/usr/bin/env python3
"""Independent KAS-17 checkpoint/publication byte oracle.

JSON is an expectation, never durable authority. Reachable bytes cannot establish
syscall order, fsync success, producer receipts, recovery activation or power loss.
No engine codec imports and no filesystem mutation.
"""
import argparse
import hashlib
import json
from pathlib import Path
from publication_oracle import read_bounded, state_snapshot
from storage_oracle import (NativeReferences, fields, native_stream, native_segment_prefix, native_inventory_chain, segment, number,
                            require, snapshot)


def expected_scope(expected):
    require(expected.get('evidence_kind') == 'expectation-only', 'expected evidence kind')
    require(expected.get('scope') == 'qualification-checkpoint', 'expected checkpoint scope')


def normalized_checkpoint(view):
    result = dict(view)
    result['epochs'] = [list(pair) for pair in view['epochs']]
    return result


def committed_snapshot(raw, expected):
    """Exact complete codec expectation; not proof that live state was captured."""
    expected_scope(expected)
    view = snapshot(raw)
    require(view['identities'] == expected['identities'] and
            view['partition'] == expected['partition'], 'checkpoint expected identity')
    require(view['revision'] == expected['checkpoint_revision'], 'checkpoint expected revision')
    cp = normalized_checkpoint(view['checkpoint'])
    require(cp['coordinator'] is None, 'user checkpoint coordinator must be empty')
    require(cp['time'] >= 0 and all(p['time'] >= 0 for p in cp['producers']),
            'checkpoint negative durable time')
    require(cp == expected['checkpoint'], 'checkpoint exact committed projection')
    return dict(view, checkpoint=cp, evidence='exact expectation bytes; no authority/sync proof')


def state_control(raw):
    view = state_snapshot(raw)
    f = fields(raw[112:], range(1, 9))
    operation = f[6].hex()
    require(operation != '00' * 16 and number(f[7], 0, 'Q') > 0,
            'state operation/config')
    return dict(view, operation=operation, config=number(f[7], 0, 'Q'),
                sha256=hashlib.sha256(raw).hexdigest())


def checkpoint_publication(old_state_raw, burn_state_raw, old_checkpoint_raw,
                           checkpoint_raw, final_state_raw, expected, *, journals=None, references=None):
    """Check reservation/reference relationships, never infer an IO timeline.

    The burn image is a distinct observed stage, not recoverable checkpoint/roll
    intent. After a crash an unreferenced candidate is not adopted by this oracle.
    Old checkpoint/source retention is required externally; no deletion is proved.
    """
    cp = committed_snapshot(checkpoint_raw, expected)
    old, burn, final = map(state_control, (old_state_raw, burn_state_raw, final_state_raw))
    old_cp = snapshot(old_checkpoint_raw)
    for v in (old, burn, final, old_cp):
        require(v['identities'] == expected['identities'] and
                v['partition'] == expected['partition'], 'publication identity')
    require(old['revision'] == expected['old_state_revision'] and
            burn['revision'] == old['revision'] + 1 < 2**64 and
            final['revision'] == burn['revision'] + 1 < 2**64,
            'publication state revision chain')
    require(cp['revision'] == old_cp['revision'] + 1 < 2**64,
            'publication checkpoint revision chain')
    old_s, burn_s, final_s = (v['state'] for v in (old, burn, final))
    require(all('pending_roll' not in v and v['active']>0 for v in (old_s,burn_s,final_s)),
            'checkpoint requires stable state without pending roll')
    generation = expected['generation']
    require(generation == old_s['high_water'] + 1 < 2**64 and
            burn_s['high_water'] == final_s['high_water'] == generation,
            'durable generation burn chain')
    require(generation != old_s['checkpoint_generation'] and
            generation not in [item['generation'] for item in old_s['inventory']],
            'shared allocator generation collision')
    require(burn_s == dict(old_s, high_water=generation),
            'burn must preserve old checkpoint and inventory')
    require(old_s['checkpoint_sha256'] == old_cp['sha256'] and
            (old_s['checkpoint_c'], old_s['checkpoint_sequence'],
             old_s['checkpoint_position']) ==
            (old_cp['checkpoint']['c'], old_cp['checkpoint']['sequence'],
             old_cp['checkpoint']['position']), 'old checkpoint exact reference')
    require(old_cp['checkpoint']['l'] == old_s['l'], 'old checkpoint L')
    require(old['config'] == burn['config'] == final['config'] == expected['config_revision'],
            'publication config')
    require(old['operation'] == burn['operation'] == final['operation'] ==
            expected['lifecycle_operation'], 'catalog lifecycle operation binding')
    projection = cp['checkpoint']
    sources=[item for item in old_s['inventory'] if item['generation']==projection['source'] and item['status'] in (2,3)]
    require(projection['l']==old_s['l'] and projection['c']>=old_s['checkpoint_c'] and
            projection['sequence']>=old_s['checkpoint_sequence'] and len(sources)==1 and
            sources[0]['base']<=projection['c'], 'checkpoint exact retained source')
    if sources[0]['status']==3:
        require(projection['c']<=sources[0]['terminal_c'] and
                projection['sequence']<=sources[0]['sequence'] and
                projection['position']<=sources[0]['end'], 'checkpoint retained sealed bounds')
        require(journals is not None and references is not None,
                'checkpoint retained sealed source requires complete-source qualification')
    if journals is not None or references is not None:
        require(journals is not None and references is not None,'checkpoint complete-source inputs')
        verify_inventory_sources(old,journals,references)
        verify_source_chain(old_checkpoint_raw,journals,references)
        verify_source_chain(checkpoint_raw,journals,references)
    referenced = dict(burn_s, checkpoint_generation=generation,
                      checkpoint_c=projection['c'],
                      checkpoint_sequence=projection['sequence'],
                      checkpoint_position=projection['position'],
                      checkpoint_sha256=cp['sha256'])
    require(final_s == referenced, 'final exact checkpoint reference/inventory')
    require(expected['current_c'] >= projection['c'], 'final metadata cannot roll back C')
    return dict(generation=generation, captured_c=projection['c'],
                current_c=expected['current_c'], checkpoint_sha256=cp['sha256'],
                burn_state_sha256=burn['sha256'], state_sha256=final['sha256'],
                retained_checkpoint=old_s['checkpoint_generation'],
                retained_source=projection['source'],
                evidence='three observed byte images; no syscall-order or durable issuer proof')


def verify_inventory_sources(state, journals, references):
    """Exact retained sources, permitting a real header-only Active successor."""
    inventory=state['state']['inventory']
    require(isinstance(journals,(list,tuple)) and len(journals)==len(inventory),
            'checkpoint exact retained journal membership')
    chain=native_inventory_chain(journals,references)
    for entry,replay in zip(inventory,chain):
        header=replay['header']
        require(header['identities']==state['identities'] and header['partition']==state['partition'] and
                header['generation']==entry['generation'] and header['base']==entry['base'],
                'checkpoint inventory source identity')
        require(replay['truncate_to'] is None,'checkpoint complete retained source')
        if entry['status']==3:
            require(replay['groups'] and (replay['c'],replay['groups'][-1]['sequence'],replay['groups'][-1]['end'])==
                    (entry['terminal_c'],entry['sequence'],entry['end']), 'checkpoint exact sealed terminal')
        else:
            require(entry['status']==2,'checkpoint stable source status')
        # Header-only Active is a physical cursor, never a fabricated seal.
    return dict(evidence='complete retained byte sources; no recovery or sync proof')


def verify_source(checkpoint_raw, journal, references):
    """Replay exactly the captured seal prefix; later journal commits may exist."""
    view = snapshot(checkpoint_raw)
    cp = view['checkpoint']
    require(160 <= cp['position'] <= len(journal), 'checkpoint source extent')
    replay = native_stream(journal[:cp['position']], references)
    return _verify_replayed_source(view, replay)


def verify_source_chain(checkpoint_raw, journals, references):
    """Exact checkpoint prefix with verified predecessor reducer state."""
    view=snapshot(checkpoint_raw);cp=view['checkpoint']
    require(isinstance(journals,(list,tuple)) and 0<len(journals)<=512, 'checkpoint source inventory bound')
    selected=[i for i,raw in enumerate(journals) if segment(raw[:160])['generation']==cp['source']]
    require(len(selected)==1,'checkpoint exact source membership')
    replay=native_segment_prefix(journals,selected[0],cp['position'],references)
    return _verify_replayed_source(view,replay)


def _verify_replayed_source(view, replay):
    cp=view['checkpoint']
    header = replay['header']
    require(header['identities'] == view['identities'] and
            header['partition'] == view['partition'] and
            header['generation'] == cp['source'], 'checkpoint physical source binding')
    require(replay['truncate_to'] is None and replay['c'] == cp['c'] and
            (replay['groups'][-1]['sequence'] if replay['groups'] else 0) == cp['sequence'],
            'checkpoint exact committed seal')
    rows = []
    for pid, state in sorted(replay['producers'].items()):
        rows.append(dict(pid=pid, epoch=state['epoch'], next_sequence=state['next_sequence'],
                         time=state['time'], activity=state['activity'],
                         retries=[dict(first_sequence=r['first_sequence'],
                                       last_sequence=r['last_sequence'], base_offset=r['base_offset'],
                                       last_offset=r['last_offset'], max_timestamp=r['max_timestamp'])
                                  for r in state['retries']]))
    require(cp['producers'] == rows and cp['epochs'] == replay['epochs'] and
            cp['time'] == replay['time'] and cp['coordinator'] is None,
            'checkpoint complete replay projection')
    return dict(c=cp['c'], sequence=cp['sequence'], position=cp['position'],
                evidence='exact independently decoded sealed source prefix; no sync proof')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('old-state', 'burn-state', 'old-checkpoint', 'checkpoint', 'state', 'expected'):
        parser.add_argument('--'+name, type=Path, required=True)
    parser.add_argument('--journal', type=Path)
    parser.add_argument('--native-evidence', type=Path)
    parser.add_argument('--native-source-dir', type=Path)
    args = parser.parse_args()
    cp = read_bounded(args.checkpoint)
    result = checkpoint_publication(read_bounded(args.old_state), read_bounded(args.burn_state),
                                    read_bounded(args.old_checkpoint), cp,
                                    read_bounded(args.state), json.loads(read_bounded(args.expected)))
    if args.journal:
        require(args.native_evidence is not None and args.native_source_dir is not None,
                'source replay requires independent native evidence')
        evidence = json.loads(read_bounded(args.native_evidence))
        references = NativeReferences([(read_bounded(args.native_source_dir/e['source']), e)
                                      for e in evidence['valid']])
        result['source'] = verify_source(cp, read_bounded(args.journal), references)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
