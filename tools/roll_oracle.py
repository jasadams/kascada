#!/usr/bin/env python3
"""Independent KAS-18 observed roll images; no issuer/writer/recovery proof.

Expected JSON is qualification input, never durable authority. Exact state/header/
terminal bytes cannot prove syscall ordering, fsync, acknowledgment, power loss or
whole-journal replay. The existing authoritative decoders perform all wire checks.
"""
import argparse
import hashlib
import json
from pathlib import Path
from checkpoint_oracle import state_control, verify_source_chain
from publication_oracle import read_bounded
from storage_oracle import MAX_PAYLOAD, frame, require, segment, snapshot, native_segment_chain


def expected_scope(expected):
    require(expected.get('evidence_kind') == 'expectation-only' and
            expected.get('scope') == 'qualification-segment-roll', 'roll expectation scope')


def checkpoint_reference(state, raw):
    cp=snapshot(raw)
    view=cp['checkpoint']
    require(cp['identities']==state['identities'] and cp['partition']==state['partition'],
            'roll checkpoint identity')
    s=state['state']
    require(s['checkpoint_sha256']==cp['sha256'] and s['l']==view['l'] and
            (s['checkpoint_c'],s['checkpoint_sequence'],s['checkpoint_position'])==
            (view['c'],view['sequence'],view['position']), 'roll exact checkpoint reference')
    sources=[e for e in s['inventory'] if e['generation']==view['source'] and e['status'] in (2,3)]
    require(len(sources)==1 and sources[0]['base']<=view['c'], 'roll retained checkpoint source')
    if sources[0]['status']==3:
        require(view['c']<=sources[0]['terminal_c'] and view['sequence']<=sources[0]['sequence'] and
                view['position']<=sources[0]['end'], 'roll checkpoint sealed-source bounds')
    return cp


def preparing_header(intent_raw, successor_raw, expected):
    """Same persisted tuple can qualify its recorded header, never a guessed name.

    Missing-file resume authority is the pending tuple, not H alone. Caller must
    separately prove accepted authority/epoch and every existing required file.
    """
    expected_scope(expected)
    intent=state_control(intent_raw)
    p=intent['state'].get('pending_roll')
    require(p is not None, 'roll resume requires exact Preparing intent')
    require(intent['identities']==expected['identities'] and
            intent['partition']==expected['partition'] and
            intent['config']==expected['config_revision'] and
            intent['operation']==expected['lifecycle_operation'], 'roll resume owner/control binding')
    require(p['operation']==expected['roll_operation'] and
            p['new_generation']==expected['generation'] and
            p['old_generation']==expected['old_generation'] and
            p['successor_base']==expected['c'] and p['predecessor_c']==expected['c'],
            'roll resume exact operation/generation/frontier')
    header=segment(successor_raw)
    require(header==dict(identities=expected['identities'],partition=expected['partition'],
                        epoch=expected['target_epoch'],generation=p['new_generation'],
                        base=p['successor_base'],predecessor=p['old_generation'],
                        predecessor_c=p['predecessor_c']), 'roll exact successor header')
    return dict(intent=intent,successor=header,
                evidence='exact recorded Preparing/header bytes; no resync or issuance proof')


def roll_publication(old_raw,intent_raw,successor_raw,final_raw,checkpoint_raw,
                     old_header_raw,old_seal_raw,expected):
    expected_scope(expected)
    old,intent,final=map(state_control,(old_raw,intent_raw,final_raw))
    for view in (old,intent,final):
        require(view['identities']==expected['identities'] and view['partition']==expected['partition'],
                'roll publication identity')
        require(view['config']==expected['config_revision'] and
                view['operation']==expected['lifecycle_operation'], 'roll immutable catalog/config binding')
    require(old['revision']==expected['old_state_revision'] and
            intent['revision']==old['revision']+1<2**64 and
            final['revision']==intent['revision']+1<2**64,'roll exact revision chain')
    o,i,f=(view['state'] for view in (old,intent,final))
    require('pending_roll' not in o and 'pending_roll' not in f, 'roll stable endpoint states')
    generation=expected['generation']
    require(generation==o['high_water']+1<2**64 and i['high_water']==f['high_water']==generation,
            'roll durable shared generation burn')
    require(generation!=o['checkpoint_generation'] and
            generation not in [entry['generation'] for entry in o['inventory']], 'roll generation reuse')
    require(o['active']==expected['old_generation'],'roll old active generation')
    header=segment(old_header_raw)
    require(header['identities']==expected['identities'] and header['partition']==expected['partition'] and
            header['epoch']==expected['old_epoch'] and header['generation']==o['active'] and
            header['base']==o['inventory'][-1]['base'], 'roll old source header binding')
    if len(o['inventory'])>1:
        predecessor=o['inventory'][-2]
        require(header['predecessor']==predecessor['generation'] and
                header['predecessor_c']==predecessor['terminal_c'], 'roll old retained predecessor binding')
    else:
        require(header['predecessor']==0 and header['base']==0,
                'roll fresh old predecessor binding; excluded prefixes unsupported')
    last=frame(old_seal_raw)
    require(last['kind']==3,'roll terminal must be seal')
    seal=last['payload']
    require((seal['next_c'],seal['sequence'],seal['end'])==
            (expected['c'],expected['group_sequence'],expected['seal_end']) and
            seal['epoch']==expected['terminal_epoch'] and
            header['epoch']<=seal['epoch']<=expected['target_epoch'] and
            seal['previous_c']>=header['base'] and
            last['ordinal']==seal['first_ordinal']+seal['count'],'roll exact terminal seal')
    require(expected['c']>=o['inventory'][-1]['base'] and expected['c']>=o['checkpoint_c'],
            'roll committed frontier cannot regress')
    cp=checkpoint_reference(old,checkpoint_raw)
    sealed=dict(o['inventory'][-1],status=3,terminal_c=expected['c'],
                end=expected['seal_end'],sequence=expected['group_sequence'])
    successor=dict(generation=generation,base=expected['c'],status=1,terminal_c=-1,end=0,sequence=0)
    pending=dict(operation=expected['roll_operation'],old_generation=o['active'],new_generation=generation,
                 successor_base=expected['c'],predecessor_c=expected['c'])
    require(i==dict(o,high_water=generation,active=0,
                   inventory=o['inventory'][:-1]+[sealed,successor],pending_roll=pending),
            'roll intent permitted deltas')
    expected_final=dict(i,active=generation,inventory=i['inventory'][:-1]+[dict(successor,status=2)])
    del expected_final['pending_roll']
    require(f==expected_final,'roll Active permitted deltas')
    checkpoint_reference(intent,checkpoint_raw)
    checkpoint_reference(final,checkpoint_raw)
    prepared=preparing_header(intent_raw,successor_raw,expected)
    return dict(old=old,intent=intent,active=final,checkpoint=cp,successor=prepared['successor'],
                terminal=last,successor_sha256=hashlib.sha256(successor_raw).hexdigest(),
                evidence='observed exact roll image relationships; no syscall timeline, journal replay or power-loss proof')


def roll_publication_sources(old_raw,intent_raw,successor_raw,final_raw,checkpoint_raw,
                             journals,references,expected):
    """Bind image relationships to every complete retained source, using one replay.

    The final terminal anchor is extracted from actual replayed bytes, never an
    independently supplied seal. Synthetic bytes remain byte-model evidence.
    """
    old=state_control(old_raw); inventory=old['state']['inventory']
    require(len(journals)==len(inventory), 'roll exact retained source membership')
    replay=native_segment_chain(journals,references)
    for index,(entry,current,raw) in enumerate(zip(inventory,replay,journals)):
        header=current['header'];terminal=current['groups'][-1]
        require(header['identities']==old['identities'] and header['partition']==old['partition'] and
                header['generation']==entry['generation'] and header['base']==entry['base'],
                'roll inventory source binding')
        if index<len(inventory)-1:
            require(entry['status']==3 and (entry['terminal_c'],entry['end'],entry['sequence'])==
                    (current['c'],terminal['end'],terminal['sequence']), 'roll retained terminal binding')
        else:
            require(entry['status']==2 and (current['c'],terminal['end'],terminal['sequence'])==
                    (expected['c'],expected['seal_end'],expected['group_sequence']),
                    'roll active actual terminal binding')
        require(terminal['end']==len(raw),'roll no bytes after terminal anchor')
    result=roll_publication(old_raw,intent_raw,successor_raw,final_raw,checkpoint_raw,
                            journals[-1][:160],journals[-1][-104:],expected)
    result['checkpoint_source']=verify_source_chain(checkpoint_raw,journals,references)
    result['sources']=replay
    result['source_sha256']=[hashlib.sha256(raw).hexdigest() for raw in journals]
    result['evidence']='complete source/source-membership/rolling-CRC/native reducer byte verification; no writer, fsync, recovery or power-loss proof'
    return result


def load_image(path,maximum=MAX_PAYLOAD+112):
    raw=read_bounded(path,3*maximum if path.suffix=='.hex' else maximum)
    if path.suffix!='.hex':return raw
    try:decoded=bytes.fromhex(raw.decode('ascii'))
    except (ValueError,UnicodeError):require(False,'invalid hex image')
    require(len(decoded)<=maximum,'decoded hex image bound')
    return decoded


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ('old-state','intent-state','successor','active-state','checkpoint','old-header','old-seal','expected'):
        parser.add_argument('--'+name,type=Path,required=True)
    args=parser.parse_args()
    load=load_image
    result=roll_publication(load(args.old_state),load(args.intent_state),load(args.successor,160),load(args.active_state),
                            load(args.checkpoint),load(args.old_header,160),load(args.old_seal,104),json.loads(read_bounded(args.expected)))
    print(json.dumps(result,sort_keys=True))


if __name__=='__main__':main()
