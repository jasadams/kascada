#!/usr/bin/env python3
"""Independent storage-v1 test oracle; no production codec imports or disk writes.

The original envelope-only entry points retain their scope. Native entry points
require exact independent client sources and Java-decoder evidence: Python checks
headers, body preservation and journal reduction, not record/LZ4 decoding.
Model-check is conditional persistence reasoning, not an implemented recovery engine
or filesystem/power-loss qualification. Golden files are immutable literal inputs.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import struct
import unittest

MAX_PAYLOAD = 32 * 1024 * 1024
MAX_FRAME = 1024 * 1024
MAX_FRAMES = 4096
FIXTURES = Path(__file__).resolve().parents[1] / 'tests/fixtures/storage-v1'

class Invalid(ValueError):
    pass

def require(ok, reason):
    if not ok:
        raise Invalid(reason)

def number(data, offset, code):
    width = struct.calcsize('<' + code)
    require(0 <= offset <= len(data) - width, 'truncated scalar')
    return struct.unpack_from('<' + code, data, offset)[0]

def crc32c(data):
    """Slow reflected Castagnoli reference, initial/final XOR ffffffff."""
    result = 0xffffffff
    for byte in data:
        result ^= byte
        for _ in range(8):
            result = (result >> 1) ^ (0x82f63b78 if result & 1 else 0)
    return result ^ 0xffffffff

def ids(data):
    result = [data[start:start+16].hex() for start in (16, 32, 48, 64)]
    require(all(x != '00' * 16 for x in result), 'zero identity')
    return result

def segment(data):
    require(len(data) == 160, 'segment header width')
    require(data[:8] == b'KASCLOG1', 'segment magic')
    require(number(data, 8, 'H') == 1 and number(data, 10, 'H') == 160, 'segment version/length')
    require(data[12:16] == bytes(4) and data[120:156] == bytes(36), 'segment flags/reserved')
    require(crc32c(data[:156]) == number(data, 156, 'I'), 'segment CRC')
    result = dict(identities=ids(data), partition=number(data,80,'i'), epoch=number(data,84,'i'),
                  generation=number(data,88,'Q'), base=number(data,96,'q'),
                  predecessor=number(data,104,'Q'), predecessor_c=number(data,112,'q'))
    require(result['partition'] >= 0 and result['epoch'] >= 0 and result['generation'] > 0,
            'segment identity/generation/epoch')
    require(result['base'] >= 0 and result['predecessor_c'] == result['base'], 'segment predecessor frontier')
    require(result['predecessor'] < result['generation'], 'segment predecessor generation')
    require(result['predecessor'] != 0 or result['base'] == 0, 'fresh segment frontier')
    return result

def command(data):
    require(len(data) >= 4, 'command truncated')
    kind, version = number(data,0,'H'), number(data,2,'H')
    require(version == 1, 'command version')
    widths = {1:24, 2:40, 3:48}
    require(kind in widths and len(data) == widths[kind], 'command kind/width')
    if kind == 1:
        result = dict(kind=kind, epoch=number(data,4,'i'), start=number(data,8,'q'), revision=number(data,16,'Q'))
        require(result['epoch'] >= 0 and result['start'] >= 0 and result['revision'] > 0, 'EpochStart values')
    else:
        require(number(data,14,'H') == 0, 'producer command reserved')
        result = dict(kind=kind, producer=number(data,4,'q'), epoch=number(data,12,'h'))
        require(result['producer'] >= 0 and result['epoch'] >= 0, 'producer identity/epoch')
        if kind == 2:
            result.update(last=number(data,16,'q'), activity=number(data,24,'Q'), time=number(data,32,'q'))
            require(result['last'] >= 0 and result['activity'] > 0, 'expiry expected state')
        else:
            result.update(base=number(data,16,'q'), last=number(data,24,'q'), activity=number(data,32,'Q'), time=number(data,40,'q'))
            require(0 <= result['base'] <= result['last'] and result['activity'] > 0, 'activity state')
    return result

def seal(data):
    require(len(data) == 72, 'seal width')
    require(data[28:32] == bytes(4) and data[60:64] == bytes(4) and data[68:72] == bytes(4), 'seal reserved')
    result = dict(sequence=number(data,0,'Q'), previous_end=number(data,8,'Q'), first_ordinal=number(data,16,'Q'),
                  count=number(data,24,'I'), previous_c=number(data,32,'q'), next_c=number(data,40,'q'),
                  end=number(data,48,'Q'), epoch=number(data,56,'i'), rolling_crc=number(data,64,'I'))
    require(result['sequence'] > 0 and 0 < result['count'] <= MAX_FRAMES, 'seal sequence/count')
    require(result['previous_end'] >= 160 and result['end'] >= result['previous_end'] + result['count'] * 56 + 104, 'seal positions')
    require(result['end'] <= 2**64-1 and result['first_ordinal'] + result['count'] <= 2**64-1, 'seal arithmetic overflow')
    require(0 <= result['previous_c'] <= result['next_c'] and result['epoch'] >= 0, 'seal frontier/epoch')
    return result

def frame_header(data):
    require(len(data) >= 32, 'frame truncated')
    require(data[:4] == b'KFR1' and number(data,6,'H') == 1, 'frame magic/version')
    length=number(data,8,'Q');kind=number(data,4,'H')
    require(length <= MAX_FRAME, 'frame bound/length')
    require(data[28:32] == bytes(4), 'frame reserved')
    require(kind in (1,2,3), 'frame kind')
    require((kind==1 and length>=61) or (kind==2 and length in (24,40,48)) or
            (kind==3 and length==72), 'frame kind-specific length')
    return kind,length

def frame(data):
    kind,length=frame_header(data)
    require(len(data) == 32 + length, 'frame bound/length')
    require(crc32c(data[:24] + data[28:]) == number(data,24,'I'), 'frame CRC')
    require(kind in (2,3), 'native Kafka frame unsupported by this envelope-only oracle')
    payload = data[32:]
    decoded = command(payload) if kind == 2 else seal(payload)
    return dict(kind=kind, ordinal=number(data,16,'Q'), payload=decoded)


def native_header(data, stored=True):
    """Header/CRC checks only; this does NOT validate/decompress Kafka records."""
    require(61 <= len(data) <= MAX_FRAME, 'native length bound')
    def be(offset, code): return struct.unpack_from('>' + code, data, offset)[0]
    require(be(8,'i') == len(data)-12 and data[16] == 2, 'native length/magic')
    require(be(17,'I') == crc32c(data[21:]), 'native CRC')
    attributes=be(21,'h'); count=be(57,'i'); delta=be(23,'i')
    require(attributes in (0,3), 'native unsupported attributes/compression')
    require(0 < count <= 65536 and delta == count-1, 'native count/delta')
    pid, producer_epoch, first=be(43,'q'),be(51,'h'),be(53,'i')
    require((pid == producer_epoch == first == -1) or
            (pid >= 0 and producer_epoch >= 0 and first >= 0), 'native producer triple')
    base,epoch=be(0,'q'),be(12,'i')
    if stored:
        require(base >= 0 and epoch >= 0 and base+count <= 2**63-1,
                'native assigned offset/epoch/frontier')
    return dict(base=base, epoch=epoch, count=count, last=base+delta,
                next_c=base+count, attributes=attributes, producer=pid,
                producer_epoch=producer_epoch, first_sequence=first,
                last_sequence=(first+delta) % (2**31) if pid >= 0 else -1,
                base_timestamp=be(27,'q'), max_timestamp=be(35,'q'),
                body_sha256=hashlib.sha256(data[61:]).hexdigest(),
                qualification='header and CRC only; independent record decode required')


def native_source_key(data):
    # Only broker assignment fields may differ: offset, leader epoch, CRC, max time.
    return hashlib.sha256(data[8:12]+data[16:17]+data[21:35]+data[43:]).digest()


def native_assignment(data, original, reference):
    """Bind assigned bytes to one exact client source decoded independently by Java.

    reference is one valid[] entry from java-decoder-evidence.json, not a receipt
    of storage durability. No compressed-record interpretation happens here.
    """
    source=native_header(original, stored=False); assigned=native_header(data)
    require(hashlib.sha256(original).hexdigest() == reference['source_sha256'],
            'native independent source hash')
    decoded=reference['decoded_original']; records=decoded['records']
    require(len(records) == source['count'], 'native independent record count')
    require(decoded['base_offset'] == source['base'] and
            decoded['leader_epoch'] == source['epoch'] and
            decoded['producer_id'] == source['producer'] and
            decoded['producer_epoch'] == source['producer_epoch'] and
            decoded['base_sequence'] == source['first_sequence'] and
            decoded['last_sequence'] == source['last_sequence'],
            'native independent header binding')
    require(bool(records) and decoded['max_timestamp'] == max(r['timestamp'] for r in records),
            'native independent actual timestamp')
    require(len(data) == len(original) and native_source_key(data) == native_source_key(original),
            'native unchanged source fields/body')
    # Compare bytes as well as the indexing hash; no digest-only source substitution.
    require(data[8:12] == original[8:12] and data[16:17] == original[16:17]
            and data[21:35] == original[21:35] and data[43:] == original[43:],
            'native unchanged source fields/body')
    require(assigned['max_timestamp'] == decoded['max_timestamp'],
            'native canonical actual max timestamp')
    assigned['qualification']='exact client source plus separate independent Java decode evidence'
    return assigned


class NativeReferences:
    """Finite, independently decoded original sources; no production-codec imports."""
    def __init__(self, entries):
        require(0 < len(entries) <= MAX_FRAMES, 'native source inventory bound')
        self.entries={}
        for original,reference in entries:
            native_header(original, stored=False)
            require(hashlib.sha256(original).hexdigest() == reference['source_sha256'],
                    'native independent source hash')
            key=native_source_key(original)
            if key in self.entries:
                previous,old_reference=self.entries[key]
                require(previous == original and old_reference['decoded_original']==reference['decoded_original'],
                        'ambiguous native source inventory')
            self.entries[key]=(bytes(original),copy.deepcopy(reference))

    def validate(self, data):
        native_header(data)
        require(native_source_key(data) in self.entries, 'native unqualified source/body')
        return native_assignment(data,*self.entries[native_source_key(data)])



def producer_state(state, pid):
    """Validate the entire fixed-five checkpoint/reducer input before applying it."""
    require(state['producer']==pid and pid>=0 and 0<=state['epoch']<=32767 and
            0<=state['next_sequence']<2**31 and 0<state['activity']<=2**64-1
            and 0<len(state['retries'])<=5, 'producer state identity/bounds')
    previous=None
    for retry in state['retries']:
        first,last=retry['first_sequence'],retry['last_sequence']
        base,end=retry['base_offset'],retry['last_offset']
        require(0<=first<2**31 and 0<=last<2**31 and 0<=base<=end<2**63-1
                and end-base<65536 and (last-first)%(2**31)==end-base,
                'producer state retry width')
        require(previous is None or (base>previous['last_offset'] and
                first==(previous['last_sequence']+1)%(2**31)), 'producer state retry order')
        previous=retry
    require(state['next_sequence']==(previous['last_sequence']+1)%(2**31),
            'producer state next sequence')
    return state

def producer_reduce(state, batch, broker_time):
    """Independent sequence/epoch/retry model, returns new state or old receipt.

    An exact retained sequence range is a duplicate regardless of valid changed
    content; such a result must never become another native journal frame.
    """
    pid=batch['producer']; epoch=batch['producer_epoch']; first=batch['first_sequence']
    count=batch['count']; base=batch['base']; stamp=batch['max_timestamp']
    require(0 <= pid <= 2**63-1 and 0 <= epoch <= 32767 and 0 <= first < 2**31
            and -(2**63) <= stamp < 2**63 and -(2**63) <= broker_time < 2**63
            and 0 < count <= 65536 and 0 <= base and base+count <= 2**63-1,
            'producer batch values')
    last_sequence=(first+count-1) % (2**31)
    if state is not None:
        producer_state(state,pid)
        require(epoch >= state['epoch'], 'producer fenced epoch')
        if epoch == state['epoch']:
            for retry in state['retries']:
                if (retry['first_sequence'],retry['last_sequence']) == (first,last_sequence):
                    return dict(kind='duplicate', receipt=copy.deepcopy(retry))
            require(first == state['next_sequence'], 'producer out-of-order sequence')
        else:
            require(first == 0, 'producer higher epoch requires sequence zero')
        require(broker_time >= state['time'] and base > state['retries'][-1]['last_offset'],
                'producer offset/time regression')
    revision=1 if state is None else state['activity']+1
    require(revision <= 2**64-1, 'producer activity exhausted')
    retry=dict(first_sequence=first,last_sequence=last_sequence,base_offset=base,
               last_offset=base+count-1,max_timestamp=stamp)
    retries=copy.deepcopy(state['retries']) if state is not None and epoch == state['epoch'] else []
    retries=(retries+[retry])[-5:]
    after=dict(producer=pid,epoch=epoch,next_sequence=(last_sequence+1)%(2**31),
               time=broker_time,activity=revision,retries=retries)
    activity=dict(kind=3,producer=pid,epoch=epoch,base=base,last=base+count-1,
                  activity=revision,time=broker_time)
    return dict(kind='new', state=after, activity=activity)


def native_stream(data, references):
    """Fresh-segment replay using exact independent source qualification."""
    return _native_segment(data, references, None)


def native_segment_chain(journals, references):
    """Replay a bounded complete retained chain from fresh generation; no seed authority.

    Prior producer/epoch/sequence state comes exclusively from actual preceding
    source replay. This byte verifier proves neither acknowledgments nor fsync.
    """
    return _native_chain(journals,references,False)


def native_inventory_chain(journals, references):
    """Complete retained chain; only final Active may be exactly header-only."""
    return _native_chain(journals,references,True)


def _native_chain(journals, references, allow_final_header):
    require(isinstance(journals,(list,tuple)) and 0<len(journals)<=512,
            'native chain inventory bound')
    require(sum(len(raw) for raw in journals)<=MAX_PAYLOAD, 'native chain aggregate bound')
    result=[]; prior=None;retained_cells=0
    for index,raw in enumerate(journals):
        current=_native_segment(raw,references,prior,4096)
        require(current['truncate_to'] is None and (current['groups'] or
                (allow_final_header and index==len(journals)-1 and len(raw)==160)),
                'native chain requires complete nonempty sealed sources')
        retained_cells+=len(current['groups'])+len(current['epochs'])+sum(1+len(row['retries']) for row in current['producers'].values())
        require(retained_cells<=131072, 'native chain retained replay-cell bound')
        result.append(current); prior=current
    return result


def native_segment_prefix(journals, index, position, references):
    """Exact selected-source prefix seeded only by complete preceding sources."""
    require(isinstance(journals,(list,tuple)) and 0<len(journals)<=512 and
            0<=index<len(journals), 'native prefix inventory bound')
    require(sum(len(raw) for raw in journals)<=MAX_PAYLOAD, 'native prefix aggregate bound')
    require(160<=position<=len(journals[index]), 'native prefix extent')
    preceding=native_segment_chain(journals[:index],references) if index else []
    return _native_segment(journals[index][:position],references,preceding[-1] if preceding else None,4096)


def _native_segment(data, references, prior, group_limit=None):
    require(isinstance(references,NativeReferences), 'native record qualification required')
    require(160 <= len(data) <= MAX_PAYLOAD, 'stream input bound')
    header=segment(data[:160])
    position=previous_end=160;ordinal=0;groups=[];group=[];pending=None
    if prior is None:
        require(header['predecessor']==0, 'native rolled source unsupported')
        sequence=0;frontier=header['base'];epoch=header['epoch']
        producers={};durable_time=0;epochs=[]
    else:
        previous=prior['header']
        require(header['identities']==previous['identities'] and
                header['partition']==previous['partition'] and
                header['predecessor']==previous['generation'] and
                header['generation']>previous['generation'] and
                header['base']==header['predecessor_c']==prior['c'] and
                header['epoch']>=prior['epoch'], 'native source predecessor binding')
        sequence=prior['groups'][-1]['sequence'];frontier=prior['c'];epoch=prior['epoch']
        producers=copy.deepcopy(prior['producers']);durable_time=prior['time']
        epochs=copy.deepcopy(prior['epochs'])
    staged_producers=copy.deepcopy(producers);staged_time=durable_time
    staged_frontier=frontier;staged_epoch=epoch;staged_epochs=copy.deepcopy(epochs)
    while position < len(data):
        if len(data)-position < 32:
            break
        kind,length=frame_header(data[position:position+32]);end=position+32+length
        if end > len(data): break
        raw=data[position:end]
        require(crc32c(raw[:24]+raw[28:]) == number(raw,24,'I'), 'frame CRC')
        require(number(raw,16,'Q') == ordinal and ordinal < 2**64-1, 'frame ordinal gap/overflow')
        ordinal+=1
        if kind == 3:
            require(pending is None, 'native missing activity companion')
            s=seal(raw[32:])
            require(s['sequence']==sequence+1 and s['previous_end']==previous_end and s['end']==end,
                    'seal position/sequence chain')
            require(s['count']==len(group) and s['first_ordinal']==ordinal-len(group)-1,
                    'seal frame count/ordinal')
            require(s['previous_c']==frontier and s['next_c']==staged_frontier and s['epoch']==staged_epoch and s['epoch']>=header['epoch'],
                    'seal C/epoch chain')
            require(s['rolling_crc']==crc32c(b''.join(group)), 'group rolling CRC')
            producers=copy.deepcopy(staged_producers);durable_time=staged_time
            frontier=staged_frontier;epoch=staged_epoch;epochs=copy.deepcopy(staged_epochs)
            require(group_limit is None or len(groups)<group_limit, 'native chain per-source group bound')
            groups.append(s);previous_end=end;sequence=s['sequence'];group=[]
        else:
            require(len(group)<MAX_FRAMES, 'group frame-count bound')
            if kind == 1:
                require(pending is None, 'native missing immediate activity companion')
                b=references.validate(raw[32:])
                require(staged_epochs and b['base']==staged_frontier and b['epoch']==staged_epoch and b['epoch']>=header['epoch'],
                        'native assigned frontier/leader epoch')
                staged_frontier=b['next_c']
                if b['producer'] >= 0: pending=b
            else:
                c=command(raw[32:])
                if pending is not None:
                    require(c['kind']==3 and c['time']>=staged_time, 'native immediate activity/time')
                    reduced=producer_reduce(staged_producers.get(pending['producer']),pending,c['time'])
                    require(reduced['kind']=='new' and reduced['activity']==c,
                            'native activity pairing or duplicate journal append')
                    require(pending['producer'] in staged_producers or len(staged_producers)<4096,
                            'producer inventory bound')
                    staged_producers[pending['producer']]=reduced['state'];staged_time=c['time'];pending=None
                elif c['kind']==1:
                    require(c['start']==staged_frontier and c['epoch']>=staged_epoch
                            and (not staged_epochs or c['epoch']>staged_epoch), 'EpochStart chain')
                    staged_epoch=c['epoch']
                    projection=[e for e in staged_epochs if e[1]<c['start']]+[(c['epoch'],c['start'])]
                    require(len(projection)<=4096 and all(projection[i][0]>projection[i-1][0]
                            and projection[i][1]>projection[i-1][1] for i in range(1,len(projection))),
                            'epoch projection order/bound')
                    staged_epochs=projection
                elif c['kind']==2:
                    state=staged_producers.get(c['producer'])
                    require(state is not None and (c['epoch'],c['last'],c['activity']) ==
                            (state['epoch'],state['retries'][-1]['last_offset'],state['activity'])
                            and c['time']>=staged_time and c['time']>=state['time'],
                            'producer expiry expected state/time')
                    del staged_producers[c['producer']];staged_time=c['time']
                else:
                    raise Invalid('native extra activity companion')
            group.append(raw)
        position=end
    return dict(header=header,groups=groups,c=frontier,epoch=epoch,epochs=epochs,
                producers=producers,time=durable_time,truncate_to=previous_end if position<len(data) or group else None,
                reason='complete sealed prefix' if position==len(data) and not group else 'unsealed/incomplete tail',
                record_validation='separate exact-source Java decoder evidence required')

def fields(data, required_ids):
    require(len(data) <= MAX_PAYLOAD, 'TLV input bound')
    position, previous, result = 0, 0, {}
    while position < len(data):
        require(len(data) - position >= 8, 'TLV truncated header')
        key, flags, length = struct.unpack_from('<HHI', data, position)
        require(key > previous and flags in (0,1), 'TLV order/flags')
        previous = key; position += 8
        require(length <= len(data) - position, 'TLV length')
        value = data[position:position+length]; position += length
        if key in required_ids:
            require(flags == 1, 'required field optional')
            result[key] = value
        else:
            require(flags == 0, 'unknown required field')
    require(set(result) == set(required_ids), 'missing required field')
    return result

def checkpoint_payload(data):
    f=fields(data,range(1,8))
    require([len(f[x]) for x in (1,2,3,7)] == [8,8,24,8], 'checkpoint scalar widths')
    l,c=number(f[1],0,'q'),number(f[2],0,'q')
    generation,sequence,position=struct.unpack('<QQQ',f[3])
    require(0 <= l <= c and generation>0 and position>=160, 'checkpoint anchors')
    require((sequence==0 and position==160 and c==0) or (sequence>0 and position>=320), 'checkpoint source position')
    epochs=[];count=number(f[4],0,'I')
    require(count<=4096 and len(f[4])==4+count*12, 'epoch array count/length')
    for offset in range(4,len(f[4]),12):
        epoch,start=struct.unpack_from('<iq',f[4],offset)
        require(epoch>=0 and 0<=start<=c, 'epoch values')
        require(not epochs or (epoch>epochs[-1][0] and start>epochs[-1][1]), 'epoch history order')
        epochs.append((epoch,start))
    require(c==0 or bool(epochs), 'nonempty checkpoint needs epoch history')
    require(not epochs or epochs[0][1]<=l,'checkpoint epoch L anchor')
    producers=[];count=number(f[5],0,'I');pos=4
    require(count<=4096 and count*36<=len(f[5])-4, 'producer count/length')
    durable_time=number(f[7],0,'q')
    for _ in range(count):
        require(len(f[5])-pos>=36, 'producer prefix truncated')
        pid,epoch,reserved,next_seq,time,revision,retry_count=struct.unpack_from('<qhHiqQI',f[5],pos);pos+=36
        require(pid>=0 and epoch>=0 and reserved==0 and next_seq>=0 and revision>0, 'producer prefix values')
        require(not producers or pid>producers[-1]['pid'], 'producer PID order')
        require(time<=durable_time, 'producer time ahead of durable watermark')
        require(0<retry_count<=5 and retry_count*32<=len(f[5])-pos, 'producer retry count/length')
        retries=[]
        for _ in range(retry_count):
            first,last,base,end,stamp=struct.unpack_from('<iiqqq',f[5],pos);pos+=32
            require(first>=0 and last>=0 and 0<=base<=end<c, 'retry range values')
            require(((last-first) % (2**31))+1 == end-base+1, 'retry modular sequence/offset width')
            require(not retries or (base>retries[-1]['last_offset'] and first==(retries[-1]['last_sequence']+1)%(2**31)), 'retry recency order')
            retries.append(dict(first_sequence=first,last_sequence=last,base_offset=base,last_offset=end,max_timestamp=stamp))
        require(next_seq==(retries[-1]['last_sequence']+1)%(2**31), 'producer next sequence')
        producers.append(dict(pid=pid,epoch=epoch,next_sequence=next_seq,time=time,activity=revision,retries=retries))
    require(pos==len(f[5]), 'producer array trailing bytes')
    require(sequence>0 or (not epochs and not producers),'fresh checkpoint cannot contain committed history')
    coordinator=None
    if f[6]:
        coordinator=coordinator_snapshot(f[6])
        require(coordinator[0]==c-1,'coordinator checkpoint command frontier')
    return dict(l=l,c=c,source=generation,sequence=sequence,position=position,time=durable_time,epochs=epochs,producers=producers,coordinator=coordinator)

def partition_state_payload(data):
    f=fields(data,range(1,9))
    require([len(f[x]) for x in (1,2,3,5,6,7)]==[8,8,8,64,16,8], 'partition state scalar widths')
    high,l,active=number(f[1],0,'Q'),number(f[2],0,'q'),number(f[3],0,'Q')
    require(high>0 and l>=0 and 0<=active<=high and f[6]!=bytes(16) and number(f[7],0,'Q')>0, 'partition state values')
    count=number(f[4],0,'I')
    require(0<count<=512 and len(f[4])==4+count*48, 'inventory count/width')
    inventory=[]
    for pos in range(4,len(f[4]),48):
        generation,base,status,terminal,end,sequence=struct.unpack_from('<QqB7xqQQ',f[4],pos)
        require(f[4][pos+17:pos+24]==bytes(7), 'inventory reserved')
        require(0<generation<=high and base>=0 and status in (1,2,3), 'inventory values')
        require(not inventory or (generation>inventory[-1]['generation'] and base>=inventory[-1]['base']), 'inventory generation/base order')
        require((status in (1,2) and terminal==-1 and end==sequence==0) or
                (status==3 and terminal>=base and end>=320 and sequence>0), 'inventory terminal fields')
        inventory.append(dict(generation=generation,base=base,status=status,terminal_c=terminal,end=end,sequence=sequence))
    ref_generation,ref_c,ref_sequence,ref_position=struct.unpack_from('<QqQQ',f[5])
    require(0<ref_generation<=high and ref_c>=l and ref_position>=160, 'checkpoint reference values')
    require((ref_sequence==0 and ref_position==160 and ref_c==0) or (ref_sequence>0 and ref_position>=320), 'checkpoint reference anchors')
    require(ref_generation not in [e['generation'] for e in inventory], 'checkpoint/segment generation reuse')
    # Inventory describes one contiguous retained segment chain, not independent
    # filenames. Older sealed members cannot overlap or leave a gap at the next base.
    for previous, successor in zip(inventory, inventory[1:]):
        require(previous['status']==3 and previous['terminal_c']==successor['base'],
                'inventory predecessor terminal/base chain')
        if successor['status']==3:
            require(previous['sequence']<successor['sequence'], 'inventory terminal sequence chain')
    require(inventory[0]['base']<=l, 'inventory retained L anchor')
    preparing=[e for e in inventory if e['status']==1]
    active_entries=[e for e in inventory if e['status']==2]
    pending=None
    if f[8]:
        require(len(f[8])==48, 'pending roll tuple width')
        operation=f[8][:16].hex()
        old_generation,new_generation,base,predecessor_c=struct.unpack_from('<QQqq',f[8],16)
        require(operation!='00'*16 and 0<old_generation<new_generation<=high and
                0<=base==predecessor_c, 'pending roll values')
        require(active==0 and not active_entries and len(preparing)==1 and len(inventory)>=2,
                'pending roll active/preparing triad')
        old,new=inventory[-2:]
        require(old['generation']==old_generation and old['status']==3 and
                old['terminal_c']==predecessor_c and old['terminal_c']>=ref_c and
                old['sequence']>=ref_sequence and
                new['generation']==new_generation and new['status']==1 and new['base']==base,
                'pending roll exact predecessor/successor')
        pending=dict(operation=operation,old_generation=old_generation,new_generation=new_generation,
                     successor_base=base,predecessor_c=predecessor_c)
    else:
        require(active>0 and len(active_entries)==1 and not preparing and
                inventory[-1]['generation']==active and inventory[-1]['status']==2,
                'active inventory binding')
    result=dict(high_water=high,l=l,active=active,inventory=inventory,checkpoint_generation=ref_generation,
                checkpoint_c=ref_c,checkpoint_sequence=ref_sequence,checkpoint_position=ref_position,checkpoint_sha256=f[5][32:].hex())
    # Preserve the existing stable shape for old active-state/checkpoint oracles.
    if pending is not None:result['pending_roll']=pending
    return result

def snapshot(data):
    require(112 <= len(data) <= 112+MAX_PAYLOAD, 'snapshot input bound')
    require(data[:8] == b'KASCCKP1', 'only checkpoint snapshot qualified')
    require(number(data,8,'H') == 1 and number(data,10,'H') == 112, 'snapshot version/length')
    require(data[12:16] == bytes(4) and data[84:88] == bytes(4), 'snapshot flags/reserved')
    require(crc32c(data[:108]) == number(data,108,'I'), 'snapshot header CRC')
    length = number(data,96,'Q')
    require(length <= MAX_PAYLOAD and length == len(data)-112, 'snapshot payload length')
    require(crc32c(data[112:]) == number(data,104,'I'), 'snapshot payload CRC')
    require(number(data,80,'i') >= 0 and number(data,88,'Q') > 0, 'snapshot partition/revision')
    return dict(identities=ids(data), partition=number(data,80,'i'), revision=number(data,88,'Q'),
                sha256=hashlib.sha256(data).hexdigest(), checkpoint=checkpoint_payload(data[112:]))

def stream(data):
    require(160 <= len(data) <= MAX_PAYLOAD, 'stream input bound')
    header = segment(data[:160]); require(header['predecessor'] == 0, 'rolled segment needs prior sequence/state: unsupported'); position=160; ordinal=0; previous_end=160; sequence=0
    frontier=header['base']; epoch=header['epoch']; group=[]; groups=[]
    while position < len(data):
        if len(data)-position < 32:
            return dict(header=header,groups=groups,truncate_to=previous_end,reason='incomplete frame header')
        kind,length=frame_header(data[position:position+32])
        end=position+32+length
        if end > len(data):
            return dict(header=header,groups=groups,truncate_to=previous_end,reason='incomplete frame payload')
        raw=data[position:end]; decoded=frame(raw)
        require(decoded['ordinal']==ordinal, 'frame ordinal gap'); ordinal += 1
        if decoded['kind']==2:
            cmd=decoded['payload']
            require(cmd['kind']==1, 'producer commands require independently validated companion native batch/state')
            require(cmd['start']==frontier and cmd['epoch'] >= epoch, 'EpochStart chain')
            require(len(group) < MAX_FRAMES, 'group frame-count bound')
            epoch=cmd['epoch'];group.append(raw)
        else:
            s=decoded['payload']
            require(s['sequence']==sequence+1 and s['previous_end']==previous_end and s['end']==end, 'seal position/sequence chain')
            require(s['count']==len(group) and s['first_ordinal']==ordinal-len(group)-1, 'seal frame count/ordinal')
            require(s['previous_c']==s['next_c']==frontier and s['epoch']==epoch, 'seal C/epoch chain')
            require(s['rolling_crc']==crc32c(b''.join(group)), 'group rolling CRC')
            groups.append(s);previous_end=end;sequence=s['sequence'];group=[]
        position=end
    return dict(header=header,groups=groups,truncate_to=previous_end if group else None,
                reason='valid unsealed frames' if group else 'complete sealed prefix')

# Declarative independent coordinator schemas: every state value is typed.
SCHEMAS={
 'generation':['i','i','B','i','uuid','q'],
 'group':['i','B','bool','?str','?str','?str','members','?q','Q','uuid','q'],
 'member':['str','?str','i','i','protocols','bytes','bytes'],
 'protocol':['str','bytes','I'],
 'offset':['B','?q','?i','?metadata','Q','?q','uuid','?q'],
 'fence':['uuid','Q','Q','q','bool','Q','Q','Q','q','q'],
 'issued':['str','i','i','i','i'],
 'completed':['str','i','group'], 'terminal':['str','i','group'],
 'commit':['str','uuid','i','Q','offset','Q','bool','?str'],
 'expiry':['str','uuid','i','Q','q','Q','q','offset'],
 'fence_command':['uuid','Q','Q','Q','bool'],
}

class Cursor:
    def __init__(self,data):self.data=data;self.pos=0
    def take(self,n):
        require(0<=n<=len(self.data)-self.pos,'nested length/truncation')
        value=self.data[self.pos:self.pos+n];self.pos+=n;return value
    def scalar(self,code):return struct.unpack('<'+code,self.take(struct.calcsize('<'+code)))[0]
    def end(self):require(self.pos==len(self.data),'nested trailing bytes')

def typed_value(kind,data):
    cur=Cursor(data)
    if kind.startswith('?'):
        flag=cur.scalar('B');require(flag in (0,1),'nullable tag')
        value=typed_value(kind[1:],cur.take(len(data)-1)) if flag else None
        cur.end();return value
    if kind in ('B','i','q','Q','I'):
        value=cur.scalar(kind)
    elif kind=='uuid':
        value=cur.take(16);require(value!=bytes(16),'zero UUID')
    elif kind=='bool':
        value=cur.scalar('B');require(value in (0,1),'boolean tag');value=bool(value)
    elif kind in ('str','bytes','metadata'):
        length=cur.scalar('I');cap=32767 if kind=='str' else 4096 if kind=='metadata' else MAX_PAYLOAD
        require(length<=cap,'string/vector bound');raw=cur.take(length)
        if kind=='str':
            try:value=raw.decode('utf-8')
            except UnicodeDecodeError as error:raise Invalid('invalid UTF8') from error
        else:value=raw
    elif kind in ('members','protocols'):
        count=cur.scalar('I');require(count*8<=len(data)-4 and (kind!='members' or count<=64),'nested collection count')
        element='member' if kind=='members' else 'protocol';value=[]
        for _ in range(count):value.append(typed_record(element,cur.take(cur.scalar('I'))))
    elif kind in SCHEMAS:
        value=typed_record(kind,data);cur.take(len(data))
    else:raise Invalid('unrecognized oracle schema')
    cur.end();return value

def typed_record(kind,data):
    require(len(data)<=MAX_PAYLOAD and data[:4]==b'\x01\x00\x00\x00','nested version/reserved')
    schema=SCHEMAS[kind];raw=fields(data[4:],range(1,len(schema)+1))
    value={i:typed_value(shape,raw[i]) for i,shape in enumerate(schema,1)}
    if kind=='generation':
        require(-1<=value[2]<=value[1] and value[3] in (1,2,3) and value[4]>=0,'generation floors/status/timeout')
    elif kind=='group':
        require(value[1]>=-1 and value[2] in (1,2,3) and value[9]>0,'group generation/status/revision')
        names=[m[1] for m in value[7]];require(names==sorted(set(names)),'member identity order')
        if value[2]==2:
            require(value[3] and value[4] is not None and value[5] is not None and value[6] in names and value[8] is None and names,'Stable group state')
            require(value[1]>=0,'Stable generation')
            require(all(any(p[1]==value[5] and p[2]==m[6] for p in m[5]) for m in value[7]),'selected protocol/subscription mismatch')
        else:require(not names and value[5] is None and value[6] is None and value[8] is not None,'terminal group state')
        require(value[3] or (value[4] is None and value[1]<0),'unmanaged protocol/generation history')
    elif kind=='member':
        require(value[2] is None and value[3]>0 and value[4]>0,'member static/timeouts')
        require(value[5] and [p[1] for p in value[5]]==sorted({p[1] for p in value[5]}),'member protocol canonical names')
        require(sorted(p[3] for p in value[5])==list(range(len(value[5]))),'protocol preference permutation')
    elif kind=='protocol':
        require(value[1]!='','empty protocol name')
    elif kind=='offset':
        require(value[1] in (1,2) and value[5]>0,'offset status/version')
        if value[1]==1:require(value[2] is not None and value[3] is not None and value[3]>=-1 and value[6] is not None and value[8] is None,'Live offset nullability')
        else:require(all(value[i] is None for i in (2,3,4,6)) and value[8] is not None,'Expired offset nullability')
    elif kind=='fence':
        require(all(value[i]>0 for i in (2,3,6,7)) and value[8]>=320 and value[9]>=0 and value[10]>value[9],'fence receipt/version')
    return value

def coordinator_key(data):
    cur=Cursor(data);require(cur.scalar('H')==1,'key version');kind=cur.scalar('H')
    require(kind in (1,2,3,4),'key type')
    if kind==4:group=None
    else:
        length=cur.scalar('I');require(length<=32767,'GroupId bound')
        try:group=cur.take(length).decode('utf-8')
        except UnicodeDecodeError as error:raise Invalid('GroupId UTF8') from error
    topic=cur.take(16) if kind in (3,4) else None
    require(topic is None or topic!=bytes(16),'key TopicId')
    partition=cur.scalar('i') if kind==3 else None
    require(partition is None or partition>=0,'key partition');cur.end()
    return kind,group,topic,partition

def key_bytes(kind,group=None,topic=None,partition=None):
    # Key construction for independent replay only; never regenerates golden values.
    result=struct.pack('<HH',1,kind)
    if kind!=4:
        raw=group.encode('utf-8');result+=struct.pack('<I',len(raw))+raw
    if kind in (3,4):result+=topic
    if kind==3:result+=struct.pack('<i',partition)
    coordinator_key(result);return result

def coordinator_snapshot(data):
    require(16<=len(data)<=MAX_PAYLOAD,'coordinator snapshot bound')
    cur=Cursor(data);require(cur.scalar('H')==1 and cur.scalar('H')==0,'coordinator snapshot version/reserved')
    offset=cur.scalar('q');count=cur.scalar('I')
    require(offset>=-1 and count<=66688 and count*16<=len(data)-16,'snapshot offset/count')
    result={};previous=None;counters={1:0,2:0,3:0,4:0};members=0
    for _ in range(count):
        key=cur.take(cur.scalar('I'));kind,group,topic,partition=coordinator_key(key)
        require(previous is None or key>previous,'snapshot key order/duplicate');previous=key
        counters[kind]+=1;require(counters[kind]<={1:64,2:64,3:65536,4:1024}[kind],'snapshot identity cap')
        value=typed_record({1:'generation',2:'group',3:'offset',4:'fence'}[kind],cur.take(cur.scalar('I')))
        if kind==2:
            members+=len(value[7]);require(members<=1024,'global member cap')
        result[key]=value
    cur.end()
    for key,value in result.items():
        kind,group,_,_=coordinator_key(key)
        if kind in (1,2):
            partner=result.get(key_bytes(3-kind,group));require(partner is not None,'missing group partner')
            gen,state=(value,partner) if kind==1 else (partner,value)
            require(gen[2]==state[1] and gen[3]==state[2],'group partner completed floors/status')
            require(gen[4]>0 or (gen[1]==gen[2]==-1 and not state[3] and state[2] in (1,3)),'group timeout/classification')
        elif kind==3:
            require(key_bytes(1,group) in result and key_bytes(2,group) in result,'offset missing group partners')
        elif kind==4:require(value[9]<=offset and value[10]<=offset+1,'fence receipt beyond snapshot frontier')
    return offset,result

def coordinator_command(data,outer_key=None):
    require(32<=len(data)<=1024*1024,'coordinator command bound')
    cur=Cursor(data);require(cur.scalar('H')==1,'command version');kind=cur.scalar('H')
    require(kind in range(1,7),'command type');operation=cur.take(16);require(operation!=bytes(16),'command operation')
    time=cur.scalar('q');count=cur.scalar('I')
    require((count==1 if kind in (1,2,3,6) else 1<=count<=65536) and count*8<=len(data)-32,'command entry count')
    name={1:'issued',2:'completed',3:'terminal',4:'commit',5:'expiry',6:'fence_command'}[kind]
    entries=[typed_record(name,cur.take(cur.scalar('I'))) for _ in range(count)];cur.end()
    if kind in (4,5):
        keys=[key_bytes(3,e[1],e[2],e[3]) for e in entries]
        require(keys==sorted(set(keys)) and len({e[1] for e in entries})==1,'offset vector order/duplicate/mixed group')
    for e in entries:
        if kind==1:
            require(-1<=e[3]<=e[2] and e[4]>e[2] and e[4]>=0 and e[5]>0,'issued static floors/timeout')
        elif kind in (2,3):
            state=e[3]
            require(e[2]==state[1] and state[10]==operation and state[11]==time,'group command static generation/header')
            require(state[2]==2 if kind==2 else state[2] in (1,3),'group command status')
            if kind==3:require(state[8]==time,'terminal assigned empty time')
        elif kind in (4,5):
            require(e[3]>=0 and e[4]<2**64-1,'offset partition/version')
            value=e[5] if kind==4 else e[8]
            require(value[5]==e[4]+1 and value[7]==operation,'offset static version/operation')
            if kind==4:require(value[1]==1 and value[6]==time,'commit static time/status')
            else:require(value[1]==2 and value[8]==time==e[7],'expiry static time/status')
        else:require(e[2]>0 and e[3]<2**64-1 and e[4]==e[3]+1,'fence static version/revision')
    if outer_key is not None:
        k,g,t,_=coordinator_key(outer_key)
        require(k==(4 if kind==6 else 1 if kind==1 else 2),'command key type')
        require((t==entries[0][1]) if kind==6 else (g==entries[0][1]),'command key identity')
    return dict(kind=kind,operation=operation,time=time,entries=entries)

class CoordinatorModel:
    """Independent normalized journal application; no clock or production imports."""
    def __init__(self,snapshot_data=None):
        self.offset,self.values=coordinator_snapshot(snapshot_data) if snapshot_data is not None else (-1,{})
    def apply(self,data,receipt,outer_key=None):
        from copy import deepcopy
        cmd=coordinator_command(data,outer_key);kind=cmd['kind'];operation=cmd['operation'];time=cmd['time']
        require(receipt['offset']==self.offset+1 and receipt['generation']>0 and receipt['sequence']>0 and receipt['end']>=320 and receipt['c']>receipt['offset'],'journal receipt chain')
        values=deepcopy(self.values)
        for e in cmd['entries']:
            if kind!=6:
                group=e[1];gk,sk=key_bytes(1,group),key_bytes(2,group)
                gen,state=values.get(gk),values.get(sk);fresh_initial=gk not in self.values
                require((gen is None)==(state is None),'partial group partners')
            if kind==1:
                floors=(gen[1],gen[2]) if gen else (-1,-1)
                require((e[2],e[3])==floors and e[4]>max(floors) and e[5]>0,'issued floor precondition')
                if state is None:state={1:-1,2:1,3:True,4:None,5:None,6:None,7:[],8:time,9:1,10:operation,11:time};values[sk]=state
                values[gk]={1:e[4],2:state[1],3:state[2],4:e[5],5:operation,6:time}
            elif kind in (2,3):
                require(gen is not None,'generation operation needs group')
                new=e[3]
                require(e[2]==gen[1]==new[1] and new[9]==state[9]+1 and new[10]==operation and new[11]==time,'group transition authority/revision/header')
                require(new[1]>=gen[2],'completed generation regression')
                if kind==2:require(new[2]==2 and new[3] and new[8] is None,'completed Stable state')
                else:
                    require(new[2] in (1,3) and new[8]==time and new[3]==(state[3] or gen[1]>=0) and new[4]==state[4],'terminal history/time')
                values[sk]=new;values[gk]={1:gen[1],2:new[1],3:new[2],4:gen[4],5:operation,6:time}
            elif kind in (4,5):
                topic=e[2];ok=key_bytes(3,group,topic,e[3]);old=values.get(ok)
                require(key_bytes(4,topic=topic) not in values,'offset on fenced TopicId')
                require(e[4]==(old[5] if old else 0) and e[4]<2**64-1,'offset expected version')
                new=e[5] if kind==4 else e[8]
                require(new[5]==e[4]+1 and new[7]==operation,'offset assigned version/operation')
                if kind==4:
                    require(new[1]==1 and new[6]==time,'commit assigned time')
                    if fresh_initial:
                        require(e[6]==0 and not e[7] and e[8] is None,'fresh standalone classification')
                        if gen is None:
                            values[sk]={1:-1,2:1,3:False,4:None,5:None,6:None,7:[],8:time,9:1,10:operation,11:time}
                            values[gk]={1:-1,2:-1,3:1,4:0,5:operation,6:time}
                    else:
                        # Admission history is causal, not a second membership
                        # decision after a later committed rebalance.
                        require(0<=e[6]<=state[9],'future/nonexistent admitted group revision')
                else:
                    require(gen is not None and old is not None and old[1]==1 and old[6]==e[5],'expiry expected live time')
                    require(new[1]==2 and new[8]==time==e[7] and 0<e[6]<=state[9],'expiry assigned time/admission revision')
                values[ok]=new
            else:
                topic=e[1];fk=key_bytes(4,topic=topic);old=values.get(fk)
                require(e[3]==(old[3] if old else 0) and e[3]<2**64-1 and e[4]==e[3]+1 and e[2]>0,'fence version/revision')
                if old:require(e[2]==old[2] and not(old[5] and not e[5]),'fence deletion/cleanup regression')
                values[fk]={1:operation,2:e[2],3:e[4],4:time,5:e[5],6:receipt['generation'],7:receipt['sequence'],8:receipt['end'],9:receipt['offset'],10:receipt['c']}
        # Logical aggregate ceilings also apply across successive journal records.
        totals={1:0,2:0,3:0,4:0};members=0
        for key,value in values.items():
            key_kind=coordinator_key(key)[0];totals[key_kind]+=1
            require(totals[key_kind]<={1:64,2:64,3:65536,4:1024}[key_kind],'journal aggregate identity cap')
            if key_kind==2:
                members+=len(value[7]);require(members<=1024,'journal aggregate member cap')
        # Commit staged vector only after every entry passes. No partial mutation.
        self.values=values;self.offset=receipt['offset']
        return cmd

def literal(name):
    return bytes.fromhex((FIXTURES/(name+'.hex')).read_text())

def model_check():
    """Finite model: synchronized prefix cannot be damaged by later appends.

    The exhaustive byte-cut submodel lets an unsynchronized append persist any
    prefix (including none/all); additional tests sample nonprefix persistence.
    These samples do not enumerate every possible byte subset.
    Successful sync stabilizes all ordered writes; failed/lost sync may stabilize
    none/all. Unknown completion never licenses an ACK. Directory publication
    has independent volatile/durable mappings; absent/ambiguous authority fails
    closed. Corruption tests are separate from this qualified prefix model.
    """
    header=literal('segment-header'); first=literal('epoch-sealed-segment'); suffix=first[160:]
    checked=0; adoptions=0
    for stage in ('before_write','data_written','seal_written','sync_unknown','sync_success','applied','replied'):
        written=0 if stage=='before_write' else 56 if stage=='data_written' else len(suffix)
        persisted_choices=[written] if stage in ('sync_success','applied','replied') else range(written+1)
        for persisted in persisted_choices:
            stable=header+suffix[:persisted]
            recovered=stream(stable)
            ack=stage=='replied'
            require(not ack or len(recovered['groups'])==1, 'model acknowledged prefix lost')
            if recovered['groups']: adoptions+=1
            checked+=1
    # Lost write/sync callbacks may persist the complete seal, but cannot prove ACK.
    require(len(stream(first)['groups'])==1, 'model lost callback adopt')
    publications=0
    checkpoint=literal('empty-checkpoint'); digest=hashlib.sha256(checkpoint).digest()
    for file_synced in (False,True):
        for rename_visible in (False,True):
            for dir_synced in (False,True):
                # An unsynced rename can survive or disappear; unknown file writes
                # can be complete or absent. Only both barriers permit publication.
                for rename_survives in ((True,) if dir_synced and rename_visible else (False,True)):
                    for complete in ((True,) if file_synced else (False,True)):
                        acknowledged=file_synced and rename_visible and dir_synced
                        recovered=rename_visible and rename_survives and complete
                        require(not acknowledged or recovered, 'published authority lost')
                        if recovered: require(hashlib.sha256(checkpoint).digest()==digest, 'checkpoint hash')
                        publications+=1
    # A previous ACK's file prefix is immutable in this model. Sample all
    # single-byte omissions in an unacknowledged second region: corruption must
    # fail closed, never authorize truncating the earlier acknowledged prefix.
    nonprefix=0; corruption_offline=0; unchanged_adoptions=0
    attempted=literal('two-epoch-sealed-segment')
    require(len(stream(attempted)['groups'])==2, 'second group baseline')
    for lost in range(len(first),len(attempted)):
        stable=bytearray(attempted); original=stable[lost]; stable[lost]=0
        require(bytes(stable[:len(first)])==first, 'prior ACK bytes damaged')
        try:
            recovered=stream(bytes(stable))
        except Invalid:
            require(original != 0, 'unchanged file rejected')
            corruption_offline+=1
        else:
            require(original == 0 and len(recovered['groups'])==2, 'changed second group adopted')
            unchanged_adoptions+=1
        nonprefix+=1
    # Separate bounded allocator/publication state model, not a roll engine.
    generation_states=0
    for stage in ('candidate','reserved','created','publish_unknown','published'):
        high=2 if stage=='candidate' else 3
        files=(False,True) if stage=='created' else (stage in ('publish_unknown','published'),)
        authorities=(1,3) if stage=='publish_unknown' else (3 if stage=='published' else 1,)
        for new_file_present in files:
            for active in authorities:
                require(active!=3 or new_file_present,'published generation missing prepared file')
                next_generation=high+1
                require(next_generation<=2**64-1,'generation exhaustion')
                require(stage=='candidate' or next_generation>3,'durably reserved generation reused')
                # A present but unpublished generation3 is still an orphan;
                # filenames do not replace authoritative inventory generation1.
                if active==1 and new_file_present:require(active!=3,'orphan adopted as authority')
                generation_states+=1
    return dict(append_crash_states=checked,valid_seal_adoptions=adoptions,
                publication_states=publications,prior_ack_nonprefix_samples=nonprefix,
                corruption_offline=corruption_offline,unchanged_adoptions=unchanged_adoptions,
                generation_publication_states=generation_states,
                scope='conditional sampled persistence model; no filesystem qualification')

class OracleTests(unittest.TestCase):
    def test_literal_layouts(self):
        self.assertEqual(crc32c(b'123456789'),0xe3069283)
        self.assertEqual(hashlib.sha256(b'abc').hexdigest(),'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad')
        self.assertEqual(segment(literal('segment-header'))['generation'],1)
        for name, offset, expected in (
            ('segment-header',156,0xfe46b381), ('epoch-frame',24,0x8bc2a57f),
            ('seal-frame',24,0x34bfe7e7), ('snapshot-header',104,0x5e03ed22),
            ('snapshot-header',108,0x8f18694c), ('commit-seal',64,0x250b6180)):
            self.assertEqual(number(literal(name),offset,'I'),expected)
        self.assertEqual(command(literal('epoch-start')),dict(kind=1,epoch=7,start=0,revision=9))
        self.assertEqual(command(literal('producer-activity'))['last'],3)
        self.assertEqual(command(literal('producer-expire'))['time'],2000)
        self.assertEqual(frame(literal('epoch-frame'))['ordinal'],0)
        self.assertEqual(seal(literal('commit-seal'))['end'],320)
        self.assertEqual(frame(literal('seal-frame'))['ordinal'],1)
        self.assertEqual(snapshot(literal('empty-checkpoint'))['checkpoint']['source'],1)
        self.assertEqual(len(stream(literal('epoch-sealed-segment'))['groups']),1)
    def test_populated_checkpoint_and_authority_reference(self):
        cp=snapshot(literal('populated-checkpoint'))['checkpoint']
        self.assertEqual((cp['c'],cp['source'],cp['sequence'],cp['position']),(7,9,5,2048))
        producer=cp['producers'][0]
        self.assertEqual((producer['pid'],producer['next_sequence'],len(producer['retries'])),(11,5,5))
        self.assertEqual((producer['retries'][0]['first_sequence'],producer['retries'][0]['last_sequence']),(2147483646,0))
        state=partition_state_payload(literal('fresh-partition-state-payload'))
        self.assertEqual((state['active'],state['high_water'],state['checkpoint_generation']),(1,2,2))
        self.assertEqual(state['checkpoint_sha256'],hashlib.sha256(literal('empty-checkpoint')).hexdigest())
    def test_populated_state_malformed(self):
        raw=literal('populated-checkpoint-payload')
        f=fields(raw,range(1,8))
        def rebuild(values):return b''.join(struct.pack('<HHI',k,1,len(v))+v for k,v in values.items())
        for offset,value in ((0,2**32-1),(36,6)):
            bad=bytearray(f[5]);struct.pack_into('<I',bad,offset,value)
            changed=dict(f);changed[5]=bytes(bad)
            with self.assertRaises(Invalid):checkpoint_payload(rebuild(changed))
        bad=bytearray(f[5]);struct.pack_into('<i',bad,40,0)
        changed=dict(f);changed[5]=bytes(bad)
        with self.assertRaises(Invalid):checkpoint_payload(rebuild(changed))
        changed=dict(f);changed[2]=struct.pack('<q',6)
        with self.assertRaises(Invalid):checkpoint_payload(rebuild(changed))
        changed=dict(f);changed[4]=struct.pack('<Iiqiq',2,7,1,8,3)
        with self.assertRaisesRegex(Invalid,'L anchor'):checkpoint_payload(rebuild(changed))
    def test_exact_coordinator_command_snapshot_equivalence(self):
        model=CoordinatorModel()
        names=['issued','completed','offset-commit','terminal','old-admitted-commit','offset-expiry','offset-recreate','issued-again','deleted','topic-fence','standalone-vector']
        for index,name in enumerate(names):
            model.apply(literal('coordinator-'+name),dict(offset=index,generation=9,sequence=index+1,end=(index+1)*320,c=index+1),literal('coordinator-'+name+'-key'))
            if index in (0,1):
                offset,expected=coordinator_snapshot(literal('coordinator-after-'+('issued' if index==0 else 'completed')))
                self.assertEqual((model.offset,model.values),(offset,expected))
        expected=coordinator_snapshot(literal('coordinator-final-snapshot'))
        self.assertEqual((model.offset,model.values),expected)
        self.assertEqual(len(model.values),8)
        self.assertEqual(model.values[key_bytes(3,'g',bytes([2])*16,0)][5],4)
        self.assertIn(key_bytes(4,topic=bytes([2])*16),model.values)
    def test_coordinator_atomic_refusal_and_stale_expiry(self):
        from copy import deepcopy
        model=CoordinatorModel()
        names=['issued','completed','offset-commit','terminal','old-admitted-commit','offset-expiry','offset-recreate']
        for index,name in enumerate(names):model.apply(literal('coordinator-'+name),dict(offset=index,generation=9,sequence=index+1,end=(index+1)*320,c=index+1),literal('coordinator-'+name+'-key'))
        before=deepcopy(model.values)
        with self.assertRaisesRegex(Invalid,'expected version'):
            model.apply(literal('coordinator-offset-expiry'),dict(offset=7,generation=9,sequence=8,end=2560,c=8))
        self.assertEqual(model.values,before);self.assertEqual(model.offset,6)
        # A missing-group two-key vector must create only one exact partner pair.
        fresh=CoordinatorModel();raw=literal('coordinator-standalone-vector')
        fresh.apply(raw,dict(offset=0,generation=9,sequence=1,end=320,c=1))
        self.assertEqual(len(fresh.values),4)
    def test_coordinator_required_partners_and_protocol_preference(self):
        raw=literal('coordinator-after-issued')
        cur=Cursor(raw);cur.take(16);first=cur.take(cur.scalar('I'));value=cur.take(cur.scalar('I'))
        one=struct.pack('<HHqI',1,0,0,1)+struct.pack('<I',len(first))+first+struct.pack('<I',len(value))+value
        with self.assertRaisesRegex(Invalid,'partner'):coordinator_snapshot(one)
        # Exactly typed selected protocol and its saved preference ordinal.
        _,records=coordinator_snapshot(literal('coordinator-after-completed'))
        member=records[key_bytes(2,'g')][7][0]
        self.assertEqual(member[5][0],{1:'range',2:b'sub',3:0})
        final=literal('coordinator-final-snapshot');cur=Cursor(final);header=cur.take(16);entries=[]
        for _ in range(8):
            key=cur.take(cur.scalar('I'));raw_value=cur.take(cur.scalar('I'))
            if coordinator_key(key)[0]==4:
                f=fields(raw_value[4:],range(1,11));f[10]=struct.pack('<q',12)
                raw_value=b'\x01\0\0\0'+b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in f.items())
            entries.append(struct.pack('<I',len(key))+key+struct.pack('<I',len(raw_value))+raw_value)
        with self.assertRaisesRegex(Invalid,'snapshot frontier'):coordinator_snapshot(header+b''.join(entries))
        vector=literal('coordinator-standalone-vector');cur=Cursor(vector);head=cur.take(32)
        a=cur.take(cur.scalar('I'));b=cur.take(cur.scalar('I'))
        reversed_vector=head+struct.pack('<I',len(b))+b+struct.pack('<I',len(a))+a
        with self.assertRaisesRegex(Invalid,'vector order'):coordinator_command(reversed_vector)
        command=bytearray(literal('coordinator-standalone-vector'));struct.pack_into('<I',command,28,65536)
        with self.assertRaises(Invalid):coordinator_command(bytes(command))
    def test_atomic_vector_failure_after_valid_first_entry(self):
        from copy import deepcopy
        raw=literal('coordinator-standalone-vector');cur=Cursor(raw);header=cur.take(32)
        entries=[cur.take(cur.scalar('I')) for _ in range(2)]
        second=fields(entries[1][4:],range(1,9));second[4]=struct.pack('<Q',1)
        offset=fields(second[5][4:],range(1,9));offset[5]=struct.pack('<Q',2)
        second[5]=b'\x01\0\0\0'+b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in offset.items())
        changed=b'\x01\x00\x00\x00'+b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in second.items())
        bad=header+struct.pack('<I',len(entries[0]))+entries[0]+struct.pack('<I',len(changed))+changed
        model=CoordinatorModel();before=deepcopy(model.values)
        with self.assertRaisesRegex(Invalid,'expected version'):
            model.apply(bad,dict(offset=0,generation=9,sequence=1,end=320,c=1))
        self.assertEqual(model.values,before);self.assertEqual(model.offset,-1)
    def test_protocol_count_is_byte_bounded_not_member_cap(self):
        def rec(values):return b'\x01\x00\x00\x00'+b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in enumerate(values,1))
        def vec(value):return struct.pack('<I',len(value))+value
        protocols=[rec([vec(f'p{i:03d}'.encode()),vec(b''),struct.pack('<I',64-i)]) for i in range(65)]
        array=struct.pack('<I',65)+b''.join(vec(v) for v in protocols)
        member=rec([vec(b'm'),b'\0',struct.pack('<i',10000),struct.pack('<i',30000),array,vec(b''),vec(b'')])
        decoded=typed_record('member',member)
        self.assertEqual(member,literal('member-65-protocols'))
        self.assertEqual((len(decoded[5]),decoded[5][0][3],decoded[5][-1][3]),(65,64,0))
        bad=protocols[:];bad[1]=rec([vec(b'p001'),vec(b''),struct.pack('<I',64)])
        array=struct.pack('<I',65)+b''.join(vec(v) for v in bad)
        bad_member=rec([vec(b'm'),b'\0',struct.pack('<i',10000),struct.pack('<i',30000),array,vec(b''),vec(b'')])
        with self.assertRaisesRegex(Invalid,'permutation'):typed_record('member',bad_member)
    def test_typed_coordinator_checkpoint_frontier(self):
        checkpoint=snapshot(literal('internal-checkpoint'))['checkpoint']
        expected=coordinator_snapshot(literal('coordinator-final-snapshot'))
        self.assertEqual((checkpoint['c'],checkpoint['coordinator']),(11,expected))
        raw=literal('internal-checkpoint')[112:];f=fields(raw,range(1,8));f[2]=struct.pack('<q',10)
        changed=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in f.items())
        with self.assertRaisesRegex(Invalid,'frontier'):checkpoint_payload(changed)
        f[2]=struct.pack('<q',11);f[6]=b'opaque snapshot'
        changed=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in f.items())
        with self.assertRaises(Invalid):checkpoint_payload(changed)
    def test_standalone_deleted_snapshot_closure(self):
        model=CoordinatorModel(literal('coordinator-final-snapshot'))
        model.apply(literal('coordinator-standalone-deleted'),dict(offset=11,generation=9,sequence=12,end=3840,c=12),literal('coordinator-standalone-deleted-key'))
        self.assertEqual((model.offset,model.values),coordinator_snapshot(literal('coordinator-after-standalone-deleted')))
        self.assertEqual(model.values[key_bytes(1,'')][4],0)
    def test_old_missing_witness_preserves_new_managed_partner(self):
        model=CoordinatorModel();model.apply(literal('coordinator-issued'),dict(offset=0,generation=9,sequence=1,end=320,c=1))
        original_generation=dict(model.values[key_bytes(1,'g')]);original_group=dict(model.values[key_bytes(2,'g')])
        raw=literal('coordinator-standalone-vector');cur=Cursor(raw);header=cur.take(32);entries=[]
        for _ in range(2):
            entry=cur.take(cur.scalar('I'));f=fields(entry[4:],range(1,9));f[1]=struct.pack('<I',1)+b'g'
            rebuilt=b'\x01\0\0\0'+b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in f.items())
            entries.append(struct.pack('<I',len(rebuilt))+rebuilt)
        model.apply(header+b''.join(entries),dict(offset=1,generation=9,sequence=2,end=640,c=2),key_bytes(2,'g'))
        self.assertEqual(model.values[key_bytes(1,'g')],original_generation)
        self.assertEqual(model.values[key_bytes(2,'g')],original_group)
        self.assertEqual(len(model.values),4)
    def test_selected_subscription_is_exact_protocol_metadata(self):
        _,values=coordinator_snapshot(literal('coordinator-after-completed'))
        self.assertEqual(values[key_bytes(2,'g')][7][0][6],b'sub')
        raw=literal('coordinator-after-completed')
        # Both occurrences are valid opaque client bytes. Changing only the
        # selected subscription preserves typed framing but must fail linkage.
        positions=[i for i in range(len(raw)) if raw.startswith(b'sub',i)]
        self.assertEqual(len(positions),2)
        bad=bytearray(raw);bad[positions[-1]:positions[-1]+3]=b'bad'
        with self.assertRaisesRegex(Invalid,'subscription'):coordinator_snapshot(bytes(bad))
    def test_empty_epoch_projection_is_owner_model_not_decoder_repair(self):
        journal=stream(literal('two-epoch-sealed-segment'))
        self.assertEqual([g['epoch'] for g in journal['groups']],[7,8])
        projected=[]
        for epoch,start in ((7,0),(8,0)):
            while projected and projected[-1][1]>=start:projected.pop()
            projected.append((epoch,start))
        self.assertEqual(projected,[(8,0)])
        cp=snapshot(literal('projected-empty-epochs-checkpoint'))['checkpoint']
        self.assertEqual((cp['epochs'],cp['c'],cp['sequence'],cp['position']),(projected,0,2,480))
        f=fields(literal('projected-empty-epochs-checkpoint')[112:],range(1,8))
        f[4]=struct.pack('<Iiqiq',2,7,0,8,0)
        bad=b''.join(struct.pack('<HHI',i,1,len(v))+v for i,v in f.items())
        with self.assertRaisesRegex(Invalid,'epoch history order'):checkpoint_payload(bad)
    def test_journal_aggregate_group_cap_preserves_prior_state(self):
        from copy import deepcopy
        model=CoordinatorModel(literal('coordinator-final-snapshot'))
        generation=model.values[key_bytes(1,'')];group=model.values[key_bytes(2,'')]
        model.values={key_bytes(kind,f'g{i}'):deepcopy(value) for i in range(64) for kind,value in ((1,generation),(2,group))}
        before=deepcopy(model.values)
        # 'g' is distinct from g0..g63: one more genuinely missing group.
        with self.assertRaisesRegex(Invalid,'aggregate identity cap'):
            model.apply(literal('coordinator-issued'),dict(offset=11,generation=9,sequence=12,end=3840,c=12))
        self.assertEqual(model.values,before);self.assertEqual(model.offset,10)
    def test_every_truncation(self):
        raw=literal('epoch-sealed-segment')
        for length in range(160,len(raw)):
            result=stream(raw[:length]);self.assertEqual(result['groups'],[])
            self.assertEqual(result['truncate_to'], None if length == 160 else 160)
    def test_prior_sealed_prefix_and_lost_outcome(self):
        raw=literal('two-epoch-sealed-segment')
        for length in range(320,len(raw)):
            result=stream(raw[:length])
            self.assertEqual(len(result['groups']),1)
            self.assertEqual(result['truncate_to'],None if length==320 else 320)
        result=stream(raw)
        self.assertEqual([g['sequence'] for g in result['groups']],[1,2])
        bad=bytearray(raw);bad[-1]^=1
        with self.assertRaises(Invalid):stream(bytes(bad))
    def test_complete_corruption_fails_closed(self):
        for name,decode in (('segment-header',segment),('epoch-frame',frame),('seal-frame',frame),('empty-checkpoint',snapshot)):
            raw=literal(name)
            for index in range(len(raw)):
                bad=bytearray(raw);bad[index]^=1
                with self.assertRaises(Invalid,msg=f'{name} byte {index}'):decode(bytes(bad))
    def test_length_bomb_precedes_crc_iteration(self):
        bad=bytearray(literal('epoch-frame'));struct.pack_into('<Q',bad,8,2**64-1)
        with self.assertRaisesRegex(Invalid,'bound/length'):frame(bytes(bad))
        bad=bytearray(literal('epoch-sealed-segment'));struct.pack_into('<Q',bad,168,2**64-1)
        with self.assertRaisesRegex(Invalid,'bound/length'):stream(bytes(bad))
    def test_field_registry(self):
        def f(i,flags,v):return struct.pack('<HHI',i,flags,len(v))+v
        self.assertEqual(fields(f(1,1,b'a')+f(2,0,b'b'),[1]),{1:b'a'})
        for data in (b'', f(1,0,b'a'),f(1,1,b'a')*2,f(1,1,b'a')+f(2,1,b'b'),f(1,2,b'a'),f(1,1,b'a')+b'x'):
            with self.assertRaises(Invalid):fields(data,[1])
    def test_invalid_complete_header_is_not_incomplete_tail(self):
        raw=literal('epoch-sealed-segment')[:192]
        for offset,code,value in ((168,'Q',280),(164,'H',99),(166,'H',2),(188,'I',1)):
            bad=bytearray(raw);struct.pack_into('<'+code,bad,offset,value)
            with self.assertRaises(Invalid):stream(bytes(bad))
    def test_impossible_seal_extent(self):
        raw=bytearray(literal('commit-seal'));struct.pack_into('<Q',raw,48,161)
        with self.assertRaisesRegex(Invalid,'seal positions'):seal(bytes(raw))
        raw=bytearray(literal('commit-seal'));struct.pack_into('<Q',raw,16,2**64-1)
        with self.assertRaisesRegex(Invalid,'overflow'):seal(bytes(raw))
    def test_native_is_explicitly_unsupported(self):
        raw=bytearray(literal('epoch-frame') + bytes(37));struct.pack_into('<H',raw,4,1);struct.pack_into('<Q',raw,8,61)
        struct.pack_into('<I',raw,24,crc32c(raw[:24]+raw[28:]))
        with self.assertRaisesRegex(Invalid,'unsupported'):frame(bytes(raw))
    def test_conditional_model(self):
        self.assertGreater(model_check()['append_crash_states'],300)

def json_safe(value):
    if isinstance(value,bytes):return value.hex()
    if isinstance(value,dict):return {(key.hex() if isinstance(key,bytes) else str(key)):json_safe(item) for key,item in value.items()}
    if isinstance(value,(list,tuple)):return [json_safe(item) for item in value]
    return value

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    subs=parser.add_subparsers(dest='action',required=True)
    subs.add_parser('self-test');subs.add_parser('model-check')
    dec=subs.add_parser('decode');dec.add_argument('path',type=Path)
    dec.add_argument('--kind',required=True,choices=['segment','frame','seal','snapshot','command','stream','checkpoint_payload','partition_state_payload','coordinator_snapshot','coordinator_command','native_header','native_stream'])
    dec.add_argument('--native-evidence',type=Path,help='separate independent Java decoder evidence JSON')
    dec.add_argument('--native-source-dir',type=Path,help='directory containing the exact independently generated source batches')
    args=parser.parse_args()
    if args.action=='self-test':
        suite=unittest.defaultTestLoader.loadTestsFromTestCase(OracleTests)
        result=unittest.TextTestRunner(verbosity=2).run(suite)
        raise SystemExit(0 if result.wasSuccessful() else 1)
    if args.action=='model-check':result=model_check()
    else:
        require(args.path.stat().st_size <= (MAX_PAYLOAD+112)*3, 'input text/file bound')
        raw=args.path.read_bytes()
        data=bytes.fromhex(raw.decode('ascii')) if args.path.suffix=='.hex' else raw
        if args.kind=='native_stream':
            require(args.native_evidence is not None and args.native_source_dir is not None,
                    'native independent evidence/source directory required')
            require(args.native_evidence.stat().st_size<=MAX_PAYLOAD, 'native evidence JSON bound')
            evidence=json.loads(args.native_evidence.read_text())
            require(evidence.get('client_version')=='3.4.0' and 0<len(evidence['valid'])<=MAX_FRAMES,
                    'native pinned Java evidence inventory')
            entries=[]
            for reference in evidence['valid']:
                name=reference['source']
                require(Path(name).name==name and name not in ('.','..'), 'native source component')
                path=args.native_source_dir/name
                require(path.stat().st_size<=MAX_FRAME, 'native source length bound')
                entries.append((path.read_bytes(),reference))
            result=native_stream(data,NativeReferences(entries))
        else:
            result=globals()[args.kind](data)
    print(json.dumps(json_safe(result),sort_keys=True))

if __name__=='__main__':
    main()
