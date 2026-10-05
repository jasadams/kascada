#!/usr/bin/env python3
"""Native journal byte/model evidence, not Java record decode or durability."""
import copy
import hashlib
import json
from pathlib import Path
import struct
import unittest
from storage_oracle import (Invalid, NativeReferences, crc32c, native_header,
                            native_assignment, native_stream, producer_reduce)
ROOT=Path(__file__).resolve().parents[1]
VECTORS=ROOT/'tools/codec-fixtures/vectors'
FIXTURES=ROOT/'tests/fixtures/storage-v1'
EVIDENCE=json.loads((VECTORS/'java-decoder-evidence.json').read_text())
REFERENCES={entry['source']:entry for entry in EVIDENCE['valid']}

def original(name): return (VECTORS/name).read_bytes()
def references(): return NativeReferences([(original(name),entry) for name,entry in REFERENCES.items()])
def literal(name): return bytes.fromhex((FIXTURES/(name+'.hex')).read_text())
def assigned(name,base=0,epoch=7):
    raw=bytearray(original(name))
    struct.pack_into('>q',raw,0,base);struct.pack_into('>i',raw,12,epoch)
    struct.pack_into('>q',raw,35,REFERENCES[name]['decoded_original']['max_timestamp'])
    struct.pack_into('>I',raw,17,crc32c(raw[21:]))
    return bytes(raw)
def frame(kind,payload,ordinal):
    raw=bytearray(struct.pack('<4sHHQQII',b'KFR1',kind,1,len(payload),ordinal,0,0)+payload)
    struct.pack_into('<I',raw,24,crc32c(raw[:24]+raw[28:]));return bytes(raw)
def epoch_command(epoch=7,start=0):return struct.pack('<HHiqQ',1,1,epoch,start,9)
def activity(producer=42,epoch=2,base=0,last=2,revision=1,time=100):
    return struct.pack('<HHqhHqqQq',3,1,producer,epoch,0,base,last,revision,time)
def group(header,parts,previous_c=0,next_c=3,epoch=7,sequence=1,first=0,previous_end=None):
    previous_end=len(header) if previous_end is None else previous_end
    frames=b''.join(frame(kind,payload,first+i) for i,(kind,payload) in enumerate(parts))
    end=len(header)+len(frames)+104
    seal=struct.pack('<QQQI4xqqQi4xI4x',sequence,previous_end,first,len(parts),previous_c,next_c,end,epoch,crc32c(frames))
    return header+frames+frame(3,seal,first+len(parts))
def batch(pid=42,epoch=2,first=2147483646,count=3,base=0,stamp=1010):
    return dict(producer=pid,producer_epoch=epoch,first_sequence=first,count=count,base=base,max_timestamp=stamp)

class NativeOracleTests(unittest.TestCase):
    def test_real_pinned_sources_and_assigned_body_preservation(self):
        self.assertEqual(EVIDENCE['client_version'],'3.4.0')
        for name,reference in REFERENCES.items():
            with self.subTest(source=name):
                source=original(name);data=assigned(name,11,9)
                decoded=native_assignment(data,source,reference)
                self.assertEqual((decoded['base'],decoded['epoch'],decoded['next_c']),(11,9,14))
                self.assertEqual(data[61:],source[61:])
                self.assertEqual(decoded['max_timestamp'],1010)
                self.assertEqual(decoded['count'],3)
        self.assertEqual(set(REFERENCES),{'java-none.batch','java-lz4.batch','librdkafka-none.batch','librdkafka-lz4.batch'})

    def test_literal_native_activity_sealed_logs(self):
        for codec in ('none','lz4'):
            raw=literal('native-activity-java-'+codec)
            result=native_stream(raw,references())
            self.assertEqual(result['c'],3);self.assertEqual(len(result['groups']),1)
            self.assertIsNone(result['truncate_to'])
            self.assertEqual(result['epochs'],[(7,0)])
            state=result['producers'][42]
            self.assertEqual((state['epoch'],state['next_sequence'],state['activity'],state['time']),(2,1,1,100))
            self.assertEqual(state['retries'],[dict(first_sequence=2147483646,last_sequence=0,base_offset=0,last_offset=2,max_timestamp=1010)])
            self.assertEqual(raw,group(literal('segment-header'),[(2,epoch_command()),(1,assigned('java-'+codec+'.batch')),(2,activity())]))

    def test_literal_provenance_hashes_are_frozen(self):
        metadata=json.loads((FIXTURES/'native-activity-provenance.json').read_text())
        for entry in metadata['fixtures']:
            raw=bytes.fromhex((FIXTURES/entry['name']).read_text())
            self.assertEqual(len(raw),entry['binary_bytes'])
            self.assertEqual(hashlib.sha256(raw).hexdigest(),entry['binary_sha256'])
            self.assertEqual(hashlib.sha256(original(entry['native_source'])).hexdigest(),entry['native_source_sha256'])

    def test_actual_nonidempotent_client_needs_no_activity(self):
        raw=group(literal('segment-header'),[(2,epoch_command()),(1,assigned('librdkafka-lz4.batch'))])
        result=native_stream(raw,references())
        self.assertEqual((result['c'],result['producers'],result['time']),(3,{},0))
        bad=group(literal('segment-header'),[(2,epoch_command()),(1,assigned('librdkafka-none.batch')),(2,activity())])
        with self.assertRaisesRegex(Invalid,'extra activity'):native_stream(bad,references())

    def test_every_truncation_never_advances_unsealed_state(self):
        raw=literal('native-activity-java-lz4')
        for length in range(160,len(raw)):
            result=native_stream(raw[:length],references())
            self.assertEqual((result['c'],result['producers'],result['time'],result['epochs']),(0,{},0,[]))
            if length>160:self.assertEqual(result['truncate_to'],160)

    def test_prior_seal_survives_unsealed_next_epoch(self):
        first=literal('native-activity-java-lz4')
        full=group(first,[(2,epoch_command(8,3))],3,3,8,2,4,len(first))
        for length in range(len(first),len(full)):
            result=native_stream(full[:length],references())
            self.assertEqual((result['c'],len(result['groups']),result['epochs']),(3,1,[(7,0)]))
            self.assertEqual(result['producers'][42]['activity'],1)
        self.assertEqual(native_stream(full,references())['epochs'],[(7,0),(8,3)])

    def test_native_header_crc_attributes_lengths_and_overflow(self):
        good=assigned('java-lz4.batch')
        for offset,code,value in [(8,'i',len(good)-13),(12,'i',-1),(16,'B',1),(21,'h',8),(23,'i',4),(43,'q',-1),(51,'h',-1),(53,'i',-1),(57,'i',0),(0,'q',2**63-2)]:
            bad=bytearray(good);struct.pack_into('>'+code,bad,offset,value)
            struct.pack_into('>I',bad,17,crc32c(bad[21:]))
            with self.subTest(offset=offset),self.assertRaises(Invalid):native_header(bytes(bad))
        bad=bytearray(good);bad[-1]^=1
        with self.assertRaisesRegex(Invalid,'CRC'):native_header(bytes(bad))
        for n in range(61):
            with self.assertRaises(Invalid):native_header(good[:n])
        with self.assertRaises(Invalid):native_header(good+b'\x00')

    def test_crc_valid_body_or_other_field_change_is_not_qualified(self):
        source=original('java-none.batch');reference=REFERENCES['java-none.batch']
        for offset in (27,53,61,len(source)-1):
            bad=bytearray(assigned('java-none.batch'));bad[offset]^=1
            struct.pack_into('>I',bad,17,crc32c(bad[21:]))
            with self.assertRaises(Invalid):native_assignment(bytes(bad),source,reference)
        bad=bytearray(assigned('java-none.batch'));struct.pack_into('>q',bad,35,999)
        struct.pack_into('>I',bad,17,crc32c(bad[21:]))
        with self.assertRaisesRegex(Invalid,'actual max'):native_assignment(bytes(bad),source,reference)
        foreign=copy.deepcopy(reference);foreign['source_sha256']='00'*32
        with self.assertRaisesRegex(Invalid,'source hash'):native_assignment(assigned('java-none.batch'),source,foreign)
        # Header/CRC success is expressly insufficient to accept malformed records.
        bad=bytearray(assigned('java-none.batch'));bad[61]^=1
        struct.pack_into('>I',bad,17,crc32c(bad[21:]));native_header(bytes(bad))
        with self.assertRaisesRegex(Invalid,'unqualified'):references().validate(bytes(bad))

    def test_all_activity_identity_range_revision_time_fields(self):
        for kwargs in ({'producer':43},{'epoch':3},{'base':1},{'last':3},{'revision':2},{'time':-1}):
            raw=group(literal('segment-header'),[(2,epoch_command()),(1,assigned('java-lz4.batch')),(2,activity(**kwargs))])
            with self.subTest(kwargs=kwargs),self.assertRaises(Invalid):native_stream(raw,references())
        # Client CreateTime is independent of broker idle time.
        result=native_stream(group(literal('segment-header'),[(2,epoch_command()),(1,assigned('java-lz4.batch')),(2,activity(time=1))]),references())
        self.assertEqual(result['time'],1)

    def test_missing_extra_reordered_and_cross_group_activity(self):
        native=(1,assigned('java-lz4.batch'));act=(2,activity());start=(2,epoch_command())
        for parts in ([start,native],[start,act,native],[start,native,start,act],[start,native,native,act],[start,native,act,act]):
            with self.assertRaises(Invalid):native_stream(group(literal('segment-header'),parts),references())
        with self.assertRaisesRegex(Invalid,'qualification'):native_stream(literal('native-activity-java-lz4'),None)

    def test_seal_frontier_and_native_assignment_are_checked(self):
        parts=[(2,epoch_command()),(1,assigned('java-lz4.batch')),(2,activity())]
        for changes in ({'next_c':4},{'previous_c':1},{'epoch':8},{'sequence':2},{'first':1},{'previous_end':161}):
            with self.assertRaises(Invalid):native_stream(group(literal('segment-header'),parts,**changes),references())
        for source in (assigned('java-lz4.batch',1),assigned('java-lz4.batch',0,8)):
            with self.assertRaisesRegex(Invalid,'frontier/leader'):native_stream(group(literal('segment-header'),[(2,epoch_command()),(1,source),(2,activity())]),references())
        raw=bytearray(literal('native-activity-java-lz4'));raw[-8]^=1
        struct.pack_into('<I',raw,len(raw)-104+24,crc32c(raw[-104:-80]+raw[-76:]))
        with self.assertRaises(Invalid):native_stream(bytes(raw),references())

    def test_repaired_seal_and_envelope_corruption_refuses(self):
        good=literal('native-activity-java-lz4')
        # Every seal anchor is checked even after its frame CRC is recomputed.
        for offset,code,value in [(0,'Q',2),(8,'Q',161),(16,'Q',1),(24,'I',2),
                                  (32,'q',1),(40,'q',4),(48,'Q',578),(56,'i',8),(64,'I',0)]:
            raw=bytearray(good);struct.pack_into('<'+code,raw,len(raw)-72+offset,value)
            start=len(raw)-104
            struct.pack_into('<I',raw,start+24,crc32c(raw[start:start+24]+raw[start+28:]))
            with self.subTest(offset=offset),self.assertRaises(Invalid):native_stream(bytes(raw),references())
        raw=bytearray(good);struct.pack_into('<Q',raw,160+8,2**64-1)
        with self.assertRaisesRegex(Invalid,'bound/length'):native_stream(bytes(raw),references())

    def test_epoch_start_strictly_advances_existing_history_even_at_same_c(self):
        header=literal('segment-header')
        # The initial barrier may equal the segment creation epoch.
        first=group(header,[(2,epoch_command(7,0))],next_c=0)
        self.assertEqual(native_stream(first,references())['epochs'],[(7,0)])
        repeated=group(first,[(2,epoch_command(7,0))],0,0,7,2,2,len(first))
        with self.assertRaisesRegex(Invalid,'EpochStart chain'):native_stream(repeated,references())
        same_group=group(header,[(2,epoch_command(7,0)),(2,epoch_command(7,0))],next_c=0)
        with self.assertRaisesRegex(Invalid,'EpochStart chain'):native_stream(same_group,references())
        higher=group(first,[(2,epoch_command(8,0))],0,0,8,2,2,len(first))
        self.assertEqual(native_stream(higher,references())['epochs'],[(8,0)])

    def test_source_inventory_foreign_decode_evidence_refuses(self):
        reference=copy.deepcopy(REFERENCES['java-lz4.batch'])
        reference['decoded_original']['records']=[]
        with self.assertRaisesRegex(Invalid,'record count'):
            native_assignment(assigned('java-lz4.batch'),original('java-lz4.batch'),reference)
        reference=copy.deepcopy(REFERENCES['java-lz4.batch'])
        reference['decoded_original']['records'][0]['timestamp']=9999
        with self.assertRaisesRegex(Invalid,'actual timestamp'):
            native_assignment(assigned('java-lz4.batch'),original('java-lz4.batch'),reference)
        with self.assertRaises(Invalid):NativeReferences([])
        with self.assertRaisesRegex(Invalid,'source hash'):
            NativeReferences([(original('librdkafka-lz4.batch'),REFERENCES['java-lz4.batch'])])

    def test_modular_five_range_duplicate_and_eviction_model(self):
        state=None;first=2147483646;base=0
        for n in range(6):
            reduced=producer_reduce(state,batch(first=first,base=base),100+n)
            self.assertEqual(reduced['kind'],'new');state=reduced['state']
            first=(first+3)%(2**31);base+=3
        self.assertEqual(len(state['retries']),5)
        self.assertEqual((state['next_sequence'],state['activity']),(16,6))
        self.assertEqual([r['base_offset'] for r in state['retries']],[3,6,9,12,15])
        before=copy.deepcopy(state)
        for retained in state['retries']:
            duplicate=producer_reduce(state,batch(first=retained['first_sequence'],base=999,stamp=-999),-999)
            self.assertEqual(duplicate['receipt'],retained)
        self.assertEqual(state,before)
        with self.assertRaisesRegex(Invalid,'sequence'):producer_reduce(state,batch(),200)

    def test_epoch_and_revision_fences_are_atomic(self):
        state=producer_reduce(None,batch(first=99),100)['state'];before=copy.deepcopy(state)
        for b in (batch(epoch=1,first=0,base=3),batch(epoch=3,first=1,base=3),batch(first=102,base=2)):
            with self.assertRaises(Invalid):producer_reduce(state,b,101)
        with self.assertRaises(Invalid):producer_reduce(state,batch(first=102,base=3),99)
        self.assertEqual(state,before)
        new=producer_reduce(state,batch(epoch=3,first=0,base=3),101)['state']
        self.assertEqual((new['epoch'],new['activity'],len(new['retries'])),(3,2,1))
        exhausted=copy.deepcopy(state);exhausted['activity']=2**64-1
        with self.assertRaisesRegex(Invalid,'exhausted'):producer_reduce(exhausted,batch(first=102,base=3),101)

    def test_malformed_checkpoint_state_refuses_before_duplicate_lookup(self):
        state=producer_reduce(None,batch(),100)['state']
        changes=[('producer',43),('epoch',-1),('next_sequence',0),('activity',0)]
        for key,value in changes:
            bad=copy.deepcopy(state);bad[key]=value;before=copy.deepcopy(bad)
            with self.assertRaises(Invalid):producer_reduce(bad,batch(),200)
            self.assertEqual(bad,before)
        for key,value in [('last_sequence',1),('last_offset',3),('base_offset',-1),('first_sequence',-1)]:
            bad=copy.deepcopy(state);bad['retries'][0][key]=value
            with self.assertRaises(Invalid):producer_reduce(bad,batch(),200)

    def test_duplicate_cannot_be_written_twice_and_expiry_is_versioned(self):
        first=literal('native-activity-java-lz4')
        duplicate=group(first,[(1,assigned('java-lz4.batch',3)),(2,activity(base=3,last=5,revision=2,time=101))],3,6,7,2,4,len(first))
        with self.assertRaisesRegex(Invalid,'duplicate journal'):native_stream(duplicate,references())
        expiry=struct.pack('<HHqhHqQq',2,1,42,2,0,2,1,101)
        good=group(first,[(2,expiry)],3,3,7,2,4,len(first))
        self.assertEqual(native_stream(good,references())['producers'],{})
        bad=bytearray(expiry);struct.pack_into('<Q',bad,24,2)
        with self.assertRaisesRegex(Invalid,'expiry expected'):native_stream(group(first,[(2,bytes(bad))],3,3,7,2,4,len(first)),references())

if __name__=='__main__':unittest.main()
