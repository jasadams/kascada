#!/usr/bin/env python3
"""Full byte-source qualification. Constructed successor is not actual broker commit."""
import copy,hashlib,json,struct,unittest
from pathlib import Path
from storage_oracle import Invalid,NativeReferences,crc32c,native_segment_chain,native_stream
from roll_oracle import roll_publication_sources
ROOT=Path(__file__).resolve().parents[1];FIX=ROOT/'tests/fixtures/kas-18';SRC=FIX/'sources'
META=json.loads((SRC/'source-references.json').read_text())
def literal(name):return bytes.fromhex((FIX/(name+'.hex')).read_text())
def refs(codec):return NativeReferences([((SRC/f'{codec}-client-{i}.batch').read_bytes(),entry) for i,entry in enumerate(META[codec]['references'])])
def journals(codec):return [(SRC/f'{codec}-actual-g1.log').read_bytes(),(SRC/f'{codec}-constructed-g3.log').read_bytes()]
def crc_frame(raw,start):
    length=struct.unpack_from('<Q',raw,start+8)[0];end=start+32+length
    struct.pack_into('<I',raw,start+24,crc32c(raw[start:start+24]+raw[start+28:end]))
def first_args():return [literal(x) for x in ('old-state','intent-state','successor-header','active-state','checkpoint')]
def second_args():return [literal(x) for x in ('active-state','second-intent-state','second-successor-header','second-active-state','checkpoint')]
class FullSourceTests(unittest.TestCase):
    def test_frozen_source_artifact_hashes(self):
        manifest=json.loads((FIX/'source-literal-sha256.json').read_text())
        for name,digest in manifest.items():
            self.assertEqual(hashlib.sha256((ROOT/name).read_bytes()).hexdigest(),digest)
    def test_actual_sources_and_constructed_successor_preserve_reducer(self):
        for codec in ('none','lz4'):
            replay=native_segment_chain(journals(codec),refs(codec))
            self.assertEqual([x['c'] for x in replay],[18,21]);self.assertEqual(replay[1]['groups'][-1]['sequence'],8)
            state=replay[1]['producers'][42];self.assertEqual((state['next_sequence'],state['activity']),(19,7))
            self.assertEqual([r['base_offset'] for r in state['retries']],[6,9,12,15,18])
            self.assertEqual(replay[1]['epochs'],[(7,0)])
    def test_actual_first_and_model_second_full_publication(self):
        raw=journals('none');ref=refs('none')
        first=roll_publication_sources(*first_args(),raw[:1],ref,json.loads((FIX/'expectation.json').read_text()))
        second=roll_publication_sources(*second_args(),raw,ref,json.loads((FIX/'second-expectation.json').read_text()))
        self.assertEqual(first['sources'][0]['c'],18);self.assertEqual(second['sources'][1]['c'],21)
        self.assertNotEqual(raw[1][-104:],literal('second-old-seal'))
    def test_repaired_seal_crc_cannot_waive_rolling_crc(self):
        raw=list(journals('none'));broken=bytearray(raw[1]);struct.pack_into('<I',broken,len(broken)-8,0x12345678);crc_frame(broken,len(broken)-104);raw[1]=bytes(broken)
        with self.assertRaisesRegex(Invalid,'rolling CRC'):native_segment_chain(raw,refs('none'))
    def test_repaired_native_and_group_crc_still_require_exact_original(self):
        raw=list(journals('none'));broken=bytearray(raw[1]);batch=192
        broken[batch+70]^=1;length=struct.unpack_from('>i',broken,batch+8)[0]+12
        struct.pack_into('>I',broken,batch+17,crc32c(broken[batch+21:batch+length]));crc_frame(broken,160)
        seal=len(broken)-104;struct.pack_into('<I',broken,seal+96,crc32c(broken[160:seal]));crc_frame(broken,seal);raw[1]=bytes(broken)
        with self.assertRaises(Invalid):native_segment_chain(raw,refs('none'))
    def test_repaired_activity_and_rolling_crc_still_require_pairing(self):
        raw=list(journals('none'));broken=bytearray(raw[1]);activity=len(broken)-184
        struct.pack_into('<Q',broken,activity+64,8);crc_frame(broken,activity)
        seal=len(broken)-104;struct.pack_into('<I',broken,seal+96,crc32c(broken[160:seal]));crc_frame(broken,seal);raw[1]=bytes(broken)
        with self.assertRaisesRegex(Invalid,'activity pairing'):native_segment_chain(raw,refs('none'))
    def test_repaired_predecessor_and_sequence_rejected(self):
        for field,value in ((104,2),(96,17)):
            raw=list(journals('none'));broken=bytearray(raw[1]);struct.pack_into('<Q',broken,field,value);struct.pack_into('<I',broken,156,crc32c(broken[:156]));raw[1]=bytes(broken)
            with self.assertRaises(Invalid):native_segment_chain(raw,refs('none'))
        raw=list(journals('none'));broken=bytearray(raw[1]);struct.pack_into('<Q',broken,len(broken)-72,7);crc_frame(broken,len(broken)-104);raw[1]=bytes(broken)
        with self.assertRaisesRegex(Invalid,'sequence chain'):native_segment_chain(raw,refs('none'))
    def test_missing_duplicate_incomplete_or_extra_source_refused(self):
        raw=journals('none');ref=refs('none');expected=json.loads((FIX/'second-expectation.json').read_text())
        for images in (raw[1:],raw+[raw[1]],[raw[0],raw[1][:-1]],[raw[0],raw[1]+b'x'],[raw[0],raw[0]]):
            with self.assertRaises(Invalid):roll_publication_sources(*second_args(),images,ref,expected)
    def test_terminal_anchor_must_match_replayed_source(self):
        expected=json.loads((FIX/'second-expectation.json').read_text());expected['group_sequence']=9
        with self.assertRaisesRegex(Invalid,'actual terminal'):roll_publication_sources(*second_args(),journals('none'),refs('none'),expected)
    def test_successor_epoch_cannot_skip_actual_epoch_start(self):
        raw=list(journals('none'));broken=bytearray(raw[1])
        struct.pack_into('<i',broken,84,9);struct.pack_into('<I',broken,156,crc32c(broken[:156]));raw[1]=bytes(broken)
        with self.assertRaisesRegex(Invalid,'native assigned frontier'):native_segment_chain(raw,refs('none'))
    def test_inventory_terminal_binding_cannot_use_other_valid_source(self):
        raw=journals('none');other=journals('lz4')
        expected=json.loads((FIX/'second-expectation.json').read_text())
        with self.assertRaisesRegex(Invalid,'retained terminal binding'):
            roll_publication_sources(*second_args(),other,refs('lz4'),expected)
    def test_repaired_checkpoint_time_and_state_hashes_still_require_replay(self):
        from test_checkpoint_oracle import changed_scalar,changed_field
        from storage_oracle import fields
        raw=first_args();bad=changed_scalar(raw[4],7,'q',1);digest=hashlib.sha256(bad).digest()
        for i in (0,1,3):
            values=fields(raw[i][112:],range(1,9));cp=values[5]
            raw[i]=changed_field(raw[i],5,cp[:32]+digest)
        raw[4]=bad
        with self.assertRaisesRegex(Invalid,'complete replay projection'):
            roll_publication_sources(*raw,journals('none')[:1],refs('none'),json.loads((FIX/'expectation.json').read_text()))
    def test_rolled_checkpoint_prefix_uses_predecessor_producer_state(self):
        from checkpoint_oracle import verify_source_chain
        from generate_checkpoint_fixtures import checkpoint
        from test_checkpoint_oracle import changed_field,changed_scalar
        images=journals('none');replay=native_segment_chain(images,refs('none'))[-1]
        rows=[]
        for pid,state in sorted(replay['producers'].items()):
            rows.append(dict(pid=pid,epoch=state['epoch'],next_sequence=state['next_sequence'],
                             time=state['time'],activity=state['activity'],retries=state['retries']))
        cp=checkpoint(21,8,len(images[-1]),replay['epochs'],rows,replay['time'])
        cp=changed_field(cp,3,struct.pack('<QQQ',3,8,len(images[-1])))
        self.assertEqual(verify_source_chain(cp,images,refs('none'))['c'],21)
        bad=changed_scalar(cp,7,'q',replay['time']+1)
        with self.assertRaisesRegex(Invalid,'complete replay projection'):verify_source_chain(bad,images,refs('none'))
        bad=changed_field(cp,3,struct.pack('<QQQ',3,8,len(images[-1])-1))
        with self.assertRaisesRegex(Invalid,'exact committed seal'):verify_source_chain(bad,images,refs('none'))
        rows[0]['activity']+=1
        bad=checkpoint(21,8,len(images[-1]),replay['epochs'],rows,replay['time'])
        bad=changed_field(bad,3,struct.pack('<QQQ',3,8,len(images[-1])))
        with self.assertRaisesRegex(Invalid,'complete replay projection'):verify_source_chain(bad,images,refs('none'))
    def test_bound_and_unqualified_seed_refused(self):
        with self.assertRaises(Invalid):native_segment_chain([],refs('none'))
        with self.assertRaises(Invalid):native_segment_chain(journals('none')*257,refs('none'))
        with self.assertRaises(Invalid):native_stream(journals('none')[1],refs('none'))
if __name__=='__main__':unittest.main()
