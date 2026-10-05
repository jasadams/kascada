#!/usr/bin/env python3
"""Independent frozen literal/negative roll oracle tests, no Rust codec imports."""
import copy
import hashlib
import json
from pathlib import Path
import struct
import unittest
import tempfile
from roll_oracle import roll_publication, preparing_header, load_image
from storage_oracle import Invalid, crc32c, fields, partition_state_payload
ROOT=Path(__file__).resolve().parents[1]/'tests/fixtures/kas-18'
def literal(name):return bytes.fromhex((ROOT/(name+'.hex')).read_text())
def expected(second=False):return json.loads((ROOT/('second-expectation.json' if second else 'expectation.json')).read_text())
def images(second=False):
    if second:return [literal(n) for n in ('active-state','second-intent-state','second-successor-header','second-active-state','checkpoint','successor-header','second-old-seal')]
    return [literal(n) for n in ('old-state','intent-state','successor-header','active-state','checkpoint','old-header','old-seal')]
def rebuild(raw,changes=None,revision=None):
    f=fields(raw[112:],range(1,9));f.update(changes or {})
    payload=b''.join(struct.pack('<HHI',i,1,len(b))+b for i,b in sorted(f.items()))
    h=bytearray(raw[:112]);struct.pack_into('<Q',h,96,len(payload));struct.pack_into('<I',h,104,crc32c(payload))
    if revision is not None:struct.pack_into('<Q',h,88,revision)
    struct.pack_into('<I',h,108,crc32c(h[:108]));return bytes(h)+payload
def mutate_header(raw,offset,code,value):
    raw=bytearray(raw);struct.pack_into('<'+code,raw,offset,value);struct.pack_into('<I',raw,156,crc32c(raw[:156]));return bytes(raw)
def mutate_seal(raw,offset,code,value):
    raw=bytearray(raw);struct.pack_into('<'+code,raw,32+offset,value);struct.pack_into('<I',raw,24,crc32c(raw[:24]+raw[28:]));return bytes(raw)
def inventory(raw,entry,offset,code,value):
    f=fields(raw[112:],range(1,9));r=bytearray(f[4]);struct.pack_into('<'+code,r,4+48*entry+offset,value);return rebuild(raw,{4:bytes(r)})
class RollOracleTests(unittest.TestCase):
    def test_frozen_literal_hashes(self):
        for name,digest in json.loads((ROOT/'literal-sha256.json').read_text()).items():
            self.assertEqual(hashlib.sha256((ROOT/name).read_bytes()).hexdigest(),digest)
    def test_exact_first_and_second_roll_images(self):
        for second in (False,True):
            view=roll_publication(*images(second),expected(second))
            self.assertEqual(view['active']['state']['active'],4 if second else 3)
            self.assertEqual(view['checkpoint']['checkpoint']['c'],0)
            self.assertNotIn('pending_roll',view['active']['state'])
    def test_exact_same_preparing_header_resume(self):
        for second in (False,True):
            raw=images(second);view=preparing_header(raw[1],raw[2],expected(second))
            self.assertEqual(view['successor']['generation'],4 if second else 3)
    def test_no_header_only_second_roll_or_high_water_resume(self):
        raw=images(True);raw[6]=literal('old-seal')
        with self.assertRaises(Invalid):roll_publication(*raw,expected(True))
        # Correct candidate header alone and a burned H do not constitute intent.
        with self.assertRaisesRegex(Invalid,'Preparing'):preparing_header(literal('active-state'),literal('successor-header'),expected())
    def test_pending_checkpoint_sequence_cannot_exceed_terminal(self):
        raw=literal('intent-state');f=fields(raw[112:],range(1,9));ref=bytearray(f[5])
        struct.pack_into('<QQ',ref,16,8,320)
        with self.assertRaisesRegex(Invalid,'predecessor/successor'):partition_state_payload(rebuild(raw,{5:bytes(ref)})[112:])
    def test_pending_width_operation_and_bounds(self):
        raw=literal('intent-state');f=fields(raw[112:],range(1,9));p=f[8]
        changes=[b'',p[:-1],p+b'\0',bytes(16)+p[16:],p[:16]+struct.pack('<QQqq',0,3,18,18),p[:16]+struct.pack('<QQqq',1,1,18,18),p[:16]+struct.pack('<QQqq',1,4,18,18),p[:16]+struct.pack('<QQqq',1,3,-1,-1),p[:16]+struct.pack('<QQqq',1,3,18,17)]
        for pending in changes:
            with self.subTest(pending=pending.hex()),self.assertRaises(Invalid):partition_state_payload(rebuild(raw,{8:pending})[112:])
    def test_pending_triad_and_exact_inventory_conflicts(self):
        raw=literal('intent-state')
        bad=[rebuild(raw,{3:struct.pack('<Q',1)}),inventory(raw,0,16,'B',2),inventory(raw,1,16,'B',2),inventory(raw,1,16,'B',3),inventory(raw,0,24,'q',17),inventory(raw,1,8,'q',19),inventory(raw,1,0,'Q',4),inventory(raw,0,32,'Q',160),inventory(raw,0,40,'Q',0),inventory(raw,1,24,'q',18)]
        for image in bad:
            with self.subTest(image=image.hex()),self.assertRaises(Invalid):partition_state_payload(image[112:])
    def test_active_no_preparing_and_no_gaps_or_overlaps(self):
        raw=literal('second-active-state')
        for bad in (inventory(raw,2,16,'B',1),inventory(raw,1,8,'q',17),inventory(raw,1,8,'q',19),inventory(raw,0,16,'B',2),rebuild(raw,{3:struct.pack('<Q',1)})):
            with self.subTest(image=bad.hex()),self.assertRaises(Invalid):partition_state_payload(bad[112:])
    def test_repaired_crc_wrong_header_fields_and_identity(self):
        for offset,code,value in [(84,'i',8),(88,'Q',4),(96,'q',19),(104,'Q',0),(112,'q',19),(80,'i',1),(16,'B',9)]:
            raw=images();raw[2]=mutate_header(raw[2],offset,code,value)
            with self.subTest(offset=offset),self.assertRaises(Invalid):roll_publication(*raw,expected())
    def test_repaired_crc_terminal_regression_or_wrong_source(self):
        for offset,code,value in [(0,'Q',6),(32,'q',-1),(40,'q',17),(48,'Q',9999),(56,'i',6),(16,'Q',0)]:
            raw=images();raw[6]=mutate_seal(raw[6],offset,code,value)
            with self.subTest(offset=offset),self.assertRaises(Invalid):roll_publication(*raw,expected())
    def test_epoch_advance_does_not_rewrite_creation_header(self):
        raw=images();e=expected();e['terminal_epoch']=9;e['target_epoch']=9
        raw[6]=mutate_seal(raw[6],56,'i',9);raw[2]=mutate_header(raw[2],84,'i',9)
        self.assertEqual(roll_publication(*raw,e)['successor']['epoch'],9)
        raw[6]=mutate_seal(raw[6],56,'i',6);e['terminal_epoch']=6
        with self.assertRaises(Invalid):roll_publication(*raw,e)
    def test_old_header_binds_retained_predecessor_not_checkpoint_generation(self):
        raw=images(True);raw[5]=mutate_header(raw[5],104,'Q',2)
        with self.assertRaisesRegex(Invalid,'retained predecessor'):roll_publication(*raw,expected(True))
        raw=images();raw[5]=mutate_header(raw[5],104,'Q',0)
        self.assertEqual(roll_publication(*raw,expected())['old']['state']['active'],1)
    def test_successor_epoch_cannot_regress_from_terminal_epoch(self):
        raw=images();raw[2]=mutate_header(raw[2],84,'i',6);e=expected();e['target_epoch']=6
        with self.assertRaisesRegex(Invalid,'terminal seal'):roll_publication(*raw,e)
    def test_repaired_crc_revision_control_checkpoint_and_inventory_deltas(self):
        mutations=[(1,rebuild(literal('intent-state'),revision=3)),(3,rebuild(literal('active-state'),{6:b'\x99'*16})),(1,rebuild(literal('intent-state'),{7:struct.pack('<Q',2)})),(3,rebuild(literal('active-state'),{2:struct.pack('<q',1)})),(3,inventory(literal('active-state'),0,40,'Q',8))]
        for slot,bad in mutations:
            raw=images();raw[slot]=bad
            with self.subTest(slot=slot),self.assertRaises(Invalid):roll_publication(*raw,expected())
        raw=images();f=fields(raw[3][112:],range(1,9));ref=bytearray(f[5]);ref[-1]^=1;raw[3]=rebuild(raw[3],{5:bytes(ref)})
        with self.assertRaises(Invalid):roll_publication(*raw,expected())
    def test_expected_inputs_never_supply_authority_or_permit_generation_reuse(self):
        for key,value in [('evidence_kind','durable-grant'),('scope','Serving'),('generation',2),('roll_operation','99'*16),('old_generation',3),('c',19),('old_state_revision',2)]:
            e=expected();e[key]=value
            with self.subTest(key=key),self.assertRaises(Invalid):roll_publication(*images(),e)
    def test_consecutive_sealed_sequences_must_advance(self):
        raw=literal('second-active-state')
        for sequence in (6,7):
            with self.subTest(sequence=sequence),self.assertRaisesRegex(Invalid,'sequence chain'):
                partition_state_payload(inventory(raw,1,40,'Q',sequence)[112:])
        # Same C is legitimate after an actual command-only group; the sequence
        # still advances. This is a shape test, not proof of the group's bytes.
        changed=inventory(raw,1,24,'q',18)
        changed=inventory(changed,2,8,'q',18)
        self.assertEqual(partition_state_payload(changed[112:])['inventory'][1]['sequence'],8)
    def test_inventory_ceiling_uses_normative_bound_not_two_segment_shortcut(self):
        raw=literal('old-state')
        entries=[]
        for index in range(512):
            active=index==511
            entries.append(struct.pack('<QqB7xqQQ',index+1,index,2 if active else 3,-1 if active else index+1,0 if active else 320,0 if active else index+1))
        ref=bytearray(fields(raw[112:],range(1,9))[5]);struct.pack_into('<Q',ref,0,1000)
        changes={1:struct.pack('<Q',1000),3:struct.pack('<Q',512),4:struct.pack('<I',512)+b''.join(entries),5:bytes(ref)}
        view=partition_state_payload(rebuild(raw,changes)[112:]);self.assertEqual(len(view['inventory']),512)
        changes[4]=struct.pack('<I',513)+b''.join(entries)+entries[-1]
        with self.assertRaisesRegex(Invalid,'count'):partition_state_payload(rebuild(raw,changes)[112:])
    def test_cli_hex_bounds_and_malformed_ascii(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'bad.hex'
            for data in (b'not hex',b'ff\xff'):
                path.write_bytes(data)
                with self.assertRaises(Invalid):load_image(path)
            with path.open('wb') as out:out.truncate(3*(32*1024*1024+112)+1)
            with self.assertRaises(Invalid):load_image(path)
        self.assertEqual(load_image(ROOT/'successor-header.hex'),literal('successor-header'))
    def test_existing_stable_state_shape_unchanged(self):
        view=partition_state_payload(literal('old-state')[112:]);self.assertNotIn('pending_roll',view)
        self.assertEqual((view['active'],view['high_water'],view['checkpoint_generation']),(1,2,2))
if __name__=='__main__':unittest.main(verbosity=2)
