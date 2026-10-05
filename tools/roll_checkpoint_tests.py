#!/usr/bin/env python3
"""Constructed CP chain after header-only roll, not observed roll/CP commit."""
import copy,hashlib,json,struct,unittest
from pathlib import Path
from checkpoint_oracle import checkpoint_publication
from storage_oracle import Invalid,fields,snapshot
from test_checkpoint_oracle import changed_field,changed_scalar
from roll_oracle_tests import rebuild
from roll_source_tests import literal,journals,refs
ROOT=Path(__file__).resolve().parents[1];FIX=ROOT/'tests/fixtures/kas-18/retained-checkpoint'
def images(codec):return [bytes.fromhex((FIX/f'{codec}-{name}.hex').read_text()) for name in ('old','burn')]+[literal('checkpoint')]+[bytes.fromhex((FIX/f'{codec}-{name}.hex').read_text()) for name in ('checkpoint','final')]
def expected(codec):return json.loads((FIX/f'{codec}-expected.json').read_text())
def sources(codec):return [journals(codec)[0],literal('successor-header')]
class RetainedCheckpointTests(unittest.TestCase):
 def test_frozen_model_fixture_hashes(self):
  for name,digest in json.loads((FIX/'literal-sha256.json').read_text()).items():self.assertEqual(hashlib.sha256((FIX/name).read_bytes()).hexdigest(),digest)
 def test_header_only_active_does_not_replace_committed_source(self):
  for codec in ('none','lz4'):
   view=checkpoint_publication(*images(codec),expected(codec),journals=sources(codec),references=refs(codec))
   self.assertEqual((view['retained_source'],view['captured_c'],view['generation']),(1,18,4))
 def test_sealed_source_cannot_pass_shape_without_full_replay(self):
  with self.assertRaisesRegex(Invalid,'complete-source qualification'):checkpoint_publication(*images('none'),expected('none'))
 def test_missing_foreign_or_wrong_predecessor_physical_sources_refused(self):
  raw=sources('none');wrong=bytearray(raw[1]);struct.pack_into('<Q',wrong,104,2)
  from storage_oracle import crc32c
  struct.pack_into('<I',wrong,156,crc32c(wrong[:156]))
  for source in (raw[:1],[raw[0],bytes(wrong)],[journals('lz4')[0],raw[1]]):
   with self.assertRaises(Invalid):checkpoint_publication(*images('none'),expected('none'),journals=source,references=refs('none'))
 def test_repaired_checkpoint_source_and_state_hash_cannot_select_header_only(self):
  for generation in (3,4):
   raw=images('none');raw[3]=changed_field(raw[3],3,struct.pack('<QQQ',generation,7,len(sources('none')[0])))
   state=fields(raw[4][112:],range(1,9));raw[4]=rebuild(raw[4],{5:state[5][:32]+hashlib.sha256(raw[3]).digest()})
   exp=expected('none');exp['checkpoint']['source']=generation
   with self.assertRaises(Invalid):checkpoint_publication(*raw,exp,journals=sources('none'),references=refs('none'))
 def test_repaired_projection_time_still_requires_exact_prefix(self):
  raw=images('none');exp=expected('none');exp['checkpoint']['time']+=1
  raw[3]=changed_scalar(raw[3],7,'q',exp['checkpoint']['time']);state=fields(raw[4][112:],range(1,9));raw[4]=rebuild(raw[4],{5:state[5][:32]+hashlib.sha256(raw[3]).digest()})
  with self.assertRaisesRegex(Invalid,'complete replay projection'):checkpoint_publication(*raw,exp,journals=sources('none'),references=refs('none'))
 def test_pending_roll_cannot_enter_checkpoint_publication(self):
  raw=images('none');pending=bytes.fromhex('77'*16)+struct.pack('<QQqq',1,3,18,18)
  for i in (0,1,4):
   values=fields(raw[i][112:],range(1,9));inv=bytearray(values[4]);inv[4+48+16]=1
   raw[i]=rebuild(raw[i],{3:struct.pack('<Q',0),4:bytes(inv),8:pending})
  with self.assertRaisesRegex(Invalid,'stable state without pending roll'):
   checkpoint_publication(*raw,expected('none'),journals=sources('none'),references=refs('none'))
 def test_repaired_old_checkpoint_hash_still_requires_exact_birth_prefix(self):
  raw=images('none');raw[2]=changed_scalar(raw[2],7,'q',1);digest=hashlib.sha256(raw[2]).digest()
  for i in (0,1):
   values=fields(raw[i][112:],range(1,9));raw[i]=rebuild(raw[i],{5:values[5][:32]+digest})
  with self.assertRaisesRegex(Invalid,'complete replay projection'):
   checkpoint_publication(*raw,expected('none'),journals=sources('none'),references=refs('none'))
 def test_sealed_terminal_and_birth_lifecycle_are_not_relaxed(self):
  for field in ('terminal','operation'):
   raw=images('none')
   for i in (0,1,4):
    values=fields(raw[i][112:],range(1,9))
    if field=='terminal':
     inv=bytearray(values[4]);struct.pack_into('<Q',inv,4+32,len(sources('none')[0])+1);raw[i]=rebuild(raw[i],{4:bytes(inv)})
    else:raw[i]=rebuild(raw[i],{6:bytes.fromhex('99'*16)})
   with self.assertRaises(Invalid):checkpoint_publication(*raw,expected('none'),journals=sources('none'),references=refs('none'))
if __name__=='__main__':unittest.main()
