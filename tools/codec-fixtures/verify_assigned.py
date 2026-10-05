#!/usr/bin/env python3
"""Independent pinned Java verification of artifacts emitted by native codec tests."""
import argparse,hashlib,json,pathlib,subprocess
BASE=pathlib.Path(__file__).resolve().parent
JARS=['org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar','org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar','org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar']
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def main():
 parser=argparse.ArgumentParser();parser.add_argument('assigned',type=pathlib.Path);parser.add_argument('--maven',type=pathlib.Path,default=pathlib.Path.home()/'.m2/repository');parser.add_argument('--output',type=pathlib.Path,default=BASE/'vectors/java-decoder-evidence.json');args=parser.parse_args();classpath=':'.join(str(args.maven/p) for p in JARS)
 def decode(path):
  if not path.is_file():raise ValueError('missing required real batch: '+str(path))
  command=['java','-cp',classpath,str(BASE/'Decode.java'),str(path)];result=subprocess.run(command,capture_output=True,text=True,timeout=30)
  if result.returncode:raise ValueError((command,result.stderr))
  return json.loads(result.stdout)
 reports=[]
 for original in sorted((BASE/'vectors').glob('*.batch')):
  reference=decode(original)
  targets=[args.assigned/(original.stem+'.assigned.batch')]
  if original.stem.startswith('java-'):targets.append(args.assigned/(original.stem+'.reconciled.batch'))
  for path in targets:
   assigned=decode(path);normalized=json.loads(json.dumps(assigned))
   if assigned['base_offset']!=100 or assigned['leader_epoch']!=3:raise ValueError('assigned header')
   for record in normalized['records']:record['offset']-=100
   for key in ('base_offset','leader_epoch'):normalized[key]=reference[key]
   if normalized!=reference:raise ValueError('independent decoded metadata changed')
   reports.append({'source':original.name,'assigned':path.name,'source_sha256':sha(original),'assigned_sha256':sha(path),'decoded_original':reference,'decoded_assigned':assigned,'record_metadata_equal_except_offsets':True})
 bad=args.assigned/'java-lz4.bad-last-literals.batch'
 if not bad.is_file():raise ValueError('missing malformed real batch')
 result=subprocess.run(['java','-cp',classpath,str(BASE/'Decode.java'),str(bad)],capture_output=True,text=True,timeout=30)
 if result.returncode==0 or 'LZ4Exception' not in result.stderr:raise ValueError('reference must reject actual malformed LZ4 payload')
 evidence={'client_version':'3.4.0','command':['java','-cp',classpath,str(BASE/'Decode.java'),'INPUT'],'valid':reports,'malformed_lz4':{'sha256':sha(bad),'bytes':bad.stat().st_size,'exit_code':result.returncode,'stderr':result.stderr},'scope':'Independent real client decoder of codec header plans; not broker/durable-recovery acceptance'}
 args.output.write_text(json.dumps(evidence,indent=2)+'\n')
if __name__=='__main__':main()
