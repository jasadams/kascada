#!/usr/bin/env python3
"""Offline independent reference vectors. No Kascada serializer imports.
Builds only an explicitly supplied pinned librdkafka source in an owned build
folder; never changes the source checkout or Maven artifacts.
"""
import argparse, hashlib, json, pathlib, subprocess, zipfile
BASE=pathlib.Path(__file__).resolve().parent
ARTIFACTS=['org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar','org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar','org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar']
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def run(command,records,timeout=180):
 result=subprocess.run(list(map(str,command)),capture_output=True,text=True,timeout=timeout)
 records.append({'command':list(map(str,command)),'exit_code':result.returncode,'stdout':result.stdout,'stderr':result.stderr})
 if result.returncode:raise RuntimeError(records[-1])
 return result
def main():
 parser=argparse.ArgumentParser();parser.add_argument('--maven',type=pathlib.Path,default=pathlib.Path.home()/'.m2/repository');parser.add_argument('--rdkafka-source',required=True,type=pathlib.Path);parser.add_argument('--build',required=True,type=pathlib.Path);parser.add_argument('--output',type=pathlib.Path,default=BASE/'vectors');args=parser.parse_args()
 source=args.rdkafka_source.resolve();build=args.build.resolve();out=args.output.resolve();out.mkdir(parents=True,exist_ok=True)
 if source==build or source in build.parents:raise ValueError('build must be outside reference source')
 jars=[args.maven/p for p in ARTIFACTS];classpath=':'.join(map(str,jars));commands=[]
 with zipfile.ZipFile(jars[0]) as archive:
  properties=archive.read('kafka/kafka-version.properties').decode();assert 'version=3.4.0' in properties
 source_files=['src/rdkafka_msgset_writer.c','src/rdkafka_lz4.c','src/lz4.c','src/rdkafka.h']
 before={p:digest(source/p) for p in source_files}
 run(['java','-version'],commands)
 run(['java','-cp',classpath,BASE/'Generate.java',out],commands,30)
 run(['cmake','-S',source,'-B',build,'-DRDKAFKA_BUILD_STATIC=ON','-DRDKAFKA_BUILD_EXAMPLES=OFF','-DRDKAFKA_BUILD_TESTS=OFF','-DWITH_SSL=OFF','-DWITH_SASL=OFF','-DWITH_CURL=OFF','-DWITH_ZLIB=OFF','-DWITH_ZSTD=OFF','-DENABLE_LZ4_EXT=OFF'],commands)
 config=build/'generated/config.h';generated=config.read_text()
 # Upstream CMake emits define0, but rdkafka_conf.c uses #ifdef for this flag.
 # Fix only generated configuration, not any reference serializer/source file.
 config.write_text(generated.replace('#define WITH_OAUTHBEARER_OIDC 0','#undef WITH_OAUTHBEARER_OIDC'))
 run(['cmake','--build',build,'-j','2'],commands)
 executable=build/'reference-producer'
 run(['cc','-O2','-I'+str(source/'src'),BASE/'generate.c',build/'src/librdkafka.a','-pthread','-lm','-ldl','-o',executable],commands)
 run(['python3',BASE/'capture.py',executable,out],commands,40)
 originals=[]
 for path in sorted(out.glob('*.batch')):
  decoded=json.loads(run(['java','-cp',classpath,BASE/'Decode.java',path],commands,30).stdout)
  assert len(decoded['records'])==3 and decoded['max_timestamp']==1010
  originals.append({'file':path.name,'sha256':digest(path),'decoded':decoded})
 boundaries=out/'boundaries'
 run(['java','-cp',classpath,BASE/'Boundaries.java',boundaries],commands,30)
 boundary_reports=[]
 for path in sorted(boundaries.glob('*.batch')):
  decoded=json.loads(run(['java','-cp',classpath,BASE/'Boundaries.java','--decode',path],commands,30).stdout)
  boundary_reports.append({'file':path.name,'sha256':digest(path),'decoded':decoded})
 (boundaries/'reference.json').write_text(json.dumps(boundary_reports,indent=2)+'\n')
 sizes=json.loads(run(['java','-cp',classpath,BASE/'Size.java'],commands,30).stdout)
 (out/'java-size-oracle.json').write_text(json.dumps(sizes,indent=2)+'\n')
 (out/'decoded-original.json').write_text(json.dumps(originals,indent=2)+'\n')
 after={p:digest(source/p) for p in source_files};assert before==after
 provenance={'scope':'Independent native codec vectors only; synthetic loopback peer is not a broker compatibility/durability test','kafka_properties':properties,'maven_artifacts':{str(p):digest(p) for p in jars},'librdkafka_source_files':before,'librdkafka_source_unchanged':True,'generated_configuration_sha256':digest(config),'configuration_workaround':'Only WITH_OAUTHBEARER_OIDC0 macro in generated build config is undefined because upstream uses #ifdef; all serializers unchanged','reference_producer_sha256':digest(executable),'reference_library_sha256':digest(build/'src/librdkafka.a'),'generators':{p.name:digest(p) for p in BASE.iterdir() if p.suffix in ['.py','.java','.c']},'commands':commands}
 (out/'generation-provenance.json').write_text(json.dumps(provenance,indent=2)+'\n')
if __name__=='__main__':main()
