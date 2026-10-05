import hashlib, json, os, pathlib, re, signal, subprocess, sys, time, tarfile
assert len(sys.argv)==2, 'requires exact actual ENOSPC test name'
enospc_test=sys.argv[1]
root = pathlib.Path('/home/jason/repos/kascada')
output = root / 'docs/evidence/kas-17/qualification/frozen-supervised-readiness-final'
output.mkdir(exist_ok=False)
def hashes():
    paths = [*root.glob('src/**/*.rs'), *root.glob('tests/**/*.rs'),
             *root.glob('tests/fixtures/**/*'), *root.glob('vendor/**/*.rs'), *root.glob('vendor/**/README*'),
             *root.glob('vendor/**/Cargo.toml'),
             *root.glob('tools/*.py'), *root.glob('tools/codec-fixtures/**/*'),
             *root.glob('.cargo/*'), root/'Cargo.toml', root/'Cargo.lock', root/'rust-toolchain.toml',
             root/'docs/evidence/kas-3/seccomp-io-uring.json']
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(set(paths)) if p.is_file() and '__pycache__' not in p.parts}
record = {'scope': 'Canonical committed checkpoints, concurrent append, actual process crashes and foundation regressions; below Kafka Serving/Arcstream, no engine restart recovery, physical power-loss or throughput claim',
          'started_unix': time.time(), 'source_sha256_before': hashes(), 'gnu_runs': [], 'runs': [],
          'enospc_test':enospc_test, 'orchestrator_sha256': hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest()}
(output/'orchestration.py').write_bytes(pathlib.Path(__file__).read_bytes())
(output/'verify-crash.py').write_bytes((root/'docs/evidence/kas-16/qualification/frozen-final/verify-crash.py').read_bytes())
record['crash_java_verifier_sha256']=hashlib.sha256((output/'verify-crash.py').read_bytes()).hexdigest()
with tarfile.open(output/'sources.tar.gz','w:gz') as archive:
    for name in record['source_sha256_before']:
        archive.add(root/name,arcname=name,recursive=False)
archive_path=output/'sources.tar.gz'
(output/'source-archive.json').write_text(json.dumps({'sha256':hashlib.sha256(archive_path.read_bytes()).hexdigest(),'inputs':record['source_sha256_before']},indent=2)+'\n')

def logged(argv, name, env=None):
    print('RUN '+name, flush=True)
    with (output/(name+'.stdout')).open('w') as stdout, (output/(name+'.stderr')).open('w') as stderr:
        process = subprocess.Popen(argv,cwd=root,env=env,stdout=stdout,stderr=stderr,start_new_session=True)
        try:
            code = process.wait(timeout=600)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid,signal.SIGTERM)
            try: process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid,signal.SIGKILL)
                process.wait()
            raise RuntimeError(f'{name}: owned process group exceeded600s deadline')
        except BaseException:
            if process.poll() is None:
                os.killpg(process.pid,signal.SIGTERM)
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid,signal.SIGKILL)
                    process.wait()
            raise
    return code
try:
    checks = [(['cargo','clippy','--offline','--all-targets','--','-D','warnings'], 'clippy'),
              (['cargo','fmt','--all','--','--check'], 'format'),
              (['python3','-m','unittest','discover','-s','tools','-p','test_*oracle.py'], 'independent-oracles'),
              (['python3','-m','unittest','discover','-s','tools','-p','test_qualify*.py'], 'qualification-tool-regressions')]
    record['checks']=[]
    for argv,name in checks:
        code=logged(argv,name)
        record['checks'].append({'command':argv,'exit':code})
        assert code==0, name
    for driver in ('polling','native'):
        argv=['cargo','test','--offline','--','--test-threads=1']
        env=dict(os.environ,KASCADA_TEST_DRIVER=driver,KASCADA_APPEND_CRASH_ORACLE='1', KASCADA_CHECKPOINT_ORACLE='1', KASCADA_CHECKPOINT_CRASH_ORACLE='1',
                 KASCADA_CHECKPOINT_EVIDENCE_DIR=str(output/('checkpoint-'+driver)),
                 KASCADA_CHECKPOINT_CRASH_EVIDENCE_DIR=str(output/('checkpoint-crash-'+driver)),
                 KASCADA_APPEND_CRASH_EVIDENCE_DIR=str(output/('crash-'+driver)),
                 KASCADA_LIBRDKAFKA_APPEND_EVIDENCE_DIR=str(output/('librdkafka-'+driver)))
        code=logged(argv,'gnu-'+driver,env)
        text=(output/('gnu-'+driver+'.stdout')).read_text()
        run={'driver':driver,'command':argv,'env':{k:env[k] for k in ('KASCADA_TEST_DRIVER','KASCADA_CHECKPOINT_ORACLE','KASCADA_CHECKPOINT_CRASH_ORACLE','KASCADA_CHECKPOINT_EVIDENCE_DIR','KASCADA_CHECKPOINT_CRASH_EVIDENCE_DIR','KASCADA_APPEND_CRASH_ORACLE','KASCADA_APPEND_CRASH_EVIDENCE_DIR','KASCADA_LIBRDKAFKA_APPEND_EVIDENCE_DIR')},'exit':code,
             'passed':sum(map(int,re.findall(r'test result: ok\. (\d+) passed',text)))}
        record['gnu_runs'].append(run)
        assert code==0, run
        java_argv=['python3',str(output/'verify-crash.py'),str(output/('crash-'+driver)),str(output/('crash-'+driver+'-java.json'))]
        java_code=logged(java_argv,'crash-java-'+driver)
        record.setdefault('crash_java_runs',[]).append({'command':java_argv,'exit':java_code})
        assert java_code==0, 'crash Java verification failed'
        rdkafka_argv=['python3','tools/verify_framed_native.py',str(output/('librdkafka-'+driver)),
                      '--sources','librdkafka','--scope','actor','--output',str(output/('librdkafka-'+driver+'-java.json'))]
        rdkafka_code=logged(rdkafka_argv,'librdkafka-java-'+driver)
        record.setdefault('librdkafka_java_runs',[]).append({'command':rdkafka_argv,'exit':rdkafka_code})
        assert rdkafka_code==0, 'librdkafka native Java verification failed'
    argv=['cargo','test','--offline','--target','x86_64-unknown-linux-musl','--no-run','--message-format=json']
    record['build_command']=argv
    code=logged(argv,'static-build')
    assert code==0, 'static build failed'
    rows=[json.loads(line) for line in (output/'static-build.stdout').read_text().splitlines()]
    assert rows[-1]=={'reason':'build-finished','success':True}
    artifacts=sorted({row['executable'] for row in rows if row.get('reason')=='compiler-artifact'
        and row.get('profile',{}).get('test') and row.get('executable')
        and row['manifest_path']==str(root/'Cargo.toml')})
    assert artifacts
    record['artifact_sha256_before']={p:hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest() for p in artifacts}
    assert record['source_sha256_before']==hashes(), 'sources changed during GNU/build'
    verifier=root/'docs/evidence/kas-17/checkpoint-source-verifier.py'
    record['checkpoint_source_verifier_sha256']=hashlib.sha256(verifier.read_bytes()).hexdigest()
    for driver in ('polling','native'):
        argv=['python3',str(verifier),'--artifacts',str(output/('checkpoint-'+driver)),
              '--derivatives',str(output/('checkpoint-java-'+driver)),
              '--output',str(output/('checkpoint-source-'+driver+'.json'))]
        code=logged(argv,'checkpoint-source-java-'+driver)
        record.setdefault('checkpoint_source_java_runs',[]).append({'command':argv,'exit':code})
        assert code==0, 'checkpoint independent source verification'
    assert record['checkpoint_source_verifier_sha256']==hashlib.sha256(verifier.read_bytes()).hexdigest()
    for driver in ('native','polling'):
        for memory in (768,1024):
            name=f'{driver}-{memory}'
            argv=['python3','tools/qualify_append.py','--ticket','kas17','--driver',driver,'--memory-mib',str(memory),'--output',str(output/name)]
            for artifact in artifacts: argv+=['--artifact',artifact]
            code=logged(argv,name+'-control')
            run={'driver':driver,'memory_mib':memory,'command':argv,'exit':code}
            record['runs'].append(run)
            assert code==0, run
            text=(output/name/'stdout.txt').read_text()
            run['passed']=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',text)))
            print('PASS '+name+' '+str(run['passed']),flush=True)
    libs=sorted({row['executable'] for row in rows if row.get('reason')=='compiler-artifact'
        and row.get('profile',{}).get('test') and row.get('executable')
        and row['manifest_path']==str(root/'Cargo.toml') and row.get('target',{}).get('kind')==['lib']})
    assert len(libs)==1, libs
    for driver in ('native','polling'):
        for memory in (768,1024):
            name=f'enospc-{driver}-{memory}'
            argv=['python3','tools/qualify_append.py','--ticket','kas17','--driver',driver,'--memory-mib',str(memory),
                  '--enospc-test',enospc_test,'--output',str(output/name),'--artifact',libs[0]]
            code=logged(argv,name+'-control')
            run={'driver':driver,'memory_mib':memory,'fault':'actual ENOSPC in isolated 2MiB tmpfs',
                 'command':argv,'exit':code}
            record['runs'].append(run)
            assert code==0, run
            text=(output/name/'stdout.txt').read_text()
            run['passed']=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',text)))
            assert run['passed']==1, run
            print('PASS '+name,flush=True)
    record['source_sha256_after']=hashes()
    assert record['source_sha256_before']==record['source_sha256_after'], 'sources changed during qualification'
    record['artifact_sha256_after']={p:hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest() for p in artifacts}
    assert record['artifact_sha256_before']==record['artifact_sha256_after'], 'artifacts changed during qualification'
    record['success']=True
except BaseException as error:
    record['error']=repr(error)
    raise
finally:
    record.setdefault('source_sha256_after', hashes())
    if 'artifact_sha256_before' in record:
        record.setdefault('artifact_sha256_after', {p:hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest() for p in record['artifact_sha256_before'] if pathlib.Path(p).is_file()})
    record['finished_unix']=time.time()
    (output/'verification.json').write_text(json.dumps(record,indent=2)+'\n')
