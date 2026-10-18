#!/usr/bin/env python3
"""One bounded default-parallel unchanged-artifact diagnostic, not qualification."""
import hashlib,json,os,pathlib,resource,signal,subprocess,time
root=pathlib.Path(__file__).resolve().parent
artifact=pathlib.Path('/home/jason/.cache/kascada-kas64-target-20261018/debug/deps/kascada-07c43374dd3a3027')
expected='aa02c4ac5621ef231840518f541ee162f3b0bcc6210698c33c0b10aa93193b62'
assert hashlib.sha256(artifact.read_bytes()).hexdigest()==expected
command=[str(artifact),'--nocapture']
log=root/'lib-default-parallel-native06-diagnostic.log'
assert not log.exists()
start=time.monotonic()
env=dict(os.environ,KASCADA_TEST_DRIVER='native',RUST_BACKTRACE='1')
row=dict(command=command,artifact_sha256=expected,source_manifest='wake-source-inputs-05.json',diagnostic_environment={'KASCADA_TEST_DRIVER':'native','RUST_BACKTRACE':'1'},external_bound_seconds=300,core_limit=resource.getrlimit(resource.RLIMIT_CORE),core_pattern=pathlib.Path('/proc/sys/kernel/core_pattern').read_text().strip(),log=log.name)
with log.open('wb',buffering=0) as out:
 child=subprocess.Popen(command,env=env,stdout=out,stderr=subprocess.STDOUT,start_new_session=True)
 row.update(pid=child.pid,process_group=os.getpgid(child.pid))
 (root/'lib-default-parallel-native06-diagnostic-outcome.json').write_text(json.dumps(row,indent=2)+'\n')
 timeout=False
 try:status=child.wait(timeout=300)
 except subprocess.TimeoutExpired:
  timeout=True;os.killpg(child.pid,signal.SIGTERM)
  try:status=child.wait(timeout=5)
  except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL);status=child.wait()
row.update(exit=status,signal=-status if status<0 else None,timeout=timeout,elapsed_seconds=round(time.monotonic()-start,3),raw_log_sha256=hashlib.sha256(log.read_bytes()).hexdigest())
(root/'lib-default-parallel-native06-diagnostic-outcome.json').write_text(json.dumps(row,indent=2)+'\n')
print(json.dumps(row),flush=True)
raise SystemExit(0 if status==0 and not timeout else 1)
