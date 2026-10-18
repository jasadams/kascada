import os, pathlib, re, subprocess, json, time, signal
root=pathlib.Path("docs/evidence/kas-63")
artifact="/home/jason/.cache/kascada-kas63-target-20261018/debug/deps/kascada-07c43374dd3a3027"
selected=json.loads((root/"oracle-repair-selection.json").read_text())
for driver in ("native","polling"):
    env=os.environ.copy(); env["KASCADA_TEST_DRIVER"]=driver
    for index,name in enumerate(selected):
        log=root/("oracle-repair-"+driver+"-"+str(index).zfill(3)+".log")
        start=time.monotonic(); deadline=60 if "coordinator_snapshot_tests::" in name else 300; timeout=False
        with log.open("w") as out:
            process=subprocess.Popen([artifact,"--exact",name,"--nocapture","--test-threads=1"],stdout=out,stderr=subprocess.STDOUT,env=env,start_new_session=True)
            try: code=process.wait(timeout=deadline)
            except subprocess.TimeoutExpired:
                timeout=True; os.killpg(process.pid,signal.SIGTERM)
                try: code=process.wait(timeout=5)
                except subprocess.TimeoutExpired: os.killpg(process.pid,signal.SIGKILL); code=process.wait()
        result={"driver":driver,"name":name,"returncode":code,"timeout":timeout,"deadline_seconds":deadline,"elapsed_seconds":round(time.monotonic()-start,3),"log":str(log)}
        with (root/"oracle-repair-results.jsonl").open("a") as journal: journal.write(json.dumps(result)+"\n")
        print(json.dumps(result),flush=True)
