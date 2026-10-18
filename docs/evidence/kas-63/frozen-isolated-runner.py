import os, pathlib, re, subprocess, json, time, signal
root=pathlib.Path("docs/evidence/kas-63")
artifact="/home/jason/.cache/kascada-kas63-target-20261018/debug/deps/kascada-07c43374dd3a3027"
names=[s[:-6] for s in (root/"frozen-lib-test-list.txt").read_text().splitlines() if s.endswith(": test")]
for driver in ("native","polling"):
    text=(root/("frozen-"+driver+"-relocated-inventory.log")).read_text()
    completed=set(re.findall(r"^test (.+?) \.\.\. (?:ok|ignored)$",text,re.M))
    selected=[n for n in names if n not in completed]
    (root/("frozen-isolated-"+driver+"-selection.json")).write_text(json.dumps(selected,indent=2)+"\n")
    env=os.environ.copy(); env["KASCADA_TEST_DRIVER"]=driver
    for index,name in enumerate(selected):
        log=root/("frozen-isolated-"+driver+"-"+str(index).zfill(3)+".log")
        start=time.monotonic(); deadline=300; timeout=False
        with log.open("w") as out:
            process=subprocess.Popen([artifact,"--exact",name,"--nocapture","--test-threads=1"],stdout=out,stderr=subprocess.STDOUT,env=env,start_new_session=True)
            try: code=process.wait(timeout=deadline)
            except subprocess.TimeoutExpired:
                timeout=True; os.killpg(process.pid,signal.SIGTERM)
                try: code=process.wait(timeout=5)
                except subprocess.TimeoutExpired: os.killpg(process.pid,signal.SIGKILL); code=process.wait()
        result={"driver":driver,"name":name,"returncode":code,"timeout":timeout,"deadline_seconds":deadline,"elapsed_seconds":round(time.monotonic()-start,3),"log":str(log)}
        with (root/"frozen-isolated-results.jsonl").open("a") as journal: journal.write(json.dumps(result)+"\n")
        print(json.dumps(result),flush=True)
