#!/usr/bin/env python3
"""Probe io_uring creation on this host and a disposable default-policy container."""
import argparse
import json
from pathlib import Path
import platform
import subprocess
import tempfile
import uuid

SOURCE = r'''
#include <linux/io_uring.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>
int main(void) {
    struct io_uring_params params = {0};
    int fd = syscall(__NR_io_uring_setup, 8, &params);
    int err = fd < 0 ? errno : 0;
    printf("{\"io_uring_setup_succeeded\":%s,\"errno\":%d,\"error\":\"%s\",\"sq_entries\":%u,\"cq_entries\":%u,\"features\":%u}\n",
           fd >= 0 ? "true" : "false", err, strerror(err), params.sq_entries, params.cq_entries, params.features);
    if (fd >= 0) close(fd);
    return 0;
}
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--image', default='414a398990af')
    parser.add_argument('--seccomp', type=Path)
    args = parser.parse_args()
    if args.output.exists():
        parser.error('output must be new')
    result = {'platform': platform.platform(), 'kernel': platform.release(),
              'io_uring_disabled': Path('/proc/sys/kernel/io_uring_disabled').read_text().strip(),
              'proc_status': [line for line in Path('/proc/self/status').read_text().splitlines()
                              if line.startswith(('Seccomp:', 'Cpus_allowed_list:'))],
              'host_load': Path('/proc/loadavg').read_text().strip(),
              'scope': 'Ring creation only; actual network/file/sync support must be exercised separately.'}
    name = 'kascada-kas3-preflight-' + uuid.uuid4().hex[:8]
    with tempfile.TemporaryDirectory(prefix='kascada-kas3-preflight-') as directory:
        path = Path(directory)
        (path/'probe.c').write_text(SOURCE)
        subprocess.run(['cc','-O2','-Wall','-Wextra',str(path/'probe.c'),'-o',str(path/'probe')],check=True,timeout=60,capture_output=True)
        result['host'] = json.loads(subprocess.check_output([str(path/'probe')],timeout=5))
        image = subprocess.check_output(['podman','image','inspect',args.image,'--format','{{.Id}}'],timeout=15,text=True).strip()
        argv = ['podman','run','--rm','--pull=never','--name',name,'--label','io.kascada.kas3-owner=preflight',
                '--network=none','--cpus=1','--memory=64m','--security-opt=label=disable',
                '-v',str(path/'probe')+':/tmp/kas3-probe:ro',image,'/tmp/kas3-probe']
        if args.seccomp:
            argv[argv.index(image):argv.index(image)] = ['--security-opt', 'seccomp='+str(args.seccomp.resolve())]
        result['container_command'] = argv
        try:
            run = subprocess.run(argv,capture_output=True,text=True,timeout=30)
            result['container'] = {'exit_code':run.returncode,'stderr':run.stderr}
            if run.returncode == 0:
                result['container']['probe'] = json.loads(run.stdout)
        except subprocess.TimeoutExpired:
            result['container'] = {'timed_out':True}
        finally:
            check = subprocess.run(['podman','container','exists',name],timeout=15)
            if check.returncode == 0:
                subprocess.run(['podman','rm','--force',name],check=True,timeout=30,capture_output=True)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({'host':result['host'],'container':result['container']}))


if __name__ == '__main__':
    main()
