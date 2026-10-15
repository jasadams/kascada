"""Isolated wrapper failure controls; no broker/unit acceptance evidence."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location('kas23_runtime',Path(__file__).with_name('runtime.py'))
runtime=importlib.util.module_from_spec(spec);spec.loader.exec_module(runtime)


class CleanupFailureControls(unittest.TestCase):
    def test_stop_failures_always_reap_and_persist_timeout(self):
        for failure in (subprocess.TimeoutExpired(['systemctl'],60),OSError('isolated stop failure')):
            with self.subTest(failure=type(failure).__name__),tempfile.TemporaryDirectory() as directory:
                output=Path(directory)
                command=[sys.executable,'-c','import time;time.sleep(20)','--unit=kas23-isolated-cleanup-control']
                with (output/'stdout').open('w') as stdout,(output/'stderr').open('w') as stderr,patch.object(runtime.subprocess,'run',side_effect=failure) as stop:
                    result=runtime.execute(command,output,os.environ,stdout,stderr,output,'control',timeout=.05)
                stop.assert_called_once_with(['systemctl','--user','stop','kas23-isolated-cleanup-control'],capture_output=True,text=True,timeout=60)
                self.assertEqual(result['exit'],124)
                self.assertTrue(result['cleanup']['unit_cleanup_incomplete'])
                self.assertIsNotNone(result['cleanup']['owned_process_exit'])
                self.assertNotIn('process_cleanup_incomplete',result['cleanup'])
                saved=json.loads((output/'control.result.json').read_text())
                self.assertEqual(saved['exit'],124)
                self.assertEqual(saved['cleanup'],result['cleanup'])


if __name__=='__main__':unittest.main()
