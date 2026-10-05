import os
from pathlib import Path
import struct
import subprocess
import tempfile
import unittest
from append_authority_oracle import crc32c,decode

class AuthorityOracle(unittest.TestCase):
    def test_actual_issuer_record_and_strict_damage_refusal(self):
        executable=os.environ.get("KASCADA_AUTHORITY_ORACLE_EXE")
        if not executable:
            self.skipTest("set KASCADA_AUTHORITY_ORACLE_EXE to the built GNU unit-test artifact")
        with tempfile.TemporaryDirectory(prefix="kascada-authority-oracle-") as path:
            env=dict(os.environ,KASCADA_AUTHORITY_ORACLE_ROOT=path)
            subprocess.run([executable,"--exact","storage::authority::tests::authority_oracle_child",
                "--test-threads=1"],env=env,check=True,capture_output=True,timeout=30)
            stat=Path(path).stat()
            data=Path(path,".qualification-append.authority").read_bytes()
            expected=dict(device=stat.st_dev,inode=stat.st_ino,epoch=7,incarnation=1,first=42,last=46)
            self.assertEqual(decode(data,**expected)["first"],42)
            self.assertEqual(len(list(Path(path).iterdir())),1)
            for short in range(len(data)):
                with self.assertRaises(ValueError): decode(data[:short],**expected)
            with self.assertRaises(ValueError): decode(data+b"x",**expected)
            for at in (0,8,10,12,16,24,32,48,64,80,96,100,104,120,128,136,144,152,160,187):
                damaged=bytearray(data);damaged[at]^=1
                struct.pack_into("<I",damaged,188,crc32c(damaged[:188]))
                with self.assertRaises(ValueError,msg=f"checksum-valid change at {at}"):
                    decode(damaged,**expected)
    def test_independent_castagnoli_vector(self):
        self.assertEqual(crc32c(b"123456789"),0xe3069283)

if __name__ == "__main__": unittest.main()
