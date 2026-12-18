"""Standard-library tests; CLI integration uses real subprocesses and a local fake FS."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("hdfs_compare", Path(__file__).with_name("hdfs-compare.py"))
TOOL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(TOOL)

FAKE = r'''
import os, pathlib, shutil, sys
sys.stdout.reconfigure(newline='\n')
args=sys.argv[1:]
assert args[0]=='dfs' and args[1]=='-fs'
assert os.environ.get('HADOOP_USER_NAME')=='tester'
base=pathlib.Path(os.environ['FAKE_HDFS_DIR'])
args=args[3:]
op=args.pop(0)
def remote(p):
 assert p.startswith('/tmp/hdfs-compare-')
 result=base/p.lstrip('/')
 assert base.resolve() in result.resolve().parents
 return result
try:
 if op=='-mkdir': remote(args[0]).mkdir(parents=args[0].count('/')==2,exist_ok=False)
 elif op=='-put':
  src,dest=args;dest=remote(dest)
  if dest.exists():raise FileExistsError('already exists')
  dest.write_bytes(pathlib.Path(src).read_bytes())
 elif op=='-get':
  src,dest=args
  with open(dest,'xb') as output:output.write(remote(src).read_bytes())
 elif op=='-cat':
  data=remote(args[0]).read_bytes()
  if os.environ.get('FAKE_CORRUPT') and args[0].endswith('/source.bin'):data=b'corrupt'
  sys.stdout.buffer.write(data)
 elif op=='-mv':remote(args[0]).rename(remote(args[1]))
 elif op=='-stat':
  fmt,path=args;p=remote(path);print(p.name+':'+str(p.stat().st_size))
 elif op=='-test':sys.exit(0 if remote(args[1]).exists() else 1)
 elif op=='-rm':
  p=remote(args[-1])
  if p.is_dir():shutil.rmtree(p)
  elif p.exists():p.unlink()
  print('Deleted '+args[-1])
 else:raise ValueError(op)
except Exception as e:
 print(type(e).__name__+': '+str(e),file=sys.stderr);sys.exit(1)
'''

class CompareTests(unittest.TestCase):
    def invoke(self, extra=(), corrupt=False):
        with tempfile.TemporaryDirectory() as local:
            fake=Path(local)/"fake.py";fake.write_text(FAKE,encoding="utf-8")
            storage=Path(local)/"remote";storage.mkdir()
            original=subprocess.run
            def launch(argv, **kwargs):
                environment=kwargs["env"].copy();environment["FAKE_HDFS_DIR"]=str(storage)
                if corrupt:environment["FAKE_CORRUPT"]="1"
                kwargs["env"]=environment
                return original([sys.executable,str(fake),*argv[1:]],**kwargs)
            output=io.StringIO()
            with patch.object(TOOL.subprocess,"run",side_effect=launch),contextlib.redirect_stdout(output):
                code=TOOL.main(["--native-bin","fake-native","--native-uri","hdfs://localhost:9000","--native-user","tester","--bytes","64",*extra])
            self.assertFalse(list(storage.rglob(".owner")))
            self.assertFalse(any(p.is_dir() and p.name.startswith("hdfs-compare-") for p in storage.rglob("*")))
            return code,json.loads(output.getvalue())

    def test_native_only_real_subprocesses_binary_integrity_and_cleanup(self):
        code,report=self.invoke()
        self.assertEqual(code,0)
        self.assertEqual(report["comparison"]["mode"],"native_observation")
        self.assertTrue(report["native"]["passed"])
        self.assertEqual(len(report["native"]["samples"]),5)
        self.assertTrue(report["native"]["cleanup"]["confirmed_absent"])
        for sample in report["native"]["samples"]:
            self.assertEqual(sample["download"]["sha256"],report["expected_sha256"])
            self.assertNotEqual(sample["actions"]["duplicate_put"]["exit"],0)
        self.assertEqual(report["native"]["process_wall_time"]["put"]["samples"],5)

    def test_reference_comparison_reports_normalized_outputs(self):
        code,report=self.invoke(["--reference-bin","fake-reference","--reference-uri","hdfs://localhost:9001"])
        self.assertEqual(code,0)
        self.assertTrue(report["comparison"]["both_workloads_passed"])
        self.assertTrue(report["comparison"]["all_exit_and_normalized_stdout_equal"])
        self.assertTrue(report["comparison"]["payload_hashes_match_expected"])
        self.assertTrue(any(not r["stdout_equal"] for r in report["comparison"]["operations"]))

    def test_corrupt_cat_fails_workload_but_still_cleans(self):
        code,report=self.invoke(corrupt=True)
        self.assertEqual(code,1)
        self.assertFalse(report["native"]["passed"])
        self.assertTrue(report["native"]["cleanup"]["confirmed_absent"])

    def test_refuses_unowned_root_or_bad_marker(self):
        root="/tmp/hdfs-compare-"+"a"*32
        with patch.object(TOOL,"execute") as execute:
            self.assertFalse(TOOL.cleanup("x","hdfs://x:1","tester","/tmp",root,b"token",True,1)["attempted"])
            execute.assert_not_called()
            self.assertFalse(TOOL.cleanup("x","hdfs://x:1","tester",root,root,b"token",False,1)["attempted"])
            execute.assert_not_called()
        bad={"exit":0,"error":None,"stdout_base64":"YmFk"}
        with patch.object(TOOL,"execute",return_value=bad) as execute:
            self.assertFalse(TOOL.cleanup("x","hdfs://x:1","tester",root,root,b"token",True,1)["attempted"])
            self.assertEqual(execute.call_count,1)

    def test_validation_before_any_external_command(self):
        with patch.dict(os.environ,{"HADOOP_USER_NAME":""}),patch.object(TOOL,"execute") as execute,contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):TOOL.main(["--native-bin","x","--native-uri","hdfs://localhost:1"])
            with self.assertRaises(SystemExit):TOOL.main(["--native-bin","x","--native-uri","hdfs://localhost:1","--native-user","tester","--reference-bin","y"])
            execute.assert_not_called()

    def test_timeout_reports_uncertain_status(self):
        with patch.object(TOOL.subprocess,"run",side_effect=subprocess.TimeoutExpired(["x"],1,output=b"partial")):
            result=TOOL.execute("x","hdfs://localhost:1","tester",["-ls"],1)
        self.assertIsNone(result["exit"])
        self.assertEqual(TOOL.stdout_bytes(result),b"partial")
        self.assertFalse(TOOL.success(result))

if __name__=="__main__":unittest.main()

