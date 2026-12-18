"""Standard-library regression tests for conservative protocol-scoped auditing."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("rpc_coverage", Path(__file__).with_name("rpc-coverage.py"))
TOOL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(TOOL)
ROOT = Path(__file__).resolve().parents[1]


class LexerTests(unittest.TestCase):
    def names(self, source, target="r.method.as_str()"):
        return {r["method"] for r in TOOL.detect(source, target)}

    def test_alternatives_and_guard(self):
        self.assertEqual(self.names('match r.method.as_str() { "create" | "append" => {}, _ => {} } if r.method != "getAclStatus" {return;}'), {"create", "append", "getAclStatus"})

    def test_yarn_protocol_tuple_scoped(self):
        s = 'match (protocol, method) {(AM_PROTOCOL,"allocate")=>{},(NM_PROTOCOL,"stopContainers")=>{},_=>{}}'
        self.assertEqual(self.names(s, "AM_PROTOCOL"), {"allocate"})
        self.assertEqual(self.names(s, "NM_PROTOCOL"), {"stopContainers"})
        self.assertFalse(self.names(s, "CLIENT_PROTOCOL"))

    def test_comments_literals_and_nested_comments_do_not_inflate(self):
        source = '''// match r.method.as_str() { "fake" => {} }
        /* outer /* match r.method.as_str(){"fake2"=>{}} */ comment */
        let doc = r###"match r.method.as_str(){"fake3"=>{}}"###;
        let bytes = b"fake4";
        match r.method.as_str() { "real" => { let text = "fake5"; }, _=>{} }
        '''
        self.assertEqual(self.names(source), {"real"})

    def test_nested_non_rpc_match_is_not_evidence(self):
        self.assertEqual(self.names('match r.method.as_str(){"read"=>{match other {"write"=>{},_=>{}}} "close"=>{},_=>{}}'), {"read", "close"})

    def test_test_module_is_excluded_conservatively(self):
        self.assertEqual(self.names('match r.method.as_str(){"read"=>{},_=>{}} #[cfg(test)] mod tests {match r.method.as_str(){"fake"=>{}}}'), {"read"})

    def test_direct_set_guard(self):
        self.assertEqual(self.names('if !matches!(r.method.as_str(), "setXAttr" | "removeXAttr") {return;}'), {"setXAttr", "removeXAttr"})

    def test_other_selector_and_client_calls_are_not_hits(self):
        self.assertFalse(self.names('client.call("create", &request); match op {"create"=>{},_=>{}}'))

    def test_unterminated_comment_fails(self):
        with self.assertRaises(ValueError):
            TOOL.detect('/* not complete', "method")


class AuditTests(unittest.TestCase):
    def fixture(self, root, duplicate=False):
        compat=root/"compat/3.5.0";compat.mkdir(parents=True)
        rows=[dict(id="a",file="A.proto",name="A.heartbeat",request="Q",response="R"),
              dict(id="b",file="B.proto",name="B.heartbeat",request="Q",response="R")]
        if duplicate: rows.append(rows[0])
        (compat/"rpc.jsonl").write_text("\n".join(json.dumps(r) for r in rows),encoding="utf-8")
        manifest=dict(tag="rel/release-3.5.0",commit="test",sources={
            "A.proto":dict(path="hadoop-hdfs-project/a.proto",blob="abc"),
            "B.proto":dict(path="hadoop-yarn-project/b.proto",blob="def")})
        (compat/"manifest.json").write_text(json.dumps(manifest),encoding="utf-8")
        (root/"server.rs").write_text('match method {"heartbeat"=>{}, "nativeOnly"=>{}, _=>{}}',encoding="utf-8")

    def test_same_method_name_does_not_cross_protocols(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);self.fixture(root)
            with patch.object(TOOL,"SCOPES",(("A.proto","A","native.A",("server.rs",),"method"),)):
                report=TOOL.audit(root)
            self.assertEqual(report["source_candidates"],1)
            self.assertEqual(report["rows"][1]["status"],"unmatched")
            self.assertEqual(report["rows"][1]["unmatched_reason"],"protocol_not_mapped")
            self.assertEqual(report["candidate_names_not_in_inventory"][0]["method"],"nativeOnly")
            self.assertTrue(all(r["compatibility"]=="unverified" for r in report["rows"]))

    def test_duplicate_inventory_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);self.fixture(root,duplicate=True)
            with patch.object(TOOL,"SCOPES",()):
                with self.assertRaises(ValueError): TOOL.audit(root)

    def test_real_inventory_partition_and_determinism(self):
        report=TOOL.audit(ROOT)
        self.assertEqual(report,TOOL.audit(ROOT))
        self.assertEqual(report["total"],366)
        self.assertEqual({k:v["total"] for k,v in report["groups"].items()},dict(Common=18,HDFS=201,YARN=129,MapReduce=18))
        self.assertEqual(report["verified"],0)
        self.assertEqual(sum(v["source_candidates"] for v in report["groups"].values()), report["source_candidates"])
        self.assertTrue(all(r["status"]=="unmatched" for r in report["rows"] if r["group"] not in ("HDFS","YARN")))
        self.assertGreaterEqual(report["groups"]["YARN"]["source_candidates"],10)
        for row in report["rows"]:
            for evidence in row["evidence"]:
                line=(ROOT/evidence["file"]).read_text(encoding="utf-8").splitlines()[evidence["line"]-1]
                self.assertIn('"'+row["method"]+'"',line)

    def test_cli_json_and_stale_document(self):
        command=[sys.executable,str(ROOT/"tools/rpc-coverage.py")]
        result=subprocess.run(command,capture_output=True,check=True,encoding="utf-8")
        self.assertEqual(json.loads(result.stdout)["total"],366)
        with tempfile.TemporaryDirectory() as directory:
            output=Path(directory)/"audit.md"
            subprocess.run(command+["--format","markdown","--output",str(output)],check=True)
            subprocess.run(command+["--check-doc",str(output)],check=True)
            output.write_text("stale",encoding="utf-8")
            result=subprocess.run(command+["--check-doc",str(output)],capture_output=True)
            self.assertEqual(result.returncode,1)


if __name__ == "__main__":
    unittest.main()
