#!/usr/bin/env python3
"""Conservative, protocol-scoped source audit; never a compatibility test result."""
import argparse
from collections import namedtuple
import hashlib
import json
from pathlib import Path
import re
import sys

Token = namedtuple("Token", "kind value line")
# Reviewed server routing boundaries, not a global method-name search. New
# protocols/files must be reviewed here before they can contribute evidence.
SCOPES = (
    ("applicationclient_protocol.proto", "ApplicationClientProtocolService",
     "org.apache.hadoop.yarn.api.ApplicationClientProtocolPB",
     ("crates/jobs/src/yarn_protocol/service.rs",), "CLIENT_PROTOCOL"),
    ("applicationmaster_protocol.proto", "ApplicationMasterProtocolService",
     "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB",
     ("crates/jobs/src/yarn_protocol/service.rs",), "AM_PROTOCOL"),
    ("containermanagement_protocol.proto", "ContainerManagementProtocolService",
     "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB",
     ("crates/jobs/src/yarn_protocol/service.rs",), "NM_PROTOCOL"),
    ("ClientNamenodeProtocol.proto", "ClientNamenodeProtocol",
     "org.apache.hadoop.hdfs.protocol.ClientProtocol",
     ("crates/namenode/src/read.rs", "crates/namenode/src/mutate.rs",
      "crates/namenode/src/reports.rs", "crates/namenode/src/acl.rs",
      "crates/namenode/src/snapshot.rs", "crates/namenode/src/xattr.rs"), "r.method.as_str()"),
    ("ClientNamenodeProtocol.proto", "ClientNamenodeProtocol",
     "org.apache.hadoop.hdfs.protocol.ClientProtocol",
     ("crates/ipc/src/delegation.rs",), "request.method.as_str()"),
    ("DatanodeProtocol.proto", "DatanodeProtocolService",
     "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol",
     ("crates/datanode/src/report.rs",), "r.method.as_str()"),
    ("QJournalProtocol.proto", "QJournalProtocolService",
     "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol",
     ("crates/journal/src/store.rs",), "method"),
)


def tokens(source):
    """Small Rust lexer: ignore comments, byte/raw literals and char literals."""
    result, i, line = [], 0, 1
    while i < len(source):
        start, start_line = i, line
        if source.startswith("//", i):
            end = source.find("\n", i)
            i = len(source) if end < 0 else end
        elif source.startswith("/*", i):
            depth, i = 1, i + 2
            while i < len(source) and depth:
                if source.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif source.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            if depth:
                raise ValueError("unterminated Rust comment")
        elif (raw := re.match(r'(?:br|cr|r)(#*)"', source[i:])):
            close = '"' + raw.group(1)
            end = source.find(close, i + raw.end())
            if end < 0:
                raise ValueError("unterminated Rust raw string")
            i = end + len(close)
            result.append(Token("literal", "", start_line))
        elif source[i] == '"' or source.startswith(('b"', 'c"'), i):
            plain = source[i] == '"'
            i += 1 if plain else 2
            content = i
            while i < len(source) and source[i] != '"':
                i += 2 if source[i] == "\\" else 1
            if i >= len(source):
                raise ValueError("unterminated Rust string")
            value = source[content:i]
            # Only literal ASCII RPC identifiers can be evidence.
            kind = "string" if plain and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", value) else "literal"
            result.append(Token(kind, value, start_line))
            i += 1
        elif source[i] == "'" and (char := re.match(r"'(?:\\.|[^'\\])'", source[i:])):
            i += char.end()
        elif source[i].isspace():
            i += 1
        elif (identifier := re.match(r"[A-Za-z_][A-Za-z0-9_]*", source[i:])):
            i += identifier.end()
            result.append(Token("identifier", identifier.group(), start_line))
        elif source.startswith(("=>", "!=", "=="), i):
            result.append(Token("punct", source[i:i+2], start_line))
            i += 2
        else:
            result.append(Token("punct", source[i], start_line))
            i += 1
        line += source[start:i].count("\n")
    return result


def production_tokens(source):
    ts = tokens(source)
    # Inline cfg(test) modules occur after production code in these reviewed
    # files. Stop conservatively, so no test data can inflate a production hit.
    marker = ["#", "[", "cfg", "(", "test", ")", "]"]
    for i in range(len(ts)):
        if [t.value for t in ts[i:i+7]] == marker:
            return ts[:i]
    return ts


def detect(source, target):
    ts, found = production_tokens(source), []
    tuple_target = target in ("CLIENT_PROTOCOL","AM_PROTOCOL","NM_PROTOCOL")
    target_values = [t.value for t in tokens("(protocol, method)" if tuple_target else target)]
    for i, token in enumerate(ts):
        if token.value == "match":
            end = i + 1
            while end < len(ts) and ts[end].value != "{":
                end += 1
            if [t.value for t in ts[i+1:end]] != target_values:
                continue
            depth, j = 0, end + 1
            while j < len(ts):
                t = ts[j]
                if depth == 0 and t.value == "}":
                    break
                if tuple_target and depth == 0 and j+5 < len(ts) and (
                    [x.value for x in ts[j:j+3]] == ["(",target,","] and ts[j+3].kind == "string"
                    and [x.value for x in ts[j+4:j+6]] == [")","=>"]
                ):
                    found.append({"method":ts[j+3].value,"line":ts[j+3].line,"kind":"protocol_dispatch_arm"})
                if not tuple_target and depth == 0 and t.kind == "string":
                    names, k = [t], j + 1
                    while k+1 < len(ts) and ts[k].value == "|" and ts[k+1].kind == "string":
                        names.append(ts[k+1]); k += 2
                    if k < len(ts) and ts[k].value == "=>":
                        found.extend({"method": n.value, "line": n.line, "kind": "dispatch_arm"} for n in names)
                        j = k
                if ts[j].value in ("{", "(", "["):
                    depth += 1
                elif ts[j].value in ("}", ")", "]"):
                    depth -= 1
                j += 1
        if token.value == "matches" and i+2 < len(ts) and [t.value for t in ts[i+1:i+3]] == ["!", "("]:
            j = i+3
            if [t.value for t in ts[j:j+len(target_values)]] == target_values:
                j += len(target_values)
                if j < len(ts) and ts[j].value == ",":
                    j += 1
                    while j < len(ts) and ts[j].kind == "string":
                        found.append({"method":ts[j].value, "line":ts[j].line, "kind":"method_set_guard"})
                        j += 1
                        if j < len(ts) and ts[j].value == "|":
                            j += 1
                        else:
                            break
        # Early return guards, e.g. if r.method != "getAclStatus" { return ... }.
        if target == "r.method.as_str()" and [t.value for t in ts[i:i+3]] == ["r", ".", "method"]:
            if i+4 < len(ts) and ts[i+3].value in ("==", "!=") and ts[i+4].kind == "string":
                found.append({"method": ts[i+4].value, "line": ts[i+4].line, "kind": "method_guard"})
    return sorted({(r["method"], r["line"], r["kind"]): r for r in found}.values(), key=lambda r: (r["line"], r["method"]))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def group(path):
    for prefix, label in (("hadoop-common-project/", "Common"), ("hadoop-hdfs-project/", "HDFS"),
                          ("hadoop-yarn-project/", "YARN"), ("hadoop-mapreduce-project/", "MapReduce")):
        if path.startswith(prefix):
            return label
    return "Unknown"


def audit(root):
    root = Path(root)
    rpc_bytes = (root / "compat/3.5.0/rpc.jsonl").read_bytes()
    manifest_bytes = (root / "compat/3.5.0/manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    inventory = [json.loads(line) for line in rpc_bytes.decode("utf-8-sig").splitlines() if line.strip()]
    seen_ids, seen_names = set(), set()
    evidence, source_hashes, routed = {}, {}, {}
    for file, service, protocol, paths, target in SCOPES:
        routed[file, service] = protocol
        for path in paths:
            data = (root / path).read_bytes()
            source_hashes[path] = digest(data)
            for hit in detect(data.decode("utf-8-sig"), target):
                key = (file, service, hit["method"])
                evidence.setdefault(key, []).append(dict(hit, file=path))
    rows = []
    for item in inventory:
        service, method = item["name"].rsplit(".", 1)
        key = (item["file"], service, method)
        if item["id"] in seen_ids or key in seen_names:
            raise ValueError("duplicate inventory ID or protocol-qualified method")
        seen_ids.add(item["id"]); seen_names.add(key)
        upstream = manifest["sources"][item["file"]]
        hits = evidence.get(key, [])
        rows.append(dict(item, group=group(upstream["path"]), service=service, method=method,
                         upstream_path=upstream["path"], upstream_blob=upstream["blob"],
                         native_protocol=routed.get(key[:2]), evidence=hits,
                         status="source_candidate" if hits else "unmatched",
                         unmatched_reason=None if hits else ("no_candidate_in_reviewed_server_scope" if key[:2] in routed else "protocol_not_mapped"),
                         compatibility="unverified"))
    unknown = [{"file": k[0], "service": k[1], "method": k[2], "evidence": v}
               for k, v in sorted(evidence.items()) if k not in seen_names]
    groups = {}
    for name in ("Common", "HDFS", "YARN", "MapReduce", "Unknown"):
        entries = [r for r in rows if r["group"] == name]
        if entries:
            matched = sum(bool(r["evidence"]) for r in entries)
            groups[name] = dict(total=len(entries), source_candidates=matched, unmatched=len(entries)-matched, verified=0)
    return dict(schema_version=1, upstream={"tag":manifest["tag"], "commit":manifest["commit"]},
                input_sha256={"compat/3.5.0/rpc.jsonl":digest(rpc_bytes), "compat/3.5.0/manifest.json":digest(manifest_bytes)},
                source_sha256=source_hashes, groups=groups, total=len(rows),
                source_candidates=sum(bool(r["evidence"]) for r in rows), verified=0,
                rows=rows, candidate_names_not_in_inventory=unknown)


def markdown(report):
    out = ["# Hadoop 3.5.0 RPC 静态审计", "",
           "此文件由 `python tools/rpc-coverage.py --format markdown --output docs/rpc-coverage.md` 生成。",
           "复核命令：`python tools/rpc-coverage.py --check-doc docs/rpc-coverage.md`；完整逐方法证据：`python tools/rpc-coverage.py`。", "",
           f"来源固定为 `{report['upstream']['tag']}`，commit `{report['upstream']['commit']}`。仅审计原始 rpc.jsonl 的声明；不修改 compat 原始清单。", "",
           "**方法名命中不等于实现完成或兼容性通过。** source_candidate 是已人工限定服务端协议范围内的静态分支/守卫名称检出下界，",
           "不是功能覆盖率下界；可能含部分实现、拒绝分支、条件编译不可达代码、空操作或语义差异。verified 固定为 0，表示本工具不执行或认定兼容性验收，不能据此推断项目测试失败。", "",
           "扫描范围为工具 SCOPES 中的六个原版协议及服务端文件。审计会忽略注释和 raw/byte 字符串，遇到首个 cfg(test) 项即保守截断。",
           "只检出直接 match 方法的字符串分支、r.method 等值守卫及直接 matches! 字面量集合；不展开其他宏、不追踪间接调用或动态分发，未匹配也不能直接断言未实现。",
           "协议名/方法名必须同时匹配；例如 QJournal heartbeat 不会算成其他服务的 heartbeat。客户端调用、REST、CLI、数据传输包、磁盘格式及配置不纳入这个分母。", "",
           "## 按上游路径分组", "", "| 分组 | 声明数 | 源码候选 | 未匹配 | 本工具认定通过 |", "|---|---:|---:|---:|---:|"]
    for name, counts in report["groups"].items():
        out.append(f"| {name} | {counts['total']} | {counts['source_candidates']} | {counts['unmatched']} | 0 |")
    out.extend([f"| 合计 | {report['total']} | {report['source_candidates']} | {report['total']-report['source_candidates']} | 0 |", "", "## 按具体原版协议服务", "", "| 原版文件 / service | 声明 | 候选 | 未匹配 | 本地 wire protocol（人工范围映射） |", "|---|---:|---:|---:|---|"])
    services = sorted({(r["file"], r["service"]) for r in report["rows"]})
    for file, service in services:
        entries = [r for r in report["rows"] if (r["file"],r["service"]) == (file,service)]
        n = sum(bool(r["evidence"]) for r in entries)
        out.append(f"| {file} / {service} | {len(entries)} | {n} | {len(entries)-n} | {entries[0]['native_protocol'] or '未映射'} |")
    out.extend(["", "## 候选方法和代码证据", "", "同一方法的多个分支只计一次。此表是检出结果，所有条目兼容性状态仍为 unverified。", ""])
    for row in report["rows"]:
        if row["evidence"]:
            links = [f"[{e['file']}:{e['line']}](../{e['file']}#L{e['line']}) ({e['kind']})" for e in row["evidence"]]
            out.append(f"- `{row['file']}:{row['name']}` — " + "; ".join(links))
    out.extend(["", "## 未匹配与审计边界", "", "完整 JSON 按原始 ID 保留 request、response、upstream_path、upstream_blob、具体 service、逐行证据及未匹配原因。",
                "`protocol_not_mapped` 表示没有人工协议范围映射；`no_candidate_in_reviewed_server_scope` 表示已映射协议中未检出。二者均不等于兼容性判失败。",
                "局部 Rust proto 与原版 request/response 类型、字段号、默认值、异常、状态机、安全、HA 和故障恢复语义必须另行验证；名称对应不能证明这些内容。",
                "本工具不会登记 compat/scenarios.jsonl 通过，也不证明整个 Hadoop、HDFS、YARN、MapReduce 完整；其他原版版本不在结论范围内。", "",
                "上游来源标识来自仓库现有 manifest；本工具不联网下载或独立复核上游 Git blob。SCOPES 是人工审查的路由边界，不是 Rust 编译器可达性证明。", "",
                "已映射协议中的未匹配方法：", ""])
    for file, service in services:
        entries=[r for r in report["rows"] if (r["file"],r["service"])==(file,service) and r["native_protocol"] and not r["evidence"]]
        if entries:
            out.append(f"- `{file}:{service}`：" + "、".join(f"`{r['method']}`" for r in entries))
    out.extend(["",
                "以下为已扫描但没有对应上游清单项的名称，单列且不计候选：", ""])
    out.extend(f"- `{r['file']}:{r['service']}.{r['method']}`" for r in report["candidate_names_not_in_inventory"])
    if not report["candidate_names_not_in_inventory"]:
        out.append("- 无。")
    out.extend(["", "## 可复现输入", "", "输入清单及扫描文件的 SHA-256（不含时间戳）：", "", "```json",
                json.dumps(dict(report["input_sha256"], **report["source_sha256"]), indent=2, sort_keys=True), "```", ""])
    return "\n".join(out)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--format", choices=("json", "markdown"), default="json")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--check-doc", type=Path)
    args = parser.parse_args(argv)
    report = audit(args.root)
    if args.check_doc:
        if args.check_doc.read_text(encoding="utf-8") != markdown(report):
            parser.exit(1, "RPC audit document is stale; regenerate it.\n")
        return 0
    result = markdown(report) if args.format == "markdown" else json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True)+"\n"
    if args.output:
        args.output.write_text(result, encoding="utf-8", newline="\n")
    else:
        sys.stdout.write(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
