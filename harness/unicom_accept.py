#!/usr/bin/env python3
"""unicom-win 只读验收：配置/规格对齐检查，绝不伪造真机 PASS。

为什么放在 colab-lab：本仓库已经拥有 codeg custom-agent spec 的本地处理
（``acp_agent_env_migrate.py`` 读 ``~/.local/state/bridge/custom-agent-*.json``），
而 unicom-win 的 ``-backend`` 钉子/别名也落在同一批 spec 与 bridge 配置里。
本模块只做**只读**验收：不写 backends.json / sched.json / spec，不读 token
内容，不调用 codeg 写接口。

判定口径（与 bridge unicom canary runbook 对齐）：

* ``unicom-win`` / ``agent`` 是 ``unicom`` 的只读别名；生产写入只认 ``unicom``。
* ``allowed_roots`` 是 backends.json 的**顶层** map，键为后端名，值必须恰好是
  ``C:\\work`` + ``C:\\Windows\\Temp``；条目内的 allowed_roots 会被路由器忽略，
  直接 BLOCKED。
* ``unicom`` 不得出现在 ``sched.json`` 的 ``routing.order``（当前仍钉 colab）。
* probe spec 必须恰好一个 ``-backend``（unicom 别名）且无 ``-fallback``；
  pi-remote spec 当前应恰好一个 ``-backend colab``。
* relay ``/v1/health`` 必须真的返回 200 且 ``os=windows`` 才可能算 PASS。
* 证据文件里 ``fixture=1`` / ``--check-only`` 一律拒绝，不能作为解除钉子的证据。

没有真机证据时输出 ``UNICOM-ACCEPTANCE-UNKNOWN`` 并以 3 退出；只有硬配置错误
才输出 ``...-BLOCKED``（2）；只有所有检查都 PASS 且证据是真 canary 才输出
``...-PASS``（0）。``UNKNOWN != PASS``。

用法::

    python3 harness/unicom_accept.py \
      --backends ~/.config/bridge/backends.json \
      --sched ~/.config/bridge/sched.json \
      --token-file ~/.config/bridge/unicom.token \
      --probe-spec ~/.local/state/bridge/custom-agent-pi-unicom-probe.json \
      --remote-spec ~/.local/state/bridge/custom-agent-pi-remote.json \
      --relay-health-url http://127.0.0.1:19024/v1/health \
      --nginx-site /etc/nginx/sites-enabled/code.stickland.top \
      --codeg-agents codeg-agents.json \
      --codeg-api-url http://127.0.0.1:3080 --codeg-token-file ~/.codeg/.env \
      --agent-status ~/.local/state/bridge/agent-status.json \
      --expect-installed-version 0.1.0 \
      --evidence /work/unicom-true-canary-<UTC>/evidence.txt
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit

#: 只读别名；第一个是唯一可写规范名。
UNICOM_ALIASES = ("unicom", "unicom-win", "agent")
CANONICAL_UNICOM = UNICOM_ALIASES[0]
#: Windows 原生允许根；必须恰好这两项，且写在 backends.json 顶层。
ALLOWED_ROOTS = ("C:\\work", "C:\\Windows\\Temp")
#: canary backend 的固定字段（resident / 高优先级 / 会话+执行）。
REQUIRED_BACKEND_FIELDS = {
    "kind": "resident",
    "priority": 200,
    "session": True,
    "exec": True,
    "max_concurrent": 4,
}
#: token 文件只做 lstat：普通文件、0600、1..8192 字节；绝不开读。
TOKEN_MODE = 0o600
TOKEN_MIN_SIZE = 1
TOKEN_MAX_SIZE = 8192
#: 证据文件上限，避免整读大文件。
EVIDENCE_MAX_BYTES = 256 * 1024
#: codeg 只读 API：唯一允许的 endpoint。POST 是 codeg 的读动词，绝不写。
CODEG_READONLY_ENDPOINT = "/api/acp_list_agents"
#: codeg API 响应上限。
CODEG_API_MAX_BYTES = 1 << 20
#: token 只允许发给本机回环，避免把密钥带出机器。
CODEG_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
#: 明确拒绝的“假证据”标记。
FAKE_EVIDENCE_MARKERS = ("fixture=1", "fixture: 1", "fixture = 1", "--check-only", "preflight-only")

PASS = "PASS"
BLOCKED = "BLOCKED"
UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class Check:
    name: str
    status: str
    detail: str


def _norm_win(path: object) -> str:
    return str(path).replace("/", "\\").rstrip("\\").lower()


def _load_json(path: Path) -> tuple[Any, str | None]:
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh), None
    except OSError as exc:
        return None, f"unreadable: {type(exc).__name__}"
    except ValueError as exc:
        return None, f"invalid-json: {type(exc).__name__}"


def _iter_backends(doc: Any) -> Iterable[tuple[str, dict]]:
    entries = doc.get("backends") if isinstance(doc, dict) else None
    if isinstance(entries, list):
        for entry in entries:
            if isinstance(entry, dict):
                name = entry.get("name")
                if isinstance(name, str):
                    yield name, entry
    elif isinstance(entries, dict):
        for name, entry in entries.items():
            if isinstance(entry, dict):
                yield str(name), entry


def check_backends(path: str | None) -> list[Check]:
    """backends.json：单一 unicom 条目、顶层 roots、入口字段。"""
    if not path:
        return [Check("backends.file", UNKNOWN, "not-provided")]
    p = Path(path).expanduser()
    doc, err = _load_json(p)
    if err:
        return [Check("backends.file", BLOCKED, f"{p} {err}")]
    if not isinstance(doc, dict):
        return [Check("backends.file", BLOCKED, "top-level-not-object")]

    out: list[Check] = [Check("backends.file", PASS, str(p))]
    matches = [(name, entry) for name, entry in _iter_backends(doc) if name in UNICOM_ALIASES]
    if not matches:
        out.append(Check("backends.unicom-entry", BLOCKED, "missing"))
        return out
    if len(matches) > 1:
        names = ",".join(sorted(name for name, _ in matches))
        out.append(Check("backends.unicom-entry", BLOCKED, f"alias-conflict names={names}"))
        return out
    name, entry = matches[0]
    if name != CANONICAL_UNICOM:
        out.append(
            Check(
                "backends.canonical",
                UNKNOWN,
                f"read-only-alias={name} canonical={CANONICAL_UNICOM}",
            )
        )
    else:
        out.append(Check("backends.canonical", PASS, f"name={name}"))

    if "allowed_roots" in entry:
        out.append(
            Check(
                "backends.allowed-roots",
                BLOCKED,
                "misplaced-entry-level (router reads top-level only)",
            )
        )
    roots = doc.get("allowed_roots")
    if not isinstance(roots, dict) or name not in roots:
        out.append(Check("backends.allowed-roots", BLOCKED, "missing-top-level"))
    else:
        got = roots.get(name)
        if not isinstance(got, list) or {_norm_win(x) for x in got} != {
            _norm_win(x) for x in ALLOWED_ROOTS
        }:
            out.append(
                Check(
                    "backends.allowed-roots",
                    BLOCKED,
                    f"mismatch top-level[{name}] expected=C:\\work,C:\\Windows\\Temp",
                )
            )
        else:
            out.append(Check("backends.allowed-roots", PASS, "top-level exact"))

    url = entry.get("url")
    if not isinstance(url, str) or not url.startswith("http://127.0.0.1:"):
        out.append(Check("backends.endpoint", BLOCKED, "url-not-loopback-http"))
    else:
        out.append(Check("backends.endpoint", PASS, "loopback-http"))
    bad = [
        f"{key}={entry.get(key)!r}"
        for key, want in REQUIRED_BACKEND_FIELDS.items()
        if entry.get(key) != want
    ]
    if bad:
        out.append(Check("backends.fields", BLOCKED, "mismatch " + " ".join(bad)))
    else:
        out.append(Check("backends.fields", PASS, "resident/200/session/exec/4"))
    token_file = entry.get("token_file")
    if not isinstance(token_file, str) or Path(token_file).name != "unicom.token":
        out.append(Check("backends.token-file", BLOCKED, "not-unicom.token"))
    else:
        out.append(Check("backends.token-file", PASS, "unicom.token"))
    return out


def check_backends_isolation(path: str | None) -> Check:
    """backends.json 隔离：unicom 不得与其他后端共享端点/token/allowed_roots。"""
    if not path:
        return Check("backends.isolation", UNKNOWN, "not-provided")
    p = Path(path).expanduser()
    doc, err = _load_json(p)
    if err:
        return Check("backends.isolation", BLOCKED, f"{p} {err}")
    if not isinstance(doc, dict):
        return Check("backends.isolation", BLOCKED, "top-level-not-object")
    entries = list(_iter_backends(doc))
    unicom = [(name, entry) for name, entry in entries if name in UNICOM_ALIASES]
    if len(unicom) != 1:
        return Check("backends.isolation", BLOCKED, f"unicom-entry-count={len(unicom)}")
    name, entry = unicom[0]
    problems: list[str] = []
    url = entry.get("url")
    token_file = entry.get("token_file")
    for other, other_entry in entries:
        if other == name:
            continue
        if url and other_entry.get("url") == url:
            problems.append(f"url-shared-with={other}")
        if token_file and other_entry.get("token_file") == token_file:
            problems.append(f"token-shared-with={other}")
    roots = doc.get("allowed_roots")
    if isinstance(roots, dict):
        alias_keys = sorted(
            key for key in roots if key in UNICOM_ALIASES and key != CANONICAL_UNICOM
        )
        if alias_keys:
            problems.append("alias-roots-key=" + ",".join(alias_keys))
        mine = roots.get(name)
        if isinstance(mine, list):
            mine_norm = {_norm_win(item) for item in mine}
            for other, value in roots.items():
                if other == name or not isinstance(value, list):
                    continue
                if {_norm_win(item) for item in value} == mine_norm:
                    problems.append(f"allowed-roots-shared-with={other}")
    if problems:
        return Check("backends.isolation", BLOCKED, " ".join(problems))
    return Check("backends.isolation", PASS, f"backend={name} unique url/token/roots")


def _iter_agent_rows(doc: Any) -> Iterable[dict]:
    rows = doc.get("agents") if isinstance(doc, dict) else doc
    if isinstance(rows, list):
        for row in rows:
            if isinstance(row, dict):
                yield row


def _agent_identity(row: dict) -> str:
    for key in ("agent_type", "registry_id", "name", "id"):
        value = row.get(key)
        if isinstance(value, str) and value:
            return value.removeprefix("custom:")
    return ""


def _version_text(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


#: canary 相关 agent：probe 走 unicom，remote 仍钉 colab。
CODEG_CANARY_AGENTS = ("pi-unicom-probe", "pi-remote")


def _check_codeg_agent_rows(rows: Iterable[dict], expect: str | None = None) -> list[Check]:
    """installed_version 的唯一判定：null 是 MASK/BLOCKED，绝不静默 PASS。"""
    rows = list(rows)
    out: list[Check] = []
    for target in CODEG_CANARY_AGENTS:
        label = f"installed.codeg-{target}"
        matches = [row for row in rows if _agent_identity(row) == target]
        if not matches:
            out.append(Check(label, BLOCKED, "agent-missing"))
            continue
        versions = {_version_text(row.get("installed_version")) for row in matches}
        if "" in versions:
            out.append(
                Check(
                    label,
                    BLOCKED,
                    "installed_version=null MASK (never PASS; codeg server memory; "
                    "UI preflight blocks; bypass=nginx/API)",
                )
            )
        elif expect and expect not in versions:
            out.append(
                Check(label, BLOCKED, f"mismatch got={','.join(sorted(versions))} want={expect}")
            )
        else:
            out.append(Check(label, PASS, f"installed_version={','.join(sorted(versions))}"))
    return out


def check_codeg_agents(path: str | None, expect: str | None = None) -> list[Check]:
    """codeg /api/acp_list_agents 只读导出：installed_version 是 server 内存值。"""
    if not path:
        return [Check("installed.codeg", UNKNOWN, "not-provided")]
    p = Path(path).expanduser()
    doc, err = _load_json(p)
    if err:
        return [Check("installed.codeg", BLOCKED, f"{p} {err}")]
    return _check_codeg_agent_rows(_iter_agent_rows(doc), expect)


def _extract_codeg_token(raw: str) -> str:
    """支持裸 token 或 .env 形态；env 文件里只认 CODEG_TOKEN。"""
    env_style = False
    for line in raw.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("CODEG_TOKEN="):
            return line.split("=", 1)[1].strip().strip("\"'")
        if "=" in line:
            env_style = True
    if env_style:
        return ""
    return raw.strip()


def load_codeg_token(token_file: str | None = None) -> tuple[str, str | None]:
    """读 CODEG_TOKEN：显式文件优先，其次环境变量；错误绝不回显 token。"""
    if token_file:
        p = Path(token_file).expanduser()
        try:
            raw = p.read_text(encoding="utf-8")
        except OSError as exc:
            return "", f"{p} unreadable: {type(exc).__name__}"
        token = _extract_codeg_token(raw)
        if not token:
            return "", f"{p} empty-token"
        return token, None
    token = os.environ.get("CODEG_TOKEN", "").strip()
    if token:
        return token, None
    return "", "token-not-provided (--codeg-token-file or CODEG_TOKEN)"


def _codeg_endpoint(base: str) -> tuple[str, str | None]:
    """只接受 origin；token 绝不发给非回环地址。"""
    raw = (base or "").strip()
    try:
        parts = urlsplit(raw)
    except ValueError:
        return "", "invalid-url"
    if parts.scheme not in ("http", "https") or not parts.hostname:
        return "", "invalid-url (need http[s]://host[:port])"
    if parts.hostname not in CODEG_LOOPBACK_HOSTS:
        return "", f"non-loopback host={parts.hostname} refused (token stays local)"
    if parts.username or parts.password or parts.query or parts.fragment:
        return "", "url-must-not-carry-userinfo/query/fragment"
    if parts.path not in ("", "/"):
        return "", "url-must-be-origin (no path)"
    return raw.rstrip("/") + CODEG_READONLY_ENDPOINT, None


def fetch_codeg_agents(
    url: str, token: str, timeout: float = 5.0
) -> tuple[Any, str | None]:
    """codeg API 只读形态：只调 acp_list_agents，不提供任何写接口。"""
    if not token:
        return None, "token-missing"
    endpoint, err = _codeg_endpoint(url)
    if err:
        return None, err
    req = urllib.request.Request(
        endpoint,
        data=b"{}",
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + token,
        },
    )
    # 显式禁用代理：token 只能直连本机回环，不能经由 HTTP(S)_PROXY 转发。
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=timeout) as resp:
            code = resp.getcode()
            body = resp.read(CODEG_API_MAX_BYTES + 1)
    except urllib.error.HTTPError as exc:
        return None, f"http-{exc.code}"
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return None, f"unreachable: {type(exc).__name__}"
    if code != 200:
        return None, f"http-{code}"
    if len(body) > CODEG_API_MAX_BYTES:
        return None, "response-too-large"
    try:
        doc = json.loads(body)
    except ValueError:
        return None, "body-not-json"
    if doc is None:
        return None, "body-null MASK (never PASS)"
    return doc, None


def check_codeg_agents_api(
    url: str,
    *,
    token: str | None = None,
    token_file: str | None = None,
    expect: str | None = None,
    timeout: float = 5.0,
) -> list[Check]:
    """与 8243 checker 接线：API 取到的 rows 走同一个 installed_version 判定。"""
    if not url:
        return [Check("installed.codeg-api", UNKNOWN, "not-provided")]
    if token is None:
        token, token_err = load_codeg_token(token_file)
        if token_err:
            return [Check("installed.codeg-api", BLOCKED, token_err)]
    doc, err = fetch_codeg_agents(url, token, timeout)
    if err:
        status = UNKNOWN if err.startswith("unreachable:") else BLOCKED
        return [Check("installed.codeg-api", status, err)]
    return _check_codeg_agent_rows(_iter_agent_rows(doc), expect)


def check_agent_status(path: str | None, expect: str | None = None) -> list[Check]:
    """bridge agent-status.json 只读：unicom 远端 adapter 的存在性/版本。"""
    if not path:
        return [Check("installed.remote-adapter", UNKNOWN, "not-provided")]
    p = Path(path).expanduser()
    doc, err = _load_json(p)
    if err:
        return [Check("installed.remote-adapter", BLOCKED, f"{p} {err}")]
    rows = {_agent_identity(row): row for row in _iter_agent_rows(doc)}
    probe = rows.get("pi-unicom-probe")
    if not probe:
        return [Check("installed.remote-adapter", UNKNOWN, "probe-row-missing")]
    remote = probe.get("remote")
    if not isinstance(remote, list) or not remote:
        return [Check("installed.remote-adapter", UNKNOWN, "no-remote-rows")]
    unicom = [
        row
        for row in remote
        if isinstance(row, dict) and str(row.get("backend", "")) in UNICOM_ALIASES
    ]
    if not unicom:
        return [Check("installed.remote-adapter", UNKNOWN, "no-unicom-remote-row")]
    failures = [
        str(row.get("failure") or row.get("error"))
        for row in unicom
        if row.get("failure") or row.get("error")
    ]
    if failures:
        return [
            Check("installed.remote-adapter", UNKNOWN, "probe-failure=" + ",".join(failures)[:120])
        ]
    missing = [str(row.get("backend")) for row in unicom if row.get("exists") is not True]
    if missing:
        return [
            Check("installed.remote-adapter", BLOCKED, "adapter-missing backend=" + ",".join(missing))
        ]
    versions = sorted(
        {_version_text(row.get("version")) for row in unicom if _version_text(row.get("version"))}
    )
    if not versions:
        return [Check("installed.remote-adapter", UNKNOWN, "adapter-version-unrecorded")]
    if expect and expect not in versions:
        return [
            Check("installed.remote-adapter", BLOCKED, f"mismatch got={','.join(versions)} want={expect}")
        ]
    backends = ",".join(str(row.get("backend")) for row in unicom)
    return [
        Check("installed.remote-adapter", PASS, f"version={','.join(versions)} backend={backends}")
    ]


def check_token_file(path: str | None) -> Check:
    """token 文件只 lstat：类型/权限/大小；永不读内容。"""
    if not path:
        return Check("token.file", UNKNOWN, "not-provided")
    p = Path(path).expanduser()
    try:
        st = os.lstat(p)
    except OSError as exc:
        return Check("token.file", BLOCKED, f"{p} lstat: {type(exc).__name__}")
    if not stat.S_ISREG(st.st_mode):
        return Check("token.file", BLOCKED, "not-regular-file")
    mode = stat.S_IMODE(st.st_mode)
    if mode != TOKEN_MODE:
        return Check("token.file", BLOCKED, f"mode={mode:o} expected={TOKEN_MODE:o}")
    if not TOKEN_MIN_SIZE <= st.st_size <= TOKEN_MAX_SIZE:
        return Check("token.file", BLOCKED, f"size={st.st_size} out-of-range")
    return Check("token.file", PASS, f"regular mode={mode:o} size={st.st_size} (not read)")


def check_sched(path: str | None) -> Check:
    """sched.json：unicom 别名不得进入 routing.order（仍钉 colab）。"""
    if not path:
        return Check("sched.routing", UNKNOWN, "not-provided")
    p = Path(path).expanduser()
    doc, err = _load_json(p)
    if err:
        return Check("sched.routing", BLOCKED, f"{p} {err}")
    routing = doc.get("routing") if isinstance(doc, dict) else None
    order = routing.get("order") if isinstance(routing, dict) else None
    if not isinstance(order, list):
        return Check("sched.routing", BLOCKED, "routing.order-missing")
    hit = [str(x) for x in order if str(x) in UNICOM_ALIASES]
    if hit:
        return Check("sched.routing", BLOCKED, "unicom-in-routing.order=" + ",".join(hit))
    return Check("sched.routing", PASS, f"order={len(order)} no-unicom-alias")


def _iter_binary_args(doc: Any) -> Iterable[list]:
    """递归找 spec.binary.<platform>.args（兼容 data/agents 包装）。"""
    if isinstance(doc, dict):
        for key, value in doc.items():
            if key == "binary" and isinstance(value, dict):
                for binary in value.values():
                    if isinstance(binary, dict) and isinstance(binary.get("args"), list):
                        yield binary["args"]
            else:
                yield from _iter_binary_args(value)
    elif isinstance(doc, list):
        for value in doc:
            yield from _iter_binary_args(value)


def check_spec(path: str | None, *, label: str, expect: str) -> Check:
    """custom-agent spec：恰好一个 -backend、无 -fallback、值符合期望。"""
    if not path:
        return Check(f"spec.{label}", UNKNOWN, "not-provided")
    p = Path(path).expanduser()
    doc, err = _load_json(p)
    if err:
        return Check(f"spec.{label}", BLOCKED, f"{p} {err}")
    argvs = list(_iter_binary_args(doc))
    if not argvs:
        return Check(f"spec.{label}", BLOCKED, "binary-args-missing")
    seen: set[str] = set()
    for args in argvs:
        if "-fallback" in args:
            return Check(f"spec.{label}", BLOCKED, "fallback-present")
        values = []
        for i, arg in enumerate(args):
            if arg == "-backend":
                if i + 1 >= len(args) or str(args[i + 1]).startswith("-"):
                    return Check(f"spec.{label}", BLOCKED, "backend-value-missing")
                values.append(str(args[i + 1]))
        if len(values) != 1:
            return Check(f"spec.{label}", BLOCKED, f"backend-count={len(values)} expected=1")
        seen.add(values[0])
    if len(seen) != 1:
        return Check(f"spec.{label}", BLOCKED, "backend-values-disagree")
    value = next(iter(seen))
    if expect == "colab":
        if value != "colab":
            return Check(
                f"spec.{label}",
                BLOCKED,
                f"pin={value} expected=colab (no real canary evidence)",
            )
        return Check(f"spec.{label}", PASS, "backend=colab pin-intact")
    if value not in UNICOM_ALIASES:
        return Check(f"spec.{label}", BLOCKED, f"backend={value} not-unicom-alias")
    return Check(f"spec.{label}", PASS, f"backend={value} single no-fallback")


def check_nginx(path: str | None) -> Check:
    """nginx site 是否带 codeg-ui-sdk-preflight-patch 的 sub_filter 补丁。"""
    if not path:
        return Check("nginx.patch", UNKNOWN, "not-provided")
    p = Path(path).expanduser()
    try:
        with open(p, encoding="utf-8", errors="replace") as fh:
            text = fh.read(512 * 1024)
    except OSError as exc:
        return Check("nginx.patch", UNKNOWN, f"{p} {type(exc).__name__}")
    if "# codeg-ui-sdk-preflight-patch" in text and "sub_filter" in text:
        return Check("nginx.patch", PASS, "marker+sub_filter")
    return Check("nginx.patch", UNKNOWN, "patch-marker-missing (need API installed_version)")


def check_relay_health(url: str | None, timeout: float = 5.0) -> Check:
    """真的发 HTTP GET；只有 200 + os=windows 才是 PASS。"""
    if not url:
        return Check("relay.health", UNKNOWN, "not-provided")
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - 显式操作者 URL
            code = resp.getcode()
            body = resp.read(64 * 1024)
    except urllib.error.HTTPError as exc:
        return Check("relay.health", BLOCKED, f"http-{exc.code}")
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Check("relay.health", UNKNOWN, f"unreachable: {type(exc).__name__}")
    if code != 200:
        return Check("relay.health", BLOCKED, f"http-{code}")
    try:
        doc = json.loads(body)
    except ValueError:
        return Check("relay.health", BLOCKED, "body-not-json")
    if not isinstance(doc, dict):
        return Check("relay.health", BLOCKED, "body-not-object")
    os_name = str(doc.get("os", "")).lower()
    if os_name != "windows":
        return Check("relay.health", BLOCKED, f"os={os_name or 'missing'} expected=windows")
    if doc.get("ok") is False:
        return Check("relay.health", BLOCKED, "ok=false")
    return Check("relay.health", PASS, "http-200 os=windows ok!=false")


def check_evidence(path: str | None) -> Check:
    """真 canary 证据：拒绝 fixture/check-only；必须含 TRUE-CANARY-PASS。"""
    if not path:
        return Check("canary.evidence", UNKNOWN, "not-provided")
    p = Path(path).expanduser()
    try:
        st = os.stat(p)
    except OSError as exc:
        return Check("canary.evidence", BLOCKED, f"{p} {type(exc).__name__}")
    if st.st_size > EVIDENCE_MAX_BYTES:
        return Check("canary.evidence", BLOCKED, f"too-large size={st.st_size}")
    try:
        text = p.read_text(encoding="utf-8", errors="replace")
    except OSError as exc:
        return Check("canary.evidence", BLOCKED, f"{p} {type(exc).__name__}")
    low = text.lower()
    fake = [m for m in FAKE_EVIDENCE_MARKERS if m.lower() in low]
    if fake:
        return Check("canary.evidence", BLOCKED, "fake-evidence=" + ",".join(fake))
    if "TRUE-CANARY-PASS" in text:
        return Check("canary.evidence", PASS, "TRUE-CANARY-PASS real-marker")
    return Check("canary.evidence", UNKNOWN, "no-TRUE-CANARY-PASS")


def evaluate(args: argparse.Namespace) -> list[Check]:
    checks: list[Check] = []
    checks.extend(check_backends(args.backends))
    checks.append(check_backends_isolation(args.backends))
    checks.append(check_token_file(args.token_file))
    checks.append(check_sched(args.sched))
    checks.append(check_spec(args.probe_spec, label="probe", expect="unicom"))
    checks.append(check_spec(args.remote_spec, label="remote-pin", expect="colab"))
    if args.codeg_api_url and args.codeg_agents:
        checks.append(
            Check("installed.codeg-source", BLOCKED, "ambiguous file+api; pass exactly one")
        )
    elif args.codeg_api_url:
        checks.extend(
            check_codeg_agents_api(
                args.codeg_api_url,
                token_file=args.codeg_token_file,
                expect=args.expect_installed_version or None,
                timeout=args.timeout_s,
            )
        )
    else:
        checks.extend(check_codeg_agents(args.codeg_agents, args.expect_installed_version or None))
    checks.extend(check_agent_status(args.agent_status, args.expect_installed_version or None))
    checks.append(check_nginx(args.nginx_site))
    checks.append(check_relay_health(args.relay_health_url, timeout=args.timeout_s))
    checks.append(check_evidence(args.evidence))
    return checks


def verdict(checks: list[Check]) -> tuple[int, str]:
    blocked = [c.name for c in checks if c.status == BLOCKED]
    unknown = [c.name for c in checks if c.status == UNKNOWN]
    if blocked:
        return 2, "UNICOM-ACCEPTANCE-BLOCKED reasons=" + ",".join(blocked)
    if unknown:
        return 3, "UNICOM-ACCEPTANCE-UNKNOWN checks=" + ",".join(unknown) + " real_canary=UNKNOWN"
    return 0, "UNICOM-ACCEPTANCE-PASS"


def _fmt(c: Check) -> str:
    return f"UNICOM-ACCEPT {c.status:<7} {c.name:<24} {c.detail}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="unicom-win 只读验收（不伪造真机 PASS）")
    ap.add_argument("--backends", default="", help="生产 backends.json（只读）")
    ap.add_argument("--sched", default="", help="生产 sched.json（只读）")
    ap.add_argument("--token-file", default="", help="unicom.token（只 lstat，不读内容）")
    ap.add_argument("--probe-spec", default="", help="custom-agent-pi-unicom-probe.json")
    ap.add_argument("--remote-spec", default="", help="custom-agent-pi-remote.json")
    ap.add_argument("--codeg-agents", default="", help="codeg /api/acp_list_agents 只读 JSON 导出")
    ap.add_argument("--codeg-api-url", default="", help="codeg API origin（只调 acp_list_agents，只读）")
    ap.add_argument("--codeg-token-file", default="", help="CODEG_TOKEN 文件/.env（也读 env；绝不回显）")
    ap.add_argument("--agent-status", default="", help="~/.local/state/bridge/agent-status.json（只读）")
    ap.add_argument("--expect-installed-version", default="", help="期望的 adapter installed_version")
    ap.add_argument("--nginx-site", default="", help="code.stickland.top nginx site")
    ap.add_argument("--relay-health-url", default="", help="unicom relay /v1/health")
    ap.add_argument("--evidence", default="", help="真 canary evidence.txt")
    ap.add_argument("--timeout-s", type=float, default=5.0, help="HTTP 超时（默认 5s）")
    ap.add_argument("--json", action="store_true", help="JSON 输出（仍不含 token）")
    args = ap.parse_args(argv)

    checks = evaluate(args)
    rc, line = verdict(checks)
    if args.json:
        json.dump(
            {
                "checks": [c.__dict__ for c in checks],
                "verdict": line,
                "rc": rc,
            },
            sys.stdout,
            indent=2,
            ensure_ascii=False,
        )
        print()
    else:
        for check in checks:
            print(_fmt(check))
        print(line)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
