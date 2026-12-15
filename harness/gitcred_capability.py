#!/usr/bin/env python3
"""git 凭据 capability-only 模式（bridge cred-broker 契约的租约侧）。

背景：bridge cred-broker 已按 capability-only 启用（4882 审计 G5）。旧链路把
长期明文 PAT 写到租约的 ``/work/gitcred-stage/.git-credentials``，再让
``/root``、``/tmp`` 的 ``credential.helper`` 指向它（``store``）。capability
模式下本仓**不再写任何凭据副本、不再设 store helper**：

    bridge acp-remote dispatch → BRIDGE_CRED_*（七值，capability）
      → 本仓只透传（注入租约 kernel/serve 环境）+ 校验存在
      → git credential.helper = "!cred-git-helper"（lane 镜像自带）
      → 首次切换 / 租约回收时 scrub 既有 staged 副本与 helper 指针

默认关（``COLAB_LEASE_GITCRED_CAPABILITY`` 未设且 ``LeaseConfig`` 默认 False），
旧路径逐字节不变。开启后缺任一 ``BRIDGE_CRED_*`` 即 fail-closed：报错阻断，
**绝不回退**到 PAT/staged 文件。

安全边界：
* 本模块只在异常/审计里出现键名、路径与 token 指纹（sha256 前 12 位），
  绝不出现任何值（capability 或 PAT）。
* scrub 只 ``stat``/``unlink``/``rmtree`` 与读 ``git config`` 的 helper 指针
  （那是命令/路径，不是凭据），不打开任何 ``.git-credentials`` 内容。
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from colab_templates import _BRIDGE_CRED_SHIMS_TEMPLATE, _GIT_CRED_CAPABILITY_TEMPLATE

logger = logging.getLogger(__name__)

#: 模式开关（env 优先，config 次之，默认关）。
CAPABILITY_ENV = "COLAB_LEASE_GITCRED_CAPABILITY"
MODE_STAGED = "staged-pat"
MODE_CAPABILITY = "capability"

#: bridge cred-broker 契约的七个 lane 环境键（internal/credbroker 同源）。
CAPABILITY_KEYS = (
    "BRIDGE_CRED_URL",
    "BRIDGE_CRED_TOKEN",
    "BRIDGE_CRED_EXPIRES",
    "BRIDGE_CRED_MAX_EXPIRES",
    "BRIDGE_CRED_ID",
    "BRIDGE_CRED_LANE",
    "BRIDGE_CRED_LEASE",
)
#: capability token 前缀：cbt_（git）/cbk_（AI）/cba_（API）。PAT（ghp_ 等）
#: 一律不匹配——这是“绝不回退静态凭据”的结构性保证。
CAPABILITY_TOKEN_RE = re.compile(r"^cb[tak]_[A-Za-z0-9_-]{8,}$")

#: 控制面 ``cred-lease watch`` 写出的 0600 lane env 文件。进程 env 缺任一
#: 七值时，``collect()`` 每次调用都重新读它（续租才能生效）。显式路径优先，
#: 否则按下面两个租约宿主家目录依次尝试。
LEASE_ENV_FILE_ENV = "BRIDGE_CRED_LEASE_ENV_FILE"
LEASE_ENV_DEFAULT_PATHS = (
    "/home/colab/.local/state/bridge/cred-broker/lane.env",
    "/home/collin/.local/state/bridge/cred-broker/lane.env",
)
#: lane.env 是 ``KEY=VALUE`` 行（cred-lease writeEnvFile）；只认这七个键，
#: 其它键（含任何 PAT/静态凭据字段）一律忽略。
LEASE_ENV_KEYS = frozenset(CAPABILITY_KEYS)

#: lane 侧 git helper：只从 BRIDGE_CRED_TOKEN 读票，不落盘。
CAPABILITY_HELPER = "!cred-git-helper"
CAPABILITY_HELPER_PATH = "/usr/local/bin/cred-git-helper"
#: 租约上 git 实际会读的两个全局配置（bootstrap root=/root，lane 会话 /tmp）。
SESSION_HOMES = ("/root", "/tmp")

#: scrub 清单（路径常量，不读内容）。目录整棵删除，文件逐个 unlink。
SCRUB_DIRS = ("/work/gitcred-stage", "/work/credstage")
SCRUB_FILES = (
    "/root/.git-credentials",
    "/tmp/.git-credentials",
    "/root/.config/git/credentials",
    "/tmp/.config/git/credentials",
)
HELPER_CONFIGS = ("/root/.gitconfig", "/tmp/.gitconfig")
#: 旧链路会把这些 helper 值写进 /root、/tmp 的 .gitconfig（store 隐含
#: ~/.git-credentials）。scrub 只清这一类指针，别人的 helper 保留。
STALE_HELPER_VALUES = ("store",)
STALE_HELPER_PREFIXES = ("store --file=",)

#: 稳定错误码：admin 层原样返回给调用方（不回退 PAT）。
CAPABILITY_MISSING_CODE = "git_credentials_capability_missing"
CAPABILITY_INVALID_CODE = "git_credentials_capability_invalid"


class CapabilityUnavailable(RuntimeError):
    """capability 缺失/非法：fail-closed，绝不回退 PAT。

    消息里只有键名与原因，绝不含任何值。
    """

    def __init__(self, message: str, error_code: str = CAPABILITY_MISSING_CODE) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.missing: tuple[str, ...] = ()


def enabled(cfg: Any = None, environ: Mapping[str, str] | None = None) -> bool:
    """capability 模式是否启用：env 显式设置优先，否则看 cfg 字段，默认 False。

    解析口径与 ``config.env_bool`` 一致（0/false/no/off/空 = 关）；非法配合
    ``LeaseConfig`` 默认 False 保持零回归。
    """
    env = os.environ if environ is None else environ
    raw = env.get(CAPABILITY_ENV)
    if raw is not None and str(raw).strip() != "":
        return str(raw).strip().lower() not in ("0", "false", "no", "off")
    return bool(getattr(cfg, "gitcred_capability", False))


def mode(cfg: Any = None, environ: Mapping[str, str] | None = None) -> str:
    return MODE_CAPABILITY if enabled(cfg, environ) else MODE_STAGED


def _parse_rfc3339(name: str, raw: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        raise CapabilityUnavailable(
            f"{name} 不是 RFC3339 时间（值已隐藏）", CAPABILITY_INVALID_CODE
        ) from None
    if parsed.tzinfo is None:
        raise CapabilityUnavailable(
            f"{name} 缺少时区（值已隐藏）", CAPABILITY_INVALID_CODE
        )
    return parsed


def validate(pairs: Mapping[str, str]) -> dict[str, str]:
    """校验七值齐全且形态合法；返回脱敏后的副本（只做 strip，不改值）。

    * URL 必须是 http(s)、有 host、且 URL 里不得夹带 userinfo（那是凭据）。
    * TOKEN 必须是 capability 前缀（cbt_/cbk_/cba_），PAT 前缀直接拒绝。
    * EXPIRES/MAX_EXPIRES 必须是带时区的 RFC3339，且 max >= expires。
    * ID/LANE/LEASE 非空（用于租约/lane 绑定核对）。
    报错只提键名，不打印值。
    """
    missing = [k for k in CAPABILITY_KEYS if not str(pairs.get(k) or "").strip()]
    if missing:
        exc = CapabilityUnavailable(
            "git 凭据 capability 缺失（按 capability-only 契约 fail-closed，"
            "不回退 PAT）：缺少 " + ", ".join(missing),
            CAPABILITY_MISSING_CODE,
        )
        exc.missing = tuple(missing)
        raise exc
    out = {k: str(pairs[k]).strip() for k in CAPABILITY_KEYS}

    parsed = urlparse(out["BRIDGE_CRED_URL"])
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise CapabilityUnavailable(
            "BRIDGE_CRED_URL 必须是带 host 的 http(s) URL（值已隐藏）",
            CAPABILITY_INVALID_CODE,
        )
    if parsed.username or parsed.password:
        raise CapabilityUnavailable(
            "BRIDGE_CRED_URL 里不允许出现 userinfo（凭据只走 BRIDGE_CRED_TOKEN）",
            CAPABILITY_INVALID_CODE,
        )
    if not CAPABILITY_TOKEN_RE.match(out["BRIDGE_CRED_TOKEN"]):
        raise CapabilityUnavailable(
            "BRIDGE_CRED_TOKEN 不是 capability token（需 cb[tak]_ 前缀；"
            "PAT 等静态凭据一律拒绝，值已隐藏）",
            CAPABILITY_INVALID_CODE,
        )
    expires = _parse_rfc3339("BRIDGE_CRED_EXPIRES", out["BRIDGE_CRED_EXPIRES"])
    max_expires = _parse_rfc3339(
        "BRIDGE_CRED_MAX_EXPIRES", out["BRIDGE_CRED_MAX_EXPIRES"]
    )
    if max_expires < expires:
        raise CapabilityUnavailable(
            "BRIDGE_CRED_MAX_EXPIRES 早于 BRIDGE_CRED_EXPIRES（值已隐藏）",
            CAPABILITY_INVALID_CODE,
        )
    return out


def _lease_env_candidates(env: Mapping[str, str]) -> tuple[Path, ...]:
    """解析 lane.env 候选路径：显式 ``BRIDGE_CRED_LEASE_ENV_FILE`` 优先。

    ``collect(environ=...)`` 的映射优先，其次才是本进程 ``os.environ``（测试
    可以直接传一个只含七值/路径的映射，不必污染全局环境）。
    """
    raw = env.get(LEASE_ENV_FILE_ENV)
    if raw is None and env is not os.environ:
        raw = os.environ.get(LEASE_ENV_FILE_ENV)
    if raw is not None and str(raw).strip():
        return (Path(str(raw).strip()).expanduser(),)
    return tuple(Path(path).expanduser() for path in LEASE_ENV_DEFAULT_PATHS)


def _parse_lease_env(text: str) -> dict[str, str]:
    """只解析 lane.env 里的七个 ``BRIDGE_CRED_*`` 键。

    兼容 cred-lease 的裸 ``KEY=VALUE``（生产格式）以及手写的 ``export
    KEY='VALUE'``/双引号；忽略注释、空行、未知键和空值。解析器不缓存、不打日志，
    调用方只在必要时把缺失键名写进错误。
    """
    out: dict[str, str] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or key not in LEASE_ENV_KEYS:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if value:
            out[key] = value
    return out


def _read_lease_env(env: Mapping[str, str]) -> tuple[dict[str, str], list[str]]:
    """fresh 读取候选 lane.env；返回 ``(pairs, errors)``，不做任何缓存。

    不打开/解析任何其它键，也不回退 PAT。错误只含路径与异常类型，绝不含值。
    """
    errors: list[str] = []
    for path in _lease_env_candidates(env):
        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            errors.append(f"{path}: 不存在")
            continue
        except (OSError, UnicodeError) as exc:
            errors.append(f"{path}: {type(exc).__name__}")
            continue
        return _parse_lease_env(text), errors
    return {}, errors


def collect(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """取七值并校验；进程 env 不全时 fresh 读 lane.env 补齐。

    进程 env 已齐全时行为不变（不读文件）。缺任一值时按显式
    ``BRIDGE_CRED_LEASE_ENV_FILE`` → 默认租约宿主路径读取，进程 env 的非空值
    优先于文件。文件不存在/不可读则 fail-closed（``CapabilityUnavailable``），
    绝不回退 PAT。每次调用都重新读文件，控制面续租写出的新 token 立即生效。
    """
    env = os.environ if environ is None else environ
    pairs = {k: str(env.get(k) or "") for k in CAPABILITY_KEYS}
    missing = [k for k in CAPABILITY_KEYS if not pairs[k].strip()]
    if missing:
        loaded, errors = _read_lease_env(env)
        if not loaded and errors:
            exc = CapabilityUnavailable(
                "git 凭据 capability 缺失（按 capability-only 契约 fail-closed，"
                "不回退 PAT）：缺少 " + ", ".join(missing)
                + "；lane env 文件不可读：" + "; ".join(errors),
                CAPABILITY_MISSING_CODE,
            )
            exc.missing = tuple(missing)
            raise exc
        merged = dict(loaded)
        for key in CAPABILITY_KEYS:
            value = pairs[key].strip()
            if value:
                merged[key] = value
        pairs = merged
    return validate({k: pairs.get(k, "") for k in CAPABILITY_KEYS})


def token_fingerprint(token: str) -> str:
    """审计用指纹：sha256 前 12 位，不可逆、不含明文。"""
    return hashlib.sha256(str(token).encode("utf-8")).hexdigest()[:12]


def audit_fields(pairs: Mapping[str, str]) -> dict[str, Any]:
    """脱敏审计字段：键名/长度/指纹/过期时间，绝不含任何 value。"""
    token = str(pairs.get("BRIDGE_CRED_TOKEN") or "")
    return {
        "mode": MODE_CAPABILITY,
        "keys": len(CAPABILITY_KEYS),
        "token_len": len(token),
        "token_fp": token_fingerprint(token) if token else "",
        "expires": str(pairs.get("BRIDGE_CRED_EXPIRES") or ""),
        "max_expires": str(pairs.get("BRIDGE_CRED_MAX_EXPIRES") or ""),
        "lane": str(pairs.get("BRIDGE_CRED_LANE") or ""),
        "lease": str(pairs.get("BRIDGE_CRED_LEASE") or ""),
        "cap_id": str(pairs.get("BRIDGE_CRED_ID") or ""),
        "url_host": urlparse(str(pairs.get("BRIDGE_CRED_URL") or "")).hostname or "",
    }


def injection_code(
    pairs: Mapping[str, str],
    *,
    homes: tuple[str, ...] = SESSION_HOMES,
    require_helper: bool = True,
) -> str:
    """生成远端 execute_code：注入七值 → scrub → helper 指向 cred-git-helper。

    值经 repr(json) 嵌入，和旧链路把 PAT base64 嵌进 cell 是同一信任边界；
    区别是**不落任何凭据文件、不设 store helper**。返回值/日志只含元数据。
    """
    payload = json.dumps(dict(pairs), sort_keys=True)
    return (
        "import json, os, shutil, subprocess\n"
        "_GIT_CRED_PAIRS = json.loads(" + repr(payload) + ")\n"
        "os.environ.update(_GIT_CRED_PAIRS)\n"
        "del _GIT_CRED_PAIRS\n"
        + _GIT_CRED_CAPABILITY_TEMPLATE
        + "_state = ensure_git_cred_capability(homes=" + repr(tuple(homes)) + ", "
        "require_helper=" + repr(bool(require_helper)) + ")\n"
        "print('__GITCRED_CAPABILITY__ ' + json.dumps(_state, sort_keys=True))\n"
    )


def scrub_code() -> str:
    """生成远端 execute_code：只删 staged 副本与 store helper 指针。

    不读任何凭据文件内容；返回值只含路径与 helper 动作。
    """
    return (
        "import json, os, shutil, subprocess\n"
        + _GIT_CRED_CAPABILITY_TEMPLATE
        + "_state = scrub_git_cred_staging()\n"
        "print('__GITCRED_SCRUB__ ' + json.dumps(_state, sort_keys=True))\n"
    )
#: existing-lease cred refresh 远端脚本 marker（离线测试用同一常量识别）。
REFRESH_MARKER = "__CRED_REFRESH__"


def refresh_code(
    *,
    bridge_url: str = "",
    bridge_sha256: str = "",
    bridge_install_path: str = "/usr/local/bin/bridge",
    install_dir: str = "/usr/local/bin",
    expected_version: str = "",
) -> str:
    """生成远端 existing-lease 刷新脚本：更新 bridge 二进制 → cred install → scrub。

    脚本只含公开 URL/sha/路径/期望版本，不含任何 BRIDGE_CRED_* 值；marker
    line 为 ``__CRED_REFRESH__ <json>``。缺省旧 bridge 没有 ``cred`` 子命令时
    ensure_bridge_cred_shims 会降级记录，不伪报安装成功，由门禁按健康字段复核。
    """
    return (
        "import hashlib, json, os, shutil, subprocess, tempfile, urllib.request\n"
        f"BRIDGE_URL = {str(bridge_url or '')!r}\n"
        f"BRIDGE_SHA = {str(bridge_sha256 or '').strip().lower()!r}\n"
        f"BRIDGE_BIN = {str(bridge_install_path or '/usr/local/bin/bridge')!r}\n"
        f"INSTALL_DIR = {str(install_dir or '/usr/local/bin')!r}\n"
        f"EXPECTED_VERSION = {str(expected_version or '').strip()!r}\n"
        "GIT_CRED_CAPABILITY = True\n"
        + _GIT_CRED_CAPABILITY_TEMPLATE
        + _BRIDGE_CRED_SHIMS_TEMPLATE
        + r"""

def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _ensure_bridge():
    want = str(BRIDGE_SHA or "").strip().lower()
    path = str(BRIDGE_BIN or "/usr/local/bin/bridge")
    if not want:
        return {"state": "unpinned", "path": path, "changed": False}
    try:
        if os.path.isfile(path) and _sha256_file(path) == want:
            return {"state": "cached", "path": path, "changed": False}
    except OSError:
        pass
    if not BRIDGE_URL:
        return {"state": "failed", "reason": "missing-bridge-url", "path": path, "changed": False}
    tmp = ""
    try:
        fd, tmp = tempfile.mkstemp(prefix="bridge-refresh-", dir="/tmp")
        with os.fdopen(fd, "wb") as out:
            with urllib.request.urlopen(str(BRIDGE_URL), timeout=120) as resp:
                while True:
                    chunk = resp.read(1024 * 1024)
                    if not chunk:
                        break
                    out.write(chunk)
        if _sha256_file(tmp) != want:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            return {"state": "failed", "reason": "sha-mismatch", "path": path, "changed": False}
        os.chmod(tmp, 0o755)
        parent = os.path.dirname(path) or "/"
        os.makedirs(parent, exist_ok=True)
        os.replace(tmp, path)
        tmp = ""
        return {"state": "updated", "path": path, "changed": True}
    except Exception as exc:
        return {"state": "failed", "reason": type(exc).__name__, "path": path, "changed": False}
    finally:
        if tmp:
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _bridge_version():
    try:
        r = subprocess.run(
            [str(BRIDGE_BIN), "--version"], capture_output=True, text=True, timeout=15
        )
        out = (r.stdout or "").strip()
        line = out.splitlines()[0].strip() if out else ""
        if line.startswith("bridge "):
            return line.split(None, 1)[1].strip()
        return line
    except Exception:
        return ""


_report = {"ok": False, "marker": "__CRED_REFRESH__"}
_report["bridge"] = _ensure_bridge()
_report["scrub"] = scrub_git_cred_staging()
_report["bridge_version"] = _bridge_version()
if _report["bridge"].get("state") == "failed":
    _report["reason"] = "bridge_update_failed"
elif EXPECTED_VERSION and _report["bridge_version"] != EXPECTED_VERSION:
    # 旧 bridge（哪怕 sha 相同或没有 cred 子命令）必须在安装 shim 前给出显式
    # 版本漂移错误，不能退化成下游 dispatch 的静默 exit 20。
    _report["reason"] = "bridge_version_mismatch:%s->%s" % (
        _report["bridge_version"] or "missing",
        EXPECTED_VERSION,
    )
else:
    try:
        _shims = ensure_bridge_cred_shims(
            bridge_bin=str(BRIDGE_BIN), install_dir=str(INSTALL_DIR), capability=True
        )
    except Exception as exc:
        _shims = {"install": {"state": "degraded", "reason": type(exc).__name__}}
    if isinstance(_shims, dict):
        _report["install"] = _shims.get("install")
        _report["readiness"] = _shims.get("readiness")
        _report["doctor"] = _shims.get("doctor")
    _report["bridge_version"] = _bridge_version()
    _report["helper_found"] = bridge_cred_helper_available()
    _report["lease_found"] = str(
        shutil.which("cred-lease")
        or ("/usr/local/bin/cred-lease" if os.path.isfile("/usr/local/bin/cred-lease") else "")
    )
    _reason = ""
    _install = _report.get("install") if isinstance(_report.get("install"), dict) else {}
    if _report["bridge"].get("state") == "failed":
        _reason = "bridge_update_failed"
    elif EXPECTED_VERSION and _report["bridge_version"] != EXPECTED_VERSION:
        _reason = "bridge_version_mismatch:%s->%s" % (
            _report["bridge_version"] or "missing",
            EXPECTED_VERSION,
        )
    elif _install.get("state") != "installed":
        _reason = "cred_install_" + str(_install.get("reason") or _install.get("state") or "failed")
    elif not _report["helper_found"]:
        _reason = "cred_helper_missing"
    elif not _report["lease_found"]:
        _reason = "cred_lease_missing"
    _report["reason"] = _reason
    _report["ok"] = not _reason
print("__CRED_REFRESH__ " + json.dumps(_report, sort_keys=True, default=str), flush=True)
"""
    )




def log_audit(event: str, fields: Mapping[str, Any]) -> None:
    """写一条 capability 审计日志（无明文值）。"""
    safe = {k: v for k, v in fields.items() if k not in ("BRIDGE_CRED_TOKEN", "token")}
    logger.info("%s %s", event, json.dumps(safe, sort_keys=True, default=str))
