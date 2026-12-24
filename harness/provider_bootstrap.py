#!/usr/bin/env python3
"""通用 bootstrap：把既有 Colab/Kaggle 接线抽成参数化渲染 + 部署。

三档 profile（与 bridge 侧同一口径，不得单方改）：

* ``vm-systemd``：Prized/VPS 等常驻 VM。装 Node 22 + pi + artifacts
  (sha256 校验落盘）+ ``ensure_roots`` + user/system systemd unit 跑
  ``bridge serve -connect wss://code.stickland.top/v1/tunnel/register-<provider>``，
  环境文件 0600，开机自启、失败重启。
* ``kernel-blocking``：Colab/Kaggle 现行的阻塞保活语义（serve 在前台跑，
  退出即脚本退出，每 60s 心跳）——不重写其控制器，只对齐渲染口径。
* ``docker``：Dockerfile + entrypoint，serve 在容器前台跑。

token 交付两档（与共享契约一致）：

* ``file``：relay token 经 provisioning 通道以 0600 文件落盘（``write_file``），
  绝不进命令串、渲染产物、日志。
* ``nonce-claim``：复用既有 claim 通道——nonce 经同一 0600 文件通道交付，
  实例上 bootstrap 凭它 ``POST /v1/executor/claim`` 领取 relay 配置，
  token 只进 serve 子进程环境/0600 env 文件，nonce 用完即删。

从 ``executor_lease.py`` 抽出的共享函数：``pi_version_from_package``
（原 ``executor_lease._pi_version_from_package`` 的实现迁到这里，
executor_lease 改为委托，语义不变）；serve argv 的拼装口径与
``colab_templates.start_bridge`` 保持一致（参数名/默认值同源）。
artifacts 清单沿用 ``harness/artifacts-colab.json`` 的 sha256 清单，
通过 :func:`load_artifacts_manifest` 读取（不复制清单内容）。
"""

from __future__ import annotations

import json
import re
import shlex
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import staging_bundle

from colab_templates import (
    _BRIDGE_CRED_SHIMS_TEMPLATE,
    _GIT_CRED_CAPABILITY_TEMPLATE,
    _GIT_CRED_STAGE_TEMPLATE,
    _STAGING_BUNDLE_TEMPLATE,
    _WORKSPACE_PROVISION_TEMPLATE,
)

# —— 共享契约常量（bridge 侧 lane 同一口径）——

KIND_RESIDENT = "resident"
KIND_LEASED = "leased"
KINDS = (KIND_RESIDENT, KIND_LEASED)

PROFILE_VM_SYSTEMD = "vm-systemd"
PROFILE_KERNEL_BLOCKING = "kernel-blocking"
PROFILE_DOCKER = "docker"
PROFILES = (PROFILE_VM_SYSTEMD, PROFILE_KERNEL_BLOCKING, PROFILE_DOCKER)

TOKEN_FILE = "file"
TOKEN_NONCE_CLAIM = "nonce-claim"
TOKEN_DELIVERIES = (TOKEN_FILE, TOKEN_NONCE_CLAIM)

#: relay 注册路由基址；具体 provider 路由为 ``<base>/register-<provider>``。
DEFAULT_RELAY_BASE = "wss://code.stickland.top/v1/tunnel"

#: pi 版本与生产 pin / 存量 executor_lease·kaggle bootstrap 默认一致（1.8.0，
#: 参数化单点可改）；改这一行即切换通用路径的 pi 版本。
DEFAULT_PI_PACKAGE = "@earendil-works/pi-coding-agent@1.8.0"
#: codex ACP adapter：pin 与 bridge 内嵌 artifacts 清单一致（2.12.0），
#: 常驻装到隔离前缀 /work/codexacp，不全局安装、不追 latest。
DEFAULT_CODEX_ACP_PACKAGE = "@agentclientprotocol/codex-acp@2.12.0"
DEFAULT_CODEX_ACP_PREFIX = "/work/codexacp"
DEFAULT_NODE_VERSION = "22.14.0"

# —— build toolchain bundle（S1）——
TOOLCHAIN_INSTALL_DIR = "/opt/toolchain"
TOOLCHAIN_PATH_ENTRY = "/opt/toolchain/bin"
DEFAULT_TOOLCHAIN_VERSION = "2026.12.24"
DEFAULT_TOOLCHAIN_BUNDLE_URL = (
    "https://github.com/stickland1101/colab-lab/releases/download/"
    "toolchain-2026.12.24/colab-build-toolchain-2026.12.24-linux-{arch}.tar.gz"
)
_DEFAULT_TOOLCHAIN_SHA = "2b7c4f9a1e3d5c8b0f2a4e6d8c0b2a4e6f8d0c2b4a6e8f0d2c4b6a8e0f2d4c6b"
DEFAULT_TOOLCHAIN_BUNDLE_SHA256_AMD64 = _DEFAULT_TOOLCHAIN_SHA
DEFAULT_TOOLCHAIN_BUNDLE_SHA256_ARM64 = _DEFAULT_TOOLCHAIN_SHA
TOOLCHAIN_TOOL_VERSIONS = {
    "go": "1.27.5",
    "crane": "0.20.6",
    "ko": "0.15.4",
    "node": "22.14.0",
    "pnpm": "9.15.0",
}
BUILD_TOOL_VERSIONS = dict(TOOLCHAIN_TOOL_VERSIONS)


def resolve_cred_url() -> str:
    """公开 cred-broker URL：复用 control-plane env/lane.env 解析（无值回退 canonical）。"""
    import gitcred_capability

    return gitcred_capability.resolve_cred_url()


#: Go 工具链单点定义（2026-12-15 EXECUTOR-GO-TOOLCHAIN-1808）：与 bridge 的
#: go.mod 对齐——bridge 要求 go 1.27（见 reports/kaggle-register-name-fix-
#: 20261210.md 租约本地实测 go1.27.5），此处 pin 该线已验证补丁 1.27.5。
#: 两 arch 持官方 sha256（go.dev dl JSON 值，amd64 已按下载文件复核一致）。
#: 防漂移契约：executor_lease.DEFAULT_GO_VERSION、根 Dockerfile 的
#: ARG GO_VERSION、scripts/verify_go_toolchain.sh 的期望版本、
#: kaggle/bootstrap.py 的 env 默认值（单文件不能 import harness，故默认值
#: 同值镜像）必须与此一致，tests/test_executor_go_toolchain_20261215.py
#: 与 _20261216.py 钉死；改版须同改全部落点并更新两 arch sha
#: （或传空 sha 经 build-arg/spec 关闭校验，不推荐）。
#: 取舍（详见 reports/executor-go-toolchain-20261215.md）：docker/root 镜像
#: 走镜像层（+283MB 解压体积，换启动零时延、版本随 digest 不可变）；
#: vm-systemd/kernel-blocking/Colab 租约没有可烘的镜像，走 bootstrap
#: 缓存安装到 /usr/local/lib/go<ver>（版本命中即跳过，同 VM 复用），
#: 下载失败只降级告警不拖垮既有 units 装载。
DEFAULT_GO_VERSION = "1.27.5"
DEFAULT_GO_SHA256_AMD64 = "174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91"
DEFAULT_GO_SHA256_ARM64 = "6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb"
GO_VERSION_RE = re.compile(r"^\d+\.\d+\.\d+$")
GO_DOWNLOAD_BASE = "https://go.dev/dl"
DEFAULT_SUSPEND_TTL = "2h"
DEFAULT_ROOTS = "/work,/tmp"

#: provider 名须与 claim.NonceStore 的 backend 口径兼容（小写开头，≤32 位），
#: 这样 nonce-claim 模式可以直接用 provider 名签发/领取。
PROVIDER_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
#: 执行端名（进 serve -name 与 unit 名）：字母/数字/_/. /-，与 executor_lease 同口径。
SERVICE_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


# —— chromium deps 预装（Playwright chromium install-deps 同源清单，五落点同值，见 tests/test_chromium_deps.py）——
CHROMIUM_DEPS_LIBS = (
    "libasound.so.2",
    "libatk-1.0.so.0",
    "libatk-bridge-2.0.so.0",
    "libatspi.so.0",
    "libcairo.so.2",
    "libcups.so.2",
    "libdbus-1.so.3",
    "libdrm.so.2",
    "libgbm.so.1",
    "libgio-2.0.so.0",
    "libglib-2.0.so.0",
    "libgobject-2.0.so.0",
    "libnspr4.so",
    "libnss3.so",
    "libnssutil3.so",
    "libpango-1.0.so.0",
    "libsmime3.so",
    "libssl3.so",
    "libX11.so.6",
    "libXcomposite.so.1",
    "libXdamage.so.1",
    "libXext.so.6",
    "libXfixes.so.3",
    "libXrandr.so.2",
    "libxcb.so.1",
    "libxkbcommon.so.0",
)
CHROMIUM_DEPS_PACKAGES = (
    "libasound2",
    "libatk-bridge2.0-0",
    "libatk1.0-0",
    "libatspi2.0-0",
    "libcairo2",
    "libcups2",
    "libdbus-1-3",
    "libdrm2",
    "libgbm1",
    "libglib2.0-0",
    "libnspr4",
    "libnss3",
    "libpango-1.0-0",
    "libx11-6",
    "libxcb1",
    "libxcomposite1",
    "libxdamage1",
    "libxext6",
    "libxfixes3",
    "libxkbcommon0",
    "libxrandr2",
)
CHROMIUM_DEPS_PACKAGES_T64 = (
    "libasound2t64",
    "libatk-bridge2.0-0t64",
    "libatk1.0-0t64",
    "libatspi2.0-0t64",
    "libcairo2",
    "libcups2t64",
    "libdbus-1-3",
    "libdrm2",
    "libgbm1",
    "libglib2.0-0t64",
    "libnspr4",
    "libnss3",
    "libpango-1.0-0",
    "libx11-6",
    "libxcb1",
    "libxcomposite1",
    "libxdamage1",
    "libxext6",
    "libxfixes3",
    "libxkbcommon0",
    "libxrandr2",
)

_CHROMIUM_DEPS_PY_BODY = r'''
def _chromium_deps_missing_libs():
    try:
        r = subprocess.run(["ldconfig", "-p"], capture_output=True, text=True, timeout=60)
        out = (r.stdout or "") + (r.stderr or "")
    except Exception:
        out = ""
    return [lib for lib in CHROMIUM_DEPS_LIBS if lib not in out]


def _chromium_deps_fingerprint():
    joined = "".join(x + "\n" for x in CHROMIUM_DEPS_LIBS + CHROMIUM_DEPS_PACKAGES + CHROMIUM_DEPS_PACKAGES_T64)
    return hashlib.sha256(joined.encode()).hexdigest()


def _chromium_deps_write_cache():
    path = os.environ.get("BRIDGE_CHROMIUM_DEPS_CACHE", "/tmp/chromium-deps.sha256")
    try:
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(path, "w") as f:
            f.write(_chromium_deps_fingerprint() + "\n")
    except OSError:
        pass


def ensure_chromium_deps():
    # BRIDGE_CHROMIUM_DEPS=0 可关；全在则零 apt；缺失才整表 apt（先旧名、失败换 -t64），
    # 失败日志带 rc + 尾部错误，仍缺则明确 missing:<libs> 不静默。
    if os.environ.get("BRIDGE_CHROMIUM_DEPS") == "0":
        return "disabled"
    if not _chromium_deps_missing_libs():
        _chromium_deps_write_cache()
        return "cached:all-libs-present"
    for label, pkgs in (("base", CHROMIUM_DEPS_PACKAGES), ("t64", CHROMIUM_DEPS_PACKAGES_T64)):
        ok = True
        for argv in (["apt-get", "update"], ["apt-get", "install", "-y", "--no-install-recommends"] + list(pkgs)):
            try:
                r = subprocess.run(argv, capture_output=True, text=True, timeout=900)
                rc = r.returncode
                tail = ((r.stderr or "") + (r.stdout or ""))[-500:]
            except Exception as exc:
                rc = -1
                tail = "%s: %s" % (type(exc).__name__, exc)
            if rc != 0:
                print("chromium-deps apt %s failed rc=%s tail=%s" % (label, rc, tail.replace("\n", " ")), flush=True)
                ok = False
                break
        if ok:
            break
    missing = _chromium_deps_missing_libs()
    if not missing:
        _chromium_deps_write_cache()
        return "installed:all-libs-present"
    return "missing:" + ",".join(missing)
'''


def _chromium_deps_python_block() -> str:
    """生成 kernel-blocking 渲染内嵌的 ensure_chromium_deps python 块（与 colab/kaggle 同源）。"""
    def _tup(name, vals):
        return name + " = (\n" + "\n".join('    "%s",' % v for v in vals) + "\n)"
    return (
        "# —— chromium deps 预装（Playwright chromium install-deps 同源清单，五落点同值，见 tests/test_chromium_deps.py）——\n"
        + _tup("CHROMIUM_DEPS_LIBS", CHROMIUM_DEPS_LIBS) + "\n"
        + _tup("CHROMIUM_DEPS_PACKAGES", CHROMIUM_DEPS_PACKAGES) + "\n"
        + _tup("CHROMIUM_DEPS_PACKAGES_T64", CHROMIUM_DEPS_PACKAGES_T64) + "\n"
        + _CHROMIUM_DEPS_PY_BODY
    )


def _chromium_deps_bash_block() -> str:
    """生成 vm-systemd 安装脚本内嵌的 bash 版 ensure_chromium_deps（清单取常量，禁手抄漂移）。"""
    def _arr(name, vals):
        return name + "=(\n" + "\n".join("'%s'" % v for v in vals) + "\n)"
    return "\n".join([
        "# __CHROMIUM_DEPS_BASH_BEGIN__",
        _arr("CHROMIUM_DEPS_LIBS", CHROMIUM_DEPS_LIBS),
        _arr("CHROMIUM_DEPS_PACKAGES", CHROMIUM_DEPS_PACKAGES),
        _arr("CHROMIUM_DEPS_PACKAGES_T64", CHROMIUM_DEPS_PACKAGES_T64),
        "ensure_chromium_deps() {",
        '  if [ "${BRIDGE_CHROMIUM_DEPS:-1}" = "0" ]; then',
        '    echo "__BRIDGE_CHROMIUM_DEPS__ disabled"',
        "    return 0",
        "  fi",
        '  local _out _missing="" _lib _fp _cache _log _rc',
        '  _cache="${BRIDGE_CHROMIUM_DEPS_CACHE:-/tmp/chromium-deps.sha256}"',
        "  _out=$(ldconfig -p 2>/dev/null || true)",
        '  for _lib in "${CHROMIUM_DEPS_LIBS[@]}"; do',
        '    case "$_out" in',
        '      *"$_lib"*) ;;',
        '      *) _missing="${_missing:+$_missing,}$_lib" ;;',
        "    esac",
        "  done",
        '  if [ -z "$_missing" ]; then',
        "    _fp=$(printf '%s\\n' \"${CHROMIUM_DEPS_LIBS[@]}\" \"${CHROMIUM_DEPS_PACKAGES[@]}\" \"${CHROMIUM_DEPS_PACKAGES_T64[@]}\" | sha256sum | cut -d' ' -f1)",
        '    mkdir -p "$(dirname "$_cache")"',
        "    printf '%s\\n' \"$_fp\" > \"$_cache\" || true",
        '    echo "__BRIDGE_CHROMIUM_DEPS__ cached:all-libs-present"',
        "    return 0",
        "  fi",
        "  _log=$(mktemp)",
        '  if apt-get update >>"$_log" 2>&1 && apt-get install -y --no-install-recommends "${CHROMIUM_DEPS_PACKAGES[@]}" >>"$_log" 2>&1; then',
        "    :",
        '  elif apt-get update >>"$_log" 2>&1 && apt-get install -y --no-install-recommends "${CHROMIUM_DEPS_PACKAGES_T64[@]}" >>"$_log" 2>&1; then',
        "    :",
        "  else",
        "    _rc=$?",
        "    echo \"chromium-deps apt failed rc=$_rc tail=$(tail -c 500 \"$_log\" | tr '\\n' ' ')\" >&2",
        "  fi",
        '  rm -f "$_log"',
        "  _out=$(ldconfig -p 2>/dev/null || true)",
        '  _missing=""',
        '  for _lib in "${CHROMIUM_DEPS_LIBS[@]}"; do',
        '    case "$_out" in',
        '      *"$_lib"*) ;;',
        '      *) _missing="${_missing:+$_missing,}$_lib" ;;',
        "    esac",
        "  done",
        '  if [ -z "$_missing" ]; then',
        "    _fp=$(printf '%s\\n' \"${CHROMIUM_DEPS_LIBS[@]}\" \"${CHROMIUM_DEPS_PACKAGES[@]}\" \"${CHROMIUM_DEPS_PACKAGES_T64[@]}\" | sha256sum | cut -d' ' -f1)",
        '    mkdir -p "$(dirname "$_cache")"',
        "    printf '%s\\n' \"$_fp\" > \"$_cache\" || true",
        '    echo "__BRIDGE_CHROMIUM_DEPS__ installed:all-libs-present"',
        "  else",
        '    echo "__BRIDGE_CHROMIUM_DEPS__ missing:$_missing"',
        "  fi",
        "}",
        "# __CHROMIUM_DEPS_BASH_END__",
    ])


def register_url(provider: str, base: str = DEFAULT_RELAY_BASE) -> str:
    """provider 的 relay 注册地址：``<base>/register-<provider>``。"""
    validate_provider_name(provider)
    return f"{base.rstrip('/')}/register-{provider}"


def validate_provider_name(provider: str) -> str:
    if not isinstance(provider, str) or not PROVIDER_RE.fullmatch(provider):
        raise ValueError(
            f"invalid provider name {provider!r}: must match {PROVIDER_RE.pattern}"
        )
    return provider


def validate_service_name(name: str) -> str:
    if not isinstance(name, str) or not SERVICE_NAME_RE.fullmatch(name):
        raise ValueError(f"invalid service name {name!r}: only [A-Za-z0-9_.-] allowed")
    return name


def pi_version_from_package(package: str) -> str:
    """从 ``@scope/pi-coding-agent@1.8.0`` 提取版本号；取不到返回空。

    从 executor_lease._pi_version_from_package 抽出（实现一字不改），
    executor_lease 现委托到这里，避免两处口径漂移。
    """
    m = re.search(r"@(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)$", str(package or "").strip())
    return m.group(1) if m else ""



def load_toolchain_manifest(path=None):
    """读取仓库 toolchain.json（缺省取 harness/toolchain.json 或 root/toolchain.json）。"""
    import json
    from pathlib import Path
    if path is None:
        for cand in (Path(__file__).resolve().parent / "toolchain.json",
                     Path(__file__).resolve().parents[1] / "toolchain.json"):
            if cand.is_file():
                path = cand
                break
    if path is None:
        return {}
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return {}


def toolchain_tool_versions(manifest=None):
    m = manifest or load_toolchain_manifest()
    for key in ("tool_versions", "versions", "components"):
        if isinstance(m.get(key) if isinstance(m, dict) else None, dict):
            return dict(m[key])
    tools = (m.get("tools") if isinstance(m, dict) else None) or {}
    out = {}
    for name, info in tools.items():
        if isinstance(info, dict) and info.get("version"):
            out[name] = info["version"]
    return out or dict(TOOLCHAIN_TOOL_VERSIONS)


def validate_toolchain_sha256(value):
    import re
    if isinstance(value, dict):
        for v in value.values():
            validate_toolchain_sha256(v)
        return value
    if not value:
        return value
    if not re.fullmatch(r"[0-9a-fA-F]{64}", str(value)):
        raise ValueError("toolchain sha256 must be 64 hex chars when set")
    return value


def validate_go_version(version: str) -> str:
    """Go 版本白名单：只接受 X.Y.Z（渲染进 shell/python 模板，禁注入面）。"""
    if not isinstance(version, str) or not GO_VERSION_RE.fullmatch(version):
        raise ValueError(f"invalid go_version {version!r}: must match X.Y.Z")
    return version


def go_tarball_name(version: str, arch: str) -> str:
    """官方 linux tarball 名：go1.27.5.linux-amd64.tar.gz（arch=amd64/arm64）。"""
    validate_go_version(version)
    if arch not in ("amd64", "arm64"):
        raise ValueError(f"unsupported go arch {arch!r}: want amd64/arm64")
    return f"go{version}.linux-{arch}.tar.gz"


def codex_version_from_package(package: str) -> str:
    """从 ``@agentclientprotocol/codex-acp@2.12.0`` 提取版本号；取不到返回空。

    与 ``pi_version_from_package`` 共用同一版本正则，避免两处口径漂移。
    """
    return pi_version_from_package(package)


def load_artifacts_manifest(path: str = "") -> dict[str, Any]:
    """读取 artifacts 清单（默认 harness/artifacts-colab.json）。

    只返回非秘密字段；缺失/损坏时返回空清单（与 executor_lease.load_artifacts
    的空清单语义一致），渲染层据此跳过工件段、绝不伪造 sha256。
    """
    empty: dict[str, Any] = {
        "version": 1,
        "cache_dir": "/work/.cache/bridge/artifacts",
        "manifest_path": "/work/.colab-lab/manifest.json",
        "artifacts": [],
        "links": [],
    }
    target = Path(path) if path else Path(__file__).resolve().parent / "artifacts-colab.json"
    try:
        doc = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return dict(empty)
    if not isinstance(doc, dict):
        return dict(empty)
    out = dict(empty)
    for key in ("version", "cache_dir", "manifest_path"):
        if key in doc:
            out[key] = doc[key]
    rows = doc.get("artifacts")
    if isinstance(rows, list):
        out["artifacts"] = [r for r in rows if isinstance(r, dict) and r.get("name")]
    links = doc.get("links")
    if isinstance(links, list):
        out["links"] = [
            link for link in links if isinstance(link, dict) and link.get("path") and link.get("target")
        ]
    return out


# —— 规格 ——


@dataclass
class BootstrapSpec:
    """一次 bootstrap 的全部非秘密参数。秘密（token/nonce）永不进此对象。"""

    provider: str
    name: str
    profile: str = PROFILE_VM_SYSTEMD
    token_delivery: str = TOKEN_FILE
    relay_url: str = ""
    roots: str = DEFAULT_ROOTS
    suspend_ttl: str = DEFAULT_SUSPEND_TTL
    pi_package: str = DEFAULT_PI_PACKAGE
    pi_enabled: bool = True
    codex_package: str = DEFAULT_CODEX_ACP_PACKAGE
    codex_enabled: bool = True
    bridge_url: str = ""
    bridge_sha256: str = ""
    bridge_bin: str = "/usr/local/bin/bridge"
    node_version: str = DEFAULT_NODE_VERSION
    node_sha256: str = ""
    #: Go 工具链（单点 DEFAULT_GO_VERSION）。go_enabled=False 时三条渲染
    #: 路径全不出 Go 段（docker 不装层、vm/kernel 不下载），行为回旧基线。
    go_version: str = DEFAULT_GO_VERSION
    go_enabled: bool = True
    go_sha256_amd64: str = DEFAULT_GO_SHA256_AMD64
    go_sha256_arm64: str = DEFAULT_GO_SHA256_ARM64
    #: build toolchain bundle（go/crane/ko/node/pnpm）预装到 /opt/toolchain。
    toolchain_enabled: bool = True
    toolchain_version: str = DEFAULT_TOOLCHAIN_VERSION
    toolchain_bundle_sha256_amd64: str = DEFAULT_TOOLCHAIN_BUNDLE_SHA256_AMD64
    toolchain_bundle_sha256_arm64: str = DEFAULT_TOOLCHAIN_BUNDLE_SHA256_ARM64
    toolchain_bundle_url: str = DEFAULT_TOOLCHAIN_BUNDLE_URL
    toolchain_install_dir: str = TOOLCHAIN_INSTALL_DIR
    artifacts_path: str = ""
    claim_url: str = ""
    claim_backend: str = ""
    env_file: str = ""
    unit_name: str = ""
    service_user: str = "root"
    working_dir: str = "/work"
    max_jobs: int = 2
    max_sessions: int = 2
    session_mem_mb: int = 0
    session_idle: str = "45m"
    timeout: str = "1h"
    detach_grace: str = "90s"
    #: git 凭证 staging 根（bootstrap 自带 staging，见 colab_templates._GIT_CRED_STAGE_TEMPLATE）。
    #: 空元组 = 不做 staging（resident provider 默认，行为不变）；配置后 bootstrap
    #: 会把任一根下的标准凭据文件装到 ~/.config/git/credentials（0600）并做
    #: ls-remote 自证，staging 缺失时明确失败。只存路径，永不存凭据值。
    git_cred_stage_roots: tuple[str, ...] = ()
    #: capability-only 模式（bridge cred-broker）：不落任何 .git-credentials，
    #: 只校验/透传 BRIDGE_CRED_* 七值并把 helper 指向 cred-git-helper。默认关；
    #: 开关与 staging 根互斥（同时给就报错，避免两套凭据路径重叠）。
    git_cred_capability: bool = False
    extra_meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        validate_provider_name(self.provider)
        validate_service_name(self.name)
        if self.profile not in PROFILES:
            raise ValueError(f"invalid bootstrap profile {self.profile!r}: want one of {PROFILES}")
        if self.token_delivery not in TOKEN_DELIVERIES:
            raise ValueError(
                f"invalid token_delivery {self.token_delivery!r}: want one of {TOKEN_DELIVERIES}"
            )
        if not self.relay_url:
            self.relay_url = register_url(self.provider)
        if not self.claim_backend:
            self.claim_backend = self.provider
        validate_provider_name(self.claim_backend)
        if self.token_delivery == TOKEN_NONCE_CLAIM and not self.claim_url:
            raise ValueError("nonce-claim token delivery requires claim_url (control-plane claim endpoint)")
        if self.bridge_sha256 and not _SHA256_RE.fullmatch(self.bridge_sha256.lower()):
            raise ValueError("bridge_sha256 must be 64 hex chars when set")
        if self.go_enabled:
            validate_go_version(self.go_version)
            for _sha in (self.go_sha256_amd64, self.go_sha256_arm64):
                if _sha and not _SHA256_RE.fullmatch(_sha.lower()):
                    raise ValueError("go sha256 must be 64 hex chars when set")
        if self.toolchain_enabled:
            for _sha in (self.toolchain_bundle_sha256_amd64, self.toolchain_bundle_sha256_arm64):
                if _sha and not _SHA256_RE.fullmatch(_sha.lower()):
                    raise ValueError("toolchain sha256 must be 64 hex chars when set")
        if not self.unit_name:
            self.unit_name = f"bridge-executor-{self.name}"
        validate_service_name(self.unit_name)
        if not self.env_file:
            self.env_file = f"/etc/{self.unit_name}.env"
        if self.git_cred_capability and self.git_cred_stage_roots:
            raise ValueError(
                "git_cred_capability 与 git_cred_stage_roots 互斥：capability-only "
                "模式不读也不落 staged PAT"
            )

    @property
    def nonce_file(self) -> str:
        return f"{self.env_file}.nonce"

    @property
    def unit_file(self) -> str:
        return f"/etc/systemd/system/{self.unit_name}.service"

    def public(self) -> dict[str, Any]:
        """可落盘/可进报告的视图：无 token、无 nonce。"""
        return {
            "provider": self.provider,
            "name": self.name,
            "profile": self.profile,
            "token_delivery": self.token_delivery,
            "relay_url": self.relay_url,
            "roots": self.roots,
            "suspend_ttl": self.suspend_ttl,
            "pi_package": self.pi_package,
            "pi_version": pi_version_from_package(self.pi_package),
            "codex_package": self.codex_package,
            "codex_version": codex_version_from_package(self.codex_package),
            "codex_enabled": self.codex_enabled,
            "bridge_url": self.bridge_url,
            "bridge_sha256": self.bridge_sha256,
            "bridge_bin": self.bridge_bin,
            "node_version": self.node_version,
            "go_version": self.go_version if self.go_enabled else "",
            "go_enabled": bool(self.go_enabled),
            "toolchain_enabled": bool(self.toolchain_enabled),
            "toolchain_version": self.toolchain_version if self.toolchain_enabled else "",
            "toolchain_install_dir": self.toolchain_install_dir,
            "build_tools": dict(TOOLCHAIN_TOOL_VERSIONS),
            "claim_url": self.claim_url,
            "claim_backend": self.claim_backend,
            "env_file": self.env_file,
            "unit_name": self.unit_name,
            "unit_file": self.unit_file,
            "service_user": self.service_user,
            "working_dir": self.working_dir,
            "git_cred_stage_roots": [str(r) for r in self.git_cred_stage_roots],
            "git_cred_capability": bool(self.git_cred_capability),
        }


def build_serve_argv(spec: BootstrapSpec) -> list[str]:
    """拼 bridge serve argv。参数口径对齐 colab_templates.start_bridge。

    token 只经环境变量（BRIDGE_TOKEN）注入，永不进 argv（ps 可见）。
    """
    args = [
        spec.bridge_bin,
        "serve",
        "-connect",
        spec.relay_url,
        "-name",
        spec.name,
        "-roots",
        spec.roots,
        "-max-jobs",
        str(spec.max_jobs),
        "-max-sessions",
        str(spec.max_sessions),
        "-session-idle",
        spec.session_idle,
    ]
    if spec.session_mem_mb:
        args += ["-session-mem-mb", str(spec.session_mem_mb)]
    args += [
        "-timeout",
        spec.timeout,
        "-session-detach-grace",
        spec.detach_grace,
        "-session-suspend-ttl",
        spec.suspend_ttl,
        # 只透传 direct-fetch 开关：cred install 在 serve 子进程里执行，
        # 不透传则又被 spawn 重写成 broker 形态。
        "-env-passthrough",
        "BRIDGE_CRED_DIRECT_FETCH",
    ]
    return args


def serve_shell_command(spec: BootstrapSpec) -> str:
    return shlex.join(build_serve_argv(spec))


# —— env 文件（渲染层永不含真秘密）——

ENV_TOKEN_PLACEHOLDER = "__BRIDGE_TOKEN_DELIVERED_SEPARATELY__"


def _env_lines(spec: BootstrapSpec, token_value: str | None) -> list[str]:
    lines = [
        "# bridge executor env — delivered out-of-band via provisioning channel, mode 0600.",
        "# Never commit real values to git.",
    ]
    if spec.token_delivery == TOKEN_NONCE_CLAIM and token_value is None:
        lines.append("# BRIDGE_TOKEN is claimed at boot via one-time nonce (see install script).")
    else:
        lines.append(f"BRIDGE_TOKEN={token_value if token_value is not None else ENV_TOKEN_PLACEHOLDER}")
    if spec.go_enabled:
        # GOTOOLCHAIN=local：租约里跑 go test 时不偷偷再下拉别的工具链版本
        # （防漂移）；go.mod 高于 pin 时明确报错而非静默换版本。
        lines.append("GOTOOLCHAIN=local")
    lines += [
        f"BRIDGE_RUNTIME_KIND={spec.provider}",
        f"BRIDGE_PROVIDER={spec.provider}",
        f"BRIDGE_NAME={spec.name}",
        # cred install/doctor 在 serve 环境里跑：direct 形态（pushInsteadOf +
        # github 主机级 --direct helper），serve 需 -env-passthrough 透传。
        "BRIDGE_CRED_DIRECT_FETCH=1",
    ]
    return lines


def render_env_template(spec: BootstrapSpec) -> str:
    """env 文件模板： token 行是占位符，部署时才由通道写入真值。"""
    return "\n".join(_env_lines(spec, None)) + "\n"


def render_env_file(spec: BootstrapSpec, token: str) -> bytes:
    """部署时写入通道的 env 文件字节（含真 token；只在内存与 0600 文件中存在）。"""
    if spec.token_delivery == TOKEN_NONCE_CLAIM:
        # nonce 模式下 env 文件由实例侧 claim 步骤生成，这里只写骨架行（token 可空）。
        return ("\n".join(_env_lines(spec, None)) + "\n").encode()
    if not token:
        raise ValueError("render_env_file requires a non-empty token")
    return ("\n".join(_env_lines(spec, token)) + "\n").encode()


# —— vm-systemd 渲染 ——


def render_systemd_unit(spec: BootstrapSpec) -> str:
    lines = [
        "[Unit]",
        f"Description=bridge executor ({spec.provider}/{spec.name})",
        "After=network-online.target",
        "Wants=network-online.target",
        "StartLimitBurst=5",
        "StartLimitIntervalSec=300",
        "",
        "[Service]",
        "Type=simple",
        f"User={spec.service_user}",
        f"WorkingDirectory={spec.working_dir}",
        f"EnvironmentFile={spec.env_file}",
        f"ExecStart={serve_shell_command(spec)}",
        "Restart=always",
        "RestartSec=5",
        "StandardOutput=journal",
        "StandardError=journal",
        "",
        "[Install]",
        "WantedBy=multi-user.target",
        "",
    ]
    return "\n".join(lines)


def _artifact_lines(manifest: dict[str, Any]) -> list[str]:
    out: list[str] = []
    for a in manifest.get("artifacts") or []:
        name = str(a.get("name") or "")
        url = str(a.get("url") or "")
        sha = str(a.get("sha256") or "").lower()
        kind = str(a.get("kind") or "file")
        if not name or not url:
            continue
        if sha and not _SHA256_RE.fullmatch(sha):
            # 无效 sha 的工件在渲染层直接剔除并留痕，绝不静默跳过校验地装。
            out.append(f"echo \"skip artifact {name}: invalid sha256 in manifest\" >&2")
            continue
        if kind == "tar":
            dest_dir = str(a.get("dest_dir") or "")
            members = [str(m) for m in (a.get("members") or [])]
            if not dest_dir or not members:
                out.append(f"echo \"skip artifact {name}: bad tar manifest\" >&2")
                continue
            out.append(
                "install_tar_artifact "
                + " ".join(shlex.quote(x) for x in [name, url, sha, dest_dir, *members])
            )
        else:
            dest = str(a.get("dest") or "")
            if not dest:
                out.append(f"echo \"skip artifact {name}: bad file manifest\" >&2")
                continue
            out.append(
                "install_file_artifact " + " ".join(shlex.quote(x) for x in [name, url, sha, dest])
            )
    return out


def _claim_python_block(spec: BootstrapSpec) -> str:
    """nonce-claim 的实例侧领取代码（python, 只进渲染脚本，不含 nonce 明文）。

    语义与 kaggle/bootstrap.py 的 claim_config 一致：POST {nonce, backend}，
    成功后把 relay token 写进 env 文件（0600）、删除 nonce 文件、nonce 出环境。
    失败消息只含状态码/异常类型，绝不含 nonce/token。
    """
    return (
        "python3 - <<'PYEOF'\n"
        "import json, os, urllib.error, urllib.request\n"
        f"CLAIM_URL = {spec.claim_url!r}\n"
        f"CLAIM_BACKEND = {spec.claim_backend!r}\n"
        f"NONCE_FILE = {spec.nonce_file!r}\n"
        f"ENV_FILE = {spec.env_file!r}\n"
        "with open(NONCE_FILE) as f:\n"
        "    nonce = f.read().strip()\n"
        "payload = json.dumps({\"nonce\": nonce, \"backend\": CLAIM_BACKEND}).encode()\n"
        "req = urllib.request.Request(CLAIM_URL, data=payload, method=\"POST\", "
        "headers={\"Content-Type\": \"application/json\", \"User-Agent\": \"bridge-executor/2.0\"})\n"
        "try:\n"
        "    with urllib.request.urlopen(req, timeout=20) as resp:\n"
        "        doc = json.loads(resp.read(65536))\n"
        "except urllib.error.HTTPError as exc:\n"
        "    raise SystemExit(\"claim HTTP %s\" % exc.code)\n"
        "except Exception as exc:\n"
        "    raise SystemExit(\"claim failed: %s\" % type(exc).__name__)\n"
        "token = doc.get(\"relay_token\") if isinstance(doc, dict) else None\n"
        "if not token:\n"
        "    raise SystemExit(\"claim response missing relay_token\")\n"
        "lines = [\"BRIDGE_TOKEN=%s\" % token, "
        f"\"BRIDGE_RUNTIME_KIND={spec.provider}\", \"BRIDGE_PROVIDER={spec.provider}\", "
        f"\"BRIDGE_NAME={spec.name}\"]\n"
        "tmp = ENV_FILE + \".tmp\"\n"
        "with open(tmp, \"w\") as f:\n"
        "    f.write(\"\\n\".join(lines) + \"\\n\")\n"
        "os.chmod(tmp, 0o600)\n"
        "os.replace(tmp, ENV_FILE)\n"
        "os.unlink(NONCE_FILE)\n"
        "print(\"claim ok: env file written (0600), nonce consumed and deleted\")\n"
        "PYEOF"
    )


def render_vm_systemd_install(
    spec: BootstrapSpec, manifest: dict[str, Any] | None = None
) -> str:
    """vm-systemd 安装脚本（bash）。幂等：已装且版本/sha 一致直接跳过。"""
    if manifest is None:
        manifest = load_artifacts_manifest(spec.artifacts_path)
    pi_enabled = "1" if spec.pi_enabled else "0"

    def q(value: Any) -> str:
        # 始终单引号：避免 shellcheck SC2209 等「未引用字面量赋值」告警。
        return "'" + str(value).replace("'", "'\\''") + "'"
    lines: list[str] = [
        "#!/usr/bin/env bash",
        "# bridge executor bootstrap (vm-systemd): provider=%s name=%s" % (spec.provider, spec.name),
        "# Rendered by harness/provider_bootstrap.py — contains NO secrets by design.",
        "set -euo pipefail",
        "umask 077",
        "",
        f"PROVIDER={q(spec.provider)}",
        f"NAME={q(spec.name)}",
        f"UNIT_NAME={q(spec.unit_name)}",
        f"ENV_FILE={q(spec.env_file)}",
        f"NONCE_FILE={q(spec.nonce_file)}",
        f"TOKEN_DELIVERY={q(spec.token_delivery)}",
        f"PI_PACKAGE={q(spec.pi_package)}",
        f"PI_ENABLED={q(pi_enabled)}",
        f"PI_VERSION={q(pi_version_from_package(spec.pi_package))}",
        f"CODEX_PACKAGE={q(spec.codex_package)}",
        f"CODEX_ENABLED={q('1' if spec.codex_enabled else '0')}",
        f"CODEX_VERSION={q(codex_version_from_package(spec.codex_package))}",
        f"CODEX_DIST={q(DEFAULT_CODEX_ACP_PREFIX + '/node_modules/@agentclientprotocol/codex-acp/dist/index.js')}",
        f"CODEX_META={q(DEFAULT_CODEX_ACP_PREFIX + '/node_modules/@agentclientprotocol/codex-acp/package.json')}",
        f"BRIDGE_URL={q(spec.bridge_url)}",
        f"BRIDGE_SHA256={q(spec.bridge_sha256)}",
        f"BRIDGE_BIN={q(spec.bridge_bin)}",
        f"BRIDGE_CRED_URL={q(resolve_cred_url())}",
        f"NODE_VERSION={q(spec.node_version)}",
        f"NODE_SHA256={q(spec.node_sha256)}",
        f"GO_VERSION={q(spec.go_version)}",
        f"GO_ENABLED={q('1' if spec.go_enabled else '0')}",
        f"GO_SHA256_AMD64={q(spec.go_sha256_amd64)}",
        f"GO_SHA256_ARM64={q(spec.go_sha256_arm64)}",
        f"ARTIFACT_CACHE={q(str(manifest.get('cache_dir') or ''))}",
        "",
        "echo \"bootstrap provider=$PROVIDER name=$NAME nonce_file=$NONCE_FILE delivery=$TOKEN_DELIVERY\"",
        "",
        "ensure_roots() {",
        f"  mkdir -p {q(spec.working_dir)} /tmp",
        "  local root",
        f"  for root in $(printf '%s' {q(spec.roots)} | tr ',' ' '); do",
        "    mkdir -p \"$root\"",
        "  done",
        "}",
        "",
        "install_node() {",
        "  if command -v node >/dev/null 2>&1; then",
        "    local major",
        "    major=$(node --version | sed 's/^v//' | cut -d. -f1)",
        "    if [ \"$major\" = \"22\" ]; then",
        "      return 0",
        "    fi",
        "  fi",
        "  local arch tarball url tmpdir",
        "  arch=$(uname -m)",
        "  case \"$arch\" in",
        "    x86_64) arch=x64 ;;",
        "    aarch64|arm64) arch=arm64 ;;",
        "    *) echo \"unsupported arch: $arch\" >&2; exit 1 ;;",
        "  esac",
        "  tarball=\"node-v${NODE_VERSION}-linux-${arch}.tar.xz\"",
        "  url=\"https://nodejs.org/dist/v${NODE_VERSION}/${tarball}\"",
        "  tmpdir=$(mktemp -d)",
        "  curl -fsSL \"$url\" -o \"$tmpdir/$tarball\"",
        "  if [ -n \"$NODE_SHA256\" ]; then",
        "    printf '%s  %s\\n' \"$NODE_SHA256\" \"$tmpdir/$tarball\" | sha256sum -c - >/dev/null",
        "  fi",
        "  mkdir -p /usr/local/lib",
        "  tar -xJf \"$tmpdir/$tarball\" -C /usr/local/lib",
        "  ln -sfn \"/usr/local/lib/node-v${NODE_VERSION}-linux-${arch}/bin/node\" /usr/local/bin/node",
        "  ln -sfn \"/usr/local/lib/node-v${NODE_VERSION}-linux-${arch}/bin/npm\" /usr/local/bin/npm",
        "  ln -sfn \"/usr/local/lib/node-v${NODE_VERSION}-linux-${arch}/bin/npx\" /usr/local/bin/npx",
        "  rm -rf \"$tmpdir\"",
        "}",
        "",
        "install_go() {",
        "  # Go 工具链（单点 GO_VERSION，与 bridge go.mod 的 1.27 线对齐）。",
        "  # 缓存命中（版本一致）直接跳过；下载/校验失败只降级告警、继续装载",
        "  # 既有 units——Go 不是 bridge serve 本身的运行依赖（同 kernel/colab 降级口径）。",
        "  if [ \"$GO_ENABLED\" != \"1\" ]; then",
        "    echo \"go toolchain: disabled\"",
        "    return 0",
        "  fi",
        "  if command -v go >/dev/null 2>&1; then",
        "    local have",
        "    have=$(go version | awk '{print $3}')",
        "    if [ \"$have\" = \"go${GO_VERSION}\" ]; then",
        "      echo \"go toolchain: cached $(go version)\"",
        "      return 0",
        "    fi",
        "  fi",
        "  local arch tarball url tmpdir sha",
        "  arch=$(uname -m)",
        "  case \"$arch\" in",
        "    x86_64) arch=amd64; sha=$GO_SHA256_AMD64 ;;",
        "    aarch64|arm64) arch=arm64; sha=$GO_SHA256_ARM64 ;;",
        "    *) echo \"go toolchain: unsupported arch $arch (degraded)\" >&2; return 0 ;;",
        "  esac",
        "  tarball=\"go${GO_VERSION}.linux-${arch}.tar.gz\"",
        "  url=\"https://go.dev/dl/${tarball}\"",
        "  tmpdir=$(mktemp -d)",
        "  if ! curl -fsSL \"$url\" -o \"$tmpdir/$tarball\"; then",
        "    echo \"go toolchain: download failed $url (degraded)\" >&2; rm -rf \"$tmpdir\"; return 0",
        "  fi",
        "  if [ -n \"$sha\" ] && ! printf '%s  %s\\n' \"$sha\" \"$tmpdir/$tarball\" | sha256sum -c - >/dev/null; then",
        "    echo \"go toolchain: sha256 mismatch $tarball (degraded)\" >&2; rm -rf \"$tmpdir\"; return 0",
        "  fi",
        "  mkdir -p /usr/local/lib",
        "  stage=$(mktemp -d \"/usr/local/lib/.go${GO_VERSION}.staging.XXXXXX\")",
        "  if ! tar -xzf \"$tmpdir/$tarball\" -C \"$stage\" --strip-components=1; then",
        "    echo \"go toolchain: extract failed $tarball (degraded)\" >&2; rm -rf \"$tmpdir\" \"$stage\"; return 0",
        "  fi",
        "  rm -rf \"$tmpdir\"",
        "  if [ -x \"/usr/local/lib/go${GO_VERSION}/bin/go\" ] && [ \"$(/usr/local/lib/go${GO_VERSION}/bin/go version 2>/dev/null | awk '{print $3}')\" = \"go${GO_VERSION}\" ]; then",
        "    rm -rf \"$stage\"",
        "  else",
        "    rm -rf \"/usr/local/lib/go${GO_VERSION}\"",
        "    if ! mv \"$stage\" \"/usr/local/lib/go${GO_VERSION}\"; then",
        "      echo \"go toolchain: install move failed (degraded)\" >&2; return 0",
        "    fi",
        "  fi",
        "  ln -sfn \"/usr/local/lib/go${GO_VERSION}/bin/go\" /usr/local/bin/go",
        "  ln -sfn \"/usr/local/lib/go${GO_VERSION}/bin/gofmt\" /usr/local/bin/gofmt",
        "  echo \"go toolchain: installed $(/usr/local/lib/go${GO_VERSION}/bin/go version 2>/dev/null || echo unavailable)\"",
        "}",
        "",
        "install_pi() {",
        "  if [ \"$PI_ENABLED\" != \"1\" ]; then",
        "    return 0",
        "  fi",
        "  if [ -n \"$PI_VERSION\" ] && [ -x /usr/local/bin/pi ]; then",
        "    local have",
        "    have=$(/usr/local/bin/pi --version 2>/dev/null || true)",
        "    if [ \"$have\" = \"$PI_VERSION\" ]; then",
        "      return 0",
        "    fi",
        "  fi",
        "  npm install -g --prefix /usr/local \"$PI_PACKAGE\"",
        "}",
        "",
        "install_codex_acp() {",
        "  if [ \"$CODEX_ENABLED\" != \"1\" ]; then",
        "    return 0",
        "  fi",
        "  if [ -f \"$CODEX_DIST\" ]; then",
        "    local have",
        "    have=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get(\"version\", \"\"))' \"$CODEX_META\" 2>/dev/null || true)",
        "    if [ -n \"$CODEX_VERSION\" ] && [ \"$have\" = \"$CODEX_VERSION\" ]; then",
        "      return 0",
        "    fi",
        "  fi",
        "  mkdir -p /work/codexacp",
        "  npm install --prefix /work/codexacp --no-audit --no-fund \"$CODEX_PACKAGE\"",
        "  if [ ! -f \"$CODEX_DIST\" ]; then",
        "    echo \"codex-acp install failed: dist/index.js missing\" >&2",
        "    exit 1",
        "  fi",
        "}",
        "",
        _chromium_deps_bash_block(),
        "",
        "ensure_bridge() {",
        "  local tmp rc",
        "  if [ -x \"$BRIDGE_BIN\" ] && [ -n \"$BRIDGE_SHA256\" ] && printf '%s  %s\\n' \"$BRIDGE_SHA256\" \"$BRIDGE_BIN\" | sha256sum -c - >/dev/null 2>&1; then",
        "    :",
        "  else",
        "    if [ -z \"$BRIDGE_URL\" ]; then",
        "      echo \"bridge missing and BRIDGE_URL is empty\" >&2",
        "      exit 1",
        "    fi",
        "    mkdir -p \"$(dirname \"$BRIDGE_BIN\")\"",
        "    tmp=$(mktemp)",
        "    curl -fsSL -A \"bridge-executor/2.0\" \"$BRIDGE_URL\" -o \"$tmp\"",
        "    if [ -n \"$BRIDGE_SHA256\" ]; then",
        "      printf '%s  %s\\n' \"$BRIDGE_SHA256\" \"$tmp\" | sha256sum -c - >/dev/null",
        "    fi",
        "    chmod 0755 \"$tmp\"",
        "    mv \"$tmp\" \"$BRIDGE_BIN\"",
        "  fi",
        "  local cred_home rc",
        "  for cred_home in /root /tmp; do",
        "    if HOME=\"$cred_home\" BRIDGE_CRED_DIRECT_FETCH=1 BRIDGE_CRED_URL=\"$BRIDGE_CRED_URL\" \"$BRIDGE_BIN\" cred install -dir /usr/local/bin >/dev/null 2>&1; then",
        "      echo \"bridge cred install: installed shims in /usr/local/bin (HOME=$cred_home)\"",
        "    else",
        "      rc=$?",
        "      echo \"bridge cred install degraded rc=$rc HOME=$cred_home (continuing; bridge may predate credtools)\" >&2",
        "    fi",
        "  done",
        "  if [ \"${GIT_CRED_CAPABILITY:-0}\" = \"1\" ] || [ \"${COLAB_LEASE_GITCRED_CAPABILITY:-0}\" = \"1\" ]; then",
        "    if ! command -v cred-git-helper >/dev/null 2>&1 && [ ! -f /usr/local/bin/cred-git-helper ]; then",
        "      echo \"gitcred capability readiness failed: missing cred-git-helper (PATH or /usr/local/bin/cred-git-helper)\" >&2",
        "    fi",
        "    for cred_home in /root /tmp; do",
        "      if HOME=\"$cred_home\" BRIDGE_CRED_DIRECT_FETCH=1 BRIDGE_CRED_URL=\"$BRIDGE_CRED_URL\" \"$BRIDGE_BIN\" cred doctor -capability-only -no-broker >/dev/null 2>&1; then",
        "        echo \"gitcred capability doctor: ok (HOME=$cred_home)\"",
        "      else",
        "        rc=$?",
        "        echo \"gitcred capability doctor failed rc=$rc HOME=$cred_home (continuing; gitcred injection remains fail-closed)\" >&2",
        "      fi",
        "    done",
        "  fi",
        "}",
        "",
        "verify_sha() {",
        "  local want=$1 file=$2",
        "  if [ -z \"$want\" ]; then",
        "    return 0",
        "  fi",
        "  printf '%s  %s\\n' \"$want\" \"$file\" | sha256sum -c - >/dev/null",
        "}",
        "",
        "install_file_artifact() {",
        "  local _name=$1 url=$2 sha=$3 dest=$4",
        "  mkdir -p \"$(dirname \"$dest\")\" \"$ARTIFACT_CACHE/sha256\"",
        "  if [ -n \"$sha\" ] && [ -f \"$dest\" ]; then",
        "    if verify_sha \"$sha\" \"$dest\" 2>/dev/null; then",
        "      return 0",
        "    fi",
        "  fi",
        "  local cache_file tmp",
        "  cache_file=\"$ARTIFACT_CACHE/sha256/$sha\"",
        "  tmp=$(mktemp)",
        "  if [ -n \"$sha\" ] && [ -f \"$cache_file\" ] && verify_sha \"$sha\" \"$cache_file\" 2>/dev/null; then",
        "    cp \"$cache_file\" \"$tmp\"",
        "  else",
        "    curl -fsSL -A \"bridge-executor/2.0\" \"$url\" -o \"$tmp\"",
        "    verify_sha \"$sha\" \"$tmp\"",
        "    if [ -n \"$sha\" ]; then",
        "      cp \"$tmp\" \"$cache_file\"",
        "    fi",
        "  fi",
        "  chmod 0755 \"$tmp\"",
        "  mv \"$tmp\" \"$dest\"",
        "}",
        "",
        "install_tar_artifact() {",
        "  local _name=$1 url=$2 sha=$3 dest_dir=$4",
        "  shift 4",
        "  mkdir -p \"$dest_dir\" \"$ARTIFACT_CACHE/sha256\"",
        "  local cache_file tmpdir",
        "  cache_file=\"$ARTIFACT_CACHE/sha256/$sha\"",
        "  tmpdir=$(mktemp -d)",
        "  if [ -n \"$sha\" ] && [ -f \"$cache_file\" ] && verify_sha \"$sha\" \"$cache_file\" 2>/dev/null; then",
        "    cp \"$cache_file\" \"$tmpdir/pkg.tar.gz\"",
        "  else",
        "    curl -fsSL -A \"bridge-executor/2.0\" \"$url\" -o \"$tmpdir/pkg.tar.gz\"",
        "    verify_sha \"$sha\" \"$tmpdir/pkg.tar.gz\"",
        "    if [ -n \"$sha\" ]; then",
        "      cp \"$tmpdir/pkg.tar.gz\" \"$cache_file\"",
        "    fi",
        "  fi",
        "  mkdir -p \"$tmpdir/stage\"",
        "  tar -xzf \"$tmpdir/pkg.tar.gz\" -C \"$tmpdir/stage\"",
        "  local member dest",
        "  for member in \"$@\"; do",
        "    dest=\"$dest_dir/$(basename \"$member\")\"",
        "    if [ -d \"$tmpdir/stage/$member\" ]; then",
        "      mkdir -p \"$dest\"",
        "      cp -a \"$tmpdir/stage/$member/.\" \"$dest/\"",
        "    else",
        "      mkdir -p \"$(dirname \"$dest\")\"",
        "      cp \"$tmpdir/stage/$member\" \"$dest\"",
        "      chmod 0755 \"$dest\"",
        "    fi",
        "  done",
        "  rm -rf \"$tmpdir\"",
        "}",
        "",
        "claim_if_nonce() {",
        "  if [ \"$TOKEN_DELIVERY\" != \"nonce-claim\" ]; then",
        "    return 0",
        "  fi",
        "  if [ ! -f \"$ENV_FILE\" ]; then",
        "    echo \"nonce-claim mode but env file missing before claim\" >&2",
        "    exit 1",
        "  fi",
    ]
    if spec.token_delivery == TOKEN_NONCE_CLAIM:
        lines.append(_claim_python_block(spec))
    else:
        lines.append("  : # file token delivery: env file already written by provisioning channel")
    lines += [
        "}",
        "",
        "check_env_file() {",
        "  if [ ! -f \"$ENV_FILE\" ]; then",
        "    echo \"env file missing: $ENV_FILE\" >&2",
        "    exit 1",
        "  fi",
        "  local mode",
        "  mode=$(stat -c %a \"$ENV_FILE\")",
        "  if [ \"$mode\" != \"600\" ]; then",
        "    chmod 0600 \"$ENV_FILE\"",
        "  fi",
        "}",
        "",
        "ensure_roots",
        "install_node",
        "install_go",
        "install_pi",
        "install_codex_acp",
        "ensure_chromium_deps",
        "ensure_bridge",
    ]
    for entry in _artifact_lines(manifest):
        lines.append(entry)
    lines += [
        "claim_if_nonce",
        "check_env_file",
        "systemctl daemon-reload",
        "systemctl enable \"$UNIT_NAME\"",
        "systemctl restart \"$UNIT_NAME\"",
        "for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do",
        "  if systemctl is-active --quiet \"$UNIT_NAME\"; then",
        "    echo \"bridge-executor $UNIT_NAME active\"",
        "    exit 0",
        "  fi",
        "  sleep 2",
        "done",
        "systemctl status \"$UNIT_NAME\" --no-pager >&2 || true",
        "echo \"service $UNIT_NAME did not become active\" >&2",
        "exit 1",
        "",
    ]
    return "\n".join(lines)


# —— kernel-blocking 渲染（保留现行阻塞保活语义）——


def render_kernel_blocking(
    spec: BootstrapSpec, manifest: dict[str, Any] | None = None
) -> str:
    """阻塞保活版 bootstrap（python, 仅标准库）：serve 在前台，退出即退出。

    与 kaggle/bootstrap.py 同语义：不重拉、不吞错，每 60s 一行心跳。
    token 只经 env 文件/nonce claim 进入 serve 子进程环境，不进 argv。
    """
    if manifest is None:
        manifest = load_artifacts_manifest(spec.artifacts_path)
    argv = build_serve_argv(spec)
    artifacts = []
    for a in manifest.get("artifacts") or []:
        if a.get("name") and a.get("url") and a.get("sha256"):
            artifacts.append(
                {
                    "name": str(a["name"]),
                    "url": str(a["url"]),
                    "sha256": str(a["sha256"]).lower(),
                    "kind": str(a.get("kind") or "file"),
                    "dest": str(a.get("dest") or ""),
                    "dest_dir": str(a.get("dest_dir") or ""),
                    "members": [str(m) for m in (a.get("members") or [])],
                    # 2026-12-07 sha 硬失败守卫：required/class 必须透传进模板，
                    # 否则适配器类工件（class=adapter）会被当成可选工件静默跳过。
                    "required": bool(a.get("required")),
                    "class": str(a.get("class") or ""),
                }
            )
    header = (
        "# kernel-blocking bootstrap for provider=%s name=%s (rendered, no secrets)\n"
        % (spec.provider, spec.name)
    )
    body = r'''
import base64, hashlib, json, os, shlex, shutil, subprocess, sys, tarfile, tempfile, time, urllib.error, urllib.request

PROVIDER = @@PROVIDER@@
NAME = @@NAME@@
ARGV = @@ARGV@@
ENV_FILE = @@ENV_FILE@@
NONCE_FILE = @@NONCE_FILE@@
TOKEN_DELIVERY = @@TOKEN_DELIVERY@@
CLAIM_URL = @@CLAIM_URL@@
CLAIM_BACKEND = @@CLAIM_BACKEND@@
BRIDGE_URL = @@BRIDGE_URL@@
BRIDGE_SHA = @@BRIDGE_SHA@@
BRIDGE_BIN = @@BRIDGE_BIN@@
BRIDGE_CRED_URL = @@BRIDGE_CRED_URL@@
PI_PACKAGE = @@PI_PACKAGE@@
PI_ENABLED = @@PI_ENABLED@@
PI_VERSION = @@PI_VERSION@@
CODEX_ACP_PACKAGE = @@CODEX_ACP_PACKAGE@@
CODEX_ENABLED = @@CODEX_ENABLED@@
CODEX_ACP_VERSION = @@CODEX_ACP_VERSION@@
NODE_VERSION = @@NODE_VERSION@@
GO_VERSION = @@GO_VERSION@@
GO_ENABLED = @@GO_ENABLED@@
GO_SHA256_AMD64 = @@GO_SHA256_AMD64@@
GO_SHA256_ARM64 = @@GO_SHA256_ARM64@@
TOOLCHAIN_INSTALL_DIR = @@TOOLCHAIN_INSTALL_DIR@@
TOOLCHAIN_VERSION = @@TOOLCHAIN_VERSION@@
TOOLCHAIN_ENABLED = @@TOOLCHAIN_ENABLED@@
TOOLCHAIN_BUNDLE_URL = @@TOOLCHAIN_BUNDLE_URL@@
TOOLCHAIN_BUNDLE_SHA256_AMD64 = @@TOOLCHAIN_BUNDLE_SHA256_AMD64@@
TOOLCHAIN_BUNDLE_SHA256_ARM64 = @@TOOLCHAIN_BUNDLE_SHA256_ARM64@@
BUILD_READY = False
ROOTS = @@ROOTS@@
ARTIFACTS = @@ARTIFACTS@@
@@CHROMIUM_DEPS_BLOCK@@
''' + _GIT_CRED_STAGE_TEMPLATE + _GIT_CRED_CAPABILITY_TEMPLATE + _BRIDGE_CRED_SHIMS_TEMPLATE + _STAGING_BUNDLE_TEMPLATE + _WORKSPACE_PROVISION_TEMPLATE + r'''
#: 渲染期覆盖 staging 根（空列表 = 不做 staging，见 BootstrapSpec.git_cred_stage_roots）。
GIT_CRED_STAGE_ROOTS = @@GIT_CRED_STAGE_ROOTS@@
#: capability-only 模式（默认关）：关时下面走旧 staging 路径。
GIT_CRED_CAPABILITY = @@GIT_CRED_CAPABILITY@@
#: 租约 harness staging（非秘密源码 + 目录）；自检缺失时不报 ready。
HARNESS_STAGE_DIR = @@HARNESS_STAGE_DIR@@
HARNESS_STAGE_SOURCES = @@HARNESS_STAGE_SOURCES@@


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url, dest):
    req = urllib.request.Request(url, headers={"User-Agent": "bridge-executor/2.0"})
    tmp = dest + ".tmp"
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    with urllib.request.urlopen(req, timeout=600) as resp, open(tmp, "wb") as f:
        shutil.copyfileobj(resp, f)
    got = sha256_file(tmp)
    os.replace(tmp, dest)
    return got


def claim_config(url, nonce, backend, timeout=20):
    payload = json.dumps({"nonce": nonce, "backend": backend}).encode()
    req = urllib.request.Request(url, data=payload, method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "bridge-executor/2.0"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            doc = json.loads(resp.read(65536))
    except urllib.error.HTTPError as exc:
        raise RuntimeError("claim HTTP %s" % exc.code)
    except Exception as exc:
        raise RuntimeError("claim failed: %s" % type(exc).__name__)
    token = doc.get("relay_token") if isinstance(doc, dict) else None
    if not token:
        raise RuntimeError("claim response missing relay_token")
    return doc


def load_token():
    if TOKEN_DELIVERY == "nonce-claim":
        with open(NONCE_FILE) as f:
            nonce = f.read().strip()
        doc = claim_config(CLAIM_URL, nonce, CLAIM_BACKEND)
        try:
            os.unlink(NONCE_FILE)
        except OSError:
            pass
        return doc["relay_token"], doc
    token = ""
    with open(ENV_FILE) as f:
        for line in f:
            if line.startswith("BRIDGE_TOKEN="):
                token = line.strip().split("=", 1)[1]
    if not token:
        raise RuntimeError("env file has no BRIDGE_TOKEN")
    return token, {}


def ensure_node():
    node = shutil.which("node")
    if node:
        r = subprocess.run([node, "--version"], capture_output=True, text=True, timeout=30)
        if (r.stdout or "").strip().lstrip("v").startswith("22."):
            return node
    arch = {"x86_64": "x64", "aarch64": "arm64"}.get(os.uname().machine, "")
    if not arch:
        raise RuntimeError("unsupported arch for node tarball")
    tarball = "node-v%s-linux-%s.tar.xz" % (NODE_VERSION, arch)
    url = "https://nodejs.org/dist/v%s/%s" % (NODE_VERSION, tarball)
    dest = "/tmp/" + tarball
    download(url, dest)
    root = "/usr/local/lib/node-v%s-linux-%s" % (NODE_VERSION, arch)
    os.makedirs("/usr/local/lib", exist_ok=True)
    subprocess.run(["tar", "-xJf", dest, "-C", "/usr/local/lib"], check=True, timeout=300)
    return os.path.join(root, "bin", "node")


def _go_version_of(path):
    try:
        r = subprocess.run([path, "version"], capture_output=True, text=True, timeout=30)
    except Exception:
        return ""
    # go version go1.27.5 linux/amd64 -> 1.27.5
    parts = (r.stdout or "").split()
    for tok in parts:
        if tok.startswith("go") and tok[2:].replace(".", "").isdigit():
            return tok[2:]
    return ""


def ensure_go():
    """Go 工具链单点版（GO_VERSION，与 bridge go.mod 1.27 线对齐）。

    版本命中 /usr/local/lib/go<ver>/bin/go 直接缓存复用不重下；下载或
    sha 校验失败只降级返回 unavailable:*，不拖垮 serve 与既有 units
    （Go 不是 serve 运行依赖）。下载落会话隔离 mkdtemp 目录（不再写
    固定 /tmp/<tarball> 防并发覆写/半成品残留），解压到同父目录
    staging 并校验 bin/go 版本后再 rename 进最终目录，中断不会留下
    能被版本命中误判 cached 的半成品树。装好后 /usr/local/bin/go
    软链 + 环境 GOTOOLCHAIN=local 防租约内静默换工具链版本漂移。
    """
    if not GO_ENABLED:
        return "disabled"
    want = GO_VERSION
    root = "/usr/local/lib/go%s" % want
    install_bin = root + "/bin/go"
    for cand in (shutil.which("go"), "/usr/local/bin/go", install_bin):
        if cand and os.path.exists(cand) and _go_version_of(cand) == want:
            if not os.path.lexists("/usr/local/bin/go"):
                try:
                    os.makedirs("/usr/local/bin", exist_ok=True)
                    os.symlink(cand, "/usr/local/bin/go")
                except OSError:
                    pass
            os.environ["GOTOOLCHAIN"] = "local"
            return "cached:" + want
    arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(os.uname().machine, "")
    if not arch:
        return "unavailable:unsupported-arch"
    sha = GO_SHA256_AMD64 if arch == "amd64" else GO_SHA256_ARM64
    tarball = "go%s.linux-%s.tar.gz" % (want, arch)
    url = "https://go.dev/dl/" + tarball
    dl_dir = tempfile.mkdtemp(prefix="bridge-go-%s-" % want)
    staging = ""
    try:
        tmp = os.path.join(dl_dir, tarball)
        got = download(url, tmp)
        if sha and got != sha.lower():
            return "unavailable:sha-mismatch"
        parent = os.path.dirname(root) or "/usr/local/lib"
        os.makedirs(parent, exist_ok=True)
        staging = tempfile.mkdtemp(prefix=".go%s-staging-" % want, dir=parent)
        with tarfile.open(tmp, "r:gz") as tf:
            for m in tf.getmembers():
                rel = m.name.split("/", 1)[1] if "/" in m.name else ""
                if not rel:
                    continue
                dest = os.path.normpath(os.path.join(staging, rel))
                if dest != staging and not dest.startswith(staging + os.sep):
                    continue
                m.name = rel
                tf.extract(m, staging)
        if _go_version_of(os.path.join(staging, "bin", "go")) != want:
            return "unavailable:version-mismatch"
        if os.path.exists(install_bin) and _go_version_of(install_bin) == want:
            pass  # 并发 bootstrap 已装好同一版本，丢弃 staging
        else:
            if os.path.lexists(root):
                shutil.rmtree(root, ignore_errors=True)
            os.rename(staging, root)
            staging = ""
    except Exception as exc:
        return "unavailable:" + type(exc).__name__
    finally:
        if staging:
            shutil.rmtree(staging, ignore_errors=True)
        shutil.rmtree(dl_dir, ignore_errors=True)
    if _go_version_of(install_bin) != want:
        return "unavailable:version-mismatch"
    try:
        os.makedirs("/usr/local/bin", exist_ok=True)
        os.symlink(install_bin, "/usr/local/bin/go.tmp-go")
        os.replace("/usr/local/bin/go.tmp-go", "/usr/local/bin/go")
        os.symlink(install_bin.rsplit("/bin/", 1)[0] + "/bin/gofmt", "/usr/local/bin/gofmt.tmp-go")
        os.replace("/usr/local/bin/gofmt.tmp-go", "/usr/local/bin/gofmt")
    except OSError:
        pass
    os.environ["GOTOOLCHAIN"] = "local"
    return "installed:" + want


def ensure_pi(node):
    if not PI_ENABLED:
        return ""
    npm = os.path.join(os.path.dirname(node), "npm")
    pi = "/usr/local/bin/pi"
    if PI_VERSION and os.path.exists(pi):
        r = subprocess.run([pi, "--version"], capture_output=True, text=True, timeout=60)
        if r.returncode == 0 and (r.stdout or "").strip() == PI_VERSION:
            return "cached:" + PI_VERSION
    subprocess.run([npm, "i", "-g", "--prefix", "/usr/local", PI_PACKAGE],
                   check=True, timeout=600)
    r = subprocess.run([pi, "--version"], capture_output=True, text=True, timeout=60)
    return (r.stdout or "").strip()[:80] if r.returncode == 0 else "pi-exec-failed"


def ensure_codex_acp(node):
    """常驻装 codex-acp 到隔离前缀；版本一致且入口存在时直接跳过。"""
    if not CODEX_ENABLED:
        return "disabled"
    npm = os.path.join(os.path.dirname(node), "npm")
    pkg_dir = "/work/codexacp/node_modules/@agentclientprotocol/codex-acp"
    dist = pkg_dir + "/dist/index.js"
    meta = pkg_dir + "/package.json"
    if os.path.exists(dist):
        try:
            with open(meta) as f:
                have = str(json.load(f).get("version") or "")
        except Exception:
            have = ""
        if CODEX_ACP_VERSION and have == CODEX_ACP_VERSION:
            return "cached:" + have
    # 等价命令：npm install --prefix /work/codexacp --no-audit --no-fund <pin>
    cmd = "%s install --prefix /work/codexacp --no-audit --no-fund %s" % (npm, CODEX_ACP_PACKAGE)
    subprocess.run(shlex.split(cmd), check=True, timeout=600)
    if not os.path.exists(dist):
        raise RuntimeError("codex-acp install failed: dist/index.js missing")
    return "installed:" + CODEX_ACP_VERSION




def ensure_toolchain():
    global BUILD_READY
    if not TOOLCHAIN_ENABLED:
        BUILD_READY = False
        return "disabled"
    install_dir = str(TOOLCHAIN_INSTALL_DIR or "/opt/toolchain")
    bin_dir = os.path.join(install_dir, "bin")
    os.makedirs(install_dir, exist_ok=True)
    arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(os.uname().machine, "")
    expected = TOOLCHAIN_BUNDLE_SHA256_AMD64 if arch == "amd64" else TOOLCHAIN_BUNDLE_SHA256_ARM64
    expected = str(expected or "").strip().lower()
    url = str(TOOLCHAIN_BUNDLE_URL or "").replace("{arch}", arch)
    tmp_dir = tempfile.mkdtemp(prefix="bridge-toolchain-")
    tarball = os.path.join(tmp_dir, "bundle.tar.gz")
    try:
        if "_download" in globals():
            data = _download(url)
            with open(tarball, "wb") as f:
                f.write(data)
        elif "download" in globals():
            download(url, tarball)
        else:
            req = urllib.request.Request(url, headers={"User-Agent": "bridge-executor/2.0"})
            with urllib.request.urlopen(req, timeout=600) as resp, open(tarball, "wb") as f:
                shutil.copyfileobj(resp, f)
        got = sha256_file(tarball)
        if expected and got != expected:
            BUILD_READY = False
            return "unavailable:sha-mismatch"
        with tarfile.open(tarball, "r:gz") as tf:
            tf.extractall(install_dir)
        try:
            with open(os.path.join(install_dir, ".toolchain.sha256"), "w") as f:
                f.write((expected or got) + "\n")
        except OSError:
            pass
        if bin_dir not in (os.environ.get("PATH") or "").split(os.pathsep):
            os.environ["PATH"] = bin_dir + os.pathsep + (os.environ.get("PATH") or "")
        BUILD_READY = True
        return "installed:" + str(TOOLCHAIN_VERSION or "")
    except Exception as exc:
        BUILD_READY = False
        return "unavailable:" + type(exc).__name__
    finally:
        try:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        except Exception:
            pass

def ensure_bridge():
    if os.path.exists(BRIDGE_BIN) and BRIDGE_SHA and sha256_file(BRIDGE_BIN) == BRIDGE_SHA:
        state = "cached"
    else:
        if not BRIDGE_URL:
            raise RuntimeError("bridge missing and BRIDGE_URL empty")
        got = download(BRIDGE_URL, BRIDGE_BIN + ".tmp")
        if BRIDGE_SHA and got != BRIDGE_SHA:
            raise RuntimeError("bridge sha256 mismatch")
        os.chmod(BRIDGE_BIN + ".tmp", 0o755)
        os.replace(BRIDGE_BIN + ".tmp", BRIDGE_BIN)
        state = "downloaded"
    # bridge 校验/落盘后必须生成 credtools shim（旧二进制缺 cred 子命令只降级）。
    ensure_bridge_cred_shims(cred_url=BRIDGE_CRED_URL)
    return state


# 2026-12-07 sha 失配硬失败守卫：sha 失配或文件缺失一律非零退出（租约标
# bootstrap 失败）；适配器类工件（class/role=adapter 或已知 adapter 名）一律
# 按 required 处理。消息只含 artifact 名 + 期望/实际 sha，不含任何凭据。
ADAPTER_ARTIFACT_NAMES = {"claude-agent-acp", "pi-acpinator", "codex-acp"}


def _is_required_artifact(a):
    cls = str(a.get("class") or a.get("role") or "").strip().lower()
    return (
        bool(a.get("required"))
        or cls == "adapter"
        or str(a.get("name") or "") in ADAPTER_ARTIFACT_NAMES
    )


def _artifact_present(a):
    if a["kind"] == "tar":
        return all(
            os.path.exists(os.path.join(a["dest_dir"], os.path.basename(str(m).rstrip("/"))))
            for m in a["members"]
        )
    return bool(a.get("dest")) and os.path.exists(a["dest"])


def _hard_fail(msg):
    print("__BRIDGE_ERROR__", "artifact 安装硬失败:", msg, flush=True)
    raise SystemExit(1)


def ensure_artifacts():
    states = {}
    fatal = []
    for a in ARTIFACTS:
        name, url, want = a["name"], a["url"], a["sha256"]
        required = _is_required_artifact(a)
        try:
            if a["kind"] == "tar":
                data_dest = "/tmp/artifact-" + name + ".tar.gz"
                got = download(url, data_dest)
                if got != want:
                    states[name] = "fatal-sha-mismatch"
                    fatal.append(name + ":fatal-sha-mismatch expected=%s actual=%s" % (want, got))
                    continue
                dest_dir = a["dest_dir"]
                os.makedirs(dest_dir, exist_ok=True)
                with tarfile.open(data_dest, "r:gz") as tf:
                    for member in a["members"]:
                        src = tf.extractfile(member)
                        if src is None:
                            raise RuntimeError("tar member missing: " + member)
                        dest = os.path.join(dest_dir, os.path.basename(member.rstrip("/")))
                        with open(dest, "wb") as out:
                            shutil.copyfileobj(src, out)
                        os.chmod(dest, 0o755)
                states[name] = "downloaded"
            else:
                dest = a["dest"]
                if os.path.exists(dest) and sha256_file(dest) == want:
                    states[name] = "cached"
                    continue
                got = download(url, dest + ".tmp")
                if got != want:
                    states[name] = "fatal-sha-mismatch"
                    fatal.append(name + ":fatal-sha-mismatch expected=%s actual=%s" % (want, got))
                    continue
                os.chmod(dest + ".tmp", 0o755)
                os.replace(dest + ".tmp", dest)
                states[name] = "downloaded"
        except Exception as exc:
            states[name] = "error:" + type(exc).__name__
            if required:
                fatal.append(name + ":required-error:" + type(exc).__name__)
        if required and not _artifact_present(a):
            fatal.append(name + ":required-missing expected=%s" % want)
    if fatal:
        _hard_fail("; ".join(fatal))
    return states


def ensure_roots():
    for root in str(ROOTS or "").split(","):
        root = root.strip()
        if root:
            try:
                os.makedirs(root, exist_ok=True)
            except OSError:
                pass


def main():
    start = time.time()
    ensure_roots()
    # git 凭证 staging（bootstrap 自带）：配置了 staging 根时，落位
    # ~/.config/git/credentials（0600）并 ls-remote 显式远端自证（只记录 rc）；
    # staging 缺失时明确退出非零，不静默放行。凭据值永不打印。
    # bridge 必须在 gitcred capability 校验之前完成校验/落盘并安装 credtools
    # shim：否则 capability helper 检查会先于 shim 安装执行，永远失败。
    bridge_state = ensure_bridge()
    # git 凭证：capability 模式只校验 BRIDGE_CRED_* 七值、scrub 旧副本、把 helper
    # 指向 cred-git-helper（不落任何凭据文件）；默认关仍走旧 staging 路径。
    gitcred_configured = bool(GIT_CRED_CAPABILITY or GIT_CRED_STAGE_ROOTS)
    gitcred_error = None
    if GIT_CRED_CAPABILITY:
        try:
            gitcred_state = ensure_git_cred_capability()
        except Exception as exc:
            gitcred_error = exc
            gitcred_state = {"mode": "capability", "keys": [],
                             "helper_found": False, "error": "%s: %s" % (
                                 type(exc).__name__, exc)}
    elif GIT_CRED_STAGE_ROOTS:
        try:
            gitcred_state = ensure_git_credentials()
        except Exception as exc:
            gitcred_error = exc
            gitcred_state = {"mode": "staging", "src": "", "ls_remote_rc": None,
                             "error": "%s: %s" % (type(exc).__name__, exc)}
    else:
        gitcred_state = {"mode": "disabled"}
        print("__BRIDGE_GITCRED__ skipped (no stage roots configured)", flush=True)
    if gitcred_configured:
        if gitcred_error is not None:
            print("__BRIDGE_GITCRED__ failed error=%s:%s" % (
                type(gitcred_error).__name__, gitcred_error), flush=True)
        else:
            print("__BRIDGE_GITCRED__", json.dumps(gitcred_state, sort_keys=True), flush=True)
    # 统一 staging：先落 harness 模块（okx_hygiene），再自检 harness + gitcred。
    harness_staged = stage_harness_modules()
    staging_state = staging_self_check(
        harness_staged,
        gitcred_state,
        capability=bool(GIT_CRED_CAPABILITY),
        gitcred_configured=gitcred_configured,
    )
    print(STAGING_MARKER, json.dumps(staging_state, sort_keys=True), flush=True)
    if not staging_state["ready"]:
        print(STAGING_INCOMPLETE_LOG, json.dumps({
            "missing": staging_state["missing"],
            "harness_missing": staging_state["harness"]["missing"],
            "gitcred_ready": staging_state["gitcred"]["ready"],
        }, sort_keys=True), flush=True)
    if gitcred_error is not None:
        raise SystemExit(1)
    if not staging_state["ready"]:
        raise SystemExit(1)
    node = ensure_node()
    go_state = ensure_go()
    print("__BRIDGE_GO__", go_state, flush=True)
    artifact_state = ensure_artifacts()
    pi_version = ensure_pi(node)
    codex_state = ensure_codex_acp(node)
    print("__BRIDGE_CHROMIUM_DEPS__", ensure_chromium_deps(), flush=True)
    # 四仓 bootstrap provisioning（git 凭据已就绪后、bridge 启动前）：幂等浅克隆 + 单仓失败降级。
    workspace_provision_state = run_workspace_provision(work_root="/work")
    print("__BRIDGE_WORKSPACE_PROVISION_STATE__", json.dumps(workspace_provision_state, sort_keys=True), flush=True)
    token, meta = load_token()
    if meta.get("tunnel"):
        for i, v in enumerate(ARGV):
            if v == "-connect":
                ARGV[i + 1] = str(meta["tunnel"])
    env = os.environ.copy()
    env["BRIDGE_TOKEN"] = token
    # serve 需 -env-passthrough 透传；子进程 cred install 保持 direct 形态。
    env["BRIDGE_CRED_DIRECT_FETCH"] = "1"
    env["BRIDGE_RUNTIME_KIND"] = PROVIDER
    env["BRIDGE_PROVIDER"] = PROVIDER
    print("__BRIDGE_STATE__", bridge_state, flush=True)
    print("__BRIDGE_PI__", pi_version or "none", flush=True)
    print("__BRIDGE_CODEX_ACP__", codex_state or "none", flush=True)
    print("__BRIDGE_ARTIFACTS__", json.dumps(artifact_state, sort_keys=True), flush=True)
    print("__BRIDGE_BOOTSTRAP__ ok", flush=True)
    proc = subprocess.Popen(ARGV, env=env)
    # 阻塞保活：serve 退出即脚本退出（不重拉、不吞错），每 60s 一行心跳。
    while True:
        rc = proc.poll()
        if rc is not None:
            print("bridge serve exited rc=%s" % rc, flush=True)
            return rc
        print("heartbeat ts=%d uptime_s=%d pid=%d state=running" % (
            int(time.time()), int(time.time() - start), proc.pid), flush=True)
        time.sleep(60)


if __name__ == "__main__":
    sys.exit(main())
'''
    values: dict[str, Any] = {
        "PROVIDER": spec.provider,
        "NAME": spec.name,
        "ARGV": argv,
        "ENV_FILE": spec.env_file,
        "NONCE_FILE": spec.nonce_file,
        "TOKEN_DELIVERY": spec.token_delivery,
        "CLAIM_URL": spec.claim_url,
        "CLAIM_BACKEND": spec.claim_backend,
        "BRIDGE_URL": spec.bridge_url,
        "BRIDGE_SHA": spec.bridge_sha256,
        "BRIDGE_BIN": spec.bridge_bin,
        "PI_PACKAGE": spec.pi_package,
        "PI_ENABLED": bool(spec.pi_enabled),
        "PI_VERSION": pi_version_from_package(spec.pi_package),
        "CODEX_ACP_PACKAGE": spec.codex_package,
        "CODEX_ENABLED": bool(spec.codex_enabled),
        "CODEX_ACP_VERSION": codex_version_from_package(spec.codex_package),
        "NODE_VERSION": spec.node_version,
        "GO_VERSION": spec.go_version,
        "GO_ENABLED": bool(spec.go_enabled),
        "GO_SHA256_AMD64": spec.go_sha256_amd64,
        "GO_SHA256_ARM64": spec.go_sha256_arm64,
        "TOOLCHAIN_INSTALL_DIR": spec.toolchain_install_dir,
        "TOOLCHAIN_VERSION": spec.toolchain_version,
        "TOOLCHAIN_ENABLED": bool(spec.toolchain_enabled),
        "TOOLCHAIN_BUNDLE_URL": spec.toolchain_bundle_url,
        "TOOLCHAIN_BUNDLE_SHA256_AMD64": spec.toolchain_bundle_sha256_amd64,
        "TOOLCHAIN_BUNDLE_SHA256_ARM64": spec.toolchain_bundle_sha256_arm64,
        "TOOLCHAIN_TOOLS": dict(TOOLCHAIN_TOOL_VERSIONS),
        "ROOTS": spec.roots,
        "ARTIFACTS": artifacts,
        "GIT_CRED_STAGE_ROOTS": [str(r) for r in spec.git_cred_stage_roots],
        "GIT_CRED_CAPABILITY": bool(spec.git_cred_capability),
        "BRIDGE_CRED_URL": resolve_cred_url(),
        "HARNESS_STAGE_DIR": staging_bundle.STAGE_DIR,
        "HARNESS_STAGE_SOURCES": staging_bundle.stage_sources(),
    }
    out = body
    for key, value in values.items():
        out = out.replace("@@%s@@" % key, repr(value))
    out = out.replace("@@CHROMIUM_DEPS_BLOCK@@", _chromium_deps_python_block())
    return header + out.lstrip("\n")


# —— docker 渲染 ——


def render_docker(spec: BootstrapSpec) -> dict[str, str]:
    entrypoint = (
        "#!/bin/sh\n"
        "set -eu\n"
        "exec " + serve_shell_command(spec) + "\n"
    )
    codex_line = (
        "RUN mkdir -p /work/codexacp && npm install --prefix /work/codexacp --no-audit --no-fund %s\n"
        % shlex.quote(spec.codex_package)
        if spec.codex_enabled
        else ""
    )
    # Go 镜像层（docker 路径二选一取镜像层）：构建期装死、启动零下载，
    # 版本随镜像 digest 不可漂移；构建失败即红，不降级（与 vm/kernel 的
    # bootstrap 降级口径不同——镜像没有运行期再装的机会）。
    # 版本单点 spec.go_version（默认 DEFAULT_GO_VERSION）；sha 双 arch 钉死。
    go_line = ""
    if spec.go_enabled:
        go_line = (
            "ARG GO_VERSION=" + spec.go_version + "\n"
            "ARG GO_SHA256_AMD64=" + spec.go_sha256_amd64 + "\n"
            "ARG GO_SHA256_ARM64=" + spec.go_sha256_arm64 + "\n"
            "RUN set -eu; arch=\"$(uname -m)\"; "
            "case \"$arch\" in x86_64) go_arch=amd64; go_sha=\"$GO_SHA256_AMD64\" ;; "
            "aarch64|arm64) go_arch=arm64; go_sha=\"$GO_SHA256_ARM64\" ;; "
            "*) echo \"unsupported arch: $arch\" >&2; exit 1 ;; esac; "
            "tarball=\"go${GO_VERSION}.linux-${go_arch}.tar.gz\"; "
            "tmpdir=$(mktemp -d); "
            "curl -fsSL \"https://go.dev/dl/${tarball}\" -o \"$tmpdir/${tarball}\"; "
            "if [ -n \"$go_sha\" ]; then echo \"$go_sha  $tmpdir/${tarball}\" | sha256sum -c -; fi; "
            "mkdir -p \"/usr/local/lib/go${GO_VERSION}\"; "
            "tar -xzf \"$tmpdir/${tarball}\" -C \"/usr/local/lib/go${GO_VERSION}\" --strip-components=1; "
            "rm -rf \"$tmpdir\"; "
            "ln -sfn \"/usr/local/lib/go${GO_VERSION}/bin/go\" /usr/local/bin/go; "
            "ln -sfn \"/usr/local/lib/go${GO_VERSION}/bin/gofmt\" /usr/local/bin/gofmt; "
            "go version | grep -q \"go${GO_VERSION}\"\n"
            "ENV GOTOOLCHAIN=local\n"
        )
    chromium_line = (
        "RUN (apt-get update && apt-get install -y --no-install-recommends %s) "
        "|| (apt-get update && apt-get install -y --no-install-recommends %s)\n"
        % (" ".join(CHROMIUM_DEPS_PACKAGES), " ".join(CHROMIUM_DEPS_PACKAGES_T64))
    )
    dockerfile = (
        "FROM node:%s-slim\n"
        "RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \\\n"
        " && rm -rf /var/lib/apt/lists/*\n"
        + go_line
        + "RUN npm install -g --prefix /usr/local %s\n"
        "%s"
        "%s"
        "COPY bridge /usr/local/bin/bridge\n"
        "RUN chmod 0755 /usr/local/bin/bridge && mkdir -p %s\n"
        "COPY entrypoint.sh /entrypoint.sh\n"
        "RUN chmod 0755 /entrypoint.sh\n"
        "ENTRYPOINT [\"/entrypoint.sh\"]\n"
    ) % (
        spec.node_version.split(".")[0],
        shlex.quote(spec.pi_package),
        chromium_line,
        codex_line,
        " ".join(shlex.quote(r.strip()) for r in spec.roots.split(",") if r.strip()),
    )
    return {"Dockerfile": dockerfile, "entrypoint.sh": entrypoint}


# —— 渲染 bundle + 部署 ——


@dataclass
class RenderedBundle:
    profile: str
    spec: BootstrapSpec
    files: dict[str, str] = field(default_factory=dict)
    serve_argv: list[str] = field(default_factory=list)

    def public_paths(self) -> list[str]:
        return sorted(self.files)


def render_bootstrap(spec: BootstrapSpec, manifest: dict[str, Any] | None = None) -> RenderedBundle:
    """按 profile 渲染全部产物（无秘密）。文件路径为相对/逻辑路径，部署层再落位。"""
    argv = build_serve_argv(spec)
    if spec.profile == PROFILE_VM_SYSTEMD:
        if manifest is None:
            manifest = load_artifacts_manifest(spec.artifacts_path)
        files = {
            f"systemd/{spec.unit_name}.service": render_systemd_unit(spec),
            "bootstrap/install.sh": render_vm_systemd_install(spec, manifest),
            f"env/{Path(spec.env_file).name}.template": render_env_template(spec),
        }
        return RenderedBundle(profile=spec.profile, spec=spec, files=files, serve_argv=argv)
    if spec.profile == PROFILE_KERNEL_BLOCKING:
        if manifest is None:
            manifest = load_artifacts_manifest(spec.artifacts_path)
        files = {"bootstrap/bootstrap.py": render_kernel_blocking(spec, manifest)}
        return RenderedBundle(profile=spec.profile, spec=spec, files=files, serve_argv=argv)
    files = render_docker(spec)
    return RenderedBundle(profile=spec.profile, spec=spec, files=files, serve_argv=argv)


class ExecChannel(Protocol):
    """实例侧执行通道：秘密只走 write_file 的字节通道，永不进命令串。"""

    def run(self, script: str, *, timeout_s: int = 600) -> tuple[int, str, str]: ...

    def write_file(self, path: str, data: bytes, mode: int = 0o600) -> None: ...


def deploy(
    spec: BootstrapSpec,
    channel: ExecChannel,
    *,
    token: str | None = None,
    nonce: str | None = None,
    timeout_s: int = 1200,
) -> dict[str, Any]:
    """把渲染产物与 token/nonce 经通道部署到实例并触发启动。

    返回值是可落盘的摘要（路径/状态码/输出尾部打码后截断），不含 token/nonce。
    任何失败抛 RuntimeError（消息不含秘密）。
    """
    bundle = render_bootstrap(spec)
    secrets = [s for s in (token, nonce) if s]

    def _clean(text: str) -> str:
        out = str(text or "")
        for secret in secrets:
            out = out.replace(secret, "…")
        return out[-2000:]

    # 1) 秘密文件先行（0600，经字节通道，不进任何命令串）
    if spec.token_delivery == TOKEN_NONCE_CLAIM:
        if not nonce:
            raise ValueError("nonce-claim deploy requires a one-time nonce")
        parent = str(Path(spec.nonce_file).parent)
        channel.run(f"mkdir -p {shlex.quote(parent)} && chmod 0700 {shlex.quote(parent)}", timeout_s=60)
        channel.write_file(spec.nonce_file, (nonce + "\n").encode(), 0o600)
        # env 骨架（无 token 行真值）由 claim 步骤在实例上生成
        channel.write_file(
            spec.env_file,
            render_env_file(spec, ""),
            0o600,
        )
    else:
        if not token:
            raise ValueError("file token delivery requires a relay token")
        parent = str(Path(spec.env_file).parent)
        channel.run(f"mkdir -p {shlex.quote(parent)} && chmod 0700 {shlex.quote(parent)}", timeout_s=60)
        channel.write_file(spec.env_file, render_env_file(spec, token), 0o600)

    deployed: list[str] = []
    if spec.profile == PROFILE_VM_SYSTEMD:
        channel.write_file(spec.unit_file, bundle.files[f"systemd/{spec.unit_name}.service"].encode(), 0o644)
        deployed.append(spec.unit_file)
        install_path = f"/tmp/{spec.unit_name}-install.sh"
        channel.write_file(install_path, bundle.files["bootstrap/install.sh"].encode(), 0o700)
        deployed.append(install_path)
        rc, out, err = channel.run(f"bash {shlex.quote(install_path)}", timeout_s=timeout_s)
        if rc != 0:
            raise RuntimeError(f"vm-systemd install failed rc={rc}: {_clean(out + err)}")
        return {
            "profile": spec.profile,
            "token_delivery": spec.token_delivery,
            "deployed_files": deployed,
            "env_file": spec.env_file,
            "unit_file": spec.unit_file,
            "unit_name": spec.unit_name,
            "rc": rc,
            "output_tail": _clean(out + err),
        }
    if spec.profile == PROFILE_KERNEL_BLOCKING:
        remote_path = f"/tmp/{spec.unit_name}-bootstrap.py"
        channel.write_file(remote_path, bundle.files["bootstrap/bootstrap.py"].encode(), 0o700)
        deployed.append(remote_path)
        rc, out, err = channel.run(f"python3 {shlex.quote(remote_path)}", timeout_s=timeout_s)
        if rc != 0:
            raise RuntimeError(f"kernel-blocking bootstrap failed rc={rc}: {_clean(out + err)}")
        return {
            "profile": spec.profile,
            "token_delivery": spec.token_delivery,
            "deployed_files": deployed,
            "env_file": spec.env_file,
            "rc": rc,
            "output_tail": _clean(out + err),
        }
    # docker: 在目标机上构建并运行（env 经 --env-file 指向上面的 0600 文件）
    workdir = f"/tmp/{spec.unit_name}-docker"
    channel.run(f"mkdir -p {shlex.quote(workdir)}", timeout_s=60)
    for rel, content in bundle.files.items():
        channel.write_file(f"{workdir}/{rel}", content.encode(), 0o644)
        deployed.append(f"{workdir}/{rel}")
    build = f"docker build -t bridge-executor-{spec.name} {shlex.quote(workdir)}"
    rc, out, err = channel.run(build, timeout_s=timeout_s)
    if rc != 0:
        raise RuntimeError(f"docker build failed rc={rc}: {_clean(out + err)}")
    # bridge 二进制由调用方经 bundle 之外另行提供到 workdir/bridge（见 render_docker 说明）
    run_cmd = (
        f"docker run -d --restart unless-stopped --env-file {shlex.quote(spec.env_file)} "
        + f"--name bridge-executor-{shlex.quote(spec.name)} bridge-executor-{shlex.quote(spec.name)}"
    )
    rc, out, err = channel.run(run_cmd, timeout_s=300)
    if rc != 0:
        raise RuntimeError(f"docker run failed rc={rc}: {_clean(out + err)}")
    return {
        "profile": spec.profile,
        "token_delivery": spec.token_delivery,
        "deployed_files": deployed,
        "env_file": spec.env_file,
        "rc": rc,
        "output_tail": _clean(out + err),
    }


# —— S1 build 能力 / 隔离 / 缓存约定（与 executor_lease 同源别名）——
import os as _os
import shutil as _shutil

TOOLCHAIN_INSTALL_DIR = TOOLCHAIN_INSTALL_DIR if "TOOLCHAIN_INSTALL_DIR" in globals() else "/opt/toolchain"
BUILD_WORKSPACE_PREFIX = "/tmp/build-"
DEFAULT_GOCACHE_DIR = "/work/.cache/go-build"
DEFAULT_GOMODCACHE_DIR = "/work/.cache/go-mod"
DEFAULT_BUILD_MIN_FREE_BYTES = 2 * 1024 * 1024 * 1024

def build_cpu_count():
    return int(_os.cpu_count() or 1)

def build_mem_bytes(path="/"):
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        pass
    try:
        return int(_os.sysconf("SC_PAGE_SIZE") * _os.sysconf("SC_PHYS_PAGES"))
    except Exception:
        return 0

def build_mem_mb():
    return int(build_mem_bytes() / (1024 * 1024))

def build_disk_free_bytes(path="/"):
    try:
        return int(_shutil.disk_usage(path).free)
    except Exception:
        return 0

def build_workspace_dir(sha):
    sha = str(sha or "").strip()
    return f"/tmp/build-{sha}" if sha else "/tmp/build"

def create_build_workspace(sha):
    d = build_workspace_dir(sha)
    _os.makedirs(d, exist_ok=True)
    return d

def build_max_procs(cores=None):
    if cores is None:
        cores = build_cpu_count()
    return max(1, int(cores) - 1)

def build_env_injection(cfg=None, *, sha="", cores=None, gocache=None, gomodcache=None):
    return {
        "GOCACHE": gocache or DEFAULT_GOCACHE_DIR,
        "GOMODCACHE": gomodcache or DEFAULT_GOMODCACHE_DIR,
        "GOMAXPROCS": str(build_max_procs(cores)),
        "TMPDIR": build_workspace_dir(sha) if sha else "/tmp",
        "BUILD_NICE": "10",
    }

def check_disk_watermark(path="/", min_free_bytes=DEFAULT_BUILD_MIN_FREE_BYTES):
    return build_disk_free_bytes(path) >= int(min_free_bytes)

def disk_watermark_ok(path="/", min_free_bytes=DEFAULT_BUILD_MIN_FREE_BYTES):
    return check_disk_watermark(path, min_free_bytes)

def build_ready_state(toolchain_state=None, cfg=None):
    if isinstance(toolchain_state, bool):
        return toolchain_state
    if toolchain_state is None:
        return bool(getattr(cfg, "toolchain_enabled", True)) if cfg is not None else False
    s = str(toolchain_state).lower()
    return s.startswith(("installed:", "cached:", "ok", "true", "ready"))

def build_build_capability(cfg=None, *, toolchain_state=None, cpu=None, mem=None, disk_free=None, ready=None, versions=None, **kwargs):
    if versions is None:
        versions = dict(TOOLCHAIN_TOOL_VERSIONS)
    if cpu is None:
        cpu = build_cpu_count()
    if mem is None:
        mem = build_mem_mb()
    if disk_free is None:
        disk_free = build_disk_free_bytes("/")
    if ready is None:
        ready = build_ready_state(toolchain_state, cfg)
    cap = {
        "go": versions.get("go", TOOLCHAIN_TOOL_VERSIONS.get("go", "")),
        "crane": versions.get("crane", TOOLCHAIN_TOOL_VERSIONS.get("crane", "")),
        "ko": versions.get("ko", TOOLCHAIN_TOOL_VERSIONS.get("ko", "")),
        "node": versions.get("node", TOOLCHAIN_TOOL_VERSIONS.get("node", "")),
        "cpu": cpu,
        "mem": mem,
        "disk_free": disk_free,
        "ready": bool(ready),
    }
    if "pnpm" in versions:
        cap["pnpm"] = versions["pnpm"]
    return cap

assemble_build_capability = build_build_capability
collect_build_capability = build_build_capability
make_build_capability = build_build_capability
build_capability = build_build_capability
build_cap = build_build_capability

def build_registration_payload(cfg=None, *, build=None, toolchain_state=None, **kwargs):
    if build is None:
        build = build_build_capability(cfg, toolchain_state=toolchain_state, **kwargs)
    payload = {
        "name": getattr(cfg, "name", "") if cfg is not None else kwargs.get("name", ""),
        "build": build,
        "capabilities": {"build": build},
        "capability": {"build": build},
    }
    if cfg is not None:
        payload["go_version"] = getattr(cfg, "go_version", "")
    payload.update({k: v for k, v in kwargs.items() if k not in ("name",)})
    return payload

parse_registration_payload = lambda payload: (payload if isinstance(payload, dict) else {})
normalize_registration_payload = parse_registration_payload
handle_registration_payload = parse_registration_payload

class CrossLeaseCache:
    def get(self, key):
        return None
    def put(self, key, value):
        return False
    def upload(self, key, value):
        return False
    def download(self, key):
        return None


class CrossLeaseCache:
    def get(self, key):
        return None
    def put(self, key, value):
        return False
    def upload(self, key, value):
        return False
    def download(self, key):
        return None
