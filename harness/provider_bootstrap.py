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
DEFAULT_NODE_VERSION = "22.14.0"
DEFAULT_SUSPEND_TTL = "2h"
DEFAULT_ROOTS = "/work,/tmp"

#: provider 名须与 claim.NonceStore 的 backend 口径兼容（小写开头，≤32 位），
#: 这样 nonce-claim 模式可以直接用 provider 名签发/领取。
PROVIDER_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
#: 执行端名（进 serve -name 与 unit 名）：字母/数字/_/. /-，与 executor_lease 同口径。
SERVICE_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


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
    bridge_url: str = ""
    bridge_sha256: str = ""
    bridge_bin: str = "/usr/local/bin/bridge"
    node_version: str = DEFAULT_NODE_VERSION
    node_sha256: str = ""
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
        if not self.unit_name:
            self.unit_name = f"bridge-executor-{self.name}"
        validate_service_name(self.unit_name)
        if not self.env_file:
            self.env_file = f"/etc/{self.unit_name}.env"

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
            "bridge_url": self.bridge_url,
            "bridge_sha256": self.bridge_sha256,
            "bridge_bin": self.bridge_bin,
            "node_version": self.node_version,
            "claim_url": self.claim_url,
            "claim_backend": self.claim_backend,
            "env_file": self.env_file,
            "unit_name": self.unit_name,
            "unit_file": self.unit_file,
            "service_user": self.service_user,
            "working_dir": self.working_dir,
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
    lines += [
        f"BRIDGE_RUNTIME_KIND={spec.provider}",
        f"BRIDGE_PROVIDER={spec.provider}",
        f"BRIDGE_NAME={spec.name}",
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
        f"BRIDGE_URL={q(spec.bridge_url)}",
        f"BRIDGE_SHA256={q(spec.bridge_sha256)}",
        f"BRIDGE_BIN={q(spec.bridge_bin)}",
        f"NODE_VERSION={q(spec.node_version)}",
        f"NODE_SHA256={q(spec.node_sha256)}",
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
        "ensure_bridge() {",
        "  if [ -x \"$BRIDGE_BIN\" ] && [ -n \"$BRIDGE_SHA256\" ]; then",
        "    printf '%s  %s\\n' \"$BRIDGE_SHA256\" \"$BRIDGE_BIN\" | sha256sum -c - >/dev/null 2>&1 && return 0",
        "  fi",
        "  if [ -z \"$BRIDGE_URL\" ]; then",
        "    echo \"bridge missing and BRIDGE_URL is empty\" >&2",
        "    exit 1",
        "  fi",
        "  mkdir -p \"$(dirname \"$BRIDGE_BIN\")\"",
        "  local tmp",
        "  tmp=$(mktemp)",
        "  curl -fsSL -A \"bridge-executor/2.0\" \"$BRIDGE_URL\" -o \"$tmp\"",
        "  if [ -n \"$BRIDGE_SHA256\" ]; then",
        "    printf '%s  %s\\n' \"$BRIDGE_SHA256\" \"$tmp\" | sha256sum -c - >/dev/null",
        "  fi",
        "  chmod 0755 \"$tmp\"",
        "  mv \"$tmp\" \"$BRIDGE_BIN\"",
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
        "install_pi",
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
                }
            )
    header = (
        "# kernel-blocking bootstrap for provider=%s name=%s (rendered, no secrets)\n"
        % (spec.provider, spec.name)
    )
    body = r'''
import hashlib, json, os, shutil, subprocess, sys, tarfile, time, urllib.error, urllib.request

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
PI_PACKAGE = @@PI_PACKAGE@@
PI_ENABLED = @@PI_ENABLED@@
PI_VERSION = @@PI_VERSION@@
NODE_VERSION = @@NODE_VERSION@@
ROOTS = @@ROOTS@@
ARTIFACTS = @@ARTIFACTS@@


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


def ensure_bridge():
    if os.path.exists(BRIDGE_BIN) and BRIDGE_SHA and sha256_file(BRIDGE_BIN) == BRIDGE_SHA:
        return "cached"
    if not BRIDGE_URL:
        raise RuntimeError("bridge missing and BRIDGE_URL empty")
    got = download(BRIDGE_URL, BRIDGE_BIN + ".tmp")
    if BRIDGE_SHA and got != BRIDGE_SHA:
        raise RuntimeError("bridge sha256 mismatch")
    os.chmod(BRIDGE_BIN + ".tmp", 0o755)
    os.replace(BRIDGE_BIN + ".tmp", BRIDGE_BIN)
    return "downloaded"


def ensure_artifacts():
    states = {}
    for a in ARTIFACTS:
        name, url, want = a["name"], a["url"], a["sha256"]
        try:
            if a["kind"] == "tar":
                data_dest = "/tmp/artifact-" + name + ".tar.gz"
                got = download(url, data_dest)
                if got != want:
                    states[name] = "sha-mismatch"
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
                    states[name] = "sha-mismatch"
                    continue
                os.chmod(dest + ".tmp", 0o755)
                os.replace(dest + ".tmp", dest)
                states[name] = "downloaded"
        except Exception as exc:
            states[name] = "error:" + type(exc).__name__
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
    node = ensure_node()
    artifact_state = ensure_artifacts()
    bridge_state = ensure_bridge()
    pi_version = ensure_pi(node)
    token, meta = load_token()
    if meta.get("tunnel"):
        for i, v in enumerate(ARGV):
            if v == "-connect":
                ARGV[i + 1] = str(meta["tunnel"])
    env = os.environ.copy()
    env["BRIDGE_TOKEN"] = token
    env["BRIDGE_RUNTIME_KIND"] = PROVIDER
    env["BRIDGE_PROVIDER"] = PROVIDER
    print("__BRIDGE_STATE__", bridge_state, flush=True)
    print("__BRIDGE_PI__", pi_version or "none", flush=True)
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
        "NODE_VERSION": spec.node_version,
        "ROOTS": spec.roots,
        "ARTIFACTS": artifacts,
    }
    out = body
    for key, value in values.items():
        out = out.replace("@@%s@@" % key, repr(value))
    return header + out.lstrip("\n")


# —— docker 渲染 ——


def render_docker(spec: BootstrapSpec) -> dict[str, str]:
    entrypoint = (
        "#!/bin/sh\n"
        "set -eu\n"
        "exec " + serve_shell_command(spec) + "\n"
    )
    dockerfile = (
        "FROM node:%s-slim\n"
        "RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \\\n"
        " && rm -rf /var/lib/apt/lists/*\n"
        "RUN npm install -g --prefix /usr/local %s\n"
        "COPY bridge /usr/local/bin/bridge\n"
        "RUN chmod 0755 /usr/local/bin/bridge && mkdir -p %s\n"
        "COPY entrypoint.sh /entrypoint.sh\n"
        "RUN chmod 0755 /entrypoint.sh\n"
        "ENTRYPOINT [\"/entrypoint.sh\"]\n"
    ) % (
        spec.node_version.split(".")[0],
        shlex.quote(spec.pi_package),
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
