#!/usr/bin/env python3
"""Kaggle 执行端 bootstrap（P0 探针；单文件、仅标准库）。

复用 Colab 的 bootstrap 逻辑（``harness/colab_templates.py::_BOOTSTRAP_TEMPLATE``），
差异按实施方案 §3.2：

1. ``/work`` 不可写 → ``/kaggle/working/work``，并把 ``/work`` 软链过去；
   roots 保持 ``/work`` 不变（控制面 path_map 依赖它）。
2. Kaggle 镜像没有 ``/tools/node/bin`` 且通常不带 node → 下载官方 tarball 到
   ``/usr/local/lib/node-v<ver>``，再 symlink 到 ``/usr/local/bin``。
3. 给 ``bridge serve`` 注入 ``BRIDGE_RUNTIME_KIND=kaggle`` 与
   ``BRIDGE_LEASE_EXPIRES_AT=start+12h``（可用 ``BRIDGE_LEASE_TTL_S`` 覆盖）。
4. ``bridge serve`` 退出即脚本退出（不重拉、不吞错），每 60s 打印一行心跳，
   便于验证 batch 不被“20 分钟交互 idle”规则误杀。

nonce 配置来源（按优先级）
--------------------------
1. **environment**：``BRIDGE_CLAIM_URL`` 与 ``BRIDGE_CLAIM_NONCE`` 必须成对提供。
2. **Kaggle secrets**：通过 ``UserSecretsClient`` 读取同名 secret；backend 可选，默认 ``kaggle``。
3. **私有 dataset**：扫描 ``/kaggle/input/<dataset-slug>/bridge-claim.json``，要求文档
   精确包含 ``claim_url``、``claim_backend``、``lease_id``、``nonce`` 四字段。

这是三源 claim 契约：nonce 只能单次使用，并受 TTL 约束。claim 成功后 relay token
只经 claim 响应处理进入 ``serve`` 子进程环境，永不写入 dataset 或 kernel 代码；不打印、
不落盘、不进入 argv。不存在独立 relay-token 读取旁路。

约定输出的证据行（控制面解析用）::

    __KAGGLE_BOOTSTRAP__ ok
    __KAGGLE_TOKEN__ source=dataset:... len=64
    __BRIDGE_PID__ 1234
    __BRIDGE_NODE__ 22.23.4
    __BRIDGE_PI__ 1.8.0
    __BRIDGE_STATE__ downloaded
    __BRIDGE_ARTIFACTS__ {...}
    __BRIDGE_LEASE__ {"kind":"kaggle","id":"...","expires_at":...}
    heartbeat ts=... uptime_s=60 pid=1234 rss_mb=42 state=running

用法：把这个文件作为 script kernel 的 ``script.py`` 直接运行。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request

# —— 可覆盖配置（env 优先，均非秘密）——
BRIDGE_BIN = os.environ.get("BRIDGE_BIN", "/usr/local/bin/bridge")
BRIDGE_URL = os.environ.get("BRIDGE_URL", "")
BRIDGE_SHA256 = os.environ.get("BRIDGE_SHA256", "").lower()
RELAY_URL = os.environ.get(
    "BRIDGE_RELAY_URL", "wss://kaggle-relay.stickland.top/v1/tunnel/register"
)
NAME = os.environ.get("BRIDGE_NAME", "kaggle")
ROOTS = os.environ.get("BRIDGE_ROOTS", "/work,/tmp,/kaggle/working")
MAX_JOBS = int(os.environ.get("BRIDGE_MAX_JOBS", "2"))
MAX_SESSIONS = int(os.environ.get("BRIDGE_MAX_SESSIONS", "2"))
SESSION_MEM_MB = int(os.environ.get("BRIDGE_SESSION_MEM_MB", "0"))
SESSION_IDLE = os.environ.get("BRIDGE_SESSION_IDLE", "45m")
TIMEOUT = os.environ.get("BRIDGE_TIMEOUT", "1h")
DETACH_GRACE = os.environ.get("BRIDGE_SESSION_DETACH_GRACE", "90s")
SUSPEND_TTL = os.environ.get("BRIDGE_SESSION_SUSPEND_TTL", "2h")
LOG = os.environ.get("BRIDGE_LOG", "/tmp/bridge-serve.log")
PIDFILE = os.environ.get("BRIDGE_PIDFILE", "/tmp/bridge-kaggle.pid")
PI_PACKAGE = os.environ.get("BRIDGE_PI_PACKAGE", "@earendil-works/pi-coding-agent@1.8.0")
PI_ENABLED = os.environ.get("BRIDGE_PI", "1") not in ("0", "false", "off", "no")
LEASE_TTL_S = int(float(os.environ.get("BRIDGE_LEASE_TTL_S", str(12 * 3600))))
NODE_VERSION = os.environ.get("BRIDGE_NODE_VERSION", "22.23.4")
NODE_SHA256 = os.environ.get("BRIDGE_NODE_SHA256", "").lower()
NODE_MIN = (22, 19)
HEARTBEAT_S = int(float(os.environ.get("BRIDGE_HEARTBEAT_S", "60")))

#: nonce 领取：环境变量、Kaggle secrets、私有 dataset，按此顺序尝试。
CLAIM_URL = os.environ.get("BRIDGE_CLAIM_URL", "")
CLAIM_NONCE = os.environ.get("BRIDGE_CLAIM_NONCE", "")
CLAIM_BACKEND = os.environ.get("BRIDGE_CLAIM_BACKEND", "kaggle")
CLAIM_DATASET_GLOB = os.environ.get(
    "BRIDGE_CLAIM_DATASET_GLOB", "/kaggle/input/*/bridge-claim.json"
)


def _env_float(names, default: float) -> float:
    for name in names:
        raw = os.environ.get(name, "")
        if raw:
            try:
                return float(raw)
            except (TypeError, ValueError):
                return float(default)
    return float(default)


#: dataset 通道等待上限/间隔（秒）：秒准入 kernel 可能在 dataset 挂载就绪前
#: 启动，claim 文件会稍后出现；env/secrets 通道不重试（见 acquire_relay）。
CLAIM_DATASET_RETRY_TIMEOUT_S = _env_float(
    ("BRIDGE_CLAIM_DATASET_RETRY_TIMEOUT_S", "BRIDGE_CLAIM_DATASET_WAIT_TIMEOUT_S"), 600.0
)
CLAIM_DATASET_RETRY_POLL_S = _env_float(
    ("BRIDGE_CLAIM_DATASET_RETRY_POLL_S", "BRIDGE_CLAIM_DATASET_WAIT_POLL_S"), 15.0
)
CLAIM_DATASET_WAIT_TIMEOUT_S = CLAIM_DATASET_RETRY_TIMEOUT_S
CLAIM_DATASET_WAIT_POLL_S = CLAIM_DATASET_RETRY_POLL_S
#: 领取返回的绝对到期时间（unix 秒）；0 表示用本地 start+LEASE_TTL_S。
CLAIM_LEASE_EXPIRES_AT = 0

DEFAULT_ARTIFACT_CACHE = "/work/.cache/bridge/artifacts"
DEFAULT_ARTIFACT_MANIFEST = "/work/.colab-lab/manifest.json"

_START = time.time()
_STATE = {"child": None, "stopping": False}


# —— 基础工具 ——


def log(msg: str) -> None:
    print("[bootstrap %s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def emit(marker: str, value) -> None:
    print("%s %s" % (marker, value), flush=True)


def fail(msg: str) -> "None":
    emit("__KAGGLE_ERROR__", msg)
    raise SystemExit(1)


def sh(cmd: str, timeout: int = 600) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, shell=True, text=True, capture_output=True, timeout=timeout)


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, dest: str, timeout: int = 600) -> str:
    """下载到 dest；返回 sha256。Cloudflare 对默认 urllib UA 返回 403。"""
    req = urllib.request.Request(url, headers={"User-Agent": "bridge-executor/2.0"})
    tmp = dest + ".tmp"
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    with urllib.request.urlopen(req, timeout=timeout) as resp, open(tmp, "wb") as f:
        shutil.copyfileobj(resp, f)
    got = sha256_file(tmp)
    os.replace(tmp, dest)
    return got


# —— 1) relay 配置：nonce 领取（dataset / env）——


class ClaimError(Exception):
    """领取失败。消息只含状态/异常类型，绝不含 nonce 明文或 token。"""


class ClaimConfigurationError(ClaimError):
    """没有找到完整的 claim 配置；消息只列来源和字段名。"""


def claim_config(url: str, nonce: str, backend: str, timeout: int = 20) -> dict:
    """凭一次性 nonce 领取 relay 配置；魔搭等执行端可原样复用。

    成功返回 {relay_token, tunnel, backend, lease_expires_at, bridge_url,
    bridge_sha256}；任何失败抛 ClaimError。绝不把非 200 响应体/异常正文
    拼进错误消息，避免把秘密经日志带出去。
    """
    payload = json.dumps({"nonce": nonce, "backend": backend}).encode()
    req = urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "bridge-executor/2.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(65536)
    except urllib.error.HTTPError as exc:
        raise ClaimError("claim HTTP %s" % exc.code) from None
    except Exception as exc:  # noqa: BLE001 — 只报异常类型，不回显 url/正文
        raise ClaimError("claim 连接失败: %s" % type(exc).__name__) from None
    try:
        doc = json.loads(raw)
    except ValueError:
        raise ClaimError("claim 响应不是 JSON") from None
    if not isinstance(doc, dict):
        raise ClaimError("claim 响应格式错误")
    token = doc.get("relay_token")
    if not isinstance(token, str) or not token:
        raise ClaimError("claim 响应缺少 relay_token")

    def _s(key: str, default: str = "") -> str:
        value = doc.get(key)
        return value if isinstance(value, str) else default

    try:
        expires = int(doc.get("lease_expires_at") or 0)
    except (TypeError, ValueError):
        expires = 0
    return {
        "relay_token": token,
        "tunnel": _s("tunnel"),
        "backend": _s("backend", backend),
        "lease_expires_at": expires,
        "bridge_url": _s("bridge_url"),
        "bridge_sha256": _s("bridge_sha256").lower(),
    }


def _apply_claim(meta: dict) -> None:
    """把领取到的配置覆盖到模块级全局（隧道 / bridge 下载 / 租约到期）。"""
    global RELAY_URL, BRIDGE_URL, BRIDGE_SHA256, CLAIM_LEASE_EXPIRES_AT
    if meta.get("tunnel"):
        RELAY_URL = meta["tunnel"]
    if meta.get("bridge_url"):
        BRIDGE_URL = meta["bridge_url"]
    if meta.get("bridge_sha256"):
        BRIDGE_SHA256 = meta["bridge_sha256"]
    if meta.get("lease_expires_at"):
        CLAIM_LEASE_EXPIRES_AT = int(meta["lease_expires_at"])


def read_claim_dataset(pattern: str | None = None) -> dict[str, str]:
    """读取私有 dataset 的完整 claim 文档，不回显文档内容。"""
    try:
        import glob

        paths = sorted(glob.glob(pattern or CLAIM_DATASET_GLOB))
    except Exception:
        return {}
    for path in paths:
        try:
            with open(path, encoding="utf-8") as f:
                doc = json.load(f)
        except (OSError, ValueError, TypeError):
            continue
        if not isinstance(doc, dict):
            continue
        required = {"claim_url", "claim_backend", "lease_id", "nonce"}
        if set(doc) != required:
            continue
        values = {key: doc[key] for key in required}
        if all(isinstance(values[key], str) and values[key] for key in required):
            return values
    return {}


def read_claim_secrets(
    secrets_client=None, client_factory=None
) -> dict[str, str]:
    """读取 Kaggle UserSecretsClient；client/factory 可由离线测试注入。"""
    if secrets_client is None:
        try:
            if client_factory is None:
                from kaggle_secrets import UserSecretsClient

                client_factory = UserSecretsClient
            secrets_client = client_factory()
        except Exception:
            return {}
    values = {}
    for key in ("BRIDGE_CLAIM_URL", "BRIDGE_CLAIM_NONCE", "BRIDGE_CLAIM_BACKEND"):
        try:
            value = secrets_client.get_secret(key)
        except Exception:
            continue
        if isinstance(value, str) and value.strip():
            values[key] = value.strip()
    if not values.get("BRIDGE_CLAIM_URL") or not values.get("BRIDGE_CLAIM_NONCE"):
        return {}
    return {
        "claim_url": values["BRIDGE_CLAIM_URL"],
        "nonce": values["BRIDGE_CLAIM_NONCE"],
        "claim_backend": values.get("BRIDGE_CLAIM_BACKEND", "kaggle"),
    }


def _claim_from_environment(environ=None) -> dict[str, str]:
    env = os.environ if environ is None else environ
    url = str(env.get("BRIDGE_CLAIM_URL") or "").strip()
    nonce = str(env.get("BRIDGE_CLAIM_NONCE") or "").strip()
    if not url or not nonce:
        return {}
    return {
        "claim_url": url,
        "nonce": nonce,
        "claim_backend": str(env.get("BRIDGE_CLAIM_BACKEND") or "kaggle").strip() or "kaggle",
    }


def _resolve_dataset_retry_value(param, env_names, module_default: float) -> float:
    if param is not None:
        try:
            return max(0.0, float(param))
        except (TypeError, ValueError):
            return max(0.0, float(module_default))
    for name in env_names:
        raw = os.environ.get(name, "")
        if raw:
            try:
                return max(0.0, float(raw))
            except (TypeError, ValueError):
                break
    try:
        return max(0.0, float(module_default))
    except (TypeError, ValueError):
        return 0.0


def wait_for_claim_dataset(reader, timeout_s=None, poll_s=None, *, sleep=None, monotonic=None):
    """重试读取 dataset claim 配置直到出现或截止；进度日志只含时长/路径/异常类型。

    默认截止 600s、间隔 15s（``CLAIM_DATASET_RETRY_*``，可用同名 env 或参数覆盖）。
    env/secrets 通道不经此等待。读取器返回空（含瞬时解析失败）即继续等待。
    """
    timeout = _resolve_dataset_retry_value(
        timeout_s,
        ("BRIDGE_CLAIM_DATASET_RETRY_TIMEOUT_S", "BRIDGE_CLAIM_DATASET_WAIT_TIMEOUT_S"),
        CLAIM_DATASET_RETRY_TIMEOUT_S,
    )
    poll = _resolve_dataset_retry_value(
        poll_s,
        ("BRIDGE_CLAIM_DATASET_RETRY_POLL_S", "BRIDGE_CLAIM_DATASET_WAIT_POLL_S"),
        CLAIM_DATASET_RETRY_POLL_S,
    )
    mono = monotonic if monotonic is not None else time.monotonic
    sleep_fn = sleep if sleep is not None else time.sleep
    start = mono()
    polls = 0
    while True:
        polls += 1
        err_type = ""
        try:
            config = reader()
        except Exception as exc:  # noqa: BLE001 — 只报异常类型，不回显内容
            config = {}
            err_type = type(exc).__name__
        if config:
            return config
        elapsed = max(0.0, mono() - start)
        if elapsed >= timeout:
            return {}
        log(
            "claim dataset 未就绪，等待重试 elapsed_s=%.0f timeout_s=%.0f poll_s=%.0f "
            "attempt=%d pattern=%s%s"
            % (elapsed, timeout, poll, polls, CLAIM_DATASET_GLOB, (" err=" + err_type) if err_type else "")
        )
        sleep_fn(min(poll, timeout - elapsed) if poll > 0 else 0.0)


# 别名：便于按 wait 语义注入/引用。
_wait_for_claim_dataset = wait_for_claim_dataset


def acquire_relay(
    claim_url: str | None = None,
    claim_nonce: str | None = None,
    claim_backend: str | None = None,
    *,
    environ=None,
    secrets_client=None,
    secrets_factory=None,
    dataset_reader=None,
    dataset_retry_timeout_s=None,
    dataset_retry_poll_s=None,
    dataset_timeout_s=None,
    dataset_poll_s=None,
    sleep=None,
    monotonic=None,
) -> tuple[str, str, dict | None]:
    """按 env → Kaggle secrets → dataset 领取 relay 配置。

    env/secrets 各只读一次；只有 dataset 通道在 claim 文件缺失时会重试等待
    （默认 600s、间隔 15s），截止仍缺失仍抛 ``ClaimConfigurationError``。
    relay token 只有 claim 成功后才会返回给 ``main``，再由 ``start_bridge``
    注入 serve。来源读取器都可注入，便于不触网的单元测试。
    """
    explicit = {
        "claim_url": str(claim_url or "").strip(),
        "nonce": str(claim_nonce or "").strip(),
        "claim_backend": str(claim_backend or "").strip() or "kaggle",
    }
    if explicit["claim_url"] and explicit["nonce"]:
        config = explicit
    else:
        config = _claim_from_environment(environ)
        if not config:
            config = read_claim_secrets(secrets_client, secrets_factory)
        if not config:
            reader = dataset_reader or read_claim_dataset
            config = wait_for_claim_dataset(
                reader,
                timeout_s=(
                    dataset_retry_timeout_s
                    if dataset_retry_timeout_s is not None
                    else dataset_timeout_s
                ),
                poll_s=dataset_retry_poll_s if dataset_retry_poll_s is not None else dataset_poll_s,
                sleep=sleep,
                monotonic=monotonic,
            )
        if not config:
            raise ClaimConfigurationError(
                "claim 配置缺失；已尝试 environment:BRIDGE_CLAIM_URL+BRIDGE_CLAIM_NONCE, "
                "secrets:BRIDGE_CLAIM_URL+BRIDGE_CLAIM_NONCE, "
                "dataset:/kaggle/input/<dataset-slug>/bridge-claim.json"
            )
    meta = claim_config(config["claim_url"], config["nonce"], config["claim_backend"])
    return meta["relay_token"], "claim", meta


# —— 2) /work 可写性 ——


def _writable(path: str) -> bool:
    try:
        os.makedirs(path, exist_ok=True)
        probe = os.path.join(path, ".bridge-write-probe")
        with open(probe, "w") as f:
            f.write("ok")
        os.unlink(probe)
        return True
    except OSError:
        return False


def ensure_work_root() -> tuple[str, str]:
    """保证 ROOTS 里的 /work 存在且可写。

    Kaggle 只有 /kaggle/working；若 /work 不存在/不可写，就在
    /kaggle/working/work 建目录，再把 /work 软链过去（root 才行）。
    软链失败时退化为“把 /work 从 roots 里去掉，工作目录用 /kaggle/working”。
    """
    if _writable("/work"):
        return "native", ROOTS
    target = "/kaggle/working/work"
    try:
        os.makedirs(target, exist_ok=True)
    except OSError as exc:
        fail("无法创建 %s 也软链 /work：%s" % (target, exc))
    try:
        if not os.path.lexists("/work"):
            os.symlink(target, "/work")
    except OSError as exc:
        log("symlink /work 失败（%s），roots 改用 %s" % (exc, target))
        roots = ",".join(
            target if r.strip() == "/work" else r.strip()
            for r in ROOTS.split(",") if r.strip()
        )
        return "fallback", roots
    return "symlink", ROOTS


# —— 3) node ——


def _node_version(binpath: str) -> str:
    try:
        r = sh("%s --version" % binpath, timeout=30)
    except Exception:
        return ""
    if r.returncode != 0:
        return ""
    return (r.stdout or "").strip().lstrip("v")


def _link_node(prefix_bin: str) -> str:
    os.makedirs("/usr/local/bin", exist_ok=True)
    for tool in ("node", "npm", "npx"):
        src = os.path.join(prefix_bin, tool)
        dst = os.path.join("/usr/local/bin", tool)
        if os.path.exists(src) and not os.path.lexists(dst):
            try:
                os.symlink(src, dst)
            except OSError:
                pass
    return _node_version("/usr/local/bin/node")


def ensure_node() -> str:
    """有就用（/tools/node/bin 或 PATH），没有就下载官方 tarball。"""
    for prefix in ("/tools/node/bin", "/usr/local/bin", "/usr/bin", "/opt/node/bin"):
        if os.path.exists(os.path.join(prefix, "node")):
            ver = _link_node(prefix)
            if ver:
                return ver
    arch = "linux-x64" if sys.maxsize > 2**32 else "linux-x86"
    name = "node-v%s-%s" % (NODE_VERSION, arch)
    url = "https://nodejs.org/dist/v%s/%s.tar.gz" % (NODE_VERSION, name)
    dest = "/tmp/%s.tar.gz" % name
    try:
        got = download(url, dest, timeout=600)
    except Exception as exc:
        fail("下载 node 失败：%s: %s（url=%s）" % (type(exc).__name__, exc, url))
    if NODE_SHA256 and got != NODE_SHA256:
        fail("node sha256 不匹配：期望 %s 实际 %s" % (NODE_SHA256, got))
    extract_to = "/usr/local/lib"
    os.makedirs(extract_to, exist_ok=True)
    with tarfile.open(dest, "r:gz") as tf:
        members = [m for m in tf.getmembers() if m.name.startswith(name + "/")]
        for m in members:
            rel = m.name[len(name) + 1:]
            if not rel:
                continue
            dst = os.path.join(os.path.join(extract_to, name), rel)
            if not os.path.realpath(dst).startswith(
                os.path.realpath(os.path.join(extract_to, name)) + os.sep
            ) and os.path.realpath(dst) != os.path.realpath(os.path.join(extract_to, name)):
                raise RuntimeError("tar 成员越界: " + m.name)
        tf.extractall(extract_to, members=members)
    try:
        os.unlink(dest)
    except OSError:
        pass
    return _link_node(os.path.join(extract_to, name, "bin"))


def ensure_roots() -> None:
    for root in str(ROOTS or "").split(","):
        root = root.strip()
        if not root:
            continue
        try:
            os.makedirs(root, exist_ok=True)
        except OSError:
            pass


# —— 4) bridge 二进制 ——


def ensure_bridge() -> str:
    if os.path.exists(BRIDGE_BIN) and BRIDGE_SHA256 and sha256_file(BRIDGE_BIN) == BRIDGE_SHA256:
        return "cached"
    if not BRIDGE_URL:
        if os.path.exists(BRIDGE_BIN):
            return "unverified-present"
        fail("bridge 未安装且没有配置 BRIDGE_URL")
    os.makedirs(os.path.dirname(BRIDGE_BIN) or "/usr/local/bin", exist_ok=True)
    try:
        got = download(BRIDGE_URL, BRIDGE_BIN, timeout=300)
    except Exception as exc:
        try:
            os.unlink(BRIDGE_BIN + ".tmp")
        except OSError:
            pass
        fail("下载 bridge 失败：%s: %s" % (type(exc).__name__, exc))
    if BRIDGE_SHA256 and got != BRIDGE_SHA256:
        fail("bridge sha256 不匹配：期望 %s 实际 %s" % (BRIDGE_SHA256, got))
    os.chmod(BRIDGE_BIN, 0o755)
    return "downloaded"


# —— 5) 工件（adapter/CLI，可选、单个失败不阻断）——


def _artifact_doc() -> dict:
    raw = os.environ.get("BRIDGE_ARTIFACTS_JSON", "")
    doc = {}
    if raw:
        try:
            if raw.lstrip().startswith("{"):
                doc = json.loads(raw)
            else:
                with open(raw) as f:
                    doc = json.load(f)
        except (OSError, ValueError) as exc:
            log("工件清单不可用：%s" % exc)
            doc = {}
    if not doc and os.environ.get("BRIDGE_ARTIFACTS_URL"):
        try:
            req = urllib.request.Request(
                os.environ["BRIDGE_ARTIFACTS_URL"],
                headers={"User-Agent": "bridge-executor/2.0"},
            )
            with urllib.request.urlopen(req, timeout=60) as resp:
                doc = json.loads(resp.read().decode())
        except Exception as exc:
            log("下载工件清单失败：%s" % exc)
            doc = {}
    if not isinstance(doc, dict):
        return {}
    return doc


def _safe_join(dest_dir: str, rel: str) -> str:
    root = os.path.realpath(dest_dir)
    dest = os.path.realpath(os.path.join(root, rel))
    if dest != root and not dest.startswith(root + os.sep):
        raise RuntimeError("tar 成员越界: " + rel)
    return dest


def _install_tar(tar_path: str, dest_dir: str, members: list) -> None:
    os.makedirs(dest_dir, mode=0o700, exist_ok=True)
    wanted = [str(m).strip().strip("/") for m in members if str(m).strip()]
    plain = {m for m in wanted if "/" not in m}
    paths = [m for m in wanted if "/" in m]
    base = os.path.basename(os.path.normpath(dest_dir))
    found_plain, found_paths = set(), set()
    with tarfile.open(tar_path, "r:gz") as tf:
        entries = tf.getmembers()
        tops = {m.name.split("/", 1)[0] for m in entries if m.name}
        strip = base + "/" if len(tops) == 1 and base in tops else ""
        for m in entries:
            if not m.isfile():
                continue
            name = m.name
            rel = name[len(strip):] if strip and name.startswith(strip) else name
            hit = None
            for p in paths:
                if name == p or name.startswith(p + "/"):
                    hit = rel
                    found_paths.add(p)
                    break
            if hit is None and os.path.basename(name) in plain:
                hit = os.path.basename(name)
                found_plain.add(hit)
            if hit is None:
                continue
            src = tf.extractfile(m)
            if src is None:
                continue
            dest = _safe_join(dest_dir, hit)
            d = os.path.dirname(dest)
            if d:
                os.makedirs(d, mode=0o700, exist_ok=True)
            tmp = dest + ".tmp"
            with open(tmp, "wb") as out:
                shutil.copyfileobj(src, out)
            os.chmod(tmp, 0o755)
            os.replace(tmp, dest)
    missing = sorted((plain - found_plain) | (set(paths) - found_paths))
    if missing:
        raise RuntimeError("tar 缺少成员: " + ",".join(missing))


def _install_file(src: str, dest: str) -> None:
    os.makedirs(os.path.dirname(dest) or ".", mode=0o700, exist_ok=True)
    tmp = dest + ".tmp"
    shutil.copyfile(src, tmp)
    os.chmod(tmp, 0o755)
    os.replace(tmp, dest)


def _ensure_artifact(a: dict) -> str:
    name = str(a.get("name") or "").strip()
    if not name:
        return "skip:no-name"
    url = str(a.get("url") or "").strip()
    expected = str(a.get("sha256") or "").strip().lower()
    kind = str(a.get("kind") or "file").strip().lower()
    cache_dir = str(a.get("_cache") or DEFAULT_ARTIFACT_CACHE)
    try:
        if kind == "tar":
            dest_dir = str(a.get("dest_dir") or "")
            members = [str(x) for x in (a.get("members") or [])]
            if not dest_dir or not members:
                return "error:bad-manifest"
            cache_file = os.path.join(cache_dir, "sha256", expected) if expected else ""
            if cache_file and os.path.exists(cache_file) and sha256_file(cache_file) == expected:
                _install_tar(cache_file, dest_dir, members)
                return "cache-hit"
            data_url = url
            tmp = os.path.join("/tmp", "artifact-" + name + ".tar.gz")
            got = download(data_url, tmp)
            if expected and got != expected:
                return "sha-mismatch"
            cache_file = os.path.join(cache_dir, "sha256", got)
            os.makedirs(os.path.dirname(cache_file), mode=0o700, exist_ok=True)
            shutil.copyfile(tmp, cache_file)
            os.unlink(tmp)
            _install_tar(cache_file, dest_dir, members)
            return "downloaded"
        dest = str(a.get("dest") or "")
        if not dest:
            return "error:bad-manifest"
        if expected and os.path.exists(dest) and sha256_file(dest) == expected:
            return "cached"
        cache_file = os.path.join(cache_dir, "sha256", expected) if expected else ""
        if cache_file and os.path.exists(cache_file) and sha256_file(cache_file) == expected:
            _install_file(cache_file, dest)
            return "cache-hit"
        tmp = os.path.join("/tmp", "artifact-" + name)
        got = download(url, tmp)
        if expected and got != expected:
            return "sha-mismatch"
        cache_file = os.path.join(cache_dir, "sha256", got)
        os.makedirs(os.path.dirname(cache_file), mode=0o700, exist_ok=True)
        shutil.copyfile(tmp, cache_file)
        os.unlink(tmp)
        _install_file(cache_file, dest)
        return "downloaded"
    except Exception as exc:
        state = "error:" + type(exc).__name__ + ": " + str(exc)[:120]
        return ("required-" + state) if a.get("required") else state


def ensure_artifacts() -> dict:
    doc = _artifact_doc()
    rows = doc.get("artifacts") or []
    if not rows:
        return {"skipped": True}
    cache_dir = str(doc.get("cache_dir") or DEFAULT_ARTIFACT_CACHE)
    manifest_path = str(doc.get("manifest_path") or DEFAULT_ARTIFACT_MANIFEST)
    results = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        row = dict(row)
        row["_cache"] = cache_dir
        results[str(row.get("name"))] = _ensure_artifact(row)
    try:
        os.makedirs(os.path.dirname(manifest_path), mode=0o700, exist_ok=True)
        with open(manifest_path + ".tmp", "w") as f:
            json.dump({"version": 1, "updated": int(time.time()),
                       "artifacts": results}, f, indent=2, sort_keys=True)
        os.replace(manifest_path + ".tmp", manifest_path)
    except OSError:
        pass
    bad = [k for k, v in results.items() if str(v).startswith("required-")]
    if bad:
        log("必需工件失败：%s（继续，不阻断 pi）" % ",".join(bad))
    return results


# —— 6) pi ——


def _pi_version_from_package(package: str) -> str:
    import re

    m = re.search(r"@(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)$", package.strip())
    return m.group(1) if m else ""


def install_pi(node_version: str) -> str:
    if not PI_ENABLED:
        return "disabled"
    if not node_version:
        return "no-node"
    try:
        major, minor = [int(x) for x in node_version.split(".")[:2]]
    except ValueError:
        return "bad-node-version"
    if (major, minor) < NODE_MIN:
        return "node-too-old:%s" % node_version
    npm = "/usr/local/bin/npm"
    if not os.path.exists(npm):
        return "no-npm"
    pi = "/usr/local/bin/pi"
    want = _pi_version_from_package(PI_PACKAGE)
    if want and os.path.exists(pi):
        r = sh("env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp %s --version" % pi,
               timeout=60)
        have = (r.stdout or r.stderr or "").strip()
        if r.returncode == 0 and have == want:
            return "cached:" + have
    r = sh("%s i -g --prefix /usr/local %s" % (npm, PI_PACKAGE), timeout=900)
    if r.returncode != 0:
        return "npm-failed:" + (r.stderr or "")[-160:].replace("\n", " ")
    agent_dir = "/tmp/.pi/agent"
    os.makedirs(agent_dir, mode=0o700, exist_ok=True)
    if not os.path.exists(pi):
        return "pi-missing"
    r = sh("env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp %s --version" % pi,
           timeout=60)
    return (r.stdout or r.stderr or "").strip()[:80] if r.returncode == 0 else "pi-exec-failed"


# —— 7) 启动 bridge serve ——


def runtime_id() -> str:
    import socket

    rid = os.environ.get("BRIDGE_RUNTIME_ID", "").strip()
    if rid:
        return rid
    try:
        host = socket.gethostname().split(".")[0][:24] or "kernel"
    except Exception:
        host = "kernel"
    return "kaggle-%s-%d" % (host, int(_START))


def start_bridge(token: str) -> int:
    suspend_ttl = os.environ.get("BRIDGE_SESSION_SUSPEND_TTL") or SUSPEND_TTL
    args = [
        BRIDGE_BIN, "serve", "-connect", RELAY_URL, "-name", NAME,
        "-roots", ROOTS, "-max-jobs", str(MAX_JOBS),
        "-max-sessions", str(MAX_SESSIONS),
        "-session-idle", SESSION_IDLE,
        "-session-mem-mb", str(SESSION_MEM_MB),
        "-timeout", TIMEOUT, "-session-detach-grace", DETACH_GRACE,
        "-session-suspend-ttl", suspend_ttl,
    ]
    expires_at = CLAIM_LEASE_EXPIRES_AT or (int(_START) + LEASE_TTL_S)
    env = os.environ.copy()
    env["BRIDGE_TOKEN"] = token
    env["BRIDGE_RUNTIME_KIND"] = "kaggle"
    env["BRIDGE_RUNTIME_ID"] = runtime_id()
    env["BRIDGE_LEASE_STATUS"] = "active"
    env["BRIDGE_LEASE_EXPIRES_AT"] = str(expires_at)
    env["BRIDGE_ACCELERATOR"] = "CPU"
    os.makedirs(os.path.dirname(LOG) or "/tmp", exist_ok=True)
    with open(LOG, "ab", buffering=0) as logf:
        p = subprocess.Popen(
            args, env=env, stdout=logf, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True, close_fds=True,
        )
    _STATE["child"] = p
    with open(PIDFILE, "w") as f:
        f.write(str(p.pid))
    emit("__BRIDGE_LEASE__", json.dumps({
        "kind": "kaggle", "id": env["BRIDGE_RUNTIME_ID"], "expires_at": expires_at,
        "ttl_s": LEASE_TTL_S,
    }, sort_keys=True))
    time.sleep(2.0)
    if p.poll() is not None:
        tail = ""
        try:
            with open(LOG, "r", errors="replace") as f:
                tail = f.read()[-800:]
        except OSError:
            pass
        fail("bridge serve 启动后立即退出 rc=%s log=%s" % (p.returncode, tail))
    return p.pid


def _rss_mb(pid: int) -> int:
    try:
        with open("/proc/%d/status" % pid) as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) // 1024
    except OSError:
        pass
    return 0


def _on_term(signum, _frame):
    _STATE["stopping"] = True
    child = _STATE.get("child")
    if child and child.poll() is None:
        try:
            child.terminate()
        except OSError:
            pass


def heartbeat_until_exit(pid: int) -> int:
    """每 HEARTBEAT_S 打一行心跳；serve 一退出就返回它的退出码。"""
    child = _STATE["child"]
    next_beat = _START + HEARTBEAT_S
    while True:
        rc = child.poll()
        if rc is not None:
            emit("__BRIDGE_EXIT__", "rc=%s uptime_s=%d" % (rc, int(time.time() - _START)))
            return rc
        now = time.time()
        if now >= next_beat:
            emit("heartbeat", "ts=%d uptime_s=%d pid=%d rss_mb=%d state=%s" % (
                int(now), int(now - _START), pid, _rss_mb(pid),
                "stopping" if _STATE["stopping"] else "running"))
            next_beat = now + HEARTBEAT_S
        time.sleep(1.0)


def main() -> int:
    signal.signal(signal.SIGTERM, _on_term)
    signal.signal(signal.SIGINT, _on_term)

    # 先领取/解析 relay 配置；失败即 fail-closed（错误行不含秘密）。
    try:
        token, source, claim_meta = acquire_relay()
    except ClaimError as exc:
        fail("claim 失败：%s" % exc)
    if claim_meta is not None:
        _apply_claim(claim_meta)
    if not token:
        fail(
            "没有 relay 配置；已尝试 environment:BRIDGE_CLAIM_URL+BRIDGE_CLAIM_NONCE, "
            "secrets:BRIDGE_CLAIM_URL+BRIDGE_CLAIM_NONCE, "
            "dataset:/kaggle/input/<dataset-slug>/bridge-claim.json"
        )
    emit("__KAGGLE_TOKEN__", "source=%s len=%d" % (source, len(token)))

    work_mode, roots = ensure_work_root()
    globals()["ROOTS"] = roots
    emit("__KAGGLE_WORK__", work_mode + " roots=" + roots)
    ensure_roots()

    node_version = ensure_node()
    emit("__BRIDGE_NODE__", node_version or "none")

    emit("__BRIDGE_STATE__", ensure_bridge())
    emit("__BRIDGE_ARTIFACTS__", json.dumps(ensure_artifacts(), sort_keys=True))
    emit("__BRIDGE_PI__", install_pi(node_version) or "none")

    # 清掉可能残留的旧 serve（同名），避免重复注册抢端口。
    try:
        with open(PIDFILE) as f:
            old = int(f.read().strip())
        os.kill(old, signal.SIGKILL)
    except Exception:
        pass
    subprocess.run(["pkill", "-f", "bridge serve .* -name " + NAME],
                   capture_output=True, text=True, timeout=30)
    try:
        os.unlink(PIDFILE)
    except OSError:
        pass
    time.sleep(0.5)

    pid = start_bridge(token)
    emit("__BRIDGE_PID__", pid)
    emit("__KAGGLE_BOOTSTRAP__", "ok")
    rc = heartbeat_until_exit(pid)
    try:
        os.unlink(PIDFILE)
    except OSError:
        pass
    return rc


if __name__ == "__main__":
    sys.exit(main())
