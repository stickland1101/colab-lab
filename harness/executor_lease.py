#!/usr/bin/env python3
"""Colab 执行端租约（executor lease）。

普通 GPU 任务的生命周期是「分配 runtime → 跑一段代码 → finally 释放」，因此任何
由任务启动的后台进程都活不过任务，而且 ``remote_runner.run_code`` 的 ``finally``
一定会 ``unassign_runtime``。要把 bridge 执行端长期挂在 Colab 上，必须把「租约」
建模成独立实体：

    allocate_runtime(token, "")          # CPU runtime；"" 才会省略 GPU variant
      → start_keepalive(token, endpoint) # 每 60s 续命，线程随 admin 退出
      → create_session(...)              # 用 kernel 执行 bootstrap
      → execute_code(安装 pi / setsid 启动 bridge serve)
      → 持久化 lease 元数据（不含任何 token）
      → stop/TTL：杀远端 serve、停 keepalive；默认**不** unassign

设计约束（和任务书一致）：

* 只用标准库；所有远端依赖都通过构造函数注入，测试可以完全离线。
* ``token`` / ``proxy_token`` 不写 state、不写日志；异常信息先打码再落盘。
* CPU runtime 仍然占用该 Colab 账号唯一的 runtime 槽位，所以只要 lease 处于
  ``starting/active/stopping``，调度器就必须把这个账号视为 holding。
* 停止默认不 ``unassign``：colab-lab 的经验是强制 unassign 更容易把账号推进
  412/惩罚态。需要时用 ``force_unassign=True``。
* per-lease 热轮转：一个 LeaseManager 可同时持有 active + warm 两个租约
  （不同账号、不同 backend 名）；bootstrap/kill/probe 与 notebook hash
  一律按租约记录里的 name 取，不再用全局 ``cfg.name``。轮转本身由
  ``harness/rotation_controller.py`` 的 RotationController 按
  ``harness/rotation.py`` 的 plan() 驱动；本模块的 ``maybe_rotate``
  只作为控制器停掉后的回退路径。
* admin 重启后 lease 进入 active 恢复流程：重新 allocate（大概率复用同一个
  runtime）→ keepalive → probe；endpoint 变了或进程不在了就标记 lost。
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import math
import os
import re
import subprocess
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import config
import provider_status as pstatus
import survival_log
from colab_templates import (
    _BLOCKING_BOOTSTRAP_SUFFIX,
    _BLOCKING_WAIT_TEMPLATE,
    _BOOTSTRAP_TEMPLATE,
    _KILL_TEMPLATE,
    _PROBE_TEMPLATE,
)

#: 结构化日志进 admin 日志（admin 用 logging_setup 配根日志器）。
logger = logging.getLogger(__name__)

# —— 状态机 ——

LEASE_STARTING = "starting"
LEASE_ACTIVE = "active"
LEASE_STOPPING = "stopping"
LEASE_STOPPED = "stopped"
LEASE_FAILED = "failed"
LEASE_LOST = "lost"

LEASE_STATUSES = (
    LEASE_STARTING,
    LEASE_ACTIVE,
    LEASE_STOPPING,
    LEASE_STOPPED,
    LEASE_FAILED,
    LEASE_LOST,
)
#: 这些状态仍然占着账号的 runtime 槽位，GPU 调度必须把它们视为 holding。
HOLDING_STATUSES = frozenset({LEASE_STARTING, LEASE_ACTIVE, LEASE_STOPPING})
TERMINAL_STATUSES = frozenset({LEASE_STOPPED, LEASE_FAILED, LEASE_LOST})

#: CPU 运行时必须传空字符串；传 "CPU" 会得到 GPU variant + accelerator=CPU。
DEFAULT_ACCELERATOR = ""
DEFAULT_DISPLAY_ACCELERATOR = "CPU"
DEFAULT_RELAY_URL = "wss://colab-relay.stickland.top/v1/tunnel/register"
DEFAULT_NAME = "colab"
DEFAULT_ROOTS = "/work,/tmp,/content"
DEFAULT_PI_PACKAGE = "@earendil-works/pi-coding-agent@1.8.0"
DEFAULT_TTL_S = 6 * 3600
BOOTSTRAP_TIMEOUT_S = 900
#: 探活参数可由 COLAB_LEASE_PROBE_* 环境变量覆盖（见 config.py）；非法值
#: 在 import 时即抛 ValueError，不带病启动。
PROBE_TIMEOUT_S = config.probe_timeout_s()
MONITOR_INTERVAL_S = 30.0
#: active 租约的周期探活；连续失败 PROBE_FAIL_LIMIT 次后才做完整恢复/判 lost。
PROBE_INTERVAL_S = config.probe_interval_s()
PROBE_FAIL_LIMIT = config.probe_fail_limit()
#: probe_failures 达到该值时标记 degraded：bridge 停接新会话，但已有
#: 会话的接续不受影响；达到 PROBE_FAIL_LIMIT 才走完整恢复。
PROBE_DEGRADED_AT = config.probe_degraded_at()
if PROBE_DEGRADED_AT > PROBE_FAIL_LIMIT:
    raise ValueError(
        "COLAB_LEASE_PROBE_DEGRADED_AT 不能大于 COLAB_LEASE_PROBE_FAIL_LIMIT："
        f"{PROBE_DEGRADED_AT} > {PROBE_FAIL_LIMIT}"
    )
#: 到期前主动轮换：剩余时间低于 ROTATE_BEFORE_S 时标记 rotation=scheduled；
#: 低于 ROTATE_GRACE_S 时停旧建新（单 runtime 槽位，无法双租约并行）。
ROTATE_BEFORE_S = 1800
ROTATE_GRACE_S = 300
#: 新租约就绪后从控制面工作目录同步：控制面（~/newapi）才是最新源，
#: 旧执行端 IP 已解绑，不再作为同步源。admin 容器只读挂载
#: /home/collin/newapi 后，在这里本地打包下列路径（不含 node_modules）。
#: 清单须完整：.git 供会话 commit/push；scripts/schema.sql/wrangler.toml
#: 供回测搭 D1、跑 wrangler dev；package-lock.json 供 npm ci 可复现。
#: node_modules 绝不同步（245MB），由 sync 后台跑 npm ci 重建。
WORKSPACE_SRC_ROOT = "/home/collin"
WORKSPACE_PATHS = (
    "newapi/src",
    "newapi/tests",
    "newapi/reports",
    "newapi/package.json",
    "newapi/package-lock.json",
    "newapi/DESIGN.md",
    "newapi/scripts",
    "newapi/schema.sql",
    "newapi/wrangler.toml",
    "newapi/.gitignore",
    "newapi/README.md",
    "newapi/.git",
)
WORKSPACE_CHUNK_CHARS = 131072  # base64 分片，每片 128KB
WORKSPACE_SYNC_TIMEOUT_S = 300
#: git 凭证源（相对 WORKSPACE_SRC_ROOT）：容器只挂载了 newapi 目录，
#: 读不到宿主 ~/.git-credentials。宿主侧把凭证副本放到
#: newapi/.secrets/git-credentials（.gitignore 已排除 .secrets/），
#: 同步时经 execute_code 写到远端 /work/gitcred-stage/.git-credentials。
GIT_CREDENTIALS_SRC = "newapi/.secrets/git-credentials"
GIT_CREDENTIALS_DST = "/work/gitcred-stage/.git-credentials"
#: npm ci 后台日志（远端）。
NPM_CI_LOG = "/tmp/npm-ci.log"
MAX_ERROR_CHARS = 500
#: Colab 用 notebook hash 识别“同一个 runtime 申请”。必须稳定，否则每次恢复都会
#: 新开一份 runtime；命名空间和 GPU provider 区分开，避免误复用 GPU runtime。
LEASE_NBH_PREFIX = "bridge-lease"
#: 只读列举 runtime 分配的 Colab 前端主机（与 probe_assign.WEB_HOST 同一实测结论：
#: /tun/m/* 只挂在网页前端，不在 pa.googleapis.com）。
COLAB_WEB_HOST = "https://colab.research.google.com"
_ALLOC_LOCK = threading.Lock()


def notebook_hash_for(account: str, name: str = DEFAULT_NAME) -> str:
    raw = hashlib.sha1(f"{LEASE_NBH_PREFIX}:{account}:{name}".encode()).hexdigest()[:32]
    return raw + "." * (44 - len(raw))


class LeaseError(Exception):
    """租约业务错误。admin 层把它翻译成稳定的 HTTP 错误码。"""

    status = 400
    default_code = "lease_error"

    def __init__(self, message: str, error_code: str | None = None) -> None:
        super().__init__(message)
        self.error_code = error_code or self.default_code


class LeaseNotFound(LeaseError, LookupError):
    status = 404
    default_code = "lease_not_found"


class LeaseConflict(LeaseError):
    status = 409
    default_code = "lease_conflict"


class LeaseBadState(LeaseError):
    status = 409
    default_code = "lease_bad_state"


# —— 配置 ——

#: 租约名白名单：只允许字母/数字/_/./-。name 会进 Colab 侧 bootstrap 模板
#: 的 pkill/pgrep 命令行（见 kill_old），含 shell 元字符（引号、分号、$ 等）
#: 的名字可突破单引号引用执行任意命令；创建/加载时即拒绝。
LEASE_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
#: npm 包名白名单（同理进模板的 `npm i -g` 命令行）。
NPM_PACKAGE_RE = re.compile(r"^(@[A-Za-z0-9_.-]+/)?[A-Za-z0-9_.-]+(@[0-9][0-9A-Za-z.-]*)?$")


def validate_lease_name(name: str) -> str:
    """校验租约名；非法时 raise ValueError。"""
    if not isinstance(name, str) or not LEASE_NAME_RE.fullmatch(name):
        raise ValueError(f"invalid lease name {name!r}: only [A-Za-z0-9_.-] allowed")
    return name


def validate_npm_package(package: str) -> str:
    """校验 npm 包名（scope/name@version）；非法时 raise ValueError。"""
    if not isinstance(package, str) or not NPM_PACKAGE_RE.fullmatch(package):
        raise ValueError(f"invalid npm package {package!r}")
    return package


@dataclass
class LeaseConfig:
    """非敏感配置。真正的 token 永远由 token_for 在运行时取。"""

    def __post_init__(self) -> None:
        if self.blocking_maintenance_policy not in ("queue", "interrupt", "bridge"):
            raise ValueError(
                "blocking_maintenance_policy 只能是 queue/interrupt/bridge"
            )
        # name / pi_package 会渲染进 Colab 侧模板的 shell 命令行，创建时即
        # 做白名单校验（见 validate_lease_name / validate_npm_package）。
        validate_lease_name(self.name)
        validate_npm_package(self.pi_package)

    accelerator: str = DEFAULT_ACCELERATOR  # allocate_runtime 的第二个参数
    display_accelerator: str = DEFAULT_DISPLAY_ACCELERATOR
    name: str = DEFAULT_NAME
    relay_url: str = DEFAULT_RELAY_URL
    roots: str = DEFAULT_ROOTS
    max_jobs: int = 2
    max_sessions: int = 2
    #: 动态会话容量：单会话预估 MB（0=关闭，退回固定 max_sessions）。
    #: 启用后 serve 按「当前会话数 + 余量/(实测单会话占用) - 1」计算上限。
    session_mem_mb: int = 0
    session_idle: str = "45m"
    timeout: str = "1h"
    detach_grace: str = "90s"
    #: 断线宽限期过后把仍存活的会话 SIGSTOP 冻结多久。Colab 执行端默认 2h：
    #: 过夜停放尽量走冻结点恢复，少走冷启动；执行端仍可用 env
    #: BRIDGE_SESSION_SUSPEND_TTL 覆盖（Colab 侧这里通过 -session-suspend-ttl 注入）。
    suspend_ttl: str = "2h"
    #: 控制面本地二进制（同时用于计算 sha256）；Colab 侧通过 bridge_url 下载。
    bridge_path: str = ""
    bridge_url: str = ""
    bridge_sha256: str = ""
    bridge_install_path: str = "/usr/local/bin/bridge"
    log_path: str = "/tmp/bridge-serve.log"
    pid_path: str = "/tmp/bridge-colab.pid"
    pi_package: str = DEFAULT_PI_PACKAGE
    pi_enabled: bool = True
    #: 远端工件清单（Bun/ACP adapter/npm 包之外的二进制）。空表示用
    #: harness/artifacts-colab.json。下载按 sha256 校验，落在内容寻址缓存里，
    #: Colab 重启后只要缓存还在就不重复下载。
    artifacts_path: str = ""
    artifacts_enabled: bool = True
    #: Colab 侧 adapter/CLI 孤儿回收。默认只观察（enforce=False），
    #: 等日志/面板确认不会误杀后再 opt-in。只处理“父进程已退出（PPID=1）
    #: 且存活超过 min_age”的已知 adapter，不碰会话进程树。
    reap_enforce: bool = False
    reap_min_age_s: int = 900
    bootstrap_timeout_s: int = BOOTSTRAP_TIMEOUT_S
    #: 实验开关：生成的 bootstrap 默认仍立即返回；远端环境变量
    #: BRIDGE_BOOTSTRAP_BLOCKING=1 可独立开启等待循环。启用此配置时，
    #: _bootstrap 首阶段只启 serve、ACTIVE 后同 kernel 发独立 wait cell，
    #: _restart_serve 也不再 300s 封顶；二者等待请求超时均按
    #: bootstrap_blocking_timeout_s（默认 13h）拉长，避免旧上限截断实验。
    bootstrap_blocking: bool = False
    bootstrap_blocking_timeout_s: int = 13 * 3600
    #: 阻塞 bootstrap 时维护 cell 的显式处置选项。queue 保持现有
    #: execute_code 调用链和顺序；其余策略留给后续实验实现，默认不改变维护语义。
    blocking_maintenance_policy: str = "queue"
    ttl_s: float | None = DEFAULT_TTL_S
    monitor_interval_s: float = MONITOR_INTERVAL_S
    probe_interval_s: float = PROBE_INTERVAL_S
    #: 探活失败阈值：达到 probe_degraded_at 标记 degraded，达到
    #: probe_fail_limit 才走完整恢复（见 _probe_active）。
    probe_fail_limit: int = PROBE_FAIL_LIMIT
    probe_degraded_at: int = PROBE_DEGRADED_AT
    #: 到期前轮换阈值（秒）：见 maybe_rotate。
    rotate_before_s: int = ROTATE_BEFORE_S
    rotate_grace_s: int = ROTATE_GRACE_S
    #: 新租约就绪后从控制面工作目录同步（本地 tar，不需要 ssh/远端执行端）。
    sync_workspace: bool = True
    #: workspace sync 的生存门控（秒）：只有 role=active 且已存活超过
    #: 这个时长才同步。Google 侧约 300s 回收空闲 runtime，短命租约上
    #: 白传整份工作区（245MB→base64 分片）纯属浪费，而且会把 bootstrap
    #: 线程占住。pool/warm 一律跳过（打 workspace_sync_skip）。
    sync_min_age_s: float = 900.0
    workspace_src_root: str = WORKSPACE_SRC_ROOT
    workspace_chunk_chars: int = WORKSPACE_CHUNK_CHARS
    #: 失败/停止时是否强制 unassign。默认 False，见模块文档。
    unassign_on_stop: bool = False
    #: 发布给 bridge 调度器的公开租约文件（不含 token）。
    #: bridge 侧用 BRIDGE_COLAB_LEASE 指向同一个路径；空表示不发布。
    state_file: str = ""
    #: 文件里的 backend 名；默认与 name 相同（也对应 backends.json 的 name）。
    state_backend: str = ""

    def as_public(self) -> dict[str, Any]:
        """overview 用：不暴露路径细节里的敏感值（这里本来也没有 token）。"""
        return {
            "name": self.name,
            "accelerator": self.display_accelerator,
            "relay_url": self.relay_url,
            "roots": self.roots,
            "pi_package": self.pi_package,
            "bridge_sha256": self.bridge_sha256,
            "bridge_url_configured": bool(self.bridge_url),
            "bridge_available": bool(self.bridge_path and Path(self.bridge_path).is_file()),
            "ttl_s": self.ttl_s,
        }


# —— 默认远端依赖（真实现，测试全部替换）——


def _runtime():
    from mcp_server_colab_exec import colab_runtime as cr

    return cr


def default_allocate(
    token: str, accelerator: str, notebook_hash: str | None = None
) -> dict[str, Any]:
    cr = _runtime()
    if not notebook_hash:
        return cr.allocate_runtime(token, accelerator)
    # colab_runtime.allocate_runtime 只接受 accelerator，nbh 由模块全局函数生成；
    # 这里在锁内临时替换，保证并发租约不会互相串 hash。
    with _ALLOC_LOCK:
        old = cr.generate_notebook_hash
        cr.generate_notebook_hash = lambda: notebook_hash
        try:
            return cr.allocate_runtime(token, accelerator)
        finally:
            cr.generate_notebook_hash = old


def default_start_keepalive(token: str, endpoint: str):
    return _runtime().start_keepalive(token, endpoint)


def _assignment_from_entry(entry: Any) -> dict[str, Any]:
    """把 /tun/m/assignments 的一项翻译成 allocate_runtime 同款 dict。"""
    if not isinstance(entry, dict):
        return {}
    proxy = entry.get("runtimeProxyInfo") or entry.get("runtime_proxy_info") or {}
    if not isinstance(proxy, dict):
        proxy = {}
    endpoint = entry.get("endpoint") or ""
    return {
        "endpoint": str(endpoint),
        "proxy_url": str(proxy.get("url") or entry.get("proxy_url") or ""),
        "proxy_token": str(proxy.get("token") or entry.get("proxy_token") or ""),
        # 只读复用标记：_recover 不会因此 unassign（没有新建 runtime）。
        "reused": True,
    }


def default_allocate_existing(
    token: str,
    accelerator: str,
    notebook_hash: str | None = None,
    *,
    endpoint: str = "",
    timeout: int = 20,
) -> dict[str, Any]:
    """**只读**查账号当前分配的 runtime（绝不 POST 新建）。

    P0-3：恢复路径不能再 allocate（那会新建 runtime，把一个“只是重启了
    admin”的状态变成第二个占槽位的 runtime）。这里 GET /tun/m/assignments，
    只返回与期望 ``endpoint`` 匹配的那一条；没有匹配返回 ``{}``，由调用方
    判定 lost。HTTP 非 200 抛异常（无法确认 = 不建），由 _recover 当恢复失败。
    """
    import requests

    try:
        r = requests.get(
            f"{COLAB_WEB_HOST}/tun/m/assignments",
            params={"authuser": "0"},
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "X-Colab-Client-Agent": "colab-lab-lease-recover",
            },
            timeout=timeout,
        )
    except Exception as exc:  # noqa: BLE001 - requests 异常类型很多，统一包装
        raise RuntimeError(f"assign 只读查询失败：{type(exc).__name__}") from exc
    if r.status_code != 200:
        raise RuntimeError(f"assign 只读查询失败：HTTP {r.status_code}")
    body = r.text or ""
    if body.startswith(")]}'"):
        body = body[body.index("\n") + 1 :]
    try:
        doc = json.loads(body)
    except (ValueError, TypeError):
        return {}
    entries = doc.get("assignments") if isinstance(doc, dict) else None
    if not isinstance(entries, list):
        return {}
    want = str(endpoint or "")
    for entry in entries:
        assignment = _assignment_from_entry(entry)
        if not assignment:
            continue
        if want and assignment.get("endpoint") == want:
            return assignment
    return {}


class _RefreshingKeepalive:
    """每 60s 重新取账号 token 再 ping Colab keep-alive。

    为什么不用 cr.start_keepalive：它把 access token 固定在启动时刻，OAuth access
    token 1h 就过期，之后 ping 静默 401，runtime 被回收——2026-11-23 就是因此
    9 条租约同时 "stopped"。这里用 token_for(account) 每次都取最新 token。
    返回对象兼容 threading.Event 的 set()/is_set() 接口。
    """

    def __init__(
        self, token_for: Callable[[str], str], account: str, endpoint: str, initial_token: str = ""
    ):
        import threading as _t

        self._event = _t.Event()
        self._token_for = token_for
        self._account = account
        self._endpoint = endpoint
        self._initial = initial_token
        self._last_status = 0
        self._thread = _t.Thread(target=self._run, name="lease-keepalive", daemon=True)
        self._thread.start()
    def _run(self) -> None:
        import requests
        from mcp_server_colab_exec import colab_runtime as cr

        prev_ok = True
        failures = 0
        while not self._event.is_set():
            status = 0
            try:
                tok = self._token_for(self._account) or self._initial
                headers = cr._colab_headers(tok, {"X-Colab-Tunnel": "Google"})
                r = requests.get(
                    f"{cr.COLAB_API}/tun/m/{self._endpoint}/keep-alive/",
                    headers=headers,
                    params={"authuser": "0"},
                    timeout=15,
                )
                status = int(r.status_code)
                self._last_status = status
            except Exception:  # noqa: BLE001 - keepalive 失败不该杀掉租约线程
                status = 0
            # 保活只看状态码：200→非 200（或被回收/网络错）立即告警；持续
            # 失败到第 3 次再告一次（不刷屏）；恢复 200 打 info。
            if status == 200:
                if not prev_ok:
                    logger.info(
                        "lease keepalive recovered account=%s endpoint=%s "
                        "consecutive_failures=%d",
                        self._account,
                        self._endpoint,
                        failures,
                    )
                prev_ok = True
                failures = 0
            else:
                failures += 1
                if prev_ok:
                    logger.warning(
                        "lease keepalive unhealthy account=%s endpoint=%s status=%s",
                        self._account,
                        self._endpoint,
                        status or "error",
                    )
                elif failures == 3:
                    logger.warning(
                        "lease keepalive failing account=%s endpoint=%s "
                        "consecutive_failures=%d status=%s",
                        self._account,
                        self._endpoint,
                        failures,
                        status or "error",
                    )
                prev_ok = False
            self._event.wait(60)

    def set(self) -> None:
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()


def refreshing_start_keepalive(
    token_for: Callable[[str], str], account: str, endpoint: str
) -> _RefreshingKeepalive:
    return _RefreshingKeepalive(token_for, account, endpoint)


def default_create_session(proxy_url: str, proxy_token: str) -> str:
    return _runtime().create_session(proxy_url, proxy_token)


def default_execute_code(
    proxy_url: str,
    proxy_token: str,
    kernel_id: str,
    code: str,
    *,
    timeout: int,
    access_token: str,
    endpoint: str,
) -> tuple[str, str, int]:
    return _runtime().execute_code(
        proxy_url,
        proxy_token,
        kernel_id,
        code,
        timeout=timeout,
        access_token=access_token,
        endpoint=endpoint,
    )


def default_unassign(token: str, endpoint: str) -> Any:
    return _runtime().unassign_runtime(token, endpoint)


def default_workspace_fetch(root: str = WORKSPACE_SRC_ROOT) -> bytes:
    """从控制面本地工作目录打 tarball（gzip）。失败抛异常，由调用方消化。

    源是 admin 容器里只读挂载的控制面目录（默认 /home/collin，newapi 在
    它下面）。不再 ssh 到执行端：那台机器已下线，而且控制面才是最新源。
    只取 WORKSPACE_PATHS 点名的路径，且排除任意层级的 node_modules。
    """
    src_root = Path(root).expanduser()
    missing = [p for p in WORKSPACE_PATHS if not (src_root / p).exists()]
    if missing:
        raise RuntimeError(f"workspace source missing: {', '.join(missing)} under {src_root}")
    cmd = [
        "tar",
        "-czf",
        "-",
        "-C",
        str(src_root),
        "--exclude=node_modules",
        "--exclude=*/node_modules",
        "--",
        *WORKSPACE_PATHS,
    ]
    r = subprocess.run(cmd, capture_output=True, timeout=WORKSPACE_SYNC_TIMEOUT_S)
    if r.returncode != 0:
        raise RuntimeError(
            f"workspace fetch failed rc={r.returncode} "
            f"{(r.stderr or b'')[-200:].decode('utf-8', 'replace')}"
        )
    if not r.stdout:
        raise RuntimeError("workspace fetch returned empty tarball")
    return r.stdout


def sha256_file(path: str | Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _redact(text: Any, *secrets: str) -> str:
    out = str(text or "")
    for secret in secrets:
        if secret:
            out = out.replace(secret, "…")
    return out[:MAX_ERROR_CHARS]


def _lost_reason_from(exc: Exception) -> str:
    """把恢复异常归类成稳定的 lost_reason（只用异常类型和已知常量子串，
    不含 token/敏感信息；colab_api_error 后只跟异常类型名，不跟原文）。"""
    msg = str(exc)
    if "endpoint 不一致" in msg:
        return "endpoint_changed"
    if "bridge serve 不在了" in msg:
        return "serve_unresponsive"
    name = type(exc).__name__
    if name in (
        "ConnectionError",
        "TimeoutError",
        "ConnectTimeout",
        "ReadTimeout",
        "ConnectionResetError",
    ):
        return "colab_api_error:" + name
    return "recover_failed:" + name


def _marker(stdout: str, name: str) -> str | None:
    m = re.search(rf"^{re.escape(name)}\s+(.+)$", stdout or "", re.M)
    return m.group(1).strip() if m else None


# —— bootstrap（在 Colab kernel 里执行）——

DEFAULT_ARTIFACT_CACHE = "/work/.cache/colab-lab/artifacts"
DEFAULT_ARTIFACT_MANIFEST = "/work/.colab-lab/manifest.json"


def default_artifacts_path() -> str:
    return str(Path(__file__).resolve().parent / "artifacts-colab.json")


def load_artifacts(path: str = "") -> dict[str, Any]:
    """读取远端工件清单；文件缺失/损坏时返回空清单。

    清单本身不含秘密，只描述“从哪下载、期望 sha256、装到哪”。下载失败不应
    让整个 lease 失败：bridge/pi 仍然可用，只是 ACP adapter 暂时不可用。
    """
    empty = {
        "version": 1,
        "cache_dir": DEFAULT_ARTIFACT_CACHE,
        "manifest_path": DEFAULT_ARTIFACT_MANIFEST,
        "artifacts": [],
        "links": [],
    }
    try:
        doc = json.loads(Path(path or default_artifacts_path()).read_text())
    except (OSError, ValueError):
        return empty
    if not isinstance(doc, dict):
        return empty
    out = dict(empty)
    out.update({k: doc[k] for k in ("version", "cache_dir", "manifest_path") if k in doc})
    rows = doc.get("artifacts")
    if isinstance(rows, list):
        out["artifacts"] = [r for r in rows if isinstance(r, dict) and r.get("name")]
    links = doc.get("links")
    if isinstance(links, list):
        out["links"] = [
            link
            for link in links
            if isinstance(link, dict) and link.get("path") and link.get("target")
        ]
    return out


def _pi_version_from_package(package: str) -> str:
    """从 @scope/pi-coding-agent@x.y.z 提取版本号；取不到返回空。

    PLUG-PROVIDER lane 起实现抽到 ``provider_bootstrap.pi_version_from_package``
    共享（语义不变，原正则一字未改）；此处保留同名入口兼容存量调用与测试。
    懒导入避免与 provider_bootstrap 的模块级导入成环。
    """
    try:
        from provider_bootstrap import pi_version_from_package

        return pi_version_from_package(package)
    except Exception:  # noqa: BLE001 — 共享模块不可用时退回原实现，绝不改语义
        import re as _re

        m = _re.search(r"@(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)$", package.strip())
        return m.group(1) if m else ""


# 用 .replace 而不是 f-string：脚本里本身有大量 {}，f-string 可读性太差。
def _quote(value: Any) -> str:
    """替换进 bootstrap 的字面量：用 Python repr，token 里即便有引号也安全。"""
    return repr(value)


def _render(template: str, values: dict[str, Any]) -> str:
    out = template
    for key, value in values.items():
        out = out.replace("@@" + key + "@@", _quote(value))
    return out


def build_bootstrap(
    cfg: LeaseConfig, relay_token: str, lease_id: str = "", expires_at: float | None = None,
    *, include_blocking_wait: bool = True,
) -> str:
    """生成 Colab 侧执行的 Python。**只在内存里存在，不落 state/日志。**

    ``relay_token`` 是 bridge relay 的共享密钥（与 relay 的 RELAY_TOKEN 一致），
    不是 Colab 账号的 OAuth token。账号 token 只用于 allocate/execute API。
    """
    manifest = (
        load_artifacts(cfg.artifacts_path)
        if cfg.artifacts_enabled
        else {
            "cache_dir": DEFAULT_ARTIFACT_CACHE,
            "manifest_path": DEFAULT_ARTIFACT_MANIFEST,
            "artifacts": [],
            "links": [],
        }
    )
    rendered = _render(
        _BOOTSTRAP_TEMPLATE,
        {
            "BRIDGE_URL": cfg.bridge_url,
            "BRIDGE_SHA": cfg.bridge_sha256,
            "BRIDGE_BIN": cfg.bridge_install_path,
            "RELAY": cfg.relay_url,
            "NAME": cfg.name,
            "ROOTS": cfg.roots,
            "MAX_JOBS": cfg.max_jobs,
            "MAX_SESSIONS": cfg.max_sessions,
            "SESSION_MEM_MB": cfg.session_mem_mb,
            "SESSION_IDLE": cfg.session_idle,
            "TIMEOUT": cfg.timeout,
            "DETACH_GRACE": cfg.detach_grace,
            "SUSPEND_TTL": cfg.suspend_ttl,
            "LOG": cfg.log_path,
            "PIDFILE": cfg.pid_path,
            "RELAY_TOKEN": relay_token,
            "PI_PACKAGE": cfg.pi_package,
            "PI_ENABLED": bool(cfg.pi_enabled),
            "PI_VERSION": _pi_version_from_package(cfg.pi_package),
            "ARTIFACT_CACHE": manifest["cache_dir"],
            "ARTIFACT_MANIFEST": manifest["manifest_path"],
            "ARTIFACTS": manifest["artifacts"],
            "LINKS": manifest.get("links") or [],
            "REAP_ENFORCE": bool(cfg.reap_enforce),
            "REAP_MIN_AGE": int(cfg.reap_min_age_s),
            "BOOTSTRAP_BLOCKING_DEFAULT": bool(cfg.bootstrap_blocking),
            "RUNTIME_ID": lease_id,
            "LEASE_EXPIRES": int(expires_at or 0),
            "ACCELERATOR": cfg.display_accelerator,
        },
    )
    # V1 裁决已定：默认渲染恒追加后缀（env 开关可覆盖渲染默认，字节不一致
    # 但默认关时 wait_for_bridge 立即返回）。include_blocking_wait=False 只
    # 用于阻塞配置下 _bootstrap 的首阶段 cell：该 cell 只启动 serve 并
    # 返回，等待由同 kernel 的第二阶段独立 wait cell 承担（见
    # build_blocking_wait_script），这样 STARTING->ACTIVE 迁移不会被
    # 最长 13h 的等待 cell 卡住。默认 True 保持既有渲染/默认关行为不变。
    if include_blocking_wait:
        rendered += _render(
            _BLOCKING_BOOTSTRAP_SUFFIX,
            {"BOOTSTRAP_BLOCKING_DEFAULT": bool(cfg.bootstrap_blocking)},
        )
    return rendered


def build_blocking_wait_script(cfg: LeaseConfig, pid: Any) -> str:
    """生成第二阶段阻塞等待 cell（F3，与首阶段 bootstrap 同一 live kernel）。

    只依赖 ``@@LOG@@``/``@@PID@@`` 与公共后缀：后缀里的
    ``wait_for_bridge`` 仍先读远端 ``BRIDGE_BOOTSTRAP_BLOCKING``，env 显式
    关闭时立即返回（与首阶段渲染同一 env 语义）；env 未设时渲染默认
    ``True`` 使本 cell 进入心跳等待。pid 取首阶段 ``__BRIDGE_PID__``
    marker，非法值原样传入（远端 int() 失败即走退出路径，与后缀既有
    语义一致）。
    """
    try:
        pid_value: Any = int(pid)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        pid_value = pid
    header = _render(
        _BLOCKING_WAIT_TEMPLATE, {"LOG": cfg.log_path, "PID": pid_value}
    )
    return header + _render(
        _BLOCKING_BOOTSTRAP_SUFFIX, {"BOOTSTRAP_BLOCKING_DEFAULT": True}
    )


def build_kill_script(cfg: LeaseConfig) -> str:
    return _render(_KILL_TEMPLATE, {"NAME": cfg.name, "PIDFILE": cfg.pid_path})


def build_probe_script(cfg: LeaseConfig) -> str:
    return _render(_PROBE_TEMPLATE, {"NAME": cfg.name})


# —— 租约管理器 ——


class LeaseManager:
    """状态机 + 持久化 + 后台线程。所有远端副作用都可注入。"""

    def __init__(
        self,
        store: Any,
        *,
        token_for: Callable[[str], str],
        relay_token: str = "",
        config: LeaseConfig | None = None,
        allocate: Callable[..., dict[str, Any]] | None = None,
        start_keepalive: Callable[[str, str], Any] | None = None,
        create_session: Callable[[str, str], str] | None = None,
        execute_code: Callable[..., tuple] | None = None,
        unassign: Callable[[str, str], Any] | None = None,
        workspace_fetch: Callable[[], bytes] | None = None,
        now: Callable[[], float] | None = None,
        allocate_existing: Callable[..., dict[str, Any]] | None = None,
    ) -> None:
        self.store = store
        self.token_for = token_for
        # bridge relay 的共享密钥，和 Colab 账号 OAuth token 是两回事。
        self.relay_token = relay_token or ""
        self.cfg = config or LeaseConfig()
        self.allocate = allocate or default_allocate
        #: P0-3：恢复路径只用这个**只读**查活回调；即使生产 allocate 被注入，
        #: _recover 也不会调用它。（测试注入 allocate 不再能证明恢复性创建，
        #: 必须显式给 allocate_existing。）
        self.allocate_existing = allocate_existing or default_allocate_existing
        self.start_keepalive = start_keepalive or default_start_keepalive
        self._custom_start_keepalive = start_keepalive is not None
        self.create_session = create_session or default_create_session
        self.execute_code = execute_code or default_execute_code
        self.unassign = unassign or default_unassign
        self.workspace_fetch = workspace_fetch or (
            lambda: default_workspace_fetch(self.cfg.workspace_src_root)
        )
        self.now = now or time.time
        self._lock = threading.RLock()
        self._live: dict[str, dict[str, Any]] = {}
        self._threads: set[threading.Thread] = set()
        #: 每个租约一个取消事件：stop 与 bootstrap 并发时，bootstrap 必须在
        #: 远端进程启动前/后看到它，不能把已停止的租约重新写成 active。
        self._cancel: dict[str, threading.Event] = {}
        self._publish_lock = threading.Lock()
        self._stopping: set[str] = set()
        self._stop = threading.Event()
        #: 死亡事件路径的“立刻探活”信号：request_probe() 置位，监控线程提前醒来。
        #: 只改变探活**时机**，探活间隔/失败阈值（config.py）的语义不变。
        self._probe_wake = threading.Event()
        self._monitor: threading.Thread | None = None
        self._probing: set[str] = set()
        #: 探活成功计数器：每 10 次成功打一条汇总（P0 观测补齐，不刷屏）。
        self._probe_ok: dict[str, int] = {}
        #: workspace sync 正在跑的租约：monitor 每 30s 扫一遍，防止年龄到达
        #: sync_min_age_s 后重复 spawn 上传线程。
        self._syncing: set[str] = set()
        #: RotationController 接管后为 True：_monitor_loop 不再跑旧的
        #: maybe_rotate（单租约“停旧建新”），避免两套轮换互相打架。
        #: 回退：把控制器停掉（enabled=false）并把本标志置回 False，
        #: maybe_rotate 立即恢复为唯一的轮换路径。
        self.rotation_managed: bool = False

    # —— 查询 ——

    def list(self) -> list[dict[str, Any]]:
        return self.store.leases()

    def get(self, lease_id: str) -> dict[str, Any]:
        rec = self.store.find_lease(lease_id)
        if rec is None:
            raise LeaseNotFound(f"没有这个租约：{lease_id}", "lease_not_found")
        return rec

    def holding_slugs(self) -> set[str]:
        return {
            r["account"]
            for r in self.store.leases()
            if r.get("status") in HOLDING_STATUSES and r.get("account")
        }

    def _nbh(self, account: str, name: str | None = None) -> str:
        return notebook_hash_for(account, name or self.cfg.name)

    def _lease_cfg(self, rec: dict[str, Any]) -> LeaseConfig:
        """per-lease 配置：bootstrap/kill/probe 模板里的 NAME 取租约自己的名。

        同名热备会顶掉旧隧道（bridge relay 语义），所以 warm 必须用自己的
        backend 名；这里只换 name，其余配置与全局一致。
        """
        return replace(self.cfg, name=rec.get("name") or self.cfg.name)

    def any_holding(self) -> dict[str, Any] | None:
        """全系统任意账号的 holding 租约（不按账号过滤）。

        ``ensure`` 的轮转门用它：接管后 active 合法地住在非 primary 账号上，
        只按账号看会把“primary 没租约”误判成需要新建。
        """
        for rec in self.store.leases():
            if rec.get("status") in HOLDING_STATUSES:
                return rec
        return None

    def _holding_for(self, account: str) -> dict[str, Any] | None:
        for rec in self.store.leases():
            if rec.get("account") == account and rec.get("status") in HOLDING_STATUSES:
                return rec
        return None

    def _holding_for_name(self, name: str) -> dict[str, Any] | None:
        for rec in self.store.leases():
            if rec.get("name") == name and rec.get("status") in HOLDING_STATUSES:
                return rec
        return None

    # —— 线程 ——

    def _spawn(self, target: Callable[..., Any], *args: Any) -> threading.Thread:
        t = threading.Thread(target=target, args=args, daemon=True, name=f"lease-{target.__name__}")
        with self._lock:
            self._threads.add(t)
        t.start()
        return t

    def _forget(self, t: threading.Thread) -> None:
        with self._lock:
            self._threads.discard(t)

    # —— 公开状态发布 ——

    def _update(self, lease_id: str, **fields: Any) -> dict[str, Any] | None:
        """所有租约状态变更都走这里，保证 bridge 侧的公开视图不会滞后。"""
        rec = self.store.update_lease(lease_id, **fields)
        self._publish()
        return rec

    def _update_if(self, lease_id: str, expected: str, **fields: Any) -> dict[str, Any] | None:
        """条件状态迁移；返回 None 说明另一个线程已经改了状态（例如 stop 赢了）。"""
        rec = self.store.update_lease_if(lease_id, expected, **fields)
        self._publish()
        return rec

    def _cancel_event(self, lease_id: str) -> threading.Event | None:
        with self._lock:
            return self._cancel.get(lease_id)

    def _kill_remote(
        self,
        proxy_url: str,
        proxy_token: str,
        kernel_id: str,
        token: str,
        endpoint: str,
        cfg: LeaseConfig | None = None,
    ) -> None:
        """取消竞态兜底：bootstrap 已经拉起远端 serve 时，stop 可能已经错过了它。"""
        if not kernel_id:
            return
        try:
            self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                build_kill_script(cfg or self.cfg),
                timeout=60,
                access_token=token,
                endpoint=endpoint,
            )
        except Exception:  # noqa: BLE001 — 清理失败只影响远端进程，不能改租约状态
            pass

    def _abort_bootstrap(
        self, lease_id: str, keepalive: Any, token: str, endpoint: str, *, unassign_runtime: bool
    ) -> None:
        """bootstrap 发现自己被取消后的收尾：停续命、清 live、按需释放 runtime。"""
        if keepalive is not None:
            try:
                keepalive.set()
            except Exception:  # noqa: BLE001
                pass
        with self._lock:
            self._live.pop(lease_id, None)
        if unassign_runtime and token and endpoint:
            try:
                self.unassign(token, endpoint)
            except Exception:  # noqa: BLE001
                pass

    def _publish(self) -> None:
        """把非敏感租约元数据原子写到 cfg.state_file。

        bridge 调度器据此判断"租约是否 active / 还剩多久 / 是否该排空"。
        绝不写 token、proxy_token、OAuth 账号密码；异常也只影响这个只读视图，
        不能让租约本身失败。
        """
        path = str(getattr(self.cfg, "state_file", "") or "")
        if not path:
            return
        # per-lease 发布（热轮转）：每行 backend 取租约自己的 name，
        # warm 和 active 各占一行；bridge 按 role/draining 区分。
        # 旧记录没有 name 时退回全局 state_backend/cfg.name。
        fallback_backend = str(getattr(self.cfg, "state_backend", "") or self.cfg.name)
        rows = []
        for rec in self.store.leases():
            rows.append(
                {
                    "backend": rec.get("name") or fallback_backend,
                    "account": rec.get("account") or "",
                    "id": rec.get("id") or "",
                    "status": rec.get("status") or "",
                    "accelerator": rec.get("accelerator") or "",
                    # degraded 是独立布尔字段（不是 status 值）：bridge 看到它只停
                    # 接新会话，不影响已有会话接续；status 仍为 active 才能继续探活。
                    "degraded": bool(rec.get("degraded")),
                    "rotation": rec.get("rotation") or "",
                    "rotated_from": rec.get("rotated_from") or "",
                    "rotated_from_endpoint": rec.get("rotated_from_endpoint") or "",
                    "probe_failures": int(rec.get("probe_failures") or 0),
                    "last_probe_at": int(rec.get("last_probe_at") or 0),
                    "last_error": (rec.get("error") or "")[:MAX_ERROR_CHARS],
                    "lost_reason": rec.get("lost_reason") or "",
                    "endpoint": rec.get("endpoint") or "",
                    # bridge 侧按 int64 解析（docs/LEASE-ROTATION.md §7.1）；浮点
                    # 时间戳会让 Go 的 encoding/json 直接拒绝整个文件。
                    "expires_at": int(rec.get("expires_at") or 0),
                    "started": int(rec.get("started") or 0),
                    "updated": int(rec.get("updated") or 0),
                    "role": rec.get("role") or "",
                    "draining": bool(rec.get("draining")),
                    "draining_since": int(rec.get("draining_since") or 0),
                    "unassigned": bool(rec.get("unassigned")),
                }
            )
        doc = {"version": 1, "updated": int(self.now()), "leases": rows}
        # _publish 会被 bootstrap / stop / probe 多个线程同时调用；共用
        # pid-only 临时文件会让两次写互相截断，最终 replace 一份半截 JSON。
        with self._publish_lock:
            try:
                target = Path(path).expanduser()
                target.parent.mkdir(parents=True, exist_ok=True)
                os.chmod(target.parent, 0o700)
                tmp = target.with_name(f".{target.name}.tmp{os.getpid()}-{threading.get_ident()}")
                fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                try:
                    with os.fdopen(fd, "w") as f:
                        json.dump(doc, f, ensure_ascii=False, indent=2, allow_nan=False)
                        f.flush()
                        os.fsync(f.fileno())
                    os.replace(tmp, target)
                finally:
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
            except (OSError, ValueError):
                # 公开视图写失败不能影响租约本身；ValueError 只会来自
                # 非有限数（旧记录），宁可本轮不发布也不写坏契约文件。
                pass
            # 统一 provider 状态发布（冻结契约）：与公开视图同一拍、同一锁内
            # 顺带写 provider-status/colab.json；事件由快照差分生成
            # （onboard/register/drain/offboard/health），失败静默不影响租约。
            try:
                pstatus.publish_status(
                    "colab",
                    kind="leased",
                    backends=[
                        {
                            "name": row["backend"],
                            "state": row["status"],
                            "health_ok": not row["degraded"] and row["probe_failures"] == 0,
                            "sessions": {"active": 0, "max": int(getattr(self.cfg, "max_sessions", 0) or 0)},
                            "lease": {"role": row["role"], "expires_at": row["expires_at"]},
                            "instance_id": row["id"],
                        }
                        for row in rows
                    ],
                    preferred=str(Path(path).expanduser().parent),
                    now=float(self.now()),
                    logger=logger,
                )
            except Exception:  # noqa: BLE001 — 状态发布失败不能影响租约本身
                pass

    # —— 创建 ——

    def create(
        self,
        account: str,
        *,
        name: str | None = None,
        role: str = "active",
        ttl_s: float | None = None,
        async_: bool = True,
    ) -> dict[str, Any]:
        account = (account or "").strip()
        if not account:
            raise LeaseError("必须指定账号", "invalid_account")
        # pool 是资源池成员：与 warm 一样走完整的 create/bootstrap 流程
        # （不另起 bootstrap 路径），只是不能被 promote 接棒成 active。
        if role not in ("active", "warm", "pool"):
            raise LeaseError(f"role 只能是 active/warm/pool：{role!r}", "invalid_role")
        lease_name = validate_lease_name((name or self.cfg.name).strip())
        if not self.relay_token:
            raise LeaseError(
                "未配置执行端 relay token（admin --relay-token-file，"
                "必须与 relay 的 RELAY_TOKEN 一致）",
                "relay_token_missing",
            )
        # pool 成员与 warm 共用同一 TTL window：都按 cfg.ttl_s（或显式
        # ttl_s）算 expires_at，没有按角色区分的过期策略。
        ttl = self.cfg.ttl_s if ttl_s is None else ttl_s
        if ttl is not None:
            ttl = float(ttl)
            # NaN/inf 会让 expires_at 永远不满足 now >= expires，监控永远不回收。
            if not math.isfinite(ttl):
                raise LeaseError("ttl_s 必须是有限数", "bad_ttl")
            if ttl <= 0:
                ttl = None
        lease_id = uuid.uuid4().hex[:12]
        now = self.now()
        rec = {
            "id": lease_id,
            "account": account,
            "status": LEASE_STARTING,
            "accelerator": self.cfg.display_accelerator,
            "name": lease_name,
            "created": now,
            "updated": now,
            "started": None,
            "finished": None,
            "expires_at": (now + ttl) if ttl else None,
            "endpoint": None,
            "pid": None,
            "log": self.cfg.log_path,
            "bridge_sha256": self.cfg.bridge_sha256,
            "pi_version": None,
            "node_version": None,
            "error": None,
            "reason": None,
            "recovered": False,
            "degraded": False,
            "probe_failures": 0,
            "rotation": None,
            "role": role,
            "draining": False,
            "draining_since": None,
            "rotated_from": None,
            "rotated_from_endpoint": None,
            "lost_reason": None,
            "last_probe_at": None,
            "unassigned": False,
        }
        # check-then-add 必须原子：两个并发 POST /api/leases 否则都能通过
        # _holding_for，给同一个账号建两个租约、抢同一个 runtime 槽位。
        # per-lease 再加一道：同一 backend 名也只允许一个 holding 租约，
        # 否则 warm 和 active 同名会互相顶掉 relay 隧道。
        with self._lock:
            if self._holding_for(account):
                raise LeaseConflict(f"账号 {account} 已经被一个租约占用", "lease_conflict")
            clash = self._holding_for_name(lease_name)
            if clash is not None:
                raise LeaseConflict(
                    f"backend 名 {lease_name} 已被租约 {clash.get('id')} 占用",
                    "lease_conflict",
                )
            self._cancel[lease_id] = threading.Event()
            try:
                self.store.add_lease(rec)
            except Exception:
                self._cancel.pop(lease_id, None)
                raise
        self._publish()
        survival_log.record(
            "colab",
            account,
            lease_id,
            survival_log.EVENT_REGISTER_START,
            {"name": lease_name, "role": role, "accelerator": self.cfg.display_accelerator},
            ts=now,
        )
        if async_:
            self._spawn(self._bootstrap, lease_id, account)
        else:
            self._bootstrap(lease_id, account)
        return self.get(lease_id)

    # —— 热轮转角色（RotationController 用）——
    #
    # 这些方法只改租约记录的状态字段，不碰远端；真正的 create/stop
    # 仍走 create()/stop()。draining/promote 与 proxy 目标切换的顺序
    # 见 harness/rotation_controller.py 与 docs/LEASE-ROTATION.md §2.1。
    # 注意：release_runtime 不能叫 unassign——__init__ 里注入的远端
    # unassign 可调用对象已经占了 self.unassign 这个属性名。

    def mark_draining(self, lease_id: str) -> dict[str, Any]:
        """把 active 租约标为 draining：不再接新流量，只等在跑的排空。"""
        survival_log.record(
            "colab",
            (self.get(lease_id) or {}).get("account") or "",
            lease_id,
            survival_log.EVENT_DRAINING,
            {},
            ts=self.now(),
        )
        rec = self.get(lease_id)
        if rec.get("status") != LEASE_ACTIVE:
            raise LeaseBadState(
                f"只有 active 租约能进 draining，当前是 {rec.get('status')}",
                "lease_bad_state",
            )
        if rec.get("draining"):
            return rec
        return (
            self._update(lease_id, draining=True, draining_since=self.now(), updated=self.now())
            or rec
        )

    def clear_draining(self, lease_id: str) -> dict[str, Any]:
        """取消 draining（后继失败时回到“继续用当前”的状态）。"""
        rec = self.get(lease_id)
        if not rec.get("draining"):
            return rec
        return (
            self._update(lease_id, draining=False, draining_since=None, updated=self.now()) or rec
        )

    def promote(self, lease_id: str) -> dict[str, Any]:
        """warm/pool 接棒：role 改为 active，并清掉 draining。

        只有 role=warm 或 role=pool 的租约能接棒。pool→active 是接管路径：
        active 死亡且无 warm 就绪时，rotation.plan 会挑一个健康的池租约
        直接提升（比 bootstrap 更快，且不需要空闲账号）。plan 只在
        active 已死（None 或 failed/lost）且无 ready warm 时才对 pool
        发 Promote，正常轮转仍只 promote warm；pool 成员的日常扩缩容
        仍由池自己管理，不走这里。
        """
        rec = self.get(lease_id)
        if rec.get("role") not in ("warm", "pool"):
            raise LeaseBadState(
                f"只有 warm/pool 租约能 promote，当前 role 是 {rec.get('role')!r}",
                "lease_bad_state",
            )
        if rec.get("status") not in (LEASE_STARTING, LEASE_ACTIVE):
            raise LeaseBadState(
                f"只有 starting/active 租约能 promote，当前是 {rec.get('status')}",
                "lease_bad_state",
            )
        survival_log.record(
            "colab",
            rec.get("account") or "",
            lease_id,
            survival_log.EVENT_ACTIVE,
            {"role": "promoted"},
            ts=self.now(),
        )
        return (
            self._update(
                lease_id, role="active", draining=False, draining_since=None, updated=self.now()
            )
            or rec
        )

    def find_by_name(self, name: str) -> dict[str, Any] | None:
        """按 backend 名找 holding 租约（控制器把 plan 的 backend 换算成 id 用）。"""
        for rec in self.store.leases():
            if rec.get("name") == name and rec.get("status") in HOLDING_STATUSES:
                return rec
        return None

    def note_abnormal_disconnect(
        self,
        backend: str,
        *,
        reason: str = "",
        dead_at: float | None = None,
        uptime_s: float | None = None,
    ) -> dict[str, Any] | None:
        """收到 relay 的“执行端异常断开”事件：把探活失败数抬到“再失败就 lost”。

        探活默认 60s 一次、4 次失败才判死（约 4 分钟），而 L2 的死亡事件是
        即时的。这里直接写 ``probe_failures = probe_fail_limit - 1``，下一次
        探活失败就走完整恢复 → 仍然探不到即 lost，把死亡确认压到 1 个探活
        周期。**不**在这里直接判 lost：留给探活做最终确认，避免事件误报
        （例如 relay 侧短暂闪断）把健康执行端停掉。

        计划内断开（StopLease/轮转/优雅退出）由调用方按 reason 过滤，不进来。
        找不到 holding 租约、或已经不是 ACTIVE 时返回 None。
        """
        rec = self.find_by_name(backend)
        if rec is None:
            return None
        if rec.get("status") != LEASE_ACTIVE:
            return None
        fail_limit = int(
            getattr(self.cfg, "probe_fail_limit", PROBE_FAIL_LIMIT) or PROBE_FAIL_LIMIT
        )
        target = max(1, fail_limit - 1)
        current = int(rec.get("probe_failures") or 0)
        fields: dict[str, Any] = {
            "updated": self.now(),
            "death_event_at": float(dead_at) if dead_at is not None else self.now(),
            "death_event_reason": str(reason or "")[:200],
        }
        if isinstance(uptime_s, (int, float)) and not isinstance(uptime_s, bool):
            fields["death_event_uptime_s"] = float(uptime_s)
        if current >= target:
            # 已经比“再失败一次就死”更靠前了：只记录事件，不回退计数。
            return self._update_if(rec["id"], LEASE_ACTIVE, **fields) or rec
        fields["probe_failures"] = target
        fields["last_probe_at"] = 0.0  # 让下一次探活立刻执行，不等 interval
        updated = self._update_if(rec["id"], LEASE_ACTIVE, **fields)
        if updated is not None:
            logger.warning(
                "executor abnormal disconnect backend=%s reason=%s uptime_s=%s "
                "probe_failures=%s->%s (lost on next failure)",
                backend,
                reason,
                uptime_s,
                current,
                target,
            )
        return updated

    def release_runtime(self, lease_id: str) -> dict[str, Any]:
        """释放已停止租约占用的 runtime（供 rotation.plan 的 UnassignLease 用）。

        只对终态租约做 best-effort 释放：失败只记 release_error，不抛错，
        避免控制器一个 tick 被一次 404 拖垮。holding 租约拒绝释放，
        否则会拔掉正在服务的执行端。
        """
        rec = self.get(lease_id)
        if rec.get("status") in HOLDING_STATUSES:
            raise LeaseBadState("holding 租约不能释放 runtime", "lease_bad_state")
        if rec.get("unassigned"):
            return rec
        account = rec.get("account") or ""
        endpoint = rec.get("endpoint") or ""
        error = None
        if account and endpoint:
            try:
                token = self.token_for(account)
                self.unassign(token, endpoint)
            except Exception as exc:  # noqa: BLE001 — 释放失败只记日志
                error = _redact(f"{type(exc).__name__}: {exc}")
        # 没有 endpoint 的终态租约没什么可释放的，直接标记。
        return (
            self._update(
                lease_id,
                unassigned=True,
                released_at=self.now(),
                release_error=error,
                updated=self.now(),
            )
            or rec
        )

    def ensure(
        self, account: str, *, ttl_s: float | None = None, async_: bool = True
    ) -> tuple[dict[str, Any], bool]:
        """幂等创建：已有 starting/active 租约直接复用，返回 (rec, created)。

        用于「提交任务前确保执行端在线」：cron/keepalive 可以反复调用，
        不会每次新开 runtime。stopping 的租约仍占着账号槽位，不能在这里
        重建（会与正在收尾的 kill/keepalive 抢同一台 runtime）。

        轮转接管中（``rotation_managed=True``）只看“全系统有没有 holding
        租约”：有就复用/跳过，绝不新建。未接管时保持原来的按账号行为。
        """
        account = (account or "").strip()
        if not account:
            raise LeaseError("必须指定账号", "invalid_account")
        existing = self._holding_for(account)
        if existing is not None:
            if existing.get("status") in (LEASE_STARTING, LEASE_ACTIVE):
                return existing, False
            raise LeaseConflict(
                f"账号 {account} 的租约正在 {existing.get('status')}，不能重建", "lease_conflict"
            )
        # 轮转接管后（rotation_managed=True）active 合法地住在别的账号上，
        # 只按账号查会把“primary 没租约”误判成要新建，于是造出第二个
        # role=active，被 plan() 的重复 active 清理停掉（2026-11-25 事故）。
        # 接管期间只要全系统还有 holding 租约就跳过；回退：rotation.json
        # enabled=false → rotation_managed=False，恢复旧的按账号行为。
        if self.rotation_managed:
            other = self.any_holding()
            if other is not None:
                logger.debug(
                    "lease ensure skipped account=%s: rotation managed, holding lease=%s account=%s",
                    account,
                    other.get("id"),
                    other.get("account"),
                )
                return other, False
        try:
            return self.create(account, ttl_s=ttl_s, async_=async_), True
        except LeaseConflict:
            # 并发 ensure：另一个调用先创建成功，复用它的结果。
            existing = self._holding_for(account)
            if existing is not None:
                return existing, False
            raise

    def _start_keepalive(self, token: str, endpoint: str, account: str) -> Any:
        """默认用会刷新 token 的实现；测试注入的 start_keepalive 原样沿用。"""
        if self._custom_start_keepalive:
            return self.start_keepalive(token, endpoint)
        return refreshing_start_keepalive(self.token_for, account, endpoint)

    def sync_workspace(self, lease_id: str) -> bool:
        """新租约就绪后：把控制面最新 /home/collin/newapi 推到 Colab runtime。

        同步失败返回 False（记日志，不阻塞租约）。分片 base64 经
        execute_code 写入远端，再解码解压到 /work/newapi。只在 bootstrap
        成功后由后台线程调用；此时租约已是 active、还没有会话在上面跑，
        覆盖是安全的。_recover 不调它（同一 runtime，/work 还在）。
        解压成功后另做两步（尽力而为，失败不影响返回值）：同步 git 凭证
        到 /work/gitcred-stage，并后台跑 npm ci 重建 node_modules。
        """
        live = dict(self._live.get(lease_id) or {})
        kernel_id = live.get("kernel_id") or ""
        if not kernel_id:
            logger.warning("workspace_sync_skip lease_id=%s reason=no-kernel", lease_id)
            return False
        # P0-4：生存门控——只有 role=active 且存活 ≥ sync_min_age_s 才值得
        # 传整份工作区。warm/pool 租约一个字节也不传（上传会把 bootstrap
        # 线程和 Colab 运行时带宽耗掉，而这些租约很可能 300s 后就被回收）。
        rec = self.store.find_lease(lease_id)
        if rec is None:
            logger.warning("workspace_sync_skip lease_id=%s reason=no-lease", lease_id)
            return False
        ok, why = self._sync_gate(rec, self.now())
        if not ok:
            logger.info(
                "workspace_sync_skip lease_id=%s role=%s reason=%s",
                lease_id,
                rec.get("role") or "none",
                why,
            )
            return False
        try:
            blob = self.workspace_fetch()
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "workspace_sync_failed lease_id=%s stage=fetch error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return False
        b64 = base64.b64encode(blob).decode("ascii")
        chunk = int(
            getattr(self.cfg, "workspace_chunk_chars", WORKSPACE_CHUNK_CHARS)
            or WORKSPACE_CHUNK_CHARS
        )
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        token = live.get("token") or ""
        endpoint = live.get("endpoint") or ""
        try:
            self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                "open('/tmp/newapi-sync.tar.gz.b64','w').close()\n"
                "print('__WORKSPACE_SYNC__ init')",
                timeout=60,
                access_token=token,
                endpoint=endpoint,
            )
            for i in range(0, len(b64), chunk):
                part = b64[i : i + chunk]
                code = (
                    f"open('/tmp/newapi-sync.tar.gz.b64','a').write({part!r})\n"
                    f"print('__WORKSPACE_SYNC__ chunk {i // chunk}')"
                )
                _o, _e, rc = self.execute_code(
                    proxy_url,
                    proxy_token,
                    kernel_id,
                    code,
                    timeout=120,
                    access_token=token,
                    endpoint=endpoint,
                )
                if rc != 0:
                    raise RuntimeError(f"chunk {i // chunk} rc={rc}")
                idx = i // chunk
                if idx and idx % 20 == 0:
                    logger.info(
                        "workspace_sync_progress lease_id=%s chunks=%d sent_bytes=%d "
                        "total_b64=%d",
                        lease_id,
                        idx,
                        i + len(part),
                        len(b64),
                    )
            done_code = (
                "import base64, tarfile\n"
                "raw = open('/tmp/newapi-sync.tar.gz.b64','rb').read()\n"
                "open('/tmp/newapi-sync.tar.gz','wb').write(base64.b64decode(raw))\n"
                "with tarfile.open('/tmp/newapi-sync.tar.gz','r:gz') as tf:\n"
                "    for m in tf.getmembers():\n"
                "        if m.name.startswith('/') or '..' in m.name.split('/'):\n"
                "            continue\n"
                "        tf.extract(m, '/work')\n"
                "import os\n"
                "os.unlink('/tmp/newapi-sync.tar.gz.b64')\n"
                "os.unlink('/tmp/newapi-sync.tar.gz')\n"
                "print('__WORKSPACE_SYNC__ ok')\n"
            )
            stdout, stderr, rc = self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                done_code,
                timeout=120,
                access_token=token,
                endpoint=endpoint,
            )
            if rc != 0:
                raise RuntimeError(f"extract rc={rc} {(stderr or stdout or '')[-200:]}")
            logger.info(
                "workspace_synced lease_id=%s bytes=%d chunks=%d",
                lease_id,
                len(blob),
                (len(b64) + chunk - 1) // chunk,
            )
            self._update_if(
                lease_id, LEASE_ACTIVE, workspace_synced_at=self.now(), updated=self.now()
            )
            # P0：工作区解压成功后，尽力而为地同步 git 凭证并后台跑 npm ci。
            # 这两步失败只记 warning，不影响 sync_workspace 的返回值。
            self._sync_git_credentials(lease_id, live)
            self._start_npm_ci(lease_id, live)
            return True
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "workspace_sync_failed lease_id=%s stage=upload error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return False

    def _sync_git_credentials(self, lease_id: str, live: dict) -> bool:
        """把控制面 git 凭证送到远端（尽力而为，失败只记 warning）。

        读本地 newapi/.secrets/git-credentials（容器只挂载了 newapi 目录，
        读不到宿主 ~/.git-credentials），经 execute_code 写到远端
        /work/gitcred-stage/.git-credentials（600），并配 credential.helper。
        失败不影响工作区同步本身。
        """
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        access_token = live.get("access_token") or ""
        kernel_id = live.get("kernel_id") or ""
        endpoint = live.get("endpoint") or ""
        if not kernel_id:
            return False
        try:
            cred_path = Path(self.cfg.workspace_src_root) / GIT_CREDENTIALS_SRC
            raw = cred_path.read_bytes()
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "gitcred_sync_skip lease_id=%s reason=no-local-cred error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return False
        b64 = base64.b64encode(raw).decode("ascii")
        code = (
            "import base64, os, subprocess\n"
            "os.makedirs('/work/gitcred-stage', exist_ok=True)\n"
            f"open({GIT_CREDENTIALS_DST!r}, 'wb').write(base64.b64decode({b64!r}))\n"
            f"os.chmod({GIT_CREDENTIALS_DST!r}, 0o600)\n"
            "subprocess.run(['git', 'config', '--global', 'credential.helper', "
            f"'store --file {GIT_CREDENTIALS_DST}'], check=True)\n"
            "print('__GITCRED__ ok')\n"
        )
        try:
            _o, _e, rc = self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=60,
                access_token=access_token,
                endpoint=endpoint,
            )
            if rc != 0:
                raise RuntimeError(f"gitcred rc={rc} {(_e or _o or '')[-200:]}")
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "gitcred_sync_failed lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return False
        logger.info("gitcred_synced lease_id=%s bytes=%d", lease_id, len(raw))
        return True

    def _start_npm_ci(self, lease_id: str, live: dict) -> bool:
        """在远端 /work/newapi 后台跑 npm ci（不阻塞，失败只记 warning）。

        用 Popen 脱离（start_new_session），execute_code 立刻返回，
        npm ci 在远端后台继续跑，日志写 /tmp/npm-ci.log。
        """
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        access_token = live.get("access_token") or ""
        kernel_id = live.get("kernel_id") or ""
        endpoint = live.get("endpoint") or ""
        if not kernel_id:
            return False
        code = (
            "import subprocess\n"
            "subprocess.Popen(['npm', 'ci'], cwd='/work/newapi', "
            f"stdout=open({NPM_CI_LOG!r}, 'w'), stderr=subprocess.STDOUT, start_new_session=True)\n"
            "print('__NPM_CI__ started')\n"
        )
        try:
            _o, _e, rc = self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=60,
                access_token=access_token,
                endpoint=endpoint,
            )
            if rc != 0:
                raise RuntimeError(f"npm-ci rc={rc} {(_e or _o or '')[-200:]}")
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "npm_ci_start_failed lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return False
        logger.info("npm_ci_started lease_id=%s log=%s", lease_id, NPM_CI_LOG)
        return True

    def _sync_gate(self, rec: dict[str, Any], now: float) -> tuple[bool, str]:
        """workspace sync 生存门控：role=active 且年龄 ≥ sync_min_age_s。

        返回 ``(ok, reason)``，reason 直接进 ``workspace_sync_skip`` 日志。
        年龄用``started``（bootstrap 完成时刻），回退 ``created``；两者缺失
        按“年龄 0”处理（不放行），宁可晚传也不给刚建好的租约白传 245MB。
        """
        role = str(rec.get("role") or "")
        if role != "active":
            return False, f"role={role or 'none'}"
        min_age = float(getattr(self.cfg, "sync_min_age_s", 900.0) or 0.0)
        stamp = rec.get("started") or rec.get("created") or 0.0
        try:
            age = float(now) - float(stamp)
        except (TypeError, ValueError):
            age = 0.0
        if age < min_age:
            return False, f"age={int(max(0.0, age))}s<{int(min_age)}s"
        return True, "ok"

    def _start_workspace_sync(self, lease_id: str) -> None:
        """按生存门控 spawn 一次 workspace sync（同一租约不重复上传）。"""
        with self._lock:
            if lease_id in self._syncing:
                return
            self._syncing.add(lease_id)
        self._spawn(self._sync_workspace_worker, lease_id)

    def _maybe_deferred_workspace_sync(self, rec: dict[str, Any], now: float) -> None:
        """monitor 每轮调：租约活到 sync_min_age_s 后再补一次同步。"""
        if not getattr(self.cfg, "sync_workspace", True):
            return
        if rec.get("workspace_synced_at"):
            return
        lease_id = str(rec.get("id") or "")
        if not lease_id or lease_id in self._syncing:
            return
        ok, _why = self._sync_gate(rec, now)
        if ok:
            self._start_workspace_sync(lease_id)

    def _sync_workspace_worker(self, lease_id: str) -> None:
        try:
            self.sync_workspace(lease_id)
        except Exception as exc:  # noqa: BLE001 — 单次同步失败不影响监控
            logger.warning(
                "workspace_sync_failed lease_id=%s stage=worker error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
        finally:
            with self._lock:
                self._syncing.discard(lease_id)
            self._forget(threading.current_thread())

    def _bootstrap(self, lease_id: str, account: str) -> None:
        token = ""
        keepalive = None
        endpoint = ""
        proxy_url = ""
        proxy_token = ""
        kernel_id = ""
        cancel = self._cancel_event(lease_id)
        try:
            rec = self.store.find_lease(lease_id)
            if rec is None or rec.get("status") != LEASE_STARTING:
                return
            token = self.token_for(account)
            assignment = self.allocate(
                token, self.cfg.accelerator, notebook_hash=self._nbh(account, rec.get("name"))
            )
            endpoint = assignment.get("endpoint") or ""
            if not endpoint:
                raise RuntimeError("allocate_runtime 没有返回 endpoint")
            keepalive = self._start_keepalive(token, endpoint, account)
            proxy_url = assignment.get("proxy_url") or ""
            proxy_token = assignment.get("proxy_token") or ""
            with self._lock:
                self._live[lease_id] = {
                    "token": token,
                    "endpoint": endpoint,
                    "proxy_url": proxy_url,
                    "proxy_token": proxy_token,
                    "kernel_id": None,
                    "keepalive": keepalive,
                }
            # stop 可能发生在 allocate / create_session 之间：尽快让出，别再把
            # 一个用户已经取消的 runtime 引导起来。
            if cancel is not None and cancel.is_set():
                self._abort_bootstrap(lease_id, keepalive, token, endpoint, unassign_runtime=True)
                return
            kernel_id = self.create_session(proxy_url, proxy_token)
            with self._lock:
                if lease_id in self._live:
                    self._live[lease_id]["kernel_id"] = kernel_id
            if cancel is not None and cancel.is_set():
                # 远端 serve 还没启动；释放刚分配的 runtime，避免孤儿。
                self._abort_bootstrap(lease_id, keepalive, token, endpoint, unassign_runtime=True)
                return
            # F3 两阶段（仅阻塞配置）：首阶段 cell 不含等待段，只启动 serve
            # 并返回，好让下面的 rc/marker 检查与 STARTING->ACTIVE 迁移先
            # 发生；ACTIVE 之后再用同一 live kernel 发独立 wait cell。第二
            # 阶段超时在那一步单独给。默认关走原单 cell 路径（include=True、
            # 原超时），行为不变。
            blocking = bool(self.cfg.bootstrap_blocking)
            code = build_bootstrap(
                self._lease_cfg(rec),
                self.relay_token,
                lease_id=lease_id,
                expires_at=rec.get("expires_at"),
                include_blocking_wait=not blocking,
            )
            stdout, stderr, rc = self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=self.cfg.bootstrap_timeout_s,
                access_token=token,
                endpoint=endpoint,
            )
            if cancel is not None and cancel.is_set():
                self._kill_remote(
                    proxy_url, proxy_token, kernel_id, token, endpoint, cfg=self._lease_cfg(rec)
                )
                self._abort_bootstrap(lease_id, keepalive, token, endpoint, unassign_runtime=False)
                return
            if rc != 0 or _marker(stdout or "", "__BRIDGE_BOOTSTRAP__") != "ok":
                raise RuntimeError(
                    "bootstrap 失败："
                    + _redact((stderr or stdout or "")[-MAX_ERROR_CHARS:], token, self.relay_token)
                )
            now = self.now()
            # compare-and-set：stop 若已把状态改成 stopping/stopped，这里必须失败，
            # 不能把租约“复活”成 active。远端 serve 已经起来，补一刀 kill。
            updated = self._update_if(
                lease_id,
                LEASE_STARTING,
                status=LEASE_ACTIVE,
                endpoint=endpoint,
                updated=now,
                started=now,
                pid=_marker(stdout or "", "__BRIDGE_PID__"),
                node_version=_marker(stdout or "", "__BRIDGE_NODE__"),
                pi_version=_marker(stdout or "", "__BRIDGE_PI__"),
                error=None,
            )
            if updated is None:
                self._kill_remote(
                    proxy_url, proxy_token, kernel_id, token, endpoint, cfg=self._lease_cfg(rec)
                )
                self._abort_bootstrap(lease_id, keepalive, token, endpoint, unassign_runtime=False)
                return
            survival_log.record(
                "colab",
                account,
                lease_id,
                survival_log.EVENT_ACTIVE,
                {"endpoint": endpoint, "pi_version": updated.get("pi_version")},
                ts=now,
            )
            # 新租约就绪：后台同步工作目录（不阻塞，失败不影响租约）。
            # P0-4：只有年龄已达 sync_min_age_s 的 active 才同步；否则交给
            # monitor 到点再传（刚建好的租约很可能 300s 就被回收）。
            if self.cfg.sync_workspace:
                age = 0.0
                try:
                    age = self.now() - float(updated.get("started") or self.now())
                except (TypeError, ValueError):
                    age = 0.0
                if age >= float(getattr(self.cfg, "sync_min_age_s", 900.0) or 0.0):
                    self._start_workspace_sync(lease_id)
            if blocking and (cancel is None or not cancel.is_set()):
                # 第二阶段：同一 live kernel 上发独立 wait cell 占 kernel 等
                # serve pid 死亡（心跳/SystemExit(2) 语义在远端后缀里）。到
                # 这一步租约已 ACTIVE，wait cell 的 rc 只记录不判失败：
                # SystemExit(2) cell 的 rc 映射在 mcp 库中、本仓看不到，
                # A/B 须实测记录原始 rc/stdout；pid 真死了由 probe/monitor
                # 走 degraded/restart/lost，而不是这里把 ACTIVE 拖回失败态。
                wait_pid = updated.get("pid")
                try:
                    _wait_out, _wait_err, wait_rc = self.execute_code(
                        proxy_url,
                        proxy_token,
                        kernel_id,
                        build_blocking_wait_script(self._lease_cfg(rec), wait_pid),
                        timeout=max(
                            int(self.cfg.bootstrap_timeout_s or BOOTSTRAP_TIMEOUT_S),
                            int(
                                getattr(self.cfg, "bootstrap_blocking_timeout_s", 0)
                                or 13 * 3600
                            ),
                        ),
                        access_token=token,
                        endpoint=endpoint,
                    )
                    logger.info(
                        "blocking_bootstrap_wait_done lease_id=%s pid=%s rc=%s",
                        lease_id,
                        wait_pid,
                        wait_rc,
                    )
                except Exception as exc:  # noqa: BLE001 — 已 ACTIVE，不拖回失败态
                    logger.warning(
                        "blocking_bootstrap_wait_failed lease_id=%s pid=%s error=%s",
                        lease_id,
                        wait_pid,
                        _redact(f"{type(exc).__name__}: {exc}", token, self.relay_token),
                    )
        except Exception as exc:  # noqa: BLE001 — 租约失败必须留下可诊断状态
            if keepalive is not None:
                try:
                    keepalive.set()
                except Exception:  # noqa: BLE001
                    pass
            with self._lock:
                self._live.pop(lease_id, None)
            # 只有仍处于 starting 才记 failed；已被 stop 接管的租约由 stop 收尾。
            self._update_if(
                lease_id,
                LEASE_STARTING,
                status=LEASE_FAILED,
                finished=self.now(),
                updated=self.now(),
                endpoint=endpoint or None,
                error=_redact(f"{type(exc).__name__}: {exc}", token, self.relay_token),
            )
            survival_log.record(
                "colab",
                account,
                lease_id,
                survival_log.EVENT_DEATH,
                {"cause": "bootstrap_failed", "lost": True},
                ts=self.now(),
            )
        finally:
            self._forget(threading.current_thread())

    # —— 停止 ——

    def stop(
        self,
        lease_id: str,
        *,
        force_unassign: bool = False,
        reason: str = "manual",
        async_: bool = True,
    ) -> dict[str, Any]:
        rec = self.get(lease_id)
        if rec.get("status") in TERMINAL_STATUSES:
            # failed/lost 租约没有 stop 可做，但 force_unassign 仍应生效：
            # 否则调用方以为释放了，实际留下一个孤儿 runtime。
            if force_unassign and rec.get("endpoint") and not rec.get("unassigned"):
                if async_:
                    self._spawn(self._release_terminal_worker, lease_id)
                else:
                    self._release_terminal(lease_id)
            return self.get(lease_id)
        # 同一租约只允许一个 stop worker；重复 DELETE 不能重复 allocate/kill/unassign。
        # 必须在锁内用**最新状态**再判一次：两个并发 stop 都可能先读到 active，
        # 第一个 worker 很快跑完后把 _stopping 清掉，第二个若只看旧 rec 会再杀一次。
        with self._lock:
            cur = self.store.find_lease(lease_id) or rec
            if lease_id in self._stopping or cur.get("status") in (
                LEASE_STOPPING,
                *TERMINAL_STATUSES,
            ):
                return self.get(lease_id)
            self._stopping.add(lease_id)
            cancel = self._cancel.get(lease_id)
            if cancel is not None:
                cancel.set()
        try:
            self._update(
                lease_id,
                status=LEASE_STOPPING,
                reason=reason,
                updated=self.now(),
                force_unassign=bool(force_unassign),
            )
        except Exception:
            with self._lock:
                self._stopping.discard(lease_id)
            raise
        if async_:
            self._spawn(self._stop_worker, lease_id, bool(force_unassign), reason)
        else:
            self._stop_worker(lease_id, bool(force_unassign), reason)
        return self.get(lease_id)

    def _release_terminal(self, lease_id: str) -> None:
        """对已 failed/lost 的租约做一次 best-effort unassign（只由 force 触发）。"""
        rec = self.store.find_lease(lease_id)
        if rec is None:
            return
        token = ""
        try:
            token = self.token_for(rec.get("account") or "")
            self.unassign(token, rec.get("endpoint") or "")
            self._update(lease_id, unassigned=True, released_at=self.now(), updated=self.now())
        except Exception as exc:  # noqa: BLE001
            self._update(
                lease_id,
                release_error=_redact(f"{type(exc).__name__}: {exc}", token),
                updated=self.now(),
            )

    def _release_terminal_worker(self, lease_id: str) -> None:
        try:
            self._release_terminal(lease_id)
        finally:
            self._forget(threading.current_thread())

    def _stop_worker(self, lease_id: str, force_unassign: bool, reason: str) -> None:
        token = ""
        endpoint = ""
        cleanup_error = None
        fresh_endpoint = False
        try:
            rec = self.store.find_lease(lease_id)
            if rec is None:
                return
            account = rec.get("account") or ""
            with self._lock:
                live = dict(self._live.get(lease_id) or {})
            token = live.get("token") or (self.token_for(account) if account else "")
            endpoint = live.get("endpoint") or rec.get("endpoint") or ""
            try:
                if not live:
                    assignment = self.allocate(
                        token,
                        self.cfg.accelerator,
                        notebook_hash=self._nbh(account, rec.get("name")),
                    )
                    endpoint = assignment.get("endpoint") or endpoint
                    if rec.get("endpoint") and endpoint and endpoint != rec.get("endpoint"):
                        # allocate 给了一个新 runtime；它不是我们要杀的那个，
                        # 记下来在 finally 里释放，否则会留一个孤儿 runtime。
                        fresh_endpoint = True
                        raise RuntimeError("账号上已经换成另一个 runtime，旧执行端不可达")
                    live = {
                        "proxy_url": assignment.get("proxy_url") or "",
                        "proxy_token": assignment.get("proxy_token") or "",
                        "kernel_id": None,
                        "keepalive": None,
                        "endpoint": endpoint,
                        "token": token,
                    }
                if not live.get("kernel_id"):
                    live["kernel_id"] = self.create_session(
                        live.get("proxy_url") or "", live.get("proxy_token") or ""
                    )
                code = build_kill_script(self._lease_cfg(rec))
                stdout, stderr, rc = self.execute_code(
                    live.get("proxy_url") or "",
                    live.get("proxy_token") or "",
                    live.get("kernel_id") or "",
                    code,
                    timeout=60,
                    access_token=token,
                    endpoint=endpoint,
                )
                if rc != 0:
                    raise RuntimeError(
                        f"kill script rc={rc} " f"{_redact((stderr or stdout or '')[-200:], token)}"
                    )
            except Exception as exc:  # noqa: BLE001 — 远端进程杀不掉不阻塞状态收尾
                cleanup_error = _redact(f"{type(exc).__name__}: {exc}", token)
            keepalive = live.get("keepalive")
            if keepalive is not None:
                try:
                    keepalive.set()
                except Exception:  # noqa: BLE001
                    pass
            released = bool(rec.get("unassigned"))
            if (fresh_endpoint or force_unassign) and token and endpoint:
                try:
                    self.unassign(token, endpoint)
                    released = True
                except Exception as exc:  # noqa: BLE001
                    cleanup_error = (cleanup_error + "；" if cleanup_error else "") + _redact(
                        f"unassign: {type(exc).__name__}: {exc}", token
                    )
            self._update(
                lease_id,
                status=LEASE_STOPPED,
                finished=self.now(),
                updated=self.now(),
                endpoint=endpoint or rec.get("endpoint"),
                error=cleanup_error,
                cleanup_error=cleanup_error,
                # 标记已释放：并发的第二次 stop（或 rotation 的 UnassignLease）
                # 看到它就不会对同一 runtime 重复 unassign。
                unassigned=released,
            )
        except Exception as exc:  # noqa: BLE001
            self._update(
                lease_id,
                status=LEASE_STOPPED,
                finished=self.now(),
                updated=self.now(),
                error=_redact(f"{type(exc).__name__}: {exc}", token),
            )
        finally:
            with self._lock:
                self._live.pop(lease_id, None)
                self._cancel.pop(lease_id, None)
                self._stopping.discard(lease_id)
            survival_log.record(
                "colab",
                (self.store.find_lease(lease_id) or {}).get("account") or "",
                lease_id,
                survival_log.EVENT_DEATH,
                {"cause": reason, "lost": False},
                ts=self.now(),
            )
            self._forget(threading.current_thread())

    # —— 重启恢复 / 监控 ——

    def start(self) -> None:
        """admin 启动时调用：后台恢复 active lease，再启动 TTL 监控。

        恢复过程可能要 allocate + create_session（几十秒到 180s）；不能同步
        阻塞 admin 启动。active 租约在 state 里本来就属于 holding，GPU 调度在
        恢复完成前也不会误用该账号。
        """
        self._stop.clear()
        self._probe_wake.clear()
        if not (self._monitor and self._monitor.is_alive()):
            self._monitor = threading.Thread(
                target=self._monitor_loop, daemon=True, name="lease-monitor"
            )
            self._monitor.start()
        self._spawn(self._restore_all)

    def _restore_all(self) -> None:
        try:
            self.restore()
        except Exception:  # noqa: BLE001 — 单个租约的恢复失败不能拖垮 admin
            pass
        finally:
            self._forget(threading.current_thread())

    def shutdown(self) -> None:
        """admin 退出：只停 keepalive 和监控，不杀远端、不 unassign。"""
        self._stop.set()
        with self._lock:
            lives = list(self._live.values())
        for live in lives:
            keepalive = live.get("keepalive")
            if keepalive is not None:
                try:
                    keepalive.set()
                except Exception:  # noqa: BLE001
                    pass

    def restore(self) -> None:
        for rec in self.store.leases():
            status = rec.get("status")
            if status == LEASE_STOPPING:
                self._stop_worker(rec["id"], bool(rec.get("force_unassign")), "restore")
            elif status == LEASE_STARTING:
                self._update(
                    rec["id"],
                    status=LEASE_LOST,
                    finished=self.now(),
                    updated=self.now(),
                    lost_reason="restart_while_starting",
                    error="admin 重启时租约仍在 starting，无法确认远端状态",
                )
            elif status == LEASE_ACTIVE:
                self._recover(rec)

    def _recover(self, rec: dict[str, Any], *, lost_reason: str | None = None) -> None:
        lease_id = rec["id"]
        token = ""
        keepalive = None
        endpoint = ""
        proxy_url = ""
        proxy_token = ""
        kernel_id = ""
        old_keepalive = None
        try:
            latest = self.store.find_lease(lease_id)
            if latest is None or latest.get("status") != LEASE_ACTIVE:
                return
            cancel = self._cancel_event(lease_id)
            if cancel is not None and cancel.is_set():
                return
            token = self.token_for(rec.get("account") or "")
            want_endpoint = str(rec.get("endpoint") or "")
            # P0-3：恢复 = **只读查活**，绝不 POST 新建 runtime。
            # 先把 /tun/m/assignments 里属于本账号的现存分配找回来；找不到、
            # 或 endpoint 与记录不一致（被回收/被替换）→ 直接判 lost。建新的
            # 会让一次“admin 重启”变成第二个占槽位的 runtime，正是 churn 源头。
            assignment = self.allocate_existing(
                token,
                self.cfg.accelerator,
                notebook_hash=self._nbh(rec.get("account") or "", rec.get("name")),
                endpoint=want_endpoint,
            )
            endpoint = assignment.get("endpoint") or ""
            if not endpoint or (want_endpoint and endpoint != want_endpoint):
                raise RuntimeError("runtime 已被回收或更换（endpoint 不一致）")
            keepalive = self._start_keepalive(token, endpoint, rec.get("account") or "")
            proxy_url = assignment.get("proxy_url") or ""
            proxy_token = assignment.get("proxy_token") or ""
            kernel_id = self.create_session(proxy_url, proxy_token)
            stdout, stderr, rc = self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                build_probe_script(self._lease_cfg(rec)),
                timeout=PROBE_TIMEOUT_S,
                access_token=token,
                endpoint=endpoint,
            )
            alive = False
            if rc == 0:
                raw = _marker(stdout or "", "__BRIDGE_PROBE__") or "{}"
                try:
                    alive = bool(json.loads(raw).get("alive"))
                except (json.JSONDecodeError, AttributeError):
                    alive = False
            if not alive:
                raise RuntimeError("远端 bridge serve 不在了")
            with self._lock:
                old = self._live.get(lease_id) or {}
                old_keepalive = old.get("keepalive")
                self._live[lease_id] = {
                    "token": token,
                    "endpoint": endpoint,
                    "proxy_url": proxy_url,
                    "proxy_token": proxy_token,
                    "kernel_id": kernel_id,
                    "keepalive": keepalive,
                }
            # 旧 keepalive 不能继续给旧 runtime 续命（probe 恢复会走到这里）。
            if old_keepalive is not None and old_keepalive is not keepalive:
                try:
                    old_keepalive.set()
                except Exception:  # noqa: BLE001
                    pass
            updated = self._update_if(
                lease_id,
                LEASE_ACTIVE,
                status=LEASE_ACTIVE,
                endpoint=endpoint,
                updated=self.now(),
                last_probe_at=self.now(),
                probe_failures=0,
                degraded=False,
                recovered=True,
                error=None,
                lost_reason=None,
            )
            if updated is None:
                # stop 在恢复过程中接管了；别把新 serve 留在线上。
                with self._lock:
                    self._live.pop(lease_id, None)
                self._kill_remote(
                    proxy_url, proxy_token, kernel_id, token, endpoint, cfg=self._lease_cfg(rec)
                )
                try:
                    keepalive.set()
                except Exception:  # noqa: BLE001
                    pass
        except Exception as exc:  # noqa: BLE001
            if keepalive is not None:
                try:
                    keepalive.set()
                except Exception:  # noqa: BLE001
                    pass
            # 恢复失败 = 租约即将 lost：旧 keepalive 必须停掉，_live 不能继续
            # 指向一个已经不可达的 runtime。
            with self._lock:
                old = self._live.pop(lease_id, {})
            old_keepalive = old.get("keepalive")
            if old_keepalive is not None and old_keepalive is not keepalive:
                try:
                    old_keepalive.set()
                except Exception:  # noqa: BLE001
                    pass
            self._update_if(
                lease_id,
                LEASE_ACTIVE,
                status=LEASE_LOST,
                finished=self.now(),
                updated=self.now(),
                lost_reason=lost_reason or _lost_reason_from(exc),
                error=_redact(f"恢复失败：{type(exc).__name__}: {exc}", token),
            )
            survival_log.record(
                "colab",
                rec.get("account") or "",
                lease_id,
                survival_log.EVENT_DEATH,
                {"cause": lost_reason or _lost_reason_from(exc), "lost": True},
                ts=self.now(),
            )

    def request_probe(self) -> None:
        """唤醒监控线程立刻跑一轮探活（死亡事件路径用，不改任何阈值）。

        探活间隔默认 60s、监控线程默认 30s 醒一次；relay 已经把执行端判死了，
        再等半分钟没有意义。“收到事件 → 立刻探活 → 下一次失败即 lost”把死亡
        确认压到秒级；事件本身仍然只抬失败计数，最终判死仍由探活确认。
        """
        self._probe_wake.set()

    def _wait_monitor_tick(self, interval: float) -> bool:
        """等下一轮监控（可被 request_probe() 提前唤醒）；True 表示要退出。"""
        deadline = time.monotonic() + max(1.0, float(interval))
        while not self._stop.is_set():
            left = deadline - time.monotonic()
            if left <= 0:
                self._probe_wake.clear()
                return False
            if self._probe_wake.wait(min(left, 1.0)):
                self._probe_wake.clear()
                return False
        return True

    def _monitor_loop(self) -> None:
        interval = max(1.0, float(self.cfg.monitor_interval_s))
        while not self._wait_monitor_tick(interval):
            now = self.now()
            try:
                leases = self.store.leases()
            except Exception:  # noqa: BLE001 — 状态库暂时读不了不能让监控线程死掉
                continue
            for rec in leases:
                if rec.get("status") != LEASE_ACTIVE:
                    continue
                expires = rec.get("expires_at")
                if expires and now >= expires:
                    try:
                        self.stop(rec["id"], reason="ttl")
                    except Exception:  # noqa: BLE001 — 单个租约失败不影响其它
                        pass
                    continue
                # RotationController 接管后（rotation_managed=True）不再跑
                # 旧的单租约 maybe_rotate；控制器自己按 plan() 决策。
                # 回退见 LeaseManager.rotation_managed 的注释。
                rotating = False
                if not self.rotation_managed:
                    try:
                        rotating = self.maybe_rotate(rec, now)
                    except Exception:  # noqa: BLE001 — 轮换失败不能拖垮监控
                        rotating = False
                if rotating:
                    continue
                try:
                    self._probe_active(rec, now)
                except Exception:  # noqa: BLE001 — 探活失败不能拖垮监控
                    pass
                try:
                    self._maybe_deferred_workspace_sync(rec, now)
                except Exception:  # noqa: BLE001 — 同步失败不能拖垮监控
                    pass

    def maybe_rotate(self, rec: dict[str, Any], now: float) -> bool:
        """到期前主动轮换。返回 True 表示已触发停旧建新，本轮跳过探活。

        回退路径：RotationController 接管后 _monitor_loop 不再调用本方法；
        控制器停掉（enabled=false 且 rotation_managed=False）后，本方法
        立即恢复为唯一的轮换路径。新机制出问题时只关控制器配置即可回退，
        不需要改代码。

        单 runtime 槽位（免费档）下无法双租约并行，采用“标记 + 到期前切
        换”：剩余 < rotate_before_s 时标记 rotation=scheduled（bridge 本
        来就在 <900s 停接新会话、<600s 排空）；剩余 <= rotate_grace_s 时
        停旧建新——stop 不 unassign，bootstrap 用稳定 notebook hash 大概率
        复用同一 runtime，新会话暂停约一个 bootstrap 的时间（热缓存通常
        1 分钟内）。新租约记录 rotated_from/endpoint，方便回滚。
        轮换失败不致命：admin 的 ensure 线程（5 分钟一轮）会在旧租约终态
        后补建；rotation=failed 时不再重复触发。
        """
        lease_id = rec["id"]
        expires = rec.get("expires_at")
        if not expires:
            return False
        remaining = float(expires) - now
        before = float(getattr(self.cfg, "rotate_before_s", ROTATE_BEFORE_S) or ROTATE_BEFORE_S)
        grace = float(getattr(self.cfg, "rotate_grace_s", ROTATE_GRACE_S) or ROTATE_GRACE_S)
        if remaining > before:
            return False
        rotation = rec.get("rotation")
        if rotation in ("in_progress", "done", "failed"):
            return rotation == "in_progress"
        if remaining > grace:
            if rotation != "scheduled":
                self._update_if(lease_id, LEASE_ACTIVE, rotation="scheduled", updated=self.now())
                logger.info(
                    "lease_rotate_scheduled lease_id=%s remaining_s=%.0f", lease_id, remaining
                )
            return False
        updated = self._update_if(
            lease_id, LEASE_ACTIVE, rotation="in_progress", updated=self.now()
        )
        if updated is None:
            return False  # stop 已接管
        logger.info("lease_rotate_start lease_id=%s remaining_s=%.0f", lease_id, remaining)
        self._spawn(
            self._rotate_worker, lease_id, rec.get("account") or "", rec.get("endpoint") or ""
        )
        return True

    def _rotate_worker(self, old_id: str, account: str, old_endpoint: str) -> None:
        """轮换后台线程：停旧租约（同步），再建新租约（异步 bootstrap）。"""
        try:
            try:
                self.stop(old_id, reason="rotate", async_=False)
            except Exception:
                # 旧租约可能已被 stop/TTL 接管；只要它已终态就继续建新。
                cur = self.store.find_lease(old_id)
                if cur is not None and cur.get("status") not in TERMINAL_STATUSES:
                    raise
            try:
                new_rec = self.create(account, async_=True)
            except LeaseConflict:
                # 并发 ensure/create 已建了新的；复用它。
                existing = self._holding_for(account)
                if existing is None:
                    raise
                new_rec = existing
            self._update(
                new_rec["id"], rotated_from=old_id, rotated_from_endpoint=old_endpoint or None
            )
            survival_log.record(
                "colab",
                account,
                old_id,
                survival_log.EVENT_SUCCESSOR,
                {"successor_id": new_rec["id"]},
                ts=self.now(),
            )
            try:
                self._update(old_id, rotation="done", updated=self.now())
            except Exception:  # noqa: BLE001 — 旧租约已终态，标记失败不影响轮换
                pass
            logger.info(
                "lease_rotated old_id=%s new_id=%s endpoint=%s",
                old_id,
                new_rec["id"],
                old_endpoint or "",
            )
        except Exception as exc:  # noqa: BLE001 — 轮换失败不致命，ensure 线程会补建
            logger.warning("lease_rotate_failed old_id=%s error=%s", old_id, type(exc).__name__)
            try:
                self._update(old_id, rotation="failed", updated=self.now())
            except Exception:  # noqa: BLE001
                pass
        finally:
            self._forget(threading.current_thread())

    def _probe_once(
        self,
        proxy_url: str,
        proxy_token: str,
        kernel_id: str,
        token: str,
        endpoint: str,
        cfg: LeaseConfig | None = None,
    ) -> tuple[bool, str, bool]:
        """执行一次探活。返回 (alive, err, runtime_alive)。

        runtime_alive 表示 kernel 通路本身是通的（execute_code 正常返回）：
        此时 serve 死了可以原地重启；反之 kernel 都不通，runtime 很可能已死。
        """
        if not kernel_id:
            return False, "no kernel", False
        try:
            stdout, stderr, rc = self.execute_code(
                proxy_url,
                proxy_token,
                kernel_id,
                build_probe_script(cfg or self.cfg),
                timeout=PROBE_TIMEOUT_S,
                access_token=token,
                endpoint=endpoint,
            )
        except Exception as exc:  # noqa: BLE001
            return False, _redact(f"{type(exc).__name__}: {exc}", token, self.relay_token), False
        if rc == 0:
            raw = _marker(stdout or "", "__BRIDGE_PROBE__") or "{}"
            try:
                alive = bool(json.loads(raw).get("alive"))
            except (json.JSONDecodeError, AttributeError):
                alive = False
            return alive, "" if alive else "bridge serve 不在了", True
        err = _redact((stderr or stdout or "")[-160:], token, self.relay_token)
        return False, f"probe rc={rc} {err}", True

    def _restart_serve(
        self, lease_id: str, rec: dict[str, Any], live: dict[str, Any], token: str
    ) -> bool:
        """runtime 活着但 serve 死了：原地重跑 bootstrap（kill_old + start_bridge）。

        返回 True 表示重启后探活通过。任何异常/超时都返回 False，调用方继续
        走失败计数（不会因此丢租约）。默认关时阻塞 monitor 线程最多 300 秒
        （旧封顶不变）；热 runtime 上 artifacts/pi 都有缓存，通常 1 分钟内
        完成。阻塞配置开时去掉 300s 封顶，与 _bootstrap 的等待超时一致
        拉长到 max(bootstrap_timeout_s, bootstrap_blocking_timeout_s)
        （默认 13h），否则重启 cell 里的等待会被客户端 300s 超时截断。
        """
        try:
            code = build_bootstrap(
                self._lease_cfg(rec),
                self.relay_token,
                lease_id=lease_id,
                expires_at=rec.get("expires_at"),
            )
            stdout, stderr, rc = self.execute_code(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                code,
                timeout=(
                    max(
                        int(self.cfg.bootstrap_timeout_s or BOOTSTRAP_TIMEOUT_S),
                        int(
                            getattr(self.cfg, "bootstrap_blocking_timeout_s", 0)
                            or 13 * 3600
                        ),
                    )
                    if self.cfg.bootstrap_blocking
                    else min(int(self.cfg.bootstrap_timeout_s or BOOTSTRAP_TIMEOUT_S), 300)
                ),
                access_token=token,
                endpoint=live.get("endpoint") or rec.get("endpoint") or "",
            )
            if rc != 0 or _marker(stdout or "", "__BRIDGE_BOOTSTRAP__") != "ok":
                return False
            alive, _err, _runtime_alive = self._probe_once(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                token,
                live.get("endpoint") or rec.get("endpoint") or "",
                cfg=self._lease_cfg(rec),
            )
            return alive
        except Exception:  # noqa: BLE001 — 重启失败只影响本次探活，不改租约状态
            return False

    def _probe_active(self, rec: dict[str, Any], now: float) -> None:
        """周期探活：lease 说 active，但远端 serve 可能已经消失。

        只靠 TTL 会让 admin 在最长 6 小时内继续发布 active，bridge 调度器
        会把它当成可接活的执行端。这里每 PROBE_INTERVAL_S 探一次。
        失败计数达到 probe_degraded_at 时先标记 degraded（bridge 停接新会
        话、已有会话可接续），并在 runtime 还活着时原地重启一次 serve；
        达到 probe_fail_limit 才走完整恢复（重新 allocate + 新 kernel +
        probe），仍然探不到才标记 lost。探活本身不杀远端、不 unassign。
        """
        lease_id = rec["id"]
        interval = float(
            getattr(self.cfg, "probe_interval_s", PROBE_INTERVAL_S) or PROBE_INTERVAL_S
        )
        degraded_at = int(
            getattr(self.cfg, "probe_degraded_at", PROBE_DEGRADED_AT) or PROBE_DEGRADED_AT
        )
        fail_limit = int(
            getattr(self.cfg, "probe_fail_limit", PROBE_FAIL_LIMIT) or PROBE_FAIL_LIMIT
        )
        last = float(rec.get("last_probe_at") or 0)
        if now - last < interval:
            return
        with self._lock:
            if lease_id in self._probing:
                return
            live = dict(self._live.get(lease_id) or {})
            if not live:
                return
            self._probing.add(lease_id)
        token = ""
        try:
            account = rec.get("account") or ""
            token = live.get("token") or (self.token_for(account) if account else "")
            endpoint = live.get("endpoint") or rec.get("endpoint") or ""
            proxy_url = live.get("proxy_url") or ""
            proxy_token = live.get("proxy_token") or ""
            kernel_id = live.get("kernel_id") or ""
            alive, err, runtime_alive = self._probe_once(
                proxy_url, proxy_token, kernel_id, token, endpoint, cfg=self._lease_cfg(rec)
            )
            if alive:
                ok_n = int(self._probe_ok.get(lease_id) or 0) + 1
                self._probe_ok[lease_id] = ok_n
                if ok_n % 10 == 0:
                    logger.info(
                        "lease_probe_ok lease_id=%s account=%s successes=%d",
                        lease_id,
                        rec.get("account") or "",
                        ok_n,
                    )
                self._update_if(
                    lease_id,
                    LEASE_ACTIVE,
                    last_probe_at=self.now(),
                    updated=self.now(),
                    probe_failures=0,
                    degraded=False,
                    error=None,
                )
                survival_log.record(
                    "colab", account, lease_id, survival_log.EVENT_ALIVE, {}, ts=self.now()
                )
                return
            failures = int(rec.get("probe_failures") or 0) + 1
            degraded = failures >= degraded_at
            updated = self._update_if(
                lease_id,
                LEASE_ACTIVE,
                last_probe_at=self.now(),
                updated=self.now(),
                probe_failures=failures,
                degraded=degraded,
                error="探活失败：" + (err or "bridge serve 不在了"),
            )
            if updated is None:
                return  # stop 已接管，别再触发恢复
            if degraded and failures == degraded_at and runtime_alive and kernel_id:
                # runtime 还活着，只是 serve 死了：原地重启一次 serve；成功
                # 则清零失败计数、取消 degraded，不必走完整恢复。每个失败
                # 周期只试一次（failures==degraded_at 时），避免反复重跑。
                if self._restart_serve(lease_id, rec, live, token):
                    self._update_if(
                        lease_id,
                        LEASE_ACTIVE,
                        last_probe_at=self.now(),
                        updated=self.now(),
                        probe_failures=0,
                        degraded=False,
                        error=None,
                    )
                    return
            if failures >= fail_limit:
                # kernel 可能已经死了：完整恢复一次。_recover 会重新探活，
                # 仍然失败才把 lease 标记 lost（并发布给 bridge 调度器）。
                self._recover(rec, lost_reason="probe_failed_4x")
        finally:
            with self._lock:
                self._probing.discard(lease_id)
