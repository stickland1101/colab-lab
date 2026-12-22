#!/usr/bin/env python3
"""管理员后台：口令登录 + 账号调度 + 任务队列。**只用标准库**。

为什么不用 Flask/FastAPI：这个仓库的 harness 目标是在 Colab runtime 上也能跑，
依赖越少越好；而且整站只有 7 个接口，`http.server` 足够。

安全边界（默认只监听 127.0.0.1）：

* 口令用 scrypt 哈希存进凭证库（`admin/password`），不存明文、不可逆
* 会话是 HMAC 签名的过期时间戳，密钥同样在凭证库里（`admin/secret`）
* 所有写操作要求自定义头 `X-Colab-Lab: 1` —— 挡住跨站表单这类 CSRF
* Cookie 用 `HttpOnly` + `SameSite=Lax`
* 任务只能跑 `harness/` 下白名单内的脚本，参数做白名单校验，不经过 shell

启动::

    python3 harness/admin_app.py --set-password          # 交互式设置口令
    python3 harness/admin_app.py --port 8765             # 打开 http://127.0.0.1:8765
"""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import inspect
import json
import logging
import math
import os
import re
import sys
import threading
import time
import uuid
from collections.abc import Callable
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

HARNESS_DIR = Path(__file__).resolve().parent
REPO_DIR = HARNESS_DIR.parent
RESULTS_DIR = REPO_DIR / "results"
sys.path.insert(0, str(HARNESS_DIR))

from datetime import UTC

import admin_pools as pools  # noqa: E402
import claim  # noqa: E402
import config  # noqa: E402
import cred  # noqa: E402
import executor_lease as lease  # noqa: E402
import gpu  # noqa: E402
import logging_setup  # noqa: E402
import scheduler as sch  # noqa: E402
import uploads as upload_store  # noqa: E402
import vault_backup  # noqa: E402
from admin_auth import (  # noqa: E402
    CSRF_HEADER,
    MIN_PASSWORD_LEN,
    SESSION_COOKIE,
    SESSION_IDLE_S,
    SESSION_TTL_S,
    Auth,
    _b64e,
    _now_iso,
)

LOG = logging_setup.get_logger("admin")

#: 只允许跑这两个脚本：env 取证与性能基线。想扩展就改这里，别放开成任意命令。
ALLOWED_SCRIPTS = {"env_report.py", "bench_matmul.py"}
DEVICES = ("cpu", "gpu")
SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
ARG_RE = re.compile(r"^[A-Za-z0-9._/,=:-]{1,120}$")
#: HTTP 改口令的上限：scrypt 对超长输入白耗 CPU，页面里也没人会输 1 KiB。
MAX_PASSWORD_LEN = 1024
LOGIN_MAX_FAILS = 5
LOGIN_LOCK_S = 30.0
#: 请求体上限：本接口最多收一条 job / 一条 OAuth 回调，64 KiB 绰绰有余。
MAX_BODY_BYTES = 64 * 1024
#: 上传代码默认上限；--max-upload-bytes 可调，但硬上限 1 MiB（内联通道不是文件传输）。
MAX_UPLOAD_BYTES = 128 * 1024
MAX_UPLOAD_BYTES_HARD = 1024 * 1024
MAX_UPLOAD_BODY_BYTES = 4 * MAX_UPLOAD_BYTES + 8192
#: 与 uploads 模块共用同一套规则（测试/调用方既可从 admin_app 也可从 uploads 导入）。
ALLOWED_UPLOAD_EXTS = upload_store.ALLOWED_UPLOAD_EXTS
UPLOAD_ID_RE = upload_store.UPLOAD_ID_RE
UPLOAD_NAME_RE = upload_store.UPLOAD_NAME_RE
MAX_ARGV = 20
MAX_ARGV_CHARS = 1200
MAX_ARTIFACT_BYTES = 2 * 1024 * 1024
#: /dl/bridge/<sha256> 是给 Colab runtime 下载执行端二进制的公开端点（无法登录），
#: 只允许精确 sha、只读，并按 IP 限速；文件本身不含任何秘密。
BRIDGE_DL_MAX_BYTES = 64 * 1024 * 1024
BRIDGE_DL_WINDOW_S = 60.0
BRIDGE_DL_MAX_HITS = 10
#: 执行端凭 nonce 领取 relay 配置（POST /v1/executor/claim）：
#: 公开端点，失败统一 403，不区分原因；同一 IP 失败次数封顶。
CLAIM_MAX_FAILS = 10
CLAIM_FAIL_WINDOW_S = 600.0
#: claim 拒绝审计的同类抑制窗口：同一 (原因, 来源) 在窗口内只写首条审计，
#: 其余累加 suppressed（窗口结束后首条带“此前 N 次未记录”）。
#: 审计是安全事实：首条立即落盘，绝不延迟/吞掉；只是不让同一探针刷屏。
CLAIM_DENY_LOG_WINDOW_S = 300.0

#: claim 拒绝原因类别（只进审计，响应仍是统一 403，不给探测者区分信号）。
CLAIM_DENY_EMPTY_BODY = "empty_body"
CLAIM_DENY_BODY_NOT_JSON = "body_not_json"
CLAIM_DENY_MISSING_BACKEND = "missing_backend"
CLAIM_DENY_BAD_BACKEND = "bad_backend"
CLAIM_DENY_MISSING_NONCE = "missing_nonce"
CLAIM_DENY_NONCE_REJECTED = "nonce_rejected"
DEFAULT_LEASE_TTL_S = 11 * 3600
DEFAULT_UPLOAD_BUDGET_BYTES = 32 * 1024 * 1024
DEFAULT_UPLOAD_TTL_DAYS = 30
DEFAULT_CPU_TIMEOUT = 300
DEFAULT_CPU_WORKERS = 1
DEFAULT_CPU_MEM_BYTES = 1024**3  # 控制面常是 2C2G：默认 1 GiB，按机器调大
DEFAULT_CPU_FSIZE_BYTES = 256 * 1024**2
CPU_WORK_ROOT = config.config_dir() / "work"
AUDIT_PATH = config.config_dir() / "audit.jsonl"
TERMINAL_STATUSES = {"ok", "failed", "cancelled", "no_account"}
ACTIVE_STATUSES = {"queued", "running", "cancelling"}

#: Drive 凭证统一到 vault（`drive/oauth` + `drive/crypt`）后，rclone.conf 是生成物。
DRIVE_OAUTH_ENTRY = "drive/oauth"
DRIVE_CRYPT_ENTRY = "drive/crypt"
DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive.file"]
DRIVE_REDIRECT_URI = "http://localhost:8765/"
#: OAuth 授权 state 在磁盘上的存活时间（秒）；超过则视为过期丢弃。
OAUTH_STATE_TTL_S = 600
# 授权默认走 rclone 官方客户端；其 client_secret 留在 rclone 内部，仓库/vault 都不存。
# rclone 官方已宣布共享 client_id 在 2026 年内退役，长期要换成自己的 GCP 项目。
RCLONE_DRIVE_CLIENT_ID = vault_backup.RCLONE_OFFICIAL_CLIENT_ID
DRIVE_CLIENT_SECRET_ENV = "COLAB_LAB_DRIVE_CLIENT_SECRET"
#: OneDrive 走 rclone 的 onedrive 后端；client 留空时用 rclone 内置，
#: 需要自有 Microsoft 应用登记时用 COLAB_LAB_ONEDRIVE_CLIENT_ID 覆盖。
ONEDRIVE_CLIENT_ID_ENV = "COLAB_LAB_ONEDRIVE_CLIENT_ID"
ONEDRIVE_REDIRECT_URI = "http://localhost:53682/"
ONEDRIVE_AUTH_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/authorize"
ONEDRIVE_TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"
ONEDRIVE_SCOPES = vault_backup.ONEDRIVE_DEFAULT_SCOPE.split(",")
#: crypt 密码长度与现网一致（base64url 32 字符），够随机即可。
CRYPT_PASSWORD_LEN = 32


# ── 认证 ────────────────────────────────────────────────────────────────────

_SECRET_PAT = re.compile(r"(ya\d+\.[A-Za-z0-9_\-]{10})[A-Za-z0-9_\-]{6,}")


def _scrub(text: str) -> str:
    """把可能被脚本意外打印出来的 token 打码 —— 日志会被贴进 issue，不能不带脑子往外喷。"""
    return _SECRET_PAT.sub(r"\1…", text or "")


class BodyTooLarge(Exception):
    """请求体超过上限 —— 单独一个类型，好回 413 而不是 400。"""

    error_code = "body_too_large"


class ApiError(Exception):
    """带稳定机器码的业务错误。`error` 文案仍按原样返回给前端。"""

    status = 400
    default_code = "bad_request"

    def __init__(self, message: str, error_code: str | None = None) -> None:
        super().__init__(message)
        self.error_code = error_code or self.default_code


class NotFoundError(ApiError, LookupError):
    status = 404
    default_code = "not_found"


class ConflictError(ApiError):
    status = 409
    default_code = "conflict"


class ForbiddenError(ApiError, PermissionError):
    status = 403
    default_code = "forbidden"


def _error_code_for(exc: BaseException) -> str:
    code = getattr(exc, "error_code", None)
    if code:
        return str(code)
    if isinstance(exc, BodyTooLarge):
        return "body_too_large"
    if isinstance(exc, PermissionError):
        return "forbidden"
    if isinstance(exc, LookupError):
        return "not_found"
    return "bad_request"


def _status_for(exc: BaseException) -> int:
    status = getattr(exc, "status", None)
    if isinstance(status, int):
        return status
    if isinstance(exc, BodyTooLarge):
        return 413
    if isinstance(exc, PermissionError):
        return 403
    if isinstance(exc, LookupError):
        return 404
    return 400


class ClaimDenyAuditThrottle:
    """executor_claim 拒绝审计的同类抑制（纯状态机；时间由调用方传入，便于测试）。

    * 键 = (原因类别, 来源)：不同拒绝原因各自独立，互不吞并；同一原因下
      不同来源也各自独立，不会把 A 的 denied 记到 B 名下。
    * 每个键在窗口内的**首条**拒绝立即 emit=True —— 真 denied（鉴权失败、
      backend 不存在、nonce 过期/复用）首条必须当场可见，绝不吞。
    * 窗口内其余只累加 ``suppressed``，不写审计；窗口结束后的首条记录携带
      ``suppressed``（“此前 N 次未记录”）并重新计数，与仓内既有的
      workspace_sync / health 日志抑制口径一致。
    """

    #: 防伪造来源/原因把状态字典撑爆：超过上限先清过期键，仍超再丢最旧窗口。
    MAX_KEYS = 4096

    def __init__(self, *, window_s: float = CLAIM_DENY_LOG_WINDOW_S) -> None:
        self.window_s = max(0.0, float(window_s))
        self._lock = threading.RLock()
        self._state: dict[tuple[str, str], dict[str, float]] = {}

    def note(self, reason: str, source: str, now: float) -> dict[str, Any]:
        """记一次拒绝：返回是否写审计与上次窗口累计的 suppressed。"""
        now = float(now)
        key = (str(reason), str(source or ""))
        with self._lock:
            st = self._state.get(key)
            if st is None or now - float(st["window_at"]) >= self.window_s:
                # 新窗口：上一条窗口被抑制的条数搭本次首条一起带出（兼作汇总）。
                suppressed = int(st.get("suppressed") or 0) if st else 0
                self._state[key] = {"window_at": now, "first_at": now, "suppressed": 0.0}
                self._prune(now)
                return {"emit": True, "suppressed": suppressed}
            st["suppressed"] = float(st.get("suppressed") or 0.0) + 1.0
            return {"emit": False, "suppressed": 0}

    def _prune(self, now: float) -> None:
        """只在新建窗口时整理：过期键总是可丢，仍超限再丢最旧窗口。"""
        if len(self._state) <= self.MAX_KEYS:
            return
        expired = [
            k for k, st in self._state.items() if now - float(st["window_at"]) >= self.window_s
        ]
        for k in expired:
            self._state.pop(k, None)
        while len(self._state) > self.MAX_KEYS:
            oldest = min(self._state, key=lambda k: float(self._state[k]["window_at"]))
            self._state.pop(oldest, None)

    def snapshot(self) -> dict[str, dict[str, float]]:
        """只读状态（测试/排障）。"""
        with self._lock:
            return {f"{reason}|{source}": dict(st) for (reason, source), st in self._state.items()}


# ── 应用核心（可注入依赖，方便离线测试）─────────────────────────────────────


def _detect_required_bridge_version(bridge_bin: str) -> str:
    """expected lease bridge version: env > local bridge --version > empty."""
    env_version = str(os.environ.get("BRIDGE_CRED_REQUIRED_VERSION", "") or "").strip()
    if env_version:
        return env_version
    path = str(bridge_bin or "")
    if not path or not Path(path).is_file():
        return ""
    try:
        if not (Path(path).stat().st_mode & 0o111):
            return ""
        import subprocess

        res = subprocess.run(
            [path, "--version"], capture_output=True, text=True, timeout=5
        )
        if int(getattr(res, "returncode", 1)) != 0:
            return ""
        first = str(res.stdout or "").strip().splitlines()
        line = first[0].strip() if first else ""
        if line.startswith("bridge "):
            return line.split(None, 1)[1].strip()
        return line if line and " " not in line else ""
    except Exception:  # noqa: BLE001 — 探测失败不阻断启动，refresh 仍可按健康字段判断
        return ""


class App:
    def __init__(
        self,
        vault: cred.Vault | None = None,
        store: sch.StateStore | None = None,
        *,
        token_for: Callable[[str], str] | None = None,
        run_code: Callable[..., dict] | None = None,
        probe: Callable[[str], dict] | None = None,
        cpu_run: Callable[..., dict] | None = None,
        uploads: upload_store.UploadStore | None = None,
        claim_store: claim.NonceStore | None = None,
        min_interval_s: float = sch.DEFAULT_MIN_INTERVAL_S,
        job_timeout: int = 900,
        accelerator: str = "T4",
        cpu_workers: int = DEFAULT_CPU_WORKERS,
        cpu_timeout: int = DEFAULT_CPU_TIMEOUT,
        max_upload_bytes: int = MAX_UPLOAD_BYTES,
        upload_budget_bytes: int = DEFAULT_UPLOAD_BUDGET_BYTES,
        upload_ttl_days: float = DEFAULT_UPLOAD_TTL_DAYS,
        allow_upload: bool = True,
        cpu_mem_bytes: int = DEFAULT_CPU_MEM_BYTES,
        cpu_fsize_bytes: int = DEFAULT_CPU_FSIZE_BYTES,
        cpu_work_root: str | Path | None = None,
        keep_workdir: bool = False,
        lease_accelerator: str = lease.DEFAULT_ACCELERATOR,
        lease_ttl_s: float | None = DEFAULT_LEASE_TTL_S,
        lease_relay_url: str = lease.DEFAULT_RELAY_URL,
        lease_session_mem_mb: int = 0,
        lease_suspend_ttl: str = "2h",
        lease_state_file: str | None = None,
        bridge_bin: str | None = None,
        bridge_url: str = "",
        relay_token: str = "",
        relay_token_file: str = "",
        lease_deps: dict[str, Any] | None = None,
        lease_manager: Any | None = None,
        rotation_controller: Any | None = None,
        rotation_config_path: str | Path | None = None,
        ensure_leases: list[str] | None = None,
        ensure_interval_s: float = 300.0,
        pools_paths: Any | None = None,
        pool_probe: Any | None = None,
        provider_status_dir: str = "",
        log_dir: str | Path | None = None,
        job_log_dir: str | Path | None = None,
        drive_rclone_bin: str | None = None,
        drive_rclone_config: str | Path | None = None,
        rclone_runner: Any | None = None,
        drive_data_dir: str | Path | None = None,
        drive_data_remote: str | None = None,
        drive_sync_state_path: str | Path | None = None,
        drive_userinfo: Callable[[str], str] | None = None,
        drive_refresh: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
        drive_userinfo_url: str | None = None,
        drive_token_url: str | None = None,
        drive_quota_cache_path: str | Path | None = None,
        drive_backup_state_path: str | Path | None = None,
        drive_quota_ttl_s: float = 600.0,
        drive_email_ttl_s: float = 6 * 3600.0,
    ) -> None:
        self.vault = vault or cred.Vault()
        self.store = store or sch.StateStore()
        self.auth = Auth(self.vault)
        self.min_interval_s = min_interval_s
        self.job_timeout = job_timeout
        self.accelerator = accelerator
        self.cpu_workers = max(1, min(8, int(cpu_workers)))
        self.cpu_timeout = max(1, int(cpu_timeout))
        self.max_upload_bytes = max(1, min(MAX_UPLOAD_BYTES_HARD, int(max_upload_bytes)))
        self.upload_budget_bytes = max(0, int(upload_budget_bytes))
        self.upload_ttl_days = float(upload_ttl_days)
        self.allow_upload = bool(allow_upload)
        self.cpu_mem_bytes = max(64 * 1024**2, int(cpu_mem_bytes))
        self.cpu_fsize_bytes = max(1024**2, int(cpu_fsize_bytes))
        config_root = config.config_dir()
        self.cpu_work_root = Path(cpu_work_root) if cpu_work_root else config_root / "work"
        self.keep_workdir = bool(keep_workdir)
        self.uploads = uploads or upload_store.UploadStore(config_root / "uploads")
        #: 一次性 nonce 存储：只留 sha256/backend/过期/已用；默认落状态目录。
        self.claim_store = claim_store or claim.NonceStore()
        # 日志根目录用于 /api/logs 读取；任务日志必须显式开启，避免测试/库调用
        # 往真实 home 目录写文件。
        self.log_dir = Path(log_dir).expanduser() if log_dir else logging_setup.default_log_dir()
        self.job_log_dir = Path(job_log_dir).expanduser() if job_log_dir else None
        self.job_log_max_bytes = logging_setup.MAX_JOB_LOG_BYTES

        # Drive 凭证管理：rclone.conf 是 vault 的生成物。runner 可注入以便离线测试。
        self.rclone_bin = drive_rclone_bin or config.rclone_bin()
        self.rclone_config = str(
            Path(drive_rclone_config).expanduser()
            if drive_rclone_config
            else vault_backup.default_rclone_config()
        )
        self._rclone_runner = rclone_runner
        # Phase 2 业务数据同步：源目录 / 远端只作为配置，缺失时手动同步返回未配置。
        self.drive_data_dir = (
            Path(drive_data_dir).expanduser() if drive_data_dir else config.data_dir()
        )
        self.drive_data_remote = drive_data_remote or config.data_remote()
        self.drive_sync_state_path = (
            str(Path(drive_sync_state_path).expanduser()) if drive_sync_state_path else None
        )
        # 配额/快照走缓存：status 只读本地 vault + 缓存，绝不触发 rclone 子进程；
        # 缓存由「测试」按需刷新，另在磁盘上留一份，重启后首屏也能秒开。
        self.drive_quota_cache_path = (
            Path(drive_quota_cache_path).expanduser()
            if drive_quota_cache_path
            else config.state_dir() / "drive_quota_cache.json"
        )
        self.drive_backup_state_path = (
            Path(drive_backup_state_path).expanduser() if drive_backup_state_path else None
        )
        self.drive_quota_ttl_s = max(0.0, float(drive_quota_ttl_s))
        self.drive_email_ttl_s = max(0.0, float(drive_email_ttl_s))
        self._drive_cache_data: dict[str, Any] | None = None
        self._drive_userinfo_fn = drive_userinfo
        self._drive_refresh_fn = drive_refresh
        # 端点可覆盖：便于用本地 HTTP 服务做真实链路的端到端验证。
        self.drive_userinfo_url = drive_userinfo_url or (
            "https://www.googleapis.com/oauth2/v2/userinfo"
        )
        self.drive_token_url = drive_token_url or "https://oauth2.googleapis.com/token"

        self._token_for = token_for or self._default_token_for
        self._run_code = run_code or self._default_run_code
        self._probe = probe or self._default_probe
        self._cpu_run = cpu_run or self._default_cpu_run

        # 执行端租约：CPU runtime 上常驻 bridge serve。默认依赖全部可注入，
        # 测试不碰 mcp-server-colab-exec；state 里只存非敏感元数据。
        self.bridge_bin = str(Path(bridge_bin).expanduser()) if bridge_bin else ""
        self.bridge_url = bridge_url or ""
        self.relay_token = relay_token or ""
        self.relay_token_file = str(Path(relay_token_file).expanduser()) if relay_token_file else ""
        self.bridge_sha256 = ""
        self._bridge_sha_key: tuple[int, int] | None = None
        if self.bridge_bin and Path(self.bridge_bin).is_file():
            self.bridge_sha256 = lease.sha256_file(self.bridge_bin)
            st = Path(self.bridge_bin).stat()
            self._bridge_sha_key = (st.st_mtime_ns, st.st_size)
        self.bridge_version = _detect_required_bridge_version(self.bridge_bin)
        self.lease_config = lease.LeaseConfig(
            accelerator=lease_accelerator,
            display_accelerator="CPU" if lease_accelerator == "" else lease_accelerator,
            relay_url=lease_relay_url,
            session_mem_mb=lease_session_mem_mb,
            suspend_ttl=lease_suspend_ttl,
            bridge_path=self.bridge_bin,
            bridge_url=self.bridge_url,
            bridge_sha256=self.bridge_sha256,
            bridge_version=self.bridge_version,
            ttl_s=lease_ttl_s,
            # 执行端 loader profile：默认空 -> executor.yaml 的 default_profile；
            # 显式设置可用自定义 profile（凭据仍不进配置，只走 staged/piauth）。
            executor_profile=config.lease_executor_profile(),
            # 运行时 executor.yaml 路径：空 -> 配置目录（已挂载）优先，
            # 再回退镜像内 /app/executor.yaml；改文件对下一条新租约生效。
            executor_config=config.lease_executor_config(),
            state_file=str(Path(lease_state_file).expanduser()) if lease_state_file else "",
            bootstrap_blocking=str(os.environ.get("BRIDGE_BOOTSTRAP_BLOCKING", "0")).lower()
            in ("1", "true", "yes", "on"),
            # 阻塞维护策略：默认 queue（现状）；非法值回退 queue 而非启动即崩。
            # 仅 bootstrap_blocking=True 时生效（LeaseManager 内部门控）。
            blocking_maintenance_policy=(
                str(os.environ.get("BRIDGE_BLOCKING_MAINTENANCE_POLICY", "queue")).lower()
                if str(os.environ.get("BRIDGE_BLOCKING_MAINTENANCE_POLICY", "queue")).lower()
                in ("queue", "interrupt", "bridge")
                else "queue"
            ),
        )
        if lease_manager is not None:
            self.leases = lease_manager
        else:
            self.leases = lease.LeaseManager(
                self.store,
                token_for=self._token_for,
                relay_token=self.relay_token,
                config=self.lease_config,
                **(lease_deps or {}),
            )
        # 热轮转控制器：默认 None（测试/旧部署不受影响）；生产 main() 里
        # 用默认路径构造一个挂上来。控制器默认 enabled=false，只做
        # dry-run + 写 rotation.json 状态，不动租约。
        self.rotation_controller = rotation_controller
        #: ensure 循环读 enabled 的 rotation.json 路径。None 时优先复用控制器
        #: 的 config_path，再退回默认配置目录（每次 tick 重读，热更新生效）。
        self.rotation_config_path = (
            Path(rotation_config_path).expanduser() if rotation_config_path else None
        )

        self._lock = threading.RLock()
        self._upload_lock = threading.RLock()
        self._queue: list[str] = []
        self._cpu_queue: list[str] = []
        self._holders: dict[str, str] = {}
        self._cpu_running: set[str] = set()
        self._procs: dict[str, Any] = {}
        self._remote_abort: dict[str, threading.Event] = {}
        self._cancel_requested: set[str] = set()
        self._oauth_states: dict[str, dict[str, Any]] = {}
        self._drive_oauth_states: dict[str, dict[str, Any]] = {}
        self._onedrive_oauth_states: dict[str, dict[str, Any]] = {}
        self._oauth_states_load()
        self._login_fails: dict[str, list[float]] = {}
        self._dl_hits: dict[str, list[float]] = {}
        self._claim_fails: dict[str, list[float]] = {}
        #: claim 拒绝审计的同因抑制：首条立即写，窗口内重复只累加计数。
        self.claim_deny_throttle = ClaimDenyAuditThrottle()
        self._bridge_cache: tuple[str, int, int, bytes] | None = None
        self._bridge_cache_lock = threading.Lock()
        self._stop = threading.Event()
        # 自动确保执行端在线：opt-in 的账号列表 + 轮询间隔。默认空，
        # 不会因为升级后台就自动烧 Colab 配额。
        self.ensure_leases = [s.strip() for s in (ensure_leases or []) if s.strip()]
        self.ensure_interval_s = max(5.0, float(ensure_interval_s))
        # rotation.json enabled=false 期间的抑制状态：只在进入/退出暂停时各记
        # 一条日志，避免每个 tick 刷屏；恢复时把累计计数带出来。
        self._ensure_paused = False
        self._ensure_suppressed_ticks = 0
        self._ensure_suppressed_claims = 0
        # 租约池区（kaggle/modelscope/survival）：路径全部可注入，测试用临时目录。
        self.pools_paths = pools_paths or pools.default_paths(
            survival_state_file=self.lease_config.state_file
        )
        if provider_status_dir:
            self.pools_paths.provider_status_dir = provider_status_dir
            # 同一目录也是 colab.json 的发布目录（COLAB-PROVIDER-STATUS-0042）：
            # 池聚合读取与 LeaseManager 发布共用一个 provider-status 目录。
            self.lease_config.provider_status_dir = provider_status_dir
        self._pool_probe = pool_probe or pools.default_probe
        self._ensure_thread: threading.Thread | None = None
        self._worker: threading.Thread | None = None
        self._cpu_threads: list[threading.Thread] = []

    # —— 默认依赖（真实现，测试时替换）——

    @staticmethod
    def _default_token_for(slug: str) -> str:
        import colab_auth

        return colab_auth.get_account_token(slug)

    @staticmethod
    def _default_run_code(token: str, code: str, accelerator: str, timeout: int) -> dict:
        import remote_runner

        return remote_runner.run_code(token, code, accelerator, timeout)

    @staticmethod
    def _default_probe(token: str) -> dict:
        import remote_runner

        return remote_runner.probe_assignments(token)

    @staticmethod
    def _default_cpu_run(src: str, name: str, argv: list[str], **kwargs: Any) -> dict:
        import cpu_runner

        return cpu_runner.run_source(src, name, argv, **kwargs)

    def has_token(self, slug: str) -> bool:
        try:
            return f"colab/account/{slug}" in self.vault.names()
        except Exception:  # noqa: BLE001
            return False

    # —— 审计 ——

    def audit(self, event: str, **fields: Any) -> None:
        """一行一个事件，追加写；同一事件也镜像到结构化日志。

        审计文件是安全事实（测试与运维依赖它的格式），结构化日志用于和
        `request_id`、任务生命周期、访问日志放在同一条时间线上排查。
        审计失败不能影响主流程。
        """
        LOG.info(event, extra=logging_setup.make_extra(**{"event": event, **fields}))
        try:
            AUDIT_PATH.parent.mkdir(parents=True, exist_ok=True)
            os.chmod(AUDIT_PATH.parent, 0o700)
            rec = {"ts": _now_iso(), "event": event, **fields}
            fd = os.open(AUDIT_PATH, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "audit write failed",
                extra={
                    "event": "audit_error",
                    "error": f"{type(exc).__name__}: {exc}",
                    "audit_event": event,
                },
            )

    # —— 登录限速 ——

    def login_allowed(self, ip: str) -> bool:
        """原子地占用一次尝试名额；不能等到密码校验完再记失败。

        否则同一 IP 的 N 个并发请求会同时通过检查，把 scrypt 验证次数放大到
        远超 LOGIN_MAX_FAILS。
        """
        with self._lock:
            now = time.time()
            stamps = [t for t in self._login_fails.get(ip, []) if t > now - LOGIN_LOCK_S]
            if len(stamps) >= LOGIN_MAX_FAILS:
                self._login_fails[ip] = stamps
                return False
            stamps.append(now)
            self._login_fails[ip] = stamps
            # 清理长期不活跃的空 IP，避免公网扫描把字典撑大。
            if len(self._login_fails) > 4096:
                self._login_fails = {
                    k: v for k, v in self._login_fails.items() if v and v[-1] > now - LOGIN_LOCK_S
                }
            return True

    def note_login(self, ip: str, ok: bool) -> None:
        with self._lock:
            if ok:
                self._login_fails.pop(ip, None)
            # 失败名额已经由 login_allowed() 原子占用，这里不再重复追加。

    # —— 执行端二进制下载（公网、只读、按 IP 限速）——

    def allow_bridge_download(self, ip: str) -> bool:
        now = time.time()
        with self._lock:
            stamps = [t for t in self._dl_hits.get(ip, []) if t > now - BRIDGE_DL_WINDOW_S]
            if len(stamps) >= BRIDGE_DL_MAX_HITS:
                self._dl_hits[ip] = stamps
                return False
            stamps.append(now)
            self._dl_hits[ip] = stamps
            # 入口是公网：定期清掉过期 IP，避免无限增长。
            if len(self._dl_hits) > 4096:
                self._dl_hits = {
                    k: v for k, v in self._dl_hits.items() if v and v[-1] > now - BRIDGE_DL_WINDOW_S
                }
            return True

    def _refresh_bridge_sha(self) -> str:
        """二进制被替换后立刻跟上它的 sha。

        原来 sha 只在进程启动时算一次。替换 ~/.local/bin/bridge 之后，admin 仍对外
        宣告旧 sha：`/dl/bridge/<旧sha>` 读到的是新字节，字节 sha 校验不过 → 新租约
        bootstrap 直接失败（2026-11-23 替换二进制后踩到）。这里按 mtime+size 判断，
        没变化时零开销；变了才重算，并同步给 LeaseConfig（bootstrap 用的就是它）。
        """
        if not self.bridge_bin:
            return self.bridge_sha256
        path = Path(self.bridge_bin)
        try:
            st = path.stat()
        except OSError:
            self.bridge_sha256 = ""
            self.lease_config.bridge_sha256 = ""
            self._bridge_sha_key = None
            self.bridge_version = _detect_required_bridge_version(self.bridge_bin)
            if getattr(self.lease_config, "bridge_version", "") != self.bridge_version:
                self.lease_config.bridge_version = self.bridge_version
            return ""
        key = (st.st_mtime_ns, st.st_size)
        if key != self._bridge_sha_key:
            self.bridge_sha256 = lease.sha256_file(self.bridge_bin)
            self._bridge_sha_key = key
            # bridge_url 是启动时按旧 sha 拼死的（main 里只算一次）；
            # 二进制一换，URL 里的旧 sha 就会 404，租约 bootstrap 永远失败。
            # sha 变了就同步改 URL，否则只修 sha 不修 URL 还是断。
            if "/dl/bridge/" in self.bridge_url:
                self.bridge_url = self.bridge_url.rsplit("/", 1)[0] + "/" + self.bridge_sha256
            # 期望版本必须跟受管二进制一起更新；否则替换成新 bridge 后
            # refresh 仍拿旧版本作 expected，把旧 lane 判成 current（或把新
            # lane 判成 stale 反向降级）。
            self.bridge_version = _detect_required_bridge_version(self.bridge_bin)
        if self.lease_config.bridge_sha256 != self.bridge_sha256:
            self.lease_config.bridge_sha256 = self.bridge_sha256
        if getattr(self.lease_config, "bridge_url", "") != self.bridge_url:
            self.lease_config.bridge_url = self.bridge_url
        if getattr(self.lease_config, "bridge_version", "") != self.bridge_version:
            self.lease_config.bridge_version = self.bridge_version
        return self.bridge_sha256

    def bridge_download(self, sha: str) -> tuple[str, bytes]:
        """返回 (文件名, 二进制)。只接受当前精确 sha，避免变成任意文件读取。

        二进制在进程内只保留一份（按 sha + mtime + size 缓存）。否则每个公网
        请求都 read_bytes() 一次 64 MiB，慢客户端还能把线程和内存一起占住。
        """
        self._refresh_bridge_sha()
        path = Path(self.bridge_bin) if self.bridge_bin else None
        if not path or not self.bridge_sha256 or sha != self.bridge_sha256:
            raise NotFoundError("没有这个执行端二进制", "bridge_not_found")
        try:
            st = path.stat()
            if st.st_size > BRIDGE_DL_MAX_BYTES:
                raise ApiError("执行端二进制超过下载上限", "bridge_too_large")
            key = (sha, st.st_mtime_ns, st.st_size)
            with self._bridge_cache_lock:
                cached = self._bridge_cache
            if cached is not None and cached[:3] == key:
                return path.name, cached[3]
            data = path.read_bytes()
        except OSError as exc:
            raise NotFoundError("执行端二进制不可读", "bridge_not_found") from exc
        if hashlib.sha256(data).hexdigest() != sha:
            raise NotFoundError("执行端二进制已变化，请重新获取 sha", "bridge_not_found")
        with self._bridge_cache_lock:
            self._bridge_cache = (*key, data)
        return path.name, data

    # —— 执行端凭 nonce 领取 relay 配置（公开、单次、按 IP 限失败） ——

    def claim_rate_limited(self, ip: str) -> bool:
        """只读检查：该 IP 在窗口内的失败次数是否已达上限。不占用名额。"""
        now = time.time()
        with self._lock:
            stamps = [t for t in self._claim_fails.get(ip, []) if t > now - CLAIM_FAIL_WINDOW_S]
            if stamps:
                self._claim_fails[ip] = stamps
            else:
                self._claim_fails.pop(ip, None)
            return len(stamps) >= CLAIM_MAX_FAILS

    def note_claim_failure(self, ip: str) -> None:
        now = time.time()
        with self._lock:
            stamps = [t for t in self._claim_fails.get(ip, []) if t > now - CLAIM_FAIL_WINDOW_S]
            stamps.append(now)
            self._claim_fails[ip] = stamps
            if len(self._claim_fails) > 4096:
                self._claim_fails = {
                    k: v
                    for k, v in self._claim_fails.items()
                    if v and v[-1] > now - CLAIM_FAIL_WINDOW_S
                }

    def _fresh_relay_token(self) -> str:
        """创建/领取前重读 relay token 文件，避免运行期轮换后用旧 token 撞 401。"""
        if self.relay_token_file:
            try:
                fresh = Path(self.relay_token_file).read_text().strip()
            except OSError:
                fresh = ""
            if fresh and len(fresh) >= 24:
                self.relay_token = fresh
                self.leases.relay_token = fresh
        return self.relay_token

    def backend_tunnel(self, backend: str) -> str:
        """按 backend 解析隧道地址：先看 harness 下的执行端/后端配置，再回退默认。"""
        if isinstance(backend, str) and claim.BACKEND_RE.fullmatch(backend):
            for p in (
                HARNESS_DIR / "relay-backends" / f"{backend}.json",
                HARNESS_DIR / f"executor-{backend}.json",
            ):
                try:
                    doc = json.loads(p.read_text())
                except (OSError, ValueError):
                    continue
                tunnel = doc.get("tunnel") if isinstance(doc, dict) else None
                if isinstance(tunnel, str) and tunnel:
                    return tunnel
        # Kaggle 专用兜底：executor-kaggle.json / relay-backends/kaggle.json 均缺失时
        # 也不能落到 Colab 或通用端点（colab-relay 死主机事故的末级入口）。
        if backend == "kaggle":
            return lease.DEFAULT_KAGGLE_RELAY_URL
        return self.lease_config.relay_url

    def executor_claim_payload(self, backend: str, now: float | None = None) -> dict[str, Any]:
        """成功领取后返回给执行端的配置。relay_token 只在此响应体里出现。"""
        now = time.time() if now is None else float(now)
        ttl = self.lease_config.ttl_s
        try:
            ttl = float(ttl) if ttl is not None else float(DEFAULT_LEASE_TTL_S)
        except (TypeError, ValueError):
            ttl = float(DEFAULT_LEASE_TTL_S)
        if not math.isfinite(ttl) or ttl <= 0:
            ttl = float(DEFAULT_LEASE_TTL_S)
        return {
            "relay_token": self._fresh_relay_token(),
            "tunnel": self.backend_tunnel(backend),
            "backend": backend,
            "lease_expires_at": int(now + ttl),
            "bridge_url": self.bridge_url,
            "bridge_sha256": self._refresh_bridge_sha(),
        }

    # —— 账号 ——

    def _holding_slugs(self) -> set[str]:
        """GPU 调度要避开的账号：正在跑 GPU job 的 + 被 executor lease 占用的。

        lease 占的是账号唯一的 runtime 槽位（CPU lease 也一样），普通 GPU job
        如果复用同一个 runtime，`run_code` 的 finally 会把 lease 拔掉。
        """
        with self._lock:
            holding = set(self._holders)
        holding |= self.leases.holding_slugs()
        return holding

    def overview(self) -> dict[str, Any]:
        now = time.time()
        accounts = self.store.accounts()
        holding = self._holding_slugs()
        chosen, rows = sch.rank(accounts, now, min_interval_s=self.min_interval_s, holding=holding)
        by_slug = {a.slug: a for a in accounts}
        for row in rows:
            a = by_slug[row["slug"]]
            row.update(
                {
                    "enabled": a.enabled,
                    "has_token": self.has_token(a.slug),
                    "last_error": a.last_error,
                    "holding": a.slug in holding,
                    "added_at": a.added_at,
                }
            )
        return {
            "now": now,
            "accounts": rows,
            "chosen": chosen.slug if chosen else None,
            "jobs": self._with_job_logs(self.store.jobs(limit=40)),
            "leases": self.leases.list(),
            "rotation": (
                self.rotation_controller.snapshot()
                if self.rotation_controller is not None
                else None
            ),
            "cpu": {
                "workers": self.cpu_workers,
                "running": sorted(self._cpu_running),
                "queued": len(self._cpu_queue),
                "idle": max(0, self.cpu_workers - len(self._cpu_running)),
                "python": sys.version.split()[0],
            },
            "config": {
                "min_interval_s": self.min_interval_s,
                "accelerator": self.accelerator,
                "job_timeout": self.job_timeout,
                "allowed_scripts": sorted(ALLOWED_SCRIPTS),
                "queue_len": len(self._queue),
                "devices": list(DEVICES),
                "cpu_workers": self.cpu_workers,
                "cpu_timeout": self.cpu_timeout,
                "max_upload_bytes": self.max_upload_bytes,
                "upload_exts": sorted(upload_store.ALLOWED_UPLOAD_EXTS),
                "upload_enabled": self.allow_upload,
                "upload_budget_bytes": self.upload_budget_bytes,
                "upload_used_bytes": self.uploads.used_bytes(),
                "upload_ttl_days": self.upload_ttl_days,
                "cpu_queue_len": len(self._cpu_queue),
                "lease_accelerator": self.lease_config.accelerator,
                "lease_display_accelerator": self.lease_config.display_accelerator,
                "lease_ttl_s": self.lease_config.ttl_s,
                "bridge_bin": bool(self.bridge_bin),
                "bridge_sha256": self.bridge_sha256,
                "bridge_url_configured": bool(self.bridge_url),
            },
        }

    def toggle_account(self, slug: str, enabled: bool) -> bool:
        acc = self.store.get(slug)
        if not acc:
            return False
        acc.enabled = enabled
        self.store.update(acc)
        return True

    def remove_account(self, slug: str) -> bool:
        # 有 GPU 任务或执行端租约时删号，会让远端 runtime 失去 token：
        # 租约杀不掉、GPU job 释放不了，只能等 Google 自己回收。
        # 检查和删除必须在同一把锁里，否则 create_lease 可以插在中间。
        with self._lock:
            if slug in self._holders:
                raise ConflictError(f"账号 {slug} 正在执行 GPU 任务，先等任务结束", "account_busy")
            if slug in self.leases.holding_slugs():
                raise ConflictError(
                    f"账号 {slug} 还有执行端租约，先停止租约", "account_lease_active"
                )
            removed = self.store.remove(slug)
        try:
            self.vault.delete(f"colab/account/{slug}")
        except Exception:  # noqa: BLE001 — 凭据删失败不该阻断清理
            pass
        return removed

    def create_lease(self, account: str, *, ttl_s: float | None = None) -> dict[str, Any]:
        """创建执行端租约；与 GPU worker 共用同一把锁，保证一个账号只有一个消费者。

        GPU worker 先 rank 再占号；这里若只查 leases，GPU job 可能已经在用同一个
        runtime。锁内同时检查 _holders 和 lease holding，才能封住 rank→占号窗口。
        """
        with self._lock:
            # 建租约前跟上当前二进制 sha：bootstrap 脚本里的 /dl/bridge/<sha>
            # 必须和磁盘上的字节一致，否则新租约必然 bootstrap 失败。
            self._refresh_bridge_sha()
            if account in self._holders:
                raise lease.LeaseConflict(
                    f"账号 {account} 正在执行 GPU 任务，不能同时建执行端租约", "lease_conflict"
                )
            # relay token 可能在 admin 运行期间轮换；每次创建租约前重读，
            # 避免 keepalive 不重启进程时一直用旧 token 撞 401。
            if self.relay_token_file:
                try:
                    fresh = Path(self.relay_token_file).read_text().strip()
                except OSError:
                    fresh = ""
                if fresh and len(fresh) >= 24:
                    self.relay_token = fresh
                    self.leases.relay_token = fresh
            return self.leases.create(account, ttl_s=ttl_s, async_=True)

    def ensure_lease(
        self, account: str, *, ttl_s: float | None = None
    ) -> tuple[dict[str, Any], bool]:
        """幂等创建租约；已有 active/starting 就复用。

        与 create_lease 共用同一把锁，保证不会和 GPU worker 同时占同一个
        账号的 runtime 槽位。
        """
        with self._lock:
            # 同 create_lease：bootstrap 用的 sha 必须是当前磁盘二进制的 sha。
            self._refresh_bridge_sha()
            if not self.store.get(account):
                raise lease.LeaseNotFound(f"没有这个账号：{account}", "unknown_account")
            if account in self._holders:
                raise lease.LeaseConflict(
                    f"账号 {account} 正在执行 GPU 任务，不能同时建执行端租约", "lease_conflict"
                )
            if self.relay_token_file:
                try:
                    fresh = Path(self.relay_token_file).read_text().strip()
                except OSError:
                    fresh = ""
                if fresh and len(fresh) >= 24:
                    self.relay_token = fresh
                    self.leases.relay_token = fresh
            return self.leases.ensure(account, ttl_s=ttl_s, async_=True)

    # —— 租约池区（kaggle / modelscope / survival）——

    # 控制台租约池只画 colab + kaggle。这是纯呈现策略：/api/pools 照旧返回全部
    # provider 数据（含 modelscope），只多给一条 ui.hidden_providers 提示，
    # 由 admin_ui.html 的前端过滤忽略渲染；后端契约与池操作端点不变。
    CONSOLE_HIDDEN_POOL_PROVIDERS = ("modelscope",)

    def pool_snapshot(self, provider: str) -> dict[str, Any]:
        """survival 池走内存 LeaseManager；其余池读状态文件。哨兵标记双格式兼容。

        discovery provider（任意名）经 provider-status 文档构建快照；
        colab 是 survival 池的控制器规范名，无状态文档时回落 survival 快照。
        """
        now = time.time()
        if provider == "colab":
            try:
                return pools.snapshot_pool(provider, self.pools_paths, now=now)
            except pools.PoolError:
                snap = self.pool_snapshot("survival")
                snap = dict(snap)
                snap["provider"] = "colab"
                return snap
        if provider == "survival":
            marker = pools.load_marker(self.pools_paths.sentinel_marker_file)
            cards = [
                pools.build_card(
                    "survival", rec, marker, {"day": "", "accounts": {}}, self.pools_paths, now
                )
                for rec in self.leases.list()
            ]
            return {
                "provider": "survival",
                "generated_at": int(now),
                "leases": cards,
                "accounts": [],
                "sentinel_enabled": sorted(marker.get("leases", {})),
                "survival_log": pools.survival_log_tail(self.pools_paths.survival_log_file, 12),
            }
        return pools.snapshot_pool(provider, self.pools_paths, now=now)

    def pools_aggregate(self) -> dict[str, Any]:
        """聚合全部 provider 状态（discovery 驱动）+ legacy 三池兼容映射。

        ``ui.hidden_providers`` 只是控制台呈现提示（见
        ``CONSOLE_HIDDEN_POOL_PROVIDERS``）：被隐藏 provider 的数据原样返回，
        前端按提示忽略渲染。
        """
        legacy = {p: self.pool_snapshot(p) for p in pools.PROVIDERS}
        agg = pools.aggregate_pool_snapshots(self.pools_paths, legacy, now=time.time())
        agg["ui"] = {"hidden_providers": list(self.CONSOLE_HIDDEN_POOL_PROVIDERS)}
        return agg

    def pool_stop(self, provider: str, lease_id: str) -> dict[str, Any]:
        if provider == "colab":
            provider = "survival"
        if provider == "survival":
            return self.leases.stop(lease_id, force_unassign=False, reason="manual", async_=True)
        return pools.stop_pool_lease(provider, lease_id, self.pools_paths, time.time())

    def pool_takeover(self, provider: str, lease_id: str) -> dict[str, Any]:
        if provider == "colab":
            provider = "survival"
        if provider == "survival":
            return self.leases.mark_draining(lease_id)
        return pools.takeover_pool_lease(provider, lease_id, self.pools_paths, time.time())

    def pool_sentinel(self, provider: str, lease_id: str, enabled: bool) -> dict[str, Any]:
        now = time.time()
        if provider == "colab":
            provider = "survival"
        if provider == "survival":
            self.store.update_lease(
                lease_id, sentinel=bool(enabled), sentinel_since=int(now) if enabled else 0
            )
        out = pools.set_pool_sentinel(
            provider, lease_id, enabled, self.pools_paths, now
        )
        return out

    def pool_import(self, provider: str, entries: list[Any]) -> list[dict[str, Any]]:
        # 探针先行；结果里只有 slug/token_file，凭据永不回显。
        return pools.import_accounts(provider, entries, self.pools_paths, probe=self._pool_probe)

    # —— Kaggle 凭据：添加/启用禁用/删除/校验（凭据永不出现在返回值/审计）——

    def pool_account_add(self, provider: str, entry: Any) -> dict[str, Any]:
        if provider not in pools.MANAGED_ACCOUNT_PROVIDERS:
            raise pools.PoolError(
                f"{provider} 暂不支持在控制台添加凭据；用导入接口", "bad_provider"
            )
        return pools.add_kaggle_account(entry, self.pools_paths, probe=self._pool_probe)

    def pool_account_toggle(self, provider: str, slug: str, enabled: bool) -> dict[str, Any]:
        self._require_managed_provider(provider)
        return pools.set_pool_account_enabled(provider, slug, enabled, self.pools_paths)

    def pool_account_delete(self, provider: str, slug: str) -> dict[str, Any]:
        self._require_managed_provider(provider)
        return pools.delete_pool_account(provider, slug, self.pools_paths)

    def pool_account_test(self, provider: str, slug: str) -> dict[str, Any]:
        self._require_managed_provider(provider)
        return pools.test_pool_account(provider, slug, self.pools_paths, probe=self._pool_probe)

    @staticmethod
    def _require_managed_provider(provider: str) -> None:
        if provider not in pools.MANAGED_ACCOUNT_PROVIDERS:
            raise pools.PoolError(f"{provider} 暂不支持凭据管理", "bad_provider")

    def _rotation_config_path(self) -> Path:
        """ensure 门控读的 rotation.json 路径（显式注入 > 控制器 > 默认）。"""
        if self.rotation_config_path is not None:
            return self.rotation_config_path
        if self.rotation_controller is not None:
            path = getattr(self.rotation_controller, "config_path", None)
            if path:
                return Path(path).expanduser()
        return config.config_dir() / "rotation.json"

    def _rotation_enabled(self) -> bool:
        """rotation.json 的 ``enabled`` 是否允许 ensure 循环发起新认领/补位。

        只认**显式**开关：字段缺失（文件不存在/损坏/没有该键）按启用处理，
        保持 ensure 循环的历史行为（向后兼容）；非布尔值与
        ``load_rotation_config`` 的既有语义一致，按 false 处理（fail closed）。
        每轮重读文件，运维改开关后下一 tick 生效，不需要重启进程。
        """
        try:
            raw = self._rotation_config_path().read_text()
        except (OSError, ValueError):
            return True
        try:
            doc = json.loads(raw)
        except ValueError:
            return True
        if not isinstance(doc, dict):
            return True
        if "enabled" not in doc:
            return True
        enabled = doc["enabled"]
        return enabled if isinstance(enabled, bool) else False

    def _note_ensure_suppressed(self) -> None:
        """enabled=false 的一轮：累加抑制计数；进入暂停时只记一条日志。"""
        self._ensure_suppressed_ticks += 1
        self._ensure_suppressed_claims += len(self.ensure_leases)
        if self._ensure_paused:
            return
        self._ensure_paused = True
        LOG.info(
            "ensure loop paused: rotation.json enabled=false accounts=%s",
            ",".join(self.ensure_leases),
            extra=logging_setup.make_extra(
                event="lease_ensure_paused",
                accounts=list(self.ensure_leases),
                config_path=str(self._rotation_config_path()),
            ),
        )

    def _note_ensure_active(self) -> None:
        """恢复放行：若刚从暂停恢复，记一条带累计抑制计数的日志。"""
        if not self._ensure_paused:
            return
        self._ensure_paused = False
        LOG.info(
            "ensure loop resumed: suppressed_ticks=%s suppressed_claims=%s",
            self._ensure_suppressed_ticks,
            self._ensure_suppressed_claims,
            extra=logging_setup.make_extra(
                event="lease_ensure_resumed",
                suppressed_ticks=self._ensure_suppressed_ticks,
                suppressed_claims=self._ensure_suppressed_claims,
            ),
        )
        self._ensure_suppressed_ticks = 0
        self._ensure_suppressed_claims = 0

    def _refresh_active_leases_tick(self) -> list[dict[str, Any]]:
        """ensure 每轮刷新已有 active 租约凭据面（无方法的老测试桩直接跳过）。"""
        fn = getattr(self.leases, "refresh_active_leases", None)
        if not callable(fn):
            return []
        # 二进制/期望版本在运行期可能被替换：refresh 每轮先对齐当前字节，
        # 避免 expected 仍停在启动时的旧版本。
        try:
            self._refresh_bridge_sha()
        except Exception:  # noqa: BLE001 — 探测失败不能停 refresh/ensure
            pass
        try:
            results = fn()
        except Exception as exc:  # noqa: BLE001 — 刷新失败不能停 ensure 循环
            LOG.warning(
                "lease cred refresh tick failed: %s",
                _scrub(f"{type(exc).__name__}: {exc}"[:300]),
                extra=logging_setup.make_extra(event="lease_cred_refresh_error"),
            )
            self.audit(
                "lease_cred_refresh",
                action="refresh",
                result="failed",
                reason=_scrub(f"{type(exc).__name__}: {exc}"[:300]),
            )
            return []
        if not isinstance(results, list):
            return []
        for res in results:
            if not isinstance(res, dict):
                continue
            action = str(res.get("action") or "")
            result = str(res.get("result") or "")
            reason = str(res.get("reason") or "")
            if action in ("", "none") or (
                result == "skipped"
                and reason in ("backoff", "refresh_in_progress", "not_active", "capability_disabled")
            ):
                continue
            fields = {
                "lease_id": str(res.get("lease_id") or ""),
                "action": action,
                "result": result,
                "reason": _scrub(reason[:300]),
                "old_version": str(res.get("old_version") or ""),
                "new_version": str(res.get("new_version") or ""),
                "stale_reason": _scrub(str(res.get("stale_reason") or "")[:300]),
            }
            for key in ("error_code", "token_fp", "backend", "injected", "attempted"):
                if key in res and res[key] is not None:
                    fields[key] = res[key]
            self.audit("lease_cred_refresh", **fields)
        return results

    def _ensure_tick(self) -> int:
        """跑一轮 ensure，返回本轮处理的账号数（被开关抑制时为 0）。

        rotation.json ``enabled=false`` 时只抑制**新**认领/补位：不发
        ensure、不写 ``lease_ensure_auto`` 审计；已有租约原样保留（停池、
        排空仍由控制面/运维决定）。``enabled=true`` 或字段缺失时与历史
        行为完全一致。已有 active 租约的凭据面刷新独立于新认领开关，每轮
        先执行（幂等 + 限速）。
        """
        self._refresh_active_leases_tick()
        if not self._rotation_enabled():
            self._note_ensure_suppressed()
            return 0
        self._note_ensure_active()
        handled = 0
        for account in list(self.ensure_leases):
            handled += 1
            try:
                rec, created = self.ensure_lease(account)
                if not created and rec.get("account") != account:
                    # 轮转接管中、别的账号已经有 holding 租约：ensure 只跳过。
                    LOG.debug(
                        "ensure skipped account=%s: rotation managed, holding lease=%s account=%s",
                        account,
                        rec.get("id"),
                        rec.get("account"),
                    )
                    continue
                self.audit(
                    "lease_ensure_auto", lease=rec["id"], account=account, created=created
                )
            except Exception as exc:  # noqa: BLE001 — 自动拉起失败不能停 worker
                LOG.warning(
                    "ensure lease failed account=%s: %s",
                    account,
                    _scrub(f"{type(exc).__name__}: {exc}"[:300]),
                    extra=logging_setup.make_extra(event="lease_ensure_error", account=account),
                )
                self.audit(
                    "lease_ensure_error",
                    account=account,
                    error=_scrub(f"{type(exc).__name__}: {exc}"[:300]),
                )
        return handled

    def _ensure_loop(self) -> None:
        """opt-in：定期确保配置的账号有 active/starting lease。

        只在“没有 holding lease”时分配；已有租约原样复用，所以这个循环
        不会因为 cron 每分钟跑一次就新开 runtime。

        每轮先读 rotation.json 的 ``enabled``（``_ensure_tick``）：运维显式
        关掉轮转时不发起新认领/补位，只记一条带抑制计数的日志；字段缺失
        按启用处理，行为与历史一致。

        轮转接管中（``leases.rotation_managed=True``）由 ``LeaseManager.ensure``
        做全系统检查：只要还有 holding 租约就跳过；这里跳过时不写
        ``lease_ensure_auto`` 审计（否则审计会记一条“primary 的 ensure 复用了
        别的账号的租约”这种误导性记录）。
        """
        first = True
        while not self._stop.is_set():
            if not first:
                if self._stop.wait(self.ensure_interval_s):
                    return
            first = False
            self._ensure_tick()

    def reset_account(self, slug: str) -> bool:
        """清掉失败计数与退避 —— 只在确认过是瞬时故障时用。"""
        acc = self.store.get(slug)
        if not acc:
            return False
        acc.consecutive_failures = 0
        acc.cooldown_until = 0.0
        acc.last_error = ""
        self.store.update(acc)
        return True

    # —— OAuth 录入 ——

    def oauth_start(self) -> dict[str, str]:
        try:
            from google_auth_oauthlib.flow import InstalledAppFlow
            from mcp_server_colab_exec.colab_runtime import CLIENT_CONFIG, SCOPES
        except ImportError as exc:
            raise RuntimeError(
                "OAuth 登录依赖未安装：pip install -r requirements.txt "
                f"(缺 {getattr(exc, 'name', None) or exc})"
            ) from exc

        verifier = base64.urlsafe_b64encode(os.urandom(48)).decode().rstrip("=")
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .decode()
            .rstrip("=")
        )
        redirect_uri = "http://localhost:8765/"
        flow = InstalledAppFlow.from_client_config(CLIENT_CONFIG, SCOPES)
        flow.redirect_uri = redirect_uri
        url, state = flow.authorization_url(
            access_type="offline",
            prompt="consent",
            code_challenge=challenge,
            code_challenge_method="S256",
        )
        with self._lock:
            self._oauth_states[state] = {
                "verifier": verifier,
                "redirect_uri": redirect_uri,
                "created": time.time(),
            }
        return {"url": url, "state": state}

    def oauth_finish(self, redirect_url: str, slug: str, email: str = "") -> dict[str, Any]:
        from urllib.parse import parse_qs, urlparse

        try:
            from google_auth_oauthlib.flow import InstalledAppFlow
            from mcp_server_colab_exec.colab_runtime import CLIENT_CONFIG, SCOPES
        except ImportError as exc:
            raise RuntimeError(
                "OAuth 登录依赖未安装：pip install -r requirements.txt "
                f"(缺 {getattr(exc, 'name', None) or exc})"
            ) from exc

        if not SLUG_RE.match(slug):
            raise ValueError("slug 只能是小写字母/数字/-/_，且以字母数字开头，最长 32")
        qs = parse_qs(urlparse(redirect_url).query)
        state = (qs.get("state") or [""])[0]
        with self._lock:
            info = self._oauth_states.pop(state, None)
        if not info:
            raise ValueError("state 不匹配或已过期，请重新发起授权")
        if "code=" not in redirect_url:
            raise ValueError("粘贴的 URL 里没有 code= 参数")

        os.environ.setdefault("OAUTHLIB_INSECURE_TRANSPORT", "1")
        flow = InstalledAppFlow.from_client_config(CLIENT_CONFIG, SCOPES)
        flow.redirect_uri = info["redirect_uri"]
        flow.fetch_token(authorization_response=redirect_url, code_verifier=info["verifier"])
        payload = json.loads(flow.credentials.to_json())

        import colab_auth

        colab_auth.store_account_token(
            slug, payload, {"account": email or slug, "added": _now_iso()}
        )
        acc = self.store.upsert(sch.Account(slug=slug, email=email or slug))
        return {"slug": acc.slug, "email": acc.email, "has_token": self.has_token(slug)}

    # —— 账号自检 ——

    def test_account(self, slug: str) -> dict[str, Any]:
        try:
            token = self._token_for(slug)
        except Exception as exc:  # noqa: BLE001
            return {"verdict": "TOKEN_ERROR", "reason": str(exc)[:300], "entries": 0}
        return self._probe(token)

    # —— Drive 凭证管理（vault 是唯一事实来源，rclone.conf 由它生成）——

    def _rclone(self) -> vault_backup.Rclone:
        return vault_backup.Rclone(
            self.rclone_bin, config=self.rclone_config, runner=self._rclone_runner
        )

    @staticmethod
    def _token_expired(expiry: str) -> bool:
        if not expiry:
            return False
        try:
            from datetime import datetime

            text = expiry.replace("Z", "+00:00")
            when = datetime.fromisoformat(text)
            if when.tzinfo is None:
                when = when.replace(tzinfo=UTC)
            return when <= datetime.now(UTC)
        except (ValueError, TypeError):
            return False

    def _drive_account_hint(self, token: str) -> str:
        """尽力从 userinfo 取邮箱；失败就当未知，绝不影响 token 保存。"""
        if not token:
            return ""
        try:
            import urllib.request

            req = urllib.request.Request(
                self.drive_userinfo_url,
                headers={"Authorization": f"Bearer {token}"},
            )
            with urllib.request.urlopen(req, timeout=5) as resp:  # noqa: S310 - 固定 https URL
                data = json.loads(resp.read().decode("utf-8"))
            return str(data.get("email") or "")
        except Exception:  # noqa: BLE001
            return ""

    # —— Drive 本地缓存 / 邮箱补全 / 配额按需刷新 ——
    #
    # 需求：/api/drive/status 每次加载都不许同步跑 rclone 子进程。配额（`rclone about`）
    # 与快照列表（`rclone lsf`）改走缓存：点「测试」时刷新，写入磁盘后重启也能秒回。
    # status 只读 vault 本地字段 + 缓存，token 过期与否用本地 expiry 判断。

    def _drive_cache(self) -> dict[str, Any]:
        if self._drive_cache_data is None:
            data: Any = {}
            try:
                data = json.loads(Path(self.drive_quota_cache_path).read_text())
            except (OSError, ValueError):
                data = {}
            if not isinstance(data, dict):
                data = {}
            accounts = data.get("accounts")
            data["accounts"] = accounts if isinstance(accounts, dict) else {}
            snapshots = data.get("snapshots")
            data["snapshots"] = snapshots if isinstance(snapshots, dict) else {}
            self._drive_cache_data = data
        return self._drive_cache_data

    def _drive_cache_save(self) -> None:
        data = self._drive_cache_data or {"accounts": {}, "snapshots": {}}
        data["version"] = 1
        try:
            vault_backup._write_file_0600(
                Path(self.drive_quota_cache_path),
                json.dumps(data, ensure_ascii=False).encode("utf-8"),
            )
        except OSError:
            pass  # 缓存写失败只影响下次首屏速度，不影响正确性

    def _drive_cache_store_quota(
        self, slug: str, quota: dict[str, int] | None, error: str | None
    ) -> None:
        if not slug:
            return
        cache = self._drive_cache()
        record = cache["accounts"].setdefault(slug, {})
        record.update({"quota": quota, "error": error, "checked_at": time.time()})
        self._drive_cache_save()

    def _drive_cache_store_snapshots(self, count: int) -> None:
        cache = self._drive_cache()
        cache["snapshots"] = {"count": int(count), "checked_at": time.time()}
        self._drive_cache_save()

    def _drive_cache_forget(self, slug: str) -> None:
        """删号后同步清缓存，避免刷新页面时残留旧账号的配额/邮箱快照。"""
        cache = self._drive_cache()
        if cache["accounts"].pop(slug, None) is not None:
            self._drive_cache_save()

    def _drive_primary_slug(self) -> str:
        slugs = vault_backup.drive_account_slugs(self.vault)
        return vault_backup.resolve_primary_slug(self.vault, slugs)

    def _drive_userinfo_email(self, token: str) -> str:
        if not token:
            return ""
        try:
            fn = self._drive_userinfo_fn or self._drive_account_hint
            return (fn(token) or "").strip()
        except Exception:  # noqa: BLE001 — 邮箱解析失败绝不影响 token 保存
            return ""

    def _drive_refresh(self, payload: dict[str, Any]) -> tuple[str, str]:
        """用 refresh_token 换新的 access_token，返回 (token, expiry)；失败返回空。"""
        if not payload.get("refresh_token"):
            return "", ""
        try:
            if self._drive_refresh_fn is not None:
                out = self._drive_refresh_fn(dict(payload)) or {}
            else:
                out = self._default_drive_refresh(payload)
        except Exception:  # noqa: BLE001
            return "", ""
        return str(out.get("access_token") or ""), str(out.get("expiry") or "")

    @staticmethod
    def _drive_client_credentials() -> tuple[str, str]:
        """默认用 rclone 官方 client；secret 只从进程环境读，不进仓库/vault。"""
        return (
            RCLONE_DRIVE_CLIENT_ID,
            os.environ.get(DRIVE_CLIENT_SECRET_ENV, "").strip(),
        )

    def _default_drive_refresh(self, payload: dict[str, Any]) -> dict[str, Any]:
        import urllib.parse
        import urllib.request

        cid = str(payload.get("client_id") or "")
        secret = str(payload.get("client_secret") or "")
        if not cid or vault_backup._is_suspended_client_id(cid):
            cid, secret = self._drive_client_credentials()
        body = urllib.parse.urlencode(
            {
                "client_id": cid,
                "client_secret": secret,
                "refresh_token": payload.get("refresh_token") or "",
                "grant_type": "refresh_token",
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            self.drive_token_url,
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        with urllib.request.urlopen(req, timeout=8) as resp:  # noqa: S310 - 固定 https URL
            out = json.loads(resp.read().decode("utf-8"))
        expiry = ""
        try:
            from datetime import datetime, timedelta

            seconds = int(out.get("expires_in") or 0)
            if seconds > 0:
                expiry = (datetime.now(UTC) + timedelta(seconds=seconds)).strftime(
                    "%Y-%m-%dT%H:%M:%S.%fZ"
                )
        except (TypeError, ValueError):
            expiry = ""
        return {"access_token": str(out.get("access_token") or ""), "expiry": expiry}

    @staticmethod
    def _allocate_drive_slug(existing: list[str], preferred: str = "") -> str:
        base = vault_backup.drive_slug_from_email(preferred) or vault_backup.drive_slugify(
            preferred
        )
        if not base:
            base = vault_backup.LEGACY_DEFAULT_SLUG if not existing else "drive"
        if base not in existing:
            return base
        idx = 2
        while f"{base}-{idx}" in existing:
            idx += 1
        return f"{base}-{idx}"

    def _drive_backup_local(self) -> tuple[dict[str, Any] | None, str | None]:
        """只用本地 vault + 备份 state 文件推断 in_sync，不跑 rclone（status 要快）。"""
        try:
            state_path = self.drive_backup_state_path or vault_backup.default_state_path()
            state = vault_backup._read_state(Path(state_path))
            local = Path(self.vault.path)
            sha = vault_backup._sha256(local.read_bytes()) if local.exists() else ""
            target = vault_backup.get_backup_target(self.vault)
            remote_file, _remote_dir, _history = vault_backup.remote_paths(target["backup_remote"])
            in_sync = bool(
                sha and state.get("sha256") == sha and state.get("remote_file") == remote_file
            )
            return {
                "in_sync": in_sync,
                "uploaded_at": state.get("uploaded_at"),
                "sha256": state.get("sha256"),
            }, None
        except Exception as exc:  # noqa: BLE001
            return None, _scrub(str(exc)[:300])

    def _drive_complete_emails(self, accounts: list[dict[str, Any]]) -> None:
        """遗留账号缺邮箱时，用已存凭证（必要时 refresh）调 userinfo 补全并写回 vault；
        已有邮箱但 access_token 过期的账号，在 status 里顺手换票（有 refresh_token
        才换）——否则 vault 里的 expiry 永远停在 1 小时前，UI 会一直显示“token 已过期”。

        失败静默跳过，不影响 status 返回；邮箱补全按 `drive_email_ttl_s` 节流，
        换票失败按 10 分钟节流，避免每次加载都打 Google。补全成功后邮箱进
        payload+meta，后续加载不再联网。
        """
        cache = self._drive_cache()
        now = time.time()
        dirty = False
        for entry in accounts:
            if not entry.get("has_oauth"):
                continue
            slug = entry["slug"]
            name = vault_backup.DRIVE_ACCOUNT_PREFIX + slug
            record = cache["accounts"].setdefault(slug, {})
            last = float(record.get("email_checked_at") or 0)
            expired = self._token_expired(str(entry.get("token_expiry") or ""))
            if entry.get("email"):
                # 邮箱已有：只负责换票。token 没过期直接跳过；过期且 10 分钟内
                # 刚换失败过也跳过，避免每次加载都撞一次 Google。
                if not expired:
                    continue
                tried = float(record.get("token_refresh_tried_at") or 0)
                if now - tried < 600:
                    continue
            elif now - last < self.drive_email_ttl_s:
                continue
            try:
                payload = vault_backup.get_drive_oauth(self.vault, slug) or {}
            except cred.VaultError:
                payload = {}
            token = str(payload.get("access_token") or "")
            if token and self._token_expired(str(payload.get("expiry") or "")):
                new_token, new_expiry = self._drive_refresh(payload)
                if new_token:
                    payload = dict(payload)
                    payload["access_token"] = new_token
                    if new_expiry:
                        payload["expiry"] = new_expiry
                        entry["token_expiry"] = new_expiry
                        entry["token_expired"] = self._token_expired(new_expiry)
                    try:
                        meta = self.vault.meta(name)
                        self.vault.put(name, payload, meta)
                    except cred.VaultError:
                        pass  # 刷新落盘失败也继续尝试用新 token 取邮箱
                    token = new_token
                else:
                    token = ""
                    record["token_refresh_tried_at"] = now
                    dirty = True
            if entry.get("email"):
                # 邮箱已有：只换票，不打 userinfo。
                continue
            email = self._drive_userinfo_email(token)
            if email and "@" in email:
                try:
                    meta = self.vault.meta(name)
                    meta["account"] = email
                    payload["account"] = email
                    self.vault.put(name, payload, meta)
                    entry["email"] = email
                except cred.VaultError:
                    pass
            record["email_checked_at"] = now
            dirty = True
        if dirty:
            self._drive_cache_save()

    def _drive_refresh_snapshots(self) -> int | None:
        try:
            import drive_scheduler

            snaps = drive_scheduler.list_snapshots(self._rclone(), self.drive_data_remote)
        except Exception:  # noqa: BLE001 — 列目录失败保留旧缓存
            return None
        self._drive_cache_store_snapshots(len(snaps))
        return len(snaps)

    def _drive_ready(self) -> None:
        """进 Drive 接口前把遗留 `drive/oauth` 迁成 `drive/oauth/<slug>`（幂等）。"""
        try:
            migrated = vault_backup.migrate_drive_oauth(self.vault)
        except (cred.VaultError, OSError):
            return
        if migrated:
            try:
                vault_backup.materialize_rclone(config_path=self.rclone_config, vault=self.vault)
            except vault_backup.BackupError:
                pass  # 还没有 crypt 条目，等下次物化补齐

    def _drive_accounts(self) -> list[dict[str, Any]]:
        """枚举 vault 里的 Drive 账号（只含非敏感字段）。"""
        slugs = vault_backup.drive_account_slugs(self.vault)
        primary = vault_backup.resolve_primary_slug(self.vault, slugs)
        out: list[dict[str, Any]] = []
        for slug in slugs:
            name = vault_backup.DRIVE_ACCOUNT_PREFIX + slug
            try:
                payload = self.vault.get(name)
                meta = self.vault.meta(name)
            except cred.VaultError:
                payload, meta = {}, {}
            expiry = str(payload.get("expiry") or "")
            out.append(
                {
                    "slug": slug,
                    "email": str(payload.get("account") or meta.get("account") or ""),
                    "has_oauth": bool(payload),
                    "token_expiry": expiry,
                    "token_expired": self._token_expired(expiry),
                    "primary": slug == primary,
                }
            )
        return out

    def drive_status(self) -> dict[str, Any]:
        """只读本地状态 + 缓存，不跑 rclone。

        配额/快照由 `/api/drive/test` 按需刷新后写入缓存（内存 + 磁盘 TTL）。这样首屏
        不会因为 4+ 次 `lsd`/`about`/`lsjson`/`lsf` 子进程（含 token 重换）而卡 3-5s。
        """
        self._drive_ready()
        names = self.vault.names()
        accounts = self._drive_accounts()
        self._drive_complete_emails(accounts)
        has_oauth = bool(accounts)
        primary = next((a["slug"] for a in accounts if a["primary"]), "")
        account = next((a["email"] for a in accounts if a["primary"]), "")
        expiry = next((a["token_expiry"] for a in accounts if a["primary"]), "")
        crypt_ok = DRIVE_CRYPT_ENTRY in names

        cache = self._drive_cache()
        now = time.time()
        for entry in accounts:
            cached = (cache.get("accounts") or {}).get(entry["slug"]) or {}
            checked = cached.get("checked_at")
            entry["quota"] = cached.get("quota")
            entry["quota_error"] = cached.get("error")
            entry["quota_checked_at"] = checked
            entry["quota_stale"] = bool(checked and now - float(checked) > self.drive_quota_ttl_s)

        sync: dict[str, Any] | None = None
        data_sync: dict[str, Any] | None = None
        try:
            import drive_scheduler

            state = drive_scheduler.read_state(self.drive_sync_state_path)
            sync = {
                "last_sync_at": state.get("last_sync_at"),
                "last_trigger": state.get("last_trigger"),
                "result": state.get("result"),
                "consecutive_failures": state.get("consecutive_failures"),
                "last_error": state.get("last_error"),
                "latest_snapshot": state.get("latest_snapshot"),
                "alert": state.get("alert"),
                "quota": state.get("quota"),
            }
            data_sync = state.get("data_sync")
        except Exception:  # noqa: BLE001
            sync = None

        # 顶层配额：优先主账号缓存，其次上次同步落盘的 quota（同为 rclone about 结果）。
        quota_summary: dict[str, Any] | None = None
        quota_error: str | None = None
        quota_checked_at: float | None = None
        if primary:
            cached = (cache.get("accounts") or {}).get(primary) or {}
            if cached.get("checked_at"):
                quota_summary = cached.get("quota")
                quota_error = cached.get("error")
                quota_checked_at = cached.get("checked_at")
        if quota_summary is None and isinstance(sync, dict):
            seeded = sync.get("quota")
            if isinstance(seeded, dict) and seeded:
                quota_summary = seeded
                quota_error = seeded.get("error")
        quota_stale = bool(
            quota_checked_at and now - float(quota_checked_at) > self.drive_quota_ttl_s
        )

        snaps = cache.get("snapshots") or {}
        snapshot_count = snaps.get("count")
        snapshot_checked_at = snaps.get("checked_at")
        backup, backup_error = self._drive_backup_local()
        target = vault_backup.get_backup_target(self.vault)
        return {
            "account": account,
            "accounts": accounts,
            "primary": primary,
            "has_oauth": has_oauth,
            "token_expiry": expiry,
            "token_expired": self._token_expired(expiry),
            "crypt_ok": crypt_ok,
            "quota": quota_summary,
            "quota_error": quota_error,
            "quota_checked_at": quota_checked_at,
            "quota_stale": quota_stale,
            "backup": backup,
            "backup_error": backup_error,
            "sync": sync,
            "data_sync": data_sync,
            "data_dir": str(self.drive_data_dir) if self.drive_data_dir else None,
            "data_remote": target["data_remote"],
            "backup_target": target,
            "onedrive_accounts": len(vault_backup.onedrive_account_slugs(self.vault)),
            "snapshot_count": snapshot_count,
            "snapshot_checked_at": snapshot_checked_at,
        }

    def drive_sync_now(self, trigger: str = "t5", dry_run: bool = False) -> dict[str, Any]:
        """管理页面手动触发一次数据同步（T5）。

        未配置 `drive_data_dir` 时返回 `configured=False`（不报错）。配额投影超阈值
        时 drive_scheduler 会拒绝写入并在状态里记 `quota_alert`，这里如实返回。
        """
        import drive_scheduler

        if not self.drive_data_dir:
            return {
                "configured": False,
                "status": "not_configured",
                "message": "未配置 COLAB_LAB_DATA_DIR / --data-dir，跳过业务数据同步",
            }
        if trigger not in ("t2", "t5"):
            trigger = "t5"
        target = vault_backup.get_backup_target(self.vault)
        out = drive_scheduler.sync_once(
            trigger=trigger,
            vault_path=str(self.vault.path),
            data_dir=self.drive_data_dir,
            data_remote=target["data_remote"],
            backup_remote=target["backup_remote"],
            quota_remote=target["quota_remote"],
            rclone_bin=self.rclone_bin,
            config_path=self.rclone_config,
            runner=self._rclone_runner,
            state_path=self.drive_sync_state_path,
            dry_run=dry_run,
        )
        result = dict(out["result"])
        result["configured"] = True
        return result

    def drive_test(self, remote: str = "gdrive:", slug: str = "") -> dict[str, Any]:
        """实时探测某个账号（lsd + about），并把配额写进缓存供 status 复用。"""
        try:
            rc = self._rclone()
            rc.run("lsd", remote)
            about = rc.run("about", remote)
            result: dict[str, Any] = {
                "ok": True,
                "quota": vault_backup.parse_about(about.stdout or ""),
                "error": None,
            }
        except Exception as exc:  # noqa: BLE001
            result = {"ok": False, "quota": None, "error": _scrub(str(exc)[:300])}
        target = (slug or "").strip() or self._drive_primary_slug()
        if target:
            self._drive_cache_store_quota(target, result["quota"], result["error"])
            if result["ok"] and target == self._drive_primary_slug():
                self._drive_refresh_snapshots()
        return result

    def _oauth_states_path(self) -> "Path":
        """OAuth state 持久化文件（0600），放在 state 目录（log_dir 的父目录）。"""
        return Path(self.log_dir).parent / "oauth-states.json"

    def _oauth_states_load(self) -> None:
        """启动时从磁盘恢复未过期的 OAuth state；损坏或过期则丢弃。"""
        try:
            raw = self._oauth_states_path().read_text()
            data = json.loads(raw) if raw.strip() else {}
        except (OSError, ValueError):
            return
        now = time.time()
        for kind, attr in (
            ("oauth", "_oauth_states"),
            ("drive", "_drive_oauth_states"),
            ("onedrive", "_onedrive_oauth_states"),
        ):
            saved = data.get(kind) or {}
            keep = {
                k: v
                for k, v in saved.items()
                if isinstance(v, dict) and now - float(v.get("created", 0) or 0) < OAUTH_STATE_TTL_S
            }
            if keep:
                getattr(self, attr).update(keep)

    def _oauth_states_save(self) -> None:
        """把三类 OAuth state 写盘（0600）；写失败不阻塞授权流程。"""
        try:
            p = self._oauth_states_path()
            p.parent.mkdir(parents=True, exist_ok=True)
            data = {
                "oauth": self._oauth_states,
                "drive": self._drive_oauth_states,
                "onedrive": self._onedrive_oauth_states,
            }
            tmp = p.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(data))
            os.chmod(tmp, 0o600)
            os.replace(tmp, p)
        except OSError:
            pass

    def _oauth_states_pop(self, kind: str, state: str) -> dict[str, Any] | None:
        """先从内存取，取不到再从磁盘恢复一次（覆盖容器重启丢 state 的情况）。"""
        attr = {
            "oauth": "_oauth_states",
            "drive": "_drive_oauth_states",
            "onedrive": "_onedrive_oauth_states",
        }[kind]
        with self._lock:
            info = getattr(self, attr).pop(state, None)
        if info is None:
            self._oauth_states_load()
            with self._lock:
                info = getattr(self, attr).pop(state, None)
            if info is not None:
                self._oauth_states_save()
        return info

    @staticmethod
    def _drive_client_config(client_id: str, client_secret: str, redirect_uri: str) -> dict:
        # 空 secret 也要留 key：google_auth_oauthlib 会直接下标取它。官方 client
        # 的 secret 由 rclone 自带，我们既不写进仓库也不存进 vault。
        cid = (client_id or "").strip() or RCLONE_DRIVE_CLIENT_ID
        return {
            "installed": {
                "client_id": cid,
                "client_secret": (client_secret or "").strip(),
                "auth_uri": "https://accounts.google.com/o/oauth2/auth",
                "token_uri": "https://oauth2.googleapis.com/token",
                "redirect_uris": [redirect_uri],
            }
        }

    def drive_oauth_start(
        self, client_id: str = "", client_secret: str = "", account: str = "", slug: str = ""
    ) -> dict[str, str]:
        self._drive_ready()
        cid = (client_id or "").strip()
        secret = (client_secret or "").strip()
        default_id, default_secret = self._drive_client_credentials()
        cid = cid or default_id
        secret = secret or default_secret
        # 已停用项目的 client 永远不再参与授权；即使调用方显式传入也强制换成官方。
        if vault_backup._is_suspended_client_id(cid):
            cid, secret = default_id, default_secret
        try:
            from google_auth_oauthlib.flow import InstalledAppFlow
        except ImportError as exc:
            raise RuntimeError(
                "OAuth 登录依赖未安装：pip install -r requirements.txt "
                f"(缺 {getattr(exc, 'name', None) or exc})"
            ) from exc

        verifier = base64.urlsafe_b64encode(os.urandom(48)).decode().rstrip("=")
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .decode()
            .rstrip("=")
        )
        flow = InstalledAppFlow.from_client_config(
            self._drive_client_config(cid, secret, DRIVE_REDIRECT_URI), DRIVE_SCOPES
        )
        flow.redirect_uri = DRIVE_REDIRECT_URI
        url, state = flow.authorization_url(
            access_type="offline",
            prompt="consent",
            code_challenge=challenge,
            code_challenge_method="S256",
        )
        with self._lock:
            self._drive_oauth_states[state] = {
                "verifier": verifier,
                "redirect_uri": DRIVE_REDIRECT_URI,
                "client_id": cid,
                "client_secret": secret,
                "account": (account or "").strip(),
                "slug": (slug or "").strip(),
                "created": time.time(),
            }
        self._oauth_states_save()
        return {"auth_url": url, "state": state}

    def drive_oauth_finish(
        self, redirect_url: str, account: str = "", slug: str = ""
    ) -> dict[str, Any]:
        from urllib.parse import parse_qs, urlparse

        self._drive_ready()
        try:
            from google_auth_oauthlib.flow import InstalledAppFlow
        except ImportError as exc:
            raise RuntimeError(
                "OAuth 登录依赖未安装：pip install -r requirements.txt "
                f"(缺 {getattr(exc, 'name', None) or exc})"
            ) from exc

        qs = parse_qs(urlparse(redirect_url or "").query)
        state = (qs.get("state") or [""])[0]
        info = self._oauth_states_pop("drive", state)
        if not info:
            raise ValueError("state 不匹配或已过期，请重新发起授权")
        if "code=" not in (redirect_url or ""):
            raise ValueError("粘贴的 URL 里没有 code= 参数")

        os.environ.setdefault("OAUTHLIB_INSECURE_TRANSPORT", "1")
        flow = InstalledAppFlow.from_client_config(
            self._drive_client_config(
                info["client_id"], info["client_secret"], info["redirect_uri"]
            ),
            DRIVE_SCOPES,
        )
        flow.redirect_uri = info["redirect_uri"]
        flow.fetch_token(authorization_response=redirect_url, code_verifier=info["verifier"])
        credentials = flow.credentials
        expiry = credentials.expiry.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if credentials.expiry else ""
        # 邮箱只信 Google userinfo，绝不用用户手填/历史值；解析不到时用 slug 兜底，
        # 保证落库的 account 永不为空（修复「未记录邮箱」）。
        email = self._drive_userinfo_email(credentials.token or "")
        existing = vault_backup.drive_account_slugs(self.vault)
        explicit = (slug or info.get("slug") or "").strip()
        if explicit:
            target = explicit  # 卡片上「重新授权」指定了账号，原位覆盖
        else:
            target = ""
            if email:
                for known in existing:
                    known_payload = vault_backup.get_drive_oauth(self.vault, known)
                    if known_payload and known_payload.get("account") == email:
                        target = known  # 同一邮箱重新授权 → 覆盖原账号，不新增
                        break
                if not target:
                    target = vault_backup.drive_slug_from_email(email) or ""
            if not target:
                target = self._allocate_drive_slug(existing, email)
            if email and target not in existing:
                clash = vault_backup.get_drive_oauth(self.vault, target)
                if clash and clash.get("account") and clash["account"] != email:
                    target = self._allocate_drive_slug(existing, target)
        label = email or target  # target 一定非空；label 只会是真实邮箱或 slug
        # 只存 token：rclone.conf 的 [gdrive] 不写 client_id/client_secret 时由 rclone
        # 内置官方 client 接管，令牌与配置天然一致；secret 不落 vault。
        payload = {
            "access_token": credentials.token or "",
            "refresh_token": credentials.refresh_token or "",
            "expiry": expiry,
            "token_type": "Bearer",
            "scope": "drive.file",
            "account": label,
        }
        cid = str(info.get("client_id") or "")
        if (
            cid
            and cid != RCLONE_DRIVE_CLIENT_ID
            and not vault_backup._is_suspended_client_id(cid)
        ):
            payload["client_id"] = cid  # 自有 client 的 id 不是秘密，便于后续 refresh
        meta = {"source": "admin-ui", "account": label}
        self.vault.put(vault_backup.DRIVE_ACCOUNT_PREFIX + target, payload, meta)
        if not existing:
            vault_backup.set_drive_primary(self.vault, target)
        try:
            vault_backup.materialize_rclone(config_path=self.rclone_config, vault=self.vault)
        except vault_backup.BackupError:
            pass  # 还没有 crypt 条目时只保存 token；下次物化再补齐
        return {
            "ok": True,
            "account": label,
            "slug": target,
            "primary": vault_backup.resolve_primary_slug(self.vault),
        }

    def drive_crypt_rotate(self) -> dict[str, Any]:
        def new_password() -> str:
            return (
                base64.urlsafe_b64encode(os.urandom(24)).decode().rstrip("=")[:CRYPT_PASSWORD_LEN]
            )

        self._drive_ready()
        self.vault.put(
            DRIVE_CRYPT_ENTRY,
            {"password": new_password(), "password2": new_password()},
            {"source": "admin-ui", "rotated_at": _now_iso()},
        )
        result = vault_backup.materialize_rclone(config_path=self.rclone_config, vault=self.vault)
        return {"ok": True, "sections": result["sections"]}

    def _rematerialize_drive(self) -> None:
        try:
            vault_backup.materialize_rclone(config_path=self.rclone_config, vault=self.vault)
        except vault_backup.BackupError:
            # 没有剩下任何 drive/* 条目：显式写空配置，清掉 [gdrive] 段。
            vault_backup._write_file_0600(Path(self.rclone_config), b"")

    def drive_revoke(self, slug: str = "") -> dict[str, Any]:
        self._drive_ready()
        target = (slug or "").strip() or vault_backup.resolve_primary_slug(self.vault)
        if target:
            deleted = vault_backup.delete_drive_account(self.vault, target)
        else:
            deleted = self.vault.delete(vault_backup.DRIVE_OAUTH_ENTRY)
        if deleted:
            self._drive_cache_forget(target)
        self._rematerialize_drive()
        return {
            "ok": True,
            "deleted": deleted,
            "slug": target,
            "primary": vault_backup.resolve_primary_slug(self.vault),
        }

    def drive_account_delete(self, slug: str) -> dict[str, Any]:
        self._drive_ready()
        target = (slug or "").strip()
        if not target:
            raise ApiError("缺少要删除的账号 slug", "drive_account_missing")
        deleted = vault_backup.delete_drive_account(self.vault, target)
        if not deleted:
            raise NotFoundError(f"没有这个 Drive 账号：{target}")
        self._drive_cache_forget(target)
        self._rematerialize_drive()
        return {
            "ok": True,
            "deleted": True,
            "slug": target,
            "primary": vault_backup.resolve_primary_slug(self.vault),
        }

    def drive_set_primary(self, slug: str) -> dict[str, Any]:
        self._drive_ready()
        target = (slug or "").strip()
        if not target:
            raise ApiError("缺少要设为主账号的 slug", "drive_account_missing")
        try:
            vault_backup.set_drive_primary(self.vault, target)
        except vault_backup.BackupError as exc:
            raise NotFoundError(str(exc)) from exc
        self._rematerialize_drive()
        return {"ok": True, "primary": target}

    # —— OneDrive（rclone onedrive 后端，token 与 Drive 完全隔离）——

    def _rematerialize_remotes(self) -> None:
        try:
            vault_backup.materialize_rclone(config_path=self.rclone_config, vault=self.vault)
        except vault_backup.BackupError:
            # 没有任何 drive/onedrive 账号时写空配置，避免旧段复活。
            vault_backup._write_file_0600(Path(self.rclone_config), b"")

    def _onedrive_remote(self, slug: str = "") -> str:
        slugs = vault_backup.onedrive_account_slugs(self.vault)
        target = (slug or "").strip() or vault_backup.resolve_onedrive_slug(self.vault, slugs)
        if not target:
            raise ApiError("还没有 OneDrive 账号，请先授权", "onedrive_account_missing")
        if target not in slugs:
            raise NotFoundError(f"没有这个 OneDrive 账号：{target}")
        if target == vault_backup.resolve_onedrive_slug(self.vault, slugs):
            return f"{vault_backup.ONEDRIVE_SECTION}:"
        return f"{vault_backup.ONEDRIVE_SECTION}-{target}:"

    def _onedrive_cache_store_quota(
        self, slug: str, quota: dict[str, int] | None, error: str | None
    ) -> None:
        cache = self._drive_cache()
        record = cache["accounts"].setdefault(f"onedrive:{slug}", {})
        record.update({"quota": quota, "error": error, "checked_at": time.time()})
        self._drive_cache_save()

    def onedrive_status(self) -> dict[str, Any]:
        """只读 vault + 本地缓存：账号、状态、配额、当前备份目标。"""
        self._drive_ready()
        slugs = vault_backup.onedrive_account_slugs(self.vault)
        primary = vault_backup.resolve_onedrive_slug(self.vault, slugs)
        cache = self._drive_cache()["accounts"]
        accounts: list[dict[str, Any]] = []
        for slug in slugs:
            payload = vault_backup.get_onedrive_oauth(self.vault, slug) or {}
            meta = self.vault.meta(vault_backup.ONEDRIVE_ACCOUNT_PREFIX + slug)
            record = cache.get(f"onedrive:{slug}") or {}
            accounts.append(
                {
                    "slug": slug,
                    "email": str(payload.get("account") or meta.get("account") or ""),
                    "primary": slug == primary,
                    "has_oauth": bool(payload.get("refresh_token")),
                    "quota": record.get("quota"),
                    "quota_error": record.get("error"),
                    "quota_checked_at": record.get("checked_at"),
                }
            )
        return {
            "accounts": accounts,
            "primary": primary,
            "has_oauth": bool(accounts),
            "target": vault_backup.get_backup_target(self.vault),
            "free_limit_bytes": vault_backup.ONEDRIVE_FREE_LIMIT_BYTES,
        }

    def onedrive_oauth_start(self, client_id: str = "", slug: str = "") -> dict[str, str]:
        """授权入口。rclone 内置 client 时用 `rclone authorize onedrive` 拿 token；
        用户自有 Microsoft 应用可用浏览器回调（PKCE，无需 client_secret）。"""
        self._drive_ready()
        cid = (client_id or "").strip() or os.environ.get(ONEDRIVE_CLIENT_ID_ENV, "").strip()
        if not cid:
            return {
                "mode": "rclone",
                "command": "rclone authorize onedrive",
                "hint": "在本机运行命令，浏览器完成 Microsoft 授权后把输出的整段 JSON 粘回来",
            }
        try:
            from google_auth_oauthlib.flow import InstalledAppFlow
        except ImportError as exc:
            raise RuntimeError(
                "OAuth 登录依赖未安装：pip install -r requirements.txt "
                f"(缺 {getattr(exc, 'name', None) or exc})"
            ) from exc
        verifier = base64.urlsafe_b64encode(os.urandom(48)).decode().rstrip("=")
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .decode()
            .rstrip("=")
        )
        flow = InstalledAppFlow.from_client_config(
            {
                "installed": {
                    "client_id": cid,
                    "client_secret": "",
                    "auth_uri": ONEDRIVE_AUTH_URL,
                    "token_uri": ONEDRIVE_TOKEN_URL,
                    "redirect_uris": [ONEDRIVE_REDIRECT_URI],
                }
            },
            ONEDRIVE_SCOPES,
        )
        flow.redirect_uri = ONEDRIVE_REDIRECT_URI
        url, state = flow.authorization_url(
            access_type="offline",
            prompt="consent",
            code_challenge=challenge,
            code_challenge_method="S256",
        )
        with self._lock:
            self._onedrive_oauth_states[state] = {
                "verifier": verifier,
                "client_id": cid,
                "slug": (slug or "").strip(),
                "created": time.time(),
            }
        self._oauth_states_save()
        return {"mode": "browser", "auth_url": url, "state": state}

    def onedrive_oauth_finish(
        self,
        token_json: str = "",
        redirect_url: str = "",
        account: str = "",
        slug: str = "",
        drive_type: str = "personal",
    ) -> dict[str, Any]:
        """保存 OneDrive token：接受 rclone authorize 的 JSON 或浏览器回调 URL。"""
        self._drive_ready()
        payload: dict[str, Any] = {}
        if token_json:
            try:
                decoded = json.loads(token_json)
            except json.JSONDecodeError as exc:
                raise ApiError("token JSON 不是合法 JSON", "onedrive_bad_token") from exc
            if not isinstance(decoded, dict):
                raise ApiError("token JSON 必须是对象", "onedrive_bad_token")
            payload = dict(decoded)
        elif redirect_url:
            from urllib.parse import parse_qs, urlparse

            state = (parse_qs(urlparse(redirect_url).query).get("state") or [""])[0]
            info = self._oauth_states_pop("onedrive", state)
            if not info:
                raise ValueError("state 不匹配或已过期，请重新发起授权")
            if "code=" not in redirect_url:
                raise ValueError("粘贴的 URL 里没有 code= 参数")
            try:
                from google_auth_oauthlib.flow import InstalledAppFlow
            except ImportError as exc:
                raise RuntimeError(
                    "OAuth 登录依赖未安装：pip install -r requirements.txt "
                    f"(缺 {getattr(exc, 'name', None) or exc})"
                ) from exc
            flow = InstalledAppFlow.from_client_config(
                {
                    "installed": {
                        "client_id": info["client_id"],
                        "client_secret": "",
                        "auth_uri": ONEDRIVE_AUTH_URL,
                        "token_uri": ONEDRIVE_TOKEN_URL,
                        "redirect_uris": [ONEDRIVE_REDIRECT_URI],
                    }
                },
                ONEDRIVE_SCOPES,
            )
            flow.redirect_uri = ONEDRIVE_REDIRECT_URI
            flow.fetch_token(authorization_response=redirect_url, code_verifier=info["verifier"])
            credentials = flow.credentials
            payload = {
                "access_token": credentials.token or "",
                "refresh_token": credentials.refresh_token or "",
                "expiry": (
                    credentials.expiry.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    if credentials.expiry
                    else ""
                ),
                "token_type": "Bearer",
            }
            slug = slug or info.get("slug") or ""
        else:
            raise ApiError("需要 token JSON 或回调 URL", "onedrive_bad_token")
        access = str(payload.get("access_token") or "")
        refresh = str(payload.get("refresh_token") or "")
        if not access or not refresh:
            raise ApiError("token 里缺少 access_token/refresh_token", "onedrive_bad_token")
        label = (account or payload.get("account") or "").strip()
        existing = vault_backup.onedrive_account_slugs(self.vault)
        explicit = (slug or "").strip()
        target = explicit or vault_backup.drive_slug_from_email(label) or "onedrive"
        base = target
        idx = 2
        while target in existing and target != explicit:
            target = f"{base}-{idx}"
            idx += 1
        record = {
            "access_token": access,
            "refresh_token": refresh,
            "expiry": str(payload.get("expiry") or ""),
            "token_type": str(payload.get("token_type") or "Bearer"),
            "scope": str(payload.get("scope") or vault_backup.ONEDRIVE_DEFAULT_SCOPE),
            "drive_type": (
                "business" if str(drive_type).lower() in ("business", "m365") else "personal"
            ),
            "account": label or target,
        }
        self.vault.put(
            vault_backup.ONEDRIVE_ACCOUNT_PREFIX + target,
            record,
            {"source": "admin-ui", "account": record["account"]},
        )
        if not existing:
            vault_backup.set_onedrive_primary(self.vault, target)
        self._rematerialize_remotes()
        return {
            "ok": True,
            "slug": target,
            "account": record["account"],
            "primary": vault_backup.resolve_onedrive_slug(self.vault),
        }

    def onedrive_test(self, slug: str = "") -> dict[str, Any]:
        """实时探测 OneDrive：`lsd` + `about`，配额写入缓存供状态页复用。"""
        remote = self._onedrive_remote(slug)
        target = (slug or "").strip() or vault_backup.resolve_onedrive_slug(self.vault)
        result: dict[str, Any] = {"ok": False, "remote": remote, "slug": target, "quota": None, "error": None}
        try:
            rc = self._rclone()
            rc.run("lsd", remote)
            about = rc.run("about", remote)
            result.update(ok=True, quota=vault_backup.parse_about(about.stdout or ""))
        except Exception as exc:  # noqa: BLE001
            result["error"] = _scrub(str(exc)[:300])
        self._onedrive_cache_store_quota(target, result["quota"], result["error"])
        return result

    def onedrive_delete(self, slug: str) -> dict[str, Any]:
        target = (slug or "").strip()
        if not target:
            raise ApiError("缺少要删除的 OneDrive 账号 slug", "onedrive_account_missing")
        if not vault_backup.delete_onedrive_account(self.vault, target):
            raise NotFoundError(f"没有这个 OneDrive 账号：{target}")
        self._drive_cache_forget(f"onedrive:{target}")
        # 删光账号后不能让备份目标继续指向不存在的 onedrive 段。
        if not vault_backup.onedrive_account_slugs(self.vault):
            if vault_backup.BACKUP_TARGET_ENTRY in self.vault.names():
                if str(
                    (self.vault.get(vault_backup.BACKUP_TARGET_ENTRY) or {}).get("provider")
                    or ""
                ) == "onedrive":
                    self.vault.delete(vault_backup.BACKUP_TARGET_ENTRY)
        self._rematerialize_remotes()
        return {"ok": True, "slug": target, "primary": vault_backup.resolve_onedrive_slug(self.vault)}

    def set_backup_target(self, provider: str = "") -> dict[str, Any]:
        """把备份目标切到 gdrive / onedrive；容量在 run-once 前再次校验。"""
        self._drive_ready()
        choice = (provider or "").strip() or "gdrive"
        if choice == "onedrive" and not vault_backup.onedrive_account_slugs(self.vault):
            raise ApiError("请先授权 OneDrive 账号，再切换备份目标", "onedrive_account_missing")
        try:
            target = vault_backup.set_backup_target(self.vault, choice)
        except vault_backup.BackupError as exc:
            raise ApiError(str(exc), "backup_target_invalid") from exc
        return {"ok": True, "target": target}

    def backup_run_once(self, dry_run: bool = False) -> dict[str, Any]:
        """按当前目标跑一次备份（drive_scheduler），OneDrive 前先做容量预估。"""
        import drive_scheduler

        self._drive_ready()
        target = vault_backup.get_backup_target(self.vault)
        out: dict[str, Any] = {"configured": bool(self.drive_data_dir), "target": target}
        if target["provider"] == "onedrive":
            slug = vault_backup.resolve_onedrive_slug(self.vault)
            cached = self._drive_cache()["accounts"].get(f"onedrive:{slug}") or {}
            quota = cached.get("quota")
            if not quota:
                try:
                    rc = self._rclone()
                    about = rc.run("about", target["quota_remote"])
                    quota = vault_backup.parse_about(about.stdout or "")
                except Exception as exc:  # noqa: BLE001
                    out.update(status="capacity_unknown", error=_scrub(str(exc)[:300]))
                    return out
            estimate = vault_backup.estimate_backup_bytes(
                self.vault.path, self.drive_data_dir if self.drive_data_dir else None
            )
            plan = vault_backup.check_capacity(quota, estimate["required_bytes"])
            out["estimate"] = estimate
            out["capacity"] = plan
            if not plan["ok"]:
                out.update(status="capacity_alert", message=plan["message"])
                return out
        try:
            result = drive_scheduler.sync_once(
                trigger="t5",
                vault_path=str(self.vault.path),
                data_dir=self.drive_data_dir,
                data_remote=target["data_remote"],
                backup_remote=target["backup_remote"],
                quota_remote=target["quota_remote"],
                rclone_bin=self.rclone_bin,
                config_path=self.rclone_config,
                runner=self._rclone_runner,
                state_path=self.drive_sync_state_path,
                dry_run=dry_run,
            )
        except Exception as exc:  # noqa: BLE001
            out.update(status="failed", error=_scrub(str(exc)[:300]))
            return out
        out.update(result["result"])
        return out

    # —— 任务 ——

    def _validate_argv(self, argv: Any) -> list[str]:
        if argv is None:
            return []
        if not isinstance(argv, list) or not all(isinstance(a, str) for a in argv):
            raise ApiError("argv 必须是字符串数组", "invalid_argv")
        if len(argv) > MAX_ARGV:
            raise ApiError(f"参数最多 {MAX_ARGV} 个", "too_many_args")
        if sum(len(a) for a in argv) > MAX_ARGV_CHARS:
            raise ApiError(f"参数总长度不能超过 {MAX_ARGV_CHARS} 字符", "too_many_args")
        for a in argv:
            if not ARG_RE.match(a):
                raise ApiError(f"参数不合法：{a!r}", "invalid_argv")
            if a.split("=")[0] in ("--out", "-o"):
                raise ApiError("--out 由服务端决定，不接受外部指定", "out_override")
        return list(argv)

    def _validate_source(self, script: str | None, upload_id: str | None) -> dict[str, Any]:
        if upload_id:
            meta = self.uploads.get(upload_id)
            if not meta:
                raise ApiError(f"上传的代码不存在：{upload_id}", "unknown_upload")
            return {
                "kind": "upload",
                "upload_id": upload_id,
                "filename": meta.get("filename"),
                "sha256": meta.get("sha256"),
            }
        if script is not None and not isinstance(script, str):
            raise ApiError("script 必须是字符串", "bad_source")
        if not script or script not in ALLOWED_SCRIPTS:
            raise ApiError(
                f"脚本不在白名单：{script or ''}（允许：{', '.join(sorted(ALLOWED_SCRIPTS))}）",
                "script_not_allowed",
            )
        return {"kind": "script", "name": script}

    def submit_job(
        self,
        script: str | None = None,
        argv: list[str] | None = None,
        *,
        device: str = "gpu",
        upload_id: str | None = None,
        timeout_s: int | None = None,
        account: str | None = None,
        accelerator: str | None = None,
    ) -> dict[str, Any]:
        if device not in DEVICES:
            raise ApiError(f"设备只能是 {' / '.join(DEVICES)}", "invalid_device")
        # GPU 任务可指定账号与加速器；CPU 任务忽略这两个字段。
        account_pin: str | None = None
        job_accelerator: str | None = None
        if device == "gpu":
            if account is not None:
                if not isinstance(account, str) or not SLUG_RE.fullmatch(account):
                    raise ApiError(f"账号格式不合法：{account!r}", "unknown_account")
                if self.store.get(account) is None:
                    raise ApiError(f"没有这个账号：{account}", "unknown_account")
                account_pin = account
            if accelerator is not None:
                try:
                    job_accelerator = gpu.validate_accelerator(accelerator)
                except ValueError as exc:
                    raise ApiError(str(exc), "invalid_accelerator") from exc
        with self._upload_lock:
            argv = self._validate_argv(argv)
            source = self._validate_source(script, upload_id)
        if timeout_s is not None:
            if (
                not isinstance(timeout_s, int)
                or isinstance(timeout_s, bool)
                or not (1 <= timeout_s <= 86400)
            ):
                raise ApiError("timeout_s 必须是 1..86400 的整数", "invalid_timeout")
        name = source.get("filename") if source["kind"] == "upload" else source["name"]
        job: dict[str, Any] = {
            "id": uuid.uuid4().hex[:12],
            "device": device,
            "executor": "local" if device == "cpu" else "colab",
            "script": name,
            "source": source,
            "accelerator": None if device == "cpu" else (job_accelerator or self.accelerator),
            "account_pin": account_pin,
            "argv": argv,
            "timeout_s": timeout_s,
            "status": "queued",
            "account": None,
            "created": time.time(),
            "started": None,
            "finished": None,
            "exit_code": None,
            "error": None,
            "artifact": None,
            "artifact_size": None,
            "tail": "",
            "candidates": [],
            "attempts": [],
            "timed_out": False,
            "duration_s": None,
            "cancel_requested": False,
            "cancel_reason": None,
        }
        with self._upload_lock:
            # 校验与落 job 必须在同一个临界区：否则 GC 可能在校验后、
            # job 引用建立前把上传删掉。
            if source["kind"] == "upload" and not self.uploads.get(source["upload_id"]):
                raise ApiError(f"上传的代码已被删除：{source['upload_id']}", "unknown_upload")
            self.store.add_job(job)
        with self._lock:
            self._remote_abort[job["id"]] = threading.Event()
            if device == "cpu":
                self._cpu_queue.append(job["id"])
            else:
                self._queue.append(job["id"])
        return job

    # —— GPU 直跑（同步）：开 T4 → 传代码 → 跑 → 直接返回结果 ——

    def gpu_accounts(self) -> dict[str, Any]:
        """GPU 可用账号一览（只读，不占额度、不碰 token）。"""
        now = time.time()
        accounts = self.store.accounts()
        holding = self._holding_slugs()
        _chosen, rows = sch.rank(accounts, now, min_interval_s=self.min_interval_s, holding=holding)
        by_slug = {a.slug: a for a in accounts}
        for row in rows:
            a = by_slug[row["slug"]]
            row.update(
                {
                    "enabled": a.enabled,
                    "has_token": self.has_token(a.slug),
                    "last_error": a.last_error,
                    "holding": a.slug in holding,
                }
            )
        return {
            "default_accelerator": self.accelerator,
            "accelerators": list(gpu.ACCELERATORS),
            "accounts": rows,
        }

    def run_gpu_now(
        self,
        *,
        account: str | None = None,
        accelerator: str = "T4",
        code: str | None = None,
        upload_id: str | None = None,
        script: str | None = None,
        argv: list[str] | None = None,
        timeout_s: int | None = None,
    ) -> dict[str, Any]:
        """同步在 T4 上跑一段代码并直接返回 stdout/stderr/退出码。

        与队列任务共用同一套候选与换号逻辑：指定账号只试该账号；不指定则
        按 rank 顺序逐个试；分配/取 token 失败换下一个号，远端代码 rc != 0
        不换号。跑完写一条已终态的 job 记录，管理页任务列表可见。
        长任务请走队列（POST /api/jobs），不要用同步接口等几十分钟。
        """
        try:
            accel = (
                gpu.validate_accelerator(accelerator)
                if accelerator is not None
                else self.accelerator
            )
        except ValueError as exc:
            raise ApiError(str(exc), "invalid_accelerator") from exc
        if timeout_s is not None:
            if (
                not isinstance(timeout_s, int)
                or isinstance(timeout_s, bool)
                or not (1 <= timeout_s <= 86400)
            ):
                raise ApiError("timeout_s 必须是 1..86400 的整数", "invalid_timeout")
        argv = self._validate_argv(argv)
        if code is not None:
            if not isinstance(code, str) or not code.strip():
                raise ApiError("code 不能为空", "bad_source")
            if len(code.encode("utf-8")) > MAX_UPLOAD_BYTES:
                raise ApiError(
                    f"内联代码不能超过 {MAX_UPLOAD_BYTES // 1024} KiB，请走上传接口",
                    "too_large",
                )
            src, name = code, "source.py"
        else:
            source = self._validate_source(script, upload_id)
            src, name = self._source_payload({"source": source, "script": source.get("name")})
        timeout = timeout_s if timeout_s is not None else self.job_timeout
        now = time.time()
        accounts = self.store.accounts()
        holding = self._holding_slugs()
        candidates, rows = gpu.order_candidates(
            accounts, now, account=account, holding=holding, min_interval_s=self.min_interval_s
        )
        if account and not any(r["slug"] == account for r in rows):
            raise ApiError(f"没有这个账号：{account}", "unknown_account")
        if not candidates:
            reasons = "；".join(f"{r['slug']}: {r['reason']}" for r in rows) or "没有任何账号"
            raise ApiError(f"没有可用账号 —— {reasons}", "no_account")
        job_id = uuid.uuid4().hex[:12]
        attempts: list[dict[str, Any]] = []
        for cand in candidates:
            with self._lock:
                if cand.slug in self._holders or cand.slug in self.leases.holding_slugs():
                    attempts.append(
                        {
                            "account": cand.slug,
                            "status": "skipped",
                            "error": "被占用：该号当前还有一个 runtime",
                        }
                    )
                    continue
                self._holders[cand.slug] = f"gpu-now-{job_id}"
            started = time.time()
            try:
                token = self._token_for(cand.slug)
                import remote_runner

                wrapped = remote_runner.wrap_source(
                    src, name, list(argv) + ["--out", f"/tmp/{job_id}.json"]
                )
                result = self._run_code(token, wrapped, accel, timeout)
                parsed = remote_runner.extract(result)
                duration = round(time.time() - started, 3)
                sch.on_success(cand)
                self.store.update(cand)
                record = {
                    "id": job_id,
                    "device": "gpu",
                    "executor": "colab",
                    "script": name,
                    "source": {
                        "kind": "upload" if upload_id else "script",
                        "name": name,
                        **({"upload_id": upload_id} if upload_id else {}),
                    },
                    "accelerator": accel,
                    "account_pin": account,
                    "account": cand.slug,
                    "argv": list(argv),
                    "timeout_s": timeout_s,
                    "status": "ok" if parsed["rc"] == 0 else "failed",
                    "created": now,
                    "started": started,
                    "finished": time.time(),
                    "exit_code": parsed["rc"],
                    "error": None,
                    "artifact": None,
                    "artifact_size": None,
                    "tail": _scrub(parsed["tail"]),
                    "candidates": rows,
                    "attempts": attempts + [{"account": cand.slug, "status": "ran", "error": None}],
                    "timed_out": False,
                    "duration_s": duration,
                    "cancel_requested": False,
                    "cancel_reason": None,
                }
                self.store.add_job(record)
                return {
                    "ok": parsed["rc"] == 0,
                    "job_id": job_id,
                    "account": cand.slug,
                    "accelerator": accel,
                    "exit_code": parsed["rc"],
                    "rc": parsed["rc"],
                    "stdout": result.get("stdout") or "",
                    "stderr": result.get("stderr") or "",
                    "duration_s": duration,
                    "attempts": record["attempts"],
                }
            except Exception as exc:  # noqa: BLE001 — 分配失败就换下一个号
                kind = gpu.classify_error(exc)
                error = _scrub(f"{type(exc).__name__}: {exc}"[:300])
                sch.on_failure(cand, f"{kind}: {exc}")
                self.store.update(cand)
                attempts.append(
                    {"account": cand.slug, "status": "failed", "error": error, "kind": kind}
                )
                LOG.warning(
                    "gpu direct run attempt failed, trying next account",
                    extra=logging_setup.make_extra(
                        event="gpu_run_attempt_failed",
                        job=job_id,
                        device="gpu",
                        account=cand.slug,
                        accelerator=accel,
                        error=error,
                    ),
                )
            finally:
                with self._lock:
                    self._holders.pop(cand.slug, None)
        error = "全部候选账号都失败了 —— " + "；".join(
            f"{a['account']}: {a.get('error') or a['status']}" for a in attempts
        )
        raise ApiError(_scrub(error[:300]), "gpu_run_failed")

    def _needs_lease_ensure_thread(self) -> bool:
        """是否启动后台 lease 循环。

        即使没有配置 ``--ensure-lease`` 账号，只要 LeaseManager 支持
        ``refresh_active_leases``，也必须运行 ensure 循环来定期刷新已有 active
        租约的凭据面（旧 lane 的 bridge 升级/shim 安装不该依赖新认领开关）。
        """
        if self.ensure_leases:
            return True
        return callable(getattr(self.leases, "refresh_active_leases", None))

    def start_worker(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._stop.clear()
        LOG.info(
            "workers starting",
            extra=logging_setup.make_extra(event="worker_start", cpu_workers=self.cpu_workers),
        )
        # 先恢复 lease（重启 keepalive + probe），再让 GPU worker 开始挑号，
        # 否则调度器会短暂地看到一个"空闲"的账号。
        try:
            self.leases.start()
        except Exception as exc:  # noqa: BLE001 — 恢复失败不能拖垮整个后台
            self.audit("lease_restore_error", error=_scrub(f"{type(exc).__name__}: {exc}"[:300]))
        # 热轮转控制器：默认配置是 enabled=false，只做 dry-run + 写状态，
        # 不动租约；打开 rotation.json 的 enabled 后才真正执行 plan()。
        if self.rotation_controller is not None:
            try:
                self.rotation_controller.start()
            except Exception as exc:  # noqa: BLE001 — 控制器起不来不阻塞后台
                self.audit(
                    "rotation_controller_error",
                    error=_scrub(f"{type(exc).__name__}: {exc}"[:300]),
                )
        self._worker = threading.Thread(target=self._worker_loop, name="job-worker", daemon=True)
        self._worker.start()
        if self._needs_lease_ensure_thread() and (
            self._ensure_thread is None or not self._ensure_thread.is_alive()
        ):
            self._ensure_thread = threading.Thread(
                target=self._ensure_loop, name="lease-ensure", daemon=True
            )
            self._ensure_thread.start()
        self._cpu_threads = [t for t in self._cpu_threads if t.is_alive()]
        while len(self._cpu_threads) < self.cpu_workers:
            idx = len(self._cpu_threads)
            t = threading.Thread(
                target=self._cpu_worker_loop, name=f"cpu-worker-{idx}", daemon=True
            )
            self._cpu_threads.append(t)
            t.start()

    def stop_worker(self) -> None:
        self._stop.set()
        LOG.info("workers stopping", extra=logging_setup.make_extra(event="worker_stop"))
        if self.rotation_controller is not None:
            try:
                self.rotation_controller.stop()
            except Exception:  # noqa: BLE001
                pass
        try:
            self.leases.shutdown()
        except Exception:  # noqa: BLE001
            pass
        with self._lock:
            procs = list(self._procs.values())
        for proc in procs:
            try:
                import cpu_runner

                cpu_runner.terminate_group(proc)
            except Exception:  # noqa: BLE001
                pass

    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                job_id = self._queue.pop(0) if self._queue else None
            if job_id is None:
                self._stop.wait(0.4)
                continue
            self._run_job_safely(job_id)

    def _cpu_worker_loop(self) -> None:
        while not self._stop.is_set():
            with self._lock:
                job_id = self._cpu_queue.pop(0) if self._cpu_queue else None
            if job_id is None:
                self._stop.wait(0.4)
                continue
            self._run_job_safely(job_id)

    def _run_job_safely(self, job_id: str) -> None:
        """worker 线程不能因为一次 state 写失败/意外异常就永久退出。"""
        logging_setup.clear_context()
        logging_setup.bind_context(job=job_id)
        try:
            self._execute(job_id)
        except Exception as exc:  # noqa: BLE001
            LOG.exception(
                "job worker crashed", extra=logging_setup.make_extra(event="job_error", job=job_id)
            )
            try:
                self.store.update_job(
                    job_id,
                    status="failed",
                    finished=time.time(),
                    error=_scrub(f"worker error: {type(exc).__name__}: {exc}"[:300]),
                )
            except Exception:  # noqa: BLE001 — 状态库自身坏了也不能杀死 worker
                pass
            self.audit(
                "worker_error", job=job_id, error=_scrub(f"{type(exc).__name__}: {exc}"[:300])
            )
            self._cleanup_tracking(job_id)
        finally:
            logging_setup.clear_context()

    def pending(self) -> int:
        with self._lock:
            return len(self._queue)

    def pending_cpu(self) -> int:
        with self._lock:
            return len(self._cpu_queue)

    def _execute(self, job_id: str) -> None:
        job = self.store.find_job(job_id)
        if not job:
            return
        if job.get("status") in TERMINAL_STATUSES:
            # 排队时被取消，但 worker 已经把它从队列里拿走了：这里收尾即可。
            self._cleanup_tracking(job_id)
            return
        if sch.job_device(job) == "cpu":
            self._execute_cpu(job)
        else:
            self._execute_gpu(job)

    # —— 任务辅助 ——

    def _is_cancelled(self, job_id: str) -> bool:
        with self._lock:
            if job_id in self._cancel_requested:
                return True
            ev = self._remote_abort.get(job_id)
            return bool(ev and ev.is_set())

    def _cleanup_tracking(self, job_id: str) -> None:
        with self._lock:
            self._cancel_requested.discard(job_id)
            self._remote_abort.pop(job_id, None)
            self._procs.pop(job_id, None)

    @staticmethod
    def _accepts_kwarg(fn: Callable[..., Any], name: str) -> bool:
        try:
            params = inspect.signature(fn).parameters
        except (TypeError, ValueError):
            return False
        return name in params or any(
            p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
        )

    @staticmethod
    def _effective_timeout(job: dict[str, Any], default: int) -> int:
        requested = job.get("timeout_s")
        return min(int(requested), int(default)) if requested else int(default)

    @staticmethod
    def _job_stem(job: dict[str, Any]) -> str:
        source = job.get("source") or {}
        name = source.get("filename") or source.get("name") or job.get("script") or "job"
        stem = re.sub(r"[^A-Za-z0-9._-]+", "_", Path(str(name)).stem)[:48]
        return stem or "job"

    def _source_payload(self, job: dict[str, Any]) -> tuple[str, str]:
        """返回 (源码, 展示名)。内置脚本与上传代码都从服务端可信位置读。"""
        source = job.get("source") or {"kind": "script", "name": job.get("script")}
        if source.get("kind") == "upload":
            upload_id = str(source.get("upload_id") or "")
            meta = self.uploads.get(upload_id)
            text = self.uploads.read_source(upload_id) if meta else None
            if meta is None or text is None:
                raise NotFoundError(f"上传的代码已被删除（{upload_id}）", "unknown_upload")
            return text, str(meta.get("filename") or "source.py")
        name = str(source.get("name") or job.get("script") or "")
        if name not in ALLOWED_SCRIPTS:
            raise ApiError(f"脚本不在白名单：{name}", "script_not_allowed")
        return (HARNESS_DIR / name).read_text(), name

    def _write_artifact(self, job_id: str, job: dict[str, Any], payload: Any) -> tuple[Path, int]:
        RESULTS_DIR.mkdir(exist_ok=True)
        text = json.dumps(payload, indent=2, ensure_ascii=False)
        if len(text.encode("utf-8")) > MAX_ARTIFACT_BYTES:
            text = json.dumps(
                {"_truncated": True, "_unparsed": text[:2000]}, indent=2, ensure_ascii=False
            )
        path = RESULTS_DIR / f"{job_id}-{self._job_stem(job)}.json"
        path.write_text(text)
        return path, len(text.encode("utf-8"))

    def _mark_cancelled(
        self,
        job_id: str,
        *,
        rc: int | None = None,
        tail: str | None = None,
        duration_s: float | None = None,
        artifact: str | None = None,
        artifact_size: int | None = None,
    ) -> None:
        fields: dict[str, Any] = {
            "status": "cancelled",
            "finished": time.time(),
            "cancel_requested": True,
            "cancel_reason": "user",
            "timed_out": False,
        }
        if rc is not None:
            fields["exit_code"] = rc
        if tail is not None:
            fields["tail"] = tail
        if duration_s is not None:
            fields["duration_s"] = duration_s
        if artifact is not None:
            fields["artifact"] = artifact
        if artifact_size is not None:
            fields["artifact_size"] = artifact_size
        self.store.update_job(job_id, **fields)

    # —— GPU 执行 ——

    def _execute_gpu(self, job: dict[str, Any]) -> None:
        job_id = job["id"]
        if self._is_cancelled(job_id):
            self._mark_cancelled(job_id)
            self._cleanup_tracking(job_id)
            return
        try:
            src, name = self._source_payload(job)
        except Exception as exc:  # noqa: BLE001 - 源不存在是本地失败，不碰账号
            error: str | None = _scrub(str(exc)[:300])
            self.store.update_job(job_id, status="failed", finished=time.time(), error=error)
            self._write_job_log(job, status="failed", error=error)
            LOG.warning(
                "job source unavailable",
                extra=logging_setup.make_extra(
                    event="job_finish", job=job_id, device="gpu", status="failed", error=error
                ),
            )
            self._cleanup_tracking(job_id)
            return

        now = time.time()
        accounts = self.store.accounts()
        holding = self._holding_slugs()
        accelerator = job.get("accelerator") or self.accelerator
        pin = job.get("account_pin")
        candidates, rows = gpu.order_candidates(
            accounts, now, account=pin, holding=holding, min_interval_s=self.min_interval_s
        )
        if pin and not any(r["slug"] == pin for r in rows):
            error = f"指定账号不存在：{pin}"
            self.store.update_job(
                job_id, status="failed", finished=now, error=error, candidates=rows
            )
            self._write_job_log(job, status="failed", error=error)
            self._cleanup_tracking(job_id)
            return
        if not candidates:
            reasons = "；".join(f"{r['slug']}: {r['reason']}" for r in rows) or "没有任何账号"
            error = f"没有可用账号 —— {reasons}"
            self.store.update_job(
                job_id, status="no_account", finished=now, error=error, candidates=rows
            )
            self._write_job_log(job, status="no_account", error=error)
            LOG.warning(
                "job has no available account",
                extra=logging_setup.make_extra(
                    event="job_finish",
                    job=job_id,
                    device="gpu",
                    status="no_account",
                    error=error,
                    candidates=[r["slug"] for r in rows],
                ),
            )
            self._cleanup_tracking(job_id)
            return

        out_path = f"/tmp/{job_id}.json"
        timeout = self._effective_timeout(job, self.job_timeout)
        attempts: list[dict[str, Any]] = []
        chosen: sch.Account | None = None
        result: dict[str, Any] | None = None
        for cand in candidates:
            if self._is_cancelled(job_id):
                self._mark_cancelled(job_id)
                self._write_job_log(job, status="cancelled", error="cancelled before start")
                self._cleanup_tracking(job_id)
                return
            with self._lock:
                if cand.slug in self._holders or cand.slug in self.leases.holding_slugs():
                    # rank 之后、占号之前，另一个线程给这个号建了执行端租约
                    # 或正在跑别的 GPU 任务：不要硬抢唯一 runtime，换下一个号。
                    attempts.append(
                        {
                            "account": cand.slug,
                            "status": "skipped",
                            "error": "被占用：该号当前还有一个 runtime",
                        }
                    )
                    continue
                self._holders[cand.slug] = job_id
            try:
                self.store.update_job(
                    job_id, status="running", account=cand.slug, started=now, candidates=rows
                )
            except Exception:
                # 占号成功但写状态失败：必须自己释放，不能把账号永久标成 holding。
                with self._lock:
                    self._holders.pop(cand.slug, None)
                self._cleanup_tracking(job_id)
                raise
            LOG.info(
                "job started",
                extra=logging_setup.make_extra(
                    event="job_start",
                    job=job_id,
                    device="gpu",
                    account=cand.slug,
                    accelerator=accelerator,
                    timeout_s=timeout,
                ),
            )
            job["account"] = cand.slug
            job["started"] = now
            # 极小窗口：上一步刚占住号，用户就取消了。这里在取 token/申请 runtime 前
            # 再确认一次，避免“已取消却仍去烧配额”。
            if self._is_cancelled(job_id):
                with self._lock:
                    self._holders.pop(cand.slug, None)
                self._mark_cancelled(job_id)
                self._write_job_log(
                    job, status="cancelled", error="cancelled before runtime allocation"
                )
                self._cleanup_tracking(job_id)
                return
            try:
                token = self._token_for(cand.slug)
                import remote_runner

                # 上传代码的落盘名也是 source.py；远端 sys.argv[0]/compile 文件名保持同一约定。
                remote_name = (
                    "source.py" if (job.get("source") or {}).get("kind") == "upload" else name
                )
                code = remote_runner.wrap_source(
                    src, remote_name, job["argv"] + ["--out", out_path]
                )
                abort = self._remote_abort.get(job_id)
                kwargs = {"abort": abort} if self._accepts_kwarg(self._run_code, "abort") else {}
                result = self._run_code(token, code, accelerator, timeout, **kwargs)
                chosen = cand
                attempts.append({"account": cand.slug, "status": "ran", "error": None})
                break
            except Exception as exc:  # noqa: BLE001 — 分配失败就换下一个号
                kind = gpu.classify_error(exc)
                error = _scrub(f"{type(exc).__name__}: {exc}"[:300])
                sch.on_failure(cand, f"{kind}: {exc}")
                self.store.update(cand)
                attempts.append(
                    {"account": cand.slug, "status": "failed", "error": error, "kind": kind}
                )
                with self._lock:
                    self._holders.pop(cand.slug, None)
                LOG.warning(
                    "job attempt failed, trying next account",
                    extra=logging_setup.make_extra(
                        event="job_attempt_failed",
                        job=job_id,
                        device="gpu",
                        account=cand.slug,
                        accelerator=accelerator,
                        error=error,
                    ),
                )
                continue
        if result is None or chosen is None:
            if attempts and all(a["status"] == "skipped" for a in attempts):
                # 全部候选都只是瞬时被占（租约刚建/别的任务刚占号）：放回队首，
                # 等状态稳定后重新挑号，不要把瞬时竞争记成任务失败。
                self._queue.insert(0, job_id)
                LOG.debug(
                    "job requeued due to account contention",
                    extra=logging_setup.make_extra(event="job_requeue", job=job_id, device="gpu"),
                )
                self._stop.wait(0.5)
                return
            error = "全部候选账号都失败了 —— " + "；".join(
                f"{a['account']}: {a.get('error') or a['status']}" for a in attempts
            )
            self.store.update_job(
                job_id,
                status="failed",
                finished=time.time(),
                error=_scrub(error[:300]),
                candidates=rows,
                attempts=attempts,
            )
            self._write_job_log(job, status="failed", error=error)
            LOG.error(
                "job failed",
                extra=logging_setup.make_extra(
                    event="job_finish",
                    job=job_id,
                    device="gpu",
                    status="failed",
                    error=error,
                ),
            )
            self._cleanup_tracking(job_id)
            return

        rc: int | None = None
        tail = ""
        duration = None
        try:
            import remote_runner

            parsed = remote_runner.extract(result)
            rc, tail = parsed["rc"], _scrub(parsed["tail"])
            duration = round(time.time() - now, 3)
            artifact_path = None
            artifact_size = None
            if parsed["artifact"] is not None:
                artifact_path, artifact_size = self._write_artifact(job_id, job, parsed["artifact"])

            cancelled = self._is_cancelled(job_id)
            stderr_hint = (result.get("stderr") or "").strip().splitlines()
            if cancelled:
                status = "cancelled"
                error = None
            elif rc == 0:
                status = "ok"
                error = None
            else:
                # 远端代码本身返回非 0：是代码失败，不换号重试。
                status = "failed"
                error = _scrub(stderr_hint[-1][:300] if stderr_hint else f"rc={rc}")
            self._write_job_log(
                job, status=status, rc=rc, duration_s=duration, result=result, error=error
            )
            LOG.log(
                logging.INFO if status == "ok" else logging.WARNING,
                "job finished",
                extra=logging_setup.make_extra(
                    event="job_finish",
                    job=job_id,
                    device="gpu",
                    status=status,
                    account=chosen.slug,
                    rc=rc,
                    duration_s=duration,
                    artifact_size=artifact_size,
                    error=error,
                ),
            )

            if cancelled:
                chosen.last_used = time.time()
                self.store.update(chosen)
                self._mark_cancelled(
                    job_id,
                    rc=rc,
                    tail=tail,
                    duration_s=duration,
                    artifact=str(artifact_path) if artifact_path else None,
                    artifact_size=artifact_size,
                )
            else:
                ok = rc == 0
                if ok:
                    sch.on_success(chosen)
                else:
                    sch.on_failure(
                        chosen, f"rc={rc} {stderr_hint[-1][:200] if stderr_hint else ''}"
                    )
                self.store.update(chosen)
                self.store.update_job(
                    job_id,
                    status="ok" if ok else "failed",
                    exit_code=rc,
                    finished=time.time(),
                    tail=tail,
                    duration_s=duration,
                    artifact=str(artifact_path) if artifact_path else None,
                    artifact_size=artifact_size,
                    error=None if ok else error,
                    attempts=attempts,
                )
        except Exception as exc:  # noqa: BLE001 — 任何异常都要把号放回池子并记失败
            if self._is_cancelled(job_id):
                chosen.last_used = time.time()
                self.store.update(chosen)
                self._mark_cancelled(job_id, rc=rc, tail=tail, duration_s=duration)
                self._write_job_log(
                    job,
                    status="cancelled",
                    rc=rc,
                    duration_s=duration,
                    result=result,
                    error=f"{type(exc).__name__}: {exc}",
                )
                LOG.info(
                    "job cancelled during execution",
                    extra=logging_setup.make_extra(
                        event="job_finish",
                        job=job_id,
                        device="gpu",
                        status="cancelled",
                        account=chosen.slug,
                        rc=rc,
                        duration_s=duration,
                    ),
                )
            else:
                error = _scrub(f"{type(exc).__name__}: {exc}"[:300])
                sch.on_failure(chosen, f"{type(exc).__name__}: {exc}")
                self.store.update(chosen)
                self.store.update_job(
                    job_id,
                    status="failed",
                    finished=time.time(),
                    exit_code=rc,
                    error=error,
                    tail=tail,
                    duration_s=duration,
                    attempts=attempts,
                )
                self._write_job_log(
                    job, status="failed", rc=rc, duration_s=duration, result=result, error=error
                )
                LOG.error(
                    "job failed",
                    extra=logging_setup.make_extra(
                        event="job_finish",
                        job=job_id,
                        device="gpu",
                        status="failed",
                        account=chosen.slug,
                        rc=rc,
                        duration_s=duration,
                        error=error,
                    ),
                )
        finally:
            with self._lock:
                self._holders.pop(chosen.slug, None)
            self._cleanup_tracking(job_id)

    # —— CPU 执行（不碰账号 / token / 调度状态）——

    def _execute_cpu(self, job: dict[str, Any]) -> None:
        job_id = job["id"]
        if self._is_cancelled(job_id):
            self._mark_cancelled(job_id)
            self._cleanup_tracking(job_id)
            return
        try:
            src, _name = self._source_payload(job)
        except Exception as exc:  # noqa: BLE001 - 源不存在就是本地失败
            error: str | None = _scrub(str(exc)[:300])
            self.store.update_job(job_id, status="failed", finished=time.time(), error=error)
            self._write_job_log(job, status="failed", error=error)
            LOG.warning(
                "job source unavailable",
                extra=logging_setup.make_extra(
                    event="job_finish", job=job_id, device="cpu", status="failed", error=error
                ),
            )
            self._cleanup_tracking(job_id)
            return

        with self._lock:
            if job_id in self._cancel_requested:
                cancelled_early = True
            else:
                cancelled_early = False
                self._cpu_running.add(job_id)
        if cancelled_early:
            self._mark_cancelled(job_id)
            self._write_job_log(job, status="cancelled", error="cancelled before start")
            LOG.info(
                "job cancelled before start",
                extra=logging_setup.make_extra(
                    event="job_finish", job=job_id, device="cpu", status="cancelled"
                ),
            )
            self._cleanup_tracking(job_id)
            return

        started = time.time()
        self.store.update_job(
            job_id,
            status="running",
            started=started,
            executor="local",
            account=None,
            accelerator=None,
        )
        timeout = self._effective_timeout(job, min(self.job_timeout, self.cpu_timeout))
        LOG.info(
            "job started",
            extra=logging_setup.make_extra(
                event="job_start", job=job_id, device="cpu", timeout_s=timeout
            ),
        )
        job["started"] = started
        workdir = None
        rc: int | None = None
        tail = ""
        duration = None
        result: dict[str, Any] | None = None
        try:
            import cpu_runner

            workdir = cpu_runner.make_workdir(self.cpu_work_root, job_id)
            artifact_path = Path(workdir) / "out.json"
            argv = list(job["argv"]) + ["--out", str(artifact_path)]
            limits = {
                "mem_bytes": self.cpu_mem_bytes,
                "fsize_bytes": self.cpu_fsize_bytes,
                "nofile": 256,
            }
            abort = self._remote_abort.get(job_id)

            def on_spawn(proc: Any) -> None:
                with self._lock:
                    self._procs[job_id] = proc

            kwargs = {
                "workdir": workdir,
                "timeout": timeout,
                "artifact_path": artifact_path,
                "limits": limits,
            }
            if self._accepts_kwarg(self._cpu_run, "on_spawn"):
                kwargs["on_spawn"] = on_spawn
            if self._accepts_kwarg(self._cpu_run, "abort"):
                kwargs["abort"] = abort
            result = self._cpu_run(src, "source.py", argv, **kwargs)
            parsed = cpu_runner.extract_local(result, artifact_path)
            rc, tail = int(parsed["rc"]), _scrub(parsed["tail"])
            duration = result.get("duration_s") or round(time.time() - started, 3)
            artifact_file = None
            artifact_size = None
            if parsed["artifact"] is not None:
                artifact_file, artifact_size = self._write_artifact(job_id, job, parsed["artifact"])

            cancelled = self._is_cancelled(job_id)
            timed_out = bool(result.get("timed_out"))
            stderr_hint = (result.get("stderr") or "").strip().splitlines()
            if cancelled:
                status = "cancelled"
                error = None
            elif timed_out:
                status = "failed"
                error = f"超时 {timeout}s（已强制终止进程组）"
            elif rc == 0:
                status = "ok"
                error = None
            else:
                status = "failed"
                error = _scrub(stderr_hint[-1][:300] if stderr_hint else f"rc={rc}")
            self._write_job_log(
                job, status=status, rc=rc, duration_s=duration, result=result, error=error
            )
            LOG.log(
                logging.INFO if status == "ok" else logging.WARNING,
                "job finished",
                extra=logging_setup.make_extra(
                    event="job_finish",
                    job=job_id,
                    device="cpu",
                    status=status,
                    rc=rc,
                    duration_s=duration,
                    timed_out=timed_out,
                    artifact_size=artifact_size,
                    error=error,
                ),
            )

            if cancelled:
                self._mark_cancelled(
                    job_id,
                    rc=rc,
                    tail=tail,
                    duration_s=duration,
                    artifact=str(artifact_file) if artifact_file else None,
                    artifact_size=artifact_size,
                )
            elif timed_out:
                self.store.update_job(
                    job_id,
                    status="failed",
                    exit_code=rc,
                    finished=time.time(),
                    tail=tail,
                    duration_s=duration,
                    timed_out=True,
                    artifact=str(artifact_file) if artifact_file else None,
                    artifact_size=artifact_size,
                    error=error,
                )
            else:
                ok = rc == 0
                self.store.update_job(
                    job_id,
                    status="ok" if ok else "failed",
                    exit_code=rc,
                    finished=time.time(),
                    tail=tail,
                    duration_s=duration,
                    artifact=str(artifact_file) if artifact_file else None,
                    artifact_size=artifact_size,
                    timed_out=False,
                    error=None if ok else error,
                )
        except Exception as exc:  # noqa: BLE001
            if self._is_cancelled(job_id):
                self._mark_cancelled(job_id, rc=rc, tail=tail, duration_s=duration)
                self._write_job_log(
                    job,
                    status="cancelled",
                    rc=rc,
                    duration_s=duration,
                    result=result,
                    error=f"{type(exc).__name__}: {exc}",
                )
                LOG.info(
                    "job cancelled during execution",
                    extra=logging_setup.make_extra(
                        event="job_finish",
                        job=job_id,
                        device="cpu",
                        status="cancelled",
                        rc=rc,
                        duration_s=duration,
                    ),
                )
            else:
                error = _scrub(f"{type(exc).__name__}: {exc}"[:300])
                self.store.update_job(
                    job_id,
                    status="failed",
                    finished=time.time(),
                    exit_code=rc,
                    tail=tail,
                    duration_s=duration,
                    error=error,
                )
                self._write_job_log(
                    job, status="failed", rc=rc, duration_s=duration, result=result, error=error
                )
                LOG.error(
                    "job failed",
                    extra=logging_setup.make_extra(
                        event="job_finish",
                        job=job_id,
                        device="cpu",
                        status="failed",
                        rc=rc,
                        duration_s=duration,
                        error=error,
                    ),
                )
        finally:
            with self._lock:
                self._cpu_running.discard(job_id)
            self._cleanup_tracking(job_id)
            try:
                import cpu_runner

                if not self.keep_workdir:
                    cpu_runner.cleanup_workdir(workdir)
            except Exception:  # noqa: BLE001
                pass

    # —— 取消 / 查询 / 产物 ——

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        job = self.store.find_job(job_id)
        if not job:
            raise NotFoundError(f"没有这个任务：{job_id}", "unknown_job")
        status = job.get("status")
        if status in TERMINAL_STATUSES:
            raise ConflictError(f"任务已结束（{status}），不能取消", "job_finished")
        LOG.info(
            "job cancel requested",
            extra=logging_setup.make_extra(
                event="job_cancel", job=job_id, device=sch.job_device(job), status=status
            ),
        )

        with self._lock:
            self._cancel_requested.add(job_id)
            self._remote_abort.setdefault(job_id, threading.Event()).set()
            was_queued = job_id in self._queue or job_id in self._cpu_queue
            if job_id in self._queue:
                self._queue.remove(job_id)
            if job_id in self._cpu_queue:
                self._cpu_queue.remove(job_id)

        if status == "queued":
            self.store.update_job(
                job_id,
                status="cancelled",
                finished=time.time(),
                cancel_requested=True,
                cancel_reason="user",
                duration_s=None,
            )
            self._write_job_log(
                job, status="cancelled", error="cancelled while queued; code never executed"
            )
            # 如果 worker 已经抢先从队列拿走，保留 cancel 标记，让它在开始执行前
            # 看到终态并自行清理；否则这里安全清理。
            if was_queued:
                self._cleanup_tracking(job_id)
            return {"id": job_id, "status": "cancelled"}

        if sch.job_device(job) == "gpu":
            # 远端 kernel 无法中断：接受取消，但只能等它自己结束/超时。
            self.store.update_job(
                job_id, status="cancelling", cancel_requested=True, cancel_reason="user"
            )
            return {"id": job_id, "status": "cancelling"}

        with self._lock:
            proc = self._procs.get(job_id)
            # worker 还持有这个任务时，终态必须由 worker 写：它手上有真实的
            # rc/tail/产物。这里抢先写 cancelled 会把 exit_code 丢成 None，
            # 轮询线程就可能看到“cancelled 但没有退出码”的半成品。
            worker_owns = job_id in self._cpu_running
        if proc is not None:
            try:
                import cpu_runner

                cpu_runner.terminate_group(proc)
            except Exception:  # noqa: BLE001
                pass
        if worker_owns:
            return {"id": job_id, "status": "cancelled"}
        # 进程重启后遗留的 running 状态没有 worker 收尾，这里直接落终态。
        self._mark_cancelled(job_id)
        return {"id": job_id, "status": "cancelled"}

    def job_detail(self, job_id: str) -> dict[str, Any]:
        job = self.store.find_job(job_id)
        if not job:
            raise NotFoundError(f"没有这个任务：{job_id}", "unknown_job")
        out = dict(job)
        out["device"] = sch.job_device(out)
        out["executor"] = out.get("executor") or ("local" if out["device"] == "cpu" else "colab")
        out["source"] = out.get("source") or {"kind": "script", "name": out.get("script")}
        out.setdefault("timed_out", False)
        out.setdefault("cancel_requested", False)
        out.setdefault("cancel_reason", None)
        out["tail"] = str(out.get("tail") or "")[-2000:]
        if out.get("started"):
            out["duration_s"] = round((out.get("finished") or time.time()) - out["started"], 3)
        else:
            out["duration_s"] = out.get("duration_s")
        art = self._artifact_meta(out.get("artifact"))
        out["artifact"] = art
        out["artifact_size"] = art["size"] if art else None
        if out["device"] == "gpu":
            out["candidates"] = out.get("candidates") or []
        else:
            out["candidates"] = []
        out["log"] = self._job_log_meta(job_id)
        return out

    def job_list(
        self, *, limit: int = 20, device: str | None = None, status: str | None = None
    ) -> dict[str, Any]:
        if not isinstance(limit, int) or not (1 <= limit <= sch.MAX_JOBS):
            raise ApiError("limit 必须是 1..200 的整数", "bad_query")
        if device is not None and device not in DEVICES:
            raise ApiError("device 只能是 cpu 或 gpu", "bad_query")
        valid_status = {
            "queued",
            "running",
            "cancelling",
            "cancelled",
            "ok",
            "failed",
            "no_account",
        }
        if status is not None and status not in valid_status:
            raise ApiError("status 不合法", "bad_query")
        rows = self.store.jobs(limit=sch.MAX_JOBS, device=device, status=status)
        return {"jobs": self._with_job_logs(rows[:limit]), "total": len(rows)}

    @staticmethod
    def _artifact_meta(raw: Any) -> dict[str, Any] | None:
        if not raw:
            return None
        try:
            path = Path(str(raw)).resolve()
            if not path.is_relative_to(RESULTS_DIR.resolve()):
                return None
            if path.is_symlink() or not path.is_file():
                return None
            st = path.stat()
        except (OSError, ValueError):
            return None
        return {"name": path.name, "size": st.st_size, "content_type": "application/json"}

    def artifact_file(self, job_id: str) -> tuple[str, bytes]:
        job = self.store.find_job(job_id)
        if not job:
            raise NotFoundError(f"没有这个任务：{job_id}", "unknown_job")
        raw = job.get("artifact")
        if not raw:
            raise NotFoundError(f"任务 {job_id} 没有产物", "no_artifact")
        try:
            path = Path(str(raw)).resolve()
            if not path.is_relative_to(RESULTS_DIR.resolve()):
                raise ValueError("outside results")
            if path.is_symlink() or not path.is_file():
                raise FileNotFoundError
            fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        except (OSError, ValueError):
            raise NotFoundError("产物不存在或已被删除", "artifact_gone") from None
        with os.fdopen(fd, "rb") as f:
            data = f.read(MAX_ARTIFACT_BYTES + 1)
        if len(data) > MAX_ARTIFACT_BYTES:
            raise NotFoundError("产物超过大小上限", "artifact_gone")
        return path.name, data

    # —— 日志 ——

    @staticmethod
    def _job_source_label(job: dict[str, Any]) -> str:
        source = job.get("source") or {}
        if source.get("kind") == "upload":
            return f"upload:{source.get('filename') or source.get('upload_id') or '?'}"
        return f"script:{source.get('name') or job.get('script') or '?'}"

    def _job_log_meta(self, job_id: str) -> dict[str, Any] | None:
        return logging_setup.job_log_meta(self.job_log_dir, job_id)

    def _with_job_logs(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for row in rows:
            item = dict(row)
            meta = self._job_log_meta(str(item.get("id") or ""))
            if meta:
                item["log"] = meta
            out.append(item)
        return out

    def _write_job_log(
        self,
        job: dict[str, Any],
        *,
        status: str,
        rc: int | None = None,
        duration_s: float | None = None,
        result: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> dict[str, Any] | None:
        """把一次任务的完整输出落盘；失败只记告警，绝不影响任务结果。"""
        if not self.job_log_dir:
            return None
        device = sch.job_device(job)
        header = {
            "job": job.get("id"),
            "device": device,
            "source": self._job_source_label(job),
            "account": job.get("account") or ("local" if device == "cpu" else None),
            "argv": " ".join(str(a) for a in (job.get("argv") or [])),
            "timeout_s": job.get("timeout_s"),
            "status": status,
            "exit_code": rc,
            "duration_s": duration_s,
            "started": job.get("started"),
            "finished": job.get("finished") or time.time(),
        }
        try:
            meta = logging_setup.write_job_log(
                self.job_log_dir,
                str(job["id"]),
                header=header,
                stdout=str((result or {}).get("stdout") or ""),
                stderr=str((result or {}).get("stderr") or ""),
                error=error,
                max_bytes=self.job_log_max_bytes,
            )
        except Exception as exc:  # noqa: BLE001
            LOG.warning(
                "job log write failed",
                extra=logging_setup.make_extra(
                    event="job_log_error",
                    job=str(job.get("id")),
                    error=f"{type(exc).__name__}: {exc}",
                ),
            )
            return None
        return meta

    def job_log_file(self, job_id: str) -> tuple[str, bytes]:
        if not self.store.find_job(job_id):
            raise NotFoundError(f"没有这个任务：{job_id}", "unknown_job")
        data = logging_setup.read_job_log(self.job_log_dir, job_id)
        if data is None:
            raise NotFoundError(f"任务 {job_id} 没有日志", "no_job_log")
        return f"{job_id}.log", data

    def logs_snapshot(
        self, *, limit: int = 200, level: str | None = None, query: str | None = None
    ) -> dict[str, Any]:
        paths = logging_setup.active_log_paths(self.log_dir)
        entries = logging_setup.read_entries_many(paths, limit=limit, level=level, query=query)
        return {
            "entries": entries,
            "files": logging_setup.list_files(self.log_dir),
            "limit": limit,
            "level": level,
        }

    def read_log_file(self, name: str) -> tuple[str, bytes, bool]:
        got = logging_setup.read_file(self.log_dir, name)
        if got is None:
            raise NotFoundError("没有这个日志文件", "no_log_file")
        data, truncated = got
        return name, data, truncated

    # —— 上传 ——

    def _upload_keep_ids(self) -> list[str]:
        keep: list[str] = []
        for job in self.store.jobs(limit=sch.MAX_JOBS):
            if job.get("status") not in ACTIVE_STATUSES:
                continue
            source = job.get("source") or {}
            if source.get("kind") == "upload" and source.get("upload_id"):
                keep.append(str(source["upload_id"]))
        return keep

    def upload_code(self, filename: str, code: Any = None, code_b64: Any = None) -> dict[str, Any]:
        if not self.allow_upload:
            raise ForbiddenError("上传功能已被 --no-upload 关闭", "upload_disabled")
        upload_store.validate_filename(filename)
        if code_b64 is not None and code is None:
            if not isinstance(code_b64, str):
                raise ApiError("code_b64 必须是字符串", "bad_request")
            try:
                code = base64.b64decode(code_b64.encode(), validate=True).decode("utf-8")
            except (binascii.Error, ValueError, UnicodeDecodeError):
                raise ApiError("code_b64 不是合法的 UTF-8 base64", "bad_request") from None
        if not isinstance(code, str):
            raise ApiError("缺少 code 或 code_b64", "bad_request")
        raw_size = len(code.encode("utf-8"))
        if raw_size > self.max_upload_bytes:
            raise upload_store.UploadError(
                f"代码超过上限 {self.max_upload_bytes} 字节", "upload_too_large"
            )
        with self._upload_lock:
            self.uploads.gc(
                budget_bytes=self.upload_budget_bytes,
                ttl_days=self.upload_ttl_days,
                keep_ids=self._upload_keep_ids(),
            )
            if self.uploads.used_bytes() + raw_size > self.upload_budget_bytes:
                raise upload_store.UploadError(
                    f"上传预算已满（上限 {self.upload_budget_bytes} 字节）",
                    "upload_budget_exceeded",
                )
            return self.uploads.save(filename, code, max_bytes=self.max_upload_bytes)

    def list_uploads(self, *, limit: int = 50) -> dict[str, Any]:
        if not isinstance(limit, int) or not (1 <= limit <= 200):
            raise ApiError("limit 必须是 1..200 的整数", "bad_query")
        return {
            "uploads": self.uploads.list(limit=limit),
            "budget_bytes": self.upload_budget_bytes,
            "used_bytes": self.uploads.used_bytes(),
        }

    def upload_detail(self, upload_id: str) -> dict[str, Any]:
        meta = self.uploads.get(upload_id)
        if not meta:
            raise NotFoundError(f"没有这个上传：{upload_id}", "unknown_upload")
        text = self.uploads.read_source(upload_id) or ""
        used_by = [
            job["id"]
            for job in self.store.jobs(limit=sch.MAX_JOBS)
            if (job.get("source") or {}).get("kind") == "upload"
            and (job.get("source") or {}).get("upload_id") == upload_id
        ]
        out = dict(meta)
        out["preview"] = _scrub(text[:4096])
        out["used_by"] = used_by
        return out

    def delete_upload(self, upload_id: str) -> bool:
        with self._upload_lock:
            if not self.uploads.get(upload_id):
                raise NotFoundError(f"没有这个上传：{upload_id}", "unknown_upload")
            if upload_store.UploadStore.referenced(upload_id, self.store.jobs(limit=sch.MAX_JOBS)):
                raise ConflictError(f"上传仍在被未结束的任务引用：{upload_id}", "upload_in_use")
            return self.uploads.delete(upload_id)


# ── HTTP ────────────────────────────────────────────────────────────────────

#: 路由表：(方法, 路径正则 fullmatch, Handler 方法名, 是否要求登录)。
#: _dispatch 先过 auth=False 的公开路由，再验登录 + CSRF，最后过 auth=True 的路由；
#: 顺序即原 _dispatch 里的顺序。/dl/bridge/<sha> 例外，仍在 _dispatch 里单独处理
#: （sha 不合法时要返回“没有这个文件”而不是“没有这个接口”）。
ROUTES: list[tuple[str, str, str, bool]] = [
    ("GET", "/", "_route_index", False),
    ("GET", "/index\\.html", "_route_index", False),
    ("GET", "/api/session", "_route_session", False),
    ("POST", "/api/login", "_route_login", False),
    # 执行端凭一次性 nonce 领取 relay 配置：公开面（执行端无登录态），
    # 但 nonce 门控 + 单次 + 按 IP 限失败，token 只回给持有 nonce 的调用方。
    ("POST", "/v1/executor/claim", "_route_executor_claim", False),
    ("GET", "/api/overview", "_route_overview", True),
    ("GET", "/api/logs", "_route_logs", True),
    ("GET", "/api/logs/download", "_route_logs_download", True),
    ("GET", "/api/leases", "_route_leases_list", True),
    ("POST", "/api/leases", "_route_lease_create", True),
    ("POST", "/api/leases/ensure", "_route_lease_ensure", True),
    ("GET", "/api/leases/([0-9a-f]{12})", "_route_lease_get", True),
    ("DELETE", "/api/leases/([0-9a-f]{12})", "_route_lease_stop", True),
    ("POST", "/api/logout", "_route_logout", True),
    ("POST", "/api/password", "_route_password", True),
    ("POST", "/api/oauth/start", "_route_oauth_start", True),
    ("POST", "/api/oauth/finish", "_route_oauth_finish", True),
    ("POST", "/api/uploads", "_route_upload_create", True),
    ("GET", "/api/uploads", "_route_uploads_list", True),
    ("GET", "/api/uploads/([0-9a-f]{12})", "_route_upload_get", True),
    ("DELETE", "/api/uploads/([0-9a-f]{12})", "_route_upload_delete", True),
    ("GET", "/api/jobs", "_route_jobs_list", True),
    ("POST", "/api/jobs", "_route_job_create", True),
    ("GET", "/api/jobs/([0-9a-f]{12})/artifact", "_route_job_artifact", True),
    ("GET", "/api/jobs/([0-9a-f]{12})/log", "_route_job_log", True),
    ("POST", "/api/jobs/([0-9a-f]{12})/cancel", "_route_job_cancel", True),
    ("GET", "/api/jobs/([0-9a-f]{12})", "_route_job_get", True),
    ("GET", "/api/gpu/accounts", "_route_gpu_accounts", True),
    ("POST", "/api/gpu/run", "_route_gpu_run", True),
    ("POST", "/api/accounts/([a-z0-9_-]{1,32})/toggle", "_route_account_toggle", True),
    ("POST", "/api/accounts/([a-z0-9_-]{1,32})/test", "_route_account_test", True),
    ("POST", "/api/accounts/([a-z0-9_-]{1,32})/reset", "_route_account_reset", True),
    ("DELETE", "/api/accounts/([a-z0-9_-]{1,32})", "_route_account_delete", True),
    ("GET", "/api/drive/status", "_route_drive_status", True),
    ("POST", "/api/drive/oauth/start", "_route_drive_oauth_start", True),
    ("POST", "/api/drive/oauth/finish", "_route_drive_oauth_finish", True),
    ("POST", "/api/drive/accounts/delete", "_route_drive_account_delete", True),
    ("POST", "/api/drive/accounts/primary", "_route_drive_account_primary", True),
    ("POST", "/api/drive/test", "_route_drive_test", True),
    ("POST", "/api/drive/crypt/rotate", "_route_drive_crypt_rotate", True),
    ("POST", "/api/drive/revoke", "_route_drive_revoke", True),
    ("POST", "/api/drive/sync", "_route_drive_sync", True),
    ("GET", "/api/onedrive/status", "_route_onedrive_status", True),
    ("POST", "/api/onedrive/oauth/start", "_route_onedrive_oauth_start", True),
    ("POST", "/api/onedrive/oauth/finish", "_route_onedrive_oauth_finish", True),
    ("POST", "/api/onedrive/test", "_route_onedrive_test", True),
    ("POST", "/api/onedrive/accounts/delete", "_route_onedrive_account_delete", True),
    ("POST", "/api/backup/target", "_route_backup_target", True),
    ("POST", "/api/backup/run-once", "_route_backup_run_once", True),
    ("GET", "/api/pools", "_route_pools_aggregate", True),
    ("GET", "/api/pools/kaggle", "_route_pool_kaggle", True),
    # 账号凭据管理：provider 段是参数（UI 不写死 provider 名）。
    ("GET", "/api/pools/([a-z0-9_-]+)/accounts", "_route_pool_accounts_list", True),
    ("POST", "/api/pools/([a-z0-9_-]+)/accounts", "_route_pool_account_add", True),
    ("POST", "/api/pools/([a-z0-9_-]+)/accounts/([a-z0-9_-]{1,32})/toggle",
     "_route_pool_account_toggle", True),
    ("POST", "/api/pools/([a-z0-9_-]+)/accounts/([a-z0-9_-]{1,32})/test",
     "_route_pool_account_test", True),
    ("DELETE", "/api/pools/([a-z0-9_-]+)/accounts/([a-z0-9_-]{1,32})",
     "_route_pool_account_delete", True),
    ("GET", "/api/pools/modelscope", "_route_pool_modelscope", True),
    ("GET", "/api/pools/survival", "_route_pool_survival", True),
    ("GET", "/api/pools/([a-z0-9_-]+)", "_route_pool_generic", True),
    ("POST", "/api/pools/([a-z0-9_-]+)/([0-9A-Za-z_.-]{1,128})/stop", "_route_pool_stop", True),
    ("POST", "/api/pools/([a-z0-9_-]+)/([0-9A-Za-z_.-]{1,128})/takeover", "_route_pool_takeover", True),
    ("POST", "/api/pools/([a-z0-9_-]+)/([0-9A-Za-z_.-]{1,128})/sentinel", "_route_pool_sentinel", True),
    ("POST", "/api/accounts/import", "_route_accounts_import", True),
]


class Handler(BaseHTTPRequestHandler):
    app: App
    trust_proxy = False  # 默认不信 X-Forwarded-*；挂 Cloudflare 时才开
    force_secure_cookie = False  # 或者让 X-Forwarded-Proto 自动决定
    server_version = "lab"
    sys_version = ""
    protocol_version = "HTTP/1.1"
    timeout = 20  # 防 slowloris：连接不许一直吊着
    _pending_cookie: str | None = None
    _head_only = False
    _status_code = 0
    _request_started = 0.0

    # 路由：(方法, 编译后的正则, 处理函数名)
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: D401
        """默认访问日志静音；统一由 `_log_access()` 写结构化日志。"""
        return

    def log_error(self, fmt: str, *args: Any) -> None:
        LOG.warning(
            "http protocol error",
            extra=logging_setup.make_extra(
                event="http_error", detail=fmt % args, ip=self.client_address[0]
            ),
        )

    def send_response(self, code: int, message: str | None = None) -> None:
        # 记录状态码供访问日志使用；BaseHTTPRequestHandler 的默认实现会调用
        # log_request()，而 log_message() 已被静音。
        self._status_code = int(code)
        super().send_response(code, message)

    def _log_access(
        self, method: str, path: str, query: dict[str, list[str]], started: float
    ) -> None:
        try:
            duration_ms = round((time.perf_counter() - started) * 1000, 2)
            safe_query: dict[str, Any] = {}
            for key, values in (query or {}).items():
                if re.search(r"(?i)(token|secret|passw|code|state|cookie)", key):
                    safe_query[key] = "[redacted]"
                else:
                    safe_query[key] = values
            LOG.info(
                "%s %s -> %s",
                method,
                path,
                self._status_code,
                extra=logging_setup.make_extra(
                    event="http_access",
                    method=self.command or method,
                    path=path,
                    status=self._status_code,
                    duration_ms=duration_ms,
                    ip=self.client_ip(),
                    request_id=self._request_id(),
                    user_agent=(self.headers.get("User-Agent") or "")[:160],
                    query=safe_query or None,
                    content_length=self.headers.get("Content-Length"),
                ),
            )
        except Exception:  # noqa: BLE001 — 访问日志失败不能影响响应
            pass

    # —— 工具 ——

    def _check_framing(self) -> None:
        """在路由之前统一校验报文边界；BaseHTTPRequestHandler 不支持 chunked。"""
        te = (self.headers.get("Transfer-Encoding") or "").strip().lower()
        if te:
            self.close_connection = True
            raise ApiError(
                "不支持 Transfer-Encoding，请使用 Content-Length", "unsupported_transfer_encoding"
            )
        values = self.headers.get_all("Content-Length") or []
        if len(set(v.strip() for v in values)) > 1:
            self.close_connection = True
            raise ApiError("Content-Length 冲突", "bad_request")
        if values and not values[0].strip().isdigit():
            self.close_connection = True
            raise ApiError("Content-Length 必须是十进制整数", "bad_request")

    def _body(self, max_bytes: int | None = None) -> dict[str, Any]:
        limit = MAX_BODY_BYTES if max_bytes is None else int(max_bytes)
        self._check_framing()
        length = int(self.headers.get("Content-Length") or 0)
        if length < 0:
            raise ValueError("Content-Length 不能为负")
        if length > limit:
            self.close_connection = True
            raise BodyTooLarge(f"请求体超过 {limit} 字节")
        if not length:
            self._body_done = True
            return {}
        raw = self.rfile.read(length)
        self._body_done = True
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"请求体不是合法 JSON: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError("请求体必须是 JSON 对象")
        return data

    def _finish_body(self) -> None:
        """排空没被处理函数读走的请求体。

        HTTP/1.1 默认 keep-alive，连接会被复用。像 ``POST /api/logout`` 这种只看
        会话、不关心 body 的成功路径如果直接把响应写回去，残留的 ``{}`` 会被
        BaseHTTPRequestHandler 当成下一条请求行解析成 ``{}GET /api/overview``，
        客户端拿到的就是 501 ``Unsupported method ('{}GET')``。错误路径已经用
        ``Connection: close`` 兜住了，成功路径在这里补齐。
        """
        if getattr(self, "_body_done", False) or self.close_connection:
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except (TypeError, ValueError):
            # 边界不确定时不能假装 body 长度为 0，只能断开连接。
            self.close_connection = True
            return
        if length <= 0:
            self._body_done = True
            return
        if length > MAX_BODY_BYTES:
            # 不为了对齐 keep-alive 去读一个超大 body，直接断连接。
            self.close_connection = True
            return
        try:
            while length > 0:
                chunk = self.rfile.read(min(length, 65536))
                if not chunk:
                    self.close_connection = True
                    break
                length -= len(chunk)
        except OSError:
            self.close_connection = True
        self._body_done = True

    def _request_id(self) -> str:
        rid = getattr(self, "_rid", None)
        if not rid:
            rid = uuid.uuid4().hex[:8]
            self._rid = rid
        return rid

    def _cookie_session(self) -> str | None:
        raw = self.headers.get("Cookie")
        if not raw:
            return None
        jar = SimpleCookie()
        try:
            jar.load(raw)
        except Exception:  # noqa: BLE001
            return None
        return jar[SESSION_COOKIE].value if SESSION_COOKIE in jar else None

    def _authed(self) -> bool:
        return self.app.auth.verify(self._cookie_session())

    # —— 网络身份与安全头 ——

    def client_ip(self) -> str:
        """限速/审计用的真实来源。只有显式信任代理时才看 CF 头。"""
        if self.trust_proxy:
            cf = (self.headers.get("CF-Connecting-IP") or "").strip()
            if cf:
                return cf
            fwd = (self.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
            if fwd:
                return fwd
        return self.client_address[0]

    def is_secure(self) -> bool:
        if self.force_secure_cookie:
            return True
        return (self.headers.get("X-Forwarded-Proto") or "").lower() == "https"

    def _sec_headers(self, nonce: str | None = None) -> dict[str, str]:
        # 注意：CSP 里的 nonce 必须用单引号包起来（'nonce-xxx'）。写成裸的
        # nonce-xxx 会被当成无效源，浏览器直接拦掉内联 script/style，页面
        # 只剩静态骨架（登录框不出来、表格一直“加载中…”）。
        src = f"'nonce-{nonce}'" if nonce else "'none'"
        csp = (
            "default-src 'none'; "
            f"script-src {src}; "
            f"style-src {src}; "
            # nonce 只作用于 <style> 元素；页面大量使用 style="..." 属性，
            # 必须单独放行 style-src-attr，否则初始隐藏/布局都会失效。
            "style-src-attr 'unsafe-inline'; "
            "img-src 'self' data:; connect-src 'self'; base-uri 'none'; "
            "form-action 'none'; frame-ancestors 'none'"
        )
        hdrs = {
            "X-Content-Type-Options": "nosniff",
            "X-Frame-Options": "DENY",
            "Referrer-Policy": "no-referrer",
            "Permissions-Policy": "geolocation=(), microphone=(), camera=()",
            "Cross-Origin-Opener-Policy": "same-origin",
            "Content-Security-Policy": csp,
        }
        if self.is_secure():
            hdrs["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
        return hdrs

    def _json(self, code: int, payload: Any, extra_headers: dict[str, str] | None = None) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Request-Id", self._request_id())
        for k, v in self._sec_headers().items():
            self.send_header(k, v)
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        pending = getattr(self, "_pending_cookie", None)
        if pending and not (extra_headers or {}).get("Set-Cookie"):
            self.send_header("Set-Cookie", pending)
        self.end_headers()
        if not self._head_only:
            self.wfile.write(data)

    def _json_error(
        self, code: int, error_code: str, message: str, extra_headers: dict[str, str] | None = None
    ) -> None:
        # 错误响应绝不携带上一条请求的续期 Cookie（错误路径不经过 _dispatch
        # 的每请求重置时尤其重要）。
        self._pending_cookie = None
        # 错误路径经常在读完请求体之前就返回（未登录 / CSRF / 415）。HTTP/1.1
        # 的连接会被复用，没读走的 body 会被当成下一条请求行解析，产生
        # “Bad request syntax” 噪声甚至请求错位。错误一律关闭连接。
        if code >= 400:
            self.close_connection = True
            hdrs = dict(extra_headers or {})
            hdrs.setdefault("Connection", "close")
            extra_headers = hdrs
        self._json(
            code,
            {"error": message, "error_code": error_code, "request_id": self._request_id()},
            extra_headers,
        )

    def _bytes(
        self,
        code: int,
        data: bytes,
        headers: dict[str, str],
        *,
        cache_control: str | None = "no-store",
    ) -> None:
        self.send_response(code)
        self.send_header("Content-Length", str(len(data)))
        if cache_control:
            self.send_header("Cache-Control", cache_control)
        self.send_header("X-Request-Id", self._request_id())
        for k, v in self._sec_headers().items():
            self.send_header(k, v)
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if not self._head_only:
            self.wfile.write(data)

    def _html(self, code: int, text: str) -> None:
        nonce = _b64e(os.urandom(18))
        text = text.replace("<script>", f'<script nonce="{nonce}">').replace(
            "<style>", f'<style nonce="{nonce}">'
        )
        data = text.encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for k, v in self._sec_headers(nonce).items():
            self.send_header(k, v)
        self.end_headers()
        if not self._head_only:
            self.wfile.write(data)

    # —— 分发 ——

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_HEAD(self) -> None:  # noqa: N802
        # 只发响应头，不写 body；curl -I / 健康检查依赖它。
        self._dispatch("GET", head=True)

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def do_PUT(self) -> None:  # noqa: N802
        self._method_not_allowed()

    def do_PATCH(self) -> None:  # noqa: N802
        self._method_not_allowed()

    def do_OPTIONS(self) -> None:  # noqa: N802
        self._method_not_allowed()

    def _method_not_allowed(self) -> None:
        self._rid = uuid.uuid4().hex[:8]
        # 这条路径绕过 _dispatch，必须自己重置每请求状态；否则同一个 keep-alive
        # 连接会把上一条请求的续期 Cookie 再发一次，或沿用 HEAD 的 _head_only。
        self._head_only = False
        self._body_done = True
        self._pending_cookie = None
        self._status_code = 0
        self._request_started = time.perf_counter()
        logging_setup.clear_context()
        logging_setup.bind_context(request_id=self._rid)
        self.close_connection = True
        try:
            return self._json_error(
                405,
                "method_not_allowed",
                f"不支持的方法：{self.command}",
                {"Allow": "GET, POST, DELETE"},
            )
        finally:
            parsed = urlparse(self.path)
            self._log_access(
                self.command, parsed.path, parse_qs(parsed.query), self._request_started
            )
            logging_setup.clear_context()

    @staticmethod
    def _query_int(query: dict[str, list[str]], name: str, default: int, lo: int, hi: int) -> int:
        raw = (query.get(name) or [str(default)])[0]
        try:
            value = int(raw)
        except (TypeError, ValueError):
            raise ApiError(f"{name} 必须是整数", "bad_query") from None
        if not (lo <= value <= hi):
            raise ApiError(f"{name} 必须在 {lo}..{hi} 之间", "bad_query")
        return value

    def _dispatch(self, method: str, head: bool = False) -> None:
        # 每个请求重置：HTTP/1.1 keep-alive 下 HEAD 之后可能紧跟 GET。
        self._head_only = head
        self._rid = uuid.uuid4().hex[:8]
        self._body_done = False
        self._pending_cookie = None
        self._status_code = 0
        self._request_started = time.perf_counter()
        logging_setup.clear_context()
        logging_setup.bind_context(request_id=self._rid)
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        try:
            # 所有路由（包括不读 body 的公开 GET）都必须先校验报文边界，
            # 否则残留字节会被当成下一条请求解析。
            self._check_framing()
            for _method, _pattern, _handler, _needs_auth in ROUTES:
                if _needs_auth or _method != method:
                    continue
                _m = re.fullmatch(_pattern, path)
                if _m:
                    return getattr(self, _handler)(query, _m, None)
            # 执行端二进制下载：公开端点（Colab runtime 没有登录态），只认精确 sha。
            if method == "GET" and path.startswith("/dl/bridge/"):
                m = re.fullmatch(r"/dl/bridge/([0-9a-f]{64})", path)
                if not m:
                    return self._json_error(404, "not_found", "没有这个文件")
                if not self.app.allow_bridge_download(self.client_ip()):
                    return self._json_error(
                        429,
                        "rate_limited",
                        "下载过于频繁，请稍后再试",
                        {"Retry-After": str(int(BRIDGE_DL_WINDOW_S))},
                    )
                name, data = self.app.bridge_download(m.group(1))
                return self._bytes(
                    200,
                    data,
                    {
                        "Content-Type": "application/octet-stream",
                        "Content-Disposition": f'attachment; filename="{name}"',
                        "X-Bridge-Sha256": m.group(1),
                    },
                    cache_control="public, max-age=31536000, immutable",
                )

            # 以下全部要求登录
            session = self._cookie_session()
            state = self.app.auth.check(session) if session else "bad"
            if state != "ok":
                if state in ("idle", "expired"):
                    self.app.audit("session_rejected", state=state, ip=self.client_ip())
                    return self._json_error(401, "session_invalid", "会话已失效，请重新登录")
                return self._json_error(401, "unauthenticated", "未登录")
            new_cookie = self._renew_cookie(session)
            if method in ("POST", "DELETE") and self.headers.get(CSRF_HEADER) != "1":
                self.app.audit("csrf_rejected", path=path, ip=self.client_ip())
                return self._json_error(403, "csrf_missing", f"缺少 {CSRF_HEADER} 请求头")
            self._pending_cookie = new_cookie

            for _method, _pattern, _handler, _needs_auth in ROUTES:
                if not _needs_auth or _method != method:
                    continue
                _m = re.fullmatch(_pattern, path)
                if _m:
                    return getattr(self, _handler)(query, _m, session)
            return self._json_error(404, "not_found", f"没有这个接口：{method} {path}")
        except BodyTooLarge as exc:
            self.app.audit("body_too_large", path=path, ip=self.client_ip())
            return self._json_error(413, "body_too_large", str(exc))
        except lease.LeaseError as exc:
            return self._json_error(
                getattr(exc, "status", 400), getattr(exc, "error_code", "lease_error"), str(exc)
            )
        except ApiError as exc:
            return self._json_error(_status_for(exc), _error_code_for(exc), str(exc))
        except ConflictError as exc:
            return self._json_error(409, _error_code_for(exc), str(exc))
        except PermissionError as exc:
            return self._json_error(403, _error_code_for(exc), str(exc))
        except LookupError as exc:
            return self._json_error(404, _error_code_for(exc), str(exc))
        except ValueError as exc:
            return self._json_error(400, _error_code_for(exc), str(exc))
        except Exception as exc:  # noqa: BLE001
            LOG.exception(
                "unhandled request error",
                extra=logging_setup.make_extra(
                    event="server_error",
                    request_id=self._request_id(),
                    path=path,
                    ip=self.client_ip(),
                    error=f"{type(exc).__name__}: {exc}"[:500],
                ),
            )
            self.app.audit(
                "server_error",
                request_id=self._request_id(),
                path=path,
                error=f"{type(exc).__name__}: {exc}"[:500],
                ip=self.client_ip(),
            )
            return self._json_error(500, "internal", "服务器内部错误，请把 request_id 提供给管理员")
        finally:
            # 成功路径也可能没读 body，不排空就会污染同一条 keep-alive 连接。
            self._finish_body()
            self._log_access(method, path, query, self._request_started)
            logging_setup.clear_context()

    def _route_index(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._html(200, (HARNESS_DIR / "admin_ui.html").read_text())

    def _route_session(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(
            200, {"authenticated": self._authed(), "configured": self.app.auth.has_password()}
        )

    def _route_login(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._login()

    def _route_executor_claim(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        """公开领取端点：校验并作废 nonce，成功才回 relay 配置。

        失败统一 403、不区分“过期/复用/backend 不符/不存在”，避免给爆破者
        任何区分信号。审计记 backend/结果/来源 + **拒绝原因类别与调用方标识**
        （UA/Content-Type/长度/代理链），便于把探针误入与真 denied 分开；
        **绝不记 nonce 明文或 token，也不记请求体内容**。
        同因同源的重复拒绝按窗口抑制计数，避免刷屏淹没真 denied；
        每个（原因, 来源）的首条仍当场落盘。
        """
        ip = self.client_ip()
        try:
            body = self._body()
        except ValueError:
            self.app.note_claim_failure(ip)
            self._claim_deny_audit(reason=CLAIM_DENY_BODY_NOT_JSON, backend="<invalid>", ip=ip)
            return self._json_error(403, "claim_denied", "nonce 不可用")
        raw_nonce = body.get("nonce")
        raw_backend = body.get("backend")
        nonce = raw_nonce if isinstance(raw_nonce, str) else None
        backend = raw_backend if isinstance(raw_backend, str) else None
        safe_backend = backend if backend and claim.BACKEND_RE.fullmatch(backend) else "<invalid>"
        # 拒绝原因类别（只进审计）：先分“请求形态”，再分“凭据”。
        if not body:
            reason = CLAIM_DENY_EMPTY_BODY
        elif backend is None:
            reason = CLAIM_DENY_MISSING_BACKEND
        elif safe_backend == "<invalid>":
            reason = CLAIM_DENY_BAD_BACKEND
        elif nonce is None:
            reason = CLAIM_DENY_MISSING_NONCE
        else:
            reason = CLAIM_DENY_NONCE_REJECTED
        if self.app.claim_rate_limited(ip):
            self.app.audit("executor_claim", backend=safe_backend, result="rate_limited", ip=ip)
            return self._json_error(
                429,
                "rate_limited",
                "尝试过于频繁，请稍后再试",
                {"Retry-After": str(int(CLAIM_FAIL_WINDOW_S))},
            )
        # 先确认控制面确有 relay token：配置缺失不该烧掉 nonce，也不算暴力尝试。
        if not self.app._fresh_relay_token():
            self.app.audit("executor_claim", backend=safe_backend, result="not_configured", ip=ip)
            return self._json_error(503, "not_configured", "服务暂不可用")
        ok = False
        if nonce is not None and backend is not None:
            ok = self.app.claim_store.consume(nonce, backend)
        if not ok:
            self.app.note_claim_failure(ip)
            self._claim_deny_audit(reason=reason, backend=safe_backend, ip=ip)
            return self._json_error(403, "claim_denied", "nonce 不可用")
        self.app.audit("executor_claim", backend=backend, result="ok", ip=ip)
        return self._json(200, self.app.executor_claim_payload(backend))

    def _claim_deny_audit(self, *, reason: str, backend: str, ip: str) -> None:
        """写一条 claim 拒绝审计（带原因类别 + 可得的调用方标识，同因抑制计数）。

        审计是安全事实：每个 (原因, 来源) 的**首条**当场写，绝不延迟；窗口内
        重复只累加，窗口结束后的首条带 suppressed（“此前 N 次未记录”），
        与 workspace_sync / health 日志抑制同一口径。
        """
        decision = self.app.claim_deny_throttle.note(reason, ip, time.time())
        if not decision["emit"]:
            return
        fields: dict[str, Any] = {
            "reason": reason,
            "ip": ip,
            # 调用方标识：只取请求头/长度，绝不取 nonce 或 body 内容。
            "user_agent": (self.headers.get("User-Agent") or "")[:120],
            "content_type": (self.headers.get("Content-Type") or "")[:80],
            "content_length": int(self.headers.get("Content-Length") or 0),
        }
        if self.trust_proxy:
            # 只有显式信任代理时这些头才可信（与 client_ip 的判定一致）。
            cf_ip = (self.headers.get("CF-Connecting-IP") or "").strip()
            fwd = (self.headers.get("X-Forwarded-For") or "").strip()
            if cf_ip:
                fields["cf_ip"] = cf_ip[:64]
            if fwd:
                fields["forwarded_for"] = fwd[:160]
        if decision["suppressed"]:
            fields["suppressed"] = decision["suppressed"]
            fields["detail"] = f"{reason}（此前 {decision['suppressed']} 次未记录）"
        self.app.audit("executor_claim", backend=backend, result="denied", **fields)

    def _route_overview(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        # 面板要显示"当前"二进制 sha：热替换后不重启 admin 也能看到变化。
        self.app._refresh_bridge_sha()
        return self._json(200, self.app.overview())

    def _route_logs(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        limit = self._query_int(query, "limit", 200, 1, 1000)
        level = (query.get("level") or [""])[0].strip().upper()
        if level and level not in logging_setup.LEVELS:
            raise ApiError(f"level 只能是 {'/'.join(logging_setup.LEVELS)}", "bad_level")
        keyword = (query.get("q") or [""])[0][:200]
        return self._json(
            200, self.app.logs_snapshot(limit=limit, level=level or None, query=keyword or None)
        )

    def _route_logs_download(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        name = (query.get("file") or [""])[0]
        name, data, truncated = self.app.read_log_file(name)
        headers = {
            "Content-Type": "application/x-ndjson; charset=utf-8",
            "Content-Disposition": f'attachment; filename="{name}"',
        }
        if truncated:
            headers["X-Log-Truncated"] = "1"
        return self._bytes(200, data, headers)

    def _route_leases_list(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        self.app._refresh_bridge_sha()
        return self._json(
            200, {"leases": self.app.leases.list(), "config": self.app.lease_config.as_public()}
        )

    def _route_lease_create(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        # 建租约前先跟上当前二进制的 sha，否则 bootstrap 会下载到
        # 对不上 sha 的字节（见 _refresh_bridge_sha）。
        self.app._refresh_bridge_sha()
        body = self._body()
        account = str(body.get("account") or "").strip()
        known = {a.slug for a in self.app.store.accounts()}
        if account not in known:
            return self._json_error(404, "unknown_account", f"没有这个账号：{account or '（空）'}")
        ttl = body.get("ttl_s")
        if ttl is not None:
            try:
                ttl = float(ttl)
            except (TypeError, ValueError):
                raise ApiError("ttl_s 必须是数字", "bad_ttl") from None
            if not math.isfinite(ttl) or ttl < 0:
                raise ApiError("ttl_s 必须是有限非负数", "bad_ttl")
        rec = self.app.create_lease(account, ttl_s=ttl)
        self.app.audit("lease_create", lease=rec["id"], account=account, ip=self.client_ip())
        return self._json(202, rec)

    def _route_lease_ensure(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        # 幂等入口：cron/keepalive 可反复调用；已有 active/starting
        # 直接复用，不新开 runtime。返回 created 让调用方区分。
        self.app._refresh_bridge_sha()
        body = self._body()
        account = str(body.get("account") or "").strip()
        known = {a.slug for a in self.app.store.accounts()}
        if account not in known:
            return self._json_error(404, "unknown_account", f"没有这个账号：{account or '（空）'}")
        ttl = body.get("ttl_s")
        if ttl is not None:
            try:
                ttl = float(ttl)
            except (TypeError, ValueError):
                raise ApiError("ttl_s 必须是数字", "bad_ttl") from None
            if not math.isfinite(ttl) or ttl < 0:
                raise ApiError("ttl_s 必须是有限非负数", "bad_ttl")
        rec, created = self.app.ensure_lease(account, ttl_s=ttl)
        self.app.audit(
            "lease_ensure", lease=rec["id"], account=account, created=created, ip=self.client_ip()
        )
        return self._json(202 if created else 200, {"lease": rec, "created": created})

    def _route_lease_get(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.leases.get(m.group(1)))

    def _route_lease_stop(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        force = (query.get("force_unassign") or ["0"])[0].lower() in ("1", "true", "yes")
        rec = self.app.leases.stop(m.group(1), force_unassign=force, reason="manual", async_=True)
        self.app.audit("lease_stop", lease=m.group(1), force_unassign=force, ip=self.client_ip())
        return self._json(202, rec)

    def _route_pools_aggregate(self, query, m, session):
        return self._json(200, self.app.pools_aggregate())

    def _pool_route(self, provider: str):
        try:
            snap = self.app.pool_snapshot(provider)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        except (KeyError, ValueError):
            return self._json_error(404, "unknown_pool", f"没有这个池：{provider}")
        return self._json(200, snap)

    def _route_pool_generic(self, query, m, session):
        return self._pool_route(m.group(1))

    def _route_pool_kaggle(self, query, m, session):
        return self._pool_route("kaggle")

    def _route_pool_accounts_list(self, query, m, session):
        provider = m.group(1)
        if provider not in pools.MANAGED_ACCOUNT_PROVIDERS:
            return self._json_error(400, "bad_provider", "该池不支持凭据管理")
        try:
            snap = self.app.pool_snapshot(provider)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        return self._json(200, {"provider": provider, "accounts": snap.get("accounts") or []})

    def _route_pool_account_add(self, query, m, session):
        provider = m.group(1)
        body = self._body()
        entry = body.get("account") if isinstance(body.get("account"), dict) else body
        if not isinstance(entry, dict):
            raise ApiError("需要 username+key 或凭据 JSON", "bad_entry")
        try:
            out = self.app.pool_account_add(provider, entry)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        # 审计只记 slug 与结果，凭据值永不进审计。
        self.app.audit(
            "pool_account_add", provider=provider, slug=out.get("slug"),
            ok=bool(out.get("ok")), ip=self.client_ip(),
        )
        return self._json(200 if out.get("ok") else 422, out)

    def _route_pool_account_toggle(self, query, m, session):
        provider, slug = m.group(1), m.group(2)
        body = self._body()
        try:
            out = self.app.pool_account_toggle(provider, slug, bool(body.get("enabled")))
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        self.app.audit(
            "pool_account_toggle", provider=provider, slug=slug,
            enabled=bool(out.get("enabled")), ip=self.client_ip(),
        )
        return self._json(200, out)

    def _route_pool_account_delete(self, query, m, session):
        provider, slug = m.group(1), m.group(2)
        try:
            out = self.app.pool_account_delete(provider, slug)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        self.app.audit("pool_account_delete", provider=provider, slug=slug, ip=self.client_ip())
        return self._json(200, out)

    def _route_pool_account_test(self, query, m, session):
        provider, slug = m.group(1), m.group(2)
        try:
            out = self.app.pool_account_test(provider, slug)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        return self._json(200, out)

    def _route_pool_modelscope(self, query, m, session):
        return self._pool_route("modelscope")

    def _route_pool_survival(self, query, m, session):
        return self._pool_route("survival")

    def _route_pool_stop(self, query, m, session):
        provider, lease_id = m.group(1), m.group(2)
        try:
            rec = self.app.pool_stop(provider, lease_id)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        self.app.audit("pool_stop", provider=provider, lease=lease_id, ip=self.client_ip())
        return self._json(200, {"lease": rec})

    def _route_pool_takeover(self, query, m, session):
        provider, lease_id = m.group(1), m.group(2)
        try:
            rec = self.app.pool_takeover(provider, lease_id)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        self.app.audit("pool_takeover", provider=provider, lease=lease_id, ip=self.client_ip())
        return self._json(200, {"lease": rec})

    def _route_pool_sentinel(self, query, m, session):
        provider, lease_id = m.group(1), m.group(2)
        body = self._body()
        enabled = bool(body.get("enabled"))
        try:
            out = self.app.pool_sentinel(provider, lease_id, enabled)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        self.app.audit(
            "pool_sentinel", provider=provider, lease=lease_id, enabled=enabled, ip=self.client_ip()
        )
        return self._json(200, out)

    def _route_accounts_import(self, query, m, session):
        body = self._body()
        provider = str(body.get("provider") or "").strip()
        if provider not in pools.POOL_PROVIDERS:
            raise ApiError("provider 只能是 kaggle 或 modelscope", "bad_provider")
        entries = body.get("accounts")
        if body.get("account") is not None:
            entries = [body["account"]]
        if not isinstance(entries, list) or not entries:
            raise ApiError("需要 account（单条）或 accounts（批量）", "bad_import")
        if len(entries) > 50:
            raise ApiError("单次最多导入 50 条", "bad_import")
        try:
            results = self.app.pool_import(provider, entries)
        except pools.PoolError as exc:
            return self._json_error(exc.status, exc.error_code, str(exc))
        ok = sum(1 for r in results if r.get("ok"))
        # 审计只记数量与 slug，凭据永不进审计。
        self.app.audit(
            "account_import",
            provider=provider,
            total=len(results),
            ok=ok,
            slugs=[r.get("slug") for r in results],
            ip=self.client_ip(),
        )
        return self._json(200 if ok else 422, {"provider": provider, "results": results})

    def _route_logout(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        self.app.auth.revoke(session)
        return self._json(
            200,
            {"ok": True},
            {
                "Set-Cookie": f"{SESSION_COOKIE}=; {self._cookie_attrs().replace(f'Max-Age={SESSION_TTL_S}', 'Max-Age=0')}"
            },
        )

    def _route_password(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._change_password()

    def _route_oauth_start(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.oauth_start())

    def _route_oauth_finish(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.oauth_finish(
            body.get("redirect_url", ""), body.get("slug", ""), body.get("email", "")
        )
        self.app.audit("account_add", slug=out["slug"], ip=self.client_ip())
        return self._json(200, out)

    def _route_upload_create(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if ctype != "application/json":
            return self._json_error(
                415, "unsupported_media_type", "Content-Type 必须是 application/json"
            )
        max_body = self.app.max_upload_bytes * 4 + 8192
        body = self._body(max_bytes=max_body)
        meta = self.app.upload_code(
            body.get("filename", ""), body.get("code"), body.get("code_b64")
        )
        self.app.audit(
            "upload_add",
            upload=meta["id"],
            filename=meta["filename"],
            size=meta["size"],
            ip=self.client_ip(),
        )
        return self._json(201, meta)

    def _route_uploads_list(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        limit = self._query_int(query, "limit", 50, 1, 200)
        return self._json(200, self.app.list_uploads(limit=limit))

    def _route_upload_get(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.upload_detail(m.group(1)))

    def _route_upload_delete(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        ok = self.app.delete_upload(m.group(1))
        self.app.audit("upload_delete", upload=m.group(1), ip=self.client_ip())
        return self._json(200, {"ok": ok})

    def _route_jobs_list(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        limit = self._query_int(query, "limit", 20, 1, sch.MAX_JOBS)
        _device = query.get("device")
        device = _device[0] if _device else None
        _status = query.get("status")
        status = _status[0] if _status else None
        return self._json(200, self.app.job_list(limit=limit, device=device, status=status))

    def _route_job_create(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        argv = body.get("argv") or []
        if not isinstance(argv, list) or not all(isinstance(a, str) for a in argv):
            raise ApiError("argv 必须是字符串数组", "invalid_argv")
        device = body.get("device") or "gpu"
        script = body.get("script")
        upload_id = body.get("upload_id")
        source = body.get("source")
        if source is not None:
            if not isinstance(source, dict):
                raise ApiError("source 必须是对象", "bad_source")
            kind = source.get("kind")
            if kind == "script":
                script = source.get("script") or source.get("name")
                upload_id = None
            elif kind == "upload":
                upload_id = source.get("upload_id")
                if not upload_id:
                    raise ApiError("source.kind=upload 时必须给 upload_id", "unknown_upload")
            else:
                raise ApiError("source.kind 只能是 script 或 upload", "bad_source")
        job = self.app.submit_job(
            script,
            argv,
            device=str(device),
            upload_id=str(upload_id) if upload_id else None,
            timeout_s=body.get("timeout_s"),
            account=body.get("account"),
            accelerator=body.get("accelerator"),
        )
        self.app.audit(
            "job_submit",
            job=job["id"],
            device=job["device"],
            source=job["source"],
            ip=self.client_ip(),
        )
        return self._json(200, job)

    def _route_job_artifact(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        name, data = self.app.artifact_file(m.group(1))
        return self._bytes(
            200,
            data,
            {
                "Content-Type": "application/octet-stream",
                "Content-Disposition": f'attachment; filename="{name}"',
            },
        )

    def _route_job_log(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        name, data = self.app.job_log_file(m.group(1))
        return self._bytes(
            200,
            data,
            {
                "Content-Type": "text/plain; charset=utf-8",
                "Content-Disposition": f'attachment; filename="{name}"',
            },
        )

    def _route_job_cancel(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        out = self.app.cancel_job(m.group(1))
        self.app.audit("job_cancel", job=m.group(1), result=out["status"], ip=self.client_ip())
        return self._json(200, out)

    def _route_job_get(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.job_detail(m.group(1)))

    def _route_gpu_accounts(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.gpu_accounts())

    def _route_gpu_run(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        argv = body.get("argv") or []
        if not isinstance(argv, list) or not all(isinstance(a, str) for a in argv):
            raise ApiError("argv 必须是字符串数组", "invalid_argv")
        code = body.get("code")
        upload_id = body.get("upload_id")
        script = body.get("script")
        source = body.get("source")
        if source is not None:
            if not isinstance(source, dict):
                raise ApiError("source 必须是对象", "bad_source")
            kind = source.get("kind")
            if kind == "script":
                script = source.get("script") or source.get("name")
                upload_id = None
            elif kind == "upload":
                upload_id = source.get("upload_id")
                if not upload_id:
                    raise ApiError("source.kind=upload 时必须给 upload_id", "unknown_upload")
            else:
                raise ApiError("source.kind 只能是 script 或 upload", "bad_source")
        if code is not None and (upload_id or script):
            raise ApiError("code 与 upload_id/script 只能二选一", "bad_source")
        result = self.app.run_gpu_now(
            account=body.get("account"),
            accelerator=body.get("accelerator") or "T4",
            code=code,
            upload_id=str(upload_id) if upload_id else None,
            script=script,
            argv=argv,
            timeout_s=body.get("timeout_s"),
        )
        self.app.audit(
            "gpu_run",
            job=result["job_id"],
            account=result["account"],
            accelerator=result["accelerator"],
            rc=result["rc"],
            ip=self.client_ip(),
        )
        return self._json(200, result)

    def _route_account_toggle(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        enabled = bool(self._body().get("enabled", True))
        ok = self.app.toggle_account(m.group(1), enabled)
        self.app.audit("account_toggle", slug=m.group(1), enabled=enabled, ip=self.client_ip())
        if not ok:
            return self._json_error(404, "unknown_account", f"没有这个账号：{m.group(1)}")
        return self._json(200, {"ok": True})

    def _route_account_test(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.test_account(m.group(1)))

    def _route_account_reset(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        ok = self.app.reset_account(m.group(1))
        if not ok:
            return self._json_error(404, "unknown_account", f"没有这个账号：{m.group(1)}")
        return self._json(200, {"ok": True})

    def _route_account_delete(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        ok = self.app.remove_account(m.group(1))
        self.app.audit("account_delete", slug=m.group(1), ip=self.client_ip())
        if not ok:
            return self._json_error(404, "unknown_account", f"没有这个账号：{m.group(1)}")
        return self._json(200, {"ok": True})

    def _route_drive_status(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.drive_status())

    def _route_drive_oauth_start(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.drive_oauth_start(
            str(body.get("client_id") or ""),
            str(body.get("client_secret") or ""),
            str(body.get("account") or ""),
            str(body.get("slug") or ""),
        )
        self.app.audit("drive_oauth_start", ip=self.client_ip())
        return self._json(200, out)

    def _route_drive_oauth_finish(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.drive_oauth_finish(
            str(body.get("redirect_url") or ""),
            str(body.get("account") or ""),
            str(body.get("slug") or ""),
        )
        self.app.audit(
            "drive_oauth_finish",
            account=out.get("account", ""),
            slug=out.get("slug"),
            ip=self.client_ip(),
        )
        return self._json(200, out)

    def _route_drive_account_delete(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.drive_account_delete(str(body.get("slug") or ""))
        self.app.audit("drive_account_delete", slug=out.get("slug"), ip=self.client_ip())
        return self._json(200, out)

    def _route_drive_account_primary(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.drive_set_primary(str(body.get("slug") or ""))
        self.app.audit("drive_set_primary", slug=out.get("primary"), ip=self.client_ip())
        return self._json(200, out)

    def _route_onedrive_status(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        return self._json(200, self.app.onedrive_status())

    def _route_onedrive_oauth_start(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.onedrive_oauth_start(
            str(body.get("client_id") or ""), str(body.get("slug") or "")
        )
        self.app.audit("onedrive_oauth_start", ip=self.client_ip())
        return self._json(200, out)

    def _route_onedrive_oauth_finish(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.onedrive_oauth_finish(
            str(body.get("token_json") or ""),
            str(body.get("redirect_url") or ""),
            str(body.get("account") or ""),
            str(body.get("slug") or ""),
            str(body.get("drive_type") or "personal"),
        )
        self.app.audit(
            "onedrive_oauth_finish", slug=out.get("slug"), account=out.get("account"), ip=self.client_ip()
        )
        return self._json(200, out)

    def _route_onedrive_test(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        slug = str(body.get("slug") or "")
        out = self.app.onedrive_test(slug)
        self.app.audit("onedrive_test", slug=slug or None, ok=out.get("ok"), ip=self.client_ip())
        return self._json(200, out)

    def _route_onedrive_account_delete(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.onedrive_delete(str(body.get("slug") or ""))
        self.app.audit("onedrive_account_delete", slug=out.get("slug"), ip=self.client_ip())
        return self._json(200, out)

    def _route_backup_target(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.set_backup_target(str(body.get("provider") or ""))
        self.app.audit("backup_target", provider=out["target"]["provider"], ip=self.client_ip())
        return self._json(200, out)

    def _route_backup_run_once(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.backup_run_once(bool(body.get("dry_run")))
        self.app.audit(
            "backup_run_once",
            provider=out.get("target", {}).get("provider"),
            status=out.get("status"),
            ip=self.client_ip(),
        )
        return self._json(200, out)

    def _route_drive_test(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        slug = str(body.get("slug") or "")
        remote = "gdrive:"
        if slug:
            slugs = vault_backup.drive_account_slugs(self.app.vault)
            primary = vault_backup.resolve_primary_slug(self.app.vault, slugs)
            if slug in slugs and slug != primary:
                remote = f"{vault_backup.DRIVE_SECTION}-{slug}:"
        out = self.app.drive_test(remote=remote, slug=slug)
        out["slug"] = slug
        out["remote"] = remote
        self.app.audit("drive_test", slug=slug or None, ok=out.get("ok"), ip=self.client_ip())
        return self._json(200, out)

    def _route_drive_crypt_rotate(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        out = self.app.drive_crypt_rotate()
        self.app.audit("drive_crypt_rotate", ip=self.client_ip())
        return self._json(200, out)

    def _route_drive_revoke(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        out = self.app.drive_revoke(str(body.get("slug") or ""))
        self.app.audit(
            "drive_revoke",
            slug=out.get("slug"),
            deleted=out.get("deleted"),
            ip=self.client_ip(),
        )
        return self._json(200, out)

    def _route_drive_sync(
        self, query: dict[str, list[str]], m: re.Match[str], session: str | None
    ) -> None:
        body = self._body()
        trigger = "t2" if str(body.get("trigger") or "").lower() == "t2" else "t5"
        dry_run = bool(body.get("dry_run"))
        out = self.app.drive_sync_now(trigger=trigger, dry_run=dry_run)
        self.app.audit(
            "drive_sync",
            trigger=trigger,
            dry_run=dry_run,
            status=out.get("status"),
            snapshot=out.get("latest_snapshot"),
            alert=out.get("alert"),
            ip=self.client_ip(),
        )
        return self._json(200, out)

    def _cookie_attrs(self) -> str:
        secure = "; Secure" if self.is_secure() else ""
        return f"Path=/; HttpOnly; SameSite=Lax; Max-Age={SESSION_TTL_S}{secure}"

    def _renew_cookie(self, session: str | None) -> str | None:
        """只在需要时下发新 Cookie，避免每个请求都 Set-Cookie。"""
        if not session:
            return None
        issued = int(session.split(".")[0])
        if time.time() - issued < SESSION_IDLE_S / 3:
            return None
        return f"{SESSION_COOKIE}={self.app.auth.renew(session)}; {self._cookie_attrs()}"

    def _login(self) -> None:
        ip = self.client_ip()
        if not self.app.login_allowed(ip):
            self.app.audit("login_locked", ip=ip)
            return self._json_error(429, "login_locked", "失败次数过多，稍后再试")
        try:
            password = str(self._body().get("password", ""))
        except BodyTooLarge as exc:
            self.app.audit("body_too_large", path="/api/login", ip=self.client_ip())
            return self._json_error(413, "body_too_large", str(exc))
        except ValueError as exc:
            return self._json_error(400, "bad_request", str(exc))
        if not self.app.auth.has_password():
            return self._json_error(
                409, "password_not_set", "还没有设置口令，先在服务器上跑 --set-password"
            )
        if not self.app.auth.verify_password(password):
            self.app.note_login(ip, False)
            self.app.audit("login_fail", ip=ip)
            return self._json_error(401, "bad_password", "口令不对")
        self.app.note_login(ip, True)
        self.app.audit("login_ok", ip=ip)
        cookie = f"{SESSION_COOKIE}={self.app.auth.issue()}; {self._cookie_attrs()}"
        return self._json(200, {"ok": True}, {"Set-Cookie": cookie})

    def _change_password(self) -> None:
        """登录后改口令：先验旧口令，再写新哈希。

        `Auth.set_password()` 会轮换会话签名密钥，所以成功后**所有**旧 Cookie
        （包括当前这条）都会失效。这里给当前会话补发一条新 Cookie，避免管理员
        改完口令立刻被踢回登录页；其他设备/标签页则按预期下线。
        """
        body = self._body()
        current = body.get("current_password")
        new = body.get("new_password")
        if not isinstance(current, str) or not isinstance(new, str):
            raise ApiError("current_password / new_password 必须是字符串", "bad_request")
        if not self.app.auth.has_password():
            return self._json_error(
                409, "password_not_set", "还没有设置口令，先在服务器上跑 --set-password"
            )
        # 故意不用 401：前端把 401 当作会话失效会弹回登录框，而这里只是旧口令填错。
        if not self.app.auth.verify_password(current):
            self.app.audit("password_change_fail", ip=self.client_ip())
            return self._json_error(403, "wrong_password", "当前口令不对")
        if len(new) < MIN_PASSWORD_LEN:
            raise ApiError(f"新口令至少 {MIN_PASSWORD_LEN} 位", "password_too_short")
        if len(new) > MAX_PASSWORD_LEN:
            raise ApiError(f"新口令最多 {MAX_PASSWORD_LEN} 位", "password_too_long")
        if new == current:
            raise ApiError("新口令不能与当前口令相同", "password_unchanged")
        self.app.auth.set_password(new)
        self.app.audit("password_change", ip=self.client_ip())
        cookie = f"{SESSION_COOKIE}={self.app.auth.issue()}; {self._cookie_attrs()}"
        return self._json(200, {"ok": True}, {"Set-Cookie": cookie})


def make_server(
    host: str, port: int, app: App, *, trust_proxy: bool = False, force_secure_cookie: bool = False
) -> ThreadingHTTPServer:
    handler = type(
        "BoundHandler",
        (Handler,),
        {"app": app, "trust_proxy": trust_proxy, "force_secure_cookie": force_secure_cookie},
    )
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd


def check_optional_deps() -> dict[str, str]:
    """启动自检：OAuth 登录链、rclone 与 Go 工具链是否可用。返回 {依赖名: 版本或缺失原因}。

    OAuth 只在发起/完成授权时才用，缺失不阻止后台启动（口令登录仍可用），
    但 oauth_start/oauth_finish 会在调用时报出带安装指引的 RuntimeError。
    rclone 只在 vault 备份时用，最低 1.60。Go 只在租约里跑 bridge 的
    go test 时用（EXECUTOR-GO-TOOLCHAIN-0118）：doctor 报版本或 missing，
    缺失只降级告警、不阻止后台启动（bootstrap 的 __BRIDGE_GO__ 证据行
    是租约侧口径，这里是管理面镜像的同一探测）。
    """
    import importlib.metadata
    import importlib.util
    import shutil
    import subprocess

    # 注意：只探测、不 import。OAuth 模块是懒加载的（只在发起/完成授权时
    # 才 import）；这里 import 的话会把它留在 sys.modules 里，破坏
    # test_cpu_job_never_touches_accounts_or_tokens 的“CPU 任务不碰账号
    # 模块”断言，也违背懒加载的本意。
    out: dict[str, str] = {}
    for import_name, dist_name in (
        ("google_auth_oauthlib", "google-auth-oauthlib"),
        ("mcp_server_colab_exec", "mcp-server-colab-exec"),
    ):
        if importlib.util.find_spec(import_name) is None:
            out[import_name] = "missing (not installed)"
        else:
            try:
                out[import_name] = "v" + importlib.metadata.version(dist_name)
            except importlib.metadata.PackageNotFoundError:
                out[import_name] = "installed"
    try:
        r = subprocess.run(["rclone", "version"], capture_output=True, text=True, timeout=10)
        first = (r.stdout or "").splitlines()[0] if r.returncode == 0 else ""
        out["rclone"] = first or f"missing (rc={r.returncode})"
    except (OSError, subprocess.SubprocessError) as exc:
        out["rclone"] = f"missing ({exc})"
    go_bin = shutil.which("go")
    if go_bin is None:
        out["go"] = "missing (not on PATH)"
    else:
        try:
            r = subprocess.run([go_bin, "version"], capture_output=True, text=True, timeout=10)
            first = (r.stdout or "").splitlines()[0] if r.returncode == 0 else ""
            out["go"] = first or f"missing (rc={r.returncode})"
        except (OSError, subprocess.SubprocessError) as exc:
            out["go"] = f"missing ({exc})"
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="colab-lab 管理员后台")
    ap.add_argument("--host", default="127.0.0.1", help="默认只监听本机")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--min-interval", type=float, default=sch.DEFAULT_MIN_INTERVAL_S)
    ap.add_argument("--job-timeout", type=int, default=900)
    ap.add_argument("--accelerator", default="T4")
    ap.add_argument(
        "--lease-accelerator",
        default=lease.DEFAULT_ACCELERATOR,
        help="执行端租约的 accelerator；默认空字符串 = CPU runtime",
    )
    ap.add_argument(
        "--lease-relay-url",
        default=lease.DEFAULT_RELAY_URL,
        help=f"执行端注册的 relay URL（默认 {lease.DEFAULT_RELAY_URL}）",
    )
    ap.add_argument(
        "--lease-ttl",
        type=float,
        default=DEFAULT_LEASE_TTL_S,
        help=f"执行端租约 TTL 秒（默认 {DEFAULT_LEASE_TTL_S:g}；0 = 不自动过期）",
    )
    ap.add_argument(
        "--lease-session-mem-mb",
        type=int,
        default=config.lease_session_mem_mb(),
        help="执行端动态会话容量：单会话预估 MB（0=固定 max_sessions；"
        "env COLAB_LEASE_SESSION_MEM_MB，默认 300）",
    )
    ap.add_argument(
        "--lease-suspend-ttl",
        default=config.lease_suspend_ttl(),
        help="执行端断线会话冻结保活时长（Go duration，如 2h；"
        "env COLAB_LEASE_SUSPEND_TTL，默认 2h）",
    )
    ap.add_argument(
        "--lease-state-file",
        default=str(Path.home() / ".config" / "bridge" / "colab-lease.json"),
        help="发布给 bridge 调度器的公开租约文件（不含 token；空 = 不发布）",
    )
    ap.add_argument(
        "--ensure-lease",
        action="append",
        default=[],
        metavar="ACCOUNT",
        help="opt-in：定期确保该账号有 active/starting 执行端租约（可重复）",
    )
    ap.add_argument(
        "--ensure-interval",
        type=float,
        default=300.0,
        help="--ensure-lease 的轮询间隔秒（默认 300）",
    )
    ap.add_argument(
        "--bridge-bin",
        default=None,
        help="bridge 二进制路径；启用 /dl/bridge/<sha256> 与租约 bootstrap",
    )
    ap.add_argument(
        "--bridge-url",
        default="",
        help="Colab 侧下载 bridge 的完整 URL（默认由 --bridge-public-url 推导）",
    )
    ap.add_argument(
        "--bridge-public-url",
        default="",
        help="后台公网根地址（如 https://colab.stickland.top），用于推导下载 URL",
    )
    ap.add_argument(
        "--relay-token-file",
        default=str(Path.home() / ".config" / "bridge" / "colab.token"),
        help="执行端 relay 的共享密钥文件（与 relay 的 RELAY_TOKEN 一致，0600）",
    )
    ap.add_argument(
        "--cpu-workers",
        type=int,
        default=DEFAULT_CPU_WORKERS,
        help="本地 CPU 并发 worker 数（1..8，默认 1；小机器别开多）",
    )
    ap.add_argument(
        "--cpu-timeout",
        type=int,
        default=DEFAULT_CPU_TIMEOUT,
        help="CPU 任务超时秒数（到点 SIGTERM/SIGKILL 进程组）",
    )
    ap.add_argument(
        "--max-upload-bytes",
        type=int,
        default=MAX_UPLOAD_BYTES,
        help=f"单个上传代码上限（默认 {MAX_UPLOAD_BYTES}，硬上限 {MAX_UPLOAD_BYTES_HARD}）",
    )
    ap.add_argument(
        "--upload-budget-bytes",
        type=int,
        default=DEFAULT_UPLOAD_BUDGET_BYTES,
        help="上传总预算字节数（默认 32 MiB，超出剪最旧）",
    )
    ap.add_argument(
        "--upload-ttl-days",
        type=float,
        default=DEFAULT_UPLOAD_TTL_DAYS,
        help="上传保留天数（默认 30 天）",
    )
    ap.add_argument(
        "--allow-upload",
        dest="allow_upload",
        action="store_true",
        default=True,
        help="允许管理员上传代码（默认开启）",
    )
    ap.add_argument(
        "--no-upload",
        dest="allow_upload",
        action="store_false",
        help="总开关：关闭代码上传与上传任务",
    )
    ap.add_argument(
        "--cpu-mem-bytes",
        type=int,
        default=DEFAULT_CPU_MEM_BYTES,
        help="CPU 子进程 RLIMIT_AS（默认 1 GiB；不要超过宿主可用内存）",
    )
    ap.add_argument(
        "--cpu-fsize-bytes",
        type=int,
        default=DEFAULT_CPU_FSIZE_BYTES,
        help="CPU 子进程 RLIMIT_FSIZE（默认 256 MiB）",
    )
    ap.add_argument(
        "--cpu-work-root", default=None, help="CPU 临时工作目录根（默认 <config>/work）"
    )
    ap.add_argument(
        "--keep-workdir", action="store_true", help="调试用：任务结束后保留 CPU 工作目录"
    )
    ap.add_argument(
        "--trust-proxy",
        action="store_true",
        help="信任 CF-Connecting-IP / X-Forwarded-For（挂在 Cloudflare 后面时开）",
    )
    ap.add_argument(
        "--secure-cookie",
        action="store_true",
        help="强制 Secure Cookie（HTTPS 上或代理没传 X-Forwarded-Proto 时用）",
    )
    ap.add_argument(
        "--log-dir",
        default=config.log_dir(),
        help=f"结构化日志目录（默认 {logging_setup.default_log_dir()}）",
    )
    ap.add_argument(
        "--log-level",
        default=config.log_level_name() or logging_setup.DEFAULT_LEVEL,
        help="日志级别 DEBUG/INFO/WARNING/ERROR（默认 INFO）",
    )
    ap.add_argument(
        "--log-no-console",
        action="store_true",
        help="不往 stderr 打日志（后台/守护进程用，文件日志不受影响）",
    )
    ap.add_argument(
        "--log-max-bytes",
        type=int,
        default=None,
        help=f"单个日志文件上限（默认 {logging_setup.DEFAULT_MAX_BYTES}）",
    )
    ap.add_argument(
        "--log-backups",
        type=int,
        default=None,
        help=f"轮转保留份数（默认 {logging_setup.DEFAULT_BACKUPS}）",
    )
    ap.add_argument("--set-password", action="store_true", help="设置/重置管理员口令")
    ap.add_argument(
        "--drive-data-dir",
        default=config.data_dir(),
        help="Drive Phase 2 业务数据快照源目录（默认 COLAB_LAB_DATA_DIR；空则不同步）",
    )
    ap.add_argument(
        "--drive-data-remote",
        default=config.data_remote(),
        help="Drive 业务数据快照远端根（默认 gdrive:colab-lab-data）",
    )
    ap.add_argument(
        "--drive-sync-state",
        default=None,
        help="drive-sync 状态文件（默认 ~/.local/state/colab-lab/drive-sync.json）",
    )
    ap.add_argument(
        "--import-legacy",
        metavar="SLUG",
        default=None,
        help="把单账号时代的 colab/oauth 条目导入为具名账号",
    )
    ap.add_argument("--import-email", default="", help="配合 --import-legacy 记录邮箱备注")
    ap.add_argument(
        "--password",
        default=config.admin_password(),
        help="配合 --set-password 非交互使用（也可用 ADMIN_PASS 环境变量）",
    )
    args = ap.parse_args(argv)

    # 首次运行自动建库，省掉"先 init 再启动"的一步
    vault = cred.Vault()
    if not vault.path.exists():
        cred.Vault.init(vault.path, vault.key_path)
        print(f"已创建凭证库：{vault.path}")
    if args.set_password:
        pw = args.password
        if not pw:
            import getpass

            pw = getpass.getpass(f"新口令（≥{MIN_PASSWORD_LEN} 位）：")
            if pw != getpass.getpass("再输一遍："):
                print("两次不一致")
                return 2
        Auth(vault).set_password(pw)
        print("口令已写入凭证库 admin/password")
        return 0

    if args.import_legacy:
        slug = args.import_legacy
        if not SLUG_RE.match(slug):
            print("slug 只能是小写字母/数字/-/_")
            return 2
        info = vault.get("colab/oauth")
        email = args.import_email or vault.meta("colab/oauth").get("account", "")
        vault.put(
            f"colab/account/{slug}",
            info,
            {"account": email or slug, "note": "imported from colab/oauth"},
        )
        sch.StateStore().upsert(sch.Account(slug=slug, email=email or slug))
        print(f"已导入为账号 {slug}（原条目 colab/oauth 保留，可自行删除）")
        return 0

    bridge_url = args.bridge_url or ""
    if not bridge_url and args.bridge_public_url and args.bridge_bin:
        try:
            sha = lease.sha256_file(args.bridge_bin)
        except OSError as exc:
            print(f"读取 --bridge-bin 失败：{exc}")
            return 2
        bridge_url = args.bridge_public_url.rstrip("/") + "/dl/bridge/" + sha

    relay_token = ""
    if args.relay_token_file:
        token_path = Path(args.relay_token_file).expanduser()
        if token_path.is_file():
            relay_token = token_path.read_text().strip()
            if relay_token and len(relay_token) < 24:
                print(f"警告：{token_path} 里的 relay token 短于 24 字符", file=sys.stderr)
                relay_token = ""
        else:
            print(f"警告：relay token 文件不存在：{token_path}", file=sys.stderr)

    log_dir = Path(args.log_dir).expanduser() if args.log_dir else logging_setup.default_log_dir()
    try:
        logging_setup.configure(
            "admin",
            log_dir=log_dir,
            level=args.log_level,
            console=False if args.log_no_console else None,
            max_bytes=args.log_max_bytes,
            backups=args.log_backups,
        )
    except (OSError, ValueError) as exc:
        print(f"日志配置失败：{exc}", file=sys.stderr)
        return 2

    app = App(
        vault=vault,
        min_interval_s=args.min_interval,
        job_timeout=args.job_timeout,
        accelerator=args.accelerator,
        cpu_workers=args.cpu_workers,
        cpu_timeout=args.cpu_timeout,
        max_upload_bytes=args.max_upload_bytes,
        upload_budget_bytes=args.upload_budget_bytes,
        upload_ttl_days=args.upload_ttl_days,
        allow_upload=args.allow_upload,
        cpu_mem_bytes=args.cpu_mem_bytes,
        cpu_fsize_bytes=args.cpu_fsize_bytes,
        cpu_work_root=args.cpu_work_root,
        keep_workdir=args.keep_workdir,
        lease_accelerator=args.lease_accelerator,
        lease_relay_url=args.lease_relay_url,
        lease_ttl_s=(args.lease_ttl if args.lease_ttl and args.lease_ttl > 0 else None),
        lease_session_mem_mb=args.lease_session_mem_mb,
        lease_suspend_ttl=args.lease_suspend_ttl,
        lease_state_file=args.lease_state_file,
        bridge_bin=args.bridge_bin,
        bridge_url=bridge_url,
        relay_token=relay_token,
        relay_token_file=args.relay_token_file,
        ensure_leases=args.ensure_lease,
        ensure_interval_s=args.ensure_interval,
        log_dir=log_dir,
        job_log_dir=log_dir / "jobs",
        rclone_runner=None,
        drive_data_dir=getattr(args, "drive_data_dir", None),
        drive_data_remote=getattr(args, "drive_data_remote", None),
        drive_sync_state_path=getattr(args, "drive_sync_state", None),
    )
    # provider-status canonical 目录（COLAB-PROVIDER-STATUS-0042）：colab.json
    # 与 kaggle.json/modelscope.json 写同一个状态目录（config.state_dir()，
    # 跟随 COLAB_LAB_STATE），LeaseManager 发布端同时双写 state_file 同级
    # legacy 目录兼容 bridge 优先扫描。此前 colab 只写 legacy 目录，控制面
    # canonical 目录恒无 colab.json、概览聚合不到 Colab。env
    # COLAB_LAB_PROVIDER_STATUS_DIR 仍最高优先（发布端与池 resolve 共用）。
    _lease_cfg = getattr(app.leases, "cfg", None)
    if _lease_cfg is not None:
        _lease_cfg.provider_status_dir = str(config.state_dir() / "provider-status")
    app.pools_paths.provider_status_dir = str(config.state_dir() / "provider-status")
    # 热轮转控制器：默认读 ~/.config/colab-lab/rotation.json；文件不
    # 存在时控制器以 enabled=false 启动（dry-run + 写状态），不动租约。
    # 控制器起不来（例如状态目录不可写）不阻塞 admin 启动。
    # 控制器的日志单独写 logs/rotation.jsonl（与 admin.jsonl 同目录、
    # 同轮转策略）：它的每个动作都要有 durable 记录，不能只靠 last_plan。
    try:
        logging_setup.configure(
            "rotation",
            log_dir=log_dir,
            level=args.log_level,
            console=False if args.log_no_console else None,
            max_bytes=args.log_max_bytes,
            backups=args.log_backups,
        )
    except (OSError, ValueError) as exc:
        print(f"轮转日志配置失败（控制器仍会运行，但只写状态文件）：{exc}", file=sys.stderr)
    try:
        import rotation_controller as rotation_controller_mod
        import rotation_rescue as rotation_rescue_mod

        # 真实会话数：读旧后端 relay 端口 /v1/health，让排空按“还有没有会话”
        # 判断，而不是代理连接数（含约 90s 的 idle keep-alive 残留）。提供方
        # 读不到时控制器退回 drain_timeout_s 时间口径，绝不让排空判断崩掉。
        session_count_provider = rotation_rescue_mod.make_session_count_provider()
        # Stop 前抢救：把旧 runtime 的工作区拉回控制面带时间戳目录；失败只记
        # 日志、绝不阻塞 Stop。bridge 二进制缺失时提供方内部跳过。
        # 额外扫描 /work、/tmp 下的隔离工作目录（lane 自建目录不在仓库/会话
        # CWD 清单里时，以前会随旧 runtime 整棵消失）；可用
        # COLAB_RESCUE_ISOLATION_ROOTS 覆盖，空串关闭。
        pre_stop_rescue = rotation_rescue_mod.make_pre_stop_rescue(
            bridge_bin=app.bridge_bin,
            token_file=app.relay_token_file,
            dest_root=config.state_dir() / rotation_rescue_mod.RESCUE_DIRNAME,
            isolation_roots=rotation_rescue_mod.isolation_roots_from_env(),
        )
        app.rotation_controller = rotation_controller_mod.RotationController(
            app.leases,
            session_count_provider=session_count_provider,
            pre_stop_rescue=pre_stop_rescue,
            # 每 tick 对可服务租约拨 /v1/health：不可达的不计入 serviceable
            # （L5R2：status=active 但端口从未监听的租约被算成可服务）。
            reachability_provider=rotation_controller_mod.make_reachability_provider(),
            # primary 迁移/验证时要把目标端口写进 relay 策略，否则对端永远
            # 不监听（L5R2：19006 从未监听却记了 done）。
            relay_policy_dir=(
                policy_dir if (policy_dir := rotation_controller_mod.default_relay_policy_dir()).is_dir()
                else None
            ),
            # 统一台账只读水位（keeper/dash 与 CLI 同一口径）；不参与调度。
            bridge_db_path=rotation_controller_mod.default_bridge_db_path(),
        )
        # bridge 维护策略（阻塞开时）经 relay 后端端口直达 serve 健康/执行面：
        # 端口映射实时读 RotationController.proxy_upstreams()（端口迁移后
        # 自动跟随），未命中返回 None → LeaseManager 显式降级 kernel cell。
        _rotation_controller_ref = app.rotation_controller

        def _serve_url_for(name: str, _rc=_rotation_controller_ref) -> str | None:
            try:
                hit = _rc.proxy_upstreams().get(name)
            except Exception:  # noqa: BLE001 — 解析失败按面不可用
                return None
            return f"http://{hit[0]}:{hit[1]}" if hit else None

        app.leases.serve_url_for = _serve_url_for
    except Exception as exc:  # noqa: BLE001
        print(f"警告：轮转控制器初始化失败：{exc}", file=sys.stderr)
    if not app.auth.has_password():
        print("还没有管理员口令：先跑 `python3 harness/admin_app.py --set-password`")
        return 2
    app.start_worker()
    httpd = make_server(
        args.host,
        args.port,
        app,
        trust_proxy=args.trust_proxy,
        force_secure_cookie=args.secure_cookie,
    )
    print(f"管理员后台: http://{args.host}:{args.port}   (Ctrl-C 退出)")
    print(
        f"CPU 池: {app.cpu_workers} worker · 超时 {app.cpu_timeout}s · 工作目录 {app.cpu_work_root}"
    )
    print(
        f"上传: {'开启' if app.allow_upload else '关闭'} · 单文件 {app.max_upload_bytes} 字节 · "
        f"预算 {app.upload_budget_bytes} 字节 · 保留 {app.upload_ttl_days:g} 天"
    )
    print(
        f"执行端租约: {app.lease_config.display_accelerator} · "
        f"bridge={app.bridge_bin or '未配置'} · "
        f"下载={'已配置' if app.bridge_url else '未配置'} · "
        f"relay_token={'已配置' if app.relay_token else '未配置'} · "
        f"TTL={app.lease_config.ttl_s}"
    )
    if args.bridge_bin and not app.bridge_sha256:
        print(f"警告：--bridge-bin 不可读：{args.bridge_bin}", file=sys.stderr)
    if args.bridge_bin and not app.bridge_url:
        print(
            "警告：没有 --bridge-url/--bridge-public-url，Colab 侧只能复用已缓存的 bridge",
            file=sys.stderr,
        )
    if not app.relay_token:
        print("警告：没有 relay token，创建执行端租约会被拒绝", file=sys.stderr)
    LOG.info(
        "admin started",
        extra=logging_setup.make_extra(
            event="startup",
            host=args.host,
            port=args.port,
            cpu_workers=app.cpu_workers,
            accelerator=app.accelerator,
            upload_enabled=app.allow_upload,
            lease_accelerator=app.lease_config.display_accelerator,
            log_dir=str(log_dir),
            log_level=args.log_level,
            trust_proxy=args.trust_proxy,
            secure_cookie=args.secure_cookie,
        ),
    )
    deps = check_optional_deps()
    for dep_name, dep_status in deps.items():
        print(f"依赖自检: {dep_name}: {dep_status}")
    if "missing" in deps.get("google_auth_oauthlib", ""):
        print(
            "警告：OAuth 登录不可用（缺 google_auth_oauthlib）：pip install -r requirements.txt",
            file=sys.stderr,
        )
    if "missing" in deps.get("rclone", ""):
        print("警告：rclone 不可用，vault 备份会失败（最低 1.60）", file=sys.stderr)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n退出")
    finally:
        LOG.info("admin stopped", extra=logging_setup.make_extra(event="shutdown"))
        app.stop_worker()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
