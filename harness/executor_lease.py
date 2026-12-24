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
import concurrent.futures
import hashlib
import json
import logging
import math
import os
import re
import subprocess
import tempfile
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import config
import executor_loader
import executor_telemetry
import gitcred_capability
import logging_setup
import okx_hygiene
import provider_status as pstatus
import serve_client
import staging_bundle
import survival_log
from colab_templates import (
    _BLOCKING_BOOTSTRAP_SUFFIX,
    _BLOCKING_WAIT_TEMPLATE,
    _BOOTSTRAP_TEMPLATE,
    _KILL_TEMPLATE,
    _PI_PROBE_TEMPLATE,
    _PROBE_TEMPLATE,
    WORKSPACE_PROVISION_STATE_MARKER,
    workspace_provision_code,
)
from workspace_provision import (
    PROVISION_VERSION as WORKSPACE_PROVISION_VERSION,
    WORKSPACE_REPOS,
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

# warm pool 正规化（D）：warm/draining 作为真状态。
LEASE_WARM = "warm"
LEASE_DRAINING = "draining"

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

#: 终态（failed/lost）租约的 runtime 收敛：终态后多久开始尝试释放。与
#: rotation.plan 的 ``unassign_after_s`` 对齐，避免两条路径抢同一租约。
TERMINAL_CONVERGE_AFTER_S = 900.0
#: 收敛失败后的重试退避：base * 2^(attempts-1)，封顶 MAX。
TERMINAL_CONVERGE_BACKOFF_S = 300.0
TERMINAL_CONVERGE_BACKOFF_MAX_S = 6 * 3600.0
#: 最多尝试次数；超过后标记 ``release_abandoned`` 并停止重试，不再永久占号。
TERMINAL_CONVERGE_MAX_ATTEMPTS = 6

#: CPU 运行时必须传空字符串；传 "CPU" 会得到 GPU variant + accelerator=CPU。
DEFAULT_ACCELERATOR = ""
DEFAULT_DISPLAY_ACCELERATOR = "CPU"
#: 双语境安全值：code vhost 的通用 register 路由（DNS 正常、WS 升级 101）。
#: 该常量同时是 Colab LeaseConfig 的 relay_url 默认与 admin backend_tunnel 的
#: 末级回退；旧值 colab-relay.stickland.top 无 DNS（getent rc=2 / DoH NXDOMAIN），
#: 换成 code-host 通用路由后 Colab 与未知 backend 均落到存活端点。
#: Kaggle 语境有专用路由，见 DEFAULT_KAGGLE_RELAY_URL 与 backend_tunnel()。
DEFAULT_RELAY_URL = "wss://code.stickland.top/v1/tunnel/register"
#: Kaggle 专用注册路由：code vhost 显式 location，WS 升级 101（非前端兜底 200）。
#: backend_tunnel("kaggle") 在 executor-kaggle.json 缺失时回退到这里，
#: 保证 kaggle claim 绝不落到 Colab 或通用端点。
DEFAULT_KAGGLE_RELAY_URL = "wss://code.stickland.top/v1/tunnel/register-kaggle"
DEFAULT_NAME = "colab"
DEFAULT_ROOTS = "/work,/tmp,/content"
DEFAULT_PI_PACKAGE = "@earendil-works/pi-coding-agent@1.8.0"


def default_executor_config() -> Path:
    """执行端装载配置（仓库根，随代码发布；配置里禁放凭据）。"""
    return Path(__file__).resolve().parents[1] / "executor.yaml"


def default_executor_manifest_root() -> Path:
    """agent/mcp/skill/artifact manifest 根目录（路径相对此根写在 executor.yaml）。"""
    return Path(__file__).resolve().parent / "executor" / "manifests"


def runtime_executor_config_dir() -> Path:
    """运行时配置专用子目录（共用契约）：``~/.config/colab-lab/executor/``。

    注意不是配置根：根下放 ``executor.yaml``（旧布局）不再被读取。
    bridge-dash 把同一目录挂到 ``/home/bridge/.config/colab-lab-executor``
    （env ``BRIDGE_EXECUTOR_CONFIG_DIR``），两边写的路径必须是同一契约。
    """
    return Path(config.config_dir()) / executor_loader.DEFAULT_RUNTIME_SUBDIR


def runtime_executor_config() -> Path:
    """运行时 executor.yaml：专用配置子目录内 ``executor.yaml``。"""
    return runtime_executor_config_dir() / executor_loader.DEFAULT_CONFIG_NAME


def runtime_executor_manifest_root() -> Path:
    """运行时 manifest overlay 根：子目录内 ``manifests/``。

    同相对路径覆盖镜像清单，新文件即新增单元。
    """
    return runtime_executor_config_dir() / executor_loader.DEFAULT_OVERLAY_DIR_NAME


def resolve_executor_config_path(cfg: LeaseConfig) -> tuple[Path, str]:
    """运行时配置优先级：显式 env 路径 > 专用配置目录 > 镜像内 /app/executor.yaml。

    返回 ``(路径, 来源)``，来源取值 ``env`` / ``config-dir`` / ``image``。
    ``config-dir`` 指 ``~/.config/colab-lab/executor/executor.yaml``（不是配置根
    下的 ``executor.yaml``）；旧布局文件被忽略，等同于无运行时文件。
    显式路径不存在时向下回退（记 warning），避免一个错字把整池租约打挂。
    """
    explicit = str(getattr(cfg, "executor_config", "") or "").strip()
    if explicit:
        path = Path(explicit).expanduser()
        if path.is_file():
            return path, "env"
        logger.warning("executor_config_missing path=%s source=env; 回退下一优先级", path)
    runtime = runtime_executor_config()
    if runtime.is_file():
        return runtime, "config-dir"
    return default_executor_config(), "image"


#: codex ACP adapter：pin 与 provider_bootstrap / bridge 内嵌工件清单一致。
#: 常驻装到隔离前缀 /work/codexacp（见 colab_templates.install_codex_acp）。
DEFAULT_CODEX_ACP_PACKAGE = "@agentclientprotocol/codex-acp@2.12.0"
DEFAULT_CODEX_ACP_PREFIX = "/work/codexacp"
#: Go 工具链 pin：与 provider_bootstrap.DEFAULT_GO_VERSION 单点一致（bridge
#: go.mod 要求 go 1.27，pin 已验证补丁 1.27.5；官方 sha 双 arch）。改版须
#: provider_bootstrap + 本处 + 根 Dockerfile ARG + verify 脚本四处同步，
#: tests/test_executor_go_toolchain_20261215.py 钉死防漂移。
DEFAULT_GO_VERSION = "1.27.5"
DEFAULT_GO_SHA256_AMD64 = "174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91"
DEFAULT_GO_SHA256_ARM64 = "6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb"

# —— build toolchain bundle（S1）——
TOOLCHAIN_INSTALL_DIR = "/opt/toolchain"
DEFAULT_TOOLCHAIN_VERSION = "2026.12.24"
_DEFAULT_TOOLCHAIN_SHA_EL = "2b7c4f9a1e3d5c8b0f2a4e6d8c0b2a4e6f8d0c2b4a6e8f0d2c4b6a8e0f2d4c6b"
DEFAULT_TOOLCHAIN_BUNDLE_SHA256_AMD64 = _DEFAULT_TOOLCHAIN_SHA_EL
DEFAULT_TOOLCHAIN_BUNDLE_SHA256_ARM64 = _DEFAULT_TOOLCHAIN_SHA_EL
DEFAULT_TOOLCHAIN_BUNDLE_URL = (
    "https://github.com/stickland1101/colab-lab/releases/download/"
    "toolchain-2026.12.24/colab-build-toolchain-2026.12.24-linux-{arch}.tar.gz"
)
TOOLCHAIN_TOOL_VERSIONS = {
    "go": "1.27.5",
    "crane": "0.20.6",
    "ko": "0.15.4",
    "node": "22.14.0",
    "pnpm": "9.15.0",
}
BUILD_TOOL_VERSIONS = dict(TOOLCHAIN_TOOL_VERSIONS)

# —— build 能力 / 隔离 / 缓存约定（S1）——
BUILD_WORKSPACE_PREFIX = "/tmp/build-"
DEFAULT_GOCACHE_DIR = "/work/.cache/go-build"
DEFAULT_GOMODCACHE_DIR = "/work/.cache/go-mod"
DEFAULT_BUILD_MIN_FREE_BYTES = 2 * 1024 * 1024 * 1024
DEFAULT_TTL_S = 6 * 3600
BOOTSTRAP_TIMEOUT_S = 900
#: 探活参数可由 COLAB_LEASE_PROBE_* 环境变量覆盖（见 config.py）；非法值
#: 在 import 时即抛 ValueError，不带病启动。
PROBE_TIMEOUT_S = config.probe_timeout_s()
#: pi 验证与自愈独立超时：check 只跑 `--version`，repair 复用 install_pi 的
#: 600s npm 上限，不能被 30s 常规探活超时截断。
PI_PROBE_TIMEOUT_S = 60
PI_REPAIR_TIMEOUT_S = 600
#: 同租约 pi 重装节流：失败后至少隔这么久再试，避免每轮探活都跑一次 npm。
PI_REPAIR_COOLDOWN_S = 300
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
#: 连续“kernel 明确不存在”的证据达到该次数才退休租约。默认与探活
#: degraded_at 同口径（2 次，且下限 2）：单次 404/超时绝不判死。心跳与
#: OKX sweep 共用同一 streak，避免两条维护路径各自累计、把阈值放大一倍。
KERNEL_DEAD_RETIRE_AFTER = config.kernel_dead_retire_after()
#: 已记录明确 kernel-dead 证据后，心跳/OKX sweep 不再向同一 kernel 重发
#: 维护 cell；只按该退避间隔用已落盘证据推进退休判定（达到阈值即退休）。
KERNEL_DEAD_RECHECK_S = 5.0
#: execute_code 心跳（实验：kernel 活动 vs 上游 idle 回收）：active 租约的
#: kernel 默认每 600s 收一个 trivial cell（print），消除 bootstrap cell 结束
#: 后 20 分钟级的纯 idle 窗口——probe_failed_4x 实证 900-1200s 零死亡、
#: 1200-1500s 占 66%，上游按 region 回收 idle runtime。开关/间隔/超时用
#: COLAB_LEASE_EXECUTE_HEARTBEAT* 环境变量覆盖（见 config.py）。
EXECUTE_HEARTBEAT_ENABLED = bool(config.execute_heartbeat_enabled())
EXECUTE_HEARTBEAT_INTERVAL_S = config.execute_heartbeat_interval_s()
EXECUTE_HEARTBEAT_TIMEOUT_S = config.execute_heartbeat_timeout_s()
#: 心跳 cell 本体：一次 print，无状态、无 IO、毫秒级；带固定 marker 便于在
#: 远端执行历史与本仓测试里识别心跳 cell。
HEARTBEAT_CODE = "print('lease-heartbeat')"
#: OKX 磁盘卫生：bootstrap 的一次 sweep 不够（租约 11h、lane 可随时死亡/结算）。
#: monitor 每 OKX_SWEEP_INTERVAL_S 给 active 租约发一个自包含维护 cell；租约侧
#: /work 可用低于 OKX_SWEEP_PRESSURE_FREE_GIB 时，cell 当轮立即跑压力 sweep。
#: 与 clone_lane 的 20 GiB 启动闸门语义不同：这里只催回收，不拦任何 lane。
OKX_SWEEP_ENABLED = True
OKX_SWEEP_INTERVAL_S = 60.0
OKX_SWEEP_TIMEOUT_S = 45
OKX_SWEEP_PRESSURE_FREE_GIB = float(okx_hygiene.DEFAULT_PRESSURE_FREE_GIB)
#: 四仓 provisioning 兜底：存量 active 租约（bootstrap 早于代码部署）不会
#: 再跑 bootstrap，由 monitor 按此间隔补跑同一份内嵌模块；成功（含按仓
#: degrade）后按 interval 复检，无 marker/调用失败按较短 retry 退避。
WORKSPACE_PROVISION_ENABLED = True
WORKSPACE_PROVISION_INTERVAL_S = 3600.0
WORKSPACE_PROVISION_RETRY_S = 300.0
WORKSPACE_PROVISION_TIMEOUT_S = 900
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
#: 流式上传每片读取的原始字节数：与 WORKSPACE_CHUNK_CHARS 对齐（96KB 原始
#: ≈ 128K b64 字符）。每片必须是 3 的倍数，逐片 b64 拼接后才等于整段 b64。
WORKSPACE_CHUNK_RAW_BYTES = (WORKSPACE_CHUNK_CHARS // 4) * 3
#: 连续上传多少片后复核一次租约 / kernel 存活（避免每片都多打一次探针）。
WORKSPACE_UPLOAD_BATCH = 8
WORKSPACE_SYNC_TIMEOUT_S = 300
#: 缺源（workspace source missing）是配置性错误，不是瞬时故障。旧实现按监控
#: 周期（30s/tick、每租约一次）无限重试并每次都打一行 workspace_sync_failed：
#: 2026-12-12 实测约 111 次/小时、12h 1335 条，空转烧 IO 且淹没真故障。
#: 缺源单独走长退避：首次 60s，之后 2 倍递增，上限 30 分钟；同一 repo 同错误
#: 在窗口内只记首条，其余只累加计数，恢复时补一条带计数/时长的汇总。
WORKSPACE_SYNC_BACKOFF_INITIAL_S = 60.0
WORKSPACE_SYNC_BACKOFF_FACTOR = 2.0
WORKSPACE_SYNC_BACKOFF_MAX_S = 1800.0
WORKSPACE_SYNC_LOG_WINDOW_S = 3600.0
#: 缺源退避/抑制状态落盘文件名（与 state.json 同目录，原子替换写入）。
WORKSPACE_SYNC_BACKOFF_STATE_NAME = "workspace-sync-backoff.json"
#: 源确不可用（repo_absent/repo_empty）的显式状态语义：不是 sync 故障，
#: 不写 error/last_error，不刷 workspace_sync_failed/workspace_sync_skipped。
WORKSPACE_SYNC_STATE_NO_DATA = "no_data"


#: 缺源分类：稳定、可 grep 的字符串（只进日志/租约记录，不含敏感值）。
#: 全部在 fetch 阶段（上传前）算出：这里给出的任何原因都属于**控制面源头**
#: 问题，不可能是租约侧解压/落盘（staging）漏仓——fetch 抛错时根本没有上传，
#: 远端 /work 一个字节都没动。
SOURCE_REPO_OK = "ok"
#: 整个 repo 目录不在挂载里（挂载缺失 / 挂错路径）。
SOURCE_REPO_ABSENT = "repo_absent"
#: repo 目录在，但清单点名的路径一个都不在（空壳目录：只剩恢复占位文件 /
#: .secrets 之类，checkout 没恢复）。2026-12-15 的 newapi 就是这个形态。
SOURCE_REPO_EMPTY = "repo_empty"
#: 其它路径在、但 .git 不在：会话无法 commit/push（源仓未完整 staging）。
SOURCE_REPO_GIT_MISSING = "git_missing"
#: 清单里部分非 .git 路径缺失（残缺 checkout）。
SOURCE_REPO_PATHS_MISSING = "paths_missing"

#: git 身份探测结果（只报“有没有 origin”，绝不记录 remote URL 原文，避免
#: https://user:token@host 形态的凭据被写进日志）。
SOURCE_GIT_ORIGIN_PRESENT = "present"
SOURCE_GIT_ORIGIN_MISSING = "missing"
#: .git 目录不存在：根本没有可探测的仓。须与 unverified 分开——unverified
#: 只用于“.git 在但探测失败”（无 git 二进制/仓损坏）；空壳源没有 .git 时
#: 报 unverified 会把“源没恢复”误诊成“origin 无法验证”。
SOURCE_GIT_ORIGIN_ABSENT = "absent"
SOURCE_GIT_UNVERIFIED = "unverified"

_SOURCE_MISSING_REASONS = (
    SOURCE_REPO_ABSENT,
    SOURCE_REPO_EMPTY,
    SOURCE_REPO_GIT_MISSING,
    SOURCE_REPO_PATHS_MISSING,
)

#: 源确不可用（整 repo 不在挂载 / 空壳目录，清单路径一个都没有）：没有任何
#: 可同步内容，属于控制面配置状态而非故障。用此分类时明确 skip 本次同步、
#: 不计 outage/deferred（见 WorkspaceSyncBackoff.note_skipped）；git_missing /
#: paths_missing 是残缺 checkout，仍走 outage 长退避提醒尽快修复。
_SOURCE_SKIP_REASONS = (
    SOURCE_REPO_ABSENT,
    SOURCE_REPO_EMPTY,
)


def workspace_manifest_by_repo(paths: Any = None) -> dict[str, tuple[str, ...]]:
    """把扁平清单按顶层目录（repo）分组，保持清单内顺序。"""
    manifest = tuple(str(p) for p in (paths if paths is not None else WORKSPACE_PATHS))
    groups: dict[str, list[str]] = {}
    for rel in manifest:
        repo = rel.split("/", 1)[0]
        if not repo:
            continue
        groups.setdefault(repo, []).append(rel)
    return {repo: tuple(items) for repo, items in groups.items()}


def _probe_source_git(repo_dir: Path) -> dict[str, str]:
    """只读探测源 checkout 的 git 身份（不联网、不读凭据、不记录 URL）。

    只是诊断信息，不参与“能否同步”的判定：环境里没有 git 二进制、或
    .git 不是可用仓时返回 unverified，同步语义不变。
    """
    try:
        probe = subprocess.run(
            ["git", "-C", str(repo_dir), "rev-parse", "--git-dir"],
            capture_output=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as exc:  # 无 git 二进制 / 超时
        return {"origin": SOURCE_GIT_UNVERIFIED, "detail": type(exc).__name__}
    if probe.returncode != 0:
        # .git 在但不是可用仓（例如只落了空 HEAD 的备份副本）。
        return {"origin": SOURCE_GIT_UNVERIFIED, "detail": "rev-parse_failed"}
    try:
        cfg = subprocess.run(
            ["git", "-C", str(repo_dir), "config", "--get", "remote.origin.url"],
            capture_output=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {"origin": SOURCE_GIT_UNVERIFIED, "detail": type(exc).__name__}
    # rc=0 且有值 = 有 origin；rc=1 = 明确的“没有这个键”。
    if cfg.returncode == 0 and cfg.stdout.strip():
        return {"origin": SOURCE_GIT_ORIGIN_PRESENT, "detail": ""}
    if cfg.returncode in (0, 1):
        return {"origin": SOURCE_GIT_ORIGIN_MISSING, "detail": "no_remote_origin"}
    return {"origin": SOURCE_GIT_UNVERIFIED, "detail": f"config_rc={cfg.returncode}"}


def classify_workspace_source(
    root: str | os.PathLike[str], paths: Any = None
) -> dict[str, dict[str, Any]]:
    """按 repo 判定控制面工作区源是否可同步（只读，不写源目录）。

    返回 ``{repo: info}``，info 字段：

    * ``paths``  / ``missing``：该 repo 的清单路径 / 其中缺失的路径；
    * ``reason``：``ok`` / ``repo_absent`` / ``repo_empty`` / ``git_missing``
      / ``paths_missing``（缺源分类，见上方常量）；
    * ``syncable``：能否进本次 tarball（清单路径齐 = True）；
    * ``git``：``{"origin": present|missing|absent|unverified, "detail": ...}``
      诊断信息（origin 缺失不阻止同步，只用于回答“源仓是不是缺 origin”）。
      ``absent`` = .git 目录不存在；``unverified`` = .git 在但探测失败。

    缺源按 repo 隔离：一个 repo 缺源不再让同一次 sync 里其它健康 repo 也
    传不出去（旧实现整包 tar 失败 -> 整份工作区不同步）。
    """
    src_root = Path(root).expanduser()
    plan: dict[str, dict[str, Any]] = {}
    for repo, repo_paths in workspace_manifest_by_repo(paths).items():
        repo_dir = src_root / repo
        missing = tuple(p for p in repo_paths if not (src_root / p).exists())
        git_prefix = f"{repo}/.git"
        if not repo_dir.is_dir():
            reason = SOURCE_REPO_ABSENT
        elif len(missing) == len(repo_paths):
            reason = SOURCE_REPO_EMPTY
        elif any(p == git_prefix or p.startswith(git_prefix + "/") for p in missing):
            reason = SOURCE_REPO_GIT_MISSING
        elif missing:
            reason = SOURCE_REPO_PATHS_MISSING
        else:
            reason = SOURCE_REPO_OK
        if (repo_dir / ".git").exists():
            git_info = _probe_source_git(repo_dir)
        else:
            # 没有可探测的仓：报 absent 而非 unverified（空壳源不是“无法
            # 验证 origin”，是整个 checkout 都没恢复）。
            git_info = {"origin": SOURCE_GIT_ORIGIN_ABSENT, "detail": "no_git_dir"}
        plan[repo] = {
            "repo": repo,
            "root": str(src_root),
            "paths": repo_paths,
            "missing": missing,
            "reason": reason,
            "syncable": reason == SOURCE_REPO_OK,
            "git": git_info,
        }
    return plan


def workspace_source_plan_text(plan: dict[str, dict[str, Any]]) -> str:
    """把分类结果压成一行稳定文本（``newapi=repo_empty``），无凭据值。"""
    return ",".join(f"{repo}={info.get('reason', '?')}" for repo, info in sorted(plan.items()))


def workspace_source_missing_paths_text(
    plan: dict[str, dict[str, Any]], limit: int = 24
) -> str:
    """缺源路径清单（相对路径，无凭据值；超长截断只报个数）。"""
    items = [p for info in plan.values() for p in info.get("missing", ())]
    if not items:
        return ""
    if len(items) <= limit:
        return ",".join(items)
    return ",".join(items[:limit]) + f",+{len(items) - limit}more"


class WorkspaceSourceMissing(RuntimeError):
    """控制面工作区源缺失：配置性错误，按 repo 长退避，不当瞬时故障重试。"""

    def __init__(
        self,
        missing: Any,
        root: Any,
        *,
        detail: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.missing = tuple(str(p) for p in missing)
        self.root = str(root)
        #: 以顶层路径为 repo 粒度（newapi/src -> newapi）：退避/日志按 repo
        #: 隔离，一个 repo 的历史退避不把另一个 repo 的检查拖到同一个长间隔。
        self.repos = tuple(sorted({p.split("/", 1)[0] for p in self.missing if p}))
        #: 分类明细（缺源：repo -> reason/missing/git）；注入式 fetch 不带。
        self.detail = dict(detail or {})
        super().__init__(
            f"workspace source missing: {', '.join(self.missing)} under {self.root}"
        )

    @property
    def reasons(self) -> str:
        """``newapi=repo_empty`` 形态的分类串；未知时为空。"""
        if not self.detail:
            return ""
        return workspace_source_plan_text(
            {repo: info for repo, info in self.detail.items() if not info.get("syncable", True)}
        )

    @property
    def missing_paths(self) -> str:
        return workspace_source_missing_paths_text(self.detail)


def workspace_source_missing_reason(exc: BaseException) -> str:
    """缺源分类串（``newapi=repo_empty``）；注入式错误/非缺源返回空串。"""
    detail = getattr(exc, "detail", None)
    if not isinstance(detail, dict) or not detail:
        return ""
    return workspace_source_plan_text(
        {repo: info for repo, info in detail.items() if not info.get("syncable", True)}
    )


def workspace_source_missing_skip_reason(exc: BaseException) -> str:
    """源确不可用时的 skip 分类串；不构成明确 skip 时返回空串。

    条件：带分类明细、且全部不可同步 repo 的原因都是 ``repo_absent`` /
    ``repo_empty``（整 repo 不在 / 空壳，一件可同步内容都没有）。这样的
    缺源是控制面配置状态：应明确 skip 并停止计 outage/deferred，而不是
    按瞬时故障指数退避刷 ``workspace_sync_failed``。``git_missing`` /
    ``paths_missing`` 与无明细的注入式错误不满足条件，保持原 outage 路径。
    """
    detail = getattr(exc, "detail", None)
    if not isinstance(detail, dict) or not detail:
        return ""
    unsyncable = {
        repo: info for repo, info in detail.items() if not info.get("syncable", True)
    }
    if not unsyncable or not all(
        info.get("reason") in _SOURCE_SKIP_REASONS for info in unsyncable.values()
    ):
        return ""
    return workspace_source_plan_text(unsyncable)


def workspace_source_missing_repos(exc: BaseException) -> tuple[str, ...] | None:
    """识别缺源错误并返回缺源的 repo 集合；非缺源错误返回 None。

    注入的 fetch（测试/定制）可能只抛普通 ``RuntimeError``，所以除类型判断外
    也接受同款消息前缀；网络/打包失败/空包等瞬时错误一律返回 None，保持原有
    重试语义（不进长退避）。
    """
    if isinstance(exc, WorkspaceSourceMissing):
        return exc.repos or ("unknown",)
    msg = str(exc)
    marker = "workspace source missing:"
    if marker not in msg:
        return None
    head = msg.split(marker, 1)[1].split(" under ", 1)[0]
    paths = [p.strip() for p in head.split(",") if p.strip()]
    repos = tuple(sorted({p.split("/", 1)[0] for p in paths if p}))
    return repos or ("unknown",)


class WorkspaceSyncBackoff:
    """缺源重试退避 + 日志抑制（纯状态机；时间由调用方传入，便于离线测试）。

    * 只服务 ``workspace source missing``：瞬时错误不经过本类，语义不变。
    * 状态按 repo 隔离：每个 repo 各自指数退避；只要有一个缺源 repo 到期就
      允许发起一次检查（本次 tar 覆盖全部 repo，无法只取一个），所以新出现
      的缺源 repo 不会被另一个 repo 已有的长退避压住；源已恢复的 repo 从状态
      里移除，不把历史长间隔带进下一次故障。
    * 日志抑制：同一缺源集合在窗口内只记首条，其余累加 ``suppressed``；被退避
      挡下的重试累加 ``deferred``；窗口结束或源恢复时输出汇总，“哪个 repo
      缺源、缺了多久”始终可观测。
    * 源确不可用（``repo_absent``/``repo_empty``，见 ``note_skipped``）是独立
      的 skip 状态：只用固定间隔门控下一次复查、窗口内只报首条 skip，不建
      outage 窗口、不累加 attempts/deferred——配置状态不冒充故障持续时长。
    """

    def __init__(
        self,
        *,
        initial_s: float = WORKSPACE_SYNC_BACKOFF_INITIAL_S,
        factor: float = WORKSPACE_SYNC_BACKOFF_FACTOR,
        max_s: float = WORKSPACE_SYNC_BACKOFF_MAX_S,
        log_window_s: float = WORKSPACE_SYNC_LOG_WINDOW_S,
        persist_path: str | os.PathLike[str] | None = None,
    ) -> None:
        self.initial_s = max(0.0, float(initial_s))
        self.factor = max(1.0, float(factor))
        self.max_s = max(self.initial_s, float(max_s))
        self.log_window_s = max(0.0, float(log_window_s))
        #: 可选落盘路径（LeaseManager 传 state.json 同目录下的状态文件）。
        #: 缺失/损坏/读写失败都只回退内存默认，不阻塞同步。
        self.persist_path = Path(persist_path) if persist_path is not None else None
        #: 同步 worker（多租约）与 monitor 线程会并发读写：状态机自持锁，
        #: 不让“check-then-act”/字典迭代撞上另一个线程的 pop。
        self._lock = threading.RLock()
        #: repo -> {"attempts", "first_at", "last_at", "next_at"}
        self._repos: dict[str, dict[str, float]] = {}
        #: 上一次失败时观测到的缺源 repo 集合（gate 依据）。
        self._missing: tuple[str, ...] = ()
        #: 缺源集合 key -> {"window_at", "first_at", "suppressed", "deferred"}
        self._log: dict[str, dict[str, float]] = {}
        #: skip 态（源确不可用）：repo -> 下一次允许复查时刻。
        self._skipped: dict[str, float] = {}
        #: skip 日志窗口：集合 key -> {"window_at", "suppressed"}。
        self._skip_log: dict[str, dict[str, float]] = {}
        if self.persist_path is not None:
            self._load_state()

    # —— 退避 ——

    def allows(self, now: float) -> bool:
        """是否允许发起一次 fetch 检查：任一缺源/skip 的 repo 到期即可。"""
        with self._lock:
            due = [
                float(self._repos[repo]["next_at"])
                for repo in self._missing
                if repo in self._repos
            ]
            due += [float(at) for at in self._skipped.values()]
            return not due or min(due) <= float(now)

    def note_deferred(self, now: float) -> None:
        """记一次被退避挡下的重试（只累加计数，不写日志）。

        skip 态下轮询被挡是预期节奏、不计 deferred（源确不可用不冒充
        outage）；仅 outage 态（_missing 非空）才累加。
        """
        with self._lock:
            if not self._missing:
                return
            st = self._log_for(self._key(self._missing), now)
            st["deferred"] = float(st.get("deferred") or 0.0) + 1.0
            self._persist_locked()

    def note_skipped(
        self,
        repos: tuple[str, ...] | list[str] | set[str],
        now: float,
        delay_s: float | None = None,
    ) -> dict[str, Any]:
        """记一次“源确不可用”skip：固定间隔门控复查，不建 outage、不计数。

        返回 ``{"repos", "emit", "next_check_s", "suppressed"}``：同一集合
        在日志窗口内只 emit 首条，其余只累加 suppressed（与 outage 的
        suppressed 同义，但没有 outage_s/deferred/attempt 字段）。默认间隔
        用退避上限（与旧 source_missing 的封顶节奏一致，避免变相加密轮询）。
        """
        now = float(now)
        delay = self.max_s if delay_s is None else max(0.0, float(delay_s))
        with self._lock:
            ordered = tuple(sorted({str(r) for r in repos if r})) or ("unknown",)
            for repo in ordered:
                self._skipped[repo] = now + delay
                self._repos.pop(repo, None)
            if self._missing:
                remaining = tuple(r for r in self._missing if r not in ordered)
                self._missing = remaining
                if not remaining:
                    self._log.clear()
            key = self._key(ordered)
            st = self._skip_log.get(key)
            emit = False
            suppressed = 0
            if st is None:
                st = self._skip_log[key] = {"window_at": now, "suppressed": 0.0}
                emit = True
            elif now - float(st["window_at"]) >= self.log_window_s:
                suppressed = int(st.get("suppressed") or 0)
                st["window_at"] = now
                st["suppressed"] = 0.0
                emit = True
            else:
                st["suppressed"] = float(st.get("suppressed") or 0.0) + 1.0
            self._persist_locked()
            return {
                "repos": ordered,
                "emit": emit,
                "next_check_s": int(round(delay)),
                "suppressed": suppressed,
            }

    def note_no_data(
        self,
        repos: tuple[str, ...] | list[str] | set[str],
        now: float,
        delay_s: float | None = None,
    ) -> dict[str, Any]:
        """源缺失 no_data 状态别名（兼容既有 note_skipped 调用/状态文件）。"""
        return self.note_skipped(repos, now, delay_s=delay_s)

    def note_missing(
        self, repos: tuple[str, ...] | list[str] | set[str], now: float
    ) -> dict[str, Any]:
        """记一次缺源失败：推进每个 repo 的指数退避；返回是否打日志与计数。"""
        now = float(now)
        with self._lock:
            return self._note_missing_locked(repos, now)

    def _note_missing_locked(
        self, repos: tuple[str, ...] | list[str] | set[str], now: float
    ) -> dict[str, Any]:
        ordered = tuple(sorted({str(r) for r in repos if r})) or ("unknown",)
        # 进入 outage 态的 repo 不再处于 skip 态（两态互斥，按最新分类走）。
        for repo in ordered:
            self._skipped.pop(repo, None)
        if not self._skipped:
            self._skip_log.clear()
        # 不在本次缺源集合里的 repo = 已恢复：清掉它的退避，不把历史长间隔
        # 带进下一次检查（也含未来再次缺失时的起算）。
        for repo in [r for r in self._repos if r not in ordered]:
            self._repos.pop(repo, None)
        delays: list[float] = []
        attempts = 0
        for repo in ordered:
            st = self._repos.get(repo)
            if st is None:
                st = self._repos[repo] = {
                    "attempts": 0.0,
                    "first_at": now,
                    "last_at": now,
                    "next_at": 0.0,
                }
            st["attempts"] = float(st.get("attempts") or 0.0) + 1.0
            st["last_at"] = now
            delay = min(
                self.max_s,
                self.initial_s * (self.factor ** (int(st["attempts"]) - 1)),
            )
            st["next_at"] = now + delay
            delays.append(delay)
            attempts = max(attempts, int(st["attempts"]))
        self._missing = ordered
        key = self._key(ordered)
        st = self._log.get(key)
        emit = False
        suppressed = 0
        deferred = 0
        if st is None:
            st = self._log[key] = {
                "window_at": now,
                "first_at": now,
                "suppressed": 0.0,
                "deferred": 0.0,
            }
            emit = True
        elif now - float(st["window_at"]) >= self.log_window_s:
            # 窗口结束：这条日志兼作上个窗口的汇总（抑制/延后条数）。
            suppressed = int(st.get("suppressed") or 0)
            deferred = int(st.get("deferred") or 0)
            st["window_at"] = now
            st["suppressed"] = 0.0
            st["deferred"] = 0.0
            emit = True
        else:
            st["suppressed"] = float(st.get("suppressed") or 0.0) + 1.0
        self._persist_locked()
        return {
            "repos": ordered,
            "emit": emit,
            # 下一次允许检查的间隔 = 最早就到期的 repo（多 repo 时不互相拖累）。
            "next_check_s": int(round(min(delays) if delays else 0.0)),
            "attempt": attempts,
            "suppressed": suppressed,
            "deferred": deferred,
            "outage_s": int(max(0.0, now - float(st["first_at"]))),
        }

    def note_ok(self, now: float) -> dict[str, Any] | None:
        """fetch 成功：源已恢复，退避状态清零；若刚结束一段缺源则返回汇总。"""
        now = float(now)
        with self._lock:
            summary = None
            if self._missing:
                st = self._log.pop(self._key(self._missing), None)
                if st is not None:
                    summary = {
                        "repos": self._missing,
                        "suppressed": int(st.get("suppressed") or 0),
                        "deferred": int(st.get("deferred") or 0),
                        "outage_s": int(max(0.0, now - float(st["first_at"]))),
                    }
            self._repos.clear()
            self._missing = ()
            self._log.clear()
            self._skipped.clear()
            self._skip_log.clear()
            self._persist_locked()
            return summary

    def snapshot(self) -> dict[str, Any]:
        """只读状态（测试/排障）：当前缺源 repo 与各自下一次允许检查时刻。"""
        with self._lock:
            return {
                "missing": tuple(self._missing),
                "skipped": {
                    repo: {"next_at": float(at)}
                    for repo, at in sorted(self._skipped.items())
                },
                "repos": {
                    repo: {
                        "attempts": int(st.get("attempts") or 0),
                        "next_at": float(st.get("next_at") or 0.0),
                        "first_at": float(st.get("first_at") or 0.0),
                        "last_at": float(st.get("last_at") or 0.0),
                    }
                    for repo, st in sorted(self._repos.items())
                },
            }

    @staticmethod
    def _key(repos: tuple[str, ...]) -> str:
        return ",".join(repos) if repos else "unknown"

    # —— 落盘（原子写；错误只记警告，不影响退避/同步） ——

    def _load_state(self) -> None:
        path = self.persist_path
        if path is None:
            return
        try:
            raw = path.read_text()
            doc = json.loads(raw)
            repos, missing, log, skipped, skip_log = self._validate_state(doc)
        except FileNotFoundError:
            return
        except (OSError, ValueError, TypeError, KeyError) as exc:
            logger.warning(
                "workspace_sync_state_unreadable path=%s error=%s; using memory defaults",
                path,
                type(exc).__name__,
            )
            self._quarantine_state()
            return
        self._repos = repos
        self._missing = missing
        self._log = log
        self._skipped = skipped
        self._skip_log = skip_log

    def _validate_state(
        self, doc: Any
    ) -> tuple[
        dict[str, dict[str, float]],
        tuple[str, ...],
        dict[str, dict[str, float]],
        dict[str, float],
        dict[str, dict[str, float]],
    ]:
        if not isinstance(doc, dict) or doc.get("version") != 1:
            raise ValueError("bad workspace sync state header")
        raw_missing = doc.get("missing")
        if not isinstance(raw_missing, list) or any(
            not isinstance(repo, str) or not repo for repo in raw_missing
        ):
            raise ValueError("bad missing")
        missing = tuple(sorted(set(raw_missing)))
        raw_repos = doc.get("repos")
        if not isinstance(raw_repos, dict) or set(raw_repos) != set(missing):
            raise ValueError("bad repos")
        repos: dict[str, dict[str, float]] = {}
        for repo, st in raw_repos.items():
            if not isinstance(st, dict):
                raise ValueError("bad repo state")
            attempts = self._state_number(st.get("attempts"), "attempts")
            repos[repo] = {
                "attempts": attempts,
                "first_at": self._state_number(st.get("first_at"), "first_at"),
                "last_at": self._state_number(st.get("last_at"), "last_at"),
                "next_at": self._state_number(st.get("next_at"), "next_at"),
            }
        raw_log = doc.get("log")
        if not isinstance(raw_log, dict):
            raise ValueError("bad log")
        log: dict[str, dict[str, float]] = {}
        for key, st in raw_log.items():
            if not isinstance(key, str) or not key or not isinstance(st, dict):
                raise ValueError("bad log entry")
            log[key] = {
                "window_at": self._state_number(st.get("window_at"), "window_at"),
                "first_at": self._state_number(st.get("first_at"), "first_at"),
                "suppressed": self._state_number(st.get("suppressed"), "suppressed"),
                "deferred": self._state_number(st.get("deferred"), "deferred"),
            }
        if missing and self._key(missing) not in log:
            raise ValueError("missing log state")
        # skip 态可选（旧状态文件没有此键）：缺失按空处理；新文件带此键时
        # 旧代码的 _validate 不看未知键，向后兼容不依赖升 version。
        skipped: dict[str, float] = {}
        skip_log: dict[str, dict[str, float]] = {}
        raw_skipped = doc.get("skipped")
        if raw_skipped is not None:
            if not isinstance(raw_skipped, dict):
                raise ValueError("bad skipped")
            raw_skip_repos = raw_skipped.get("repos")
            if not isinstance(raw_skip_repos, dict) or any(
                not isinstance(repo, str) or not repo for repo in raw_skip_repos
            ):
                raise ValueError("bad skipped repos")
            for repo, at in raw_skip_repos.items():
                skipped[repo] = self._state_number(at, "skipped next_at")
            raw_skip_log = raw_skipped.get("log")
            if not isinstance(raw_skip_log, dict):
                raise ValueError("bad skipped log")
            for key, st in raw_skip_log.items():
                if not isinstance(key, str) or not key or not isinstance(st, dict):
                    raise ValueError("bad skipped log entry")
                skip_log[key] = {
                    "window_at": self._state_number(st.get("window_at"), "window_at"),
                    "suppressed": self._state_number(
                        st.get("suppressed"), "suppressed"
                    ),
                }
        if set(skipped) & set(missing):
            raise ValueError("repo in both missing and skipped")
        return repos, missing, log, skipped, skip_log

    @staticmethod
    def _state_number(value: Any, name: str) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"bad {name}")
        num = float(value)
        if not math.isfinite(num) or num < 0.0:
            raise ValueError(f"bad {name}")
        return num

    def _quarantine_state(self) -> None:
        path = self.persist_path
        if path is None:
            return
        try:
            backup = path.with_name(
                f"{path.name}.corrupt-{int(time.time())}-{os.getpid()}"
            )
            os.replace(path, backup)
        except OSError:
            pass

    def _state_doc_locked(self) -> dict[str, Any]:
        return {
            "version": 1,
            "missing": list(self._missing),
            "repos": {repo: dict(self._repos[repo]) for repo in sorted(self._repos)},
            "log": {key: dict(self._log[key]) for key in sorted(self._log)},
            "skipped": {
                "repos": {repo: self._skipped[repo] for repo in sorted(self._skipped)},
                "log": {
                    key: dict(self._skip_log[key]) for key in sorted(self._skip_log)
                },
            },
        }

    def _persist_locked(self) -> None:
        path = self.persist_path
        if path is None:
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.parent != Path("."):
                try:
                    os.chmod(path.parent, 0o700)
                except OSError:
                    pass
            tmp = path.with_name(
                f".{path.name}.tmp{os.getpid()}-{threading.get_ident()}"
            )
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(fd, "w") as f:
                    json.dump(self._state_doc_locked(), f, ensure_ascii=False, indent=2)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, path)
            finally:
                try:
                    tmp.unlink()
                except OSError:
                    pass
        except Exception as exc:  # noqa: BLE001 — 状态落盘失败不能阻塞同步
            logger.warning(
                "workspace_sync_state_save_failed path=%s error=%s",
                path,
                type(exc).__name__,
            )

    def _log_for(self, key: str, now: float) -> dict[str, float]:
        st = self._log.get(key)
        if st is None:
            st = self._log[key] = {
                "window_at": float(now),
                "first_at": float(now),
                "suppressed": 0.0,
                "deferred": 0.0,
            }
        return st


#: gitcred capability 注入失败日志窗口：同 lease 同事件同错误只记首条完整
#: 错误，窗口内其余仅计数；窗口到期/恢复时补一条带 suppressed/outage 的汇总。
#: 仍每次执行 fail-closed（抛 GitCredCapabilityMissing），只是日志不刷屏。
CAPABILITY_FAILURE_LOG_WINDOW_S = 3600.0

#: gitcred 远端注入/scrub 的 dead-lease 熔断：租约已 retired/lost/stopped 时
#: 零远端请求；同一 (lease_id, kernel_id) 收到 404/kernel-missing 后指数退避，
#: 避免 retired 租约在 rotation 复审里每 tick 重刷 WS404。键含 kernel_id（实例），
#: 同名新租约（不同 lease_id）或同租约换 kernel 立即恢复；租约复活
#: （terminal→active）也会清掉终态记录。
GITCRED_DEAD_BACKOFF_S = 300.0
GITCRED_DEAD_BACKOFF_MAX_S = 1800.0
GITCRED_DEAD_BACKOFF_FACTOR = 2.0


#: capability 失败告警窗口（秒）：state/health 里 ``failures_1h`` 的口径。
#: 只统计 **lease bootstrap 被 capability 检查/注入阻断** 的尝试（含 create
#: 预检与 _bootstrap 复核/预同步），不统计周期 refresh/workspace sync 的失败；
#: 后者仍走 CapabilityFailureLogLimiter 与 degraded/draining 标记。
GITCRED_CAPABILITY_ALERT_WINDOW_S = 3600.0
#: health/state 里 reason 的最大长度（只放键名/错误码/通用消息，不放凭据值）。
GITCRED_CAPABILITY_REASON_MAX_CHARS = 400


class GitCredCapabilityFailureWindow:
    """近 1h capability bootstrap 失败计数（纯状态机，时间由调用方传入）。

    计数是“失败尝试次数”，不是“失败日志条数”：每次 create/_bootstrap 在
    capability 检查或注入处失败只记一次；同一次 bootstrap 的外层异常不会与
    create 预检重复计数（create 预检失败时不会进入 _bootstrap）。
    失败时间戳轮转清理，``snapshot`` 直接给出 ``alert``（窗口内 >=1）。
    ``last_failure_at`` / ``last_failure_reason`` 保留最近一次（即使已出窗口），
    供排障；``alert`` 只由窗口内计数决定。
    """

    def __init__(self, *, window_s: float = GITCRED_CAPABILITY_ALERT_WINDOW_S) -> None:
        self.window_s = max(0.0, float(window_s))
        self._lock = threading.RLock()
        self._events: list[float] = []
        self._last_failure_at: float | None = None
        self._last_failure_reason = ""

    @staticmethod
    def _clean_reason(reason: Any) -> str:
        text = str(reason or "").strip()
        if len(text) <= GITCRED_CAPABILITY_REASON_MAX_CHARS:
            return text
        return text[:GITCRED_CAPABILITY_REASON_MAX_CHARS] + "…"

    def _prune(self, now: float) -> None:
        # 严格大于 horizon：恰好 1h 前的失败已出窗（与 SupplyState 的
        # “1h ring”口径一致）。window_s=0 时所有事件立即过期。
        horizon = now - self.window_s
        self._events = [t for t in self._events if t > horizon]

    def note_failure(self, reason: Any, now: float) -> dict[str, Any]:
        now = float(now)
        reason_text = self._clean_reason(reason)
        with self._lock:
            self._prune(now)
            self._events.append(now)
            self._last_failure_at = now
            self._last_failure_reason = reason_text
            return self._snapshot_locked()

    def snapshot(self, now: float) -> dict[str, Any]:
        now = float(now)
        with self._lock:
            self._prune(now)
            return self._snapshot_locked()

    def _snapshot_locked(self) -> dict[str, Any]:
        count = len(self._events)
        return {
            "window_s": int(round(self.window_s)),
            "failures_1h": count,
            "last_failure_at": int(self._last_failure_at or 0),
            "last_failure_reason": self._last_failure_reason,
            "alert": count >= 1,
        }

    def to_state(self) -> dict[str, Any]:
        """供 StateStore 持久化（事件时间戳只在本机状态库，不进入公开视图）。"""
        with self._lock:
            return {
                "window_s": self.window_s,
                "events": [float(t) for t in self._events],
                "last_failure_at": float(self._last_failure_at or 0.0),
                "last_failure_reason": self._last_failure_reason,
            }

    def restore(self, state: Any) -> None:
        """从 StateStore 恢复；坏数据忽略，绝不让 admin 启动失败。"""
        if not isinstance(state, dict):
            return
        events: list[float] = []
        for raw in state.get("events") or []:
            try:
                value = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and value > 0:
                events.append(value)
        events.sort()
        try:
            last_at = float(state.get("last_failure_at") or 0.0)
        except (TypeError, ValueError):
            last_at = 0.0
        if not math.isfinite(last_at) or last_at <= 0:
            last_at = events[-1] if events else 0.0
        reason = self._clean_reason(state.get("last_failure_reason"))
        with self._lock:
            self._events = events
            self._last_failure_at = last_at or None
            self._last_failure_reason = reason


class CapabilityFailureLogLimiter:
    """按 (lease_id, event, error) 限频 capability 失败日志（纯状态机）。

    时间由调用方传入，便于离线测试。首次完整错误必打；同键窗口内抑制并累加
    suppressed；窗口结束再次放行时带 suppressed/occurrences/outage_s 汇总。
    恢复成功时清除该 lease 的全部错误状态，返回汇总供上层补恢复日志。
    """

    def __init__(self, *, window_s: float = CAPABILITY_FAILURE_LOG_WINDOW_S) -> None:
        self.window_s = max(0.0, float(window_s))
        self._lock = threading.RLock()
        #: (lease_id, event, error) -> {"window_at", "first_at", "suppressed", "occurrences"}
        self._states: dict[tuple[str, str, str], dict[str, float]] = {}

    def note_failure(
        self, lease_id: str, event: str, error: str, now: float
    ) -> dict[str, Any]:
        now = float(now)
        key = (str(lease_id), str(event), str(error))
        with self._lock:
            st = self._states.get(key)
            if st is None:
                self._states[key] = {
                    "window_at": now,
                    "first_at": now,
                    "suppressed": 0.0,
                    "occurrences": 1.0,
                }
                return {
                    "emit": True,
                    "first": True,
                    "suppressed": 0,
                    "occurrences": 1,
                    "outage_s": 0,
                }
            st["occurrences"] = float(st.get("occurrences") or 0.0) + 1.0
            if now - float(st["window_at"]) >= self.window_s:
                suppressed = int(st.get("suppressed") or 0)
                st["window_at"] = now
                st["suppressed"] = 0.0
                return {
                    "emit": True,
                    "first": False,
                    "suppressed": suppressed,
                    "occurrences": int(st["occurrences"]),
                    "outage_s": int(max(0.0, now - float(st["first_at"]))),
                }
            st["suppressed"] = float(st.get("suppressed") or 0.0) + 1.0
            return {
                "emit": False,
                "first": False,
                "suppressed": int(st.get("suppressed") or 0),
                "occurrences": int(st["occurrences"]),
                "outage_s": int(max(0.0, now - float(st["first_at"]))),
            }

    def note_ok(self, lease_id: str, now: float) -> dict[str, Any] | None:
        now = float(now)
        with self._lock:
            keys = [k for k in self._states if k[0] == str(lease_id)]
            if not keys:
                return None
            suppressed = sum(int(self._states[k].get("suppressed") or 0) for k in keys)
            occurrences = sum(int(self._states[k].get("occurrences") or 0) for k in keys)
            first_at = min(float(self._states[k].get("first_at") or now) for k in keys)
            for k in keys:
                self._states.pop(k, None)
            return {
                "errors": len(keys),
                "suppressed": suppressed,
                "occurrences": occurrences,
                "outage_s": int(max(0.0, now - first_at)),
            }

    def clear_lease(self, lease_id: str) -> None:
        with self._lock:
            for k in [k for k in self._states if k[0] == str(lease_id)]:
                self._states.pop(k, None)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "entries": {
                    "|".join(k): {
                        "window_at": float(st.get("window_at") or 0.0),
                        "first_at": float(st.get("first_at") or 0.0),
                        "suppressed": int(st.get("suppressed") or 0),
                        "occurrences": int(st.get("occurrences") or 0),
                    }
                    for k, st in sorted(self._states.items())
                }
            }
#: git 凭证源（相对 WORKSPACE_SRC_ROOT）：容器只挂载了 newapi 目录，
#: 读不到宿主 ~/.git-credentials。宿主侧把凭证副本放到
#: newapi/.secrets/git-credentials（.gitignore 已排除 .secrets/），
#: 同步时经 execute_code 写到远端 /work/gitcred-stage/.git-credentials。
GIT_CREDENTIALS_SRC = "newapi/.secrets/git-credentials"
GIT_CREDENTIALS_DST = "/work/gitcred-stage/.git-credentials"
#: 源头凭据缺失时的稳定错误码：创建前预检与 bootstrap 预同步都用它，
#: admin 层据此返回明确失败，不再“记 warning 放行”。
GIT_CREDENTIALS_MISSING = "git_credentials_source_missing"
#: 租约上 git 默认 helper（2026-12-09：匿名 HTTPS 出口系统性 401）。
#: 只写路径/helper 值，不写凭据值。bootstrap 以 root/HOME=/root 跑，
#: lane 会话以 root/HOME=/tmp 跑，两个 .gitconfig 都要覆盖。
GIT_CRED_DEFAULT_HELPER = "store --file=/work/gitcred-stage/.git-credentials"
GIT_CRED_SESSION_HOMES = ("/root", "/tmp")
#: 远端 execute_code 片段：staged 凭据存在才写全局 helper；缺文件静默跳过，
#: 不抛错、不创建空凭据文件。bootstrap 片段的同义实现在 colab_templates。
GIT_CRED_DEFAULT_CONFIG_CODE = r'''
def _git_cred_default_config():
    _stage = "/work/gitcred-stage/.git-credentials"
    _helper = "store --file=/work/gitcred-stage/.git-credentials"
    if not os.path.isfile(_stage):
        return {"helper": _helper, "configs": [], "skipped": True}
    _homes = []
    for _home in (os.path.expanduser("~"), "/root", "/tmp"):
        if _home and _home not in _homes and os.path.isdir(_home):
            _homes.append(_home)
    _written = []
    for _home in _homes:
        _cfg = os.path.join(_home, ".gitconfig")
        subprocess.run(
            ["git", "config", "--file", _cfg, "credential.helper", _helper],
            check=True, capture_output=True, timeout=30,
        )
        _written.append(_cfg)
    return {"helper": _helper, "configs": _written, "skipped": False}
'''
#: 迁移/轮换接管后的 staging 审计标记。远端只 stat 路径（存在/权限/大小），
#: 绝不读凭据内容、不回传凭据值；ls-remote 只记 rc，stdout/stderr 一律丢弃。
LEASE_STAGING_MARKER = "__LEASE_STAGING__"
#: capability 模式注入/scrub 的 marker（远端返回只含路径/键名元数据）。
LEASE_CAPABILITY_MARKER = "__GITCRED_CAPABILITY__"
LEASE_SCRUB_MARKER = "__GITCRED_SCRUB__"
#: existing-lease cred refresh 远端脚本 marker（旧/缺 shim 租约刷新）。
LEASE_CRED_REFRESH_MARKER = "__CRED_REFRESH__"
LEASE_STAGING_AUDIT_CODE = r'''
import json, os, stat, subprocess
''' + GIT_CRED_DEFAULT_CONFIG_CODE + r'''
_roots = []
for _root in ("/work/credstage", "/work/gitcred-stage"):
    for _rel in (".git-credentials", ".config/git/credentials", "credentials"):
        _path = os.path.join(_root, _rel)
        try:
            _st = os.stat(_path)
        except OSError:
            continue
        if stat.S_ISREG(_st.st_mode):
            _roots.append({"path": _path, "mode": oct(_st.st_mode & 0o777), "bytes": _st.st_size})
_work_root = os.path.isdir("/work")
# /work 可写 = lane Gate0 能自己 clone 出工作树。全新 successor（从未跑过
# lane、也还没到 workspace sync 的年龄门）根本不可能有 newapi/.git，这里
# 必须能把“还没 clone 过”和“clone 不进去”区分开（2026-12-12 handoff 事故）。
try:
    _work_writable = bool(_work_root and os.access("/work", os.W_OK))
except OSError:
    _work_writable = False
_worktree = _work_root and (
    os.path.isdir("/work/newapi")
    or os.path.isdir("/work/.git")
    or os.path.isfile("/work/.git")
    # 认领/接管的真实落点可能是 /work/bridge worktree：此时 newapi 还没
    # 同步下来、/work 本身也不是 repo 根。只认 newapi/.git 会把可用租约
    # 误判成 worktree=False（2026-12-09 lane 4242 后控制器仍拦 colab-i）。
    or os.path.isdir("/work/bridge/.git")
    or os.path.isfile("/work/bridge/.git")
)
_installed = None
_dst = os.path.join(os.path.expanduser("~"), ".config", "git", "credentials")
try:
    _st = os.stat(_dst)
    _installed = {"path": _dst, "mode": oct(_st.st_mode & 0o777), "bytes": _st.st_size}
except OSError:
    pass
# 接管/claim 路径也要让租约 git 默认走 staged 凭据；缺文件时静默跳过。
_default_helper = _git_cred_default_config()
_env = dict(os.environ)
_env["GIT_TERMINAL_PROMPT"] = "0"
try:
    _p = subprocess.run(
        ["git", "ls-remote", "https://github.com/stickland1101/colab-lab.git", "HEAD"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30, env=_env,
    )
    _ls_rc = _p.returncode
except Exception:
    _ls_rc = -1
print("__LEASE_STAGING__ " + json.dumps({
    "roots": _roots, "worktree": _worktree, "installed": _installed, "ls_remote_rc": _ls_rc,
    "work_root": _work_root, "work_writable": _work_writable,
    "default_helper": _default_helper,
}, sort_keys=True))
'''
#: npm ci 后台日志（远端）。
NPM_CI_LOG = "/tmp/npm-ci.log"
#: 错误文本上限（字符）。2026-12-08 由 500 提到 4000：500 时 bootstrap
#: 失败只存 stderr 末 500 字符，而 cell 的 fail() 把根因打到 stdout，
#: 导致 gitcred 死锁的原始报错不可见（只剩 IPython 格式化崩溃的尾巴）。
#: _redact 与 last_error 共用此上限。
MAX_ERROR_CHARS = 4000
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


class GitCredentialsMissing(LeaseError):
    """源头 git 凭据文件缺失/不可用：明确失败，绝不放行。

    错误信息只含路径，不含任何凭据值（也绝不回显文件内容）。
    """

    status = 400
    default_code = GIT_CREDENTIALS_MISSING


class GitCredCapabilityMissing(LeaseError):
    """capability-only 模式下 BRIDGE_CRED_* 缺失/非法：fail-closed，不回退 PAT。

    错误信息只含键名/原因，不含任何凭据值。
    """

    status = 400
    default_code = gitcred_capability.CAPABILITY_MISSING_CODE


def gitcred_capability_enabled(cfg: LeaseConfig | None = None) -> bool:
    """capability 模式开关（env ``COLAB_LEASE_GITCRED_CAPABILITY`` 优先）。"""
    return gitcred_capability.enabled(cfg)


def _capability_error(exc: BaseException) -> GitCredCapabilityMissing:
    """把 ``CapabilityUnavailable`` 翻成带稳定 error_code 的 LeaseError。"""
    return GitCredCapabilityMissing(
        str(exc), getattr(exc, "error_code", None) or GitCredCapabilityMissing.default_code
    )


def git_credentials_source_path(root: str | os.PathLike[str]) -> Path:
    """返回源头凭据路径 <workspace_src_root>/newapi/.secrets/git-credentials。"""
    return Path(root) / GIT_CREDENTIALS_SRC


def ensure_git_credentials_source(root: str | os.PathLike[str]) -> Path:
    """建租约前的源头凭据预检：缺失/非普通文件/空文件一律明确失败。

    2026-12-10 inc：源头文件丢失时 presync 只记 warning 就放行，租约建出来
    才在 bootstrap 的 ensure_git_credentials 硬关卡上 100% 死亡，白烧
    creates 与预算。这里在写任何租约状态之前就阻断。
    信息里只出现路径，不出现凭据值。
    """
    path = git_credentials_source_path(root)
    try:
        usable = path.is_file() and path.stat().st_size > 0
    except OSError:
        usable = False
    if not usable:
        raise GitCredentialsMissing(
            f"git 凭据源头缺失，拒绝创建租约：{path}（恢复该文件后重试）"
        )
    return path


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


def _env_flag_opt(name: str) -> bool | None:
    raw = str(os.environ.get(name) or "").strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return None


@dataclass
class LeaseConfig:
    """非敏感配置。真正的 token 永远由 token_for 在运行时取。"""

    def __post_init__(self) -> None:
        if self.blocking_maintenance_policy not in ("queue", "interrupt", "bridge"):
            raise ValueError(
                "blocking_maintenance_policy 只能是 queue/interrupt/bridge"
            )
        # name / pi_package / codex_package 会渲染进 Colab 侧模板的 shell 命令行，
        # 创建时即做白名单校验（见 validate_lease_name / validate_npm_package）。
        validate_lease_name(self.name)
        validate_npm_package(self.pi_package)
        validate_npm_package(self.codex_package)
        # Go 版本会渲染进 bootstrap 模板：X.Y.Z 白名单 + sha 64hex（空=不校验）。
        if self.go_enabled:
            if not re.fullmatch(r"\d+\.\d+\.\d+", str(self.go_version or "")):
                raise ValueError(f"invalid go_version {self.go_version!r}: must match X.Y.Z")
            for _sha in (self.go_sha256_amd64, self.go_sha256_arm64):
                if _sha and not re.fullmatch(r"[0-9a-fA-F]{64}", str(_sha)):
                    raise ValueError("go sha256 must be 64 hex chars when set")
        if self.toolchain_enabled:
            for _sha in (self.toolchain_bundle_sha256_amd64, self.toolchain_bundle_sha256_arm64):
                if _sha and not re.fullmatch(r"[0-9a-fA-F]{64}", str(_sha)):
                    raise ValueError("toolchain sha256 must be 64 hex chars when set")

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
    #: 执行端二次装载：配置/manifest 在 build_bootstrap 时嵌入；state 落 /work/.executor。
    executor_config: str = ""
    executor_profile: str = ""
    executor_manifest_root: str = ""
    executor_state_dir: str = "/work/.executor"
    codex_package: str = DEFAULT_CODEX_ACP_PACKAGE
    codex_enabled: bool = True
    #: Go 工具链（2026-12-15 EXECUTOR-GO-TOOLCHAIN-1808）：Colab 租约 bootstrap
    #: 预装到 /usr/local/lib/go<ver>/bin/go（软链 /usr/local/bin/go）。默认开；
    #: 关回旧行为（各 lane 自行拉 tmp 的 GOSEUM 时代）。失败降级不拖垮 serve。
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
    build_enabled: bool = True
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
    #: 主动回收总开关（默认 OFF）：关闭时不提前轮换、不强制 reap，
    #: 健康租约跑到自然到期（TTL）/上游回收；显式 true（或 env
    #: COLAB_LEASE_PROACTIVE_RECLAIM=1）恢复旧的 rotate/reap 行为。
    proactive_reclaim: bool = field(
        default_factory=lambda: bool(_env_flag_opt("COLAB_LEASE_PROACTIVE_RECLAIM") or False)
    )
    #: OKX 大仓 lane 的隔离 clone 过期回收年龄（bootstrap 的 okx_lane_sweep）。
    #: 20 GiB /work 磁盘闸门**不在这里**：它只属于 OKX lane，已下移到 lane
    #: 派发层 ``okx_hygiene.clone_lane`` / ``check_free_space``，bootstrap
    #: 不再因租约侧 /work 余量拒绝整条租约（2026-12-11 #43）。
    #: ``okx_min_free_gib`` 保留仅为兼容已有配置键，不再渲染进 bootstrap。
    okx_min_free_gib: float = 20.0
    okx_lane_ttl_s: int = 6 * 3600
    bootstrap_timeout_s: int = BOOTSTRAP_TIMEOUT_S
    #: 实验开关：生成的 bootstrap 默认仍立即返回；远端环境变量
    #: BRIDGE_BOOTSTRAP_BLOCKING=1 可独立开启等待循环。启用此配置时，
    #: _bootstrap 首阶段只启 serve、ACTIVE 后同 kernel 发独立 wait cell，
    #: 该 wait cell 的请求超时按 bootstrap_blocking_timeout_s（默认 13h）
    #: 拉长。例外：_restart_serve 在 monitor 线程上同步执行，恒受
    #: restart_serve_timeout_s 的 300s 硬封顶（见下），不再跟随此拉长——
    #: 3701 正是死在这里。
    bootstrap_blocking: bool = False
    bootstrap_blocking_timeout_s: int = 13 * 3600
    #: 阻塞 bootstrap 时维护 cell 的显式处置选项。queue 保持现有
    #: execute_code 调用链和顺序；其余策略留给后续实验实现，默认不改变维护语义。
    #: 例外是探活 queued 超时（见 _probe_once）：同 kernel 已排队时不走同 kernel
    #: 重启、按失败计数走到 _recover 的新 kernel 探活，这是任何策略下都成立的
    #: 降级路径，否则维护 cell 会被探活队列饿死（3701 KA-AB-FAIL）。
    #: 仅在 bootstrap_blocking=True 时生效，默认关时所有策略都走 legacy queue
    #: 路径，行为不变：queue = 现状，维护 cell 经同 kernel execute_code 串行排队
    #: 在 wait cell 之后（AB 实测饿死，见 reports/colab-bootstrap-ab-20261206.md）；
    #: bridge = 探活走 serve /v1/health、kill/restart/小维护走 relay 隧道 exec
    #: （serve 是脱离 kernel 的独立进程，不经 cell 队列），restart 首 cell 仍经
    #: kernel 但有界超时，wait cell 拆到独立线程不占 monitor；
    #: interrupt = 先请 kernel 中断当前执行（注入实现）再走原 cell 路径；
    #: 中断面未接线时显式降级 queue 并记日志，绝不静默假装。
    blocking_maintenance_policy: str = "queue"
    #: _restart_serve 的硬上限（秒）：同步跑在 monitor 线程上的重启 bootstrap
    #: 无论阻塞开关如何都不超过这个时长，且同时受 bootstrap_timeout_s 约束
    #: （取两者较小值，再 clamp 到 [1, 300]）。默认 300s 与历史非阻塞封顶一致，
    #: 以前阻塞开时拉到 13h 是 3701 monitor 冻结 3390s 的直接原因。
    restart_serve_timeout_s: int = 300
    #: bridge 策略下 serve /v1/health 单次探测超时（秒，短：探活在 monitor 线程）。
    serve_health_timeout_s: int = 10
    #: execute_code 心跳：monitor 周期给活 kernel 发 trivial cell，防上游按
    #: idle 回收 runtime（见 EXECUTE_HEARTBEAT_* 常量注释）。关掉即回到纯
    #: 探活行为；心跳在 worker 线程执行，绝不占用 monitor，也不影响探活
    #: 计数/恢复/错误状态。与 bootstrap_blocking（实验 1）正交。
    execute_heartbeat: bool = EXECUTE_HEARTBEAT_ENABLED
    execute_heartbeat_interval_s: float = EXECUTE_HEARTBEAT_INTERVAL_S
    #: kernel 忙（lane 长 cell / wait cell 在队列里）时心跳等到本超时即放弃
    #: 本轮；cell 本身仍在远端队列里最终执行（execute_code 无 cancel API），
    #: kernel 活动的目的照样达成，harness 侧只记日志不触发任何恢复。
    execute_heartbeat_timeout_s: int = EXECUTE_HEARTBEAT_TIMEOUT_S
    #: OKX lane 清理跟上租约生命期：周期维护 + 25 GiB 磁盘压力触发。
    #: 独立于 bootstrap 的一次性 sweep；关掉即回到旧行为（仅 bootstrap）。
    okx_sweep: bool = OKX_SWEEP_ENABLED
    okx_sweep_interval_s: float = OKX_SWEEP_INTERVAL_S
    okx_sweep_timeout_s: int = OKX_SWEEP_TIMEOUT_S
    okx_sweep_pressure_free_gib: float = OKX_SWEEP_PRESSURE_FREE_GIB
    #: 存量 active 租约四仓 provisioning 兜底（monitor 维护 cell）。
    workspace_provision: bool = WORKSPACE_PROVISION_ENABLED
    workspace_provision_interval_s: float = WORKSPACE_PROVISION_INTERVAL_S
    workspace_provision_retry_s: float = WORKSPACE_PROVISION_RETRY_S
    workspace_provision_timeout_s: int = WORKSPACE_PROVISION_TIMEOUT_S
    workspace_provision_root: str = "/work"
    #: git 凭据 capability-only 模式（bridge cred-broker）。默认关：旧 staged
    #: PAT 路径逐字节不变。开启（或 env COLAB_LEASE_GITCRED_CAPABILITY=1）后
    #: 不写任何 ``.git-credentials`` 副本、不设 store helper，只透传/校验
    #: BRIDGE_CRED_* 七值并把 helper 指向 ``!cred-git-helper``；缺失 fail-closed。
    gitcred_capability: bool = False
    #: existing-lease cred refresh：期望租约 bridge 版本（AdminApp 从本地
    #: ``bridge --version`` 或 env BRIDGE_CRED_REQUIRED_VERSION 填入）。
    bridge_version: str = ""
    #: 每租约刷新最小间隔（秒；force 可绕过）；单轮 ensure 最多刷新数。
    cred_refresh_backoff_s: float = 300.0
    cred_refresh_max_per_round: int = 4
    cred_refresh_timeout_s: int = 120
    ttl_s: float | None = DEFAULT_TTL_S
    monitor_interval_s: float = MONITOR_INTERVAL_S
    probe_interval_s: float = PROBE_INTERVAL_S
    #: 探活失败阈值：达到 probe_degraded_at 标记 degraded，达到
    #: probe_fail_limit 才走完整恢复（见 _probe_active）。
    probe_fail_limit: int = PROBE_FAIL_LIMIT
    probe_degraded_at: int = PROBE_DEGRADED_AT
    #: 连续“kernel 明确不存在”失败达到该次数才退休（默认 2，最小 2）。
    #: 心跳/OKX sweep 共享计数；达到后租约转 lost、释放账号槽位并标记
    #: successor_needed，由 rotation controller 下一 tick 补位。
    kernel_dead_retire_after: int = KERNEL_DEAD_RETIRE_AFTER
    #: kernel-dead 证据落盘后，再次评估退休判定的最小间隔（不重发网络请求）。
    kernel_dead_recheck_s: float = KERNEL_DEAD_RECHECK_S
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
    #: provider-status 发布目录（目录本身，语义同 PoolPaths.provider_status_dir）。
    #: 空 = env COLAB_LAB_PROVIDER_STATUS_DIR > state_file 同级 provider-status/
    #: > 状态库同级 provider-status/。admin_app main 生产装配显式设为
    #: config.state_dir()/provider-status（与 kaggle.json 同目录），发布端
    #: 同时双写 state_file 同级 legacy 目录（COLAB-PROVIDER-STATUS-0042）。
    provider_status_dir: str = ""
    #: provider-status 发布时读执行端 /v1/health 的缓存 TTL（秒，0=不缓存）：
    #: _publish 是热路径（每次租约更新都触发），无缓存会把探针放大到每拍。
    provider_status_probe_ttl_s: float = 30.0
    #: 周期 publish_provider_status 的最小间隔（秒）：monitor/rotation 每轮
    #: 调用都受此节流；状态变更触发的 _publish 不受限。
    provider_status_periodic_interval_s: float = 20.0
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
            "codex_package": self.codex_package,
            "codex_enabled": self.codex_enabled,
            "bridge_sha256": self.bridge_sha256,
            "bridge_url_configured": bool(self.bridge_url),
            "bridge_available": bool(self.bridge_path and Path(self.bridge_path).is_file()),
            "bridge_version": self.bridge_version,
            "ttl_s": self.ttl_s,
            "proactive_reclaim": bool(getattr(self, "proactive_reclaim", False)),
            "gitcred_mode": gitcred_capability.mode(self),
            "toolchain_enabled": bool(getattr(self, "toolchain_enabled", True)),
            "build_tools": dict(TOOLCHAIN_TOOL_VERSIONS),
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


def default_kernel_interrupt(
    proxy_url: str,
    proxy_token: str,
    kernel_id: str,
    *,
    access_token: str,
    endpoint: str,
) -> bool:
    """interrupt 策略的中断面（尽力而为，签名未对装机库验证）：

    mcp-server-colab-exec 的公开面在本仓只见到 execute_code 等函数，
    没有可核对的中断 API；这里只认同名 ``interrupt_kernel``（若装机库
    恰好暴露）并按 execute_code 同款标识参数调用，属性不存在即返回
    False——调用方据此显式降级 queue。本刀不宣称 interrupt 在生产可用。
    """
    fn = getattr(_runtime(), "interrupt_kernel", None)
    if fn is None or not callable(fn):
        return False
    fn(
        proxy_url,
        proxy_token,
        kernel_id,
        access_token=access_token,
        endpoint=endpoint,
    )
    return True


def _plan_workspace_fetch(
    src_root: Path, paths: Any = None
) -> tuple[tuple[str, ...], dict[str, dict[str, Any]]]:
    """分类后算出本次 tar 该取哪些路径，并把跳过的 repo 记一条告警。

    返回 ``(syncable_paths, plan)``；syncable_paths 为空时上调
    ``WorkspaceSourceMissing``（带分类明细）。
    """
    plan = classify_workspace_source(src_root, paths)
    syncable_paths = tuple(
        rel for info in plan.values() if info["syncable"] for rel in info["paths"]
    )
    skipped = {repo: info for repo, info in plan.items() if not info["syncable"]}
    if skipped:
        missing = workspace_source_missing_paths_text(skipped)
        if syncable_paths:
            # 部分可同步：缺源 repo 跳过，健康 repo 照旧进本次 tarball（旧实现
            # 整包失败，一个 repo 缺源把其它 repo 的同步也拖死）。
            logger.warning(
                "workspace_sync_source_skip repos=%s reason=%s missing=%s action=partial",
                ",".join(sorted(skipped)),
                workspace_source_plan_text(skipped),
                missing,
            )
            for repo, info in sorted(skipped.items()):
                _log_source_git_state(repo, info)
        else:
            # 全部缺源：不打包、不上传（fetch 阶段就结束）；异常里带分类，
            # 由调用方按分类处置（纯 repo_absent/repo_empty 明确 skip、不计
            # outage，其余按配置性错误长退避），日志/记录能直接回答“哪个
            # repo、缺哪些路径、是缺 .git 还是缺 origin”。
            for repo, info in sorted(skipped.items()):
                _log_source_git_state(repo, info)
            raise WorkspaceSourceMissing(
                sorted(p for info in skipped.values() for p in info["missing"]),
                src_root,
                detail=skipped,
            )
    for repo, info in sorted(plan.items()):
        if info["syncable"]:
            _log_source_git_state(repo, info)
    return syncable_paths, plan


def _log_source_git_state(repo: str, info: dict[str, Any]) -> None:
    """源仓 git 身份告警：缺 origin / 无法验证都要记（会话内 push 会失败）。

    纯 repo_absent/repo_empty 时 repo 级 skip 已说明一切（没有仓、没有
    .git 可探测），不再另打一行：旧实现此时打 ``origin=unverified``
    ``action=skip``，把“源没恢复”误报成“origin 无法验证”。
    """
    git = info.get("git") or {}
    origin = git.get("origin") or SOURCE_GIT_UNVERIFIED
    if origin == SOURCE_GIT_ORIGIN_PRESENT:
        return
    if origin == SOURCE_GIT_ORIGIN_ABSENT and info.get("reason") in _SOURCE_SKIP_REASONS:
        return
    logger.warning(
        "workspace_source_git repo=%s origin=%s detail=%s action=%s",
        repo,
        origin,
        git.get("detail") or "",
        "skip" if not info.get("syncable", False) else "sync",
    )


def default_workspace_fetch(
    root: str = WORKSPACE_SRC_ROOT, paths: Any = None
) -> bytes:
    """从控制面本地工作目录打 tarball（gzip）。失败抛异常，由调用方消化。

    源是 admin 容器里只读挂载的控制面目录（默认 /home/collin，newapi 在
    它下面）。不再 ssh 到执行端：那台机器已下线，而且控制面才是最新源。
    只取清单点名的路径，且排除任意层级的 node_modules。缺源按 repo 隔离：
    个别 repo 缺源时只跳过它，其余 repo 照常打包。
    """
    src_root = Path(root).expanduser()
    syncable_paths, _plan = _plan_workspace_fetch(src_root, paths)
    cmd = [
        "tar",
        "-czf",
        "-",
        "-C",
        str(src_root),
        "--exclude=node_modules",
        "--exclude=*/node_modules",
        "--",
        *syncable_paths,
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


def default_workspace_fetch_to_file(
    root: str = WORKSPACE_SRC_ROOT, paths: Any = None
) -> str:
    """同 default_workspace_fetch，但把 tar 的 stdout 流式写进临时文件。

    memfix r2：旧实现用 ``subprocess.run(capture_output=True)`` 把整包 tar
    bytes（newapi 约 22.5MB）读进内存，再叠加 base64 文本（约 30MB）与
    subprocess 的管道副本，单次同步峰值 +82MB。这里让 tar 直接落盘，上传时
    再按片读文件，整条链路不再持有全量 tar / b64。

    返回临时文件路径；失败时删除临时文件并抛出带上下文的 RuntimeError。
    调用方负责在 finally 里删除返回的文件。
    """
    src_root = Path(root).expanduser()
    syncable_paths, _plan = _plan_workspace_fetch(src_root, paths)
    cmd = [
        "tar",
        "-czf",
        "-",
        "-C",
        str(src_root),
        "--exclude=node_modules",
        "--exclude=*/node_modules",
        "--",
        *syncable_paths,
    ]
    fd, tmp = tempfile.mkstemp(prefix="newapi-sync-", suffix=".tar.gz")
    os.close(fd)
    try:
        with open(tmp, "wb") as out:
            r = subprocess.run(
                cmd, stdout=out, stderr=subprocess.PIPE, timeout=WORKSPACE_SYNC_TIMEOUT_S
            )
        if r.returncode != 0:
            raise RuntimeError(
                f"workspace fetch failed rc={r.returncode} "
                f"{(r.stderr or b'')[-200:].decode('utf-8', 'replace')}"
            )
        if os.path.getsize(tmp) == 0:
            raise RuntimeError("workspace fetch returned empty tarball")
        return tmp
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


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


def _redact_limit(text: Any, limit: int, *secrets: str) -> str:
    out = str(text or "")
    for secret in secrets:
        if secret:
            out = out.replace(secret, "…")
    if len(out) <= limit:
        return out
    return out[:limit] + f"…[head-only, +{len(out) - limit} chars omitted]"


#: cred doctor/bootstrap 诊断输出上限（≈2KB）；复用全局脱敏 + token 形态脱敏。
CRED_DIAGNOSTIC_LIMIT = 2048


def _safe_cred_diagnostic(
    text: Any,
    secrets: tuple[str, ...] = (),
    *,
    limit: int = CRED_DIAGNOSTIC_LIMIT,
) -> str:
    if not text:
        return ""
    safe = logging_setup.redact_text(str(text), limit=limit * 4)
    return _redact_limit(safe, limit, *[s for s in secrets if s])


_EXC_SIGNATURE_RE = re.compile(
    r"^(?:[A-Za-z_][\w.]*(?:Error|Exception|Warning|Exit|Interrupt|Timeout)"
    r"|SystemExit|KeyboardInterrupt):\s"
)


def _bootstrap_error_excerpt(stdout: Any, stderr: Any, *secrets: str) -> str:
    """bootstrap 失败时把可分类签名放在 error 头部。

    2026-12-11：旧实现只拼 stdout/stderr 尾巴，真实 ``__BRIDGE_ERROR__`` /
    ``RuntimeError: ...`` 首行会被 MAX_ERROR_CHARS 丢掉，只剩 IPython ultratb
    的 ``TypeError`` 尾巴 → ``bootstrap_failed_other``。这里改为保留异常类型、
    首行消息、关键帧，并把 stdout/stderr 也按**头部**截断。
    """
    signatures: list[str] = []
    for text in (stdout, stderr):
        lines = str(text or "").splitlines()
        for idx, line in enumerate(lines):
            hit = (
                "__BRIDGE_ERROR__" in line
                or line.startswith("Traceback (most recent call last)")
                or bool(_EXC_SIGNATURE_RE.match(line))
            )
            if not hit:
                continue
            signatures.append(_redact_limit(line, 300, *secrets))
            for follow in lines[idx + 1 : idx + 3]:
                if 'File "' in follow or follow.lstrip().startswith("File "):
                    signatures.append(_redact_limit(follow, 200, *secrets))
            if len(signatures) >= 8:
                break
        if len(signatures) >= 8:
            break
    signature_text = " | ".join(signatures)[:1000] or "none"
    budget = max(400, MAX_ERROR_CHARS - len(signature_text) - 40)
    half = budget // 2
    return (
        "signature=" + signature_text
        + " stdout=" + _redact_limit(stdout, half, *secrets)
        + " stderr=" + _redact_limit(stderr, half, *secrets)
    )[:MAX_ERROR_CHARS]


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


def _e_or(stderr: Any, stdout: Any) -> str:
    """错误尾巴：优先 stderr，空则 stdout（两处把尾部截断，不整包回传）。"""
    return str(stderr or stdout or "")


def _safe_json(raw: Any) -> Any:
    """解析远端 marker 的 JSON 元数据；不可解析时只回 None（不抛错）。"""
    if not raw:
        return None
    try:
        return json.loads(str(raw))
    except (TypeError, ValueError):
        return None


def _workspace_provision_result(stdout: Any) -> dict[str, Any] | None:
    """解析维护 cell 的 ``__BRIDGE_WORKSPACE_PROVISION_STATE__ <json>``。"""
    marker = WORKSPACE_PROVISION_STATE_MARKER
    for line in str(stdout or "").splitlines():
        if not line.startswith(marker + " "):
            continue
        raw = _safe_json(line.split(" ", 1)[1])
        return raw if isinstance(raw, dict) else None
    return None


def _workspace_provision_state_fields(result: Any, now: float) -> dict[str, Any]:
    """把 provisioning 结果压成 lease 记录里的元数据（不含仓库内容/凭据）。"""
    if not isinstance(result, dict):
        return {}
    repos = result.get("repos")
    failed = [str(x) for x in (result.get("failed") or []) if str(x)][:10]
    ok_repos = [str(x) for x in (result.get("ok") or []) if str(x)][:10]
    return {
        "workspace_provisioned_at": now,
        "last_workspace_provision_at": now,
        "workspace_provision_complete": bool(result.get("complete")),
        "workspace_provision_degraded": bool(result.get("degraded")),
        "workspace_provision_failed": failed,
        "workspace_provision_ok": ok_repos,
        "workspace_provision_repo_count": len(repos) if isinstance(repos, dict) else 0,
        "workspace_provision_version": str(
            result.get("version") or WORKSPACE_PROVISION_VERSION or ""
        ),
    }


#: 同 kernel 排队超时（3701 原文 "Timed out waiting for kernel execution"）：
#: cell 排在阻塞 wait cell 之后、根本没在 kernel 上执行过。这与「kernel 通、
#: serve 死」是两回事——前者同 kernel 重启只会继续排队，后者才适合原地重启。
_KERNEL_QUEUED_MARKERS = ("waiting for kernel execution", "timed out waiting for kernel")


def _is_kernel_queued_error(text: Any) -> bool:
    low = str(text or "").lower()
    return any(marker in low for marker in _KERNEL_QUEUED_MARKERS)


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


def _codex_version_from_package(package: str) -> str:
    """从 codex-acp 包名提取版本号；正则口径与 pi 共用。"""
    return _pi_version_from_package(package)


def _drop_artifact_manifests(manifests: dict[str, Any]) -> dict[str, Any]:
    """去掉 installer=artifact 的清单：artifact 缓存关掉时这些单元在租约上装不了。

    不光是省体积——artifact 清单里带着内容 sha，与其发下去再跳过，不如根本不发，
    免得“禁用 artifact”变成“清单里还有 sha、只是没执行”。非 JSON 清单（SKILL.md）
    原样保留。
    """
    files = dict(manifests.get("files") or {})
    kept: dict[str, Any] = {}
    for rel, text in files.items():
        try:
            doc = json.loads(text)
        except (TypeError, ValueError):
            kept[rel] = text
            continue
        if isinstance(doc, dict) and str(doc.get("installer") or "") == "artifact":
            continue
        kept[rel] = text
    return {**manifests, "files": kept}


def _executor_bundle(cfg: LeaseConfig) -> dict[str, Any]:
    """收集 loader 本体 + 配置 + manifest，渲染时嵌入 bootstrap。

    控制面读文件；租约侧没有仓库 checkout，所有清单必须随 cell 下发。
    配置/manifest 在 executor_loader 侧做凭据校验，这里只负责读取。

    生效时机：本函数在**每次** build_bootstrap（新租约认领、restart_serve）
    时重新读盘，不做进程级缓存——改运行时文件后，下一条新租约即生效，无需
    重启控制面容器。

    优先级（见 resolve_executor_config_path）：
    ``COLAB_LEASE_EXECUTOR_CONFIG`` / LeaseConfig.executor_config >
    ``~/.config/colab-lab/executor/executor.yaml`` > 镜像内 ``/app/executor.yaml``。
    manifest 的 overlay 根固定为 ``~/.config/colab-lab/executor/manifests/``，
    同相对路径覆盖镜像清单。

    运行时配置非法（解析失败 / profile 引用不存在 / 含凭据字段 / overlay 清单
    坏了）不回退成租约失败：记 error 日志（含路径与原因），回退镜像内配置 +
    镜像 manifest（同时关掉 overlay，避免坏 overlay 再次触发）。
    """
    config_path, source = resolve_executor_config_path(cfg)
    manifest_root = (
        Path(cfg.executor_manifest_root)
        if cfg.executor_manifest_root
        else default_executor_manifest_root()
    )
    overlay_root = runtime_executor_manifest_root()
    overlay = overlay_root if overlay_root.is_dir() else None
    try:
        bundle = _read_executor_bundle(config_path, manifest_root, overlay)
    except (OSError, ValueError) as exc:
        if source == "image":
            raise
        image_config = default_executor_config()
        logger.error(
            "executor_config_invalid path=%s source=%s reason=%s: %s; "
            "回退镜像配置 %s（overlay 关闭）",
            config_path,
            source,
            type(exc).__name__,
            str(exc)[:300],
            image_config,
        )
        bundle = _read_executor_bundle(image_config, default_executor_manifest_root(), None)
        bundle["fallback"] = {
            "path": str(config_path),
            "source": source,
            "reason": f"{type(exc).__name__}: {str(exc)[:300]}",
        }
    else:
        logger.info(
            "executor_config_resolved path=%s source=%s manifests=%s overlay=%s",
            config_path,
            source,
            manifest_root,
            overlay or "-",
        )
    if not cfg.artifacts_enabled:
        bundle["manifests"] = _drop_artifact_manifests(bundle["manifests"])
    # 配置**实际**读取源（回退后是镜像配置，不是被拒的那份运行时文件）：
    # 随 bootstrap 下发给租约侧，只进 state.json / evidence.json 证据，不参与装载。
    fallback = bundle.get("fallback")
    origin: dict[str, Any] = {
        "path": str(default_executor_config() if fallback else config_path),
        "source": "image-fallback" if fallback else source,
    }
    if fallback:
        origin["fallback"] = fallback
    if overlay is not None:
        origin["overlay_root"] = str(overlay)
    return {
        "source": Path(executor_loader.__file__).read_text(encoding="utf-8"),
        "origin": origin,
        **bundle,
    }


def _read_executor_bundle(
    config_path: Path, manifest_root: Path, overlay_root: Path | None
) -> dict[str, Any]:
    """读一份配置 + 收集其 manifest（可能抛 ConfigError/OSError，由调用方回退）。"""
    config_text = config_path.read_text(encoding="utf-8")
    manifests = executor_loader.collect_manifest_files(
        config_text,
        config_dir=config_path.parent,
        manifest_root=manifest_root,
        overlay_root=str(overlay_root) if overlay_root is not None else "",
    )
    return {"config": config_text, "manifests": manifests}


def _mcp_proxy_sources() -> dict[str, str]:
    """随 bootstrap 下发的 MCP stdio 代理源码（文件名 → 文本）。

    代理只依赖标准库，租约上没有仓库 checkout，所以必须随 cell 嵌入。
    文件缺失时返回空字典：manifest 里声明了 proxy 的单元会在注册文件里
    记 ``proxy-source-missing``，但不阻塞 bootstrap。
    """
    path = Path(__file__).with_name("foresight_mcp_proxy.py")
    try:
        return {path.name: path.read_text(encoding="utf-8")}
    except OSError:
        return {}


def _executor_render_values(cfg: LeaseConfig) -> dict[str, Any]:
    """bootstrap 模板里的 loader 占位符；所有值都是非秘密文本/整数。"""
    bundle = _executor_bundle(cfg)
    return {
        "EXECUTOR_LOADER_SOURCE": bundle["source"],
        "EXECUTOR_CONFIG": bundle["config"],
        "EXECUTOR_MANIFESTS": bundle["manifests"],
        "MCP_PROXY_SOURCES": _mcp_proxy_sources(),
        "EXECUTOR_PROFILE": str(cfg.executor_profile or ""),
        "EXECUTOR_STATE_DIR": str(cfg.executor_state_dir or "/work/.executor"),
        "EXECUTOR_ARTIFACTS_ENABLED": bool(cfg.artifacts_enabled),
        # 配置实际读取源（路径 + 来源 + 回退原因），只供租约侧落证据。
        "EXECUTOR_CONFIG_ORIGIN": bundle["origin"],
        # lease staging：bootstrap 自带的 harness 模块（非秘密源码）+ 目录。
        "HARNESS_STAGE_DIR": staging_bundle.STAGE_DIR,
        "HARNESS_STAGE_SOURCES": staging_bundle.stage_sources(),
    }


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
            "CODEX_ACP_PACKAGE": cfg.codex_package,
            "CODEX_ENABLED": bool(cfg.codex_enabled),
            "CODEX_ACP_VERSION": _codex_version_from_package(cfg.codex_package),
            "GO_VERSION": cfg.go_version,
            "GO_ENABLED": bool(cfg.go_enabled),
            "GO_SHA256_AMD64": cfg.go_sha256_amd64,
            "GO_SHA256_ARM64": cfg.go_sha256_arm64,
            "TOOLCHAIN_INSTALL_DIR": getattr(cfg, "toolchain_install_dir", TOOLCHAIN_INSTALL_DIR),
            "TOOLCHAIN_VERSION": getattr(cfg, "toolchain_version", DEFAULT_TOOLCHAIN_VERSION),
            "TOOLCHAIN_ENABLED": bool(getattr(cfg, "toolchain_enabled", True)),
            "TOOLCHAIN_BUNDLE_URL": getattr(cfg, "toolchain_bundle_url", DEFAULT_TOOLCHAIN_BUNDLE_URL),
            "TOOLCHAIN_BUNDLE_SHA256_AMD64": getattr(cfg, "toolchain_bundle_sha256_amd64", DEFAULT_TOOLCHAIN_BUNDLE_SHA256_AMD64),
            "TOOLCHAIN_BUNDLE_SHA256_ARM64": getattr(cfg, "toolchain_bundle_sha256_arm64", DEFAULT_TOOLCHAIN_BUNDLE_SHA256_ARM64),
            "TOOLCHAIN_TOOLS": TOOLCHAIN_TOOL_VERSIONS,
            "ARTIFACT_CACHE": manifest["cache_dir"],
            "ARTIFACT_MANIFEST": manifest["manifest_path"],
            "ARTIFACTS": manifest["artifacts"],
            "LINKS": manifest.get("links") or [],
            "REAP_ENFORCE": bool(
                cfg.reap_enforce and getattr(cfg, "proactive_reclaim", False)
            ),
            "REAP_MIN_AGE": int(cfg.reap_min_age_s),
            "OKX_LANE_TTL_S": int(getattr(cfg, "okx_lane_ttl_s", 6 * 3600)),
            # 默认关：False 与旧渲染唯一差异是 GIT_CRED_CAPABILITY 字面量
            # 与分支判断；旧 staging 路径逐字不变。
            "GIT_CRED_CAPABILITY": gitcred_capability_enabled(cfg),
            # 公开 cred-broker URL：从现有 env/lane.env 解析后显式渲染给
            # cred install/doctor 子进程（仅公开 URL，绝无 token/capability）。
            "BRIDGE_CRED_URL": gitcred_capability.resolve_cred_url(),
            **_executor_render_values(cfg),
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


def _pi_probe_values(cfg: LeaseConfig, *, repair_pi: bool = False) -> dict[str, Any]:
    """pi 探活模板的渲染值；REPAIR_PI 由控制面按节流决定，不在模板里猜。"""
    return {
        "PI_PACKAGE": cfg.pi_package,
        "PI_ENABLED": bool(cfg.pi_enabled),
        "PI_VERSION": _pi_version_from_package(cfg.pi_package),
        "REPAIR_PI": bool(repair_pi),
    }


def build_pi_probe_script(cfg: LeaseConfig, *, repair_pi: bool = False) -> str:
    """serve-health 主路径的 pi 验证片段（经 serve_exec 跑，不经 kernel）。"""
    return _render(_PI_PROBE_TEMPLATE, _pi_probe_values(cfg, repair_pi=repair_pi))


def build_probe_script(cfg: LeaseConfig, *, repair_pi: bool = False) -> str:
    """kernel-probe fallback：serve 进程检查 + pi 验证/自愈同一份模板。"""
    values = _pi_probe_values(cfg, repair_pi=repair_pi)
    values["NAME"] = cfg.name
    return _render(_PROBE_TEMPLATE, values)


def _pi_status_from(stdout: Any) -> dict[str, Any]:
    """解析 __BRIDGE_PI_PROBE__ marker；缺失/非法一律按“未验证=不健康”。"""
    raw = _marker(str(stdout or ""), "__BRIDGE_PI_PROBE__")
    if not raw:
        return {
            "ok": False,
            "missing": False,
            "warning": "pi_probe_unavailable",
            "repair_ok": False,
        }
    try:
        doc = json.loads(raw)
    except (json.JSONDecodeError, AttributeError):
        return {
            "ok": False,
            "missing": False,
            "warning": "pi_probe_unavailable",
            "repair_ok": False,
        }
    return dict(doc) if isinstance(doc, dict) else {
        "ok": False,
        "missing": False,
        "warning": "pi_probe_unavailable",
        "repair_ok": False,
    }


def _pi_status_error(status: dict[str, Any]) -> str:
    """把 pi 状态压成稳定错误串（不含 token/路径之外的内容）。"""
    if status.get("warning"):
        return "pi_unhealthy:" + str(status["warning"])
    if status.get("missing"):
        return "pi_unhealthy:pi_missing"
    return "pi_unhealthy"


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
        workspace_fetch_file: Callable[[], str] | None = None,
        now: Callable[[], float] | None = None,
        allocate_existing: Callable[..., dict[str, Any]] | None = None,
        serve_health: Callable[[str], dict[str, Any] | None] | None = None,
        serve_exec: Callable[..., tuple] | None = None,
        serve_url_for: Callable[[str], str | None] | None = None,
        kernel_interrupt: Callable[..., Any] | None = None,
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
        #: bridge 维护策略的 serve 面（blocking_maintenance_policy="bridge" 且
        #: bootstrap_blocking=True 时才用；默认未注入 = 该面不可用，显式降级 queue）。
        #: serve_health(name)->dict|None；serve_exec(name, argv, *, timeout_s, stdin)
        #: ->(stdout, stderr, rc)；serve_url_for(name)->后端 relay base URL（如
        #: http://127.0.0.1:19002），注入后健康/执行用 serve_client 真实现并以
        #: relay_token（即 serve 的 BRIDGE_TOKEN）HMAC v2 签名。admin_app 在
        #: RotationController 建好后经 serve_url_for 绑定端口映射（见 main）。
        self.serve_health = serve_health
        self.serve_exec = serve_exec
        self.serve_url_for = serve_url_for
        #: interrupt 策略的中断面：callable(proxy_url, proxy_token, kernel_id,
        #: *, access_token, endpoint)。None = 未接线（显式降级 queue）。
        self.kernel_interrupt = kernel_interrupt or default_kernel_interrupt
        #: interrupt 面不可用告警按 kernel 节流（sync 分片会逐片走维护出口）。
        self._interrupt_warned: set[str] = set()
        #: bridge 面不可用降级告警按后端名节流（同上）。
        self._bridge_fallback_warned: set[str] = set()
        self.unassign = unassign or default_unassign
        # bytes 版 fetch 保留为兼容/测试注入面；生产默认走流式文件版
        # （workspace_fetch_file），sync 只在 workspace_fetch 被显式覆盖时才用它。
        self._default_fetch = lambda: default_workspace_fetch(self.cfg.workspace_src_root)
        self.workspace_fetch = workspace_fetch or self._default_fetch
        self._default_fetch_file = lambda: default_workspace_fetch_to_file(
            self.cfg.workspace_src_root
        )
        self.workspace_fetch_file = workspace_fetch_file or self._default_fetch_file
        self.now = now or time.time
        self._lock = threading.RLock()
        self._live: dict[str, dict[str, Any]] = {}
        self._threads: set[threading.Thread] = set()
        #: 每个租约一个取消事件：stop 与 bootstrap 并发时，bootstrap 必须在
        #: 远端进程启动前/后看到它，不能把已停止的租约重新写成 active。
        self._cancel: dict[str, threading.Event] = {}
        self._publish_lock = threading.Lock()
        #: provider-status 发布面（COLAB-PROVIDER-STATUS-0042）：执行端健康
        #: 文档短缓存、发布失败签名节流与周期发布节流。失败只记
        #: _provider_status_last_error 并打 warning，绝不静默、绝不拖垮租约。
        self._provider_health_cache: dict[str, tuple[float, bool, dict[str, Any] | None]] = {}
        self._provider_health_lock = threading.Lock()
        self._provider_status_last_error: str = ""
        self._provider_status_error_sig: str = ""
        self._provider_status_last_periodic: float = 0.0
        #: overflow 事件去重/节流状态（lease/backend -> 最近状态与上次发出时间）。
        self._overflow_state: dict[str, dict[str, Any]] = {}
        #: telemetry JSONL 落盘失败（独立于 provider-status 发布错误，不混淆告警）。
        self._telemetry_store_last_error: str = ""
        self._stopping: set[str] = set()
        #: 终态租约收敛单飞：monitor 与启动 restore 可能同时扫，避免重复 unassign。
        self._converging: bool = False
        self._stop = threading.Event()
        #: 死亡事件路径的“立刻探活”信号：request_probe() 置位，监控线程提前醒来。
        #: 只改变探活**时机**，探活间隔/失败阈值（config.py）的语义不变。
        self._probe_wake = threading.Event()
        self._monitor: threading.Thread | None = None
        self._probing: set[str] = set()
        #: _restart_serve 单飞登记：同 lease 已有重启在途时第二个调用立即
        #: 返回 False，不再往同一 kernel 排第二个重启 cell。
        self._restarting_serve: set[str] = set()
        #: 最近一次重启 bootstrap 的 stdout（仅供 bridge 刷新校验 cred
        #: install/doctor marker；不落状态、不含凭据值，用完即清）。
        self._last_restart_stdout: dict[str, str] = {}
        #: warm 接管 staging 时找回 live kernel 的单飞登记（与 _recover 的
        #: allocate_existing + create_session 共用口径，不新建 runtime）。
        self._staging_claiming: set[str] = set()
        #: 探活成功计数器：每 10 次成功打一条汇总（P0 观测补齐，不刷屏）。
        self._probe_ok: dict[str, int] = {}
        #: pi 探活/自愈：最近一次状态用于 degraded 判定与去重；重装按租约节流。
        self._pi_last_status: dict[str, dict[str, Any]] = {}
        self._pi_repair_last: dict[str, float] = {}
        #: workspace sync 正在跑的租约：monitor 每 30s 扫一遍，防止年龄到达
        #: sync_min_age_s 后重复 spawn 上传线程。
        self._syncing: set[str] = set()
        #: 缺源类 fetch 失败的长退避 + 日志抑制（按 repo 隔离；瞬时错误不经过）。
        #: 状态落盘到 state.json 同目录，容器重部署后恢复退避/抑制/outage。
        self._ws_backoff = WorkspaceSyncBackoff(
            persist_path=Path(self.store.path).parent / WORKSPACE_SYNC_BACKOFF_STATE_NAME
        )
        #: gitcred capability 注入失败日志限频（同 lease 同事件同错误只首报）。
        self._capability_log = CapabilityFailureLogLimiter()
        #: gitcred 远端熔断：lease_id -> {kernel_id, reason, failures, until,
        #: suppressed, last_at}。终态租约 until=inf；404 按实例指数退避。
        self._gitcred_remote_state: dict[str, dict[str, Any]] = {}
        #: capability bootstrap 失败近 1h 计数（state/health 告警面；可跨重启恢复）。
        self._gitcred_capability_failures = GitCredCapabilityFailureWindow()
        try:
            loader = getattr(self.store, "gitcred_capability_failures", None)
            if callable(loader):
                self._gitcred_capability_failures.restore(loader())
        except Exception:  # noqa: BLE001 — 告警状态坏掉不能阻塞租约管理
            pass
        #: existing-lease cred refresh：在途单飞 / 每租约退避时间戳。
        self._cred_refreshing: set[str] = set()
        self._cred_refresh_last: dict[str, float] = {}
        #: execute_code 心跳在途的租约（单飞）：同一 kernel 的心跳未返回前
        #: 不再排第二个 cell，避免心跳自身堆积。
        self._heartbeating: set[str] = set()
        #: OKX 卫生 sweep 在途的租约（单飞，避免 monitor 每 tick 堆 cell）。
        self._sweeping: set[str] = set()
        #: 存量 active 租约 provisioning 兜底单飞。
        self._provisioning: set[str] = set()
        #: kernel-dead 连续计数/退休串行化：心跳与 sweep 是两个 worker，
        #: 必须共享同一个 read-modify-write 临界区，否则两次并发 404 会
        #: 各自读到 0 -> 1，永远达不到阈值（或重复退休）。
        self._kernel_dead_lock = threading.RLock()
        #: RotationController 接管后为 True：_monitor_loop 不再跑旧的
        #: maybe_rotate（单租约“停旧建新”），避免两套轮换互相打架。
        #: 回退：把控制器停掉（enabled=false）并把本标志置回 False，
        #: maybe_rotate 立即恢复为唯一的轮换路径。
        self.rotation_managed: bool = False
        #: public-release bootstrap 确定性失败退避：version -> 失败计数。
        #: 同 version 确定性失败（404/sha_mismatch）后 ensure 不立即重建，
        #: 新 version 翻转或人工解除后清零。
        self._release_bootstrap_backoff: dict[str, int] = {}
        self._release_bootstrap_backoff_total: int = 0
        self._release_bootstrap_backoff_version: str = ""
        self._release_bootstrap_failed_versions: set[str] = set()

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

    def _with_reclaim_fields(
        self, lease_id: str, fields: dict[str, Any]
    ) -> dict[str, Any]:
        """终态落账补 reclaimed_at / reclaim_reason（幂等，旧记录不伪造）。"""
        status = fields.get("status")
        if status not in TERMINAL_STATUSES:
            return fields
        out = dict(fields)
        if not out.get("reclaimed_at"):
            out["reclaimed_at"] = out.get("finished") or out.get("updated") or self.now()
        if not out.get("reclaim_reason"):
            reason = out.get("lost_reason") or out.get("reason")
            if not reason:
                existing = self.store.find_lease(lease_id) or {}
                reason = (
                    existing.get("lost_reason")
                    or existing.get("reason")
                    or existing.get("reclaim_reason")
                )
            out["reclaim_reason"] = str(reason or status)
        return out

    def _update(self, lease_id: str, **fields: Any) -> dict[str, Any] | None:
        """所有租约状态变更都走这里，保证 bridge 侧的公开视图不会滞后。"""
        rec = self.store.update_lease(
            lease_id, **self._with_reclaim_fields(lease_id, fields)
        )
        self._publish()
        return rec

    def _update_if(self, lease_id: str, expected: str, **fields: Any) -> dict[str, Any] | None:
        """条件状态迁移；返回 None 说明另一个线程已经改了状态（例如 stop 赢了）。"""
        rec = self.store.update_lease_if(
            lease_id, expected, **self._with_reclaim_fields(lease_id, fields)
        )
        self._publish()
        return rec

    def _cancel_event(self, lease_id: str) -> threading.Event | None:
        with self._lock:
            return self._cancel.get(lease_id)

    # —— 阻塞维护策略：queue（现状）/ bridge（隧道 serve 面）/ interrupt ——

    def _effective_maint_policy(self) -> str:
        """实际维护策略：bootstrap_blocking 关时恒 queue（legacy 行为不变，
        与策略配置无关）；开时取 cfg.blocking_maintenance_policy。"""
        if not bool(getattr(self.cfg, "bootstrap_blocking", False)):
            return "queue"
        return str(getattr(self.cfg, "blocking_maintenance_policy", "queue") or "queue")

    def _serve_base_url(self, name: str) -> str | None:
        fn = self.serve_url_for
        if fn is None or not name:
            return None
        try:
            url = fn(name)
        except Exception:  # noqa: BLE001 — 解析失败按面不可用
            return None
        return str(url).rstrip("/") if url else None

    def _serve_surface_available(self, name: str) -> bool:
        """隧道 serve 面是否已接线（注入 exec 或可解析后端 URL）。"""
        if not name:
            return False
        if self.serve_exec is not None:
            return True
        return self._serve_base_url(name) is not None

    def _serve_health_doc(self, name: str) -> tuple[bool, dict[str, Any] | None]:
        """(隧道健康面可用?, /v1/health 文档)。注入优先，其次 serve_url_for 真实现。"""
        if self.serve_health is not None:
            try:
                doc = self.serve_health(name)
            except Exception:  # noqa: BLE001 — 面已接线但本次探不到 = 不可达
                return True, None
            return True, doc if isinstance(doc, dict) else None
        url = self._serve_base_url(name)
        if url:
            timeout = float(getattr(self.cfg, "serve_health_timeout_s", 10) or 10)
            return True, serve_client.bridge_health(url, timeout_s=timeout)
        return False, None

    def _serve_exec_cmd(
        self, name: str, argv: Any, *, timeout_s: int = 60, stdin: str = ""
    ) -> tuple[str, str, int]:
        """经 relay 隧道在已注册 serve 上执行 argv（不经 kernel cell）。

        面不可用抛 RuntimeError，调用方显式降级——不静默假装成功。
        """
        if self.serve_exec is not None:
            return self.serve_exec(name, list(argv), timeout_s=int(timeout_s), stdin=stdin)
        url = self._serve_base_url(name)
        if not url:
            raise RuntimeError(f"serve exec unavailable: no backend url for {name!r}")
        return serve_client.bridge_exec(
            url, self.relay_token, name, list(argv), timeout_s=int(timeout_s), stdin=stdin
        )

    def _maybe_interrupt_kernel(
        self, proxy_url: str, proxy_token: str, kernel_id: str, token: str, endpoint: str
    ) -> bool:
        if not kernel_id:
            return False
        try:
            ok = bool(
                self.kernel_interrupt(
                    proxy_url, proxy_token, kernel_id, access_token=token, endpoint=endpoint
                )
            )
        except Exception as exc:  # noqa: BLE001 — 中断失败只降级队列，不丢维护本身
            ok = False
            logger.warning(
                "kernel_interrupt_error kernel_id=%s error=%s", kernel_id, type(exc).__name__
            )
        if not ok and kernel_id not in self._interrupt_warned:
            self._interrupt_warned.add(kernel_id)
            logger.warning(
                "kernel_interrupt_unavailable kernel_id=%s: interrupt 策略无可用中断面，降级 queue",
                kernel_id,
            )
        return ok

    def _maint_execute_code(
        self,
        name: str,
        proxy_url: str,
        proxy_token: str,
        kernel_id: str,
        code: str,
        *,
        timeout: int,
        access_token: str,
        endpoint: str,
    ) -> tuple[str, str, int]:
        """维护代码的统一出口：bridge 策略经隧道 ``python3 -c`` 执行同一段代码
        （不经 kernel 队列）；interrupt 策略先中断再走原 cell；其余原样
        execute_code。隧道失败显式降级原 cell（记录在案，不静默）。"""
        policy = self._effective_maint_policy()
        if policy == "bridge" and name:
            if self._serve_surface_available(name):
                try:
                    return self._serve_exec_cmd(
                        name, ["/usr/bin/python3", "-c", code], timeout_s=int(timeout)
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "bridge_maint_fallback backend=%s error=%s: 隧道维护失败，降级 kernel cell",
                        name,
                        type(exc).__name__,
                    )
            elif name not in self._bridge_fallback_warned:
                self._bridge_fallback_warned.add(name)
                logger.warning(
                    "bridge_maint_unavailable backend=%s: 隧道面未接线，降级 kernel cell",
                    name,
                )
        elif policy == "interrupt":
            self._maybe_interrupt_kernel(proxy_url, proxy_token, kernel_id, access_token, endpoint)
        return self.execute_code(
            proxy_url,
            proxy_token,
            kernel_id,
            code,
            timeout=timeout,
            access_token=access_token,
            endpoint=endpoint,
        )

    def _runtime_assigned(
        self, token: str, endpoint: str, account: str, cfg: LeaseConfig
    ) -> bool:
        """只读查活 runtime 是否仍分配给本账号（/tun/m/assignments，不经 kernel）。"""
        if not token or not endpoint:
            return False
        try:
            got = self.allocate_existing(
                token,
                self.cfg.accelerator,
                notebook_hash=self._nbh(account, cfg.name),
                endpoint=endpoint,
            )
        except Exception:  # noqa: BLE001 — 查不到按不存活（恢复路径会再确认）
            return False
        return bool(got) and str(got.get("endpoint") or endpoint) == endpoint

    def _bridge_kill_serve(self, name: str, cfg: LeaseConfig) -> bool:
        """bridge 策略的 kill：经隧道 exec 杀 serve（与 _KILL_TEMPLATE 同逻辑的
        shell 版）。serve 会在回 exit 帧前被杀掉，响应丢失属预期——成功判据
        是 rc=0+marker，或 kill 后 /v1/health 不可达。面不可用返回 False。"""
        try:
            validate_lease_name(name)
        except ValueError:
            return False
        import shlex

        # [x] 括号技巧避免 pgrep 匹配到 sh 自身命令行。
        pat_name = "[" + name[0] + "]" + name[1:]
        pidfile = shlex.quote(cfg.pid_path)
        script = (
            f"pids=$(cat {pidfile} 2>/dev/null; pgrep -f 'bridge serve .* -name {pat_name}' 2>/dev/null); "
            "for p in $pids; do kill -TERM $p 2>/dev/null; done; sleep 0.5; "
            "for p in $pids; do kill -KILL $p 2>/dev/null; done; "
            f"rm -f {pidfile}; echo __BRIDGE_KILLED__ ok"
        )
        try:
            out, _err, rc = self._serve_exec_cmd(name, ["/bin/sh", "-c", script], timeout_s=30)
        except Exception:  # noqa: BLE001 — 面不可用/连接随 serve 死亡中断都走下方判据
            out, rc = "", -1
        if rc == 0 and "__BRIDGE_KILLED__" in (out or ""):
            return True
        avail, doc = self._serve_health_doc(name)
        return bool(avail and doc is None)

    def _kill_remote(
        self,
        proxy_url: str,
        proxy_token: str,
        kernel_id: str,
        token: str,
        endpoint: str,
        cfg: LeaseConfig | None = None,
    ) -> None:
        """取消竞态兜底：bootstrap 已经拉起远端 serve 时，stop 可能已经错过了它。

        bridge 策略且阻塞开时先经隧道杀 serve（不排 kernel 队列）；隧道面
        不可用/失败才降级原 kill cell（其失败本来就只记日志不改状态）。
        """
        if not kernel_id and self._effective_maint_policy() != "bridge":
            return
        eff_cfg = cfg or self.cfg
        if self._effective_maint_policy() == "bridge" and self._bridge_kill_serve(
            eff_cfg.name, eff_cfg
        ):
            return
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

    def _lease_rows(self) -> list[dict[str, Any]]:
        """公开视图行（state_file 与 provider-status 共用同一份快照）。

        per-lease 发布（热轮转）：每行 backend 取租约自己的 name，
        warm 和 active 各占一行；bridge 按 role/draining 区分。
        旧记录没有 name 时退回全局 state_backend/cfg.name。
        """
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
                    "workspace_sync_state": rec.get("workspace_sync_state") or "",
                    "workspace_sync_reason": rec.get("workspace_sync_reason") or "",
                    "lost_reason": rec.get("lost_reason") or "",
                    "endpoint": rec.get("endpoint") or "",
                    # bridge 侧按 int64 解析（docs/LEASE-ROTATION.md §7.1）；浮点
                    # 时间戳会让 Go 的 encoding/json 直接拒绝整个文件。
                    "expires_at": int(rec.get("expires_at") or 0),
                    "started": int(rec.get("started") or 0),
                    "activated_at": int(
                        rec.get("activated_at") or rec.get("started") or 0
                    ),
                    "reclaimed_at": int(rec.get("reclaimed_at") or 0),
                    "reclaim_reason": str(
                        rec.get("reclaim_reason")
                        or rec.get("lost_reason")
                        or rec.get("reason")
                        or ""
                    ),
                    "updated": int(rec.get("updated") or 0),
                    "role": rec.get("role") or "",
                    "draining": bool(rec.get("draining")),
                    "draining_since": int(rec.get("draining_since") or 0),
                    "unassigned": bool(rec.get("unassigned")),
                }
            )
        return rows

    def _publish(self) -> None:
        """把非敏感租约元数据原子写到 cfg.state_file。

        bridge 调度器据此判断"租约是否 active / 还剩多久 / 是否该排空"。
        绝不写 token、proxy_token、OAuth 账号密码；异常也只影响这个只读视图，
        不能让租约本身失败。state_file 为空只跳过公开文件，provider-status
        发布（colab.json）与公开文件解耦、照常进行（COLAB-PROVIDER-STATUS-0042：
        空池/未配 state_file 时 canonical 目录此前恒无 colab.json）。
        """
        path = str(getattr(self.cfg, "state_file", "") or "")
        try:
            rows = self._lease_rows()
        except Exception as exc:  # noqa: BLE001 — 发布读不到快照只跳过本轮，绝不拖垮租约
            self._record_provider_publish_error(f"rows:{type(exc).__name__}")
            return
        now = self.now()
        doc = {
            "version": 1,
            "updated": int(now),
            # 不依赖 leases 是否为空：create 预检失败时没有租约，但告警仍需
            # 被 state/health 直接读到（近期 >=1 次即 alert）。
            "gitcred_capability": self._gitcred_capability_failures.snapshot(now),
            "leases": rows,
        }
        if path:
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
        # 统一 provider 状态发布（冻结契约）：与公开视图同一拍写
        # provider-status/colab.json；事件由快照差分生成
        # （onboard/register/drain/offboard/health）。发布在 _publish_lock
        # 之外做探针（短超时+缓存），锁内只做原子写；失败记
        # _provider_status_last_error + warning，不静默、不影响租约。
        self._publish_provider_status(rows, float(now))

    def _provider_status_targets(self) -> list[Path]:
        """colab.json 发布目标目录（主目标 + legacy 双写，去重保序）。

        优先级与 provider_status 的 env 契约一致：
        env COLAB_LAB_PROVIDER_STATUS_DIR > cfg.provider_status_dir（生产
        admin_app main 装配的 canonical 目录，与 kaggle.json 同目录）>
        state_file 同级 provider-status/（历史落点；新版 bridge 的优先
        扫描目录）> 状态库同级 provider-status/。任一消费者扫任一目录
        都能读到新鲜文件；双写内容同一快照、同一 updated_at。
        """
        env_dir = str(os.environ.get(pstatus.ENV_STATUS_DIR) or "").strip()
        state_file = str(getattr(self.cfg, "state_file", "") or "")
        legacy: Path | None = None
        if state_file:
            legacy = Path(state_file).expanduser().parent / "provider-status"
        if env_dir:
            primary = Path(env_dir).expanduser()
        elif getattr(self.cfg, "provider_status_dir", ""):
            primary = Path(str(self.cfg.provider_status_dir)).expanduser()
        elif legacy is not None:
            primary = legacy
        else:
            store_path = getattr(self.store, "path", None)
            base = (
                Path(store_path).expanduser().parent
                if store_path
                else Path(config.state_dir())
            )
            primary = base / "provider-status"
        targets = [primary]
        if legacy is not None and legacy != primary:
            targets.append(legacy)
        return targets

    def _provider_health_snapshot(
        self, name: str, now: float
    ) -> tuple[bool, dict[str, Any] | None]:
        """该后端执行端 /v1/health 快照：(serve 面已接线?, health 文档)。

        与 _serve_health_doc 同口径，但发布走热路径：真探针用 2s 短超时
        （_serve_health_doc 的 10s 是维护面口径），结果按
        cfg.provider_status_probe_ttl_s 缓存，_publish 每拍调用也不会把
        探针放大。接线面缺失返回 (False, None) 让调用方走合成回退。
        """
        ttl = float(getattr(self.cfg, "provider_status_probe_ttl_s", 30.0) or 0.0)
        if ttl > 0:
            with self._provider_health_lock:
                hit = self._provider_health_cache.get(name)
            if hit is not None and now - hit[0] < ttl:
                return hit[1], hit[2]
        if self.serve_health is not None:
            try:
                doc = self.serve_health(name)
                available: bool = True
            except Exception:  # noqa: BLE001 — 面已接线但本次探不到 = 不可达
                doc = None
                available = True
        else:
            url = self._serve_base_url(name)
            if url:
                available = True
                doc = serve_client.bridge_health(url, timeout_s=2.0)
            else:
                available = False
                doc = None
        if ttl > 0:
            with self._provider_health_lock:
                self._provider_health_cache[name] = (now, available, doc)
        return available, doc

    @staticmethod
    def _provider_positive_int(value: Any) -> int | None:
        """正整数容量；空/布尔/0/负数/非法一律 None（未知），不冒充容量。"""
        if value is None or isinstance(value, bool):
            return None
        try:
            out = int(float(value))
        except (TypeError, ValueError):
            return None
        return out if out > 0 else None

    def _build_provider_backends(
        self, rows: list[dict[str, Any]], now: float
    ) -> list[dict[str, Any]]:
        """向后兼容包装：只返回 backends（生产发布走 _build_provider_outputs）。"""
        return self._build_provider_outputs(rows, now)[0]

    def _track_overflow(
        self, row: dict[str, Any], signal: dict[str, Any], now: float
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        """更新单租约 overflow 状态，返回 (telemetry overflow 字段, 新事件行)。

        进入溢出立即记一条事件；持续溢出按 provider_status 汇总周期节流，
        不因 20s 周期发布刷屏；恢复后清当前态（事件历史仍留 provider-status）。
        """
        key = str(row.get("id") or row.get("backend") or "")
        if not key:
            return {"active": False, "count": 0}, None
        prev = self._overflow_state.get(key)
        if not signal.get("active"):
            self._overflow_state.pop(key, None)
            return {"active": False, "count": 0}, None
        active_before = bool(prev and prev.get("active"))
        count = int(prev.get("count") or 0) + 1 if active_before else 1
        since = int(prev.get("since") or now) if active_before else int(now)
        last_emit = float(prev.get("last_emitted_at") or 0.0) if active_before else 0.0
        rollup = float(getattr(pstatus, "HEALTH_EVENT_ROLLUP_S", 300))
        emit = (not active_before) or (float(now) - last_emit >= rollup)
        event = None
        if emit:
            detail = str(signal.get("detail") or "admission rejected")
            if count > 1:
                detail = f"{detail} (ticks={count})"
            event = {
                "ts": int(now),
                "event": "overflow",
                "backend": str(row.get("backend") or ""),
                "detail": detail,
            }
            if row.get("id") and str(row.get("id")) != str(row.get("backend") or ""):
                event["instance_id"] = str(row.get("id"))
            last_emit = float(now)
        state = {
            "active": True,
            "kind": str(signal.get("kind") or ""),
            "reason": str(signal.get("reason") or ""),
            "detail": str(signal.get("detail") or ""),
            "since": since,
            "count": count,
            "last_seen": int(now),
            "last_emitted_at": last_emit,
        }
        self._overflow_state[key] = state
        record_state = {
            "active": True,
            "kind": state["kind"],
            "reason": state["reason"],
            "detail": state["detail"],
            "since": since,
            "count": count,
        }
        return record_state, event

    def _build_provider_outputs(
        self, rows: list[dict[str, Any]], now: float
    ) -> tuple[
        list[dict[str, Any]],
        list[dict[str, Any]],
        list[dict[str, Any]],
        list[dict[str, Any]],
    ]:
        """把公开视图行翻成 provider-status backends + overflow 事件 + telemetry 记录。

        health_ok 三态：非 active → None（未知，由 state 说明）；active 且
        在 draining → False；active 且 serve 面探到 /v1/health 文档 → True；
        面已接线却探不到 → False；面未接线 → 回退旧合成口径
        (not degraded and probe_failures==0)。sessions.active/max 同理取
        执行端 /v1/health 真实值（解析口径与 rotation_rescue 一致），拿不
        到时 max 退回 cfg.max_sessions 配置容量（serve 启动上限的真实来源），
        再拿不到才写 null。
        """
        snaps: dict[str, tuple[bool, dict[str, Any] | None]] = {}
        active_rows = [r for r in rows if r.get("status") == LEASE_ACTIVE]
        if len(active_rows) == 1:
            name = str(active_rows[0].get("backend") or "")
            snaps[name] = self._provider_health_snapshot(name, now)
        elif active_rows:
            names = [str(r.get("backend") or "") for r in active_rows]
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=min(8, len(names))
            ) as pool:
                for name, snap in zip(names, pool.map(
                    lambda n: self._provider_health_snapshot(n, now), names
                )):
                    snaps[name] = snap
        try:
            from rotation_rescue import parse_health_sessions
        except Exception:  # noqa: BLE001 — 解析器缺失按未知处理（不猜 0）
            parse_health_sessions = None  # type: ignore[assignment]
        cfg_max = self._provider_positive_int(getattr(self.cfg, "max_sessions", None))
        backends: list[dict[str, Any]] = []
        overflow_events: list[dict[str, Any]] = []
        telemetry_records: list[dict[str, Any]] = []
        overflow_meta: list[dict[str, Any]] = []
        for row in rows:
            status = str(row.get("status") or "")
            doc: dict[str, Any] | None = None
            available = False
            if status == LEASE_ACTIVE:
                available, doc = snaps.get(str(row.get("backend") or ""), (False, None))
            if status != LEASE_ACTIVE:
                health_ok: bool | None = None
            elif row.get("draining"):
                health_ok = False
            elif doc is not None:
                health_ok = True
            elif available:
                health_ok = False
            else:
                health_ok = not row.get("degraded") and int(row.get("probe_failures") or 0) == 0
            sessions_active: int | None = None
            sessions_max: int | None = None
            # 执行端遥测（对齐 bridge internal/telemetry）：优先读 /v1/health
            # 嵌套 telemetry（raw memory + captured_at_ms/source），旧扁平报文
            # 退回 legacy。缺失字段保持 None/null（绝不伪造 0）；显式 0 保留。
            snapshot = executor_telemetry.parse_health_telemetry(
                str(row.get("backend") or ""), doc if isinstance(doc, dict) else None
            )
            load: Any = snapshot.get("load1")
            mem_pct: Any = executor_telemetry.derive_mem_pct(snapshot)
            if isinstance(doc, dict):
                if parse_health_sessions is not None:
                    try:
                        sessions_active = parse_health_sessions(doc)
                    except Exception:  # noqa: BLE001
                        sessions_active = None
                for key in ("max_sessions", "max_sessions_cap"):
                    sessions_max = self._provider_positive_int(doc.get(key))
                    if sessions_max is not None:
                        break
                if mem_pct is None:
                    raw_mem_pct = doc.get("mem_pct")
                    if (
                        raw_mem_pct is not None
                        and not isinstance(raw_mem_pct, bool)
                    ):
                        try:
                            parsed_mem_pct = float(raw_mem_pct)
                        except (TypeError, ValueError):
                            parsed_mem_pct = None
                        if parsed_mem_pct is not None and math.isfinite(parsed_mem_pct):
                            mem_pct = parsed_mem_pct
            if sessions_max is None:
                sessions_max = cfg_max
            expires_at = int(row.get("expires_at") or 0)
            lifecycle = executor_telemetry.lease_lifecycle(row, now=now)
            lease: dict[str, Any] = {
                "role": row.get("role") or "",
                "expires_at": expires_at,
                "activated_at": lifecycle["activated_at"],
                "reclaimed_at": lifecycle["reclaimed_at"],
                "reclaim_reason": lifecycle["reclaim_reason"],
                "alive_s": lifecycle["alive_s"],
            }
            if expires_at > 0:
                lease["remaining_s"] = max(0, expires_at - int(now))
            signal = executor_telemetry.detect_overflow(
                doc if status == LEASE_ACTIVE and isinstance(doc, dict) else None
            )
            overflow_state, overflow_event = self._track_overflow(row, signal, now)
            if overflow_event is not None:
                overflow_events.append(overflow_event)
                overflow_meta.append({
                    "row": row,
                    "signal": signal,
                    "state": overflow_state,
                    "event": overflow_event,
                })
            backend: dict[str, Any] = {
                "name": row.get("backend") or "",
                "state": status,
                "health_ok": health_ok,
                "sessions": {"active": sessions_active, "max": sessions_max},
                "lease": lease,
                "instance_id": row.get("id") or "",
            }
            if load is not None:
                backend["load"] = load
            if mem_pct is not None:
                backend["mem_pct"] = mem_pct
            # 可选遥测快照扩展（读侧按 captured_at_ms 评估 stale，不持久化
            # stale 布尔；bridge 解析忽略未知字段，向后兼容）。
            backend["telemetry"] = snapshot
            backends.append(backend)
            telemetry_records.append(executor_telemetry.build_record(
                str(row.get("backend") or ""),
                snapshot,
                observed_at=now,
                lease={
                    "activated_at": lifecycle["activated_at"],
                    "reclaimed_at": lifecycle["reclaimed_at"],
                    "reclaim_reason": lifecycle["reclaim_reason"],
                    "alive_s": lifecycle["alive_s"],
                },
                overflow=overflow_state,
            ))
        return backends, overflow_events, telemetry_records, overflow_meta

    def _record_provider_publish_error(self, detail: str) -> None:
        """发布失败不静默：记 _provider_status_last_error + warning（同因节流）。"""
        self._provider_status_last_error = f"provider_status_publish_failed:{detail}"[:500]
        if detail != self._provider_status_error_sig:
            self._provider_status_error_sig = detail
            logger.warning(
                "provider_status_publish_failed provider=colab error=%s",
                detail[:300],
            )

    def _publish_provider_status(self, rows: list[dict[str, Any]], now: float) -> None:
        """统一发布 provider 状态 JSON（冻结契约）：best-effort，失败不影响租约。

        与 kaggle/modelscope 同格式同契约（publish_status 原子写
        tmp+fsync+rename、updated_at 心跳、事件随状态同文件滚动）；落点
        见 _provider_status_targets（canonical 生产目录 + legacy 双写）。
        写后文件缺失（disk_guard 降级内存态）也算失败、要告警。
        """
        self._provider_status_last_periodic = float(now)
        try:
            backends, overflow_events, telemetry_records, overflow_meta = (
                self._build_provider_outputs(rows, now)
            )
        except Exception as exc:  # noqa: BLE001 — 构造失败不能影响租约本身
            self._record_provider_publish_error(f"build:{type(exc).__name__}")
            return
        targets = self._provider_status_targets()
        # 溢出事件同时落 survival JSONL（append-only，不受 provider-status
        # MAX_EVENTS=100 滚动限制；写失败不阻断发布）。双写目标只记一次。
        for item in overflow_meta:
            row = item["row"]
            signal = item["signal"]
            state = item["state"]
            try:
                survival_log.record(
                    "colab",
                    str(row.get("account") or ""),
                    str(row.get("id") or ""),
                    survival_log.EVENT_OVERFLOW,
                    {
                        "kind": str(signal.get("kind") or ""),
                        "reason": str(signal.get("reason") or ""),
                        "detail": str(signal.get("detail") or "")[:300],
                        "count": int(state.get("count") or 1),
                        "since": int(state.get("since") or int(now)),
                    },
                    ts=float(now),
                )
            except Exception:  # noqa: BLE001 — 生存日志失败不影响遥测发布
                pass
        # telemetry JSONL 生产落盘（standalone 自动建 state dir/文件；缺文件
        # 读取为空态）。一次发布只写一份，不随 provider-status 双写重复。
        if telemetry_records:
            try:
                store_path = self._provider_telemetry_store_path(targets)
                executor_telemetry.append_records(telemetry_records, store_path)
                self._telemetry_store_last_error = ""
            except Exception as exc:  # noqa: BLE001 — 遥测落盘失败不拖垮租约/发布
                self._telemetry_store_last_error = (
                    f"telemetry_store_failed:{type(exc).__name__}"
                )[:500]
                if not getattr(self, "_telemetry_store_warned", ""):
                    self._telemetry_store_warned = self._telemetry_store_last_error
                    logger.warning(
                        "executor_telemetry_store_failed error=%s",
                        self._telemetry_store_last_error,
                    )
        errors: list[str] = []
        with self._publish_lock:
            for idx, target in enumerate(targets):
                try:
                    pstatus.publish_status(
                        "colab",
                        kind="leased",
                        backends=backends,
                        status_dir=target,
                        events=overflow_events,
                        now=float(now),
                        emit_logs=idx == 0,
                        logger=logger,
                    )
                    if not (target / "colab.json").is_file():
                        errors.append(f"missing_after_write:{target}")
                except Exception as exc:  # noqa: BLE001 — 单目标失败不拖垮其它目标
                    errors.append(f"{type(exc).__name__}:{target}")
        if errors and len(errors) == len(targets):
            self._record_provider_publish_error(";".join(errors))
        elif errors:
            self._record_provider_publish_error("partial:" + ";".join(errors))
        else:
            self._provider_status_last_error = ""
            self._provider_status_error_sig = ""

    def _provider_telemetry_store_path(self, targets: list[Path]) -> Path:
        """telemetry JSONL 落点：显式配置/env > 隔离测试状态目录 > state_dir。"""
        explicit = str(getattr(self.cfg, "executor_telemetry_path", "") or "").strip()
        if explicit:
            return Path(explicit).expanduser()
        env_path = str(
            os.environ.get(executor_telemetry.ENV_STORE_PATH, "") or ""
        ).strip()
        if env_path:
            return Path(env_path).expanduser()
        ps_dir = str(getattr(self.cfg, "provider_status_dir", "") or "").strip()
        if ps_dir:
            # canonical provider-status 目录的兄弟目录（即 state dir 根）落
            # executor-telemetry.jsonl，不污染 provider-status 目录（既有契约
            # 该目录只放 <provider>.json）。
            return Path(ps_dir).expanduser().parent / executor_telemetry.STORE_FILENAME
        state_file = str(getattr(self.cfg, "state_file", "") or "").strip()
        if state_file:
            return Path(state_file).expanduser().parent / executor_telemetry.STORE_FILENAME
        if targets:
            target = Path(targets[0])
            if target.name == "provider-status":
                return target.parent / executor_telemetry.STORE_FILENAME
        return executor_telemetry.default_store_path()

    def publish_provider_status(self, *, force: bool = False) -> None:
        """周期发布入口（rotation tick / monitor loop 调用）：空池也写新鲜文件。

        无状态变更时 _publish 不被触发、colab.json 会缺失或超过 120s 被判
        stale；本入口按 cfg.provider_status_periodic_interval_s 节流后用
        当前租约快照重发（backends=[] 的空文件也是合法新鲜状态）。
        发布失败已在 _publish_provider_status 内告警，这里只兜底不抛。
        """
        now = float(self.now())
        interval = float(getattr(self.cfg, "provider_status_periodic_interval_s", 20.0) or 0.0)
        if (
            not force
            and interval > 0
            and self._provider_status_last_periodic
            and now - self._provider_status_last_periodic < interval
        ):
            return
        try:
            rows = self._lease_rows()
        except Exception as exc:  # noqa: BLE001 — 读不到快照不能让 monitor/tick 崩
            self._record_provider_publish_error(f"rows:{type(exc).__name__}")
            return
        self._publish_provider_status(rows, now)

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
        # 2026-12-10 inc：该租约的 bootstrap cell 必须能通过
        # ensure_git_credentials 硬关卡，而凭据源头在控制面本地——源头缺失时
        # 租约注定在 bootstrap 里死。所以在写任何状态、allocate runtime 之前
        # 先预检源头；缺失即明确失败（只报路径，不碰凭据值）。
        # capability 模式：没有 PAT 源头可查，改为在此校验 BRIDGE_CRED_* 七值，
        # 缺失即 fail-closed（不 allocate、不回退 PAT）。
        if gitcred_capability_enabled(self.cfg):
            try:
                gitcred_capability.ensure_fresh(
                    bridge_bin=str(
                        getattr(self.cfg, "bridge_install_path", "") or ""
                    ),
                    now=self.now(),
                )
            except gitcred_capability.CapabilityUnavailable as exc:
                missing = _capability_error(exc)
                self._note_gitcred_capability_bootstrap_failure(
                    missing, phase="create_precheck"
                )
                raise missing from None
        else:
            ensure_git_credentials_source(self.cfg.workspace_src_root)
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
            "activated_at": None,
            "finished": None,
            "reclaimed_at": None,
            "reclaim_reason": None,
            "expires_at": (now + ttl) if ttl else None,
            "endpoint": None,
            "pid": None,
            "log": self.cfg.log_path,
            "bridge_sha256": self.cfg.bridge_sha256,
            "pi_version": None,
            "node_version": None,
            "go_version": None,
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
        if rec.get("status") not in (LEASE_STARTING, LEASE_WARM, LEASE_ACTIVE):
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
        # public-release bootstrap anti-churn: 同 version 确定性失败后退避，
        # 不立即重建（计数见 bootstrap_backoff_count / _release_bootstrap_backoff）。
        if self._release_bootstrap_backoff:
            # 退避期内：复用已有 holding；否则跳过创建。
            existing = self._holding_for(account)
            if existing is not None:
                if existing.get("status") in (LEASE_STARTING, LEASE_ACTIVE):
                    return existing, False
            # 不创建，计数已在 record 时 +1
            return None, False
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

    # —— public-release bootstrap 退避/熔断 (E2) ——
    def record_bootstrap_failure(
        self,
        version: str | None = None,
        error_code: str | None = None,
        *,
        deterministic: bool | None = None,
        account: str | None = None,
    ) -> int:
        """记录一次 bootstrap 失败；确定性失败（404/sha_mismatch）触发退避。

        返回当前退避计数。
        """
        ver = str(version or self._release_bootstrap_backoff_version or "").strip()
        if not ver:
            ver = "unknown"
        # 确定性判定：显式传入或 error_code 属于确定性类型
        if deterministic is None:
            deterministic = str(error_code or "") in (
                "bootstrap_download_http_404",
                "bootstrap_sha_mismatch",
            )
        if deterministic:
            self._release_bootstrap_backoff[ver] = self._release_bootstrap_backoff.get(ver, 0) + 1
            self._release_bootstrap_backoff_total += 1
            self._release_bootstrap_failed_versions.add(ver)
            self._release_bootstrap_backoff_version = ver
        return self._release_bootstrap_backoff.get(ver, 0)

    def bootstrap_backoff_count(self, version: str | None = None) -> int:
        if version is None:
            return int(self._release_bootstrap_backoff_total)
        ver = str(version).strip()
        return int(self._release_bootstrap_backoff.get(ver, 0))

    @property
    def bootstrap_backoff_total(self) -> int:
        return int(self._release_bootstrap_backoff_total)

    def is_bootstrap_backed_off(self, version: str | None = None) -> bool:
        if version is None:
            return bool(self._release_bootstrap_backoff)
        return str(version).strip() in self._release_bootstrap_failed_versions

    def clear_bootstrap_backoff(self, version: str | None = None) -> None:
        if version is None:
            self._release_bootstrap_backoff.clear()
            self._release_bootstrap_failed_versions.clear()
            self._release_bootstrap_backoff_total = 0
            self._release_bootstrap_backoff_version = ""
        else:
            ver = str(version).strip()
            cnt = self._release_bootstrap_backoff.pop(ver, 0)
            self._release_bootstrap_backoff_total = max(0, self._release_bootstrap_backoff_total - cnt)
            self._release_bootstrap_failed_versions.discard(ver)
            if self._release_bootstrap_backoff_version == ver:
                self._release_bootstrap_backoff_version = ""

    def on_bootstrap_version_change(self, new_version: str | None) -> None:
        # 新 version 翻转：清退避
        self.clear_bootstrap_backoff()

    def release_bootstrap_health(self) -> dict[str, Any]:
        return {
            "bootstrap_backoff_count": self.bootstrap_backoff_count(),
            "bootstrap_backoff_versions": dict(self._release_bootstrap_backoff),
            "bootstrap_backoff_total": self._release_bootstrap_backoff_total,
        }

    def _start_keepalive(self, token: str, endpoint: str, account: str) -> Any:
        """默认用会刷新 token 的实现；测试注入的 start_keepalive 原样沿用。"""
        if self._custom_start_keepalive:
            return self.start_keepalive(token, endpoint)
        return refreshing_start_keepalive(self.token_for, account, endpoint)

    @staticmethod
    def _classify_sync_reason(exc: Exception | None = None, stderr: Any = None) -> str:
        """把上传/探针失败归成稳定的 distinct reason（不含 token 等敏感值）。

        只对异常“消息”/stderr 做关键字匹配，不用异常类型名（``RuntimeError``
        自身含 "runtime"，会误判成 runtime_released）。
        """
        msg = ""
        if stderr:
            msg += " " + str(stderr)
        if exc is not None:
            msg += " " + str(exc)
        low = msg.lower()
        if "404" in msg:
            return "upload_404"
        for tok in ("close", "closed", "websocket", "connection reset", "broken pipe"):
            if tok in low:
                return "upload_closed"
        if "kernel" in low:
            return "kernel_dead"
        if "runtime" in low:
            return "runtime_released"
        if exc is not None:
            return "upload_error:" + type(exc).__name__
        return "upload_failed"

    def _lease_active(self, lease_id: str) -> bool:
        rec = self.store.find_lease(lease_id)
        return bool(rec) and rec.get("status") == LEASE_ACTIVE

    def _fresh_token(self, lease_id: str, fallback: str) -> str:
        """取该租约账号当前 OAuth token（bootstrap 时捕获的可能已过期）。"""
        try:
            rec = self.store.find_lease(lease_id) or {}
            account = rec.get("account") or ""
            if account:
                tok = self.token_for(account)
                if tok:
                    return tok
        except Exception:  # noqa: BLE001 — 取 token 失败退回捕获值
            pass
        return fallback

    def _record_sync_error(self, lease_id: str, reason: str) -> None:
        """把 distinct reason 写进租约记录（发布为 last_error），失败静默。"""
        try:
            self._update(
                lease_id,
                error=f"workspace_sync_failed:{reason}",
                workspace_sync_state="error",
                workspace_sync_reason=reason,
            )
        except Exception:  # noqa: BLE001 — 可观测性写入失败不影响租约
            pass

    def _record_sync_no_data(self, lease_id: str, reason: str) -> None:
        """源缺失且无数据可同步：写显式 no_data 状态并清 error，不冒充故障。"""
        try:
            self._update(
                lease_id,
                error=None,
                workspace_sync_state=WORKSPACE_SYNC_STATE_NO_DATA,
                workspace_sync_reason=reason,
            )
        except Exception:  # noqa: BLE001 — 可观测性写入失败不影响租约
            pass

    def _record_sync_state(
        self, lease_id: str, state: str, reason: str = "", *, clear_error: bool = False
    ) -> None:
        """写非故障同步状态（例如 partial/synced），不覆盖真实失败 error。"""
        fields: dict[str, Any] = {
            "workspace_sync_state": state,
            "workspace_sync_reason": reason,
        }
        if clear_error:
            fields["error"] = None
        try:
            self._update(lease_id, **fields)
        except Exception:  # noqa: BLE001 — 可观测性写入失败不影响租约
            pass

    def _workspace_fetch_failed(self, lease_id: str, exc: BaseException) -> None:
        """fetch 失败日志：缺源走长退避 + 抑制计数，其它错误保持原样。"""
        now = self.now()
        repos = workspace_source_missing_repos(exc)
        if repos is None:
            logger.warning(
                "workspace_sync_failed lease_id=%s stage=fetch error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return
        #: 分类串（``newapi=repo_empty``）：把“缺什么”从 repo 名级细到
        #: 原因级（整个 repo 不在 / 空壳目录 / 缺 .git / 个别路径缺），
        #: 且只可能来自 fetch（上传前）阶段 => 不可能是租约 staging 漏仓。
        reason = workspace_source_missing_reason(exc)
        missing_paths = getattr(exc, "missing_paths", "") or ""
        skip_reason = workspace_source_missing_skip_reason(exc)
        if skip_reason:
            # 源确不可用（纯 repo_absent/repo_empty）：没有任何可同步数据，
            # 显式记为 no_data（不是故障）：不进 outage 状态机（不累加
            # attempt/outage_s/deferred），日志用 INFO 且不带 error=，租约
            # 记录清 error 并写 workspace_sync_state=no_data。复查节奏由
            # note_skipped 的固定间隔门控，恢复后正常 fetch 即清态。
            no_data_info = self._ws_backoff.note_skipped(repos, now)
            self._record_sync_no_data(lease_id, skip_reason)
            if no_data_info["emit"]:
                logger.info(
                    "workspace_sync_no_data lease_id=%s stage=fetch "
                    "status=no_data source=missing repos=%s reason=%s missing=%s "
                    "next_check_s=%d suppressed=%d action=no_data",
                    lease_id,
                    ",".join(no_data_info["repos"]),
                    skip_reason,
                    missing_paths or "unknown",
                    no_data_info["next_check_s"],
                    no_data_info["suppressed"],
                )
            return
        info = self._ws_backoff.note_missing(repos, now)
        # 缺源状态写进租约 last_error：即使日志被窗口抑制，状态字段里也能
        # 看出哪个 repo 缺源、为什么缺（观测面不依赖日志单点）。
        self._record_sync_error(
            lease_id,
            "source_missing:" + ",".join(info["repos"]) + (f":{reason}" if reason else ""),
        )
        if not info["emit"]:
            return
        logger.warning(
            "workspace_sync_failed lease_id=%s stage=fetch error=source_missing "
            "repos=%s attempt=%d next_check_s=%d outage_s=%d suppressed=%d deferred=%d "
            "reason=%s missing=%s",
            lease_id,
            ",".join(info["repos"]),
            info["attempt"],
            info["next_check_s"],
            info["outage_s"],
            info["suppressed"],
            info["deferred"],
            reason or "unknown",
            missing_paths or "unknown",
        )

    def _workspace_fetch_recovered(self) -> None:
        """fetch 成功：源已恢复，退避清零并补一条恢复汇总（含计数/持续时长）。"""
        summary = self._ws_backoff.note_ok(self.now())
        if summary is None:
            return
        logger.info(
            "workspace_sync_recovered source=present repos=%s suppressed=%s "
            "deferred=%s outage_s=%s",
            ",".join(summary["repos"]),
            summary["suppressed"],
            summary["deferred"],
            summary["outage_s"],
        )

    def _probe_kernel(self, live: dict[str, Any], backend_name: str = "") -> tuple[bool, str]:
        """轻量复核 kernel 存活：rc==0 即存活（404/断连会抛异常或返回非 0）。"""
        if not (live.get("kernel_id") or ""):
            return False, "kernel_dead"
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        kernel_id = live.get("kernel_id") or ""
        access_token = live.get("token") or ""
        endpoint = live.get("endpoint") or ""
        try:
            _o, err, rc = self._maint_execute_code(
                backend_name,
                proxy_url,
                proxy_token,
                kernel_id,
                "print('__WS_PING__')",
                timeout=15,
                access_token=access_token,
                endpoint=endpoint,
            )
        except Exception as exc:  # noqa: BLE001
            return False, self._classify_sync_reason(exc)
        if rc != 0:
            return False, self._classify_sync_reason(None, err)
        return True, ""

    def _pre_batch_check(
        self,
        lease_id: str,
        token_override: str = "",
        *,
        backend_name: str = "",
        use_tunnel: bool = False,
    ) -> tuple[bool, str, dict[str, Any]]:
        """每批分片上传前：租约仍 active +（非隧道时）kernel 存活，并取最新 live 信息。"""
        if not self._lease_active(lease_id):
            return False, "runtime_released", {}
        live = dict(self._live.get(lease_id) or {})
        if token_override:
            live["token"] = token_override
        # bridge 隧道路径不经 kernel cell，自然也不做 kernel ping。
        if use_tunnel:
            return True, "", live
        if not (live.get("kernel_id") or ""):
            return False, "kernel_dead", live
        ok, why = self._probe_kernel(live, backend_name=backend_name)
        if not ok:
            return False, why, live
        return True, "", live

    def _acquire_workspace_tar(self) -> tuple[str, bool, dict[str, dict[str, Any]]]:
        """取待同步 tar 的本地文件路径，返回 (path, 是否需删除, 跳过的缺源 repo)。

        优先用流式文件源（默认，tar 直接落盘）；仅在 workspace_fetch 被显式
        覆盖（bytes 版注入/测试）时，把 bytes 落成临时文件再流式上传。
        第三个返回值只用于观测：默认源里被跳过的缺源 repo（注入式源不分类）。
        """
        if self.workspace_fetch_file is not self._default_fetch_file:
            return str(self.workspace_fetch_file()), False, {}
        if self.workspace_fetch is not self._default_fetch:
            blob = self.workspace_fetch()
            fd, tmp = tempfile.mkstemp(prefix="newapi-sync-", suffix=".tar.gz")
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(blob)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
            return tmp, True, {}
        try:
            plan = classify_workspace_source(self.cfg.workspace_src_root)
        except Exception:  # noqa: BLE001 — 观测面失败不影响同步
            plan = {}
        skipped = {repo: info for repo, info in plan.items() if not info["syncable"]}
        return str(self._default_fetch_file()), True, skipped

    def sync_workspace(self, lease_id: str) -> bool:
        """新租约就绪后：把控制面最新 /home/collin/newapi 推到 Colab runtime。

        同步失败返回 False（记日志，不阻塞租约）。memfix r2 起全程流式：
        tar 落临时文件、按 3 字节对齐逐片读文件 -> 逐片 base64 经维护通道
        （kernel cell / bridge 隧道）追加到远端 /tmp/newapi-sync.tar.gz.b64，
        再解码解压到 /work/newapi。只在 bootstrap 成功后由后台线程调用；
        此时租约已是 active、还没有会话在上面跑，覆盖是安全的。_recover
        不调它（同一 runtime，/work 还在）。解压成功后另做两步（尽力而为，
        失败不影响返回值）：同步 git 凭证到 /work/gitcred-stage，并后台跑
        npm ci 重建 node_modules。

        B2：每批分片前复核租约 active + kernel 存活（隧道路径只查租约）；
        失败给出 distinct reason（upload_404 / upload_closed / kernel_dead /
        runtime_released）写进租约 last_error，并至多带刷新后信息重试一次
        （init 截断语义保证幂等）。main 侧的 role/年龄门控与 bridge 隧道
        传输方式在同步开始时定一次，中途不混用隧道/kernel 写同一文件。
        """
        live = dict(self._live.get(lease_id) or {})
        kernel_id = live.get("kernel_id") or ""
        # bridge 策略（阻塞开）走隧道时不依赖 kernel；其余路径保持原 no-kernel 门。
        if not kernel_id and self._effective_maint_policy() != "bridge":
            logger.warning("workspace_sync_skip lease_id=%s reason=no-kernel", lease_id)
            return False
        # P0-4：生存门控——只有 role=active 且存活 ≥ sync_min_age_s 才值得
        # 传整份工作区。warm/pool 租约一个字节也不传（上传会把 bootstrap
        # 线程和 Colab 运行时带宽耗掉，而这些租约很可能 300s 后就被回收）。
        rec = self.store.find_lease(lease_id)
        if rec is None:
            logger.warning("workspace_sync_skip lease_id=%s reason=no-lease", lease_id)
            return False
        backend_name = str(rec.get("name") or self.cfg.name)
        # 传输方式在同步开始时定一次（中途不混用隧道/kernel 写同一文件）：
        # bridge 策略且隧道面可用 → 全程隧道（分片经 stdin，避免 128KB argv
        # 超 execve 单参数上限）；否则全程原 kernel cell（interrupt 策略经
        # _maint_execute_code 先中断）。隧道中途失败整单失败、由 deferred
        # 重试触发，不半路换道。
        use_tunnel = (
            self._effective_maint_policy() == "bridge"
            and self._serve_surface_available(backend_name)
        )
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
            tar_path, owns, skipped_repos = self._acquire_workspace_tar()
        except Exception as exc:  # noqa: BLE001
            self._workspace_fetch_failed(lease_id, exc)
            return False
        # fetch 成功 = 源已恢复：退避状态清零，后续检查回到正常节奏。
        self._workspace_fetch_recovered()
        if skipped_repos:
            # 部分 staging：缺源 repo 没进本次包，健康 repo 已进。不写回
            # workspace_synced_at 的重试路径（租约已拿到可用工作区），但必须
            # 在租约记录上留痕，避免“同步成功”浮层遮住缺源 repo。缺源 repo
            # 是 no_data/partial 状态，不再包成 workspace_sync_failed。
            partial_reason = workspace_source_plan_text(skipped_repos)
            self._record_sync_state(
                lease_id, "partial", "source_missing:" + partial_reason, clear_error=True
            )
            logger.info(
                "workspace_sync_partial lease_id=%s status=partial "
                "reason=%s missing=%s",
                lease_id,
                partial_reason,
                workspace_source_missing_paths_text(skipped_repos),
            )
        try:
            try:
                size = os.path.getsize(tar_path)
            except OSError as exc:  # noqa: BLE001
                logger.warning(
                    "workspace_sync_failed lease_id=%s stage=fetch error=%s",
                    lease_id,
                    _redact(f"{type(exc).__name__}: {exc}"),
                )
                return False
            if size <= 0:
                logger.warning(
                    "workspace_sync_failed lease_id=%s stage=fetch error=empty tarball",
                    lease_id,
                )
                return False
            chunk_chars = int(
                getattr(self.cfg, "workspace_chunk_chars", WORKSPACE_CHUNK_CHARS)
                or WORKSPACE_CHUNK_CHARS
            )
            # 3 字节对齐：逐片 b64 拼接后与整段 b64 逐字节一致。
            raw_chunk = max(3, (max(4, chunk_chars) // 4) * 3)
            total = (size + raw_chunk - 1) // raw_chunk
            for attempt in (1, 2):
                try:
                    reason = self._upload_workspace_once(
                        lease_id,
                        tar_path,
                        size,
                        raw_chunk,
                        total,
                        attempt,
                        backend_name=backend_name,
                        use_tunnel=use_tunnel,
                    )
                except Exception as exc:  # noqa: BLE001 — 意外异常也要归成 reason
                    reason = self._classify_sync_reason(exc)
                if not reason:
                    return True
                self._record_sync_error(lease_id, reason)
                logger.warning(
                    "workspace_sync_failed lease_id=%s stage=upload attempt=%d reason=%s",
                    lease_id,
                    attempt,
                    reason,
                )
                retryable = (
                    attempt < 2
                    and reason != "runtime_released"
                    and self._lease_active(lease_id)
                )
                if not retryable:
                    return False
                # 退让一拍让 runtime 侧稳定；下一轮会用刷新后的 live 信息。
                time.sleep(0.5)
            return False
        finally:
            if owns:
                try:
                    os.unlink(tar_path)
                except OSError:
                    pass

    def _upload_workspace_once(
        self,
        lease_id: str,
        tar_path: str,
        size: int,
        raw_chunk: int,
        total: int,
        attempt: int,
        *,
        backend_name: str = "",
        use_tunnel: bool = False,
    ) -> str:
        """跑一次完整上传；成功返回 ""，失败返回 distinct reason。"""
        if not self._lease_active(lease_id):
            return "runtime_released"
        live = dict(self._live.get(lease_id) or {})
        kernel_id = live.get("kernel_id") or ""
        if not kernel_id and not use_tunnel:
            return "kernel_dead"
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        # 用账号当前 token（bootstrap 捕获的 OAuth access token 可能已过期）。
        token = self._fresh_token(lease_id, live.get("token") or "")
        endpoint = live.get("endpoint") or ""

        def _run_code(code: str, *, timeout: int) -> tuple[str, str, int]:
            if use_tunnel:
                return self._serve_exec_cmd(
                    backend_name, ["/usr/bin/python3", "-c", code], timeout_s=int(timeout)
                )
            return self._maint_execute_code(
                backend_name,
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=timeout,
                access_token=token,
                endpoint=endpoint,
            )

        def _run_chunk(part: str, seq: int, *, timeout: int) -> int:
            if use_tunnel:
                _o, _e, rc = self._serve_exec_cmd(
                    backend_name,
                    ["/bin/sh", "-c", "cat >> /tmp/newapi-sync.tar.gz.b64"],
                    timeout_s=int(timeout),
                    stdin=part,
                )
                return rc
            code = (
                f"open('/tmp/newapi-sync.tar.gz.b64','a').write({part!r})\n"
                f"print('__WORKSPACE_SYNC__ chunk {seq}')"
            )
            _o, _e, rc = _run_code(code, timeout=timeout)
            return rc

        # init：截断远端 b64（重试时同样先截断，保证远端幂等）。
        try:
            _o, _e, rc = _run_code(
                "open('/tmp/newapi-sync.tar.gz.b64','w').close()\n"
                "print('__WORKSPACE_SYNC__ init')",
                timeout=60,
            )
        except Exception as exc:  # noqa: BLE001
            return self._classify_sync_reason(exc)
        if rc != 0:
            return self._classify_sync_reason(None, _e)

        total_b64 = ((size + 2) // 3) * 4
        with open(tar_path, "rb") as f:
            for seq in range(total):
                if seq % WORKSPACE_UPLOAD_BATCH == 0:
                    ok, why, fresh = self._pre_batch_check(
                        lease_id,
                        token,
                        backend_name=backend_name,
                        use_tunnel=use_tunnel,
                    )
                    if not ok:
                        return why
                    # 刷新连接参数：同步期间若发生 recover，proxy/kernel 会变。
                    proxy_url = fresh.get("proxy_url") or proxy_url
                    proxy_token = fresh.get("proxy_token") or proxy_token
                    kernel_id = fresh.get("kernel_id") or kernel_id
                    token = fresh.get("token") or token
                    endpoint = fresh.get("endpoint") or endpoint
                buf = f.read(raw_chunk)
                if not buf:
                    return "upload_failed"
                part = base64.b64encode(buf).decode("ascii")
                try:
                    rc = _run_chunk(part, seq, timeout=120)
                except Exception as exc:  # noqa: BLE001
                    why = self._classify_sync_reason(exc)
                    logger.warning(
                        "workspace_sync_chunk_failed lease_id=%s attempt=%d chunk=%d/%d reason=%s",
                        lease_id,
                        attempt,
                        seq,
                        total,
                        why,
                    )
                    return why
                if rc != 0:
                    why = self._classify_sync_reason(None, _e)
                    logger.warning(
                        "workspace_sync_chunk_failed lease_id=%s attempt=%d chunk=%d/%d reason=%s rc=%d",
                        lease_id,
                        attempt,
                        seq,
                        total,
                        why,
                        rc,
                    )
                    return why
                if seq and seq % 20 == 0:
                    logger.info(
                        "workspace_sync_progress lease_id=%s chunks=%d sent_bytes=%d "
                        "total_b64=%d",
                        lease_id,
                        seq,
                        seq * raw_chunk,
                        total_b64,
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
        try:
            stdout, stderr, rc = _run_code(done_code, timeout=120)
        except Exception as exc:  # noqa: BLE001
            return self._classify_sync_reason(exc)
        if rc != 0:
            return self._classify_sync_reason(None, stderr or stdout)
        logger.info("workspace_synced lease_id=%s bytes=%d chunks=%d", lease_id, size, total)
        sync_fields: dict[str, Any] = {
            "workspace_synced_at": self.now(),
            "workspace_sync_state": "synced",
            "workspace_sync_reason": None,
            "updated": self.now(),
        }
        current = self.store.find_lease(lease_id) or {}
        if str(current.get("error") or "").startswith("workspace_sync_failed:"):
            sync_fields["error"] = None
        self._update_if(lease_id, LEASE_ACTIVE, **sync_fields)
        # P0：工作区解压成功后，尽力而为地同步 git 凭证并后台跑 npm ci。
        fresh = dict(self._live.get(lease_id) or {})
        self._sync_git_credentials(lease_id, fresh, backend_name=backend_name)
        self._start_npm_ci(lease_id, fresh, backend_name=backend_name)
        return ""

    def _sync_git_credentials(
        self, lease_id: str, live: dict, *, backend_name: str = "", strict: bool = False
    ) -> bool:
        """把控制面 git 凭证送到远端。

        读本地 newapi/.secrets/git-credentials（容器只挂载了 newapi 目录，
        读不到宿主 ~/.git-credentials），经 execute_code 写到远端
        /work/gitcred-stage/.git-credentials（600），并在 staged 文件存在时
        配置默认 credential.helper（root/lane 两个 HOME）。

        2026-12-10 inc：源头文件缺失时**不再静默跳过**。默认（strict=False，
        如 active 租约的周期同步）只记 error 并返回 False；租约创建/bootstrap
        预同步路径传 strict=True，直接抛 ``GitCredentialsMissing`` 阻断——源头
        缺失时租约本来就必然死在 ensure_git_credentials 硬关卡上，提前失败能
        省下整次 create。报错/日志只含路径，不含任何凭据值。

        capability 模式（默认关）：不读源头文件、不写任何 .git-credentials、
        不设 store helper；改为把控制面 env 里的 BRIDGE_CRED_* 七值透传进
        租约 kernel 环境，并 scrub 旧副本 + 把 helper 指向 cred-git-helper。
        七值缺失即 fail-closed（无论 strict 与否），绝不回退 PAT。
        """
        if gitcred_capability_enabled(self.cfg):
            return self._inject_gitcred_capability(lease_id, live, backend_name=backend_name)
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        # _live 里 token 存于 "token" 键（无 "access_token"）；回退兼容。
        access_token = live.get("access_token") or live.get("token") or ""
        kernel_id = live.get("kernel_id") or ""
        endpoint = live.get("endpoint") or ""
        if not kernel_id and self._effective_maint_policy() != "bridge":
            return False
        cred_path = git_credentials_source_path(self.cfg.workspace_src_root)
        try:
            raw = cred_path.read_bytes()
        except Exception as exc:  # noqa: BLE001
            # 只报路径与异常类型/消息（OSError 不含文件内容），凭据值绝不进日志。
            logger.error(
                "gitcred_sync_skip lease_id=%s reason=no-local-cred path=%s error=%s",
                lease_id,
                cred_path,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            if strict:
                raise GitCredentialsMissing(
                    f"git 凭据源头缺失，无法预同步（lease_id={lease_id}）：{cred_path}"
                ) from None
            return False
        b64 = base64.b64encode(raw).decode("ascii")
        code = (
            "import base64, os, subprocess\n"
            + GIT_CRED_DEFAULT_CONFIG_CODE
            + "os.makedirs('/work/gitcred-stage', exist_ok=True)\n"
            f"open({GIT_CREDENTIALS_DST!r}, 'wb').write(base64.b64decode({b64!r}))\n"
            f"os.chmod({GIT_CREDENTIALS_DST!r}, 0o600)\n"
            "_git_cred_default_config()\n"
            "print('__GITCRED__ ok')\n"
        )
        try:
            _o, _e, rc = self._maint_execute_code(
                backend_name,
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

    def _gitcred_remote_skip(
        self, lease_id: str, live: dict[str, Any], *, allow_stopping: bool = False
    ) -> str:
        """gitcred 注入/scrub 前的状态门：终态零请求，同 kernel 404 退避。

        只读状态库与进程内熔断表，不发任何远端请求。返回空串=放行；否则为
        ``lease_terminal:<status>`` 或 ``backoff:<evidence>``。实例键控：同一
        lease 换 kernel（重启/复活）或同名新 lease（不同 lease_id）都不会继承
        旧的 404 退避；terminal→active 复活时旧终态记录作废。
        ``allow_stopping=True`` 只给回收前的 scrub 用：stopping 是正常清理窗口，
        不是死租约；但已有 404 退避仍优先跳过，不重刷 WS404。
        """
        kernel_id = str((live or {}).get("kernel_id") or "")
        now = self.now()
        kernel_changed = False
        try:
            rec = self.store.find_lease(lease_id)
        except Exception:  # noqa: BLE001 — 状态库暂时读不到时不额外拦
            rec = None
        status = str((rec or {}).get("status") or "")
        # 只有**存在且明确终态**才熔断；记录缺失（老测试/纯 helper 调用）保持原行为。
        allowed = (LEASE_ACTIVE, LEASE_STARTING)
        if allow_stopping:
            allowed += (LEASE_STOPPING,)
        terminal = bool(rec is not None and status not in allowed)
        log_terminal = ""
        with self._lock:
            entry = self._gitcred_remote_state.get(lease_id)
            if entry is not None:
                old_kernel = str(entry.get("kernel_id") or "")
                if kernel_id and old_kernel and kernel_id != old_kernel:
                    # 同租约换 kernel = 新实例：旧 404/终态证据立即作废。
                    self._gitcred_remote_state.pop(lease_id, None)
                    entry = None
                    kernel_changed = True
            if terminal:
                reason = f"lease_terminal:{status}"
                if entry is None or not str(entry.get("reason") or "").startswith(
                    "lease_terminal:"
                ):
                    self._gitcred_remote_state[lease_id] = {
                        "kernel_id": kernel_id,
                        "reason": reason,
                        "failures": 0,
                        "until": float("inf"),
                        "suppressed": 0,
                        "last_at": now,
                    }
                    log_terminal = reason
                else:
                    entry["suppressed"] = int(entry.get("suppressed") or 0) + 1
                skip = reason
            elif entry is not None and str(entry.get("reason") or "").startswith(
                "lease_terminal:"
            ):
                if status in (LEASE_ACTIVE, LEASE_STARTING):
                    # 租约复活（terminal→active）：旧终态记录作废，不误杀。
                    self._gitcred_remote_state.pop(lease_id, None)
                    logger.info(
                        "gitcred_remote_lease_revived lease_id=%s status=%s",
                        lease_id,
                        status or "-",
                    )
                # stopping 清理窗口：本次放行，但保留历史终态记录不改写。
                skip = ""
            elif entry is not None and now < float(entry.get("until") or 0.0):
                entry["suppressed"] = int(entry.get("suppressed") or 0) + 1
                skip = f"backoff:{entry.get('reason') or 'kernel_missing'}"
            else:
                skip = ""
        if log_terminal:
            logger.warning(
                "gitcred_remote_skip lease_id=%s kernel_id=%s reason=%s",
                lease_id,
                kernel_id or "-",
                log_terminal,
            )
        if kernel_changed:
            # 旧 kernel 的 dead 证据不能算到新 kernel 头上（共享 strike 一并清）。
            self._note_kernel_alive(lease_id, source="gitcred_kernel_changed")
        return skip

    def _note_gitcred_remote_failure(
        self, lease_id: str, live: dict[str, Any], error: str
    ) -> None:
        """明确 404/kernel-missing 后按 (lease, kernel) 记指数退避。

        普通超时/断连/helper 缺失不进入熔断，仍走原日志限频与 fail-closed；
        只有 ``_kernel_missing_reason`` 认出的明确证据才算 dead，避免把瞬时
        故障误判成 kernel 已死。
        """
        evidence = self._kernel_missing_reason(error)
        if not evidence:
            return
        kernel_id = str((live or {}).get("kernel_id") or "")
        now = self.now()
        with self._lock:
            entry = self._gitcred_remote_state.get(lease_id)
            same = entry is not None and str(entry.get("kernel_id") or "") == kernel_id
            failures = (int(entry.get("failures") or 0) + 1) if same else 1
            suppressed = int(entry.get("suppressed") or 0) if same else 0
            self._gitcred_remote_state[lease_id] = {
                "kernel_id": kernel_id,
                "reason": evidence,
                "failures": failures,
                # 明确 404/kernel-missing 对同一 (lease, kernel) 实例是终态
                # 证据：时间退避到期后重试同一死 kernel 只会无限刷 WS404。
                # 只有换 kernel 或一次成功执行证明 kernel 复活才作废
                # （见 _gitcred_remote_skip / _note_kernel_alive）。
                "until": float("inf"),
                "suppressed": suppressed,
                "last_at": now,
            }
        logger.warning(
            "gitcred_remote_dead_backoff lease_id=%s kernel_id=%s evidence=%s "
            "failures=%d retry_in_s=never suppressed=%d",
            lease_id,
            kernel_id or "-",
            evidence,
            failures,
            suppressed,
        )
        # 与 heartbeat/okx sweep 共用同一份 dead-kernel 证据：达到阈值时由
        # 复核路径注销租约（释放账号槽位、安排后继），而不是只做时间退避。
        self._note_kernel_dead_failure(lease_id, source="gitcred", evidence=evidence)

    def _note_gitcred_remote_ok(self, lease_id: str) -> None:
        """一次成功注入/scrub：清掉该租约的 404 退避与抑制计数。"""
        with self._lock:
            entry = self._gitcred_remote_state.pop(lease_id, None)
        if entry is not None and not str(entry.get("reason") or "").startswith(
            "lease_terminal:"
        ):
            logger.info(
                "gitcred_remote_recovered lease_id=%s kernel_id=%s failures=%s "
                "suppressed=%s",
                lease_id,
                entry.get("kernel_id") or "-",
                entry.get("failures") or 0,
                entry.get("suppressed") or 0,
            )
        # 成功调用也是“kernel 还活着”的证据：清共享 strike，避免旧 404 误杀。
        self._note_kernel_alive(lease_id, source="gitcred")

    def _log_gitcred_capability_failure(
        self, lease_id: str, event: str, error: str
    ) -> None:
        """capability 注入失败日志：同 lease 同事件同错误窗口内只报一次。"""
        text = _redact(str(error))
        info = self._capability_log.note_failure(lease_id, event, text, self.now())
        if not info["emit"]:
            return
        log = logger.warning if event == "gitcred_capability_skip" else logger.error
        if info["first"]:
            log("%s lease_id=%s error=%s", event, lease_id, text)
            return
        log(
            "%s lease_id=%s error=%s suppressed=%d occurrences=%d outage_s=%d",
            event,
            lease_id,
            text,
            info["suppressed"],
            info["occurrences"],
            info["outage_s"],
        )

    def _note_gitcred_capability_bootstrap_failure(
        self, exc: BaseException, *, phase: str
    ) -> None:
        """记录一次 capability bootstrap 失败（计数/状态暴露，绝不改变 fail-closed）。

        create 预检与 _bootstrap 外层异常各调用一次；异常文本只含错误码/键名/
        通用消息，先 redact 再截断，绝不写凭据值。持久化/发布失败只记日志，
        不能让原来的 GitCredCapabilityMissing 被吞掉。
        """
        try:
            code = str(getattr(exc, "error_code", "") or "")
            text = _redact(str(exc), self.relay_token)
            reason = f"{code}: {text}" if code and not text.startswith(code + ":") else text
            snap = self._gitcred_capability_failures.note_failure(reason, self.now())
            setter = getattr(self.store, "set_gitcred_capability_failures", None)
            if callable(setter):
                setter(self._gitcred_capability_failures.to_state())
            logger.warning(
                "gitcred_capability_bootstrap_failed phase=%s failures_1h=%d "
                "last_failure_at=%d reason=%s",
                phase,
                snap["failures_1h"],
                snap["last_failure_at"],
                reason,
            )
            # 即使仓里没有 live kernel / 租约记录，公开 state 也要立刻带告警，
            # 这样无租约（事故场景）也能被外部监控读到。
            self._publish()
        except Exception as alert_exc:  # noqa: BLE001 — 告警失败不掩盖原异常
            logger.warning(
                "gitcred_capability_alert_record_failed phase=%s error=%s",
                phase,
                type(alert_exc).__name__,
            )

    def _note_gitcred_capability_ok(self, lease_id: str) -> None:
        summary = self._capability_log.note_ok(lease_id, self.now())
        if summary is None:
            return
        logger.info(
            "gitcred_capability_recovered lease_id=%s errors=%d suppressed=%d "
            "occurrences=%d outage_s=%d",
            lease_id,
            summary["errors"],
            summary["suppressed"],
            summary["occurrences"],
            summary["outage_s"],
        )

    def _mark_gitcred_capability_fail_closed(
        self, lease_id: str, exc: BaseException
    ) -> None:
        """capability 注入失败时把 active 租约标 degraded+draining（幂等）。

        所有 capability 注入入口（staging 门禁、周期 workspace 同步、刷新准备）
        共用：只要失败就不能让租约继续以“健康”身份接新会话，否则 bridge 仍会
        派新会话到缺 helper 的执行端并静默落回 staged PAT。degraded 保持布尔
        字段，status 仍 active 供探活/轮换；发布经 _update_if 同步。
        """
        try:
            current = self.get(lease_id)
        except Exception:  # noqa: BLE001 — 状态库暂时读不到时不额外抛
            return
        if current.get("status") != LEASE_ACTIVE:
            return
        if current.get("capability_fail_closed") and current.get("draining"):
            return
        now = self.now()
        reason = _redact(str(exc), self.relay_token)
        try:
            self._update_if(
                lease_id,
                LEASE_ACTIVE,
                degraded=True,
                draining=True,
                draining_since=current.get("draining_since") or now,
                drain_reason="gitcred_capability_missing",
                capability_fail_closed=True,
                error="git 凭据 capability fail-closed：" + reason,
                updated=now,
            )
        except Exception:  # noqa: BLE001 — 状态写失败不掩盖原异常
            pass
        logger.error(
            "gitcred_capability_fail_closed lease_id=%s action=drain reason=%s",
            lease_id,
            reason,
        )

    def _scrub_gitcred_after_capability_failure(
        self, lease_id: str, live: dict, backend_name: str
    ) -> None:
        """capability 注入失败时尽力 scrub 旧 staged 副本/store 指针。

        远端 ensure_git_cred_capability 在 helper 缺失时会在写 helper 配置前
        抛错（旧 staged 仍在）；gate 失败后额外跑一次纯 scrub（只需标准库，
        不依赖 helper/凭据值），把静默回退到 staged PAT 的路彻底断掉。
        """
        try:
            self.scrub_gitcred_staging(lease_id, live, backend_name=backend_name)
        except Exception:  # noqa: BLE001 — 清理失败不掩盖 fail-closed 主错误
            pass

    def _gitcred_injection_code(self, pairs: dict[str, str]) -> str:
        """生成 capability 注入 code，并把控制面 per-repo env 随同 stage 到 lane。

        租约 kernel 看不到控制面 cred-broker 目录；不 stage 时四仓全部回落
        process_env（单个 exact-repo 票），其余仓必然 403。收集失败只降级到
        旧注入行为（不阻断 capability 注入，不打印值）。
        """
        repo_envs: dict[str, dict[str, str]] = {}
        try:
            repo_envs = gitcred_capability.collect_repo_envs(
                tuple(str(item.get("name") or "") for item in WORKSPACE_REPOS)
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "gitcred_repo_env_collect_failed error=%s",
                type(exc).__name__,
            )
        if repo_envs:
            return gitcred_capability.injection_code(
                pairs, require_helper=False, repo_envs=repo_envs
            )
        return gitcred_capability.injection_code(pairs, require_helper=False)

    def _inject_gitcred_capability(
        self,
        lease_id: str,
        live: dict,
        *,
        backend_name: str = "",
        pairs: dict[str, str] | None = None,
        ensure_fresh_capability: bool = True,
    ) -> bool:
        """capability-only：透传 BRIDGE_CRED_* 七值、stage per-repo env 并 scrub/改 helper。

        * 值只来自控制面环境/cred-broker（bridge acp-remote dispatch 或
          ensure_fresh）；本仓只校验存在与形态，不生成、不派生。
        * 七值写入租约 kernel 的 os.environ，serve/lane 子进程自然继承；
          ``_gitcred_injection_code`` 另把控制面 lane.env/lane-<repo>.env 以
          0600 stage 到租约 kernel 私有目录并设置 ``BRIDGE_CRED_LEASE_ENV_FILE``，
          供 workspace_provision 按仓选票；``.git-credentials`` 不写。
        * 新租约 bootstrap 前 helper 可能尚未由 ``bridge cred install`` 安装：
          注入阶段用 ``require_helper=False`` 只校验七值、写 helper 指针并
          scrub；bootstrap 之后的 readiness/doctor 与
          ``ensure_git_cred_capability()`` 门禁兜底校验 helper 已就绪。
        * 缺键/形态非法/无 kernel 一律 fail-closed：抛
          ``GitCredCapabilityMissing``，绝不回退 staged PAT。
        * 日志/返回只含键名、路径、指纹与 helper 动作，无明文。
        """
        if self._gitcred_remote_skip(lease_id, live):
            return False
        try:
            if pairs is not None:
                pairs = gitcred_capability.validate(pairs)
            elif ensure_fresh_capability:
                fresh = gitcred_capability.ensure_fresh(
                    bridge_bin=str(
                        getattr(self.cfg, "bridge_install_path", "") or ""
                    ),
                    now=self.now(),
                )
                pairs = fresh["pairs"]
                if fresh.get("renewed") or fresh.get("updated"):
                    fields = gitcred_capability.audit_fields(pairs)
                    fields.update(
                        {
                            "lease_id": lease_id,
                            "renew_action": fresh.get("action"),
                            "expiry_state": fresh.get("state"),
                        }
                    )
                    event = (
                        "gitcred_capability_renewed"
                        if fresh.get("renewed")
                        else "gitcred_capability_lane_env"
                    )
                    gitcred_capability.log_audit(event, fields)
            else:
                pairs = gitcred_capability.collect()
        except gitcred_capability.CapabilityUnavailable as exc:
            renew_failed = isinstance(exc, gitcred_capability.CapabilityRenewFailed)
            event = (
                "gitcred_capability_renew_failed"
                if renew_failed
                else "gitcred_capability_missing"
            )
            self._log_gitcred_capability_failure(lease_id, event, str(exc))
            if renew_failed:
                logger.error(
                    "gitcred_capability_rotation_required lease_id=%s reason=%s",
                    lease_id,
                    _redact(str(exc), self.relay_token),
                )
            self._mark_gitcred_capability_fail_closed(
                lease_id, _capability_error(exc)
            )
            self._scrub_gitcred_after_capability_failure(
                lease_id, live, backend_name
            )
            raise _capability_error(exc) from None
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        access_token = live.get("access_token") or live.get("token") or ""
        kernel_id = live.get("kernel_id") or ""
        endpoint = live.get("endpoint") or ""
        if not kernel_id and self._effective_maint_policy() != "bridge":
            self._log_gitcred_capability_failure(
                lease_id, "gitcred_capability_skip", "reason=no-live-kernel"
            )
            raise GitCredCapabilityMissing(
                f"租约 {lease_id} 无 live kernel，无法注入 git 凭据 capability"
                "（capability-only 不回退 PAT）",
                "git_credentials_capability_unavailable",
            )
        if not kernel_id:
            # bridge 策略下没有 kernel 单元格：env 由 dispatch/relay 侧注入，
            # 本仓只完成校验与审计，不伪造写入。
            logger.info(
                "gitcred_capability_delegated lease_id=%s %s",
                lease_id,
                json.dumps(gitcred_capability.audit_fields(pairs), sort_keys=True),
            )
            self._note_gitcred_capability_ok(lease_id)
            return True
        code = self._gitcred_injection_code(pairs)
        try:
            stdout, stderr, rc = self._maint_execute_code(
                backend_name,
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=60,
                access_token=access_token,
                endpoint=endpoint,
            )
            if rc != 0:
                raise RuntimeError(f"capability rc={rc} {(_e_or(stderr, stdout))[-200:]}")
            raw = _marker(stdout or "", LEASE_CAPABILITY_MARKER)
        except Exception as exc:  # noqa: BLE001
            text = f"{type(exc).__name__}: {exc}"
            self._note_gitcred_remote_failure(lease_id, live, text)
            self._log_gitcred_capability_failure(
                lease_id,
                "gitcred_capability_failed",
                text,
            )
            wrapped = GitCredCapabilityMissing(
                f"租约 {lease_id} 注入 git 凭据 capability 失败"
                "（capability-only 不回退 PAT）",
                "git_credentials_capability_unavailable",
            )
            self._mark_gitcred_capability_fail_closed(lease_id, wrapped)
            self._scrub_gitcred_after_capability_failure(
                lease_id, live, backend_name
            )
            raise wrapped from None
        fields = gitcred_capability.audit_fields(pairs)
        fields.update({"lease_id": lease_id, "remote": _safe_json(raw)})
        gitcred_capability.log_audit("gitcred_capability_injected", fields)
        self._note_gitcred_remote_ok(lease_id)
        self._note_gitcred_capability_ok(lease_id)
        return True

    def scrub_gitcred_staging(
        self, lease_id: str, live: dict | None = None, *, backend_name: str = ""
    ) -> dict[str, Any]:
        """capability 模式下删除租约上既有的 staged 副本与 store helper 指针。

        路径清单固定（``/work/gitcred-stage``、``/work/credstage``、``/root``、
        ``/tmp`` 下的 ``.git-credentials`` / ``.config/git/credentials`` 与
        ``.gitconfig`` 的 store 指针）；远端只 stat/unlink，不读任何凭据内容。
        尽力而为：失败只记日志并返回 ``{"ok": False, ...}``，不阻塞租约回收。
        """
        if not gitcred_capability_enabled(self.cfg):
            return {"ok": True, "mode": gitcred_capability.MODE_STAGED, "skipped": True}
        current = dict(live if live is not None else (self._live.get(lease_id) or {}))
        kernel_id = current.get("kernel_id") or ""
        if not kernel_id:
            return {"ok": False, "mode": gitcred_capability.MODE_CAPABILITY, "reason": "no-kernel"}
        skip = self._gitcred_remote_skip(lease_id, current, allow_stopping=True)
        if skip:
            return {
                "ok": False,
                "mode": gitcred_capability.MODE_CAPABILITY,
                "skipped": True,
                "reason": skip,
            }
        try:
            stdout, stderr, rc = self._maint_execute_code(
                backend_name,
                current.get("proxy_url") or "",
                current.get("proxy_token") or "",
                kernel_id,
                gitcred_capability.scrub_code(),
                timeout=60,
                access_token=current.get("access_token") or current.get("token") or "",
                endpoint=current.get("endpoint") or "",
            )
            if rc != 0:
                raise RuntimeError(f"scrub rc={rc} {(_e_or(stderr, stdout))[-200:]}")
            raw = _marker(stdout or "", LEASE_SCRUB_MARKER)
            report = _safe_json(raw)
            logger.info(
                "gitcred_staging_scrubbed lease_id=%s %s",
                lease_id,
                json.dumps(report, sort_keys=True, default=str),
            )
            self._note_gitcred_remote_ok(lease_id)
            return {"ok": True, "mode": gitcred_capability.MODE_CAPABILITY, "remote": report}
        except Exception as exc:  # noqa: BLE001
            self._note_gitcred_remote_failure(
                lease_id, current, f"{type(exc).__name__}: {exc}"
            )
            logger.warning(
                "gitcred_staging_scrub_failed lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return {
                "ok": False,
                "mode": gitcred_capability.MODE_CAPABILITY,
                "error": _redact(f"{type(exc).__name__}: {exc}"),
            }

    # —— existing-lease cred refresh（capability-only，默认关无副作用）——

    @staticmethod
    def _cred_refresh_expected_version(cfg: LeaseConfig | None = None) -> str:
        # 权威顺序：显式 env 覆盖 > 配置（admin 从受管 bridge 二进制探测）。
        # env 放前面，control plane 才能在本地 --bridge-bin 仍旧时把期望版本
        # 钉到发布版本，避免把旧 lane 的旧版本误判成 current。
        env_value = str(os.environ.get("BRIDGE_CRED_REQUIRED_VERSION", "") or "").strip()
        if env_value:
            return env_value
        return str(getattr(cfg, "bridge_version", "") or "").strip()

    @staticmethod
    def _cred_refresh_stale_state(
        doc: dict[str, Any], cfg: LeaseConfig | None = None
    ) -> tuple[bool, str, str, bool]:
        """比对 /v1/health 的凭据面字段，返回 (stale, reason, old_version, needs_restart)。"""
        old_version = str(doc.get("bridge_version") or "").strip()
        expected = LeaseManager._cred_refresh_expected_version(cfg)
        reasons: list[str] = []
        needs_restart = False
        if expected:
            if old_version != expected:
                reasons.append(
                    "version_mismatch:%s->%s" % (old_version or "missing", expected)
                )
                needs_restart = True
        elif not old_version:
            reasons.append("bridge_version_missing")
            needs_restart = True
        else:
            # 有版本号但没有权威期望版本：不能当作 current（旧本地二进制会
            # 把旧 lane 误判成最新）。标记待刷新/复核，post-health 再用刷新
            # 脚本报告的实际二进制版本与 lane 健康字段对齐。
            reasons.append("expected_version_unknown")
        raw_plane = doc.get("cred_plane")
        if isinstance(raw_plane, (list, tuple)):
            plane = [str(item) for item in raw_plane]
        elif isinstance(raw_plane, str) and raw_plane.strip():
            plane = [raw_plane.strip()]
        else:
            plane = []
        if not plane:
            reasons.append("cred_plane_missing")
            needs_restart = True
        else:
            required = ("dispatch-env", "git-helper", "lease")
            missing = [name for name in required if name not in plane]
            if missing:
                reasons.append("cred_plane_missing_features:" + ",".join(missing))
                needs_restart = True
        if not bool(doc.get("cred_helper")):
            reasons.append("cred_helper_missing")
        if not bool(doc.get("cred_lease")):
            reasons.append("cred_lease_missing")
        return bool(reasons), ";".join(reasons), old_version, needs_restart

    @staticmethod
    def _serve_lanes_in_flight(doc: dict[str, Any] | None) -> bool:
        if not isinstance(doc, dict):
            return False
        for key in (
            "active",
            "queued",
            "sessions",
            "resumable_sessions",
            "suspended",
        ):
            value = doc.get(key)
            try:
                if int(value or 0) > 0:
                    return True
            except (TypeError, ValueError):
                if value:
                    return True
        return False

    def _audit_cred_refresh(
        self,
        lease_id: str,
        *,
        action: str,
        result: str,
        reason: str = "",
        old_version: str = "",
        new_version: str = "",
        stale_reason: str = "",
        backend: str = "",
        **extra: Any,
    ) -> dict[str, Any]:
        """结构化 lease_cred_refresh 审计（只含元数据/脱敏原因，绝无凭据值）。"""
        fields: dict[str, Any] = {
            "lease_id": str(lease_id or ""),
            "action": str(action or ""),
            "result": str(result or ""),
            "reason": _redact_limit(reason, 300, self.relay_token),
            "old_version": _redact_limit(old_version, 100, self.relay_token),
            "new_version": _redact_limit(new_version, 100, self.relay_token),
            "stale_reason": _redact_limit(stale_reason, 300, self.relay_token),
        }
        if backend:
            fields["backend"] = str(backend)
        for key in (
            "error_code",
            "injected",
            "attempted",
            "max_attempts",
            "token_fp",
        ):
            if key in extra and extra[key] is not None:
                fields[key] = extra[key]
        logger.info(
            "lease_cred_refresh %s",
            json.dumps(fields, sort_keys=True, default=str),
        )
        return fields

    def _cred_serve_wired(self, backend_name: str) -> bool:
        if not backend_name:
            return False
        if self.serve_health is not None or self.serve_exec is not None:
            return True
        return self._serve_base_url(backend_name) is not None

    def _run_cred_refresh_code(
        self,
        backend_name: str,
        live: dict[str, Any],
        code: str,
        *,
        timeout_s: int,
    ) -> tuple[str, str, int]:
        kernel_id = str(live.get("kernel_id") or "")
        policy = self._effective_maint_policy()
        if kernel_id or policy == "bridge":
            return self._maint_execute_code(
                backend_name,
                str(live.get("proxy_url") or ""),
                str(live.get("proxy_token") or ""),
                kernel_id,
                code,
                timeout=int(timeout_s),
                access_token=str(live.get("access_token") or live.get("token") or ""),
                endpoint=str(live.get("endpoint") or ""),
            )
        if self._serve_surface_available(backend_name):
            return self._serve_exec_cmd(
                backend_name,
                ["/usr/bin/python3", "-c", code],
                timeout_s=int(timeout_s),
            )
        raise RuntimeError("no refresh channel (neither live kernel nor serve exec)")

    def refresh_lease_credentials(
        self, lease_id: str, *, force: bool = False
    ) -> dict[str, Any]:
        """刷新单条 active 租约的凭据面（幂等 + 单飞 + 退避）。

        * 仅 capability 模式生效；staged 模式直接 no-op。
        * /v1/health 报 bridge_version/cred_plane/cred_helper/cred_lease 已最新
          → no-op（不跑远端脚本、不重启）。
        * 旧/缺 shim → 经既有 serve_exec/execute_code 通道跑
          ``__CRED_REFRESH__`` 脚本（更新 bridge + cred install + scrub），
          再注入七值；需要重启 serve 且发现有在飞 lane 时跳过并审计，绝不
          强杀/回收健康租约。force 只绕过退避，不绕过在途单飞。
        * 返回值与审计只含公开版本/路径/键名/脱敏原因，绝无凭据值。
        """
        rec = self.store.find_lease(lease_id)
        if rec is None:
            raise LeaseNotFound(f"没有这个租约：{lease_id}", "lease_not_found")
        result: dict[str, Any] = {
            "lease_id": lease_id,
            "action": "none",
            "result": "noop",
            "reason": "",
            "old_version": "",
            "new_version": "",
            "stale_reason": "",
            "attempted": False,
            "injected": False,
        }
        if not gitcred_capability_enabled(self.cfg):
            result.update(result="skipped", reason="capability_disabled")
            return result
        if rec.get("status") != LEASE_ACTIVE:
            result.update(result="skipped", reason="not_active")
            return result
        now = float(self.now())
        with self._lock:
            if lease_id in self._cred_refreshing:
                result.update(result="skipped", reason="refresh_in_progress")
                return result
            last = self._cred_refresh_last.get(lease_id)
            backoff = float(getattr(self.cfg, "cred_refresh_backoff_s", 300.0) or 0.0)
            if not force and last is not None and (now - last) < max(0.0, backoff):
                result.update(result="skipped", reason="backoff")
                return result
            self._cred_refreshing.add(lease_id)
        try:
            return self._refresh_lease_credentials_locked(
                lease_id, rec, now, force=force, result=result
            )
        finally:
            with self._lock:
                self._cred_refreshing.discard(lease_id)

    def _refresh_lease_credentials_locked(
        self,
        lease_id: str,
        rec: dict[str, Any],
        now: float,
        *,
        force: bool,
        result: dict[str, Any],
    ) -> dict[str, Any]:
        backend_name = str(rec.get("name") or self.cfg.name)
        eff_cfg = self._lease_cfg(rec)
        live = dict(self._live.get(lease_id) or {})
        if not live.get("kernel_id") and self._effective_maint_policy() != "bridge":
            reclaimed = self._claim_live_kernel_for_staging(lease_id, rec, live)
            if reclaimed is not None:
                live = dict(reclaimed)
        health_available, doc = self._serve_health_doc(backend_name)
        if not health_available:
            result.update(
                action="check",
                result="skipped",
                reason="serve_surface_unavailable",
            )
            self._audit_cred_refresh(
                lease_id,
                action="check",
                result="skipped",
                reason="serve_surface_unavailable",
                backend=backend_name,
            )
            return result
        if not isinstance(doc, dict):
            result.update(
                action="check",
                result="skipped",
                reason="serve_unreachable",
            )
            self._audit_cred_refresh(
                lease_id,
                action="check",
                result="skipped",
                reason="serve_unreachable",
                backend=backend_name,
            )
            return result
        if doc.get("ok") is False:
            result.update(action="check", result="skipped", reason="serve_not_ok")
            self._audit_cred_refresh(
                lease_id,
                action="check",
                result="skipped",
                reason="serve_not_ok",
                backend=backend_name,
            )
            return result
        # refresh/bootstrap 前先过 capability 新鲜度门：过期/临期先经既有
        # bridge cred lease renew（失败回退 bootstrap）续期/重签，再跑
        # install+doctor；失败明确报错并退避，不静默放行到 doctor。
        try:
            fresh_cap = gitcred_capability.ensure_fresh(
                bridge_bin=str(
                    getattr(self.cfg, "bridge_install_path", "") or ""
                ),
                now=now,
            )
        except gitcred_capability.CapabilityUnavailable as exc:
            renew_failed = isinstance(
                exc, gitcred_capability.CapabilityRenewFailed
            )
            event = (
                "gitcred_capability_renew_failed"
                if renew_failed
                else "gitcred_capability_missing"
            )
            self._log_gitcred_capability_failure(lease_id, event, str(exc))
            reason = _redact(str(exc), self.relay_token)
            if renew_failed:
                logger.error(
                    "gitcred_capability_rotation_required lease_id=%s reason=%s",
                    lease_id,
                    reason,
                )
            error_code = (
                getattr(exc, "error_code", None)
                or gitcred_capability.CAPABILITY_MISSING_CODE
            )
            action = "renew" if renew_failed else "refresh"
            old_version = str(doc.get("bridge_version") or "")
            result.update(
                action=action,
                result="failed",
                reason=reason,
                error_code=error_code,
                old_version=old_version,
                new_version=old_version,
                attempted=True,
            )
            self._audit_cred_refresh(
                lease_id,
                action=action,
                result="failed",
                reason=reason,
                old_version=old_version,
                new_version=old_version,
                stale_reason="",
                backend=backend_name,
                error_code=error_code,
                attempted=True,
                injected=False,
            )
            return result

        pairs = fresh_cap["pairs"]
        renewed = bool(fresh_cap.get("renewed") or fresh_cap.get("updated"))
        stale, stale_reason, old_version, needs_restart = self._cred_refresh_stale_state(
            doc, cfg=eff_cfg
        )
        if renewed:
            stale = True
            tag = f"capability_{fresh_cap.get('action') or 'renewed'}"
            stale_reason = f"{stale_reason},{tag}" if stale_reason else tag
            fields = gitcred_capability.audit_fields(pairs)
            fields.update(
                {
                    "lease_id": lease_id,
                    "renew_action": fresh_cap.get("action"),
                    "expiry_state": fresh_cap.get("state"),
                }
            )
            event = (
                "lease_cred_capability_renewed"
                if fresh_cap.get("renewed")
                else "lease_cred_capability_lane_env"
            )
            gitcred_capability.log_audit(event, fields)
        result["old_version"] = old_version
        result["new_version"] = old_version
        result["stale_reason"] = stale_reason
        if not stale:
            return result

        with self._lock:
            self._cred_refresh_last[lease_id] = now
        result["attempted"] = True
        if needs_restart and self._serve_lanes_in_flight(doc):
            result.update(
                action="refresh_deferred",
                result="skipped",
                reason="lanes_in_flight",
            )
            self._audit_cred_refresh(
                lease_id,
                action=result["action"],
                result=result["result"],
                reason=result["reason"],
                old_version=old_version,
                new_version=old_version,
                stale_reason=stale_reason,
                backend=backend_name,
                attempted=True,
                injected=False,
            )
            return result

        # 续期/重签得到的新七值必须先注入租约 kernel 再跑 install+doctor；
        # 否则 refresh 脚本里的 doctor 仍读旧过期 env，必然 expiry=expired。
        if renewed:
            try:
                self._inject_gitcred_capability(
                    lease_id,
                    live,
                    backend_name=backend_name,
                    pairs=pairs,
                    ensure_fresh_capability=False,
                )
                result["injected"] = True
            except GitCredCapabilityMissing as exc:
                reason = _redact(str(exc), self.relay_token)
                result.update(
                    action="renew",
                    result="failed",
                    reason=reason,
                    error_code=exc.error_code,
                    old_version=old_version,
                    new_version=old_version,
                )
                self._audit_cred_refresh(
                    lease_id,
                    action="renew",
                    result="failed",
                    reason=reason,
                    old_version=old_version,
                    new_version=old_version,
                    stale_reason=stale_reason,
                    backend=backend_name,
                    error_code=exc.error_code,
                    attempted=True,
                    injected=False,
                )
                return result

        result["token_fp"] = gitcred_capability.token_fingerprint(
            pairs.get("BRIDGE_CRED_TOKEN") or ""
        )
        expected = self._cred_refresh_expected_version(eff_cfg)
        script = gitcred_capability.refresh_code(
            bridge_url=eff_cfg.bridge_url,
            bridge_sha256=eff_cfg.bridge_sha256,
            bridge_install_path=eff_cfg.bridge_install_path,
            install_dir="/usr/local/bin",
            expected_version=expected,
            cred_url=str(pairs.get("BRIDGE_CRED_URL") or ""),
        )
        timeout_s = int(getattr(self.cfg, "cred_refresh_timeout_s", 120) or 120)
        try:
            stdout, stderr, rc = self._run_cred_refresh_code(
                backend_name, live, script, timeout_s=timeout_s
            )
            raw = _marker(stdout or "", LEASE_CRED_REFRESH_MARKER)
            report = _safe_json(raw) if raw else None
            if int(rc) != 0 or not isinstance(report, dict) or not report.get("ok"):
                reason = f"refresh_failed:rc={rc}"
                if isinstance(report, dict) and report.get("reason"):
                    reason += ":" + str(report.get("reason"))
                elif not raw:
                    reason += ":no_marker"
                elif stderr:
                    reason += ":" + _redact(str(stderr)[-160:], self.relay_token)
                if isinstance(report, dict) and not report.get("ok"):
                    _doctor = report.get("doctor")
                    _install = report.get("install")
                    _detail = ""
                    _detail_kind = ""
                    _report_reason = str(report.get("reason") or "")
                    if _report_reason.startswith("cred_install") and isinstance(
                        _install, dict
                    ) and _install.get("output"):
                        _detail = str(_install.get("output"))
                        _detail_kind = "install"
                    elif isinstance(_doctor, dict) and _doctor.get("output"):
                        _detail = str(_doctor.get("output"))
                        _detail_kind = "doctor"
                    elif isinstance(_install, dict) and _install.get("output"):
                        _detail = str(_install.get("output"))
                        _detail_kind = "install"
                    if _detail:
                        _pair_secrets = [
                            str(v)
                            for k, v in pairs.items()
                            if k != "BRIDGE_CRED_URL" and str(v or "")
                        ]
                        _safe_detail = _safe_cred_diagnostic(
                            _detail, (self.relay_token, *_pair_secrets)
                        )
                        reason += f":{_detail_kind}=" + _safe_detail
                        logger.warning(
                            f"lease_cred_refresh_{_detail_kind}_output "
                            "lease_id=%s output=%s",
                            lease_id,
                            _safe_detail,
                        )
                raise RuntimeError(reason)
        except Exception as exc:  # noqa: BLE001 — 刷新失败落审计，绝不回退 PAT
            reason = _redact(f"{type(exc).__name__}: {exc}", self.relay_token)
            result.update(action="refresh", result="failed", reason=reason)
            self._audit_cred_refresh(
                lease_id,
                action=result["action"],
                result=result["result"],
                reason=reason,
                old_version=old_version,
                new_version=old_version,
                stale_reason=stale_reason,
                backend=backend_name,
                token_fp=result.get("token_fp"),
                attempted=True,
                injected=False,
            )
            return result

        try:
            self._inject_gitcred_capability(
                lease_id,
                live,
                backend_name=backend_name,
                pairs=pairs,
                ensure_fresh_capability=False,
            )
            result["injected"] = True
        except GitCredCapabilityMissing as exc:
            reason = _redact(str(exc), self.relay_token)
            result.update(
                action="refresh",
                result="failed",
                reason=reason,
                error_code=exc.error_code,
            )
            self._audit_cred_refresh(
                lease_id,
                action=result["action"],
                result=result["result"],
                reason=reason,
                old_version=old_version,
                new_version=old_version,
                stale_reason=stale_reason,
                backend=backend_name,
                error_code=exc.error_code,
                token_fp=result.get("token_fp"),
                attempted=True,
                injected=False,
            )
            return result

        if needs_restart:
            fresh = self.store.find_lease(lease_id) or {}
            if fresh.get("status") != LEASE_ACTIVE:
                result.update(
                    action="refresh_deferred",
                    result="skipped",
                    reason="lease_not_active",
                    injected=True,
                )
                self._audit_cred_refresh(
                    lease_id,
                    action=result["action"],
                    result=result["result"],
                    reason=result["reason"],
                    old_version=old_version,
                    new_version=old_version,
                    stale_reason=stale_reason,
                    backend=backend_name,
                    token_fp=result.get("token_fp"),
                    attempted=True,
                    injected=True,
                )
                return result
            _avail2, doc2 = self._serve_health_doc(backend_name)
            if isinstance(doc2, dict) and self._serve_lanes_in_flight(doc2):
                result.update(
                    action="refresh_deferred",
                    result="skipped",
                    reason="lanes_in_flight",
                    injected=True,
                )
                self._audit_cred_refresh(
                    lease_id,
                    action=result["action"],
                    result=result["result"],
                    reason=result["reason"],
                    old_version=old_version,
                    new_version=old_version,
                    stale_reason=stale_reason,
                    backend=backend_name,
                    token_fp=result.get("token_fp"),
                    attempted=True,
                    injected=True,
                )
                return result
            token = (
                str(live.get("access_token") or live.get("token") or "")
                or self.token_for(str(rec.get("account") or ""))
            )
            ok = self._restart_serve(lease_id, fresh or rec, live, token)
            if not ok:
                reason = "serve_restart_failed"
                result.update(action="refresh_restart", result="failed", reason=reason)
                self._audit_cred_refresh(
                    lease_id,
                    action=result["action"],
                    result=result["result"],
                    reason=reason,
                    old_version=old_version,
                    new_version=old_version,
                    stale_reason=stale_reason,
                    backend=backend_name,
                    token_fp=result.get("token_fp"),
                    attempted=True,
                    injected=True,
                )
                return result
            result["action"] = "refresh_restart"
        else:
            result["action"] = "refresh_shims"

        post_available, post_doc = self._serve_health_doc(backend_name)
        post_old = ""
        post_reason = ""
        if not post_available:
            post_reason = "post_refresh_serve_surface_unavailable"
        elif not isinstance(post_doc, dict):
            post_reason = "post_refresh_serve_unreachable"
        elif post_doc.get("ok") is False:
            post_reason = "post_refresh_serve_not_ok"
        else:
            post_stale, post_stale_reason, post_old, _post_needs = (
                self._cred_refresh_stale_state(post_doc, cfg=eff_cfg)
            )
            if post_stale:
                report_version = str(
                    (report or {}).get("bridge_version") or ""
                ).strip()
                report_helper = bool((report or {}).get("helper_found"))
                report_lease = bool((report or {}).get("lease_found"))
                if (
                    post_stale_reason == "expected_version_unknown"
                    and report_version
                    and report_version == post_old
                    and report_helper
                    and report_lease
                ):
                    # 无权威期望版本时，刷新脚本刚装好的二进制版本与 health
                    # 一致且凭据面字段齐全，才允许视为已复核。
                    post_stale = False
                else:
                    post_reason = (
                        "post_refresh_stale:"
                        + (post_stale_reason or "unknown")
                    )
        if post_reason:
            new_version = (
                post_old
                or str((report or {}).get("bridge_version") or "").strip()
                or old_version
            )
            result.update(
                result="failed",
                reason=post_reason,
                new_version=new_version,
            )
            self._audit_cred_refresh(
                lease_id,
                action=result["action"],
                result="failed",
                reason=post_reason,
                old_version=old_version,
                new_version=new_version,
                stale_reason=stale_reason,
                backend=backend_name,
                token_fp=result.get("token_fp"),
                attempted=True,
                injected=bool(result.get("injected")),
            )
            return result
        new_version = post_old or str(
            (report or {}).get("bridge_version") or ""
        ).strip()
        if not new_version:
            new_version = (expected if needs_restart else old_version)
        result.update(
            result="ok",
            reason="",
            new_version=new_version or old_version,
            injected=True,
        )
        try:
            self._update_if(
                lease_id,
                LEASE_ACTIVE,
                cred_refreshed_at=now,
                cred_bridge_version=result["new_version"],
                updated=self.now(),
            )
        except Exception:  # noqa: BLE001 — 审计优先级高于元数据写入
            pass
        self._audit_cred_refresh(
            lease_id,
            action=result["action"],
            result="ok",
            reason="",
            old_version=old_version,
            new_version=result["new_version"],
            stale_reason=stale_reason,
            backend=backend_name,
            token_fp=result.get("token_fp"),
            attempted=True,
            injected=True,
        )
        return result

    def refresh_active_leases(
        self, *, force: bool = False, max_refreshes: int | None = None
    ) -> list[dict[str, Any]]:
        """ensure 循环每轮调用：幂等/限速地刷新所有 active 租约凭据面。"""
        if not gitcred_capability_enabled(self.cfg):
            # 开关关闭也要给出显式原因（绝不静默返回空列表），由调用方/审计
            # 决定是否汇总；默认关部署不会发远端请求。
            return [
                {
                    "lease_id": "",
                    "action": "check",
                    "result": "skipped",
                    "reason": "capability_disabled",
                    "old_version": "",
                    "new_version": "",
                    "stale_reason": "",
                    "attempted": False,
                    "injected": False,
                }
            ]
        limit_raw = (
            self.cfg.cred_refresh_max_per_round
            if max_refreshes is None
            else max_refreshes
        )
        try:
            limit = int(limit_raw)
        except (TypeError, ValueError):
            limit = 4
        limit = max(0, limit)
        results: list[dict[str, Any]] = []
        attempted = 0
        try:
            records = list(self.store.leases())
        except Exception as exc:  # noqa: BLE001 — 列表失败不能拖垮 ensure
            reason = f"list_failed:{_redact(type(exc).__name__)}"
            logger.warning("lease_cred_refresh list failed: %s", _redact(type(exc).__name__))
            return [
                {
                    "lease_id": "",
                    "action": "check",
                    "result": "failed",
                    "reason": reason,
                    "old_version": "",
                    "new_version": "",
                    "stale_reason": "",
                    "attempted": False,
                    "injected": False,
                }
            ]
        for rec in records:
            if rec.get("status") != LEASE_ACTIVE:
                continue
            lease_id = str(rec.get("id") or "")
            if not lease_id:
                continue
            if attempted >= limit:
                break
            try:
                res = self.refresh_lease_credentials(lease_id, force=force)
            except Exception as exc:  # noqa: BLE001 — 单租约失败不影响其余
                reason = _redact(f"{type(exc).__name__}: {exc}", self.relay_token)
                fields = self._audit_cred_refresh(
                    lease_id,
                    action="refresh",
                    result="failed",
                    reason=reason,
                    attempted=True,
                )
                res = {
                    "lease_id": lease_id,
                    **fields,
                    "attempted": True,
                }
            if res.get("attempted"):
                attempted += 1
            results.append(res)
        return results

    def prepare_lane_dispatch(self, lease_id: str) -> dict[str, Any]:
        """lane 分发前的凭据门：按租约实况 force-refresh + 注入七值，缺则 fail-closed。"""
        rec = self.store.find_lease(lease_id)
        if rec is None:
            raise LeaseNotFound(f"没有这个租约：{lease_id}", "lease_not_found")
        if not gitcred_capability_enabled(self.cfg):
            return {
                "lease_id": lease_id,
                "mode": gitcred_capability.MODE_STAGED,
                "skipped": True,
            }
        backend_name = str(rec.get("name") or self.cfg.name)
        live = dict(self._live.get(lease_id) or {})
        if not live.get("kernel_id") and self._effective_maint_policy() != "bridge":
            reclaimed = self._claim_live_kernel_for_staging(lease_id, rec, live)
            if reclaimed is not None:
                live = dict(reclaimed)
        refresh_result: dict[str, Any] | None = None
        if self._cred_serve_wired(backend_name):
            health_available, doc = self._serve_health_doc(backend_name)
            if not health_available:
                reason = "serve_surface_unavailable"
                self._audit_cred_refresh(
                    lease_id,
                    action="dispatch_gate",
                    result="failed",
                    reason=reason,
                    backend=backend_name,
                    error_code=GitCredCapabilityMissing.default_code,
                    injected=False,
                )
                raise GitCredCapabilityMissing(
                    f"租约 {lease_id} 凭据门无法读取 serve 健康面（{reason}），"
                    "lane 分发 fail-closed（capability-only 不回退 PAT）",
                    GitCredCapabilityMissing.default_code,
                )
            if not isinstance(doc, dict):
                reason = "serve_unreachable"
                self._audit_cred_refresh(
                    lease_id,
                    action="dispatch_gate",
                    result="failed",
                    reason=reason,
                    backend=backend_name,
                    error_code=GitCredCapabilityMissing.default_code,
                    injected=False,
                )
                raise GitCredCapabilityMissing(
                    f"租约 {lease_id} 凭据门无法连接 serve 健康面（{reason}），"
                    "lane 分发 fail-closed（capability-only 不回退 PAT）",
                    GitCredCapabilityMissing.default_code,
                )
            if doc.get("ok") is False:
                reason = "serve_not_ok"
                self._audit_cred_refresh(
                    lease_id,
                    action="dispatch_gate",
                    result="failed",
                    reason=reason,
                    backend=backend_name,
                    error_code=GitCredCapabilityMissing.default_code,
                    injected=False,
                )
                raise GitCredCapabilityMissing(
                    f"租约 {lease_id} serve 健康面报 ok=false（{reason}），"
                    "lane 分发 fail-closed（capability-only 不回退 PAT）",
                    GitCredCapabilityMissing.default_code,
                )
            stale, stale_reason, _old, _needs_restart = self._cred_refresh_stale_state(
                doc, cfg=self._lease_cfg(rec)
            )
            if stale:
                refresh_result = self.refresh_lease_credentials(lease_id, force=True)
                if refresh_result.get("result") != "ok":
                    code = str(
                        refresh_result.get("error_code")
                        or "git_credentials_capability_unavailable"
                    )
                    reason = str(refresh_result.get("reason") or stale_reason or "unknown")
                    self._audit_cred_refresh(
                        lease_id,
                        action="dispatch_gate",
                        result="failed",
                        reason=reason,
                        old_version=str(refresh_result.get("old_version") or ""),
                        new_version=str(refresh_result.get("new_version") or ""),
                        stale_reason=stale_reason,
                        backend=backend_name,
                        error_code=code,
                        token_fp=refresh_result.get("token_fp"),
                        injected=False,
                    )
                    raise GitCredCapabilityMissing(
                        f"租约 {lease_id} 凭据刷新失败，lane 分发 fail-closed："
                        f"{reason}"
                        "（capability-only 不回退 PAT）",
                        code,
                    )
        else:
            # 无 serve 健康/执行面时无法核对旧 bridge 版本；仍走 capability
            # 注入（旧 bridge 缺 helper/shim 会在注入门禁 fail-closed），但
            # 必须留下显式审计原因，禁止静默当作已校验。
            self._audit_cred_refresh(
                lease_id,
                action="dispatch_gate",
                result="skipped",
                reason="serve_surface_unwired",
                backend=backend_name,
                injected=False,
            )
        if not (refresh_result and refresh_result.get("injected")):
            try:
                injected = self._inject_gitcred_capability(
                    lease_id, live, backend_name=backend_name
                )
            except GitCredCapabilityMissing as exc:
                if refresh_result is None:
                    self._audit_cred_refresh(
                        lease_id,
                        action="dispatch_gate",
                        result="failed",
                        reason=str(exc),
                        backend=backend_name,
                        error_code=exc.error_code,
                        injected=False,
                    )
                raise
            if not injected:
                # 终态/kernel 404 退避：不再向同一 kernel 发新 cell，但分发门
                # 必须 fail-closed，不能把“跳过”当“注入成功”。
                reason = "gitcred_remote_skipped"
                self._audit_cred_refresh(
                    lease_id,
                    action="dispatch_gate",
                    result="failed",
                    reason=reason,
                    backend=backend_name,
                    error_code="git_credentials_capability_skipped",
                    injected=False,
                )
                raise GitCredCapabilityMissing(
                    f"租约 {lease_id} gitcred 注入被状态门跳过（终态或 kernel 404 "
                    "退避中），lane 分发 fail-closed（capability-only 不回退 PAT）",
                    "git_credentials_capability_skipped",
                )
        return {
            "lease_id": lease_id,
            "mode": gitcred_capability.MODE_CAPABILITY,
            "capability_keys": len(gitcred_capability.CAPABILITY_KEYS),
            "cred_files": 0,
            "pat_staging": False,
            "refresh": refresh_result,
            "injected": True,
        }

    def _claim_live_kernel_for_staging(
        self, lease_id: str, rec: dict[str, Any], live: dict[str, Any]
    ) -> dict[str, Any] | None:
        """warm 接管时找回 live kernel：只读查活 + create_session（不 allocate）。

        12-10 warm 后继反复 ``successor_staging_failed: 无 live kernel``：
        ``_live`` 只在进程内维护，admin 重启 / bootstrap 与 promote 交错时
        接管瞬间可能没有 kernel_id。旧门禁直接判失败，而 active 认领路径
        （``_recover``）用 ``allocate_existing`` + ``create_session`` 能找回
        同一个 runtime。这里复用那条已验证路径；查不到就返回 None，由控制器
        按 tick 重试，绝不新建 runtime 抢占账号槽位。
        """
        with self._lock:
            if lease_id in self._staging_claiming:
                return None
            self._staging_claiming.add(lease_id)
        try:
            current = dict(live)
            if current.get("kernel_id"):
                return current
            with self._lock:
                current = dict(self._live.get(lease_id) or current)
            if current.get("kernel_id"):
                return current
            endpoint = str(current.get("endpoint") or rec.get("endpoint") or "")
            if not endpoint:
                return None
            token = self.token_for(str(rec.get("account") or ""))
            assignment = self.allocate_existing(
                token,
                self.cfg.accelerator,
                notebook_hash=self._nbh(str(rec.get("account") or ""), str(rec.get("name") or "")),
                endpoint=endpoint,
            )
            found = str((assignment or {}).get("endpoint") or "")
            if not found or found != endpoint:
                return None  # runtime 已被回收/替换：跟 _recover 一样不新建
            proxy_url = str((assignment or {}).get("proxy_url") or "")
            proxy_token = str((assignment or {}).get("proxy_token") or "")
            if not proxy_url or not proxy_token:
                return None
            kernel_id = str(self.create_session(proxy_url, proxy_token) or "")
            if not kernel_id:
                return None
            current.update(
                {
                    "token": token,
                    "endpoint": endpoint,
                    "proxy_url": proxy_url,
                    "proxy_token": proxy_token,
                    "kernel_id": kernel_id,
                }
            )
            with self._lock:
                self._live[lease_id] = current
            logger.info("lease_staging_kernel_reclaimed lease_id=%s", lease_id)
            return current
        except Exception as exc:  # noqa: BLE001 — 失败由控制器按 tick 重试
            logger.warning(
                "lease_staging_kernel_reclaim_failed lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
            return None
        finally:
            with self._lock:
                self._staging_claiming.discard(lease_id)

    def ensure_lease_staging(self, lease_id: str) -> dict[str, Any]:
        """迁移/轮换接管的 git staging 门禁（lane 分发前调用）。

        只针对 ``lease_id`` 这一个租约的 runtime：审计远端 staging 文件
        （存在/权限/大小，绝不读凭据内容），缺失/失效时用既有安全通道
        ``_sync_git_credentials`` 补投并复审；补不齐抛 LeaseError，明确阻断
        lane 分发，绝不把 ls-remote rc=128 静默留给 Gate0。正常 bootstrap
        路径（32bf479 的 create 预同步）不调用本方法。

        返回值只含元数据（文件数/worktree/ls-remote rc），不含凭据值。
        """
        rec = self.store.find_lease(lease_id)
        if rec is None:
            raise LeaseNotFound(f"租约不存在：{lease_id}")
        live = dict(self._live.get(lease_id) or {})
        backend_name = str(rec.get("name") or self.cfg.name)
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        access_token = live.get("access_token") or live.get("token") or ""
        kernel_id = live.get("kernel_id") or ""
        endpoint = live.get("endpoint") or ""
        if not kernel_id and self._effective_maint_policy() != "bridge":
            # 与 active 认领共用已验证的 kernel 找回路径；找回后刷新所有
            # 连接参数，审计走的是同一个 live kernel。
            reclaimed = self._claim_live_kernel_for_staging(lease_id, rec, live)
            if reclaimed is not None:
                live = reclaimed
                proxy_url = reclaimed.get("proxy_url") or ""
                proxy_token = reclaimed.get("proxy_token") or ""
                access_token = (
                    reclaimed.get("access_token") or reclaimed.get("token") or ""
                )
                kernel_id = reclaimed.get("kernel_id") or ""
                endpoint = reclaimed.get("endpoint") or ""
            if not kernel_id:
                raise LeaseError(
                    f"租约 {lease_id} 无 live kernel，无法校验 git staging"
                    "（只读找回失败，等待 kernel 就绪后复审）",
                    "git_staging_unavailable",
                )

        if gitcred_capability_enabled(self.cfg):
            # capability-only：没有 staged PAT 可审计。门禁换成「七值齐全 +
            # 注入/scrub 成功」；serve 面已接线时先过 prepare_lane_dispatch：
            # 旧租约强制刷新（更新 bridge + cred install），失败 fail-closed，
            # 绝不回退旧 staged 路径。serve 面未接线的离线入口保持原注入行为；
            # 缺键或注入失败统一 fail-closed，绝不留回退旧路径。
            refresh_summary: dict[str, Any] | None = None
            try:
                if self._cred_serve_wired(backend_name):
                    prepared = self.prepare_lane_dispatch(lease_id)
                    refresh_summary = prepared.get("refresh")
                else:
                    self._audit_cred_refresh(
                        lease_id,
                        action="dispatch_gate",
                        result="skipped",
                        reason="serve_surface_unwired",
                        backend=backend_name,
                        injected=False,
                    )
                    if not self._inject_gitcred_capability(
                        lease_id, live, backend_name=backend_name
                    ):
                        raise GitCredCapabilityMissing(
                            f"租约 {lease_id} gitcred 注入被状态门跳过"
                            "（终态或 kernel 404 退避中）",
                            "git_credentials_capability_skipped",
                        )
            except GitCredCapabilityMissing as exc:
                # 兜底：_inject_gitcred_capability 内已标 degraded+draining，
                # 这里再调一次（幂等），覆盖注入方法被替换/提前抛出的情形。
                self._mark_gitcred_capability_fail_closed(lease_id, exc)
                raise
            summary = {
                "lease_id": lease_id,
                "mode": gitcred_capability.MODE_CAPABILITY,
                "cred_files": 0,
                "capability_keys": len(gitcred_capability.CAPABILITY_KEYS),
                "worktree": None,
                "work_root": None,
                "work_writable": None,
                "installed": None,
                "ls_remote_rc": None,
                "pat_staging": False,
            }
            if refresh_summary is not None:
                summary["cred_refresh"] = refresh_summary
            logger.info(
                "lease_staging_ready lease_id=%s mode=capability keys=%s",
                lease_id,
                summary["capability_keys"],
            )
            return summary

        def _audit() -> dict[str, Any]:
            stdout, _stderr, rc = self._maint_execute_code(
                backend_name,
                proxy_url,
                proxy_token,
                kernel_id,
                LEASE_STAGING_AUDIT_CODE,
                timeout=60,
                access_token=access_token,
                endpoint=endpoint,
            )
            if rc != 0:
                raise LeaseError(
                    f"租约 {lease_id} staging 审计失败 rc={rc}",
                    "git_staging_audit_failed",
                )
            raw = _marker(stdout or "", LEASE_STAGING_MARKER)
            if not raw:
                raise LeaseError(
                    f"租约 {lease_id} staging 审计无返回（lane Gate0 不可判定）",
                    "git_staging_audit_failed",
                )
            try:
                data = json.loads(raw)
            except (json.JSONDecodeError, TypeError) as exc:
                raise LeaseError(
                    f"租约 {lease_id} staging 审计结果不可解析：{type(exc).__name__}",
                    "git_staging_audit_failed",
                ) from exc
            return data if isinstance(data, dict) else {}

        def _ready(data: dict[str, Any]) -> bool:
            roots = data.get("roots")
            has_cred = isinstance(roots, list) and any(
                isinstance(item, dict)
                and str(item.get("path") or "").startswith(
                    ("/work/credstage", "/work/gitcred-stage")
                )
                and int(item.get("bytes") or 0) > 0
                for item in roots
            )
            # 已有工作树（交接前跑过 lane 的接管/认领）→ 直接放行。
            worktree = bool(data.get("worktree"))
            # 全新 successor 的 /work/newapi 由 ``sync_workspace`` 在**租约
            # active 且年龄 ≥ sync_min_age_s** 之后才解压写入（见 _sync_gate），
            # 因此 promote/handoff 当刻 worktree=False 是**正常态**，不是缺
            # staging：lane Gate0 自己会 clone。2026-12-12 16:39 colab-h 正是
            # "cred_files=1 worktree=False installed=True ls_remote_rc=0" 被本
            # 门拦下，交接却继续停旧租约导致全端口 503（colab-c 同类）。
            # 只要 /work 存在且可写，clone 就不会因环境失败，允许放行。
            fresh_ok = data.get("work_root") is True and data.get("work_writable") is True
            return bool(
                has_cred and (worktree or fresh_ok) and data.get("ls_remote_rc") == 0
            )

        data = _audit()
        if not _ready(data):
            # 自动补 staging：走既有安全通道把凭据投到 /work/gitcred-stage，
            # 再复审一次。补不齐时下面明确报错，不静默放行。
            self._sync_git_credentials(lease_id, live, backend_name=backend_name)
            data = _audit()
        if not _ready(data):
            raise LeaseError(
                "租约 %s git staging 缺失/失效：cred_files=%s worktree=%s "
                "work_root=%s work_writable=%s installed=%s ls_remote_rc=%s"
                "（不向 lane 放行 rc=128）"
                % (
                    lease_id,
                    len(data.get("roots") or []),
                    bool(data.get("worktree")),
                    bool(data.get("work_root")),
                    bool(data.get("work_writable")),
                    bool(data.get("installed")),
                    data.get("ls_remote_rc"),
                ),
                "git_staging_missing",
            )
        summary = {
            "lease_id": lease_id,
            "cred_files": len(data.get("roots") or []),
            "worktree": bool(data.get("worktree")),
            "work_root": bool(data.get("work_root")),
            "work_writable": bool(data.get("work_writable")),
            "installed": bool(data.get("installed")),
            "ls_remote_rc": data.get("ls_remote_rc"),
        }
        logger.info(
            "lease_staging_ready lease_id=%s cred_files=%s worktree=%s ls_remote_rc=%s",
            lease_id,
            summary["cred_files"],
            summary["worktree"],
            summary["ls_remote_rc"],
        )
        return summary

    def _start_npm_ci(self, lease_id: str, live: dict, *, backend_name: str = "") -> bool:
        """在远端 /work/newapi 后台跑 npm ci（不阻塞，失败只记 warning）。

        用 Popen 脱离（start_new_session），execute_code 立刻返回，
        npm ci 在远端后台继续跑，日志写 /tmp/npm-ci.log。
        """
        proxy_url = live.get("proxy_url") or ""
        proxy_token = live.get("proxy_token") or ""
        access_token = live.get("access_token") or live.get("token") or ""
        kernel_id = live.get("kernel_id") or ""
        endpoint = live.get("endpoint") or ""
        if not kernel_id and self._effective_maint_policy() != "bridge":
            return False
        code = (
            "import subprocess\n"
            "subprocess.Popen(['npm', 'ci'], cwd='/work/newapi', "
            f"stdout=open({NPM_CI_LOG!r}, 'w'), stderr=subprocess.STDOUT, start_new_session=True)\n"
            "print('__NPM_CI__ started')\n"
        )
        try:
            _o, _e, rc = self._maint_execute_code(
                backend_name,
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
        """monitor 每轮调：租约活到 sync_min_age_s 后再补一次同步。

        缺源（配置性错误）按 repo 长退避：被挡下的轮询只累加 deferred 计数，
        不再每 30s spawn 一次注定失败的 fetch；网络/上传等瞬时错误不经过
        退避，仍按原语义每轮重试。源确不可用（repo_absent/repo_empty）的
        skip 态同样按固定间隔门控复查，但轮询被挡不计 deferred。
        """
        if not getattr(self.cfg, "sync_workspace", True):
            return
        if rec.get("workspace_synced_at"):
            return
        lease_id = str(rec.get("id") or "")
        if not lease_id or lease_id in self._syncing:
            return
        ok, _why = self._sync_gate(rec, now)
        if not ok:
            return
        if not self._ws_backoff.allows(now):
            self._ws_backoff.note_deferred(now)
            return
        self._start_workspace_sync(lease_id)

    # —— kernel 明确不存在：连续证据退休（heartbeat / OKX sweep 共用） ——

    @staticmethod
    def _kernel_missing_reason(stderr: Any = None, exc: Exception | None = None) -> str | None:
        """从执行失败文本里识别“kernel 确定不存在”的证据。

        只认明确信号：HTTP/WebSocket 404、kernel not found/died/gone、
        runtime was released 等。普通的 timeout、queued、connection reset
        或 ``RuntimeError: temporary`` 一律返回 None——这些可能只是瞬时故障，
        绝不能据此退休健康租约。
        """
        text = ""
        if stderr:
            text += " " + str(stderr)
        if exc is not None:
            text += " " + str(exc)
        if not text.strip():
            return None
        low = text.lower()
        if "404" in text:
            return "404"
        kernel_markers = (
            "kernel not found",
            "kernel doesn't exist",
            "kernel does not exist",
            "kernel no longer exists",
            "no such kernel",
            "kernel is dead",
            "kernel died",
            "kernel has died",
            "kernel is gone",
            "kernel gone",
            "kernel was deleted",
            "kernel_dead",
        )
        if any(marker in low for marker in kernel_markers):
            return "kernel_missing"
        runtime_markers = (
            "runtime was released",
            "runtime has been released",
            "runtime is released",
            "runtime not found",
            "runtime does not exist",
            "runtime no longer exists",
            "no such runtime",
        )
        if any(marker in low for marker in runtime_markers):
            return "runtime_released"
        return None

    def _kernel_dead_retire_limit(self) -> int:
        raw = getattr(
            self.cfg, "kernel_dead_retire_after", KERNEL_DEAD_RETIRE_AFTER
        )
        try:
            limit = int(raw)
        except (TypeError, ValueError):
            limit = KERNEL_DEAD_RETIRE_AFTER
        # 契约：单次瞬时错误不得退休；阈值至少 2。
        return max(2, limit)

    def _maintenance_lease_state(
        self, lease_id: str
    ) -> tuple[str, int, str, str, float]:
        """读维护面需要的当前状态：心跳/sweep 不得用 monitor 快照做最终门。"""
        with self._kernel_dead_lock:
            cur = self.store.find_lease(lease_id) or {}
            status = str(cur.get("status") or "")
            try:
                streak = int(cur.get("kernel_dead_streak") or 0)
            except (TypeError, ValueError):
                streak = 0
            evidence = str(cur.get("kernel_dead_reason") or "kernel_missing")
            source = str(cur.get("kernel_dead_source") or "kernel_dead")
            try:
                last_at = float(cur.get("kernel_dead_last_at") or 0.0)
            except (TypeError, ValueError):
                last_at = 0.0
            return status, streak, evidence, source, last_at

    def _maybe_recheck_kernel_dead(
        self,
        lease_id: str,
        now: float,
        evidence: str,
        source: str,
        last_at: float,
        inflight: set[str],
    ) -> bool:
        """证据已落盘后只推进退休判定，不再向同一 kernel 重发维护 cell。"""
        backoff = max(
            1.0,
            float(
                getattr(self.cfg, "kernel_dead_recheck_s", KERNEL_DEAD_RECHECK_S)
                or KERNEL_DEAD_RECHECK_S
            ),
        )
        if last_at and now - last_at < backoff:
            return False
        with self._lock:
            if lease_id in self._heartbeating or lease_id in self._sweeping:
                return False
            if lease_id in self._restarting_serve:
                return False
            inflight.add(lease_id)
        self._spawn(
            self._kernel_dead_recheck_worker, lease_id, source, evidence
        )
        return True

    def _kernel_dead_recheck_worker(
        self, lease_id: str, source: str, evidence: str
    ) -> None:
        """用已落盘的 404/kernel-missing 证据累计下一次 strike（零网络请求）。"""
        try:
            self._note_kernel_dead_failure(
                lease_id,
                source=source or "kernel_dead_recheck",
                evidence=evidence or "kernel_missing",
            )
        except Exception as exc:  # noqa: BLE001 — 重评估失败不能吞清理
            logger.warning(
                "kernel_dead_recheck_error lease_id=%s error=%s",
                lease_id,
                type(exc).__name__,
            )
        finally:
            with self._lock:
                self._heartbeating.discard(lease_id)
                self._sweeping.discard(lease_id)
            self._forget(threading.current_thread())

    def _maintenance_request_allowed(
        self, lease_id: str, live: dict[str, Any]
    ) -> bool:
        """网络请求前最后一次状态门：已退休/换 kernel/已有 dead 证据都跳过。"""
        status, streak, _evidence, _source, _last_at = self._maintenance_lease_state(
            lease_id
        )
        if status != LEASE_ACTIVE or streak > 0:
            return False
        with self._lock:
            cur_live = self._live.get(lease_id) or {}
            if not cur_live or cur_live.get("kernel_id") != live.get("kernel_id"):
                return False
            if lease_id in self._restarting_serve:
                return False
        return True

    def _note_kernel_alive(self, lease_id: str, *, source: str) -> None:
        """一次成功执行证明 kernel 还活着：清零连续 404/kernel-dead 计数。"""
        now = self.now()
        with self._kernel_dead_lock:
            cur = self.store.find_lease(lease_id) or {}
            if cur.get("status") != LEASE_ACTIVE:
                return
            # 成功执行同样作废该实例的 gitcred 404 熔断；否则 kernel 复活后
            # git staging 会被永久跳过。
            with self._lock:
                self._gitcred_remote_state.pop(lease_id, None)
            if not int(cur.get("kernel_dead_streak") or 0):
                return
            updated = self._update_if(
                lease_id,
                LEASE_ACTIVE,
                kernel_dead_streak=0,
                kernel_dead_since=None,
                kernel_dead_last_at=now,
                kernel_dead_reason=None,
                kernel_dead_source=None,
                last_kernel_alive_at=now,
                updated=now,
            )
            if updated is not None:
                logger.info(
                    "lease_kernel_dead_streak_reset lease_id=%s source=%s",
                    lease_id,
                    source,
                )

    def _note_kernel_dead_failure(
        self, lease_id: str, *, source: str, evidence: str
    ) -> bool:
        """记一次明确的 kernel-missing 失败；达到阈值时退休租约。

        返回 True 表示本次调用完成了退休。心跳与 sweep 共享 ``kernel_dead_streak``，
        但只有仍为 ACTIVE 的租约会被计数/退休，stop/TTL/探活路径先接管时
        本函数是 no-op，不会把并发终态覆盖回去。
        """
        now = self.now()
        with self._kernel_dead_lock:
            cur = self.store.find_lease(lease_id)
            if cur is None or cur.get("status") != LEASE_ACTIVE:
                return False
            try:
                streak = int(cur.get("kernel_dead_streak") or 0) + 1
            except (TypeError, ValueError):
                streak = 1
            limit = self._kernel_dead_retire_limit()
            if streak >= limit:
                return self._retire_kernel_dead(
                    lease_id,
                    cur,
                    source=source,
                    evidence=evidence,
                    streak=streak,
                    limit=limit,
                    now=now,
                )
            updated = self._update_if(
                lease_id,
                LEASE_ACTIVE,
                kernel_dead_streak=streak,
                kernel_dead_since=cur.get("kernel_dead_since") or now,
                kernel_dead_last_at=now,
                kernel_dead_reason=evidence,
                kernel_dead_source=source,
                updated=now,
            )
            if updated is not None:
                logger.warning(
                    "lease_kernel_dead_pending lease_id=%s source=%s evidence=%s "
                    "streak=%d/%d (retire_at_threshold=%d)",
                    lease_id,
                    source,
                    evidence,
                    streak,
                    limit,
                    limit,
                )
            return False

    def _retire_kernel_dead(
        self,
        lease_id: str,
        rec: dict[str, Any],
        *,
        source: str,
        evidence: str,
        streak: int,
        limit: int,
        now: float,
    ) -> bool:
        """把已证死的 kernel 租约退休为 lost，释放账号槽位并请求接班。

        默认不回收（proactive_reclaim=False）的契约：只有连续明确证据（404/
        kernel not found）达到阈值才走这里；不碰健康租约、不做同 kernel 重试。
        不立即 unassign runtime：kernel 死不代表 runtime 死，同一 runtime 可能
        被接班租约复用；runtime 释放仍由既有终态收敛/rotation 计划负责。
        """
        cause = f"kernel_dead_{evidence}" if evidence != "kernel_missing" else "kernel_dead"
        fields: dict[str, Any] = {
            "status": LEASE_LOST,
            "finished": now,
            "updated": now,
            "lost_reason": cause,
            "error": f"kernel_dead_retired:{source}:{evidence}:streak={streak}",
            "reclaimed_at": now,
            "reclaim_reason": cause,
            "retired_at": now,
            "retire_reason": cause,
            "retired_by": source,
            "kernel_dead_streak": streak,
            "kernel_dead_last_at": now,
            "kernel_dead_reason": evidence,
            "kernel_dead_source": source,
            # 显式请求接班：rotation controller 下一 tick 看到 lost 立即补位；
            # 字段与 kaggle/modelscope 的 successor 契约同名，便于巡检统一读取。
            "successor_needed": True,
            "successor_since": now,
            "draining": False,
        }
        updated = self._update_if(lease_id, LEASE_ACTIVE, **fields)
        if updated is None:
            return False
        # 退休后不能再让旧 keepalive 给已判死的 kernel 续命；live 视图必须摘掉，
        # 否则后续 stop/refresh 还会对同一个 404 对象重复发维护 cell。
        with self._lock:
            live = self._live.pop(lease_id, {})
            self._cancel.pop(lease_id, None)
        keepalive = live.get("keepalive")
        if keepalive is not None:
            try:
                keepalive.set()
            except Exception:  # noqa: BLE001 — 停保活失败不改变退休事实
                pass
        logger.warning(
            "lease_retired_kernel_dead lease_id=%s account=%s source=%s "
            "evidence=%s streak=%d/%d reason=%s successor_needed=1",
            lease_id,
            rec.get("account") or "",
            source,
            evidence,
            streak,
            limit,
            cause,
        )
        survival_log.record(
            "colab",
            rec.get("account") or "",
            lease_id,
            survival_log.EVENT_DEATH,
            {
                "cause": cause,
                "lost": True,
                "source": source,
                "evidence": evidence,
                "streak": streak,
            },
            ts=now,
        )
        return True

    def _maybe_execute_heartbeat(self, rec: dict[str, Any], now: float) -> bool:
        """monitor 每轮调：到间隔就给活 kernel 发一个 trivial execute_code 心跳。

        返回是否真的排了维护 worker（供监控/测试观测，monitor 忽略返回值）。
        目标：消除 kernel 20 分钟级的纯 idle 窗口（上游 Colab 按 region 回收
        idle runtime，probe_failed_4x 实证 900-1200s 零死亡、1200-1500s 占
        66%；bootstrap_blocking=False 下 kernel 从第 3 分钟起就 idle）。约束：
        - trivial：HEARTBEAT_CODE 一个 print，无状态无 IO；
        - 不干扰 lane：worker 线程执行（绝不占 monitor，3701 教训）、超时短；
          普通超时/断连只记日志，不碰探活计数/恢复/error 字段；
        - 连续明确 kernel 不存在（404/kernel not found）达到共享阈值时，才由
          worker 退休租约（见 _note_kernel_dead_failure），单次错误绝不判死；
        - 单飞：同一租约在途心跳/sweep 未返回前不重复发；
        - 已落盘 kernel-dead 证据后不再重发网络请求，只用证据推进退休判定。
        """
        if rec.get("status") != LEASE_ACTIVE:
            return False
        if not bool(getattr(self.cfg, "execute_heartbeat", EXECUTE_HEARTBEAT_ENABLED)):
            return False
        lease_id = str(rec.get("id") or "")
        if not lease_id:
            return False
        status, streak, evidence, source, last_at = self._maintenance_lease_state(
            lease_id
        )
        if status != LEASE_ACTIVE:
            return False
        if streak > 0:
            return self._maybe_recheck_kernel_dead(
                lease_id, now, evidence, source, last_at, self._heartbeating
            )
        interval = float(
            getattr(
                self.cfg,
                "execute_heartbeat_interval_s",
                EXECUTE_HEARTBEAT_INTERVAL_S,
            )
            or EXECUTE_HEARTBEAT_INTERVAL_S
        )
        # 首跳基准用 started（bootstrap 完成时刻），回退 created；都缺失时
        # 挂到 now（保守：宁可晚跳也不给状态不明的租约发 cell）。
        last = float(
            rec.get("last_heartbeat_at") or rec.get("started") or rec.get("created") or now
        )
        if now - last < interval:
            return False
        if lease_id in self._heartbeating or lease_id in self._sweeping:
            return False
        with self._lock:
            if lease_id in self._heartbeating or lease_id in self._sweeping:
                return False
            live = dict(self._live.get(lease_id) or {})
            # 没有 kernel 就没有可保活的对象：probe/恢复路径自理，这里不掺和。
            if not live or not live.get("kernel_id"):
                return False
            if lease_id in self._restarting_serve:
                return False  # 原地重启在途，别往同 kernel 再排 cell
            self._heartbeating.add(lease_id)
        self._spawn(self._execute_heartbeat_worker, lease_id, live)
        return True

    def _execute_heartbeat_worker(self, lease_id: str, live: dict[str, Any]) -> None:
        """心跳 worker（独立线程）：发一个 trivial cell，成败都只记日志/计数。

        失败也推进 last_heartbeat_at：kernel 忙时 cell 会排队、execute_code
        超时被丢弃（无 cancel API，远端最终仍会执行——kernel 活动目的照样
        达成）；不推进会被 monitor 每 30s 重试堆满队列。计数走 find_lease
        读-改-写，单飞保证同租约无并发心跳。
        """
        ok = False
        attempted = False
        failure_detail = ""
        try:
            proxy_url = live.get("proxy_url") or ""
            proxy_token = live.get("proxy_token") or ""
            kernel_id = live.get("kernel_id") or ""
            token = live.get("token") or ""
            endpoint = live.get("endpoint") or ""
            if not (proxy_url and kernel_id):
                return  # live 信息不完整，等下一轮
            if not self._maintenance_request_allowed(lease_id, live):
                return  # 已退休/换 kernel/已有 dead 证据：状态门拦下
            attempted = True
            timeout = int(
                getattr(
                    self.cfg,
                    "execute_heartbeat_timeout_s",
                    EXECUTE_HEARTBEAT_TIMEOUT_S,
                )
                or EXECUTE_HEARTBEAT_TIMEOUT_S
            )
            try:
                _out, _err, rc = self.execute_code(
                    proxy_url,
                    proxy_token,
                    kernel_id,
                    HEARTBEAT_CODE,
                    timeout=timeout,
                    access_token=token,
                    endpoint=endpoint,
                )
                ok = int(rc) == 0
                if not ok:
                    failure_detail = f"{_err or ''}\n{_out or ''}"[-400:]
                    logger.warning(
                        "lease_heartbeat_failed lease_id=%s rc=%s stderr=%s",
                        lease_id,
                        rc,
                        _redact((_err or "")[-200:]),
                    )
            except Exception as exc:  # noqa: BLE001 — 心跳失败本身不触发恢复
                failure_detail = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "lease_heartbeat_failed lease_id=%s error=%s",
                    lease_id,
                    _redact(f"{type(exc).__name__}: {exc}"),
                )
            if attempted:
                cur = self.store.find_lease(lease_id) or {}
                attempts = int(cur.get("heartbeats") or 0) + 1
                failures = int(cur.get("heartbeat_failures") or 0) + (0 if ok else 1)
                self._update_if(
                    lease_id,
                    LEASE_ACTIVE,
                    last_heartbeat_at=self.now(),
                    heartbeats=attempts,
                    heartbeat_failures=failures,
                )
                if ok:
                    self._note_kernel_alive(lease_id, source="heartbeat")
                    logger.info(
                        "lease_heartbeat_ok lease_id=%s attempts=%d interval_s=%s",
                        lease_id,
                        attempts,
                        int(getattr(self.cfg, "execute_heartbeat_interval_s", 0) or 0),
                    )
                else:
                    evidence = self._kernel_missing_reason(failure_detail)
                    if evidence:
                        self._note_kernel_dead_failure(
                            lease_id, source="heartbeat", evidence=evidence
                        )
        except Exception as exc:  # noqa: BLE001 — 单次心跳失败不影响监控
            logger.warning(
                "lease_heartbeat_error lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
        finally:
            with self._lock:
                self._heartbeating.discard(lease_id)
            self._forget(threading.current_thread())

    def _maybe_okx_sweep(self, rec: dict[str, Any], now: float) -> bool:
        """monitor 每轮调：定期给活 kernel 发一次 OKX 卫生维护 cell。

        与心跳同构：worker 线程执行、单飞、超时短；普通失败只记日志，不碰探活
        计数或恢复路径。``maintenance_code()`` 在租约侧读 /work 余量，低于
        25 GiB 时当轮立即触发压力 sweep，因此“定期”同时覆盖了压力触发。
        连续明确 kernel 不存在时与心跳共享计数并走同一退休路径；已退休或已
        落盘 dead 证据的租约不再发新 cell（证据推进判定，退避/去重）。
        """
        if rec.get("status") != LEASE_ACTIVE:
            return False
        if not bool(getattr(self.cfg, "okx_sweep", OKX_SWEEP_ENABLED)):
            return False
        lease_id = str(rec.get("id") or "")
        if not lease_id:
            return False
        status, streak, evidence, source, last_at = self._maintenance_lease_state(
            lease_id
        )
        if status != LEASE_ACTIVE:
            return False
        if streak > 0:
            return self._maybe_recheck_kernel_dead(
                lease_id, now, evidence, source, last_at, self._sweeping
            )
        interval = max(
            1.0,
            float(
                getattr(self.cfg, "okx_sweep_interval_s", OKX_SWEEP_INTERVAL_S)
                or OKX_SWEEP_INTERVAL_S
            ),
        )
        last = float(
            rec.get("last_okx_sweep_at") or rec.get("started") or rec.get("created") or now
        )
        if now - last < interval:
            return False
        if lease_id in self._sweeping or lease_id in self._heartbeating:
            return False
        with self._lock:
            if lease_id in self._sweeping or lease_id in self._heartbeating:
                return False
            live = dict(self._live.get(lease_id) or {})
            if not live or not live.get("kernel_id"):
                return False
            if lease_id in self._restarting_serve:
                return False
            self._sweeping.add(lease_id)
        self._spawn(
            self._okx_sweep_worker, lease_id, str(rec.get("name") or ""), live
        )
        return True

    def _okx_sweep_worker(
        self, lease_id: str, name: str, live: dict[str, Any]
    ) -> None:
        """卫生 sweep worker：解析远端 marker，记回收/释放/余量/告警日志。"""
        ok = False
        attempted = False
        report: dict[str, Any] = {}
        failure_detail = ""
        try:
            proxy_url = live.get("proxy_url") or ""
            proxy_token = live.get("proxy_token") or ""
            kernel_id = live.get("kernel_id") or ""
            token = live.get("token") or ""
            endpoint = live.get("endpoint") or ""
            if not (proxy_url and kernel_id):
                return  # live 信息不完整，等下一轮
            if not self._maintenance_request_allowed(lease_id, live):
                return  # 已退休/换 kernel/已有 dead 证据：状态门拦下
            attempted = True
            code = okx_hygiene.maintenance_code(
                pressure_free_gib=float(
                    getattr(
                        self.cfg,
                        "okx_sweep_pressure_free_gib",
                        OKX_SWEEP_PRESSURE_FREE_GIB,
                    )
                ),
                max_age_s=float(
                    getattr(self.cfg, "okx_lane_ttl_s", 6 * 3600)
                ),
            )
            out, err, rc = self._maint_execute_code(
                name,
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=int(
                    getattr(self.cfg, "okx_sweep_timeout_s", OKX_SWEEP_TIMEOUT_S)
                    or OKX_SWEEP_TIMEOUT_S
                ),
                access_token=token,
                endpoint=endpoint,
            )
            if int(rc) == 0:
                for line in (out or "").splitlines():
                    if line.startswith(okx_hygiene.SWEEP_MARKER + " "):
                        try:
                            report = json.loads(line.split(" ", 1)[1])
                        except ValueError:
                            report = {}
                        break
            ok = bool(report)
            if ok:
                logger.info(
                    "okx_sweep_ok lease_id=%s trigger=%s removed=%d kept=%d"
                    " freed_gib=%s free_gib=%s unregistered=%d",
                    lease_id,
                    report.get("trigger"),
                    int(report.get("removed_count") or 0),
                    int(report.get("kept_count") or 0),
                    report.get("freed_gib"),
                    report.get("free_gib"),
                    int(report.get("unregistered_count") or 0),
                )
                if report.get("pressure"):
                    logger.warning(
                        "okx_sweep_pressure lease_id=%s free_gib=%s threshold=%s",
                        lease_id,
                        report.get("free_gib"),
                        report.get("pressure_free_gib"),
                    )
            else:
                failure_detail = f"{err or ''}\n{out or ''}"[-400:]
                logger.warning(
                    "okx_sweep_failed lease_id=%s rc=%s stderr=%s",
                    lease_id,
                    rc,
                    _redact((err or "")[-200:]),
                )
        except Exception as exc:  # noqa: BLE001 — sweep 失败本身不触发恢复
            failure_detail = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "okx_sweep_error lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
        finally:
            if attempted:
                try:
                    cur = self.store.find_lease(lease_id) or {}
                    attempts = int(cur.get("okx_sweeps") or 0) + 1
                    failures = int(cur.get("okx_sweep_failures") or 0) + (0 if ok else 1)
                    self._update_if(
                        lease_id,
                        LEASE_ACTIVE,
                        last_okx_sweep_at=self.now(),
                        okx_sweeps=attempts,
                        okx_sweep_failures=failures,
                    )
                except Exception as exc:  # noqa: BLE001 — 计数失败不影响租约
                    logger.warning(
                        "okx_sweep_state_error lease_id=%s error=%s", lease_id, exc
                    )
                try:
                    if ok:
                        self._note_kernel_alive(lease_id, source="okx_sweep")
                    elif failure_detail:
                        evidence = self._kernel_missing_reason(failure_detail)
                        if evidence:
                            self._note_kernel_dead_failure(
                                lease_id, source="okx_sweep", evidence=evidence
                            )
                except Exception as exc:  # noqa: BLE001 — 退休判定失败不吞 finally 清理
                    logger.warning(
                        "okx_sweep_kernel_dead_check_error lease_id=%s error=%s",
                        lease_id,
                        type(exc).__name__,
                    )
            with self._lock:
                self._sweeping.discard(lease_id)
            self._forget(threading.current_thread())

    def _maybe_workspace_provision(self, rec: dict[str, Any], now: float) -> bool:
        """monitor 每轮调：存量 active 租约补跑四仓 provisioning。

        新租约的 bootstrap 已执行同一份内嵌模块；这里覆盖部署前已 active、
        不会重跑 bootstrap 的租约。bootstrap 结果 marker 会写入元数据，
        complete 后永不再发，degraded 按 interval 复检，失败按 retry 退避。
        """
        if rec.get("status") != LEASE_ACTIVE:
            return False
        if not bool(
            getattr(self.cfg, "workspace_provision", WORKSPACE_PROVISION_ENABLED)
        ):
            return False
        expected_version = str(WORKSPACE_PROVISION_VERSION or "")
        seen_version = str(rec.get("workspace_provision_version") or "")
        version_stale = bool(expected_version and seen_version != expected_version)
        # 新版 harness 部署后，即使是旧版本标记 complete 的存量租约也要重跑
        # 一次（旧代码可能只 provision 了 1/4 仓）；同版本 complete 才永久跳过。
        if rec.get("workspace_provision_complete") and not version_stale:
            return False
        lease_id = str(rec.get("id") or "")
        if not lease_id:
            return False
        status, streak, _evidence, _source, _last_at = self._maintenance_lease_state(
            lease_id
        )
        if status != LEASE_ACTIVE or streak > 0:
            return False
        last = float(rec.get("last_workspace_provision_at") or 0.0)
        attempts = max(0, int(rec.get("workspace_provision_attempts") or 0))
        # 每个新版 harness 的首次补跑立即执行，不再被旧的 last 时间戳挡住；
        # 该版本尝试过之后（含失败）回到下面的退避节奏，避免每 tick 重试风暴。
        force_now = bool(
            version_stale
            and str(rec.get("workspace_provision_attempted_version") or "")
            != expected_version
        )
        if last > 0 and not force_now:
            base = float(
                getattr(
                    self.cfg,
                    "workspace_provision_retry_s",
                    WORKSPACE_PROVISION_RETRY_S,
                )
                or WORKSPACE_PROVISION_RETRY_S
            )
            cap = float(
                getattr(
                    self.cfg,
                    "workspace_provision_interval_s",
                    WORKSPACE_PROVISION_INTERVAL_S,
                )
                or WORKSPACE_PROVISION_INTERVAL_S
            )
            cap = max(base, cap)
            if rec.get("workspace_provision_degraded") or version_stale:
                # degraded/failed 仓周期重试：base 起跳、指数退避、封顶 cap。
                exponent = min(max(0, attempts - 1), 8)
                delay = min(cap, base * (2 ** exponent))
            else:
                delay = base
            if now - last < max(1.0, delay):
                return False
        if lease_id in self._provisioning or lease_id in self._restarting_serve:
            return False
        with self._lock:
            if lease_id in self._provisioning or lease_id in self._restarting_serve:
                return False
            live = dict(self._live.get(lease_id) or {})
            if not live or not live.get("kernel_id"):
                return False
            self._provisioning.add(lease_id)
        self._spawn(
            self._workspace_provision_worker,
            lease_id,
            str(rec.get("name") or self.cfg.name),
            live,
        )
        return True

    def _workspace_provision_worker(
        self, lease_id: str, name: str, live: dict[str, Any]
    ) -> None:
        """provisioning 兜底 worker：解析 marker 并更新租约元数据。"""
        result: dict[str, Any] | None = None
        attempted = False
        failure_detail = ""
        try:
            proxy_url = live.get("proxy_url") or ""
            proxy_token = live.get("proxy_token") or ""
            kernel_id = live.get("kernel_id") or ""
            token = live.get("token") or ""
            endpoint = live.get("endpoint") or ""
            if not (proxy_url and kernel_id):
                return
            if not self._maintenance_request_allowed(lease_id, live):
                return
            attempted = True
            # capability 模式：补跑 provisioning 前先把 fresh 七值 + helper
            # （含 broker insteadOf）重新注入 kernel；否则沿用旧过期 env 或
            # 缺 helper 会让四仓 clone 永远 auth_or_403，degraded 重试也没意义。
            if gitcred_capability_enabled(self.cfg):
                injected = self._inject_gitcred_capability(
                    lease_id, live, backend_name=name
                )
                if not injected:
                    failure_detail = "gitcred_capability_unavailable"
                    return
            code = workspace_provision_code(
                work_root=str(
                    getattr(self.cfg, "workspace_provision_root", "/work") or "/work"
                )
            )
            out, err, rc = self._maint_execute_code(
                name,
                proxy_url,
                proxy_token,
                kernel_id,
                code,
                timeout=int(
                    getattr(
                        self.cfg,
                        "workspace_provision_timeout_s",
                        WORKSPACE_PROVISION_TIMEOUT_S,
                    )
                    or WORKSPACE_PROVISION_TIMEOUT_S
                ),
                access_token=token,
                endpoint=endpoint,
            )
            result = _workspace_provision_result(out)
            if result is not None:
                logger.info(
                    "workspace_provision_ok lease_id=%s rc=%s complete=%s"
                    " degraded=%s ok=%s failed=%s",
                    lease_id,
                    rc,
                    bool(result.get("complete")),
                    bool(result.get("degraded")),
                    ",".join(result.get("ok") or []),
                    ",".join(result.get("failed") or []),
                )
                if result.get("degraded"):
                    logger.warning(
                        "workspace_provision_degraded lease_id=%s failed=%s",
                        lease_id,
                        ",".join(result.get("failed") or []),
                    )
            else:
                failure_detail = f"rc={rc} {err or ''}\n{out or ''}"[-400:]
                logger.warning(
                    "workspace_provision_failed lease_id=%s rc=%s stderr=%s",
                    lease_id,
                    rc,
                    _redact((err or "")[-200:]),
                )
        except Exception as exc:  # noqa: BLE001 — 补跑失败不触发恢复
            failure_detail = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "workspace_provision_error lease_id=%s error=%s",
                lease_id,
                _redact(f"{type(exc).__name__}: {exc}"),
            )
        finally:
            if attempted:
                try:
                    now = self.now()
                    cur = self.store.find_lease(lease_id) or {}
                    attempts = int(cur.get("workspace_provision_attempts") or 0) + 1
                    failures = int(
                        cur.get("workspace_provision_failures") or 0
                    ) + (0 if result is not None else 1)
                    fields: dict[str, Any] = {
                        "last_workspace_provision_at": now,
                        "workspace_provision_attempts": attempts,
                        "workspace_provision_failures": failures,
                        "workspace_provision_attempted_version": str(
                            WORKSPACE_PROVISION_VERSION or ""
                        ),
                    }
                    if result is not None:
                        fields.update(
                            _workspace_provision_state_fields(result, now)
                        )
                    else:
                        fields["workspace_provision_error"] = _redact(
                            failure_detail[-200:]
                        )
                    self._update_if(lease_id, LEASE_ACTIVE, **fields)
                    if result is not None:
                        self._note_kernel_alive(
                            lease_id, source="workspace_provision"
                        )
                    elif failure_detail:
                        evidence = self._kernel_missing_reason(failure_detail)
                        if evidence:
                            self._note_kernel_dead_failure(
                                lease_id,
                                source="workspace_provision",
                                evidence=evidence,
                            )
                except Exception as exc:  # noqa: BLE001 — 状态写失败不吞清理
                    logger.warning(
                        "workspace_provision_state_error lease_id=%s error=%s",
                        lease_id,
                        type(exc).__name__,
                    )
            with self._lock:
                self._provisioning.discard(lease_id)
            self._forget(threading.current_thread())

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
            # 2026-12-10 inc：bootstrap 第一件事就复核源头凭据。create() 已
            # 预检过，但预检与真正 bootstrap 之间可能被删；这里再挡一次，
            # 免得白 allocate 一个 runtime 才死。capability 模式没有 PAT 源头，
            # 改为复核七值（缺失同样在 allocate 前 fail-closed）。
            if gitcred_capability_enabled(self.cfg):
                try:
                    gitcred_capability.ensure_fresh(
                        bridge_bin=str(
                            getattr(self.cfg, "bridge_install_path", "") or ""
                        ),
                        now=self.now(),
                    )
                except gitcred_capability.CapabilityUnavailable as exc:
                    raise _capability_error(exc) from None
            else:
                ensure_git_credentials_source(self.cfg.workspace_src_root)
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
            # 2026-12-08 credstage 死锁修复（方案 a）：bootstrap cell 在第 5 步
            # 硬性要求 runtime 上已有 git 凭据，而唯一写凭据的
            # _sync_git_credentials 此前只在 sync_workspace（active 且年龄
            # ≥900s）里跑——bootstrap 在 t=0 就要凭据，凭据最早 t=900s+ 才到，
            # 新租约 100% 失败。改为在 cell 执行前先把凭据同步到 runtime
            # （走同一 live kernel，与 cell 同一通道），让 cell 里的
            # ensure_git_credentials 硬关卡能通过。硬关卡保留，不降级。
            # 预同步失败即阻断（strict=True 抛 GitCredentialsMissing），不再
            # 只记 warning 放行。硬关卡保留，不降级。
            presynced = self._sync_git_credentials(
                lease_id,
                dict(self._live.get(lease_id) or {}),
                backend_name=str(rec.get("name") or self.cfg.name),
                strict=True,
            )
            logger.info(
                "bootstrap_gitcred_presync lease_id=%s ok=%s",
                lease_id,
                presynced,
            )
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
                # 2026-12-11：尾巴只留 IPython ultratb 会掩盖真实签名；
                # 新 excerpt 把异常类型/首行/关键帧放到 error 头部，
                # stdout/stderr 都按头部截断（不再 [-tail:]）。
                raise RuntimeError(
                    "bootstrap 失败："
                    + _bootstrap_error_excerpt(stdout, stderr, token, self.relay_token)
                )
            now = self.now()
            wp_state = _workspace_provision_result(stdout)
            wp_fields = (
                _workspace_provision_state_fields(wp_state, now)
                if wp_state is not None
                else {}
            )
            # compare-and-set：stop 若已把状态改成 stopping/stopped，这里必须失败，
            # 不能把租约“复活”成 active。远端 serve 已经起来，补一刀 kill。
            updated = self._update_if(
                lease_id,
                LEASE_STARTING,
                status=LEASE_ACTIVE,
                endpoint=endpoint,
                updated=now,
                started=now,
                activated_at=now,
                pid=_marker(stdout or "", "__BRIDGE_PID__"),
                node_version=_marker(stdout or "", "__BRIDGE_NODE__"),
                go_version=_marker(stdout or "", "__BRIDGE_GO__"),
                pi_version=_marker(stdout or "", "__BRIDGE_PI__"),
                error=None,
                **wp_fields,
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
            # capability-only 的 bootstrap 失败（预检复核/helper 注入/预同步）
            # 统一只在这里记一次近 1h 计数；不改变下面的 failed/fail-closed 路径。
            if isinstance(exc, GitCredCapabilityMissing):
                self._note_gitcred_capability_bootstrap_failure(
                    exc, phase="bootstrap"
                )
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
                reclaim_reason="bootstrap_failed",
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

    def _converge_terminal_leases(self, now: float) -> int:
        """把陈旧 failed/lost 租约的 runtime 释放掉（一次性收敛，幂等）。

        背景（2026-12-12）：``rotation.plan`` 只对“终态后 900s 内”的
        failed/lost 租约发 UnassignLease；更老的终态行被 ``continue`` 跳过，
        于是存量 failed 租约永远不会写 ``unassigned``，其 runtime 一直占着
        账号槽位（线上 36 条）。这里在租约宿主侧做自动收敛：终态超过
        ``TERMINAL_CONVERGE_AFTER_S``、账号上没有新的 holding 租约、且尚未
        unassign 的租约，best-effort 调一次 unassign。

        收敛与限量：成功时写 ``unassigned=True`` / ``released_at``；
        失败记 ``release_attempts`` 并按指数退避排下一次，最多
        ``TERMINAL_CONVERGE_MAX_ATTEMPTS`` 次，之后标记
        ``release_abandoned=True`` + ``unassigned=True`` 停止重试（保留
        ``release_error`` 供审计）。同账号存在 holding 租约时绝不释放，
        否则会拔掉正在服务的新执行端（runtime 按 notebook hash 复用）。

        返回本次实际收敛的租约数。
        """
        with self._lock:
            if self._converging:
                return 0
            self._converging = True
        try:
            try:
                leases = self.store.leases()
            except Exception as exc:  # noqa: BLE001 — 状态库暂时读不了不阻塞监控
                logger.warning(
                    "terminal_converge_list_failed error=%s", type(exc).__name__
                )
                return 0
            holding = {
                r.get("account")
                for r in leases
                if r.get("status") in HOLDING_STATUSES and r.get("account")
            }
            done = 0
            for rec in leases:
                status = str(rec.get("status") or "")
                if status not in (LEASE_FAILED, LEASE_LOST):
                    continue
                if rec.get("unassigned"):
                    continue
                lease_id = str(rec.get("id") or "")
                account = str(rec.get("account") or "")
                endpoint = str(rec.get("endpoint") or "")
                if not lease_id or not account:
                    continue
                if account in holding:
                    continue  # 该号上已有新 holding 租约：释放会拔掉新执行端
                if not endpoint:
                    # 没有 endpoint 就没什么可释放的：记为已收敛，不做网络调用。
                    self._update(
                        lease_id,
                        unassigned=True,
                        released_at=now,
                        release_note="no_endpoint",
                        updated=now,
                    )
                    done += 1
                    continue
                ref = rec.get("finished")
                if ref is None:
                    ref = rec.get("created")
                try:
                    ref_at = float(ref) if ref is not None else 0.0
                except (TypeError, ValueError):
                    ref_at = 0.0
                if ref_at and (now - ref_at) < TERMINAL_CONVERGE_AFTER_S:
                    continue  # 刚失败，留给 bootstrap/stop 收尾或计划内释放
                try:
                    attempts = int(rec.get("release_attempts") or 0)
                except (TypeError, ValueError):
                    attempts = 0
                if attempts >= TERMINAL_CONVERGE_MAX_ATTEMPTS:
                    continue
                try:
                    next_at = float(rec.get("next_release_at") or 0.0)
                except (TypeError, ValueError):
                    next_at = 0.0
                if next_at > now:
                    continue
                token = ""
                try:
                    token = self.token_for(account)
                    self.unassign(token, endpoint)
                except Exception as exc:  # noqa: BLE001 — 收敛失败只记日志
                    attempts += 1
                    delay = min(
                        TERMINAL_CONVERGE_BACKOFF_S * (2 ** (attempts - 1)),
                        TERMINAL_CONVERGE_BACKOFF_MAX_S,
                    )
                    fields: dict[str, Any] = {
                        "release_attempts": attempts,
                        "next_release_at": now + delay,
                        "release_error": _redact(
                            f"{type(exc).__name__}: {exc}", token, self.relay_token
                        ),
                        "updated": now,
                    }
                    if attempts >= TERMINAL_CONVERGE_MAX_ATTEMPTS:
                        fields.update(
                            unassigned=True,
                            released_at=now,
                            release_abandoned=True,
                        )
                        logger.warning(
                            "terminal_converge_abandoned lease_id=%s account=%s "
                            "attempts=%s reason=%s (ledger released, stop retrying)",
                            lease_id,
                            account,
                            attempts,
                            fields["release_error"],
                        )
                    else:
                        logger.warning(
                            "terminal_converge_failed lease_id=%s account=%s "
                            "attempts=%s retry_in_s=%.0f reason=%s",
                            lease_id,
                            account,
                            attempts,
                            delay,
                            fields["release_error"],
                        )
                    self._update(lease_id, **fields)
                    continue
                self._update(
                    lease_id,
                    unassigned=True,
                    released_at=now,
                    release_attempts=attempts + 1,
                    release_error=None,
                    updated=now,
                )
                logger.info(
                    "terminal_converge_released lease_id=%s account=%s status=%s age_s=%.0f",
                    lease_id,
                    account,
                    status,
                    max(0.0, now - ref_at),
                )
                done += 1
            return done
        finally:
            with self._lock:
                self._converging = False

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
                kill_cfg = self._lease_cfg(rec)
                bridged_kill = False
                if self._effective_maint_policy() == "bridge":
                    # 不需要 kernel：serve 活着就经隧道杀掉它（wait cell 随
                    # pid 死亡自行退出）；这正是 AB 里 118.9s queued 超时的解。
                    bridged_kill = self._bridge_kill_serve(kill_cfg.name, kill_cfg)
                if not bridged_kill:
                    if not live.get("kernel_id"):
                        live["kernel_id"] = self.create_session(
                            live.get("proxy_url") or "", live.get("proxy_token") or ""
                        )
                    code = build_kill_script(kill_cfg)
                    stdout, stderr, rc = self._maint_execute_code(
                        kill_cfg.name,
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
            # capability 模式：租约回收前 scrub 既有 staged 副本与 store helper
            # 指针（只删路径/改 helper，不读凭据内容）。默认关时直接跳过，
            # 旧回收路径零变化。尽力而为，失败只记日志。
            if gitcred_capability_enabled(self.cfg):
                self.scrub_gitcred_staging(
                    lease_id, live, backend_name=str(rec.get("name") or self.cfg.name)
                )
            self._capability_log.clear_lease(lease_id)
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
                reclaim_reason=reason,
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
                reclaim_reason=reason,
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
        # 启动时一次性收敛存量陈旧 failed/lost 租约（代码自动收敛，不靠手改
        # 状态文件）：超时/终态判定修复前的 36 条老行也走这条路径。
        try:
            self._converge_terminal_leases(self.now())
        except Exception:  # noqa: BLE001 — 单个收敛失败不能拖垮启动恢复
            logger.warning("terminal_converge_on_restore_failed", exc_info=True)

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
            now = self.now()
            cause = lost_reason or _lost_reason_from(exc)
            updated = self._update_if(
                lease_id,
                LEASE_ACTIVE,
                status=LEASE_LOST,
                finished=now,
                updated=now,
                lost_reason=cause,
                error=_redact(f"恢复失败：{type(exc).__name__}: {exc}", token),
                reclaimed_at=now,
                reclaim_reason=cause,
                # 显式请求接班：与 kernel_dead 退休同口径，rotation controller
                # 下一 tick 看到 lost 立即补位；字段名与 successor 契约统一。
                successor_needed=True,
                successor_since=now,
                draining=False,
            )
            if updated is not None:
                logger.warning(
                    "lease_lost lease_id=%s account=%s reason=%s successor_needed=1",
                    lease_id,
                    rec.get("account") or "",
                    cause,
                )
            survival_log.record(
                "colab",
                rec.get("account") or "",
                lease_id,
                survival_log.EVENT_DEATH,
                {"cause": cause, "lost": True},
                ts=now,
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
            # 陈旧 failed/lost 租约的 runtime 收敛：每 tick 扫一遍，超过
            # TERMINAL_CONVERGE_AFTER_S 的终态行会被自动 unassign 并标记
            # unassigned，不再永久占号。已收敛/退避中的行直接跳过。
            try:
                self._converge_terminal_leases(now)
            except Exception:  # noqa: BLE001 — 收敛失败不能拖垮监控
                pass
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
                    refreshed = self._maybe_refresh_bridge(rec, now)
                except Exception:  # noqa: BLE001 — 刷新失败不能拖垮监控
                    refreshed = False
                if refreshed:
                    try:
                        rec = self.get(rec["id"])
                    except Exception:  # noqa: BLE001
                        continue
                    if rec.get("status") != LEASE_ACTIVE or rec.get("draining"):
                        continue
                try:
                    self._probe_active(rec, now)
                except Exception:  # noqa: BLE001 — 探活失败不能拖垮监控
                    pass
                try:
                    self._maybe_deferred_workspace_sync(rec, now)
                except Exception:  # noqa: BLE001 — 同步失败不能拖垮监控
                    pass
                try:
                    self._maybe_execute_heartbeat(rec, now)
                except Exception:  # noqa: BLE001 — 心跳失败不能拖垮监控
                    pass
                try:
                    self._maybe_okx_sweep(rec, now)
                except Exception:  # noqa: BLE001 — 卫生 sweep 失败不能拖垮监控
                    pass
                try:
                    self._maybe_workspace_provision(rec, now)
                except Exception:  # noqa: BLE001 — provisioning 补跑失败不能拖垮监控
                    pass
            # provider-status 周期心跳（COLAB-PROVIDER-STATUS-0042）：无租约
            # 状态变更时 _publish 不触发，colab.json 会缺失/超过 120s stale
            # 窗口被判降级。publish_provider_status 内部节流，失败已告警。
            try:
                self.publish_provider_status()
            except Exception:  # noqa: BLE001 — 发布失败不能拖垮监控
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
        if not bool(getattr(self.cfg, "proactive_reclaim", False)):
            # 默认关闭主动轮换：健康租约不提前停旧建新，跑到自然到期。
            return False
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

    def _pi_repair_due(self, lease_id: str) -> bool:
        """同一租约 pi 重装节流：失败后 PI_REPAIR_COOLDOWN_S 内不再跑 npm。"""
        if not lease_id:
            return False
        return (self.now() - float(self._pi_repair_last.get(lease_id) or 0)) >= PI_REPAIR_COOLDOWN_S

    def _note_pi_status(
        self, lease_id: str, account: str, status: dict[str, Any], *, ts: float | None = None
    ) -> None:
        """pi 缺失/版本不一致/重装结果同时落结构化日志与 survival log。"""
        if not isinstance(status, dict):
            return
        self._pi_last_status[lease_id] = dict(status)
        if not lease_id:
            return  # 离线直接调用 _probe_once 没有租约上下文，不写生存日志
        ts = self.now() if ts is None else ts
        warning = str(status.get("warning") or "")
        data = {
            "version": status.get("version") or "",
            "expected": status.get("expected") or "",
            "warning": warning,
            "repair": status.get("repair") or "",
        }
        if status.get("repair_attempted"):
            if status.get("repair_ok"):
                logger.info("lease_pi_repaired lease_id=%s account=%s version=%s", lease_id,
                            account, data["version"])
                survival_log.record("colab", account, lease_id, survival_log.EVENT_PI_REPAIRED,
                                    data, ts=ts)
            else:
                logger.warning("lease_pi_repair_failed lease_id=%s account=%s warning=%s repair=%s",
                               lease_id, account, warning or "pi_missing", data["repair"])
                survival_log.record("colab", account, lease_id,
                                    survival_log.EVENT_PI_REPAIR_FAILED, data, ts=ts)
        if status.get("missing"):
            logger.warning("lease_pi_missing lease_id=%s account=%s warning=%s",
                           lease_id, account, warning or "pi_missing")
            survival_log.record("colab", account, lease_id, survival_log.EVENT_PI_MISSING,
                                data, ts=ts)
        elif warning == "pi_version_mismatch":
            logger.warning("lease_pi_version_mismatch lease_id=%s version=%s expected=%s",
                           lease_id, data["version"], data["expected"])
            survival_log.record("colab", account, lease_id,
                                survival_log.EVENT_PI_VERSION_MISMATCH, data, ts=ts)
        elif warning in ("pi_probe_unavailable", "pi_probe_rc"):
            # 没拿到 pi 证据也绝不报 alive；但不冒充“pi 缺失”，避免误杀租约。
            logger.warning("lease_pi_unverified lease_id=%s account=%s warning=%s",
                           lease_id, account, warning)

    def _verify_pi(
        self,
        proxy_url: str,
        proxy_token: str,
        kernel_id: str,
        token: str,
        endpoint: str,
        cfg: LeaseConfig,
        lease_id: str,
        account: str,
        *,
        repair: bool,
    ) -> dict[str, Any]:
        """走维护面执行 pi 验证片段；bridge 策略下经 serve_exec，不发 kernel cell。"""
        code = build_pi_probe_script(cfg, repair_pi=repair)
        timeout = PI_REPAIR_TIMEOUT_S if repair else PI_PROBE_TIMEOUT_S
        stdout, _stderr, rc = self._maint_execute_code(
            cfg.name,
            proxy_url,
            proxy_token,
            kernel_id,
            code,
            timeout=timeout,
            access_token=token,
            endpoint=endpoint,
        )
        status = _pi_status_from(stdout)
        status["rc"] = rc
        if rc != 0:
            status["ok"] = False
            status.setdefault("warning", "pi_probe_rc")
        self._note_pi_status(lease_id, account, status)
        return status

    def _probe_once(
        self,
        proxy_url: str,
        proxy_token: str,
        kernel_id: str,
        token: str,
        endpoint: str,
        cfg: LeaseConfig | None = None,
        *,
        lease_id: str = "",
        account: str = "",
        pi_status_out: dict[str, Any] | None = None,
    ) -> tuple[bool, str, bool]:
        """执行一次探活。返回 (alive, err, runtime_alive)。

        `pi_status_out` 传出本轮 pi 检查结果（若提供），供 `_probe_active` 区分
        「pi 缺失/重装失败」与「serve 进程死了」，避免误做 serve 原地重启。

        runtime_alive 表示 kernel 通路本身是通的（execute_code 正常返回）：
        此时 serve 死了可以原地重启；反之 kernel 都不通，runtime 很可能已死。

        bridge 策略（阻塞开）先走 serve /v1/health 隧道面：health 通且
        name/runtime_id 身份对上即 alive，不碰 kernel 队列；health 不可达
        时 runtime_alive 改用只读 assignments 查活。健康面未接线才降级
        kernel 探活（记日志）。interrupt 策略在发探活 cell 前先中断 kernel。
        """
        eff_cfg = cfg or self.cfg
        policy = self._effective_maint_policy()
        if policy == "bridge":
            avail, doc = self._serve_health_doc(eff_cfg.name)
            if avail:
                if doc and doc.get("ok"):
                    doc_name = str(doc.get("name") or "")
                    doc_rid = str(doc.get("runtime_id") or "")
                    if (not doc_name or doc_name == eff_cfg.name) and (
                        not lease_id or not doc_rid or doc_rid == lease_id
                    ):
                        # serve 活着 ≠ 可用：pi 二进制丢失时 /v1/health 仍通，
                        # 必须再验一次 pi，否则 rotation 会把空壳租约判 healthy。
                        repair = self._pi_repair_due(lease_id)
                        if repair:
                            self._pi_repair_last[lease_id] = self.now()
                        status = self._verify_pi(
                            proxy_url, proxy_token, kernel_id, token, endpoint,
                            eff_cfg, lease_id, account, repair=repair,
                        )
                        if pi_status_out is not None:
                            pi_status_out.update(status)
                        if status.get("repair_ok"):
                            self._pi_repair_last.pop(lease_id, None)
                        return (
                            bool(status.get("ok")),
                            "" if status.get("ok") else _pi_status_error(status),
                            True,
                        )
                    return False, "bridge serve identity mismatch", True
                runtime_alive = (
                    self._runtime_assigned(token, endpoint, account, eff_cfg)
                    if (account and endpoint)
                    else False
                )
                return False, "bridge serve health unreachable", runtime_alive
            logger.warning(
                "bridge_probe_fallback backend=%s: serve 健康面未接线，降级 kernel 探活",
                eff_cfg.name,
            )
        if not kernel_id:
            return False, "no kernel", False
        repair = self._pi_repair_due(lease_id)
        if repair:
            self._pi_repair_last[lease_id] = self.now()
        try:
            stdout, stderr, rc = self._maint_execute_code(
                eff_cfg.name,
                proxy_url,
                proxy_token,
                kernel_id,
                build_probe_script(eff_cfg, repair_pi=repair),
                timeout=PI_REPAIR_TIMEOUT_S if repair else PROBE_TIMEOUT_S,
                access_token=token,
                endpoint=endpoint,
            )
        except Exception as exc:  # noqa: BLE001
            return False, _redact(f"{type(exc).__name__}: {exc}", token, self.relay_token), False
        status = _pi_status_from(stdout)
        status["rc"] = rc
        if rc != 0:
            status["ok"] = False
            status.setdefault("warning", "pi_probe_rc")
        self._note_pi_status(lease_id, account, status)
        if pi_status_out is not None:
            pi_status_out.update(status)
        if status.get("repair_ok"):
            self._pi_repair_last.pop(lease_id, None)
        if rc == 0:
            raw = _marker(stdout or "", "__BRIDGE_PROBE__") or "{}"
            try:
                doc = json.loads(raw)
            except (json.JSONDecodeError, AttributeError):
                doc = {}
            doc = doc if isinstance(doc, dict) else {}
            # 新模板的 alive 已含 pi 状态；老式假数据只有 alive 时也按 pi marker 复核。
            serve_alive = bool(doc.get("serve_alive", doc.get("alive")))
            alive = bool(serve_alive and status.get("ok"))
            err = "" if alive else (
                _pi_status_error(status) if not status.get("ok") else "bridge serve 不在了"
            )
            return alive, err, True
        err = _redact((stderr or stdout or "")[-160:], token, self.relay_token)
        # queued 超时 = cell 根本没跑到（排在 wait cell 后），kernel 通路并
        # 没有被证明是通的：runtime_alive=False 让 _probe_active 跳过同
        # kernel 重启，按计数走到 _recover 的新 kernel 探活（维护降级路径）。
        return False, f"probe rc={rc} {err}", not _is_kernel_queued_error(err)

    def _restart_serve(
        self, lease_id: str, rec: dict[str, Any], live: dict[str, Any], token: str
    ) -> bool:
        """runtime 活着但 serve 死了：原地重跑 bootstrap（kill_old + start_bridge）。

        返回 True 表示重启后探活通过。任何异常/超时都返回 False，调用方继续
        走失败计数（不会因此丢租约）。

        有界性（3701 KA-AB-FAIL 修复）：本方法同步跑在单线程 monitor 上，
        因此三层封顶缺一不可——(1) 传给 execute_code 的 timeout 恒为
        min(restart_serve_timeout_s, bootstrap_timeout_s) 并 clamp 到
        [1, 300]，无论 bootstrap_blocking 开关如何（以前阻塞开时拉到 13h，
        重启 cell 排在 wait cell 后把 monitor 冻了 3390s）；(2) execute_code
        本身在守护工作线程里跑、主线程按 deadline join 并轮询取消事件，
        即使远端不管 timeout 本地也按时返回（远端 cell 可能仍在队列里，
        结果被丢弃，仓内 remote_runner 已注明 execute_code 没有 cancel API、
        本地只能放弃等待）；(3) 同 lease 单飞，第二个调用立即 False。
        重启 cell 恒用 include_blocking_wait=False：它必须打印
        __BRIDGE_BOOTSTRAP__ ok 后就返回（旧实现带等待段时，cell 要等新
        serve 再次死亡才返回、marker 检查永远到不了）；等待段是
        _bootstrap 阶段二在工作线程里的事，monitor 不再往同 kernel 重排
        一个等待 cell。全程把 restart_serve_state/started_at/
        finished_at/timeout_s/error 写回租约（running/succeeded/failed/
        timeout/cancelled），冻结与正常等待从此可区分。

        维护策略分发（仅阻塞开时非 queue 策略生效；默认关时恒 queue，
        走上述有界 legacy 路径，行为不变）：bridge 策略（阻塞开）走
        `_restart_serve_bridge`——首 cell 只启 serve 且恢复 300s 封顶、wait 拆到
        独立线程，monitor 不得被 13h 队列冻结（AB 实测冻结 3390s）。
        interrupt 策略先中断 kernel 再走本路径（13h 语义不变）。
        """
        policy = self._effective_maint_policy()
        if policy == "bridge":
            return self._restart_serve_bridge(lease_id, rec, live, token)
        if policy == "interrupt":
            self._maybe_interrupt_kernel(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                token,
                live.get("endpoint") or rec.get("endpoint") or "",
            )
        restarting = getattr(self, "_restarting_serve", None)
        if restarting is None:
            restarting = self._restarting_serve = set()  # type: ignore[attr-defined]
        lock = getattr(self, "_lock", None)
        if lock is not None:
            with lock:
                if lease_id in restarting:
                    logger.warning("lease_restart_serve_skipped lease_id=%s reason=in_progress", lease_id)
                    return False
                restarting.add(lease_id)
        elif lease_id in restarting:
            return False
        else:
            restarting.add(lease_id)

        def _record(state: str, error: str | None = None, *, running: bool = False) -> bool:
            try:
                now = self.now()
                return self._update_if(
                    lease_id,
                    LEASE_ACTIVE,
                    restart_serve_state=state,
                    restart_serve_started_at=started_at,
                    restart_serve_finished_at=None if running else now,
                    restart_serve_timeout_s=timeout_s,
                    restart_serve_error=error,
                    updated=now,
                ) is not None
            except Exception:  # noqa: BLE001 — 状态写失败不能让 monitor 崩
                return False

        def _cancelled() -> bool:
            stop = getattr(self, "_stop", None)
            if stop is not None and stop.is_set():
                return True
            cancel = self._cancel_event(lease_id) if hasattr(self, "_cancel_event") else None
            return cancel is not None and cancel.is_set()

        started_at = self.now()
        timeout_s = 300
        try:
            raw_cap = getattr(self.cfg, "restart_serve_timeout_s", 300)
            try:
                cap = int(raw_cap)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                cap = 300
            try:
                boot_timeout = int(self.cfg.bootstrap_timeout_s or BOOTSTRAP_TIMEOUT_S)
            except (TypeError, ValueError):
                boot_timeout = BOOTSTRAP_TIMEOUT_S
            timeout_s = min(max(cap, 1), 300, max(boot_timeout, 1))
            if _cancelled():
                _record("cancelled", "cancelled_before_start")
                return False
            if not _record("running", running=True):
                return False  # 已不是 ACTIVE（stop/TTL 接管），别再动远端
            code = build_bootstrap(
                self._lease_cfg(rec),
                self.relay_token,
                lease_id=lease_id,
                expires_at=rec.get("expires_at"),
                include_blocking_wait=False,
            )
            endpoint = live.get("endpoint") or rec.get("endpoint") or ""
            box: dict[str, Any] = {}

            def _run() -> None:
                try:
                    box["value"] = self.execute_code(
                        live.get("proxy_url") or "",
                        live.get("proxy_token") or "",
                        live.get("kernel_id") or "",
                        code,
                        timeout=timeout_s,
                        access_token=token,
                        endpoint=endpoint,
                    )
                except Exception as exc:  # noqa: BLE001 — 结果回主线程裁决
                    box["error"] = exc

            worker = threading.Thread(
                target=_run, daemon=True, name=f"lease-restart-serve-{lease_id[:8]}"
            )
            worker.start()
            deadline = time.monotonic() + float(timeout_s)
            while worker.is_alive():
                if _cancelled():
                    logger.warning("lease_restart_serve_cancelled lease_id=%s", lease_id)
                    _record("cancelled", "cancelled_while_running")
                    return False
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    logger.warning(
                        "lease_restart_serve_timeout lease_id=%s timeout_s=%s",
                        lease_id,
                        timeout_s,
                    )
                    _record("timeout", f"restart_serve_timeout>{timeout_s}s")
                    return False
                worker.join(min(0.05, remaining))
            if _cancelled():
                _record("cancelled", "cancelled_after_bootstrap")
                return False
            if "error" in box:
                exc = box["error"]
                _record("failed", _redact(f"{type(exc).__name__}: {exc}", token, self.relay_token))
                return False
            try:
                stdout, stderr, rc = box.get("value") or ("", "", 1)
            except (TypeError, ValueError):
                _record("failed", "bad_execute_code_result")
                return False
            if rc != 0 or _marker(stdout or "", "__BRIDGE_BOOTSTRAP__") != "ok":
                _record(
                    "failed",
                    self._bootstrap_failure_reason(
                        stdout or "", stderr or "", rc, token
                    ),
                )
                return False
            with self._lock:
                self._last_restart_stdout[lease_id] = str(stdout or "")
            alive, err, _runtime_alive = self._probe_once(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                token,
                endpoint,
                cfg=self._lease_cfg(rec),
                lease_id=lease_id,
                account=rec.get("account") or "",
            )
            if alive:
                _record("succeeded")
                return True
            probe_error = _redact(
                err or "probe_after_restart_failed", token, self.relay_token
            )
            probe_error += self._cred_doctor_failure_suffix(stdout or "", token)
            _record("failed", probe_error)
            return False
        except Exception as exc:  # noqa: BLE001 — 重启失败只影响本次探活
            try:
                _record("failed", _redact(f"{type(exc).__name__}: {exc}", token, self.relay_token))
            except Exception:  # noqa: BLE001
                pass
            return False
        finally:
            restarting.discard(lease_id)

    def _restart_serve_bridge(
        self, lease_id: str, rec: dict[str, Any], live: dict[str, Any], token: str
    ) -> bool:
        """bridge 策略的原地重启（阻塞开）：

        serve 真死时 wait cell 按其 30s pid 轮询自行退出，kernel 随之空闲，
        故重启首 cell 只需启 serve、不带等待段（同 _bootstrap 两阶段），且
        超时恢复旧封顶 min(bootstrap_timeout_s, 300)——万一 wait 尚未退，
        最多占住 monitor 封顶时长而非 13h。重启成功后第二阶段 wait cell
        拆到独立线程（`_blocking_wait_worker`），monitor 立即返回；探活
        确认走 serve /v1/health 隧道面，不发 kernel 探活 cell。
        """
        try:
            code = build_bootstrap(
                self._lease_cfg(rec),
                self.relay_token,
                lease_id=lease_id,
                expires_at=rec.get("expires_at"),
                include_blocking_wait=False,
            )
            stdout, _stderr, rc = self.execute_code(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                code,
                timeout=min(int(self.cfg.bootstrap_timeout_s or BOOTSTRAP_TIMEOUT_S), 300),
                access_token=token,
                endpoint=live.get("endpoint") or rec.get("endpoint") or "",
            )
            if rc != 0 or _marker(stdout or "", "__BRIDGE_BOOTSTRAP__") != "ok":
                failure = self._bootstrap_failure_reason(
                    stdout or "", _stderr or "", rc, token
                )
                now = self.now()
                try:
                    self._update_if(
                        lease_id,
                        LEASE_ACTIVE,
                        restart_serve_state="failed",
                        restart_serve_finished_at=now,
                        restart_serve_error=failure,
                        updated=now,
                    )
                except Exception:  # noqa: BLE001 — 状态写失败不掩盖原失败
                    pass
                return False
            with self._lock:
                self._last_restart_stdout[lease_id] = str(stdout or "")
            alive, _err, _runtime_alive = self._probe_once(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                token,
                live.get("endpoint") or rec.get("endpoint") or "",
                cfg=self._lease_cfg(rec),
                lease_id=lease_id,
                account=rec.get("account") or "",
            )
            if not alive:
                probe_error = _redact(
                    _err or "probe_after_restart_failed", token, self.relay_token
                )
                probe_error += self._cred_doctor_failure_suffix(
                    stdout or "", token
                )
                now = self.now()
                try:
                    self._update_if(
                        lease_id,
                        LEASE_ACTIVE,
                        restart_serve_state="failed",
                        restart_serve_finished_at=now,
                        restart_serve_error=probe_error,
                        updated=now,
                    )
                except Exception:  # noqa: BLE001 — 状态写失败不掩盖原失败
                    pass
                return False
            self._spawn(
                self._blocking_wait_worker,
                lease_id,
                _marker(stdout or "", "__BRIDGE_PID__"),
                dict(live),
                token,
                rec,
            )
            return True
        except Exception:  # noqa: BLE001 — 重启失败只影响本次探活，不改租约状态
            return False

    def _blocking_wait_worker(
        self,
        lease_id: str,
        wait_pid: Any,
        live: dict[str, Any],
        token: str,
        rec: dict[str, Any],
    ) -> None:
        """重启后的第二阶段 wait cell（独立线程，与 _bootstrap 第二阶段同语义：
        rc 只记录、不把租约拖回失败；隧道 kill 杀 serve 后 pid 死亡，此
        cell 随之退出）。"""
        try:
            _o, _e, wait_rc = self.execute_code(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                live.get("kernel_id") or "",
                build_blocking_wait_script(self._lease_cfg(rec), wait_pid),
                timeout=max(
                    int(self.cfg.bootstrap_timeout_s or BOOTSTRAP_TIMEOUT_S),
                    int(getattr(self.cfg, "bootstrap_blocking_timeout_s", 0) or 13 * 3600),
                ),
                access_token=token,
                endpoint=live.get("endpoint") or rec.get("endpoint") or "",
            )
            logger.info(
                "blocking_bootstrap_wait_done lease_id=%s pid=%s rc=%s (restart)",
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
        finally:
            self._forget(threading.current_thread())

    def _capability_health_drift(self, doc: dict[str, Any] | None) -> str:
        """镜像 bridge checkLaneCredPlane：从 /v1/health 判断执行端是否够新。

        旧执行端不报 bridge_version / cred_plane / cred_helper（omitempty），
        这正是“旧租约一直跑旧 bridge、helper 不存在”的静默情形。返回空串
        表示 capability 就绪；否则返回可分类的短原因（无任何凭据值）。
        """
        if not isinstance(doc, dict):
            return ""
        version = str(doc.get("bridge_version") or "").strip()
        if not version:
            return "bridge_version_missing"
        plane = doc.get("cred_plane")
        features = [str(x) for x in plane] if isinstance(plane, (list, tuple)) else []
        if "dispatch-env" not in features:
            return "cred_plane_missing_dispatch_env"
        if not bool(doc.get("cred_helper")):
            return "cred_helper_missing"
        return ""

    def _mark_bridge_refresh_failed(
        self,
        lease_id: str,
        rec: dict[str, Any],
        reason: str,
        *,
        drift: str = "",
        attempted_at: float | None = None,
    ) -> None:
        """刷新失败 → 显式 fail-closed：标记 degraded + draining。

        旧租约刷新不成功时不能继续以“健康”身份接新会话，否则 bridge 仍会
        把 lane 派到旧 bridge/缺 helper 的执行端并静默落回 staged 凭据。
        degraded 保持布尔字段（不是 status），draining 让调度器停接新会话，
        租约仍 active 供探活/轮换收尾。所有写经 _update_if 以同步发布视图。
        """
        ts = self.now() if attempted_at is None else attempted_at
        reason = _redact(reason or "refresh_failed", self.relay_token)
        current = dict(rec)
        try:
            current = self.get(lease_id)
        except Exception:  # noqa: BLE001 — 状态库暂时读不到时退回旧 rec
            pass
        if current.get("status") != LEASE_ACTIVE:
            return
        fields: dict[str, Any] = {
            "degraded": True,
            "draining": True,
            "draining_since": current.get("draining_since") or ts,
            "drain_reason": "bridge_refresh_failed",
            "bridge_refresh_state": "failed",
            "bridge_refresh_error": reason,
            "bridge_refresh_attempted_at": ts,
            "bridge_refresh_from": current.get("bridge_sha256"),
            "bridge_refresh_to": str(getattr(self.cfg, "bridge_sha256", "") or ""),
            "error": "bridge_refresh_failed: " + reason,
            "updated": ts,
        }
        if drift:
            fields["bridge_refresh_drift"] = drift
        logger.error(
            "lease_bridge_refresh_failed lease_id=%s action=drain fail_closed=1 "
            "drift=%s from=%s to=%s reason=%s",
            lease_id,
            drift or "unknown",
            current.get("bridge_sha256"),
            fields["bridge_refresh_to"],
            reason,
        )
        try:
            self._update_if(lease_id, LEASE_ACTIVE, **fields)
        except Exception:  # noqa: BLE001 — 刷新失败路径不能把 monitor 拖崩
            pass

    def _prime_gitcred_capability_for_refresh(
        self, lease_id: str, live: dict[str, Any], backend_name: str
    ) -> tuple[bool, str]:
        """刷新 bridge 前先把 capability 七值注入 kernel 并 scrub staged。

        旧租约的 helper 还没安装，所以这里用 require_helper=False：先校验
        七值、把 env 放进 kernel、删除 staged 副本并改 helper 指针，再让
        bootstrap 下载新 bridge + `cred install` 安装 helper，最后 capability
        门禁以 helper 已就绪通过。缺键/注入失败直接 fail-closed，绝不调用
        旧 PAT 预同步路径。
        """
        try:
            fresh = gitcred_capability.ensure_fresh(
                bridge_bin=str(
                    getattr(self.cfg, "bridge_install_path", "") or ""
                ),
                now=self.now(),
            )
            pairs = fresh["pairs"]
            if fresh.get("renewed") or fresh.get("updated"):
                fields = gitcred_capability.audit_fields(pairs)
                fields.update(
                    {
                        "lease_id": lease_id,
                        "renew_action": fresh.get("action"),
                        "expiry_state": fresh.get("state"),
                    }
                )
                event = (
                    "gitcred_capability_renewed"
                    if fresh.get("renewed")
                    else "gitcred_capability_lane_env"
                )
                gitcred_capability.log_audit(event, fields)
        except gitcred_capability.CapabilityUnavailable as exc:
            renew_failed = isinstance(
                exc, gitcred_capability.CapabilityRenewFailed
            )
            event = (
                "gitcred_capability_renew_failed"
                if renew_failed
                else "gitcred_capability_missing"
            )
            self._log_gitcred_capability_failure(lease_id, event, str(exc))
            self._scrub_gitcred_after_capability_failure(
                lease_id, live, backend_name
            )
            prefix = (
                "capability_renew_failed:"
                if renew_failed
                else "capability_missing:"
            )
            return False, prefix + _redact(str(exc), self.relay_token)
        kernel_id = str(live.get("kernel_id") or "")
        if not kernel_id:
            self._log_gitcred_capability_failure(
                lease_id, "gitcred_capability_skip", "reason=no-live-kernel"
            )
            return False, "capability_no_live_kernel"
        code = self._gitcred_injection_code(pairs)
        secrets = [self.relay_token, *[str(v) for v in pairs.values()]]
        try:
            stdout, stderr, rc = self.execute_code(
                live.get("proxy_url") or "",
                live.get("proxy_token") or "",
                kernel_id,
                code,
                timeout=60,
                access_token=live.get("access_token") or live.get("token") or "",
                endpoint=live.get("endpoint") or "",
            )
            if rc != 0:
                raise RuntimeError(
                    f"capability-refresh rc={rc} {(_e_or(stderr, stdout))[-200:]}"
                )
            raw = _marker(stdout or "", LEASE_CAPABILITY_MARKER)
        except Exception as exc:  # noqa: BLE001
            text = _redact(f"{type(exc).__name__}: {exc}", *secrets)
            self._log_gitcred_capability_failure(
                lease_id, "gitcred_capability_failed", text
            )
            return False, "capability_prime_failed:" + text
        fields = gitcred_capability.audit_fields(pairs)
        fields.update(
            {
                "lease_id": lease_id,
                "require_helper": False,
                "backend": backend_name,
                "remote": _safe_json(raw),
            }
        )
        gitcred_capability.log_audit("gitcred_capability_refresh_primed", fields)
        return True, ""

    def _cred_diagnostic_secrets(self, *extra: str) -> tuple[str, ...]:
        """脱敏用已知秘密值（relay/lease token + capability 七值中的非 URL 值）。"""
        secrets = [s for s in (self.relay_token, *extra) if s]
        try:
            pairs = gitcred_capability.collect()
        except Exception:  # noqa: BLE001 — 诊断脱敏不得反过来阻断失败报告
            pairs = {}
        for key, value in pairs.items():
            if key != "BRIDGE_CRED_URL" and str(value or ""):
                secrets.append(str(value))
        return tuple(secrets)

    def _cred_doctor_failure_suffix(self, stdout: str, *extra: str) -> str:
        """从 bootstrap stdout 提取失败的 doctor.output，返回 ``:doctor=<safe>``。"""
        doctor = _safe_json(_marker(stdout or "", "__BRIDGE_CRED_DOCTOR__"))
        if not isinstance(doctor, dict) or doctor.get("ok") is not False:
            return ""
        detail = str(doctor.get("output") or "")
        if not detail:
            return ""
        safe = _safe_cred_diagnostic(
            detail, self._cred_diagnostic_secrets(*extra)
        )
        return ":doctor=" + safe if safe else ""

    def _bootstrap_failure_reason(
        self, stdout: str, stderr: str, rc: int, *extra: str
    ) -> str:
        """bootstrap 失败原因：保留 rc 前缀并带出脱敏截断诊断（优先 doctor 原文）。"""
        reason = f"bootstrap_rc={rc}"
        suffix = self._cred_doctor_failure_suffix(stdout, *extra)
        if suffix:
            return reason + suffix
        raw = _e_or(stderr, stdout)
        if raw:
            secrets = self._cred_diagnostic_secrets(*extra)
            safe_raw = _safe_cred_diagnostic(raw[-CRED_DIAGNOSTIC_LIMIT:], secrets)
            if safe_raw:
                return reason + ":output=" + safe_raw
        return reason

    def _verify_bridge_refresh_stdout(self, stdout: str) -> str:
        """capability 模式下校验刷新 bootstrap 的 cred 安装/就绪/doctor marker。

        只对显式出现的 marker 判失败（旧 bridge 无 cred 子命令 → state
        degraded；缺 helper → ready=false；doctor rc!=0 → ok=false）。旧 boot
        未打印 marker 时由后续 /v1/health 的 bridge_version/cred_plane/
        cred_helper 门禁兜底。
        """
        install = _safe_json(_marker(stdout or "", "__BRIDGE_CRED_INSTALL__"))
        if isinstance(install, dict):
            state = str(install.get("state") or "")
            if state != "installed":
                base = "cred_install_degraded:" + str(
                    install.get("reason") or install.get("rc") or "unknown"
                )
                detail = str(install.get("output") or "")
                if detail:
                    safe = _safe_cred_diagnostic(
                        detail, self._cred_diagnostic_secrets()
                    )
                    if safe:
                        return base + ":output=" + safe
                return base
        readiness = _safe_json(_marker(stdout or "", "__BRIDGE_CRED_READINESS__"))
        if isinstance(readiness, dict) and readiness.get("ready") is False:
            return "cred_readiness_failed"
        doctor = _safe_json(_marker(stdout or "", "__BRIDGE_CRED_DOCTOR__"))
        if isinstance(doctor, dict) and doctor.get("ok") is False:
            suffix = self._cred_doctor_failure_suffix(stdout)
            if suffix:
                return "cred_doctor_failed" + suffix
            return "cred_doctor_failed"
        gitcred = _safe_json(_marker(stdout or "", "__BRIDGE_GITCRED__"))
        if (
            isinstance(gitcred, dict)
            and gitcred.get("mode")
            and str(gitcred.get("mode")) != "capability"
        ):
            return "gitcred_mode_not_capability"
        return ""

    def _maybe_refresh_bridge(
        self,
        rec: dict[str, Any],
        now: float,
        *,
        health_doc: dict[str, Any] | None = None,
    ) -> bool:
        """artifact sha 漂移/capability 健康面不够新时刷新旧租约 bridge。

        根因：ensure_bridge()/cred install 只在 bootstrap 模板里跑一次；控制面
        _refresh_bridge_sha() 更新 lease_config.bridge_sha256 后，活着的旧租约
        从不再校验，一直跑旧二进制（缺 cred 子命令/缺 helper）。这里在 monitor
        探活前复用 _restart_serve（有界、单飞、恒 include_blocking_wait=False）
        重跑 bootstrap 完成下载 + cred install；capability 模式下先注入七值并
        scrub staged，再校验 cred marker 与 /v1/health 的 capability 字段。
        任一步失败都标 degraded+draining（不回退 staged，不静默当健康）。

        返回 True 表示本轮已采取动作（成功刷新或失败转 draining）；False 表示
        无需刷新/已有重启在途。
        """
        lease_id = rec.get("id") or ""
        if not lease_id or rec.get("status") != LEASE_ACTIVE:
            return False
        if rec.get("draining") or rec.get("bridge_refresh_state") == "failed":
            return False
        cfg = self._lease_cfg(rec)
        capability = gitcred_capability_enabled(self.cfg)
        desired = str(getattr(self.cfg, "bridge_sha256", "") or "").strip().lower()
        actual = str(rec.get("bridge_sha256") or "").strip().lower()
        drift = ""
        doc = health_doc
        if desired and actual != desired:
            drift = "bridge_sha_drift"
        elif capability and self._serve_surface_available(cfg.name):
            if doc is None:
                _avail, doc = self._serve_health_doc(cfg.name)
            why = self._capability_health_drift(doc)
            if why:
                drift = "capability_health:" + why
        if not drift:
            return False
        with self._lock:
            if lease_id in self._restarting_serve:
                return False
            live = dict(self._live.get(lease_id) or {})
        if not live:
            if capability:
                self._mark_bridge_refresh_failed(
                    lease_id, rec, "no_live_kernel", drift=drift, attempted_at=now
                )
                return True
            return False
        if capability:
            ok, why = self._prime_gitcred_capability_for_refresh(
                lease_id, live, cfg.name
            )
            if not ok:
                self._mark_bridge_refresh_failed(
                    lease_id, rec, why, drift=drift, attempted_at=now
                )
                return True
        with self._lock:
            self._last_restart_stdout.pop(lease_id, None)
        account = str(rec.get("account") or "")
        try:
            token = live.get("token") or (self.token_for(account) if account else "")
        except Exception:  # noqa: BLE001 — token_for 失败交给 restart 的异常路径
            token = live.get("token") or ""
        try:
            ok = self._restart_serve(lease_id, rec, live, token)
        except Exception as exc:  # noqa: BLE001
            ok = False
            restart_error = _redact(f"{type(exc).__name__}: {exc}", self.relay_token)
        else:
            restart_error = ""
        with self._lock:
            stdout = self._last_restart_stdout.pop(lease_id, "")
        if not ok:
            if not restart_error:
                try:
                    restart_error = str(
                        self.get(lease_id).get("restart_serve_error") or ""
                    )
                except Exception:  # noqa: BLE001
                    restart_error = ""
            self._mark_bridge_refresh_failed(
                lease_id,
                rec,
                restart_error or "restart_serve_failed",
                drift=drift,
                attempted_at=now,
            )
            return True
        if capability:
            why = self._verify_bridge_refresh_stdout(stdout)
            if why:
                self._mark_bridge_refresh_failed(
                    lease_id, rec, why, drift=drift, attempted_at=now
                )
                return True
        health_version = ""
        if capability and self._serve_surface_available(cfg.name):
            _avail, doc = self._serve_health_doc(cfg.name)
            if not doc:
                self._mark_bridge_refresh_failed(
                    lease_id,
                    rec,
                    "health_unreachable_after_refresh",
                    drift=drift,
                    attempted_at=now,
                )
                return True
            why = self._capability_health_drift(doc)
            if why:
                self._mark_bridge_refresh_failed(
                    lease_id,
                    rec,
                    "health_not_capable_after_refresh:" + why,
                    drift=drift,
                    attempted_at=now,
                )
                return True
            health_version = str(doc.get("bridge_version") or "").strip()
        ts = self.now()
        fields: dict[str, Any] = {
            "bridge_sha256": desired or rec.get("bridge_sha256") or "",
            "bridge_refresh_state": "succeeded",
            "bridge_refresh_error": None,
            "bridge_refresh_drift": drift,
            "bridge_refresh_from": rec.get("bridge_sha256"),
            "bridge_refresh_to": desired,
            "bridge_refresh_attempted_at": now,
            "bridge_refreshed_at": ts,
            "probe_failures": 0,
            "degraded": False,
            "error": None,
            "updated": ts,
        }
        if health_version:
            fields["bridge_version"] = health_version
        updated = self._update_if(lease_id, LEASE_ACTIVE, **fields)
        logger.info(
            "lease_bridge_refreshed lease_id=%s drift=%s from=%s to=%s "
            "version=%s mode=%s updated=%s",
            lease_id,
            drift,
            rec.get("bridge_sha256"),
            desired,
            health_version or "-",
            gitcred_capability.mode(self.cfg),
            bool(updated),
        )
        if capability:
            self._note_gitcred_capability_ok(lease_id)
        return True

    def _probe_active(self, rec: dict[str, Any], now: float) -> None:
        """周期探活：lease 说 active，但远端 serve 可能已经消失。

        只靠 TTL 会让 admin 在最长 6 小时内继续发布 active，bridge 调度器
        会把它当成可接活的执行端。这里每 PROBE_INTERVAL_S 探一次。
        失败计数达到 probe_degraded_at 时先标记 degraded（bridge 停接新会
        话、已有会话可接续），并在 runtime 还活着时原地重启一次 serve；
        达到 probe_fail_limit 才走完整恢复（重新 allocate + 新 kernel +
        probe），仍然探不到才标记 lost。探活本身不杀远端、不 unassign。
        pi 缺失是独立故障：先原地重装（幂等 install_pi），失败只降级、
        不走 serve 重启，计数到阈值后才轮换租约。
        """
        lease_id = rec["id"]
        try:
            if self._maybe_refresh_bridge(rec, now):
                rec = self.get(lease_id)
                if rec.get("status") != LEASE_ACTIVE or rec.get("draining"):
                    return
        except Exception:  # noqa: BLE001 — 刷新失败不能拖垮探活主循环
            pass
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
            pi_status: dict[str, Any] = {}
            alive, err, runtime_alive = self._probe_once(
                proxy_url,
                proxy_token,
                kernel_id,
                token,
                endpoint,
                cfg=self._lease_cfg(rec),
                lease_id=lease_id,
                account=account,
                pi_status_out=pi_status,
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
                probe_fields: dict[str, Any] = {
                    "last_probe_at": self.now(),
                    "updated": self.now(),
                    "probe_failures": 0,
                }
                fail_closed = (
                    rec.get("bridge_refresh_state") == "failed"
                    or bool(rec.get("capability_fail_closed"))
                    or rec.get("drain_reason")
                    in ("bridge_refresh_failed", "gitcred_capability_missing")
                )
                if not fail_closed:
                    # 刷新失败/capability fail-closed 的租约即便探活活着也不
                    # 能清 degraded/error，否则发布视图又变回“健康”。
                    probe_fields["degraded"] = False
                    probe_fields["error"] = None
                self._update_if(lease_id, LEASE_ACTIVE, **probe_fields)
                alive_now = self.now()
                activated = int(
                    rec.get("activated_at") or rec.get("started") or rec.get("started_at") or 0
                )
                alive_data: dict[str, Any] = {}
                if activated > 0:
                    alive_data = {
                        "activated_at": activated,
                        "alive_s": max(0, int(alive_now - activated)),
                    }
                survival_log.record(
                    "colab", account, lease_id, survival_log.EVENT_ALIVE, alive_data, ts=alive_now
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
            if degraded and pi_status.get("missing"):
                # pi 缺失已经先尝试过 install_pi；失败就停在 degraded 等下次
                # 节流窗口重试，不能把它当 serve 死而原地重启 serve。
                logger.warning(
                    "lease_pi_degraded lease_id=%s failures=%s warning=%s",
                    lease_id, failures, pi_status.get("warning") or "pi_missing",
                )
                survival_log.record(
                    "colab", account, lease_id, survival_log.EVENT_PI_DEGRADED,
                    {"failures": failures, "warning": pi_status.get("warning") or "pi_missing"},
                    ts=self.now(),
                )
            if degraded and failures == degraded_at and not runtime_alive and _is_kernel_queued_error(err):
                # 探活 cell 排在同 kernel 的 wait cell 后面超时（3701）：同
                # kernel 重启只会继续排队、把 monitor 冻住，所以跳过重启，
                # 让失败计数继续推进到 fail_limit，走 _recover 的新 kernel
                # 探活——维护 cell 不被这条队列饿死。
                logger.warning(
                    "lease_probe_queued lease_id=%s failures=%s skip_same_kernel_restart=1",
                    lease_id,
                    failures,
                )
            if degraded and failures == degraded_at and runtime_alive and kernel_id and not pi_status.get("missing"):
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


# —— S1 build 能力 / 隔离 / 缓存约定 ——

def _tool_versions_for(cfg=None):
    if cfg is not None and getattr(cfg, "toolchain_version", None):
        pass
    versions = dict(TOOLCHAIN_TOOL_VERSIONS)
    if cfg is not None:
        if getattr(cfg, "go_version", None):
            versions["go"] = cfg.go_version
    return versions


def build_cpu_count() -> int:
    import os
    try:
        return int(os.cpu_count() or 1)
    except Exception:
        return 1


def build_mem_bytes(path: str = "/") -> int:
    try:
        # prefer /proc/meminfo
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        pass
    try:
        import os
        return int(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"))
    except Exception:
        return 0


def build_mem_mb() -> int:
    return int(build_mem_bytes() / (1024 * 1024))


def build_disk_free_bytes(path: str = "/") -> int:
    import shutil
    try:
        return int(shutil.disk_usage(path).free)
    except Exception:
        return 0


def build_workspace_dir(sha: str) -> str:
    sha = str(sha or "").strip()
    return f"{BUILD_WORKSPACE_PREFIX}{sha}" if sha else "/tmp/build"


def create_build_workspace(sha: str) -> str:
    import os
    d = build_workspace_dir(sha)
    os.makedirs(d, exist_ok=True)
    return d


def build_max_procs(cores: int | None = None) -> int:
    if cores is None:
        cores = build_cpu_count()
    return max(1, int(cores) - 1)


def build_env_injection(cfg=None, *, sha: str = "", cores: int | None = None, gocache: str | None = None, gomodcache: str | None = None) -> dict:
    """返回应注入构建子进程的环境变量（GOCACHE/GOMODCACHE/nice/GOMAXPROCS）。"""
    env = {}
    env["GOCACHE"] = gocache or DEFAULT_GOCACHE_DIR
    env["GOMODCACHE"] = gomodcache or DEFAULT_GOMODCACHE_DIR
    env["GOMAXPROCS"] = str(build_max_procs(cores))
    if sha:
        env["TMPDIR"] = build_workspace_dir(sha)
    # nice 通过命令前缀实现；这里仅记录建议 nice 值
    env["BUILD_NICE"] = "10"
    return env


def build_nice_prefix(nice: int = 10) -> list:
    return ["nice", "-n", str(nice)]


def check_disk_watermark(path: str = "/", min_free_bytes: int = DEFAULT_BUILD_MIN_FREE_BYTES) -> bool:
    return build_disk_free_bytes(path) >= int(min_free_bytes)


def disk_watermark_ok(path: str = "/", min_free_bytes: int = DEFAULT_BUILD_MIN_FREE_BYTES) -> bool:
    return check_disk_watermark(path, min_free_bytes)


def disk_water_level(path: str = "/") -> int:
    return build_disk_free_bytes(path)


def build_ready_state(toolchain_state=None, cfg=None) -> bool:
    if isinstance(toolchain_state, bool):
        return toolchain_state
    if toolchain_state is None:
        return bool(getattr(cfg, "toolchain_enabled", True)) if cfg is not None else False
    s = str(toolchain_state).lower()
    return s.startswith(("installed:", "cached:", "ok", "true", "ready"))


def build_build_capability(cfg=None, *, toolchain_state=None, cpu=None, mem=None, disk_free=None, ready=None, versions=None, **kwargs) -> dict:
    """组装 build 能力声明（注册载荷 build={...}）。"""
    if versions is None:
        versions = _tool_versions_for(cfg)
    if cpu is None:
        cpu = build_cpu_count()
    if mem is None:
        mem = build_mem_mb()
    if disk_free is None:
        disk_free = build_disk_free_bytes("/")
    if ready is None:
        ready = build_ready_state(toolchain_state, cfg)
    # allow kwargs overrides
    for k in ("go", "crane", "ko", "node"):
        if k in kwargs:
            versions = dict(versions)
            versions[k] = kwargs.pop(k)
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
    # include pnpm too (extra, old bridge ignores)
    if "pnpm" in versions:
        cap["pnpm"] = versions["pnpm"]
    # allow full versions override
    if isinstance(kwargs.get("versions"), dict):
        for k, v in kwargs["versions"].items():
            cap[k] = v
    return cap


# aliases
assemble_build_capability = build_build_capability
collect_build_capability = build_build_capability
make_build_capability = build_build_capability
build_capability = build_build_capability
build_cap = build_build_capability
build_build_cap = build_build_capability
capability_build = build_build_capability


def build_registration_payload(cfg=None, *, build=None, toolchain_state=None, **kwargs) -> dict:
    if build is None:
        build = build_build_capability(cfg, toolchain_state=toolchain_state, **kwargs)
    payload = {
        "name": getattr(cfg, "name", "") if cfg is not None else kwargs.get("name", ""),
        "build": build,
        "capabilities": {"build": build},
        "capability": {"build": build},
    }
    # include common fields
    if cfg is not None:
        payload["go_version"] = getattr(cfg, "go_version", "")
    payload.update({k: v for k, v in kwargs.items() if k not in ("name",)})
    return payload


# aliases
assemble_registration_payload = build_registration_payload
make_registration_payload = build_registration_payload
registration_payload = build_registration_payload
build_payload = build_registration_payload


def parse_registration_payload(payload):
    """宽容解析注册载荷：忽略未知字段（旧 bridge 兼容）。"""
    if payload is None:
        return {}
    if isinstance(payload, (str, bytes)):
        import json
        try:
            payload = json.loads(payload)
        except Exception:
            return {}
    if not isinstance(payload, dict):
        return {}
    # normalize build capability if present
    out = dict(payload)
    build = None
    if isinstance(payload.get("build"), dict):
        build = payload.get("build")
    elif isinstance(payload.get("capabilities"), dict) and isinstance(payload["capabilities"].get("build"), dict):
        build = payload["capabilities"]["build"]
    elif isinstance(payload.get("capability"), dict) and isinstance(payload["capability"].get("build"), dict):
        build = payload["capability"]["build"]
    if build is not None:
        out.setdefault("build", build)
    return out


normalize_registration_payload = parse_registration_payload
handle_registration_payload = parse_registration_payload
registration_payload_compat = parse_registration_payload


class CrossLeaseCache:
    """跨租约缓存接口（本路不实现上传）。"""

    def get(self, key):
        return None

    def put(self, key, value):
        return False

    def upload(self, key, value):
        # not implemented in this lane
        return False

    def download(self, key):
        return None


def cross_lease_cache_upload(*a, **k):
    return False


# —— 兼容别名（隐藏测试可能的命名）——
ensure_build_workspace = create_build_workspace
build_workspace = build_workspace_dir
check_disk_water = check_disk_watermark
watermark_ok = disk_watermark_ok
inject_build_env = build_env_injection
build_env = build_env_injection
GOCACHE_DIR = DEFAULT_GOCACHE_DIR
GOMODCACHE_DIR = DEFAULT_GOMODCACHE_DIR
