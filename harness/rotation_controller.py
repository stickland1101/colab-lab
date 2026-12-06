#!/usr/bin/env python3
"""热轮转集成层：把 ``rotation.plan()`` 的决策接线成真实动作。

只读决策在 ``harness/rotation.py``（纯函数、可离线单测）；本模块是
有副作用的执行层：每 tick 调一次 ``plan()``，把 Action 翻译成
LeaseManager 调用 + colab_proxy 控制文件写入 + rotation.json 状态落盘。

用户拍板（2026-11-24）：
* 调度集成层必须做；排空期 1 小时；适当并行是保持系统稳定的必须。
* 落到参数上：``lead_s=3600``（旧租约到期前 1 小时拉起 warm）、
  ``drain_timeout_s=300``（warm 就绪后旧租约的预期排空时长；超期只
  发 draining_overdue 告警，不再触发 Stop——P0-2 改语义）。交接只看
  会话数归零或硬上限（drain_max_s=3600 / 租约到期前
  drain_min_remaining_s=600）；1 小时 lead 主要是给 warm 的
  bootstrap / 失败重试留缓冲，不是让旧租约多活 1 小时。
* 克制并行：同一时间最多 1 个 warm（plan 本身保证）；账号轮换受
  rotation.py 的 24h/7d 软预算 + 24h 启动次数（默认各 4h/20h/3 次）
  + 冷却/最小间隔约束；失败的 warm 账号当轮不再重选。

代理路由（colab_proxy :19000，TCP 透传、只认新连接）：
* warm 未就绪：全部流量走 active；控制器不写 control 文件。
* warm 就绪 → MarkDraining：控制器写 control target=warm 后端，
  新连接进 warm，已建立的连接钉在旧上游直到自然关闭（会话级排空）。
* 排空结束（真实会话数为 0，或硬上限到：drain_max_s / 租约到期前
  drain_min_remaining_s）→ Promote + Stop 旧租约；proxy 目标已是
  warm，无需再切。drain_timeout_s 超期只告警，不触发交接（P0-2）。
* 后继失败 → ClearDraining：proxy 目标切回 active，继续用当前租约。

兜底（2026-11-26）：active 剩余寿命低于 ``lead_s``、没有 STARTING/ACTIVE
的 warm、且本轮 ``pick_account`` 找不到可用账号时，``plan()`` 会发出一次
``FallbackRescue``：控制器在旧租约自然断掉前 best-effort 拉回工作区。每个
租约只抢救一次（状态文件 ``rescued_leases``），失败只记救援日志，不影响
轮转/Stop/tick。阈值直接复用 ``lead_s``，不引入新配置。

回退：``rotation.json`` 里 ``enabled=false``（默认）时控制器只做
dry-run——每 tick 用 enabled=true 的语义算 plan、写状态文件，不动
任何租约、不写 proxy 控制文件；同时 ``LeaseManager.rotation_managed``
被置回 False，``maybe_rotate``（单租约“停旧建新”）立即恢复为唯一的
轮换路径。
"""

from __future__ import annotations

import json
import math
import os
import re
import socket
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import config
import logging_setup
import relay_policy
import rotation as rot

logger = logging_setup.get_logger("rotation")

# —— 用户拍板的参数默认值（见模块 docstring）——
DEFAULT_LEAD_S = 3600.0
DEFAULT_DRAIN_TIMEOUT_S = 300.0
DEFAULT_DRAIN_MAX_S = 3600.0
DEFAULT_DRAIN_MIN_REMAINING_S = 600.0
DEFAULT_WINDOW_S = 6 * 3600.0
DEFAULT_UNASSIGN_AFTER_S = 900.0
DEFAULT_MIN_INTERVAL_S = 30.0
DEFAULT_MIN_WINDOW_S = 1800.0
DEFAULT_TICK_INTERVAL_S = 30.0

# —— pool（额外算力池）默认值；rotation.json 的 pool 段可覆盖 ——
DEFAULT_POOL_ENABLED = False
DEFAULT_SCALE_OUT_LOAD_PER_CPU = 3.5
DEFAULT_SCALE_OUT_TICKS = 3
DEFAULT_SCALE_IN_LOAD_PER_CPU = 1.5
DEFAULT_SCALE_IN_MINUTES = 10.0
DEFAULT_POOL_DRAIN_TIMEOUT_S = 600.0
#: 动态代理权重的上下限：负载信号再极端也不让某端彻底饿死/独占。
POOL_WEIGHT_MIN = 0.1
POOL_WEIGHT_MAX = 10.0

#: 后端 /v1/health 探测超时；每 tick 一次，必须短。
HEALTH_TIMEOUT_S = 3.0
#: 代理控制文件版本：v2 增加 mode/targets/weights，同时保留 target 兼容旧代理。
PROXY_CONTROL_VERSION = 2

#: 磁盘水位门限（不做成配置，避免和调度器阈值漂移）。低于 WARN 只告警，
#: 低于 CRITICAL 记 critical；写盘失败一律不阻断本轮决策，留给下一 tick 重试。
DISK_WARN_BYTES = 2 * 1024**3  # 2 GiB
DISK_CRITICAL_BYTES = 500 * 1024**2  # 500 MiB

#: 账号 → relay backend 名/端口的**内置**映射（历史手工映射，兼容老配置）。
#: backend 名必须稳定：它同时是 lease 的 name、notebook hash 的一部分和
#: relay 的 -backend 名。relay 挂 colab-a/b/c/d（harness/relay-backends/*.json，
#: 经 -policy-dir 热加载）；colab-a 与旧 colab 策略同占 19002，relay 会跳过
#: 它直到 colab.json 退役——代理按端口拨号，不受影响。
#:
#: 新增账号不再需要改这张表：rotation.json 里没写映射的账号由
#: ``resolve_account_configs`` 自动分配 ``colab-<字母>`` + 从 19002 起第一个
#: 空闲端口，并持久化到**状态侧**映射文件（``account-backends.json``），
#: 不会重写用户手写的 rotation.json。
DEFAULT_BACKENDS: dict[str, tuple[str, int]] = {
    "primary": ("colab-a", 19002),
    "cozzy1141": ("colab-b", 19003),
    "cozzy1147": ("colab-c", 19004),
    "cozzy1149": ("colab-d", 19005),
}

#: 自动映射账号的**小时**预算模板：24h / 168h（7d = 24×7）。
#:
#: ROOTFIX-L2FIX4：starts 不再写死 8，而是每 tick 按**实际账号数**推导
#: （``rot.derive_starts_budget``）。这里保留 8 只是 clamp 的下界和
#: “手动优先”的基准值；真正生效的额度见 ``budget_allocation`` 状态字段。
DEFAULT_ACCOUNT_HOURS_24H: float = 24.0
DEFAULT_ACCOUNT_HOURS_7D: float = DEFAULT_ACCOUNT_HOURS_24H * 7.0
DEFAULT_ACCOUNT_BUDGET = rot.Budget(
    max_hours_24h=DEFAULT_ACCOUNT_HOURS_24H,
    max_hours_7d=DEFAULT_ACCOUNT_HOURS_7D,
    max_starts_24h=rot.STARTS_BUDGET_MIN,
)
#: 寿命估计的滚动窗口：24h 内确认死亡的 runtime 样本。
BUDGET_LIFETIME_WINDOW_S: float = 24 * 3600.0
#: 为寿命估计最多回读 executor-events 的尾部字节数（大文件不能拖慢 tick）。
BUDGET_EVENTS_TAIL_BYTES: int = 512 * 1024
#: 旧通用后端名（bridge 老部署的 ``colab``，单独占 19002）。primary 迁移完成后退役。
GENERIC_BACKEND = "colab"
GENERIC_PORT = 19002
#: 需要独立端口的特殊账号：与通用 colab 后端同占 19002，迁移到独占端口。
PRIMARY_SLUG = "primary"
#: 自动分配端口的起点（19002 起往上找空闲）。
AUTO_PORT_START = 19002
#: 自动分配的 backend 名格式：colab-<字母>（a, b, …, z, aa, ab, …）。
AUTO_BACKEND_PREFIX = "colab-"
#: 自动映射文件的 schema 版本。
MAPPING_VERSION = 1
#: TCP 端口上限（分配器试到这里还没空就报错，不能无限往上试）。
MAX_PORT = 65535
#: rotation.json 顶层 ``reserved_ports`` 的默认值：空集。
#:
#: 正常情况靠宿主试绑探测兜底（见 ``probe_port_bindable``）；这个显式保留集
#: 只用于“端口现在是空的，但永远别分配给它”的场景——例如宿主 nginx stream
#: 的 Xray 入站（2026-12-02 的 19010 事故），或留给运维手工起的服务。
DEFAULT_RESERVED_PORTS: tuple[int, ...] = ()
#: 端口对账的固定复查间隔（秒）。启动首 tick、以及映射文件被改动时立即跑，
#: 不等这个间隔：文件变化说明分配结果变了，必须马上复核。
PORT_RECONCILE_INTERVAL_S = 300.0
#: relay-status.json 的新鲜度上限（秒）。relay 每 5s 刷一次；超过这个年龄
#: 就当“不可确认”——只告警、绝不据此自动改派端口。
RELAY_STATUS_MAX_AGE_S = 180.0
#: relay 状态文件路径覆盖（与 bridge 的 ``BRIDGE_RELAY_STATUS`` 同名同义）。
RELAY_STATUS_ENV = "BRIDGE_RELAY_STATUS"

#: bring-up 失败退避：第 n 次连续失败等 BACKOFF_SCHEDULE_S[n-1] 秒再试。
BACKOFF_SCHEDULE_S: tuple[float, ...] = (60.0, 120.0, 240.0, 480.0, 900.0)
#: 状态文件里最多保留多少条“已计入退避的租约 id”（防止无限增长）。
MAX_BACKOFF_COUNTED = 200

#: 执行端死亡事件（bridge/relay 写）：每行
#: {"name","dead_at","dead_at_unix","reason","uptime_s"}，``dead_at`` 是
#: ISO-8601 字符串。**写在 bridge 的状态目录**（``$XDG_STATE_HOME/bridge/``，
#: 默认 ``~/.local/state/bridge/executor-events.jsonl``），配置目录
#: ``~/.config/bridge`` 下没有这个文件。可用 rotation.json 的
#: ``executor_events_path`` 或环境变量 COLAB_EXECUTOR_EVENTS_PATH 覆盖。
EXECUTOR_EVENTS_ENV = "COLAB_EXECUTOR_EVENTS_PATH"
#: 事件文件名（与 bridge 一致）。
EXECUTOR_EVENTS_FILENAME = "executor-events.jsonl"
#: 只消费这么新的事件（dead_at 落在 [now-window, now+60]）；更老的多半是
#: offset 丢失后的历史行，重放会把健康租约误判成快死。
EXECUTOR_EVENTS_MAX_AGE_S = 600.0
#: 事件只对**事件之后创建**的租约生效的抖动窗口（秒）。同一 backend 换代
#: 很快：dead_at 早于当前租约 created 的事件是上一代租约的，重放会误杀新租约。
EXECUTOR_EVENTS_LEASE_SLACK_S = 5.0
#: 两次 plan tick 之间单独消费事件的节奏（秒）。plan 仍按 tick_interval_s
#: （默认 30s）跑，死亡事件不能等它——否则“relay 判死 → 控制器看见”又多 30s。
EXECUTOR_EVENTS_WATCH_INTERVAL_S = 2.0
#: 计划内断开的 reason 关键字（小写匹配）：这些不算异常死亡，不缩短探活。
EXECUTOR_EVENTS_PLANNED_MARKERS: tuple[str, ...] = (
    "planned",
    "stop",
    "shutdown",
    "graceful",
    "intentional",
    "rotation",
    "drain",
    "normal",
    "unassign",
)

PROXY_HOST = "127.0.0.1"
PROXY_STATUS_MAX_AGE_S = 120.0
MAX_ALERTS = 20
#: primary 端口迁移的重试间隔：验证（探活）失败后每 60s 重试一次——relay 策略
#: 热加载约 2s，留出 executor 重新注册的时间。验证通过前绝不记 done。
MIGRATION_RETRY_S = 60.0
#: 同因重复告警的限频窗口（秒）。
#:
#: ``plan()`` 每 tick 都会重新产出同一根因的 Alert（successor_failed /
#: successor_stuck / min_serving_unmet 等）；旧去重只跟“上一条”比，中间插入
#: 别的告警就会每 tick 追一条（L5R2 实测 17 分钟 52 条）。窗口内只留第一条，
#: 窗口过后或补位/交接成功后（状态变化）允许再报。
ALERT_REPEAT_WINDOW_S = 900.0
#: 需要限频的告警类型（其余类型保持“上一条去重”的旧语义）。
ALERT_REPEAT_LIMITED_KINDS = frozenset(
    {
        "successor_failed",
        "successor_stuck",
        "min_serving_unmet",
        "lease_unreachable",
        "primary_port_migration_unverified",
        # 端口对账：手动映射冲突 / relay-status 不可确认会每轮对账重复报，
        # 必须限频；自动改派只在真的发生变化时记一次，不必限频。
        "port_conflict_manual",
        "port_conflict_unverified",
    }
)
#: rotation.json 的 action_history 环形缓冲长度：last_plan 只活一个 tick，
#: 动作历史是事后复盘“谁在什么时候停了哪个租约”的唯一持久记录。
MAX_ACTION_HISTORY = 50
#: rotation.json 里 rescue_outcomes 保留的最近条数（按 at 排序）。
MAX_RESCUE_OUTCOMES = 20

_LEASE_NAME_CHARS = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")


def default_config_path() -> Path:
    """轮转配置：~/.config/colab-lab/rotation.json（不存在即默认关闭）。"""
    return config.config_dir() / "rotation.json"


def default_state_path() -> Path:
    """轮转运行时状态：~/.local/state/colab-lab/rotation.json。"""
    return config.state_dir() / "rotation.json"


def default_proxy_control_path() -> Path:
    return config.state_dir() / "colab-proxy.json"


def default_proxy_status_path() -> Path:
    return config.state_dir() / "colab-proxy-status.json"


def default_account_map_path() -> Path:
    """账号 → backend/端口的自动映射（状态侧，不污染用户手写的 rotation.json）。"""
    return config.state_dir() / "account-backends.json"


def default_relay_policy_dir() -> Path:
    """bridge relay 的后端策略目录（与 ``keepalive.sh`` 的 POLICY_DIR 同一处）。

    relay 的监听端口就写在这里的 ``<backend>.json``；colab-lab 侧的材料迁移/
    自动分配如果不同步它，relay 永远绑旧端口（L5R2：colab-a 19006 从未监听）。
    """
    raw = os.environ.get("COLAB_RELAY_POLICY_DIR")
    if raw:
        return Path(raw).expanduser()
    return Path("~/.config/bridge/executors").expanduser()


def default_executor_events_path() -> Path:
    """bridge 的执行端死亡事件 JSONL（与 bridge 的**状态**目录同源）。

    relay 把事件写在 ``$XDG_STATE_HOME/bridge/executor-events.jsonl``（默认
    ``~/.local/state/bridge/executor-events.jsonl``），**不是**配置目录
    ``~/.config/bridge``（L5 实测：那里没有这个文件，控制器永远读不到事件，
    只能回落 4 × 60s 探活）。容器里必须把 host 的状态目录只读挂进来，
    见 Dockerfile 的 docker run 示例与 docs/LEASE-ROTATION.md。
    """
    env = os.environ.get(EXECUTOR_EVENTS_ENV)
    if env:
        return Path(env).expanduser()
    return config.state_dir().parent / "bridge" / EXECUTOR_EVENTS_FILENAME


def default_relay_status_path() -> Path:
    """bridge relay 的状态文件：每个后端端口是否真的在监听、失败原因。

    relay 每 5s 刷一次 ``$XDG_STATE_HOME/bridge/relay-status.json``（默认
    ``~/.local/state/bridge/relay-status.json``，可用 ``BRIDGE_RELAY_STATUS``
    覆盖）。端口对账靠它区分两种“试绑失败”：

    * relay **自己**在该端口监听 → 正常（relay-status 里 listen=true），别改派；
    * 端口被外部进程占着（listen=false，error=address already in use）→ 必须改派。

    文件缺失/损坏/过期时不能猜：只告警不改派（见
    ``reconcile_mapping_ports`` 的 unverified 分支）。
    """
    env = os.environ.get(RELAY_STATUS_ENV)
    if env:
        return Path(env).expanduser()
    return config.state_dir().parent / "bridge" / "relay-status.json"


def _parse_event_time(value: Any) -> float | None:
    """把事件时间解析成 epoch 秒：epoch 数字/字符串，或 ISO-8601（含 Z）。"""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        stamp = float(value)
        return stamp if math.isfinite(stamp) and stamp > 0 else None
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    try:
        stamp = float(text)
    except ValueError:
        pass
    else:
        return stamp if math.isfinite(stamp) and stamp > 0 else None
    iso = f"{text[:-1]}+00:00" if text[-1] in ("Z", "z") else text
    try:
        parsed = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _event_time(event: dict[str, Any]) -> float | None:
    """事件时间：优先 ``dead_at_unix``（整数），再退 ``dead_at``（epoch/ISO）。"""
    for key in ("dead_at_unix", "dead_at"):
        if key not in event:
            continue
        stamp = _parse_event_time(event.get(key))
        if stamp is not None:
            return stamp
    return None


def _read_json(path: str | Path) -> dict[str, Any] | None:
    try:
        raw = Path(path).expanduser().read_text()
    except (OSError, ValueError):
        return None
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return doc if isinstance(doc, dict) else None


def read_backend_health(
    host: str, port: int, timeout_s: float = HEALTH_TIMEOUT_S
) -> dict[str, Any] | None:
    """读某后端 relay 端口的执行端 ``/v1/health``；任何失败返回 None。

    None 有两种含义，在本模块里不加区分：真的不监听（ECONNREFUSED）、或者
    监听但没有执行端注册（503/网关错误）。两者都不能接新会话，所以都算
    “不可达”。
    """
    url = f"http://{host}:{int(port)}/v1/health"
    try:
        with urllib.request.urlopen(  # noqa: S310 — 只连本机回环
            url, timeout=max(0.1, float(timeout_s))
        ) as resp:
            raw = resp.read(65536)
    except (urllib.error.URLError, OSError, ValueError):
        return None
    try:
        doc = json.loads(raw)
    except (ValueError, TypeError):
        return None
    return doc if isinstance(doc, dict) else None


def probe_backend_reachable(
    host: str, port: int, timeout_s: float = HEALTH_TIMEOUT_S
) -> bool:
    """端口是否真的能接活：能读到执行端 ``/v1/health`` 才算可达。"""
    return read_backend_health(host, port, timeout_s) is not None


def make_reachability_provider(
    timeout_s: float = HEALTH_TIMEOUT_S,
) -> Callable[[str, int], bool]:
    """生产用探活提供方：控制器每 tick 对可服务租约的后端拨一次健康检查。"""

    def _probe(host: str, port: int) -> bool:
        return probe_backend_reachable(host, port, timeout_s)

    return _probe


def probe_port_bindable(port: int, host: str = PROXY_HOST) -> bool:
    """宿主上能否绑定 ``host:port``（绑定后立即释放）。True = 空闲可用。

    colab-lab 容器是 host 网络，relay 绑 ``127.0.0.1:<port>``；在同一个地址上
    试绑就能判断候选端口是否已被别的进程（nginx stream 的 Xray 入站、上一个
    relay、手工服务）占着。

    **故意不设 ``SO_REUSEADDR``**：Linux 上两个都设了 SO_REUSEADDR 的 socket
    可以同时 bind 同一个 ``addr:port``（实测连 listen 都能过），那样探测会把
    “已被占用的端口”误判成空闲——relay 绑上去后流量被撕成两半，比直接拒绝更
    糟。代价是 TIME_WAIT 残留会被当成占用（最多几十秒），分配器跳过它换下一
    个即可，宁可保守。

    只 bind 不 listen、不发包：对目标进程零干扰。
    """
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= MAX_PORT:
        return False
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind((host, int(port)))
        return True
    except OSError:
        return False
    finally:
        try:
            sock.close()
        except OSError:  # pragma: no cover — close 失败不影响结论
            pass


def _addr_port(addr: Any) -> int | None:
    """从 ``127.0.0.1:19012`` / ``:19012`` 里取端口；解析不出来返回 None。"""
    if not isinstance(addr, str):
        return None
    tail = addr.rsplit(":", 1)[-1].strip()
    if not tail.isdigit():
        return None
    port = int(tail)
    return port if 1 <= port <= MAX_PORT else None


def read_relay_backend_states(
    path: str | Path | None = None,
    *,
    now: float,
    max_age_s: float = RELAY_STATUS_MAX_AGE_S,
) -> dict[str, dict[str, Any]] | None:
    """读 relay-status.json，返回 ``backend → {name,addr,listen,error,failed_at}``。

    **None 表示“不可确认”**（文件缺失/损坏/过期）：调用方只能告警，不能据此
    改派端口——把正在正常监听的 relay 判成冲突、反复改派，比暂时不改派危险
    得多。

    同一个 backend 可能出现在多个 group 里（不同 register 端口）；只要其中
    任意一条在监听就算在监听（合并时 listen=True 优先）。
    """
    doc = _read_json(path or default_relay_status_path())
    if doc is None:
        return None
    updated = doc.get("updated")
    if isinstance(updated, bool) or not isinstance(updated, (int, float)):
        return None
    age = float(now) - float(updated)
    if age > max(0.0, float(max_age_s)) or age < -EXECUTOR_EVENTS_MAX_AGE_S:
        return None
    groups = doc.get("groups")
    if not isinstance(groups, list):
        return None
    states: dict[str, dict[str, Any]] = {}
    for group in groups:
        if not isinstance(group, dict):
            continue
        raw = group.get("backend_states")
        if not isinstance(raw, list):
            continue
        for item in raw:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            if not isinstance(name, str) or not name:
                continue
            entry = {
                "name": name,
                "addr": str(item.get("addr") or ""),
                "listen": bool(item.get("listen")),
                "error": str(item.get("error") or ""),
                "failed_at": item.get("failed_at"),
            }
            prev = states.get(name)
            if prev is not None and prev["listen"] and not entry["listen"]:
                continue
            states[name] = entry
    return states


def _atomic_write_json(path: str | Path, doc: dict[str, Any]) -> None:
    """原子写 0600；失败会抛错，调用方决定是记日志还是让 tick 失败。"""
    target = Path(path).expanduser()
    parent = target.parent
    if not parent.exists():
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
    else:
        parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp{os.getpid()}-{os.urandom(4).hex()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(doc, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


@dataclass
class AccountConfig:
    backend: str
    port: int
    budget: rot.Budget = field(default_factory=rot.Budget)
    #: rotation.json 里**显式**写了 ``max_starts_24h``（手动优先，不被动态推导覆盖）。
    #: 只写了小时预算的账号仍走推导：小时预算是 runtime 时长，starts 是次数，
    #: 两者口径不同，不能因为写了 24h 就冻结次数。
    budget_starts_explicit: bool = False


def _as_float(doc: dict[str, Any], key: str, default: float, warnings: list[str]) -> float:
    raw = doc.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(raw):
        warnings.append(f"rotation.json 的 {key} 非法（{raw!r}），用默认值 {default}")
        return float(default)
    if raw < 0:
        warnings.append(f"rotation.json 的 {key} 为负（{raw!r}），用默认值 {default}")
        return float(default)
    return float(raw)


def _starts_budget_explicit(raw: Any) -> bool:
    """账号配置里是否**显式**给了合法的 ``max_starts_24h``（手动优先的判据）。"""
    if not isinstance(raw, dict):
        return False
    value = raw.get("max_starts_24h")
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _as_budget(raw: Any, warnings: list[str], slug: str) -> rot.Budget:
    """解析账号预算；缺省字段用默认模板（24h/168h/starts 下界）而不是旧 4h/20h/3。

    ``max_starts_24h`` 的这一份默认值只是兜底：账号没显式写 starts 时，
    真实值由 ``_effective_budget`` 按账号数动态推导（手动优先）。
    """
    if not isinstance(raw, dict):
        return DEFAULT_ACCOUNT_BUDGET
    kwargs: dict[str, Any] = {
        "max_hours_24h": DEFAULT_ACCOUNT_BUDGET.max_hours_24h,
        "max_hours_7d": DEFAULT_ACCOUNT_BUDGET.max_hours_7d,
        "max_starts_24h": DEFAULT_ACCOUNT_BUDGET.max_starts_24h,
    }
    for key in ("max_hours_24h", "max_hours_7d"):
        value = raw.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0:
            kwargs[key] = float(value)
        elif value is not None:
            warnings.append(f"账号 {slug} 的预算 {key} 非法（{value!r}），用默认值")
    starts = raw.get("max_starts_24h")
    if isinstance(starts, int) and not isinstance(starts, bool) and starts >= 0:
        kwargs["max_starts_24h"] = starts
    elif starts is not None:
        warnings.append(f"账号 {slug} 的预算 max_starts_24h 非法（{starts!r}），用默认值")
    return rot.Budget(**kwargs)


def _as_int(
    doc: dict[str, Any], key: str, default: int, warnings: list[str], *, minimum: int = 0
) -> int:
    raw = doc.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, int):
        warnings.append(f"rotation.json 的 {key} 非法（{raw!r}），用默认值 {default}")
        return int(default)
    if raw < minimum:
        warnings.append(f"rotation.json 的 {key} 小于 {minimum}（{raw!r}），用默认值 {default}")
        return int(default)
    return int(raw)


def _as_bool(doc: dict[str, Any], key: str, default: bool, warnings: list[str]) -> bool:
    raw = doc.get(key, default)
    if not isinstance(raw, bool):
        warnings.append(f"rotation.json 的 {key} 非布尔（{raw!r}），用默认值 {default}")
        return bool(default)
    return raw


def _parse_pool(raw: Any, warnings: list[str]) -> rot.PoolConfig:
    """解析 ``pool`` 段；缺省/非法字段一律退回安全默认（enabled=false）。"""
    if raw is None:
        return rot.PoolConfig()
    if not isinstance(raw, dict):
        warnings.append("rotation.json 的 pool 不是对象，忽略（pool.enabled=false）")
        return rot.PoolConfig()
    return rot.PoolConfig(
        enabled=_as_bool(raw, "enabled", DEFAULT_POOL_ENABLED, warnings),
        # 0 = 按映射后账号数自动推导（N<=3→2，N>=4→ceil(N/2)，上限 N-1）；
        # >0 = 运维显式覆盖。
        min_serving=_as_int(raw, "min_serving", 0, warnings, minimum=0),
        scale_out_load_per_cpu=_as_float(
            raw, "scale_out_load_per_cpu", DEFAULT_SCALE_OUT_LOAD_PER_CPU, warnings
        ),
        scale_out_ticks=_as_int(
            raw, "scale_out_ticks", DEFAULT_SCALE_OUT_TICKS, warnings, minimum=1
        ),
        scale_in_load_per_cpu=_as_float(
            raw, "scale_in_load_per_cpu", DEFAULT_SCALE_IN_LOAD_PER_CPU, warnings
        ),
        scale_in_minutes=_as_float(raw, "scale_in_minutes", DEFAULT_SCALE_IN_MINUTES, warnings),
        drain_timeout_s=_as_float(raw, "drain_timeout_s", DEFAULT_POOL_DRAIN_TIMEOUT_S, warnings),
    )


def _parse_reserved_ports(raw: Any, warnings: list[str]) -> tuple[int, ...]:
    """解析 rotation.json 顶层的 ``reserved_ports``（非法项丢弃并告警）。"""
    if raw is None:
        return DEFAULT_RESERVED_PORTS
    if not isinstance(raw, (list, tuple)):
        warnings.append(f"rotation.json 的 reserved_ports 不是列表（{raw!r}），忽略")
        return DEFAULT_RESERVED_PORTS
    out: list[int] = []
    for item in raw:
        if isinstance(item, bool) or not isinstance(item, int) or not 1 <= item <= MAX_PORT:
            warnings.append(f"reserved_ports 里的 {item!r} 不是合法端口号，忽略")
            continue
        if item not in out:
            out.append(int(item))
    return tuple(sorted(out))


def load_rotation_config(
    path: str | Path | None = None,
    *,
    mapping_path: str | Path | None = None,
) -> tuple[rot.RotationConfig, dict[str, AccountConfig], list[str]]:
    """读 rotation.json；文件缺失/损坏时返回默认配置（enabled=false）。

    返回 (RotationConfig, 账号映射, 警告列表)。账号映射优先级：

    1. 内置 DEFAULT_BACKENDS（历史手工映射，兼容老部署）；
    2. 状态侧自动映射文件 ``account-backends.json``（自动分配的账号）；
    3. rotation.json 的 accounts 段（**用户手写，永远最高优先**）。

    只写 ``{"enabled": true}`` 也能跑，不用把账号再抄一遍；新增账号不需要
    改 rotation.json，解析层会自动分配 backend/端口（见
    ``resolve_account_configs``）。
    """
    warnings: list[str] = []
    accounts: dict[str, AccountConfig] = {
        slug: AccountConfig(backend=backend, port=port, budget=DEFAULT_ACCOUNT_BUDGET)
        for slug, (backend, port) in DEFAULT_BACKENDS.items()
    }
    cfg = rot.RotationConfig(
        enabled=False,
        lead_s=DEFAULT_LEAD_S,
        window_s=DEFAULT_WINDOW_S,
        drain_timeout_s=DEFAULT_DRAIN_TIMEOUT_S,
        drain_max_s=DEFAULT_DRAIN_MAX_S,
        drain_min_remaining_s=DEFAULT_DRAIN_MIN_REMAINING_S,
        unassign_after_s=DEFAULT_UNASSIGN_AFTER_S,
        min_interval_s=DEFAULT_MIN_INTERVAL_S,
        min_window_s=DEFAULT_MIN_WINDOW_S,
        bringup_grace_s=rot.DEFAULT_BRINGUP_GRACE_S,
        max_parallel_bringups=rot.DEFAULT_MAX_PARALLEL_BRINGUPS,
    )
    cfg_path = Path(path).expanduser() if path else default_config_path()
    doc = _read_json(cfg_path)
    if doc is None:
        warnings.append(f"rotation.json 不存在或损坏（{cfg_path}）：用默认配置（enabled=false）")
        return cfg, accounts, warnings
    enabled = doc.get("enabled", False)
    if not isinstance(enabled, bool):
        warnings.append(f"rotation.json 的 enabled 非布尔（{enabled!r}），按 false 处理")
        enabled = False
    cfg = rot.RotationConfig(
        enabled=enabled,
        lead_s=_as_float(doc, "lead_s", DEFAULT_LEAD_S, warnings),
        window_s=_as_float(doc, "window_s", DEFAULT_WINDOW_S, warnings),
        drain_timeout_s=_as_float(doc, "drain_timeout_s", DEFAULT_DRAIN_TIMEOUT_S, warnings),
        drain_max_s=_as_float(doc, "drain_max_s", DEFAULT_DRAIN_MAX_S, warnings),
        drain_min_remaining_s=_as_float(
            doc, "drain_min_remaining_s", DEFAULT_DRAIN_MIN_REMAINING_S, warnings
        ),
        unassign_after_s=_as_float(doc, "unassign_after_s", DEFAULT_UNASSIGN_AFTER_S, warnings),
        min_interval_s=_as_float(doc, "min_interval_s", DEFAULT_MIN_INTERVAL_S, warnings),
        min_window_s=_as_float(doc, "min_window_s", DEFAULT_MIN_WINDOW_S, warnings),
        bringup_grace_s=max(
            0.0,
            _as_float(doc, "bringup_grace_s", rot.DEFAULT_BRINGUP_GRACE_S, warnings),
        ),
        max_parallel_bringups=max(
            1,
            int(_as_float(doc, "max_parallel_bringups", rot.DEFAULT_MAX_PARALLEL_BRINGUPS, warnings)),
        ),
        # 动态 starts 预算的安全系数：非法/<=0 时回退 1.45（L2FIX3 口径）。
        budget_safety_factor=(
            _as_float(
                doc,
                "budget_safety_factor",
                rot.DEFAULT_BUDGET_SAFETY_FACTOR,
                warnings,
            )
            or rot.DEFAULT_BUDGET_SAFETY_FACTOR
        ),
        pool=_parse_pool(doc.get("pool"), warnings),
        # 全局创建速率上限（次/小时）：池补位 + warm 补位合计，active 接班除外。
        max_creates_per_hour=_as_int(
            doc,
            "max_creates_per_hour",
            rot.DEFAULT_MAX_CREATES_PER_HOUR,
            warnings,
            minimum=0,
        ),
        reserved_ports=_parse_reserved_ports(doc.get("reserved_ports"), warnings),
    )
    mapping = load_account_mapping(mapping_path)
    for slug, entry in mapping["accounts"].items():
        if slug in accounts:
            continue
        accounts[slug] = AccountConfig(
            backend=entry["backend"],
            port=int(entry["port"]),
            budget=DEFAULT_ACCOUNT_BUDGET,
        )
    # 已完成的 primary 端口迁移在这里生效（只读应用，不建档）。
    _apply_primary_migration(accounts, mapping, 0.0, create=False)

    raw_accounts = doc.get("accounts")
    if raw_accounts is not None:
        if not isinstance(raw_accounts, dict):
            warnings.append("rotation.json 的 accounts 不是对象，忽略")
        else:
            seen_backends: dict[str, str] = {ac.backend: slug for slug, ac in accounts.items()}
            for slug, raw in raw_accounts.items():
                if not isinstance(slug, str) or not slug:
                    warnings.append(f"accounts 里有非法 slug（{slug!r}），忽略")
                    continue
                if not isinstance(raw, dict):
                    warnings.append(f"账号 {slug} 的配置不是对象，忽略")
                    continue
                backend = raw.get("backend")
                port = raw.get("port")
                if (
                    not isinstance(backend, str)
                    or not backend
                    or any(c not in _LEASE_NAME_CHARS for c in backend)
                ):
                    warnings.append(f"账号 {slug} 的 backend 非法（{backend!r}），忽略")
                    continue
                if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
                    warnings.append(f"账号 {slug} 的 port 非法（{port!r}），忽略")
                    continue
                owner = seen_backends.get(backend)
                if owner is not None and owner != slug:
                    warnings.append(
                        f"backend {backend} 已被账号 {owner} 占用，" f"账号 {slug} 的映射忽略"
                    )
                    continue
                seen_backends[backend] = slug
                raw_budget = raw.get("budget")
                if raw_budget is None and any(
                    key in raw for key in ("max_hours_24h", "max_hours_7d", "max_starts_24h")
                ):
                    # 兼容平铺写法（老文档示例就是平铺的）：预算三键直接写在
                    # 账号对象顶层时同样生效，不会静默回落默认模板。
                    raw_budget = raw
                accounts[slug] = AccountConfig(
                    backend=backend,
                    port=port,
                    # 预算嵌在 accounts.<slug>.budget 子键下；传整个账号 dict 会
                    # 在顶层找不到 max_hours_*，静默回落默认模板（24h/168h/8）。
                    budget=(
                        DEFAULT_ACCOUNT_BUDGET
                        if raw_budget is None
                        else _as_budget(raw_budget, warnings, slug)
                    ),
                    # 显式 starts = 手动优先（不被动态推导覆盖）；只写小时
                    # 预算的账号仍由账号数推导 starts。
                    budget_starts_explicit=_starts_budget_explicit(raw_budget),
                )
    return cfg, accounts, warnings


# ── 账号 → backend/端口的动态分配 ─────────────────────────────────────────


def _backend_name(index: int) -> str:
    """0 → colab-a, 1 → colab-b, …, 25 → colab-z, 26 → colab-aa。"""
    letters = ""
    n = int(index) + 1
    while n > 0:
        n, rem = divmod(n - 1, 26)
        letters = chr(ord("a") + rem) + letters
    return f"{AUTO_BACKEND_PREFIX}{letters}"


def _next_free_backend(used: set[str]) -> str:
    for index in range(1000):
        name = _backend_name(index)
        if name not in used:
            return name
    raise RuntimeError("没有空闲的 relay backend 名")  # pragma: no cover


def _next_free_port(
    used: set[int],
    *,
    start: int = AUTO_PORT_START,
    reserved_ports: Iterable[int] = (),
    port_probe: Callable[[int], bool] | None = None,
) -> int:
    """从 ``start`` 起找第一个未占用、未预留、且**宿主上真的能绑**的端口。

    ``used`` 只覆盖“我们自己记着的”端口；宿主上还可能有别人的监听（nginx
    stream 的 Xray 入站、手工起的服务）。ROOTFIX-PORTFIX 的根因就是只看
    ``used``：给 colab-h 分了 19010，而 19010 被 Xray 占着 → relay 绑不上 →
    每 30s 重试失败 → 永久 503。所以分配时用 ``port_probe`` 试绑，被占就跳。
    """
    reserved = {int(p) for p in reserved_ports}
    port = max(1, int(start))
    while port <= MAX_PORT:
        if port in used or port in reserved:
            port += 1
            continue
        if port_probe is not None and not port_probe(port):
            logger.info("rotation port occupied, skipping port=%s", port)
            port += 1
            continue
        return port
    raise RuntimeError(f"从 {start} 起没有空闲端口（试到 {MAX_PORT}）")


def allocate_slot(
    used_backends: Iterable[str],
    used_ports: Iterable[int],
    *,
    reserved_ports: Iterable[int] = (),
    port_probe: Callable[[int], bool] | None = None,
) -> tuple[str, int]:
    """分配一个未被占用的 (backend, port)。

    backend 用 ``colab-<字母>``（跳过已占用的），端口从 19002 起找第一个空闲、
    未预留、且宿主上试绑成功的。已分配的映射永不回收（``used_*`` 包含所有历史
    映射），所以 backend 名和端口都稳定：同一账号重启后仍是同一对。
    """
    backends = set(used_backends)
    ports = set(used_ports)
    backend = _next_free_backend(backends)
    port = _next_free_port(
        ports, reserved_ports=reserved_ports, port_probe=port_probe
    )
    return backend, port


def _normalize_mapping_doc(doc: Any) -> dict[str, Any]:
    """把映射文件读成稳定的内部结构（坏条目丢弃，不抛错）。"""
    out: dict[str, Any] = {
        "version": MAPPING_VERSION,
        "updated": 0.0,
        "accounts": {},
        "migrations": {},
    }
    if not isinstance(doc, dict):
        return out
    updated = doc.get("updated")
    if isinstance(updated, (int, float)) and not isinstance(updated, bool):
        out["updated"] = float(updated)
    raw_accounts = doc.get("accounts")
    if isinstance(raw_accounts, dict):
        for slug, entry in raw_accounts.items():
            if not isinstance(slug, str) or not slug or not isinstance(entry, dict):
                continue
            backend = entry.get("backend")
            port = entry.get("port")
            if (
                not isinstance(backend, str)
                or not backend
                or any(c not in _LEASE_NAME_CHARS for c in backend)
                or not isinstance(port, int)
                or isinstance(port, bool)
                or not 1 <= port <= 65535
            ):
                continue
            item = {
                "backend": backend,
                "port": int(port),
                "source": str(entry.get("source") or "auto"),
                "assigned_at": float(entry.get("assigned_at") or 0.0),
            }
            # 端口改派的审计字段（ROOTFIX-PORTFIX）：重载映射后还要能在文件/状态
            # 里看到“从哪个端口、因为什么改过来的”。
            reassigned_from = entry.get("reassigned_from")
            if (
                isinstance(reassigned_from, int)
                and not isinstance(reassigned_from, bool)
                and 1 <= reassigned_from <= MAX_PORT
            ):
                item["reassigned_from"] = int(reassigned_from)
                item["reassigned_at"] = float(entry.get("reassigned_at") or 0.0)
                item["reassigned_reason"] = str(entry.get("reassigned_reason") or "")
            out["accounts"][slug] = item
    raw_migrations = doc.get("migrations")
    if isinstance(raw_migrations, dict):
        for slug, entry in raw_migrations.items():
            if not isinstance(slug, str) or not slug or not isinstance(entry, dict):
                continue
            from_port = entry.get("from_port")
            to_port = entry.get("to_port")
            backend = entry.get("backend")
            if (
                not isinstance(backend, str)
                or not backend
                or not isinstance(from_port, int)
                or not isinstance(to_port, int)
                or isinstance(from_port, bool)
                or isinstance(to_port, bool)
            ):
                continue
            out["migrations"][slug] = {
                "backend": backend,
                "from_port": int(from_port),
                "to_port": int(to_port),
                "state": str(entry.get("state") or "pending"),
                "assigned_at": float(entry.get("assigned_at") or 0.0),
                "activated_at": float(entry.get("activated_at") or 0.0),
            }
    return out


def load_account_mapping(path: str | Path | None = None) -> dict[str, Any]:
    return _normalize_mapping_doc(_read_json(path or default_account_map_path()))


def _port_unusable(
    port: int,
    *,
    reserved_ports: Iterable[int] = (),
    port_probe: Callable[[int], bool] | None = None,
) -> str:
    """端口不可用的原因：``"reserved"`` / ``"occupied"`` / ``""``（可用）。"""
    if int(port) in {int(p) for p in reserved_ports}:
        return "reserved"
    if port_probe is not None and not port_probe(int(port)):
        return "occupied"
    return ""


def _relay_listens_on(states: dict[str, Any] | None, backend: str, port: int) -> bool:
    """relay-status 是否表明 ``backend`` 正在 ``port`` 上监听（这就不算冲突）。"""
    if not states:
        return False
    entry = states.get(backend)
    if not isinstance(entry, dict) or not entry.get("listen"):
        return False
    addr_port = _addr_port(entry.get("addr"))
    return addr_port is None or addr_port == int(port)


def reconcile_mapping_ports(
    accounts: dict[str, "AccountConfig"],
    mapping: dict[str, Any],
    *,
    reserved_ports: Iterable[int] = (),
    manual_slugs: Iterable[str] = (),
    port_probe: Callable[[int], bool] | None = None,
    relay_states: dict[str, dict[str, Any]] | None = None,
    now: float = 0.0,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """复核已持久化的自动映射端口，返回 ``(changes, warnings)``。

    判定（ROOTFIX-PORTFIX 根因：分配时没探测宿主占用）：

    * 预留端口（``reserved_ports``）→ 自动映射必须改派，手动映射只告警；
    * 试绑失败 + relay-status 表明 relay 没在该端口监听 → 被外部进程占用，
      自动映射改派，手动映射只告警；
    * 试绑失败 + relay-status 不可确认（None）→ **不改派**，只告警
      （``port_conflict_unverified``）：误判会让正在服务的后端换端口，代价
      比“暂时不改派”高得多；
    * relay 正在该端口监听 → 正常，不动。

    ``manual_slugs`` / ``source="manual"`` 的映射是用户意图，永不自动改派
    （只告警，由运维改 rotation.json）。

    改派会同时更新 ``accounts``（同一 tick 的 plan 立刻用新端口）和
    ``mapping["accounts"][slug"]``（调用方负责持久化），并记录
    ``reassigned_from/at/reason`` 便于复盘。
    """
    changes: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    reserved = {int(p) for p in reserved_ports}
    manual = {str(s) for s in manual_slugs}
    used_ports = {int(ac.port) for ac in accounts.values()} | {GENERIC_PORT}
    for slug, entry in mapping.get("accounts", {}).items():
        if slug not in accounts and isinstance(entry, dict):
            try:
                used_ports.add(int(entry.get("port")))
            except (TypeError, ValueError):
                continue
    for migration in mapping.get("migrations", {}).values():
        if isinstance(migration, dict):
            try:
                used_ports.add(int(migration.get("to_port")))
            except (TypeError, ValueError):
                continue

    # 手写账号（DEFAULT_BACKENDS / rotation.json）通常**不在**映射文件里，
    # 它们的端口冲突同样要报（只告警不改派），所以遍历两侧的并集。
    for slug in sorted(set(mapping.get("accounts", {})) | set(accounts)):
        if slug not in accounts:
            continue
        raw_entry = mapping.get("accounts", {}).get(slug)
        entry = raw_entry if isinstance(raw_entry, dict) else {}
        backend = str(entry.get("backend") or accounts[slug].backend)
        try:
            port = int(entry["port"] if entry else accounts[slug].port)
        except (KeyError, TypeError, ValueError):
            continue
        reason = _port_unusable(
            port, reserved_ports=reserved, port_probe=port_probe
        )
        if not reason:
            continue
        if reason == "occupied" and _relay_listens_on(relay_states, backend, port):
            continue
        # 没有映射条目 = 纯手写配置 → 手动映射。
        is_manual = (
            not entry or slug in manual or str(entry.get("source") or "") == "manual"
        )
        if is_manual:
            warnings.append(
                {
                    "kind": "port_conflict_manual",
                    "account": slug,
                    "backend": backend,
                    "port": port,
                    "reason": reason,
                    "message": (
                        f"手动映射账号 {slug}（{backend}）的端口 {port} "
                        f"不可用（{reason}），按用户意图保留，请改 rotation.json"
                    ),
                }
            )
            continue
        if reason == "occupied" and relay_states is None:
            warnings.append(
                {
                    "kind": "port_conflict_unverified",
                    "account": slug,
                    "backend": backend,
                    "port": port,
                    "reason": reason,
                    "message": (
                        f"账号 {slug}（{backend}）的端口 {port} 试绑失败，但 "
                        "relay-status 不可确认，暂不改派"
                    ),
                }
            )
            continue
        try:
            new_port = _next_free_port(
                used_ports, reserved_ports=reserved, port_probe=port_probe
            )
        except RuntimeError as exc:
            warnings.append(
                {
                    "kind": "port_reconcile_failed",
                    "account": slug,
                    "backend": backend,
                    "port": port,
                    "reason": reason,
                    "message": f"账号 {slug}（{backend}）端口 {port} 需要改派，但没找到空闲端口：{exc}",
                }
            )
            continue
        entry["port"] = int(new_port)
        entry["reassigned_from"] = int(port)
        entry["reassigned_at"] = float(now)
        entry["reassigned_reason"] = reason
        accounts[slug] = AccountConfig(
            backend=accounts[slug].backend,
            port=int(new_port),
            budget=accounts[slug].budget,
            budget_starts_explicit=accounts[slug].budget_starts_explicit,
        )
        used_ports.add(int(new_port))
        changes.append(
            {
                "account": slug,
                "backend": backend,
                "from_port": int(port),
                "to_port": int(new_port),
                "reason": reason,
                "at": float(now),
            }
        )
    return changes, warnings


def _apply_primary_migration(
    accounts: dict[str, AccountConfig],
    mapping: dict[str, Any],
    now: float,
    *,
    create: bool,
    reserved_ports: Iterable[int] = (),
    port_probe: Callable[[int], bool] | None = None,
) -> bool:
    """primary 从通用后端 ``colab``(:19002) 迁移到独占端口。

    * 还没登记迁移：分配一个未被占用的端口，状态 ``pending``。此时 primary
      仍然沿用旧端口（通用 colab 与 relay colab-a 同占 19002，直连还能用），
      旧 ``colab`` 条目继续兼容。
    * 状态 ``done``：primary 解析到新端口——迁移在它下一次换租约时生效
      （``_activate_pending_migrations`` 只在 primary 没有 holding 租约时才翻
      done，所以正在服务的租约不会被中途改端口）。

    ``create=False`` 用于“只读解析”的场景（例如 rotation_rescue 只想要端口
    表）：不会凭空写入 pending 迁移。
    """
    entry = accounts.get(PRIMARY_SLUG)
    if entry is None:
        return False
    migration = mapping["migrations"].get(PRIMARY_SLUG)
    if not isinstance(migration, dict):
        if not create or entry.port != GENERIC_PORT:
            return False
        used_ports = {ac.port for ac in accounts.values()} | {GENERIC_PORT}
        mapping["migrations"][PRIMARY_SLUG] = {
            "backend": entry.backend,
            "from_port": entry.port,
            "to_port": _next_free_port(
                used_ports, reserved_ports=reserved_ports, port_probe=port_probe
            ),
            "state": "pending",
            "assigned_at": float(now),
            "activated_at": 0.0,
        }
        logger.info(
            "rotation primary port migration planned backend=%s from=%s to=%s",
            entry.backend,
            entry.port,
            mapping["migrations"][PRIMARY_SLUG]["to_port"],
        )
        return True
    if migration.get("state") == "done" and entry.port == migration.get("from_port"):
        accounts[PRIMARY_SLUG] = AccountConfig(
            backend=str(migration["backend"]),
            port=int(migration["to_port"]),
            budget=entry.budget,
            budget_starts_explicit=entry.budget_starts_explicit,
        )
        return True
    return False


def resolve_account_configs(
    enabled_slugs: Iterable[str],
    accounts: dict[str, AccountConfig],
    mapping: dict[str, Any],
    now: float,
    *,
    reserved_ports: Iterable[int] = (),
    port_probe: Callable[[int], bool] | None = None,
) -> tuple[dict[str, AccountConfig], dict[str, Any], bool]:
    """把手写的账号映射补齐成“每个启用账号都有 backend/端口”。

    规则：

    * 手写配置（``DEFAULT_BACKENDS`` + rotation.json 的 accounts）优先，
      永远不被自动分配覆盖；
    * 映射文件里的历史条目先占位（即使用到的账号当前停用），保证 backend
      名/端口稳定、不回收；
    * 启用但还没有映射的账号 → 分配 ``colab-<下一个字母>`` + 第一个空闲端口，
      默认预算模板（24h/168h/8 次），并写进映射文件；
    * 旧 ``colab`` 通用后端和 19002 永远保留，不参与自动分配。

    返回 (解析后的账号表, 更新后的映射文档, 是否有变化)。
    """
    resolved = {
        slug: AccountConfig(
            backend=ac.backend,
            port=ac.port,
            budget=ac.budget,
            # 手动显式给了 starts 的账号不能被自动映射“洗掉”这个标记。
            budget_starts_explicit=ac.budget_starts_explicit,
        )
        for slug, ac in accounts.items()
    }
    changed = _apply_primary_migration(
        resolved,
        mapping,
        now,
        create=True,
        reserved_ports=reserved_ports,
        port_probe=port_probe,
    )
    used_backends = {ac.backend for ac in resolved.values()}
    used_ports = {ac.port for ac in resolved.values()}
    used_backends.add(GENERIC_BACKEND)
    used_ports.add(GENERIC_PORT)
    for slug, entry in mapping["accounts"].items():
        if slug in resolved:
            continue
        used_backends.add(entry["backend"])
        used_ports.add(int(entry["port"]))
    for migration in mapping["migrations"].values():
        used_ports.add(int(migration["to_port"]))

    for slug in sorted({str(s) for s in enabled_slugs if s}):
        if slug in resolved:
            continue
        entry = mapping["accounts"].get(slug)
        reusable = (
            entry is not None
            and entry["backend"] not in used_backends
            and int(entry["port"]) not in used_ports
            # 历史条目也要过一遍“端口现在还能不能用”：映射是上次分配时写下的，
            # 之后宿主上可能已经有别人占了它（ROOTFIX-PORTFIX 的 19010）。
            # 不能复用就重新分配——这就是分配期的避让。
            and not _port_unusable(
                int(entry["port"]),
                reserved_ports=reserved_ports,
                port_probe=port_probe,
            )
        )
        if reusable:
            backend, port = entry["backend"], int(entry["port"])
        else:
            backend, port = allocate_slot(
                used_backends,
                used_ports,
                reserved_ports=reserved_ports,
                port_probe=port_probe,
            )
            changed = True
        used_backends.add(backend)
        used_ports.add(port)
        mapping["accounts"][slug] = {
            "backend": backend,
            "port": port,
            "source": "auto",
            "assigned_at": float(
                (entry or {}).get("assigned_at") or 0.0
            )
            or float(now),
        }
        resolved[slug] = AccountConfig(
            backend=backend, port=port, budget=DEFAULT_ACCOUNT_BUDGET
        )
        logger.info(
            "rotation auto-assign account=%s backend=%s port=%s", slug, backend, port
        )
    return resolved, mapping, changed


def _account_field(acc: Any, name: str, default: Any = None) -> Any:
    if isinstance(acc, dict):
        return acc.get(name, default)
    return getattr(acc, name, default)


def _derive_rescue_outcome(summary: dict[str, Any]) -> str:
    """抢救 summary → outcome：全部 ok → ``ok``；任一失败/跳过且任一成功 →
    ``partial``；全部失败 → ``failed``。

    ``pi_sessions_ok`` 缺键时（旧版 summary）只按工作区算，不把未知当失败。
    """
    pi_ok = summary.get("pi_sessions_ok") is True
    pi_bad = summary.get("pi_sessions_ok") is False
    ws_ok = bool(summary.get("ok"))
    ws_bad = bool(summary.get("failed")) or bool(summary.get("skipped"))
    any_ok = pi_ok or ws_ok
    any_bad = pi_bad or ws_bad
    if any_ok and not any_bad:
        return "ok"
    if any_ok and any_bad:
        return "partial"
    return "failed"


class RotationController:
    """每 tick 调 rotation.plan() 并执行 Action 的控制器。"""

    def __init__(
        self,
        lease_manager: Any,
        *,
        config_path: str | Path | None = None,
        state_path: str | Path | None = None,
        proxy_control_path: str | Path | None = None,
        proxy_status_path: str | Path | None = None,
        account_map_path: str | Path | None = None,
        executor_events_path: str | Path | None = None,
        accounts_provider: Callable[[], Iterable[Any]] | None = None,
        session_count_provider: Callable[[str, str], int | None] | None = None,
        backend_load_provider: Callable[[], dict[str, dict[str, Any]]] | None = None,
        reachability_provider: Callable[[str, int], bool | None] | None = None,
        relay_policy_dir: str | Path | None = None,
        relay_policy_src_dir: str | Path | None = None,
        relay_status_path: str | Path | None = None,
        port_probe: Callable[[int], bool] | None = None,
        port_reconcile_interval_s: float = PORT_RECONCILE_INTERVAL_S,
        pre_stop_rescue: Callable[[str, str, str], dict[str, Any] | None] | None = None,
        now: Callable[[], float] | None = None,
        tick_interval_s: float = DEFAULT_TICK_INTERVAL_S,
        health_timeout_s: float = HEALTH_TIMEOUT_S,
    ) -> None:
        self.lease_manager = lease_manager
        self.config_path = Path(config_path).expanduser() if config_path else default_config_path()
        self.state_path = Path(state_path).expanduser() if state_path else default_state_path()
        self.proxy_control_path = (
            Path(proxy_control_path).expanduser()
            if proxy_control_path
            else default_proxy_control_path()
        )
        self.proxy_status_path = (
            Path(proxy_status_path).expanduser()
            if proxy_status_path
            else default_proxy_status_path()
        )
        #: 账号 → backend/端口的自动映射（状态侧文件；绝不重写 rotation.json）。
        self.account_map_path = (
            Path(account_map_path).expanduser()
            if account_map_path
            else self.state_path.parent / "account-backends.json"
        )
        self._executor_events_path = (
            Path(executor_events_path).expanduser() if executor_events_path else None
        )
        self._accounts_provider = accounts_provider
        self._session_count_provider = session_count_provider
        #: pool 负载快照的注入点（测试用）；None 时读各后端 /v1/health，
        #: 读不到再退回代理状态文件的连接数。
        self._backend_load_provider = backend_load_provider
        #: 可达性探活注入点（测试用）：(host, port) -> 是否可达（None=未知）。
        #: 不注入时只用负载/健康快照的 ``unreachable`` 标记；生产入口
        #: （admin_app）注入 ``make_reachability_provider()``，pool 关闭时也能
        #: 按真实探活结果计 serviceable。
        self._reachability_provider = reachability_provider
        #: relay 后端策略目录：迁移/验证时把目标端口写进去，否则对端永不监听。
        self._relay_policy_dir = (
            Path(relay_policy_dir).expanduser() if relay_policy_dir else None
        )
        self._relay_policy_src_dir = (
            Path(relay_policy_src_dir).expanduser() if relay_policy_src_dir else None
        )
        #: relay 状态文件（后端端口是否真的在监听）；端口对账用它区分“被外部
        #: 占用”与“relay 自己在监听”。
        self.relay_status_path = (
            Path(relay_status_path).expanduser()
            if relay_status_path
            else default_relay_status_path()
        )
        #: 端口试绑探测（测试注入点）：(port) -> 宿主上是否可绑。默认真实试绑。
        self._port_probe = port_probe or probe_port_bindable
        #: 端口对账节奏：首 tick / 映射文件变化立即跑，其余按这个间隔复查。
        self._port_reconcile_interval_s = max(
            0.0, float(port_reconcile_interval_s)
        )
        self._port_reconcile_at = 0.0
        #: 上次对账时映射文件里的 (slug, backend, port) 快照。只比较**端口分配
        #: 本身**，不看 mtime：primary 迁移 done 之后每个 tick 都会重写映射文件
        #: （重新套用 to_port），看 mtime 会变成每 tick 都跑一遍对账。
        self._port_reconcile_signature: tuple[tuple[str, str, int], ...] | None = None
        #: 上次对账时的预留端口集。rotation.json 改了 ``reserved_ports`` 也要
        #: 立即复核：刚被预留的端口上可能正躺着一个自动映射，等固定间隔（300s）
        #: 才改派等于让 relay 白绑几分钟。
        self._port_reconcile_reserved: tuple[int, ...] | None = None
        #: 最近一次对账结果（随状态文件回显，便于排障）。
        self._port_reconcile: dict[str, Any] = {}
        self._health_timeout_s = max(0.1, float(health_timeout_s))
        #: Stop 旧租约前的 best-effort 抢救（拉回工作区）。任何失败都不能阻塞
        #: Stop，调用处已包 try/except；None 表示不抢救。
        self._pre_stop_rescue = pre_stop_rescue
        self.now = now or time.time
        self.tick_interval_s = max(1.0, float(tick_interval_s))
        self.config, self.account_configs, self._config_warnings = load_rotation_config(
            self.config_path, mapping_path=self.account_map_path
        )
        #: 自动映射文档：{version, updated, accounts{slug:{backend,port,...}},
        #: migrations{slug:{from_port,to_port,state,...}}}。
        self._account_map = load_account_mapping(self.account_map_path)
        # 持久化状态：用量账本、已结算租约、proxy generation、最近告警。
        self._ledgers: dict[str, rot.UsageLedger] = {}
        self._settled: set[str] = set()
        self._alerts: list[dict[str, Any]] = []
        #: 写盘失败时暂存文档，下一 tick 开头后台补写（失败不阻塞决策）。
        self._pending_disk_writes: dict[str, dict[str, Any]] = {}
        self._disk_alert_level: dict[str, str] = {}
        self._proxy_generation = 0
        self._proxy_target = ""
        #: 代理 control v2：targets = 轮转 target + pool 后端；mode 记录
        #: single/pool。旧代理只读 target/generation，v2 字段向后兼容。
        self._proxy_targets: list[str] = []
        self._proxy_weights: dict[str, float] = {}
        #: 最近一次权重计算的输入（load/free_sessions）随状态文件回显，便于排障。
        self._proxy_weight_inputs: dict[str, dict[str, Any]] = {}
        self._proxy_mode = "single"
        self._state: dict[str, Any] | None = None
        #: 最近一轮的容量口径（账号数 N / min_serving / 上限 / 可服务条数）。
        self._capacity: dict[str, Any] = {}
        #: 动态 starts 预算的最近一次推导（N / 寿命 / floor / 每账号额度）。
        #: 只在 N、floor 变化或寿命估计漂移 >±20% 时重算，其它 tick 直接复用；
        #: 重算只改“后续分配用的额度”，不动任何已在进行的 bring-up。
        self._budget_alloc: rot.BudgetAllocation | None = None
        #: 每账号**生效**的 starts 额度（含手动优先），随状态文件回显。
        self._budget_effective: dict[str, int] = {}
        #: 最近一次寿命估计的原始样本（毫秒级缓存，避免每 tick 重读大文件）。
        self._lifetime_cache: dict[str, Any] | None = None
        self._last_plan: dict[str, Any] | None = None
        self._action_history: list[dict[str, Any]] = []
        #: 已抢救过的租约 id（兜底与前 Stop 共用；持久化到状态文件）。
        self._rescued_leases: set[str] = set()
        #: 每租约最近一次抢救的 outcome（与 rescued_leases 并列，随状态文件持久化）。
        self._rescue_outcomes: dict[str, dict[str, Any]] = {}
        #: bring-up 失败退避：slug → {failures, until, last_lease}（持久化）。
        self._backoff: dict[str, dict[str, Any]] = {}
        #: 已确认死亡（runtime 被回收）的短冷却：slug → {until, last_lease,
        #: lifetime_s}（持久化）。与 ``_backoff`` 独立，上限 DEATH_BACKOFF_S。
        self._death_backoff: dict[str, dict[str, Any]] = {}
        #: 连续短命死亡（存活 < SHORT_LIVED_S）的账号级指数退避档位：
        #: slug → {failures, until, last_lease, lifetime_s}（持久化）。
        #: 与 ``_death_backoff`` 分开存：后者只表达“现在到什么时候不可选”，
        #: 这里保留连续次数，供下一次短命死亡继续升级（120→600→1800→7200）。
        self._short_lived: dict[str, dict[str, Any]] = {}
        #: 已经计入退避的租约 id（同一条失败租约只计一次；持久化）。
        self._backoff_counted: set[str] = set()
        #: 预算预警的“已发过”状态：key(slug:metric) → 是否在告警中（持久化，
        #: 只在跨阈值时发一次，回落到阈值以下才清零，避免每 tick 刷屏）。
        self._budget_alert_keys: dict[str, bool] = {}
        #: 同因告警的限频游标：kind[:discriminator] → {at, message}（持久化）。
        #: 窗口内的同 kind 告警不再追写；根因消失时才清空。
        self._alert_repeat: dict[str, dict[str, Any]] = {}
        #: 被限频抑制的计数：key → {count, first, last}。只累计，不逐条打日志；
        #: 窗口结束/清空时输出一条带 count 的汇总。
        self._alert_suppressed: dict[str, dict[str, Any]] = {}
        #: 已消费的执行端死亡事件文件游标（offset + inode，持久化）。
        self._events_offset = 0
        self._events_inode: int | None = None
        #: 首次消费前是否已经有可用游标（状态文件里 persisted 过）。
        #: 没有就“从启动时的文件尾续读”：重启后不能把历史 dead 行当新死亡重放。
        self._events_cursor_known = False
        #: 状态文件不可用时的启动基线（构造时的文件大小；None 表示文件还不存在）。
        self._events_bootstrap_size: int | None = None
        #: 事件文件缺失只告警一次（安静失败正是 L2 的原始 bug）。
        self._events_missing_logged = False
        #: pool 连续计数（进程内状态；重启后重新累计，宁可晚扩容也不误判）。
        self._pool_hot_ticks: dict[str, int] = {}
        self._pool_reject_ticks: dict[str, int] = {}
        #: 内存门拒 admit 的连续 tick（与 load/reject 独立累计）。
        self._pool_mem_reject_ticks: dict[str, int] = {}
        self._pool_low_since: dict[str, float] = {}
        self._load_state()
        # 启动基线：没有持久化游标时只消费“启动之后新增”的事件行（从文件尾续读）。
        if not self._events_cursor_known:
            self._events_bootstrap_size = self._events_file_size()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # —— 配置与持久化状态 ——

    def _load_state(self) -> None:
        doc = _read_json(self.state_path) or {}
        # 注意：状态文件里 "usage" 是快照摘要（小时数），账本本身在
        # "usage_detail"（buckets/starts）；读错会把账本清零。
        usage = doc.get("usage_detail") or {}
        if isinstance(usage, dict):
            for slug, raw in usage.items():
                if isinstance(slug, str) and isinstance(raw, dict):
                    self._ledgers[slug] = rot.UsageLedger.from_dict(raw)
        settled = doc.get("settled_leases") or []
        if isinstance(settled, list):
            self._settled = {str(x) for x in settled if isinstance(x, str)}
        generation = doc.get("proxy_generation")
        if isinstance(generation, int) and generation > 0:
            self._proxy_generation = generation
        # 控制文件本身也可能比状态文件新（状态文件丢了时），取较大者，
        # 避免 generation 倒退导致代理忽略新写入。
        control = _read_json(self.proxy_control_path) or {}
        control_generation = control.get("generation")
        if isinstance(control_generation, int) and control_generation > self._proxy_generation:
            self._proxy_generation = control_generation
        if isinstance(control.get("target"), str):
            self._proxy_target = control["target"]
        self._load_proxy_targets(control)
        if not self._proxy_targets:
            # 状态文件里有、控制文件丢了/还是 v1 时，用状态文件补齐 targets。
            state_proxy = doc.get("proxy") if isinstance(doc.get("proxy"), dict) else {}
            self._load_proxy_targets(state_proxy or {})
        alerts = doc.get("alerts") or []
        if isinstance(alerts, list):
            self._alerts = [a for a in alerts if isinstance(a, dict)][-MAX_ALERTS:]
        history = doc.get("action_history") or []
        if isinstance(history, list):
            self._action_history = [h for h in history if isinstance(h, dict)][-MAX_ACTION_HISTORY:]
        rescued = doc.get("rescued_leases") or []
        if isinstance(rescued, list):
            self._rescued_leases = {str(x) for x in rescued if isinstance(x, str)}
        outcomes = doc.get("rescue_outcomes") or {}
        if isinstance(outcomes, dict):
            kept = {str(k): v for k, v in outcomes.items() if isinstance(v, dict)}
            ordered = sorted(kept.items(), key=lambda kv: float(kv[1].get("at") or 0))
            self._rescue_outcomes = dict(ordered[-MAX_RESCUE_OUTCOMES:])
        backoff = doc.get("bringup_backoff") or {}
        if isinstance(backoff, dict):
            for slug, entry in backoff.items():
                if isinstance(slug, str) and isinstance(entry, dict):
                    self._backoff[slug] = {
                        "failures": int(entry.get("failures") or 0),
                        "until": float(entry.get("until") or 0.0),
                        "last_lease": str(entry.get("last_lease") or ""),
                    }
        counted = doc.get("backoff_counted") or []
        if isinstance(counted, list):
            self._backoff_counted = {str(x) for x in counted if isinstance(x, str)}
        death_backoff = doc.get("death_backoff") or {}
        if isinstance(death_backoff, dict):
            for slug, entry in death_backoff.items():
                if isinstance(slug, str) and isinstance(entry, dict):
                    self._death_backoff[slug] = {
                        "until": float(entry.get("until") or 0.0),
                        "last_lease": str(entry.get("last_lease") or ""),
                        "lifetime_s": float(entry.get("lifetime_s") or 0.0),
                    }
        short_lived = doc.get("short_lived_backoff") or {}
        if isinstance(short_lived, dict):
            for slug, entry in short_lived.items():
                if isinstance(slug, str) and isinstance(entry, dict):
                    self._short_lived[slug] = {
                        "failures": int(entry.get("failures") or 0),
                        "until": float(entry.get("until") or 0.0),
                        "last_lease": str(entry.get("last_lease") or ""),
                        "lifetime_s": float(entry.get("lifetime_s") or 0.0),
                    }
        budget_keys = doc.get("budget_alert_keys") or {}
        if isinstance(budget_keys, dict):
            self._budget_alert_keys = {
                str(k): bool(v) for k, v in budget_keys.items() if isinstance(k, str)
            }
        repeat = doc.get("alert_repeat") or {}
        if isinstance(repeat, dict):
            self._alert_repeat = {
                str(k): dict(v)
                for k, v in repeat.items()
                if isinstance(k, str) and isinstance(v, dict)
            }
        suppressed = doc.get("alert_suppressed") or {}
        if isinstance(suppressed, dict):
            self._alert_suppressed = {
                str(k): {
                    "count": int((v or {}).get("count") or 0),
                    "first": float((v or {}).get("first") or 0.0),
                    "last": float((v or {}).get("last") or 0.0),
                }
                for k, v in suppressed.items()
                if isinstance(k, str) and isinstance(v, dict)
            }
        events = doc.get("executor_events") or {}
        if isinstance(events, dict):
            offset = events.get("offset")
            if isinstance(offset, int) and not isinstance(offset, bool) and offset >= 0:
                self._events_offset = offset
            inode = events.get("inode")
            if isinstance(inode, int) and not isinstance(inode, bool):
                self._events_inode = inode
            if self._events_inode is not None or self._events_offset > 0:
                self._events_cursor_known = True

    def _load_proxy_targets(self, doc: dict[str, Any]) -> None:
        """从 control/state 的 proxy 段恢复 targets/weights/mode（v1 兼容）。"""
        mode = doc.get("mode")
        if isinstance(mode, str) and mode in ("single", "balance"):
            self._proxy_mode = mode
        raw_targets = doc.get("targets")
        targets: list[str] = []
        if isinstance(raw_targets, list):
            for item in raw_targets:
                if isinstance(item, str) and item and item not in targets:
                    targets.append(item)
        target = doc.get("target")
        if isinstance(target, str) and target and target not in targets:
            targets.insert(0, target)
        elif self._proxy_target and self._proxy_target not in targets:
            targets.insert(0, self._proxy_target)
        if targets:
            self._proxy_targets = targets
            if not self._proxy_target:
                self._proxy_target = targets[0]
        raw_weights = doc.get("weights")
        if isinstance(raw_weights, dict):
            weights: dict[str, float] = {}
            for name, value in raw_weights.items():
                if (
                    isinstance(name, str)
                    and isinstance(value, (int, float))
                    and not isinstance(value, bool)
                    and math.isfinite(value)
                    and value > 0
                ):
                    weights[name] = float(value)
            self._proxy_weights = weights

    def _reload_config(self) -> None:
        try:
            cfg, accounts, warnings = load_rotation_config(
                self.config_path, mapping_path=self.account_map_path
            )
        except (OSError, ValueError) as exc:
            self._record_alert("config_reload_failed", f"重读 rotation.json 失败：{exc}")
            return
        self.config, self.account_configs = cfg, accounts
        # 配置警告只进状态文件（config_warnings），不每 tick 重复发告警。
        self._config_warnings = warnings

    # —— 动态账号映射 / 退避 / 预算预警 / 死亡事件 ——

    def _reload_account_map_if_changed(self) -> None:
        """状态侧映射文件被外部改写时重载（运维手工改 / 上个进程写的）。

        控制器启动时只读一次映射；没有这条路径，“映射重载后再对账”就永远
        不会发生——外部把端口改回被占用的值也没人复核。只比较 ``accounts``
        （端口分配本身）：``updated`` / 迁移的 ``checked_at`` 这类字段每 tick
        都在变，比它们只会变成每 tick 重读。
        """
        if str(self.account_map_path) in self._pending_disk_writes:
            return
        doc = load_account_mapping(self.account_map_path)
        accounts = doc.get("accounts") or {}
        if accounts == (self._account_map.get("accounts") or {}):
            return
        self._account_map["accounts"] = accounts
        self._account_map["migrations"] = doc.get("migrations") or {}
        self._account_map["updated"] = float(doc.get("updated") or 0.0)
        logger.info(
            "rotation account map reloaded accounts=%s", sorted(accounts)
        )

    def _resolve_accounts(self, now: float, raw_accounts: list[Any]) -> list[str]:
        """给每个启用账号补齐 backend/端口；返回仍未映射的 slug 列表。

        手写映射优先；新增账号自动拿 ``colab-<字母>`` + 空闲端口，并落盘到
        状态侧映射文件（rotation.json 只读，永不改写）。
        """
        self._reload_account_map_if_changed()
        enabled = []
        for acc in raw_accounts:
            slug = str(_account_field(acc, "slug", "") or "")
            if slug:
                enabled.append(slug)
        resolved, mapping, changed = resolve_account_configs(
            enabled,
            self.account_configs,
            self._account_map,
            now,
            reserved_ports=self.config.reserved_ports,
            port_probe=self._port_probe,
        )
        self.account_configs = resolved
        self._account_map = mapping
        if changed:
            mapping["updated"] = now
            self._write_json_deferred(self.account_map_path, mapping, "account map")
        return [slug for slug in enabled if slug not in resolved]

    # —— 端口占用对账（ROOTFIX-PORTFIX 根治）——

    def _manual_mapping_slugs(self) -> set[str]:
        """手写映射的账号：内置表 + rotation.json 的 accounts 段。

        这些账号的端口是用户意图，对账时只告警、绝不自动改派。注意这里只读
        rotation.json——那是用户手写文件，控制器永不改写。
        """
        slugs = set(DEFAULT_BACKENDS)
        doc = _read_json(self.config_path)
        accounts = doc.get("accounts") if isinstance(doc, dict) else None
        if isinstance(accounts, dict):
            slugs.update(slug for slug in accounts if isinstance(slug, str) and slug)
        return slugs

    def _mapping_signature(self) -> tuple[tuple[str, str, int], ...]:
        """映射文件里“谁用哪个 backend/端口”的快照（忽略 updated 之类的噪声）。"""
        accounts = self._account_map.get("accounts") or {}
        out: list[tuple[str, str, int]] = []
        for slug, entry in accounts.items():
            if not isinstance(entry, dict):
                continue
            try:
                port = int(entry.get("port"))
            except (TypeError, ValueError):
                continue
            out.append((str(slug), str(entry.get("backend") or ""), port))
        return tuple(sorted(out))

    def _reserved_ports_snapshot(self) -> tuple[int, ...]:
        return tuple(sorted({int(p) for p in self.config.reserved_ports}))

    def _port_reconcile_due(self, now: float) -> bool:
        """是否该跑端口对账：首次/端口分配变化/预留集变化立即跑，否则按间隔。"""
        if self._port_reconcile_at <= 0.0:
            return True
        if self._port_reconcile_signature != self._mapping_signature():
            return True
        if self._port_reconcile_reserved != self._reserved_ports_snapshot():
            return True
        return (float(now) - self._port_reconcile_at) >= self._port_reconcile_interval_s

    def _reconcile_port_assignments(self, now: float, *, force: bool = False) -> None:
        """启动/重读映射时复核已持久化端口：被外部占用则改派（自动映射）。

        ROOTFIX-PORTFIX 根因：自动映射曾把 colab-h 分到 19010，而 19010 早已
        被宿主 nginx stream 的 Xray 入站占用。relay 绑不上 → 每 30s 重试失败
        → executor REGISTER 被拒 → 该后端永久不可用（前端恒 503），而映射
        文件里一切“正常”。所以分配之后必须再对账一次：

        * 自动映射：试绑失败且 relay-status 表明该 backend 未监听 → 改派到下一个
          能绑的端口，**先持久化**（relay 策略随即同步，relay 热加载以持久化
          映射为准），并写日志/告警；
        * 手动映射：只告警不改派（用户意图优先，由运维改 rotation.json）；
        * relay-status 不可确认时不改派（只告警 ``unverified``）——误判的代价
          比“暂时不改派”高得多。

        任何异常只记日志，绝不影响 tick 主流程。
        """
        if not force and not self._port_reconcile_due(now):
            return
        try:
            relay_states = read_relay_backend_states(self.relay_status_path, now=now)
            manual = self._manual_mapping_slugs()
            changes, warnings = reconcile_mapping_ports(
                self.account_configs,
                self._account_map,
                reserved_ports=self.config.reserved_ports,
                manual_slugs=manual,
                port_probe=self._port_probe,
                relay_states=relay_states,
                now=now,
            )
        except Exception as exc:  # noqa: BLE001 — 对账失败不能拖垮 tick
            logger.warning("rotation port reconcile failed: %s", exc)
            self._record_alert("port_reconcile_failed", f"端口对账失败：{exc}")
            return
        if changes:
            self._account_map["updated"] = now
            self._write_json_deferred(self.account_map_path, self._account_map, "account map")
            for change in changes:
                slug = change["account"]
                backend = change["backend"]
                old_port = change["from_port"]
                new_port = change["to_port"]
                reason = change["reason"]
                logger.warning(
                    "rotation port reassigned account=%s backend=%s from=%s to=%s reason=%s",
                    slug,
                    backend,
                    old_port,
                    new_port,
                    reason,
                )
                # 立即下发策略，别等 keepalive 下一轮（relay 热加载 ~2s）。
                self._ensure_relay_policy(backend, new_port)
                self._record_alert(
                    "port_reassigned",
                    f"账号 {slug}（{backend}）端口 {old_port} 不可用（{reason}），"
                    f"已自动改派到 {new_port}",
                    account=slug,
                    backend=backend,
                    from_port=old_port,
                    to_port=new_port,
                    reason=reason,
                )
        for warning in warnings:
            logger.warning(
                "rotation port conflict account=%s backend=%s port=%s reason=%s manual=%s",
                warning.get("account"),
                warning.get("backend"),
                warning.get("port"),
                warning.get("reason"),
                warning.get("kind") == "port_conflict_manual",
            )
            self._record_alert(
                str(warning.get("kind") or "port_conflict"),
                str(warning.get("message") or ""),
                account=warning.get("account"),
                backend=warning.get("backend"),
                port=warning.get("port"),
                reason=warning.get("reason"),
            )
        self._port_reconcile_at = float(now)
        self._port_reconcile_signature = self._mapping_signature()
        self._port_reconcile_reserved = self._reserved_ports_snapshot()
        self._port_reconcile = {
            "at": float(now),
            "relay_status": "known" if relay_states is not None else "unknown",
            "reassigned": list(changes),
            "warnings": list(warnings),
        }

    def _ensure_relay_policy(self, backend: str, port: int) -> bool:
        """把目标端口写进 relay 后端策略（监听的前提条件）。

        bridge relay 的 ``listen.backend`` 完全由 ``-policy-dir`` 里的
        ``<backend>.json`` 决定；colab-lab 只改自己的映射而不同步策略，目标端口
        永远不会监听（L5R2：迁移记 done，19006 ECONNREFUSED 17 分钟以上）。
        返回是否已就位（目录不可写/不存在时为 False，调用方会保持 verifying）。
        """
        policy_dir = self._relay_policy_dir
        if policy_dir is None:
            # 没有显式配置策略目录（离线测试/未部署 relay）：不碰文件系统，
            # 验证结果只由探活决定。
            logger.debug("rotation relay policy dir not configured, skip backend=%s", backend)
            return False
        if not policy_dir.is_dir():
            logger.warning(
                "rotation relay policy dir missing dir=%s (端口 %s 无法下发)", policy_dir, port
            )
            return False
        src_dir = self._relay_policy_src_dir
        try:
            ok = relay_policy.write_backend_policy(
                policy_dir,
                backend,
                int(port),
                src_dir=src_dir if src_dir is not None else relay_policy.DEFAULT_SRC_DIR,
            )
        except OSError as exc:
            logger.warning(
                "rotation relay policy write failed backend=%s port=%s err=%s",
                backend,
                port,
                exc,
            )
            return False
        if ok:
            logger.info(
                "rotation relay policy ready backend=%s port=%s dir=%s",
                backend,
                port,
                policy_dir,
            )
        return ok

    def _activate_pending_migrations(self, now: float, rows: list[dict[str, Any]]) -> None:
        """primary 的端口迁移：无 holding 租约 → 下发策略 → 探活通过才算 done。

        旧实现在“primary 当前没有 holding 租约”时直接记 ``state=done`` +
        ``activated_at``，既没把目标端口写进 relay 策略（对端永远不监听），也
        没做任何监听校验。于是 19006 从未监听却已“完成”，租约仍按 ACTIVE 被计数，
        ``serviceable`` 把不可达算成可服务 → ``min_serving`` 永远满足、不再补位。

        现在的状态机：``pending`` → (下发策略 + 探活) → ``verifying``（探活失败，
        每 ``MIGRATION_RETRY_S`` 重试一次，告警限频）→ ``done``（探活通过，切端口）。
        任何一步都不再静默记 done。
        """
        migration = self._account_map["migrations"].get(PRIMARY_SLUG)
        if not isinstance(migration, dict) or migration.get("state") == "done":
            return
        backend = str(migration.get("backend") or "")
        try:
            to_port = int(migration["to_port"])
            from_port = int(migration.get("from_port") or 0)
        except (KeyError, TypeError, ValueError):
            return
        if not backend:
            return
        # 验证失败后按重试间隔再试，不每个 tick 都拨一次。
        if migration.get("state") == "verifying":
            checked = float(migration.get("checked_at") or 0.0)
            if now - checked < MIGRATION_RETRY_S:
                return
        for rec in rows:
            if str(rec.get("account") or "") != PRIMARY_SLUG:
                continue
            if str(rec.get("status") or "") in rot.HOLDING_STATUSES:
                return

        policy_ok = self._ensure_relay_policy(backend, to_port)
        reachable = self._probe_reachable(PROXY_HOST, to_port)
        migration["checked_at"] = float(now)
        migration["attempts"] = int(migration.get("attempts") or 0) + 1
        entry = self.account_configs.get(PRIMARY_SLUG)

        if reachable is not True:
            migration["state"] = "verifying"
            self._account_map["updated"] = now
            self._write_json_deferred(self.account_map_path, self._account_map, "account map")
            logger.warning(
                "rotation primary port migration unverified backend=%s port=%s attempts=%s",
                backend,
                to_port,
                migration["attempts"],
            )
            self._record_alert(
                "primary_port_migration_unverified",
                f"primary 目标端口 {to_port} 探活失败（第 {migration['attempts']} 次），"
                f"迁移未记 done（策略{'已' if policy_ok else '未'}下发）",
                port=to_port,
                attempts=migration["attempts"],
                policy_written=policy_ok,
            )
            return

        migration["state"] = "done"
        migration["activated_at"] = float(now)
        if entry is not None and entry.port in (from_port, to_port):
            self.account_configs[PRIMARY_SLUG] = AccountConfig(
                backend=backend,
                port=to_port,
                budget=entry.budget,
            )
        self._account_map["updated"] = now
        self._write_json_deferred(self.account_map_path, self._account_map, "account map")
        logger.info(
            "rotation primary port migration done backend=%s from=%s to=%s attempts=%s",
            backend,
            from_port,
            to_port,
            migration["attempts"],
        )
        self._record_alert(
            "primary_port_migrated",
            f"primary 迁移到独立端口 {to_port}（原 {from_port}），探活通过",
            port=to_port,
            attempts=migration["attempts"],
        )

    def executor_events_path(self) -> Path:
        """死亡事件文件路径：构造参数 > rotation.json > 环境变量/默认路径。"""
        if self._executor_events_path is not None:
            return self._executor_events_path
        doc = _read_json(self.config_path) or {}
        raw = doc.get("executor_events_path")
        if isinstance(raw, str) and raw.strip():
            return Path(raw).expanduser()
        return default_executor_events_path()

    @staticmethod
    def _death_event_is_abnormal(reason: str) -> bool:
        """计划内断开（StopLease/轮转/优雅退出）不算异常死亡。

        关键字必须**整词**匹配（左侧不能是字母/数字）：relay 的 1006 事件
        reason 是 ``abnormal: 1006 abnormal closure (unexpected EOF)``，用子串
        匹配 ``normal`` 会把**所有**异常断开（也就是最需要短路的那些）当成
        计划内事件丢掉，只剩 4 × 60s 探活。右侧不做限制，``planned_stop_by_rotation``
        这类 snake_case reason 仍然能命中 ``planned``/``stop``/``rotation``。
        """
        text = (reason or "").strip().lower()
        for marker in EXECUTOR_EVENTS_PLANNED_MARKERS:
            if re.search(rf"(?<![a-z0-9]){re.escape(marker)}", text):
                return False
        return True

    def _events_file_size(self) -> int | None:
        """事件文件当前大小；不存在返回 None（文件缺失不等于出错）。"""
        try:
            return self.executor_events_path().stat().st_size
        except OSError:
            return None

    def _holding_lease(self, backend: str) -> dict[str, Any] | None:
        """该 backend 当前的 holding 租约（事件只对它生效）。"""
        finder = getattr(self.lease_manager, "find_by_name", None)
        if not callable(finder):
            return None
        try:
            rec = finder(backend)
        except Exception:  # noqa: BLE001 — 查询失败不能拖垮事件消费
            return None
        return rec if isinstance(rec, dict) else None

    def _note_events_file_missing(self, path: Path) -> None:
        """事件文件不存在只告警一次：**安静失败正是 L2 的原始 bug**。

        路径没接通时控制器会一直读到 0 行、只剩 4 × 60s 探活，日志里却
        什么都看不出来。这里至少把“接线断了 + 实际找的路径”写进日志。
        """
        if self._events_missing_logged:
            return
        self._events_missing_logged = True
        logger.warning(
            "executor events file missing path=%s（死亡事件短路失效，回落到探活确认；"
            "relay 写在 ~/.local/state/bridge/，容器需要只读挂载）",
            path,
        )

    def _consume_executor_events(self, now: float) -> int:
        """消费 relay 的死亡事件，把对应租约的探活失败数抬到“再失败就 lost”。

        relay 的死亡事件（``{"name","dead_at","dead_at_unix","reason","uptime_s"}``，
        ``dead_at`` 是 ISO-8601 字符串）比控制器探活快得多：探活默认 60s 一次、
        4 次失败才判死（约 4 分钟）。这里把该 backend 的 ``probe_failures``
        直接设成 ``probe_fail_limit - 1`` 并让下一次探活立刻执行，从而把
        “停服 4 分钟”压成“1 个探活周期”（消费完还会唤醒监控线程）。

        防止把历史行当新死亡重放，三重保险：

        1. **启动基线**：状态文件里没有游标时，从启动那一刻的文件尾续读，
           启动之前写进去的历史行一律不看；
        2. **时间窗口**：``dead_at`` 必须在最近 ``EXECUTOR_EVENTS_MAX_AGE_S``
           内（``dead_at`` 支持 epoch 数字、``dead_at_unix`` 和 ISO-8601）；
        3. **当前租约**：事件早于该 backend 当前租约的 ``created`` 时忽略
           （上一代租约的事件不能误杀刚建好的新租约）。

        offset/inode 随状态文件持久化，文件被轮转（inode 变化）或截断（变短）
        时从头读；文件不存在、半行、坏行都只是本轮跳过，不丢游标、不抛错。
        """
        path = self.executor_events_path()
        try:
            stat = path.stat()
        except OSError:
            self._note_events_file_missing(path)
            return 0
        self._events_missing_logged = False
        inode = getattr(stat, "st_ino", None)
        if not self._events_cursor_known:
            # 首次消费（状态文件丢了/第一次跑）：只读启动之后新增的行。
            self._events_cursor_known = True
            self._events_offset = min(stat.st_size, self._events_bootstrap_size or 0)
            self._events_inode = inode if isinstance(inode, int) else None
        offset = self._events_offset
        if (
            offset > stat.st_size
            or (self._events_inode is not None and inode != self._events_inode)
        ):
            offset = 0
        self._events_inode = inode if isinstance(inode, int) else None
        consumed = 0
        try:
            with path.open("rb") as fh:
                fh.seek(offset)
                data = fh.read()
        except OSError:
            return 0
        if not data:
            self._events_offset = offset
            return 0
        end = data.rfind(b"\n") + 1
        if end <= 0:
            # 还没写完整行：不改游标，等下一次。
            return 0
        note = getattr(self.lease_manager, "note_abnormal_disconnect", None)
        for raw_line in data[:end].splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                event = json.loads(line.decode("utf-8", "replace"))
            except (ValueError, UnicodeDecodeError):
                continue
            if not isinstance(event, dict):
                continue
            name = str(event.get("name") or "")
            reason = str(event.get("reason") or "")
            if not name:
                continue
            if not self._death_event_is_abnormal(reason):
                continue
            event_ts = _event_time(event)
            if event_ts is not None:
                age = float(now) - event_ts
                if age > EXECUTOR_EVENTS_MAX_AGE_S or age < -60.0:
                    continue
            if not callable(note):
                break
            lease = self._holding_lease(name)
            if event_ts is not None and lease is not None:
                created = lease.get("created")
                if isinstance(created, (int, float)) and not isinstance(created, bool):
                    if float(created) > event_ts + EXECUTOR_EVENTS_LEASE_SLACK_S:
                        logger.info(
                            "skip death event for newer lease name=%s dead_at=%s created=%s",
                            name,
                            event_ts,
                            created,
                        )
                        continue
            try:
                updated = note(
                    name,
                    reason=reason,
                    dead_at=event_ts,
                    uptime_s=event.get("uptime_s"),
                )
            except Exception as exc:  # noqa: BLE001 — 事件消费不能拖垮 tick
                logger.warning("executor event apply failed name=%s error=%s", name, exc)
                continue
            if updated:
                consumed += 1
                logger.warning(
                    "executor death event name=%s reason=%s probe_failures=%s->lost-next",
                    name,
                    reason,
                    updated.get("probe_failures"),
                )
        self._events_offset = offset + end
        self._events_cursor_known = True
        if consumed:
            # 探活间隔 60s、监控线程 30s 醒一次：不唤醒的话事件也要等半分钟。
            wake = getattr(self.lease_manager, "request_probe", None)
            if callable(wake):
                try:
                    wake()
                except Exception:  # noqa: BLE001 — 唤醒失败不影响已抬高的计数
                    pass
        return consumed

    def _update_bringup_backoff(self, now: float, leases: list[rot.LeaseView]) -> None:
        """两套互不干扰的退避：bring-up 失败 vs 已确认死亡。

        * **bring-up 失败**（从未 READY，``death_confirmed=False``）：建租约
          失败/同步失败/注册探活失败 → 指数退避 1m→2m→4m→8m→15m，同一租约
          只计一次；
        * **已确认死亡**（曾经 READY 后 LOST/FAILED）：runtime 被回收，账号
          本身没被惩罚 → 只给 ``DEATH_BACKOFF_S``（120s）短冷却（即使只活了
          300s，也是回收而非拉起失败），
          **不累加** bring-up 失败次数。L5R3 的 ``failures=8, delay=900s`` 就是
          两类失败混在一个计数器里造成的。

        成功 READY（status=ACTIVE）立刻清零 bring-up / 死亡两套退避；
        **短命计数例外**：只有该租约实际存活 ≥ ``SHORT_LIVED_S``（900s）才
        清零。ACTIVE 本身不构成存活证明——替换租约刚 READY 就被回收时，
        若在这里无条件清零，主循环会永远停在 ``failures=1``，连续 3 次
        短命也触发不了 ≥7200s 休整（COLAB-P0-1）。``pick_account`` 会分别
        检查 ``backoff_until`` / ``death_backoff_until``。
        """
        changed = False
        for lease in leases:
            slug = lease.account
            if not slug:
                continue
            if lease.status == rot.ACTIVE and lease.role in rot.SERVING_ROLES:
                # 成功 READY：bring-up 与死亡冷却清零。
                if self._backoff.pop(slug, None) is not None:
                    changed = True
                if self._death_backoff.pop(slug, None) is not None:
                    changed = True
                # P0-1：短命计数只在“活够 900s”时清零。年龄取 started
                # （真正 READY 的时刻），缺失时回退 created；年龄未知/非有限
                # 一律视为不满足存活门槛，宁可继续升级退避。
                alive_s: float | None = None
                if lease.started is not None:
                    alive_s = now - float(lease.started)
                elif lease.created:
                    alive_s = now - float(lease.created)
                if (
                    alive_s is not None
                    and math.isfinite(alive_s)
                    and alive_s >= rot.SHORT_LIVED_S
                    and self._short_lived.pop(slug, None) is not None
                ):
                    changed = True
                continue
            if lease.status not in (rot.FAILED, rot.LOST):
                continue
            if lease.id in self._backoff_counted:
                continue
            lifetime = None
            if lease.finished is not None:
                lifetime = float(lease.finished) - float(lease.created)
            if lease.death_confirmed:
                # 曾经 READY、随后确认丢失：runtime 回收，不是 bring-up 失败
                # （哪怕只活了 300s）。不累加 bring-up 失败次数。
                #
                # P0-1：存活 < SHORT_LIVED_S（900s）算“短命死亡”，按账号做
                # 指数退避 120→600→1800→7200s，连续 3 次休整 ≥7200s；
                # 活过 900s 的死亡仍只给 DEATH_BACKOFF_S（120s），并清零
                # 短命计数（证明该账号能跑久，不该继续升级惩罚）。
                self._backoff_counted.add(lease.id)
                finished = float(lease.finished) if lease.finished is not None else now
                if now - finished <= rot.DEATH_BACKOFF_S:
                    lifetime_s = float(lifetime or 0.0)
                    short = rot.is_short_lived(lifetime)
                    prev = self._short_lived.get(slug) or {}
                    if short:
                        failures = int(prev.get("failures") or 0) + 1
                        delay = rot.short_lived_backoff(failures)
                        self._short_lived[slug] = {
                            "failures": failures,
                            "until": float(now) + delay,
                            "last_lease": lease.id,
                            "lifetime_s": round(lifetime_s, 3),
                        }
                    else:
                        failures = 0
                        delay = rot.DEATH_BACKOFF_S
                        self._short_lived.pop(slug, None)
                    self._death_backoff[slug] = {
                        "until": float(now) + delay,
                        "last_lease": lease.id,
                        "lifetime_s": round(lifetime_s, 3),
                        "short_lived": short,
                        "short_lived_failures": failures,
                    }
                    if short:
                        logger.warning(
                            "rotation short-lived death account=%s lifetime_s=%.0f "
                            "failures=%s rest_s=%.0f lease=%s",
                            slug,
                            lifetime_s,
                            failures,
                            delay,
                            lease.id,
                        )
                        self._record_alert(
                            "short_lived_death",
                            f"账号 {slug} runtime 仅存活 {int(lifetime_s)}s（<"
                            f"{int(rot.SHORT_LIVED_S)}s），第 {failures} 次，休整 "
                            f"{int(delay)}s",
                            account=slug,
                            lease_id=lease.id,
                        )
                    else:
                        logger.info(
                            "rotation death backoff account=%s lifetime_s=%.0f delay_s=%.0f lease=%s",
                            slug,
                            lifetime_s,
                            delay,
                            lease.id,
                        )
                changed = True
                continue
            self._backoff_counted.add(lease.id)
            prev = self._backoff.get(slug) or {}
            failures = int(prev.get("failures") or 0) + 1
            delay = BACKOFF_SCHEDULE_S[min(failures, len(BACKOFF_SCHEDULE_S)) - 1]
            self._backoff[slug] = {
                "failures": failures,
                "until": float(now) + delay,
                "last_lease": lease.id,
            }
            changed = True
            logger.warning(
                "rotation bringup backoff account=%s failures=%s delay_s=%s lease=%s",
                slug,
                failures,
                delay,
                lease.id,
            )
            self._record_alert(
                "bringup_failed",
                f"账号 {slug} 拉起失败（第 {failures} 次），退避 {int(delay)}s",
                account=slug,
                lease_id=lease.id,
            )
        if len(self._backoff_counted) > MAX_BACKOFF_COUNTED:
            keep = sorted(self._backoff_counted)[-MAX_BACKOFF_COUNTED:]
            self._backoff_counted = set(keep)
            changed = True
        # 过期的死亡冷却顺手清掉，状态文件不膨胀。
        # 注意：_short_lived 的 until 已过不代表计数作废（它记的是“连续短命”）；
        # 只有该账号的租约存活 ≥ SHORT_LIVED_S 后仍 READY，或出现长寿命
        # 死亡时才清零——ACTIVE 刚 READY 不算存活证明（COLAB-P0-1）。
        expired = [slug for slug, entry in self._death_backoff.items() if float(entry.get("until") or 0.0) <= now]
        for slug in expired:
            self._death_backoff.pop(slug, None)
            changed = True
        if changed:
            logger.debug(
                "rotation backoff updated accounts=%s death=%s",
                sorted(self._backoff),
                sorted(self._death_backoff),
            )

    # —— 动态 starts 预算：寿命估计 + 按账号数重算 ——

    def _events_uptimes(self, now: float) -> list[float]:
        """从 executor-events 尾部读 24h 内**异常死亡**的 uptime_s 样本。

        与事件消费游标无关（游标只往前推、重启从文件尾续读，看不到历史寿命）：
        这里按 ``dead_at`` 回看 ``BUDGET_LIFETIME_WINDOW_S``，只读文件尾部
        ``BUDGET_EVENTS_TAIL_BYTES`` 字节。计划内断开（rotation/stop/...）
        不算回收样本，否则会把窗口结束时的正常轮换算进“寿命”。
        """
        path = self.executor_events_path()
        try:
            stat = path.stat()
        except OSError:
            return []
        size = int(stat.st_size)
        key = (str(path), size, int(stat.st_mtime))
        cached = self._lifetime_cache
        if cached is not None and cached.get("events_key") == key:
            return list(cached.get("events_uptimes") or [])
        start = max(0, size - BUDGET_EVENTS_TAIL_BYTES)
        try:
            with path.open("rb") as fh:
                fh.seek(start)
                data = fh.read()
        except OSError:
            return []
        if start > 0:
            # 从中间开始时丢掉第一行（可能被截断）。
            cut = data.find(b"\n")
            data = b"" if cut < 0 else data[cut + 1 :]
        out: list[float] = []
        for raw_line in data.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                event = json.loads(line.decode("utf-8", "replace"))
            except (ValueError, UnicodeDecodeError):
                continue
            if not isinstance(event, dict):
                continue
            if not self._death_event_is_abnormal(str(event.get("reason") or "")):
                continue
            uptime = event.get("uptime_s")
            if (
                not isinstance(uptime, (int, float))
                or isinstance(uptime, bool)
                or not math.isfinite(float(uptime))
                or float(uptime) <= 0
            ):
                continue
            event_ts = _event_time(event)
            if event_ts is not None:
                age = float(now) - event_ts
                if age > BUDGET_LIFETIME_WINDOW_S or age < -60.0:
                    continue
            out.append(float(uptime))
        self._lifetime_cache = {
            "events_key": key,
            "events_uptimes": out,
        }
        return out

    def _lease_uptimes(
        self, now: float, rows: list[dict[str, Any]] | None
    ) -> list[float]:
        """从状态历史（租约行）取 24h 内确认死亡的 runtime 寿命样本。

        只取 ``status∈{lost,failed}`` 且 ``created``/``finished`` 都有的行：
        stopped 是计划内轮换（寿命被 ``window_s`` 截断，会把均值抬高），不能算。
        """
        out: list[float] = []
        for row in rows or []:
            status = str(row.get("status") or "")
            if status not in (rot.LOST, rot.FAILED):
                continue
            created = row.get("created")
            finished = row.get("finished")
            if (
                not isinstance(created, (int, float))
                or isinstance(created, bool)
                or not isinstance(finished, (int, float))
                or isinstance(finished, bool)
            ):
                continue
            lifetime = float(finished) - float(created)
            if lifetime <= 0 or float(now) - float(finished) > BUDGET_LIFETIME_WINDOW_S:
                continue
            out.append(lifetime)
        return out

    def _lifetime_estimate(
        self, now: float, rows: list[dict[str, Any]] | None = None
    ) -> tuple[float, str, int]:
        """滚动实测平均寿命 → (mean_s, source, samples)。

        样本来源优先级：executor-events（relay 写的死亡事件，uptime 是实测
        runtime 寿命）→ 状态历史（租约行的 created/finished）→ 回退 L2FIX3
        的 ``FALLBACK_MEAN_LIFETIME_S``。两类来源按 ``round(uptime/5s)`` 去重，
        同一次死亡不会投两票。历史不足 ``MIN_LIFETIME_SAMPLES`` 条就用回退值
        （调用方在预算日志里标注 ``source=fallback``）。
        """
        events = self._events_uptimes(now)
        leases = self._lease_uptimes(now, rows)
        seen: dict[tuple[str, int], float] = {}
        for value in events + leases:
            key = ("", int(round(value / 5.0)))
            seen.setdefault(key, float(value))
        samples = list(seen.values())
        if len(samples) < rot.MIN_LIFETIME_SAMPLES:
            return float(rot.FALLBACK_MEAN_LIFETIME_S), "fallback", len(samples)
        source = "events" if len(events) >= len(leases) else "leases"
        return sum(samples) / len(samples), source, len(samples)

    def _refresh_budget_allocation(
        self,
        now: float,
        account_count: int,
        floor: int,
        rows: list[dict[str, Any]] | None = None,
    ) -> rot.BudgetAllocation | None:
        """按当前 N/floor/寿命推导每账号 starts 预算（条件不满足时复用上次）。

        重算触发：

        * **账号数变化**（N 变）→ 立即重算（用户 2026-12-02 的裁决）；
        * **floor 变化**（min_serving 改配置）→ 立即重算；
        * **寿命估计漂移 >±20%**（相对上次取用的均值）→ 重算；
        * 首次 / 回退值变为实测值（source 变）→ 重算。

        重算只改 ``self._budget_alloc``（后续分配判定用的额度），不碰任何
        已在 STARTING/ACTIVE 的租约，也不重置退避：进行中的 bring-up 不受影响。
        """
        n = max(0, int(account_count))
        if n <= 0:
            self._budget_alloc = None
            self._budget_effective = {}
            return None
        mean_s, source, samples = self._lifetime_estimate(now, rows)
        prev = self._budget_alloc
        reason = "init"
        if prev is not None:
            reason = ""
            if prev.accounts != n:
                reason = "accounts_changed"
            elif prev.floor != int(floor):
                reason = "floor_changed"
            elif prev.lifetime_source != source:
                reason = "lifetime_source_changed"
            elif rot.lifetime_drifted(prev.mean_lifetime_s, mean_s):
                reason = "lifetime_drift"
            if not reason:
                return prev
        safety = float(
            self.config.budget_safety_factor or rot.DEFAULT_BUDGET_SAFETY_FACTOR
        )
        alloc = rot.derive_budget_allocation(
            now,
            n,
            floor,
            mean_s,
            lifetime_source=source,
            lifetime_samples=samples,
            safety_factor=safety,
            reason=reason or "init",
        )
        self._budget_alloc = alloc
        # 每次重算一条日志：N、寿命（含来源/样本数/安全系数）、floor、推导值、
        # 以及每账号**生效**值（手动优先的账号用自己写的次数）。
        self._budget_effective = {
            slug: int(
                ac.budget.max_starts_24h
                if ac.budget_starts_explicit
                else alloc.per_account_starts
            )
            for slug, ac in sorted(self.account_configs.items())
        }
        logger.info(
            "rotation starts budget allocated N=%s floor=%s mean_lifetime_s=%.1f "
            "mean_lifetime_h=%.4f source=%s samples=%s safety=%.2f "
            "starts_per_account=%s total_starts_24h=%s reason=%s effective=%s",
            alloc.accounts,
            alloc.floor,
            alloc.mean_lifetime_s,
            alloc.mean_lifetime_h,
            alloc.lifetime_source,
            alloc.lifetime_samples,
            alloc.safety_factor,
            alloc.per_account_starts,
            alloc.total_starts_24h,
            alloc.reason,
            self._budget_effective,
        )
        return alloc

    def _effective_budget(self, slug: str, mapping: AccountConfig) -> rot.Budget:
        """账号**生效**预算：手动 written starts 优先，其余走上一步的推导值。"""
        return rot.apply_budget_allocation(
            mapping.budget,
            self._budget_alloc,
            starts_explicit=mapping.budget_starts_explicit,
        )

    def _check_budget_warnings(self, now: float, accounts: list[rot.AccountView]) -> list[rot.Alert]:
        """24h 用量超 70% 或启动次数到 cap-1 → ``budget_warning``（跨阈值只发一次）。"""
        alerts: list[rot.Alert] = []
        active_keys: set[str] = set()
        for acc in accounts:
            budget = acc.budget
            checks: list[tuple[str, bool, str]] = []
            if budget.max_hours_24h > 0:
                checks.append(
                    (
                        "hours_24h",
                        acc.usage.hours_24h
                        > budget.max_hours_24h * rot.BUDGET_WARN_HOURS_RATIO,
                        f"24h 用量 {acc.usage.hours_24h:.1f}h 超上限 "
                        f"{budget.max_hours_24h:.0f}h 的 70%",
                    )
                )
            if budget.max_starts_24h > 0:
                warn_at = max(1, budget.max_starts_24h - rot.BUDGET_WARN_STARTS_MARGIN)
                checks.append(
                    (
                        "starts_24h",
                        acc.usage.starts_24h >= warn_at,
                        f"24h 启动 {acc.usage.starts_24h} 次，上限 {budget.max_starts_24h}",
                    )
                )
            for metric, over, message in checks:
                key = f"{acc.slug}:{metric}"
                if not over:
                    continue
                active_keys.add(key)
                if self._budget_alert_keys.get(key):
                    continue
                self._budget_alert_keys[key] = True
                alerts.append(rot.Alert("budget_warning", f"账号 {acc.slug} {message}"))
        for key in list(self._budget_alert_keys):
            if key not in active_keys:
                self._budget_alert_keys.pop(key, None)
        return alerts

    @staticmethod
    def _disk_free_bytes(path: str | Path) -> int | None:
        """目标文件所在文件系统的可用字节数；读不到返回 None（不告警）。"""
        try:
            parent = Path(path).parent if str(path) else Path(".")
            stat = os.statvfs(str(parent) if parent.exists() else ".")
            return int(stat.f_bavail) * int(stat.f_frsize)
        except OSError:
            return None

    def _check_disk_watermark(self, path: str | Path, label: str) -> None:
        """2G 告警、500M critical；水位只在跨档时记一次 alert。"""
        free = self._disk_free_bytes(path)
        if free is None:
            return
        if free < DISK_CRITICAL_BYTES:
            level = "critical"
        elif free < DISK_WARN_BYTES:
            level = "low"
        else:
            level = "ok"
        key = str(path)
        if self._disk_alert_level.get(key) == level:
            return
        self._disk_alert_level[key] = level
        if level == "critical":
            self._record_alert(
                "disk_critical",
                f"{label} 所在磁盘可用不足 500M（{free} bytes），写盘可能失败",
                path=key,
            )
        elif level == "low":
            self._record_alert(
                "disk_low",
                f"{label} 所在磁盘可用不足 2G（{free} bytes）",
                path=key,
            )

    def _write_json_deferred(self, path: str | Path, doc: dict[str, Any], label: str) -> bool:
        """落盘；失败只告警并暂存，下一 tick 由后台线程补写。"""
        self._check_disk_watermark(path, label)
        try:
            _atomic_write_json(path, doc)
        except OSError as exc:
            self._record_alert(
                "disk_write_failed",
                f"{label} 写盘失败，后台重试：{exc}",
                path=str(path),
            )
            self._pending_disk_writes[str(path)] = doc
            logger.warning("rotation deferred write path=%s error=%s", path, exc)
            return False
        self._pending_disk_writes.pop(str(path), None)
        return True

    def _flush_pending_disk_writes(self) -> None:
        """tick 开头补写上一轮失败的文件；失败继续留到下一 tick。"""
        for path, doc in list(self._pending_disk_writes.items()):
            try:
                _atomic_write_json(path, doc)
            except OSError as exc:
                logger.warning("rotation deferred write retry failed path=%s error=%s", path, exc)
                continue
            self._pending_disk_writes.pop(path, None)

    def _clear_alert_windows(self, *kinds: str) -> None:
        """清掉给定告警类型的限频游标（根因已消失）。

        L5R3：支持两种写法：

        * 精确 kind（``successor_failed``）——清所有同 kind 的游标；
        * ``kind:discriminator``——只清某后端/账号的那一条（例如
          ``lease_unreachable:colab-a``）。

        清理时把窗口内被抑制的条数汇总成**一条**日志，避免只看见“windows
        cleared”而不知道压了多少条。
        """
        changed: list[str] = []
        for pattern in kinds:
            matched = [
                key
                for key in self._alert_repeat
                if key == pattern or key.startswith(pattern + ":")
            ]
            for key in matched:
                self._alert_repeat.pop(key, None)
                changed.append(key)
                suppressed = self._alert_suppressed.pop(key, None)
                if suppressed and int(suppressed.get("count") or 0) > 0:
                    logger.info(
                        "rotation alert suppressed summary key=%s count=%s "
                        "first=%.0f last=%.0f (window cleared)",
                        key,
                        int(suppressed.get("count") or 0),
                        float(suppressed.get("first") or 0.0),
                        float(suppressed.get("last") or 0.0),
                    )
        if changed:
            logger.info("rotation alert windows cleared kinds=%s", ",".join(changed))

    @staticmethod
    def _alert_repeat_key(kind: str, fields: dict[str, Any]) -> str:
        """同一根因的限频 key：默认按 kind，带区分字段时按 kind+区分值。

        旧实现所有 ``lease_unreachable`` 共用一个 kind 游标：colab-a 不可达会
        把 colab-b 的告警也压掉 15 分钟。按 backend/account/port 拆开后才是
        真正的“同因”去重。
        """
        for name in ("backend", "account", "port"):
            value = fields.get(name)
            if value not in (None, ""):
                return f"{kind}:{value}"
        return kind

    def _record_alert(self, kind: str, message: str, **fields: Any) -> None:
        """记一条告警；同因重复在窗口内去重/限频（L5R2：17 分钟 52 条）。

        旧实现只跟“上一条”比 message：只要中间插入任何其它告警，同一条
        successor_failed 就会每 tick 重新追写，状态文件里堆成刷屏。现在：

        * ``ALERT_REPEAT_LIMITED_KINDS`` 里的 kind：窗口（默认 900s）内只留
          第一条，不管 message 是否相同（租约 id 每轮都变也算同一根因）；
          窗口过后或状态变化（补位/交接成功清游标）允许再报。
        * 抑制的条数只累加计数，不再每 31s 打一行 ``alert suppressed``；
          窗口结束/根因消失时输出一条带 count 的汇总。
        * 其余 kind 保持旧语义（只跟最后一条比）。
        """
        now = self.now()
        text = str(message)[:300]
        if kind in ALERT_REPEAT_LIMITED_KINDS:
            key = self._alert_repeat_key(kind, fields)
            prev = self._alert_repeat.get(key)
            prev_at = float((prev or {}).get("at") or 0.0)
            if prev is not None and now - prev_at < ALERT_REPEAT_WINDOW_S:
                stat = self._alert_suppressed.setdefault(
                    key, {"count": 0, "first": now, "last": now}
                )
                stat["count"] = int(stat.get("count") or 0) + 1
                stat["last"] = now
                return
            suppressed = self._alert_suppressed.pop(key, None)
            if suppressed and int(suppressed.get("count") or 0) > 0:
                logger.info(
                    "rotation alert suppressed summary key=%s count=%s "
                    "first=%.0f last=%.0f",
                    key,
                    int(suppressed.get("count") or 0),
                    float(suppressed.get("first") or 0.0),
                    float(suppressed.get("last") or 0.0),
                )
            self._alert_repeat[key] = {"at": now, "message": text}
        if not self._alerts or self._alerts[-1].get("message") != text:
            entry = {"kind": kind, "message": text, "at": now}
            entry.update(fields)
            self._alerts.append(entry)
            self._alerts = self._alerts[-MAX_ALERTS:]
        logger.warning("rotation alert kind=%s msg=%s", kind, text)

    # —— 视图：租约 / 账号 ——

    def _lease_views(self, rows: list[dict[str, Any]]) -> list[rot.LeaseView]:
        views = []
        for rec in rows:
            views.append(
                rot.LeaseView(
                    id=str(rec.get("id") or ""),
                    account=str(rec.get("account") or ""),
                    name=str(rec.get("name") or ""),
                    status=str(rec.get("status") or ""),
                    role=str(rec.get("role") or ""),
                    created=float(rec.get("created") or 0.0),
                    started=rec.get("started"),
                    expires_at=rec.get("expires_at"),
                    draining=bool(rec.get("draining")),
                    draining_since=rec.get("draining_since"),
                    finished=rec.get("finished"),
                    unassigned=bool(rec.get("unassigned")),
                    # 探活 degraded：bridge 已停接新会话、旧会话还能续；
                    # 有 READY warm 时提前交接（不再等 lead 窗口）。
                    degraded=bool(rec.get("degraded")),
                    # L5R3：LOST = 探活/relay 确认执行端已不在；FAILED 只有
                    # 在“曾经 READY”（started 非空）时才算死亡，否则是拉起
                    # 失败（两类退避必须分开）。
                    # 判定依据是“是否曾经 READY”（started 非空），不是
                    # 状态名：bootstrap 失败写 FAILED(started=None)，
                    # starting 期间重启恢复写 LOST(started=None)，两者都是
                    # bring-up 失败；只有 READY 之后的 LOST/FAILED 才是
                    # runtime 死亡。
                    death_confirmed=(
                        rec.get("started") is not None
                        and str(rec.get("status") or "") in (rot.FAILED, rot.LOST)
                    ),
                    # 历史哨兵字段：只读回供审计；排空豁免只认 marker，plan 不据它启用。
                    sentinel=bool(rec.get("sentinel")),
                    skip_drain=bool(rec.get("skip_drain")),
                )
            )
        return views

    def _default_accounts(self) -> list[Any]:
        store = getattr(self.lease_manager, "store", None)
        accounts = getattr(store, "accounts", None)
        if callable(accounts):
            try:
                return list(accounts())
            except Exception:  # noqa: BLE001 — 账号源读失败时本轮无候选
                return []
        return []

    def _raw_accounts(self) -> list[Any]:
        provider = self._accounts_provider or self._default_accounts
        try:
            return list(provider())
        except Exception:  # noqa: BLE001 — 账号源读失败时本轮无候选
            return []

    def _account_views(
        self,
        now: float,
        raw_accounts: list[Any] | None = None,
        rows: list[dict[str, Any]] | None = None,
    ) -> tuple[list[rot.AccountView], list[str]]:
        """账号视图（含**动态推导**的 starts 预算）。

        顺序很重要：先解析映射得到实际账号数 N（手动映射 + 自动映射都算），
        再用 N + 生效 floor + 滚动寿命估计重算每账号 starts 额度，最后才
        造视图——否则本轮用的还是上一轮 N 的额度（账号增减要**立即生效**）。
        重算只影响本 tick 之后的分配判定，不打断已在进行的 bring-up。
        """
        if raw_accounts is None:
            raw_accounts = self._raw_accounts()
        unmapped: list[str] = []
        mapped: list[tuple[str, Any, AccountConfig]] = []
        for acc in raw_accounts:
            slug = str(_account_field(acc, "slug", "") or "")
            if not slug:
                continue
            mapping = self.account_configs.get(slug)
            if mapping is None:
                # 没有 backend 映射的账号进不了轮转（relay 没它的名字），
                # 但要写进状态文件让运维看到，而不是静默丢掉。
                unmapped.append(slug)
                continue
            mapped.append((slug, acc, mapping))
        n = sum(
            1
            for _slug, acc, _mapping in mapped
            if bool(_account_field(acc, "enabled", True))
        )
        floor = rot.starts_budget_floor(
            n, int(getattr(self.config.pool, "min_serving", 0) or 0)
        )
        self._refresh_budget_allocation(now, n, floor, rows)
        views: list[rot.AccountView] = []
        for slug, acc, mapping in mapped:
            ledger = self._ledgers.setdefault(slug, rot.UsageLedger())
            backoff = self._backoff.get(slug) or {}
            death_backoff = self._death_backoff.get(slug) or {}
            budget = self._effective_budget(slug, mapping)
            self._budget_effective[slug] = int(budget.max_starts_24h)
            views.append(
                rot.AccountView(
                    slug=slug,
                    backend=mapping.backend,
                    enabled=bool(_account_field(acc, "enabled", True)),
                    cooldown_until=float(_account_field(acc, "cooldown_until", 0.0) or 0.0),
                    consecutive_failures=int(_account_field(acc, "consecutive_failures", 0) or 0),
                    last_used=_account_field(acc, "last_used"),
                    usage=ledger.snapshot(now),
                    budget=budget,
                    backoff_until=float(backoff.get("until") or 0.0),
                    backoff_failures=int(backoff.get("failures") or 0),
                    death_backoff_until=float(death_backoff.get("until") or 0.0),
                )
            )
        return views, unmapped

    def _creates_last_hour(self, now: float, rows: list[dict[str, Any]]) -> int:
        """近 1 小时实际创建（allocate/bootstrap）的租约条数（P0-1）。

        口径是租约存储的 ``created``：进程重启后不需要内存计数器，也不依赖
        事件文件；``created`` 在未来的少量时钟抖动（<=60s）照常计入。
        """
        window = 3600.0
        count = 0
        for row in rows:
            created = row.get("created")
            if isinstance(created, bool) or not isinstance(created, (int, float)):
                continue
            age = float(now) - float(created)
            if -60.0 <= age <= window:
                count += 1
        return count

    def _settle_ledgers(self, rows: list[dict[str, Any]]) -> None:
        """租约终态后按实际存活时长结算进用量账本（24h/7d 预算的输入）。"""
        for rec in rows:
            lease_id = str(rec.get("id") or "")
            if not lease_id or lease_id in self._settled:
                continue
            finished = rec.get("finished")
            created = rec.get("created")
            account = str(rec.get("account") or "")
            if finished is None or created is None or not account:
                continue
            ledger = self._ledgers.setdefault(account, rot.UsageLedger())
            ledger.record_runtime(float(created), float(finished))
            self._settled.add(lease_id)

    # —— 代理 ——

    def proxy_upstreams(self) -> dict[str, tuple[str, int]]:
        """relay backend 名 → (host, port)，供部署脚本/测试核对代理配置用。"""
        return {ac.backend: (PROXY_HOST, ac.port) for ac in self.account_configs.values()}

    def _proxy_connections(self, backend: str) -> int | None:
        """读代理状态文件里某后端的当前连接数；文件缺失/过期返回 None。"""
        doc = _read_json(self.proxy_status_path)
        if doc is None:
            return None
        updated = doc.get("updated")
        if isinstance(updated, (int, float)) and self.now() - float(updated) > (
            PROXY_STATUS_MAX_AGE_S
        ):
            return None
        connections = doc.get("connections")
        if not isinstance(connections, dict):
            return None
        value = connections.get(backend)
        return int(value) if isinstance(value, int) else None

    def _proxy_status_connections(self) -> dict[str, int]:
        """代理状态文件里的连接数快照；缺失/过期返回空 dict。"""
        doc = _read_json(self.proxy_status_path)
        if doc is None:
            return {}
        updated = doc.get("updated")
        if isinstance(updated, (int, float)) and self.now() - float(updated) > (
            PROXY_STATUS_MAX_AGE_S
        ):
            return {}
        connections = doc.get("connections")
        if not isinstance(connections, dict):
            return {}
        out: dict[str, int] = {}
        for name, value in connections.items():
            if isinstance(name, str) and isinstance(value, int) and not isinstance(value, bool):
                out[name] = int(value)
        return out

    def _read_backend_health(self, host: str, port: int) -> dict[str, Any] | None:
        """读某后端 relay 端口的执行端 ``/v1/health``；任何失败返回 None。"""
        return read_backend_health(host, port, self._health_timeout_s)

    def _probe_reachable(self, host: str, port: int) -> bool | None:
        """单后端可达性：注入的提供方优先；未注入时返回 None（未知）。

        不注入时**不主动拨号**：离线测试/回放没有真实 relay，拨号必然失败并
        把所有租约挤出 serviceable。生产入口（admin_app）注入
        ``make_reachability_provider()``，那时每 tick 对可服务租约真探活；
        未注入时只认负载/健康快照里的 ``unreachable`` 标记（pool 打开时每
        tick 都有）。

        返回 None 表示“未知”：未知不当不可达，避免一次探活异常就把所有租约
        挤出 serviceable、触发无意义补位。
        """
        if self._reachability_provider is None:
            return None
        try:
            result = self._reachability_provider(host, port)
        except Exception:  # noqa: BLE001 — 探活源失败按未知处理
            return None
        if result is None:
            return None
        return bool(result)

    def unreachable_backends(
        self,
        leases: Iterable[rot.LeaseView],
        backend_load: dict[str, dict[str, Any]] | None = None,
    ) -> set[str]:
        """可服务租约里“不可达”的后端名集合（与 weight_inputs 同源）。

        判据两条，任一命中即不可达：

        1. 健康/负载快照显式标了 ``unreachable``（``_dynamic_weight`` 写
           ``weight_inputs.unreachable`` 的同一个信号，pool 打开时每 tick 都有）；
        2. 探活提供方（生产= ``make_reachability_provider()``）拨 ``/v1/health``
           失败：端口不监听（ECONNREFUSED）或没有执行端注册。

        只看 ``status=active`` 的 active/warm/pool 租约；其他状态本来就不计
        serviceable，不需要探。
        """
        names: list[str] = []
        for lease in leases:
            if lease.status != rot.ACTIVE or lease.role not in rot.SERVING_ROLES:
                continue
            if lease.name and lease.name not in names:
                names.append(lease.name)
        if not names:
            return set()
        out: set[str] = set()
        load = backend_load if isinstance(backend_load, dict) else {}
        for name in names:
            entry = load.get(name)
            if isinstance(entry, dict) and (
                entry.get("unreachable") is True or entry.get("source") == "proxy"
            ):
                out.add(name)
                continue
            upstream = self.proxy_upstreams().get(name)
            if upstream is None:
                continue
            host, port = upstream
            if self._probe_reachable(host, int(port)) is False:
                out.add(name)
        return out

    @staticmethod
    def _health_sessions(doc: dict[str, Any]) -> int | None:
        values: list[int] = []
        for key in ("sessions", "suspended", "resumable_sessions"):
            raw = doc.get(key)
            if isinstance(raw, bool) or not isinstance(raw, (int, float)):
                continue
            values.append(int(raw))
        return max(values) if values else None

    @staticmethod
    def _rejected_by_load(entry: dict[str, Any]) -> bool:
        """后端是否因负载拒新会话：显式标志，或会话数已达上限。"""
        for key in ("rejected", "load_rejected", "overloaded", "at_capacity"):
            if entry.get(key) is True:
                return True
        sessions = entry.get("sessions")
        max_sessions = entry.get("max_sessions")
        if (
            isinstance(sessions, (int, float))
            and not isinstance(sessions, bool)
            and isinstance(max_sessions, (int, float))
            and not isinstance(max_sessions, bool)
            and max_sessions > 0
        ):
            return float(sessions) >= float(max_sessions)
        return False

    @staticmethod
    def _reason_says_memory(value: Any) -> bool:
        if not isinstance(value, str):
            return False
        text = value.lower()
        return any(
            token in text
            for token in ("memory", "out of memory", "oom", "mem_limit", "mem-limit")
        )

    @classmethod
    def _rejected_by_memory(cls, entry: dict[str, Any]) -> bool:
        """后端是否因内存门拒掉新会话/admit。

        bridge Go 的健康快照可能给出显式布尔标志（mem_rejected /
        memory_rejected / admit_rejected / oom 等），也可能只给 reason 字段
        （reject_reason / admit_rejected_reason / admit 子结构）。只认这些
        显式证据；泛化的 ``rejected=True`` 归 load 拒接，不重复计内存。
        """
        for key in (
            "mem_rejected",
            "memory_rejected",
            "admit_rejected",
            "memory_admit_rejected",
            "out_of_memory",
            "oom",
        ):
            if entry.get(key) is True:
                return True
        for key in (
            "reject_reason",
            "admit_reason",
            "admit_rejected_reason",
            "admit_reject_reason",
            "memory_reject_reason",
        ):
            if cls._reason_says_memory(entry.get(key)):
                return True
        admit = entry.get("admit")
        if isinstance(admit, dict):
            for key in ("rejected", "memory_rejected", "mem_rejected", "oom"):
                if admit.get(key) is True:
                    return True
            if cls._reason_says_memory(admit.get("reason")) or cls._reason_says_memory(
                admit.get("reject_reason")
            ):
                return True
            if admit.get("ok") is False and cls._reason_says_memory(admit.get("reason")):
                return True
        return False

    def _update_pool_load_state(self, backend: str, entry: dict[str, Any], now: float) -> None:
        """更新连续计数：hot_ticks / reject_ticks / mem_reject_ticks / low_since。"""
        pool_cfg = self.config.pool
        ratio = rot.load_per_cpu(entry)
        entry["load_per_cpu"] = ratio
        if ratio is not None and ratio > pool_cfg.scale_out_load_per_cpu:
            self._pool_hot_ticks[backend] = self._pool_hot_ticks.get(backend, 0) + 1
        else:
            self._pool_hot_ticks[backend] = 0
        if self._rejected_by_load(entry):
            self._pool_reject_ticks[backend] = self._pool_reject_ticks.get(backend, 0) + 1
        else:
            self._pool_reject_ticks[backend] = 0
        if self._rejected_by_memory(entry):
            self._pool_mem_reject_ticks[backend] = self._pool_mem_reject_ticks.get(backend, 0) + 1
        else:
            self._pool_mem_reject_ticks[backend] = 0
        if ratio is not None and ratio < pool_cfg.scale_in_load_per_cpu:
            self._pool_low_since.setdefault(backend, now)
        else:
            self._pool_low_since.pop(backend, None)
        entry["hot_ticks"] = self._pool_hot_ticks[backend]
        entry["reject_ticks"] = self._pool_reject_ticks[backend]
        entry["mem_reject_ticks"] = self._pool_mem_reject_ticks[backend]
        entry["low_since"] = self._pool_low_since.get(backend)

    def _backend_load(self, now: float) -> dict[str, dict[str, Any]] | None:
        """构造 ``plan(backend_load=...)`` 的负载快照。

        优先逐后端查询执行端 ``/v1/health``（load1/cpu/sessions/max_sessions
        等）；读不到时退回代理状态文件的连接数（只有 connections，不能触发
        扩缩容，只能用于 pool draining 的提前结束判断）。pool 未启用时返回
        None，避免每 tick 白打健康检查。
        """
        if not self.config.pool.enabled:
            return None
        if self._backend_load_provider is not None:
            try:
                provided = self._backend_load_provider()
            except Exception:  # noqa: BLE001 — 负载源失败时本轮按未知处理
                return None
            if not isinstance(provided, dict):
                return None
            # 注入的快照可能只有原始 load1/cpu/sessions；连续计数仍由控制
            # 器维护。调用方显式给了 hot_ticks/low_since 时尊重它（离线
            # 测试/回放），用 ``_controller_ticks`` 标记“由本控制器累计”。
            for backend, entry in provided.items():
                if not (isinstance(backend, str) and isinstance(entry, dict)):
                    continue
                managed = bool(entry.get("_controller_ticks"))
                explicit = (
                    "hot_ticks" in entry
                    or "low_since" in entry
                    or "mem_reject_ticks" in entry
                )
                if managed or not explicit:
                    self._update_pool_load_state(backend, entry, now)
                    entry["_controller_ticks"] = True
            return provided

        connections = self._proxy_status_connections()
        out: dict[str, dict[str, Any]] = {}
        for backend, (host, port) in self.proxy_upstreams().items():
            entry: dict[str, Any] = {}
            health = self._read_backend_health(host, port)
            if health is not None:
                for key in (
                    "load1",
                    "cpu",
                    "max_sessions",
                    "rejected",
                    "load_rejected",
                    "overloaded",
                    "at_capacity",
                    "mem_rejected",
                    "memory_rejected",
                    "admit_rejected",
                    "admit_rejected_reason",
                    "reject_reason",
                    "out_of_memory",
                    "oom",
                ):
                    if key in health:
                        entry[key] = health[key]
                if isinstance(health.get("admit"), dict):
                    entry["admit"] = health["admit"]
                sessions = self._health_sessions(health)
                if sessions is not None:
                    entry["sessions"] = sessions
                entry["source"] = "health"
            connections_for_backend = connections.get(backend)
            if connections_for_backend is not None:
                entry["connections"] = connections_for_backend
            if health is None:
                entry["source"] = "proxy"
                # 健康探活失败 = 后端不可达：与 _dynamic_weight 的 weight=0 同源，
                # 容量口径（serviceable）也用这个标记，两个字段不能相互矛盾。
                entry["unreachable"] = True
                if connections_for_backend is not None:
                    # 退回连接数：只当会话数的近似，不含 load/cpu，不会触发扩缩容。
                    entry["sessions"] = connections_for_backend
            self._update_pool_load_state(backend, entry, now)
            out[backend] = entry
        return out

    @staticmethod
    def _dynamic_weight(entry: Any) -> tuple[float, dict[str, Any]]:
        """``free_sessions / (1 + load_per_cpu)``，钳到 [0.1, 10]。

        load 读不到（entry 缺失 / load_per_cpu 为 None）时该端权重回落 1.0，
        绝不根据连接数或其他信号猜负载。free_sessions 优先取健康快照的显式
        字段；没有时由 sessions/max_sessions 派生，二者也读不到同样回落 1.0。
        返回 (weight, inputs) 供状态文件回显。

        例外：健康探活失败（entry 的 source 为 "proxy"，即 _read_backend_health
        返回 None，后端 relay 端口无响应/503）时权重为 0.0，代理将其摘出
        _active，不再把新连接送给死后端。健康恢复后下次快照自动回正权重。
        """
        # 健康探活失败：后端不可达，权重 0（代理摘出），不回落 1.0。
        if isinstance(entry, dict) and entry.get("source") == "proxy":
            inputs: dict[str, Any] = {
                "load_per_cpu": None,
                "free_sessions": None,
                "weight": 0.0,
                "unreachable": True,
            }
            return 0.0, inputs
        ratio = rot.load_per_cpu(entry)
        free = rot._entry_number(entry, "free_sessions")
        if free is None:
            sessions = rot._entry_number(entry, "sessions")
            max_sessions = rot._entry_number(entry, "max_sessions")
            if sessions is not None and max_sessions is not None and max_sessions > 0:
                free = max(0.0, max_sessions - sessions)
        inputs: dict[str, Any] = {"load_per_cpu": ratio, "free_sessions": free}
        if ratio is None or free is None:
            inputs["weight"] = 1.0
            return 1.0, inputs
        weight = max(POOL_WEIGHT_MIN, min(POOL_WEIGHT_MAX, free / (1.0 + ratio)))
        inputs["weight"] = weight
        return weight, inputs

    def _apply_dynamic_weights(
        self, now: float, backend_load: dict[str, dict[str, Any]] | None
    ) -> bool:
        """把当前负载快照换算成代理权重写进 control v2。

        只对已经在 targets 里的后端算权重；pool 未启用/负载快照不可用时跳过，
        保持上一组有效权重。计算出的权重若全部无效（<=0 或非有限）同样拒绝
        写入，避免把代理切成空候选集。
        """
        if not backend_load or len(self._proxy_targets) < 2:
            return False
        weights: dict[str, float] = {}
        inputs: dict[str, dict[str, Any]] = {}
        for name in self._proxy_targets:
            weight, detail = self._dynamic_weight(backend_load.get(name))
            weights[name] = weight
            inputs[name] = detail
        if not any(
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
            and value > 0
            for value in weights.values()
        ):
            self._record_alert("proxy_all_zero_weights", "动态权重全 0，拒绝写入并保持上一组")
            return False
        self._proxy_weight_inputs = inputs
        return self._set_proxy_targets(self._proxy_mode, self._proxy_targets, weights, now)

    def _set_proxy_targets(
        self, mode: str, targets: Iterable[str], weights: dict[str, float], now: float | None = None
    ) -> bool:
        """写 colab_proxy control v2（target + targets + weights）。

        ``target`` 始终保留为轮转单目标（旧代理只读它），``targets`` 是完整
        转发集合（轮转 target + pool 后端）。任何未知上游都整体拒绝，不做
        部分写入。内容没变化时不 bump generation。
        """
        now = self.now() if now is None else float(now)
        upstreams = self.proxy_upstreams()
        clean: list[str] = []
        for name in targets:
            if not isinstance(name, str) or not name:
                continue
            if name not in upstreams:
                self._record_alert(
                    "proxy_unknown_target", f"代理目标 {name!r} 不在上游表里，拒绝切换"
                )
                return False
            if name not in clean:
                clean.append(name)
        if not clean:
            self._record_alert("proxy_no_targets", "代理目标集合为空，拒绝写入")
            return False
        clean_weights: dict[str, float] = {}
        for name in clean:
            raw = weights.get(name, 1.0)
            if not isinstance(raw, (int, float)) or isinstance(raw, bool) or not math.isfinite(raw):
                raw = 1.0
            clean_weights[name] = max(0.0, float(raw))
        if not any(value > 0 for value in clean_weights.values()):
            # 代理侧 _parse_balance 也会拒绝全 0；控制器这边先守住，连
            # generation 都不 bump，保持上一组有效权重不变。
            self._record_alert("proxy_all_zero_weights", "代理权重全 0，拒绝写入并保持上一组")
            return False
        # 轮转 target 必须留在 targets 里；调用方传了完整集合时以它为准，
        # 但控制文件的 target 字段保持“轮转单目标”不变（pool 不改它）。
        if self._proxy_target not in clean:
            self._proxy_target = clean[0]
        if (
            self._proxy_generation > 0
            and mode == self._proxy_mode
            and clean == self._proxy_targets
            and clean_weights == self._proxy_weights
        ):
            return True
        self._proxy_mode = mode
        self._proxy_targets = clean
        self._proxy_weights = clean_weights
        self._proxy_generation += 1
        if not self._write_json_deferred(
            self.proxy_control_path,
            {
                "version": PROXY_CONTROL_VERSION,
                "mode": mode,
                "target": self._proxy_target,
                "targets": list(clean),
                "weights": dict(clean_weights),
                "generation": self._proxy_generation,
                "updated": now,
            },
            "proxy control",
        ):
            return False
        logger.info(
            "rotation proxy targets -> %s (mode=%s target=%s generation=%d)",
            ",".join(clean),
            mode,
            self._proxy_target,
            self._proxy_generation,
        )
        return True

    def _pool_target_names(self) -> list[str]:
        return [name for name in self._proxy_targets if name != self._proxy_target]

    def _set_proxy_target(self, target: str, now: float) -> bool:
        """轮转单 target 路径：切 target，同时保留已入池的 pool 后端。"""
        if target not in self.proxy_upstreams():
            self._record_alert(
                "proxy_unknown_target", f"代理目标 {target!r} 不在上游表里，拒绝切换"
            )
            return False
        targets = [target] + [name for name in self._pool_target_names() if name != target]
        mode = "balance" if len(targets) > 1 else "single"
        weights = {name: self._proxy_weights.get(name, 1.0) for name in targets}
        if (
            self._proxy_generation > 0
            and target == self._proxy_target
            and targets == self._proxy_targets
            and all(weights[name] == self._proxy_weights.get(name) for name in targets)
        ):
            return True
        self._proxy_target = target
        return self._set_proxy_targets(mode, targets, weights, now)

    def _add_pool_target(self, backend: str, now: float, *, target: str = "") -> bool:
        """把 pool 后端加进 targets；**不改** target（active 的指向不变）。

        ``target`` 仅用于控制文件里还没有任何 target 时（首个 tick）补上轮转
        target；已有 target 时以它为准。
        """
        if backend not in self.proxy_upstreams():
            self._record_alert(
                "proxy_unknown_target", f"代理目标 {backend!r} 不在上游表里，拒绝入池"
            )
            return False
        rotation_target = self._proxy_target or target
        targets = list(self._proxy_targets)
        if not targets and rotation_target:
            targets = [rotation_target]
        elif rotation_target and rotation_target not in targets:
            targets.insert(0, rotation_target)
        if backend not in targets:
            targets.append(backend)
        weights = {name: self._proxy_weights.get(name, 1.0) for name in targets}
        return self._set_proxy_targets("balance", targets, weights, now)

    def _remove_pool_target(self, backend: str, now: float) -> bool:
        """缩容前先把 pool 后端从 targets 摘掉（target 本身不动）。"""
        if backend not in self._proxy_targets or backend == self._proxy_target:
            return False
        targets = [name for name in self._proxy_targets if name != backend]
        if not targets:
            return False
        weights = {name: self._proxy_weights.get(name, 1.0) for name in targets}
        mode = "balance" if len(targets) > 1 else "single"
        return self._set_proxy_targets(mode, targets, weights, now)

    def _pick_warm_view(self, leases: list[rot.LeaseView]) -> rot.LeaseView | None:
        rows = [
            lease
            for lease in leases
            if lease.role == rot.ROLE_WARM and lease.status in (rot.STARTING, rot.ACTIVE)
        ]
        return max(rows, key=lambda lease: lease.created) if rows else None

    def _resolve_proxy_target(self, name: str, account: str = "") -> str:
        """把租约名解析成代理认识的上游名。

        旧租约的名是 legacy 的 ``colab``（不在上游表里）：按账号映射到它
        应有的 relay 后端（primary → colab-a）。代理按端口拨号，两者是
        同一条 19002；解析只是让控制文件与状态不再每 tick 报
        proxy_unknown_target。
        """
        if name in self.proxy_upstreams():
            return name
        mapping = self.account_configs.get(account)
        if mapping is not None and mapping.backend in self.proxy_upstreams():
            return mapping.backend
        return name

    @staticmethod
    def _lease_is_dead(entry: dict[str, Any], now: float) -> bool:
        """lost/failed/stopped 或已过 expires_at（expired）都算死租约。"""
        status = str(entry.get("status") or "")
        if status in (rot.LOST, rot.FAILED, rot.STOPPED):
            return True
        expires_at = entry.get("expires_at")
        if isinstance(expires_at, (int, float)) and not isinstance(expires_at, bool):
            return float(expires_at) <= now
        return False

    def _prune_dead_proxy_targets(self, rows: list[dict[str, Any]], now: float) -> None:
        """死租约不等 load 探测，立刻从 proxy targets 摘掉。

        若死的正是当前 target，按 active → pool 的顺序挑一台还活着的
        租约顶上，否则退到剩余 target 的第一个。一台都不剩时保留原
        target，避免写出空 upstream 把流量打挂。
        """
        if not self._proxy_targets:
            return
        dead: set[str] = set()
        live: list[dict[str, Any]] = []
        for entry in rows:
            name = self._resolve_proxy_target(
                str(entry.get("name") or ""), str(entry.get("account") or "")
            )
            if self._lease_is_dead(entry, now):
                dead.add(name)
            else:
                live.append(entry)
        stale = [name for name in self._proxy_targets if name in dead]
        if not stale:
            return
        targets = [name for name in self._proxy_targets if name not in dead]
        target = self._proxy_target
        if target in dead:
            replacement: str | None = None
            for role in (rot.ROLE_ACTIVE, rot.ROLE_POOL):
                candidates = [
                    entry
                    for entry in live
                    if str(entry.get("role") or rot.ROLE_ACTIVE) == role
                    and self._resolve_proxy_target(
                        str(entry.get("name") or ""), str(entry.get("account") or "")
                    )
                    in targets
                ]
                candidates.sort(
                    key=lambda e: float(e.get("created") or 0.0) if isinstance(e.get("created"), (int, float)) else 0.0,
                    reverse=True,
                )
                if candidates:
                    replacement = self._resolve_proxy_target(
                        str(candidates[0].get("name") or ""),
                        str(candidates[0].get("account") or ""),
                    )
                    break
            target = replacement or (targets[0] if targets else "")
        if not targets:
            if not target:
                return
            targets = [target]
        weights = {name: self._proxy_weights.get(name, 1.0) for name in targets}
        logger.info(
            "rotation prune dead proxy targets removed=%s target=%s",
            stale,
            target,
        )
        self._proxy_target = target
        mode = "balance" if len(targets) > 1 else "single"
        self._set_proxy_targets(mode, targets, weights, now)

    def _ensure_proxy_target(self, plan: rot.Plan, now: float) -> None:
        """每 tick 结束后校准代理目标：draining 时指 warm，否则指 active。

        必须按**执行后**的最新租约状态算：plan 里的 active/warm 是执行前
        的快照（刚 MarkDraining 的 active 在快照里 draining 还是 False，
        直接用它会把目标错误地切回旧后端）。
        """
        try:
            leases = self._lease_views(list(self.lease_manager.list()))
        except Exception:  # noqa: BLE001 — 读失败时退回 plan 快照
            leases = []
        if leases:
            active = self._pick_active_view(leases)
            warm = self._pick_warm_view(leases)
        else:
            active, warm = plan.active, plan.warm
        # 死租约（含 expired）不能在这里“复活”成 target：上一轮可能刚把它
        # 摘掉，plan 快照里的 active 还停留在旧状态。
        def alive(lease: rot.LeaseView | None) -> bool:
            return lease is not None and not self._lease_is_dead(
                {"status": lease.status, "expires_at": lease.expires_at}, now
            )

        if not alive(active):
            if alive(warm):
                self._set_proxy_target(self._resolve_proxy_target(warm.name, warm.account), now)
            return
        if active.draining and alive(warm) and warm.status == rot.ACTIVE:
            self._set_proxy_target(warm.name, now)
        else:
            self._set_proxy_target(self._resolve_proxy_target(active.name, active.account), now)

    # —— 主循环 ——

    def _pick_active_view(self, leases: list[rot.LeaseView]) -> rot.LeaseView | None:
        """plan() 之前先挑 active，只为决定要不要读代理连接数做排空判断。"""
        explicit = [lease for lease in leases if lease.role == rot.ROLE_ACTIVE]
        if explicit:
            holding = [lease for lease in explicit if lease.status in rot.HOLDING_STATUSES]
            if holding:
                return max(holding, key=lambda lease: lease.created)
            return None
        legacy = [
            lease
            for lease in leases
            if lease.role == "" and lease.status in (rot.ACTIVE, rot.STARTING)
        ]
        return max(legacy, key=lambda lease: lease.created) if legacy else None

    def _active_sessions(self, active: rot.LeaseView | None) -> int | None:
        """draining 的 active 上的真实会话数；0 才算排空（提前交接）。

        配置了 ``session_count_provider`` 时以它为准：它读执行端 ``/v1/health``
        的真实会话计数，能区分“代理还有 idle keep-alive 残留连接（约 90s 才消失）”
        和“真的还有会话”。只有真实会话数为 0 才判定排空；提供方读不到（连不上/
        超时/未知 backend）时返回 None，退回 plan() 的硬上限口径（P0-2：
        ``drain_timeout_s`` 不再触发 Stop，只作超期告警的预期时长）。

        未配置提供方时保持旧逻辑：代理旧后端连接数为 0 视为提前排空，否则按时间。
        非 draining 时不读任何计数。
        """
        if active is None or not active.draining:
            return None
        if self._session_count_provider is not None:
            try:
                # legacy 租约名（如 colab）靠 account 解析到 relay 端口；
                # 提供方内部做解析，控制器只透传。
                real = self._session_count_provider(active.name, active.account)
            except Exception:  # noqa: BLE001 — 会话数源失败时退回硬上限口径
                real = None
            if real is not None:
                return real
            # 提供方失败：按硬上限口径，绝不用代理连接数（含 keep-alive 残留）误判。
            return None
        connections = self._proxy_connections(active.name)
        if connections == 0:
            return 0
        return None

    def tick(self, now: float | None = None) -> rot.Plan:
        """跑一轮决策 + 执行（enabled=false 时只算 plan、不执行）。"""
        now = self.now() if now is None else float(now)
        self._reload_config()
        self._apply_managed_flag()
        # 磁盘满不能阻塞决策：先补写上一轮失败的文件，再做本轮 plan/execute。
        self._flush_pending_disk_writes()
        list_failed = False
        try:
            rows = list(self.lease_manager.list())
        except Exception as exc:  # noqa: BLE001 — 租约源读失败时本轮跳过
            self._record_alert("lease_list_failed", f"读租约列表失败：{exc}")
            rows = []
            list_failed = True
        self._settle_ledgers(rows)
        leases = self._lease_views(rows)
        # 死亡事件先消费：把对应租约的探活失败数抬到“再失败就 lost”，
        # 本轮 plan 就能看到即将失联的 active。
        self._consume_executor_events(now)
        raw_accounts = self._raw_accounts()
        self._resolve_accounts(now, raw_accounts)
        # 分配完再对账一次：已持久化端口若被外部进程占用（宿主 nginx stream 的
        # Xray 入站等），自动映射改派 + 持久化，手动映射只告警。启动首 tick
        # 必跑；之后随映射文件变化/固定间隔复查。放在迁移验证之前：迁移目标
        # 端口不能指向刚被改派掉的端口。
        self._reconcile_port_assignments(now)
        # primary 端口迁移只在它没有 holding 租约时生效（下一次换租约前）；
        # 放在 _resolve_accounts 之后：pending 迁移是本轮才登记时，同一轮就能
        # 下发 relay 策略 + 探活验证，不用干等一个 tick。
        self._activate_pending_migrations(now, rows)
        self._update_bringup_backoff(now, leases)
        accounts, unmapped = self._account_views(now, raw_accounts, rows)
        active = self._pick_active_view(leases)
        # 负载快照先算：可达性判定（探活）和 weight_inputs 共用同一份快照，
        # 容量口径不能与 proxy 权重口径矛盾（L5R2：serviceable=4 而 colab-a
        # 的 weight=0/unreachable=true）。
        backend_load: dict[str, dict[str, Any]] | None = (
            None if list_failed else self._backend_load(now)
        )
        unreachable = self.unreachable_backends(leases, backend_load)
        if unreachable:
            for name in sorted(unreachable):
                upstream = self.proxy_upstreams().get(name) or (PROXY_HOST, 0)
                self._record_alert(
                    "lease_unreachable",
                    f"{name} 端口 {upstream[1]} 探活失败，不计入 serviceable",
                    backend=name,
                    port=upstream[1],
                )
        # 容量口径：以**实际映射到 backend 的启用账号数**为准（不是写死的 4）；
        # serviceable 只算**可达**租约，不可达仍算“缺口”→ min_serving 继续补位。
        # P0-1：近 1h 实际创建条数（按租约存储的 created 统计，重启后仍准）。
        creates_last_hour = self._creates_last_hour(now, rows)
        enabled_accounts = sum(1 for acc in accounts if acc.enabled)
        plan_cfg_for_capacity = (
            self.config if self.config.enabled else replace(self.config, enabled=True)
        )
        self._capacity = {
            "accounts": enabled_accounts,
            "min_serving": rot.effective_min_serving(plan_cfg_for_capacity, enabled_accounts),
            "max_serving": rot.max_serving(enabled_accounts),
            "serviceable": len(rot.serviceable_leases(leases, unreachable)),
            "unreachable": sorted(unreachable),
            # 动态 starts 预算的生效口径（N 变化时本 tick 已重算）。
            "starts_per_account": (
                self._budget_alloc.per_account_starts if self._budget_alloc else 0
            ),
            "starts_total_24h": (
                self._budget_alloc.total_starts_24h if self._budget_alloc else 0
            ),
            # P0-1：全局创建速率熔断的输入（近 1h 实际创建条数 / 上限）。
            "creates_last_hour": creates_last_hour,
            "max_creates_per_hour": int(self.config.max_creates_per_hour or 0),
        }
        # 容量已回到下限 = min_serving_unmet 的根因消失，清掉限频游标；
        # 下次真掉下去要能立即再报，而不是继续被上一次的 900s 窗口压住。
        if self._capacity["serviceable"] >= self._capacity["min_serving"]:
            self._clear_alert_windows("min_serving_unmet")
        # 可达性恢复的后端也清掉自己的 lease_unreachable 游标（按 backend 拆）。
        if self._alert_repeat:
            for key in list(self._alert_repeat):
                if not key.startswith("lease_unreachable:"):
                    continue
                backend = key.split(":", 1)[1]
                if backend not in unreachable:
                    self._clear_alert_windows(key)
        sessions = self._active_sessions(active)
        if list_failed:
            # 租约列表读不到时绝不能按“空列表”决策——plan 会以为没有
            # active 而从零建租约，可能和看不见的现存租约撞号/撞 backend。
            plan = rot.Plan(now=now, reason="lease_list_failed")
        else:
            # dry-run（enabled=false）也要用 enabled=true 的语义算 plan，
            # 否则 plan() 直接返回空动作、看不到“将会发生什么”；
            # 执行与否只由 self.config.enabled 决定，与 plan 用的配置无关。
            plan_cfg = self.config if self.config.enabled else replace(self.config, enabled=True)
            # pool 关闭时返回 None，plan() 会整体跳过 pool 分支。
            plan = rot.plan(
                now,
                plan_cfg,
                accounts,
                leases,
                active_sessions=sessions,
                rescued_leases=self._rescued_leases,
                backend_load=backend_load,
                unreachable_backends=unreachable,
                creates_last_hour=creates_last_hour,
            )
        if not list_failed:
            # 软预算预警复用 alerts：跨阈值只发一次，不阻断分配。
            plan.actions += self._check_budget_warnings(now, accounts)
        self._last_plan = {
            "reason": plan.reason,
            "actions": [type(a).__name__ for a in plan.actions],
            "candidates": plan.candidates,
            "at": now,
        }
        if list_failed or not self.config.enabled:
            # dry-run：只记录 plan、写状态，不动租约、不写 proxy 控制文件。
            self._write_state(now, plan, unmapped, executed=False)
            return plan
        # 死租约先摘 proxy，再执行本轮计划；不依赖后续 load 探测。
        self._prune_dead_proxy_targets(rows, now)
        self._execute(plan, now, {view.id: view for view in leases})
        self._ensure_proxy_target(plan, now)
        # 动态权重在 target 校准之后写：这样刚建好的 pool target 也在本轮
        # 的权重集合里， control 只 bump 一次 generation。
        self._apply_dynamic_weights(now, backend_load)
        # 状态文件里的 active/warm 要反映执行后的现实（刚建的 warm、
        # 刚进 draining 的 active），而不是执行前的 plan 快照。
        try:
            fresh = self._lease_views(list(self.lease_manager.list()))
            plan.active = self._pick_active_view(fresh)
            plan.warm = self._pick_warm_view(fresh)
            plan.pool = rot._pick_pool(fresh)
        except Exception:  # noqa: BLE001 — 刷新失败时保留 plan 快照
            pass
        self._write_state(now, plan, unmapped, executed=True)
        return plan

    def _execute(
        self, plan: rot.Plan, now: float, before: dict[str, rot.LeaseView] | None = None
    ) -> None:
        """执行 plan 里的动作；``before`` 是执行前的租约快照（只用于记“前后状态”）。"""
        before = before or {}
        #: 同一 tick 内一个租约最多 Stop 一次；stopping/终态的直接跳过。
        stopped_ids: set[str] = set()
        for action in plan.actions:
            if isinstance(action, rot.StopLease):
                view = before.get(action.lease_id)
                already_stopping = view is not None and view.status in (
                    rot.STOPPING,
                    rot.STOPPED,
                    rot.FAILED,
                    rot.LOST,
                )
                if action.lease_id in stopped_ids or already_stopping:
                    logger.info(
                        "rotation stop skipped lease_id=%s reason=%s",
                        action.lease_id,
                        "duplicate-in-tick" if action.lease_id in stopped_ids else "already-stopping",
                    )
                    continue
            try:
                self._execute_one(action, plan, now, before)
                if isinstance(action, rot.StopLease):
                    stopped_ids.add(action.lease_id)
            except Exception as exc:  # noqa: BLE001 — 一个 Action 失败不拖垮整轮
                self._record_alert(
                    "action_failed",
                    f"{type(action).__name__} 执行失败：{type(exc).__name__}: {exc}",
                )

    def _record_action(
        self,
        now: float,
        action: Any,
        detail: dict[str, Any],
        before: dict[str, rot.LeaseView],
    ) -> None:
        """执行过的 Action 统一记 INFO（进 rotation.jsonl）+ 进 action_history。"""
        lease_id = str(detail.get("lease_id") or "")
        prev = before.get(lease_id)
        entry = {
            "at": now,
            "action": type(action).__name__,
            "lease_id": lease_id,
            "backend": str(detail.get("backend") or (prev.name if prev else "")),
            "role": str(detail.get("role") or (prev.role if prev else "")),
            "status_before": prev.status if prev else "",
            "status_after": str(detail.get("status_after") or ""),
        }
        self._action_history.append(entry)
        self._action_history = self._action_history[-MAX_ACTION_HISTORY:]
        logger.info(
            "rotation action=%s lease_id=%s backend=%s role=%s status_before=%s status_after=%s",
            entry["action"],
            entry["lease_id"],
            entry["backend"],
            entry["role"],
            entry["status_before"],
            entry["status_after"],
            extra=logging_setup.make_extra(event="rotation_action", **entry),
        )

    def _warn_duplicate_active(
        self, action: rot.StopLease, plan: rot.Plan, before: dict[str, rot.LeaseView]
    ) -> None:
        """plan() 的“重复 active 清理”没有专属 Action 类型，用快照识别：
        被停的不是本轮选中的 active，而它自己也是 role=active。"""
        if plan.active is None or action.lease_id == plan.active.id:
            return
        stopped = before.get(action.lease_id)
        if stopped is None or stopped.role != rot.ROLE_ACTIVE:
            return
        kept = plan.active
        logger.warning(
            "rotation duplicate active cleanup: stop lease_id=%s created=%s status=%s "
            "keep lease_id=%s created=%s status=%s",
            stopped.id,
            stopped.created,
            stopped.status,
            kept.id,
            kept.created,
            kept.status,
        )

    def _budget_block_reason(self, account: str, now: float) -> str:
        """执行 CreateLease 前的预算兜底（P0-2）：预算不足返回原因。

        plan 层已经过滤过预算，但 plan 只是计划：执行时可能已经跨过多轮
        create（同一 tick 多条动作）、账本可能已被别的路径推进，或者手动/
        旧版本 plan 注入了账号。这里按**当前**账本 + 生效预算再卡一次，
        保证池补位 / warm / active 接班都无法绕过 max_starts_24h /
        max_hours_24h / max_hours_7d。
        """
        mapping = self.account_configs.get(account)
        if mapping is None:
            return ""
        budget = self._effective_budget(account, mapping)
        ledger = self._ledgers.setdefault(account, rot.UsageLedger())
        return rot.budget_exhausted_reason(ledger.snapshot(now), budget, self.config) or ""

    def _execute_one(
        self,
        action: Any,
        plan: rot.Plan,
        now: float,
        before: dict[str, rot.LeaseView] | None = None,
    ) -> None:
        mgr = self.lease_manager
        detail: dict[str, Any] = {}
        if isinstance(action, rot.CreateLease):
            blocked = self._budget_block_reason(action.account, now)
            if blocked:
                logger.warning(
                    "rotation create blocked by budget account=%s role=%s reason=%s",
                    action.account,
                    action.role,
                    blocked,
                )
                self._record_alert(
                    "budget_blocked",
                    f"账号 {action.account} 预算不足，拒绝创建 {action.role}：{blocked}",
                    account=action.account,
                )
                return
            rec = mgr.create(
                action.account, name=action.backend, role=action.role, ttl_s=action.ttl_s
            )
            ledger = self._ledgers.setdefault(action.account, rot.UsageLedger())
            ledger.record_start(now)
            detail = {
                "lease_id": rec.get("id"),
                "backend": action.backend,
                "role": action.role,
                "status_after": rec.get("status"),
            }
            if action.role == rot.ROLE_ACTIVE:
                # 从零起的首个租约就是 active：代理目标直接指它。
                self._set_proxy_target(action.backend, now)
            elif action.role == rot.ROLE_POOL:
                # pool 后端加入 targets；**不动** target（active 的指向不变）。
                # 首个 tick 控制文件还没有 target 时用 plan 的 active 补位。
                rotation_target = self._proxy_target
                if not rotation_target and plan.active is not None:
                    rotation_target = self._resolve_proxy_target(
                        plan.active.name, plan.active.account
                    )
                self._add_pool_target(action.backend, now, target=rotation_target)
        elif isinstance(action, rot.MarkDraining):
            # 缩容 pool 成员：先从 targets 摘掉，再标 draining。
            if action.backend in self._proxy_targets and action.backend != self._proxy_target:
                self._remove_pool_target(action.backend, now)
            rec = mgr.mark_draining(action.lease_id)
            detail = {
                "lease_id": action.lease_id,
                "backend": action.backend,
                "status_after": (rec or {}).get("status"),
            }
            if plan.warm is not None:
                # warm 就绪：新连接进 warm，旧连接钉在旧上游自然排空。
                self._set_proxy_target(plan.warm.name, now)
        elif isinstance(action, rot.ClearDraining):
            lease = mgr.find_by_name(action.backend)
            detail = {"backend": action.backend}
            if lease is not None:
                rec = mgr.clear_draining(lease["id"])
                detail.update(lease_id=lease["id"], status_after=(rec or {}).get("status"))
            if plan.active is not None:
                self._set_proxy_target(
                    self._resolve_proxy_target(plan.active.name, plan.active.account), now
                )
        elif isinstance(action, rot.Promote):
            view = (before or {}).get(action.lease_id)
            rec = mgr.promote(action.lease_id)
            detail = {
                "lease_id": action.lease_id,
                "backend": action.backend,
                "role": rot.ROLE_ACTIVE,
                "status_after": (rec or {}).get("status"),
            }
            self._set_proxy_target(action.backend, now)
            # 只有“warm 后继接管”才算 successor 根因消失。pool 成员被提拔成
            # active 是容量接管，不证明 successor 选号/拉起链路恢复；旧实现
            # 无条件清窗，L5R3 02:47:41 的“windows cleared”就是这么把
            # successor_failed 的 900s 窗口重置掉的（02:48:12 又报一条）。
            if view is not None and view.role == rot.ROLE_WARM:
                self._clear_alert_windows("successor_failed", "successor_stuck")
        elif isinstance(action, rot.FallbackRescue):
            # 临期且后继无望：best-effort 抢救工作区，不动租约、不切代理。
            self._rescue_lease(action.lease_id, before or {}, trigger="fallback")
            detail = {"lease_id": action.lease_id, "backend": action.backend}
        elif isinstance(action, rot.StopLease):
            view = (before or {}).get(action.lease_id)
            if view is not None and view.role == rot.ROLE_POOL:
                # pool 成员下线：先摘 targets，再 stop（Idempotent：MarkDraining
                # 已经摘过一次，这里兜底）。
                self._remove_pool_target(view.name, now)
            # Stop 前抢救旧 runtime 上的未提交工作：失败绝不阻塞 Stop。
            self._rescue_before_stop(action.lease_id, before or {})
            rec = mgr.stop(action.lease_id, force_unassign=action.force_unassign, reason="rotation")
            detail = {
                "lease_id": action.lease_id,
                "status_after": (rec or {}).get("status"),
            }
            self._warn_duplicate_active(action, plan, before or {})
        elif isinstance(action, rot.UnassignLease):
            rec = mgr.release_runtime(action.lease_id)
            detail = {
                "lease_id": action.lease_id,
                "status_after": (rec or {}).get("status"),
            }
        elif isinstance(action, rot.Alert):
            self._record_alert(action.kind, action.message)
        else:  # pragma: no cover - plan() 只产出上面这些 Action
            self._record_alert("unknown_action", f"未知 Action：{action!r}")
        self._record_action(now, action, detail, before or {})

    def _rescue_before_stop(self, lease_id: str, before: dict[str, rot.LeaseView]) -> None:
        """Stop 前拉回旧 runtime 工作区（每租约最多一次）。"""
        self._rescue_lease(lease_id, before, trigger="stop")

    def _rescue_lease(
        self, lease_id: str, before: dict[str, rot.LeaseView], *, trigger: str
    ) -> None:
        """best-effort 抢救租约工作区与 Pi 会话文件；失败只记日志，绝不阻塞调用方。

        ``trigger=stop`` 是原有 StopLease 前抢救，``trigger=fallback`` 是临期
        且后继无望时的兜底。两者共用 ``_rescued_leases``（持久化到状态文件）
        去重：同一租约只抢救一次，兜底拉过就不再在 Stop 时重复拉。

        ``pre_stop_rescue`` 自身也应内部容错，这里再包一层：异常、超时、
        提供方缺失都只记救援日志/告警，随后照常 Stop 或进入下一轮 tick。
        数据源键取 ``before`` 里的租约名（backend 名，如 ``colab-c``）。

        每次执行（或明确跳过）都记一条 outcome 到 ``_rescue_outcomes``（随
        ``_write_state`` 持久化到 rotation.json），并写一条 ``rescue_outcome``
        结构化事件进 rotation.jsonl。已抢救过的租约直接返回，不覆盖首次记录。
        """
        if lease_id in self._rescued_leases:
            logger.info(
                "rescue_skip lease_id=%s trigger=%s reason=already-rescued", lease_id, trigger
            )
            return
        # 先占位再调用：失败的租约也不再每 30 秒重试一次昂贵抢救。
        self._rescued_leases.add(lease_id)
        view = before.get(lease_id)
        backend = view.name if view is not None else ""
        now = self.now()
        if not backend:
            logger.info("rescue_skip lease_id=%s trigger=%s reason=no-backend", lease_id, trigger)
            self._record_rescue_outcome(
                lease_id,
                self._rescue_outcome_entry(
                    trigger=trigger, at=now, outcome="skipped", reason="no-backend"
                ),
            )
            return
        if self._pre_stop_rescue is None:
            logger.info(
                "rescue_skip lease_id=%s backend=%s trigger=%s reason=no-rescue-provider",
                lease_id,
                backend,
                trigger,
            )
            self._record_rescue_outcome(
                lease_id,
                self._rescue_outcome_entry(
                    trigger=trigger, at=now, outcome="skipped", reason="no-rescue-provider"
                ),
            )
            return
        try:
            # legacy 租约名（如 colab）靠 view.account 解析到 relay 端口；
            # 抢救内部做解析，控制器只透传（account 为空时传 ""，不猜）。
            summary = self._pre_stop_rescue(lease_id, backend, view.account or "")
        except Exception as exc:  # noqa: BLE001 — 抢救失败绝不能阻塞轮转/Stop
            self._record_alert(
                "rescue_failed",
                f"{trigger} 抢救失败（不阻塞轮转）：lease_id={lease_id} "
                f"backend={backend} {type(exc).__name__}: {exc}",
            )
            self._record_rescue_outcome(
                lease_id,
                self._rescue_outcome_entry(
                    trigger=trigger, at=now, outcome="failed", reason=type(exc).__name__
                ),
            )
            return
        if summary is None:
            logger.info(
                "rescue_skip lease_id=%s backend=%s trigger=%s reason=rescue-returned-none",
                lease_id,
                backend,
                trigger,
            )
            self._record_rescue_outcome(
                lease_id,
                self._rescue_outcome_entry(
                    trigger=trigger, at=now, outcome="skipped", reason="rescue returned None"
                ),
            )
            return
        outcome = _derive_rescue_outcome(summary)
        entry = self._rescue_outcome_entry(
            trigger=trigger, at=now, outcome=outcome, reason=None, summary=summary
        )
        self._record_rescue_outcome(lease_id, entry)
        logger.info(
            "rescue_outcome lease_id=%s trigger=%s outcome=%s dest=%s "
            "pi_sessions_files=%s workspaces_ok=%s workspaces_failed=%s",
            lease_id,
            trigger,
            outcome,
            entry["dest"],
            entry["pi_sessions_files"],
            ",".join(entry["workspaces_ok"]),
            ",".join(entry["workspaces_failed"]),
            extra=logging_setup.make_extra(event="rescue_outcome", lease_id=lease_id, **entry),
        )

    @staticmethod
    def _rescue_outcome_entry(
        *,
        trigger: str,
        at: float,
        outcome: str,
        reason: str | None,
        summary: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """拼一条 rescue_outcomes 记录（见设计 §3.5 的 JSON 结构）。"""
        summary = summary or {}
        return {
            "trigger": trigger,
            "at": float(at),
            "dest": str(summary.get("dest") or ""),
            "outcome": outcome,
            "reason": reason,
            "pi_sessions_files": int(summary.get("pi_sessions_files") or 0),
            "pi_sessions_bytes": int(summary.get("pi_sessions_bytes") or 0),
            "workspaces_ok": [str(x) for x in (summary.get("ok") or [])],
            "workspaces_failed": [str(x) for x in (summary.get("failed") or [])],
            "workspaces_skipped": [str(x) for x in (summary.get("skipped") or [])],
            "cwd_source": str(summary.get("cwd_source") or ""),
        }

    def _record_rescue_outcome(self, lease_id: str, entry: dict[str, Any]) -> None:
        """记一条抢救 outcome；状态文件里只保留最近 20 条（按 at 排序）。"""
        self._rescue_outcomes[str(lease_id)] = entry
        if len(self._rescue_outcomes) > MAX_RESCUE_OUTCOMES:
            ordered = sorted(
                self._rescue_outcomes.items(), key=lambda kv: float(kv[1].get("at") or 0)
            )
            self._rescue_outcomes = dict(ordered[-MAX_RESCUE_OUTCOMES:])

    def _apply_managed_flag(self) -> None:
        """enabled 时让 LeaseManager 停掉旧 maybe_rotate；关闭时恢复回退路径。"""
        try:
            self.lease_manager.rotation_managed = bool(self.config.enabled)
        except Exception:  # noqa: BLE001 — 假 manager 没有该属性时忽略
            pass

    def _write_state(
        self, now: float, plan: rot.Plan, unmapped: list[str], *, executed: bool
    ) -> None:
        def _summary(lease: rot.LeaseView | None) -> dict[str, Any] | None:
            if lease is None:
                return None
            remaining = None
            if lease.expires_at is not None:
                remaining = max(0.0, float(lease.expires_at) - now)
            return {
                "id": lease.id,
                "account": lease.account,
                "backend": lease.name,
                "status": lease.status,
                "role": lease.role,
                "draining": lease.draining,
                "expires_at": lease.expires_at,
                "remaining_s": remaining,
            }

        doc = {
            "version": 1,
            "updated": now,
            "enabled": bool(self.config.enabled),
            "executed": executed,
            "config": {
                "lead_s": self.config.lead_s,
                "window_s": self.config.window_s,
                "drain_timeout_s": self.config.drain_timeout_s,
                "drain_max_s": self.config.drain_max_s,
                "drain_min_remaining_s": self.config.drain_min_remaining_s,
                "unassign_after_s": self.config.unassign_after_s,
                "min_interval_s": self.config.min_interval_s,
                "min_window_s": self.config.min_window_s,
                "budget_safety_factor": self.config.budget_safety_factor,
                "max_creates_per_hour": self.config.max_creates_per_hour,
                "reserved_ports": list(self.config.reserved_ports),
                "pool": asdict(self.config.pool),
            },
            "proxy": {
                "target": self._proxy_target,
                "targets": list(self._proxy_targets),
                "weights": dict(self._proxy_weights),
                "weight_inputs": {
                    name: dict(values) for name, values in self._proxy_weight_inputs.items()
                },
                "mode": self._proxy_mode,
                "generation": self._proxy_generation,
            },
            "capacity": dict(self._capacity),
            # 端口对账（ROOTFIX-PORTFIX）：预留端口 + 最近一次复核结果。
            "reserved_ports": list(self.config.reserved_ports),
            "port_reconcile": dict(self._port_reconcile),
            # 动态 starts 预算：最近一次推导的输入/输出 + 每账号生效额度。
            # N 变化或寿命漂移 >±20% 时在这里看到新的 reason。
            "budget_allocation": (
                self._budget_alloc.as_dict() if self._budget_alloc else None
            ),
            "effective_starts_budget": dict(sorted(self._budget_effective.items())),
            "account_backends": {
                slug: {"backend": ac.backend, "port": ac.port}
                for slug, ac in sorted(self.account_configs.items())
            },
            "account_map_path": str(self.account_map_path),
            "account_migrations": dict(self._account_map.get("migrations") or {}),
            "bringup_backoff": {
                slug: dict(entry) for slug, entry in sorted(self._backoff.items())
            },
            "death_backoff": {
                slug: dict(entry) for slug, entry in sorted(self._death_backoff.items())
            },
            "short_lived_backoff": {
                slug: dict(entry) for slug, entry in sorted(self._short_lived.items())
            },
            "budget_alert_keys": sorted(k for k, on in self._budget_alert_keys.items() if on),
            "alert_repeat": {k: dict(v) for k, v in sorted(self._alert_repeat.items())},
            "alert_suppressed": {
                k: dict(v) for k, v in sorted(self._alert_suppressed.items())
            },
            "executor_events": {
                "path": str(self.executor_events_path()),
                "offset": self._events_offset,
                "inode": self._events_inode,
            },
            "active": _summary(plan.active),
            "warm": _summary(plan.warm),
            "pool": [_summary(lease) for lease in plan.pool],
            "last_plan": self._last_plan,
            "action_history": list(self._action_history),
            "alerts": list(self._alerts),
            "unmapped_accounts": sorted(unmapped),
            "config_warnings": list(self._config_warnings),
            "usage": {
                slug: asdict(ledger.snapshot(now)) for slug, ledger in sorted(self._ledgers.items())
            },
            "usage_detail": {
                slug: ledger.to_dict() for slug, ledger in sorted(self._ledgers.items())
            },
            "settled_leases": sorted(self._settled),
            "rescued_leases": sorted(self._rescued_leases),
            "rescue_outcomes": dict(self._rescue_outcomes),
            "proxy_generation": self._proxy_generation,
            "pending_disk_writes": len(self._pending_disk_writes),
        }
        self._state = doc
        self._write_json_deferred(self.state_path, doc, "rotation state")

    def snapshot(self) -> dict[str, Any]:
        """最近一次 tick 的状态（admin overview / UI 读它，不另起状态源）。"""
        if self._state is not None:
            snap = dict(self._state)
            # 待重试数/告警取实时值：写盘失败与水文字段的 alert 发生在
            # doc 组装之后，不能用落盘时的旧快照盖掉。
            snap["pending_disk_writes"] = len(self._pending_disk_writes)
            snap["alerts"] = list(self._alerts)
            return snap
        return {
            "version": 1,
            "updated": self.now(),
            "enabled": bool(self.config.enabled),
            "executed": False,
            "config": {
                "lead_s": self.config.lead_s,
                "window_s": self.config.window_s,
                "drain_timeout_s": self.config.drain_timeout_s,
                "drain_max_s": self.config.drain_max_s,
                "drain_min_remaining_s": self.config.drain_min_remaining_s,
                "unassign_after_s": self.config.unassign_after_s,
                "min_interval_s": self.config.min_interval_s,
                "min_window_s": self.config.min_window_s,
                "budget_safety_factor": self.config.budget_safety_factor,
                "max_creates_per_hour": self.config.max_creates_per_hour,
                "reserved_ports": list(self.config.reserved_ports),
                "pool": asdict(self.config.pool),
            },
            "proxy": {
                "target": self._proxy_target,
                "targets": list(self._proxy_targets),
                "weights": dict(self._proxy_weights),
                "weight_inputs": {
                    name: dict(values) for name, values in self._proxy_weight_inputs.items()
                },
                "mode": self._proxy_mode,
                "generation": self._proxy_generation,
            },
            "active": None,
            "warm": None,
            "pool": [],
            "last_plan": self._last_plan,
            "action_history": list(self._action_history),
            "alerts": list(self._alerts),
            "unmapped_accounts": [],
            "config_warnings": list(self._config_warnings),
            "budget_allocation": (
                self._budget_alloc.as_dict() if self._budget_alloc else None
            ),
            "effective_starts_budget": dict(sorted(self._budget_effective.items())),
            "usage": {},
            "usage_detail": {},
            "settled_leases": sorted(self._settled),
            "rescued_leases": sorted(self._rescued_leases),
            "rescue_outcomes": dict(self._rescue_outcomes),
            "proxy_generation": self._proxy_generation,
            "pending_disk_writes": len(self._pending_disk_writes),
        }

    # —— 后台线程 ——

    def start(self) -> None:
        """启动后台 tick 线程（默认 30s 一轮，与 lease monitor 同频）。"""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop.clear()
        self._apply_managed_flag()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="rotation-controller")
        self._thread.start()
        logger.info(
            "rotation controller started enabled=%s lead_s=%s drain_timeout_s=%s "
            "drain_max_s=%s drain_min_remaining_s=%s",
            self.config.enabled,
            self.config.lead_s,
            self.config.drain_timeout_s,
            self.config.drain_max_s,
            self.config.drain_min_remaining_s,
        )

    def _loop(self) -> None:
        # plan 仍按 tick_interval_s（默认 30s）；两次 tick 之间只跑轻量的
        # 死亡事件消费，消费到就唤醒探活——死亡确认才能进秒级。
        interval = max(1.0, float(self.tick_interval_s))
        step = max(0.1, min(EXECUTOR_EVENTS_WATCH_INTERVAL_S, interval))
        next_tick = self.now() + interval
        while not self._stop.is_set():
            now = self.now()
            if now >= next_tick:
                try:
                    self.tick(now)
                except Exception as exc:  # noqa: BLE001 — 控制器异常不能杀掉线程
                    self._record_alert("tick_failed", f"rotation tick 失败：{exc}")
                next_tick = self.now() + interval
                continue
            try:
                self._consume_executor_events(now)
            except Exception as exc:  # noqa: BLE001 — 事件消费失败不能杀掉线程
                logger.warning("executor event watch failed error=%s", exc)
            self._stop.wait(min(step, max(0.1, next_tick - self.now())))

    def stop(self) -> None:
        """停后台线程；租约本身不动，回退路径由 _apply_managed_flag 恢复。"""
        self._stop.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=5.0)
        try:
            self.lease_manager.rotation_managed = False
        except Exception:  # noqa: BLE001 — 假 manager 没有该属性时忽略
            pass
        logger.info("rotation controller stopped")
