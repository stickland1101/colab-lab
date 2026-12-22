#!/usr/bin/env python3
"""Kaggle 批处理 kernel 的租约控制器（P1-S4A）。

把「Kaggle batch kernel」建模成与 ``executor_lease`` 同形态的租约实体：

    push（bootstrap 凭一次性 nonce 向控制面领取 relay 配置）
      → status 轮询 queued/running/complete/error
      → 12h 会话上限、11h 主动排空（停新会话 → 等空 → 删 kernel）
      → kernel 死亡（error/complete/REGISTER 超时）按预算接班
      → 发布与 colab-lease.json 同 schema 的 kaggle-lease.json

设计约束：

* 只用标准库；Kaggle CLI / claim 签发 / 时钟全部可注入，测试完全离线。
* Kaggle API token 只在进程内从 staging 路径读，**不打印、不落盘、不进 argv / 日志**。
* nonce 明文只经 ``KernelNonceChannel`` 的 env / secrets 通道交付 kernel；不写 kernel
  代码、不写 ``kernel-metadata.json``、不写 dataset、不进日志与租约文件。
* relay token 完全不经过本控制器：bootstrap 凭 nonce 向控制面领取，只进 ``bridge
  serve`` 子进程环境。
* starts 预算按账号、按 UTC 日计数；默认无上限（0=不限制），由复用
  ``supply_policy.record_death`` 的短线熔断器（120→600→1800→7200s）保护，
  状态文件跨重启持久。

用法::

    python3 harness/kaggle_lease.py status
    python3 harness/kaggle_lease.py tick
    python3 harness/kaggle_lease.py run --interval 60
    python3 harness/kaggle_lease.py smoke-list --account balsercamps
    python3 harness/kaggle_lease.py stop --id balsercamps/bridge-kaggle-...
"""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile
from concurrent import futures
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Iterable

HARNESS_DIR = Path(__file__).resolve().parent
if str(HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(HARNESS_DIR))

import claim  # noqa: E402
import config  # noqa: E402
import disk_guard as dg  # noqa: E402
import kaggle_slot_backends  # noqa: E402
import provider_status as pstatus  # noqa: E402
import sentinel  # noqa: E402
import survival_log  # noqa: E402

# —— 常量 ——

#: 租约状态（与 bridge ColabLease 口径一致：active/starting 才算活；lost 是终态）。
LEASE_STARTING = "starting"
LEASE_ACTIVE = "active"
LEASE_STOPPED = "stopped"
LEASE_LOST = "lost"
LIVE_STATUSES = (LEASE_STARTING, LEASE_ACTIVE)
TERMINAL_STATUSES = (LEASE_STOPPED, LEASE_LOST)
#: 账号级接班覆盖的证据条数上限（写进租约的 ``successor_covering``，只作审计面）：
#: 账号同时 live 十几台时不该把整张租约表塞进每一行退役记录。
_COVERAGE_EVIDENCE_LIMIT = 12

#: 会话上限 12h；11h 主动排空（留 1h 给在跑会话收尾）。
SESSION_MAX_S = 12 * 3600
DRAIN_AT_S = 11 * 3600
DEFAULT_DRAIN_GRACE_S = 300
#: 首次观测到 RUNNING 后多久还没 REGISTER 上判超时（2026-12-05 队列耐心修复：1800=30min）。
DEFAULT_REGISTER_TIMEOUT_S = 1800
#: QUEUED 超过该时长判排队超时（2026-12-08 attempt4：28800=8h；平台 batch CPU 准入是随机彩票，
#: 重推会清零排队位置，故覆盖已观测的 21528s 碰撞并保留 1h 余量）。
DEFAULT_QUEUE_TIMEOUT_S = 28800
#: ``api.status`` 持续抛错多久才按 status_error 退休（秒）。
#: 2026-12-13 修复：原先只累计 ``probe_failures`` 就 return，槽位会永久卡死
#: （slot3 实测 pf=243、永不 retire、永不 successor）。阈值取 7200=2h：
#: 4×``register_timeout_s``(1800)、仍只有 ``queue_timeout_s``(28800) 的 1/4；
#: 远长于 Kaggle status 接口的历史抖动窗口（分钟级），误 retire 会烧一次
#: successor push（starts 预算），故宁保守、不做单次/短时判死。
DEFAULT_STATUS_ERROR_TIMEOUT_S = 7200
#: 连续 status 失败次数下限，和 ``status_error_timeout_s`` 双条件同时满足才退休：
#: 轮询稀疏（poll_s 调大）时不会被少量失败次数骗过去。
DEFAULT_STATUS_ERROR_MIN_FAILURES = 15
#: 接班退避：首次立即试，失败后 base 起翻倍，封顶 max。
DEFAULT_SUCCESSOR_BACKOFF_S = 30
DEFAULT_SUCCESSOR_BACKOFF_MAX_S = 600
#: 接班目标延迟（tick 间隔 + push 预算须落在此值内）。
DEFAULT_SUCCESSOR_TARGET_S = 300
#: 后继提前推送 lead time（2026-12-15 改口径：以 **drain_at** 为锚）。
#: 上一版（12-13/14）锚在 ``expires_at`` 且下限 6h，但生产这一批（12-15 09:00 扫描）：
#: 06:25 drain 的批次 successors 只在 05:07–05:31 被 push（lead≈0.9h，queue 167–191min），
#: 原因三条：
#:   1) 5 槽 live 占满 max_concurrent → ``_start_lead_successors`` 的 live 门直接
#:      ``at_max_concurrent`` 告警，直到前代 drain/退休才腾出票 → lead 被吞成 0；
#:   2) 锚在 ``expires_at`` 而真正离场是 ``drain_at``（早 session_max-drain_at=1h），
#:      窗口多算了 1h；
#:   3) 5 槽若同 tick 触发 lead 推送会没有 pushed stagger → 同 started/同 expires，
#:      下一轮继续整批。
#: 2026-12-18 PLAN 对账：successor lead 目标 **5.2h**（18720s），锚仍在
#: ``drain_at``；``lead = max(下限 5.2h, 近 7 天实测 queue_latency p95 + margin)``。
SUCCESSOR_LEAD_MIN_S = int(5.2 * 3600)
DEFAULT_SUCCESSOR_LEAD_S = SUCCESSOR_LEAD_MIN_S
#: lead 自适应余量（秒）：实测 queue p95 + 该余量 才是自适应 lead（默认 1h）。
DEFAULT_SUCCESSOR_LEAD_MARGIN_S = 3600
#: 是否按实测 queue 数据自适应 lead（下限仍是 SUCCESSOR_LEAD_MIN_S）。
DEFAULT_SUCCESSOR_LEAD_ADAPTIVE = True
#: 同槽 lead 缺口告警的抑制窗口（秒）：同一 active 槽每小时最多一条 alert。
DEFAULT_SUCCESSOR_LEAD_ALERT_S = 3600
#: 告警视野（秒）：``drain_at - now < 5.2h`` 且同槽没有 starting/live 后继 → 告警，
#: 并在状态文件里显式标 ``lead_short``（可判、可扫描）。
DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S = SUCCESSOR_LEAD_MIN_S
#: 同类 lead 交接（提前 drain 无会话空闲槽腾票）：仅在 ``proactive_reclaim`` 开启
#: 且该槽**无会话**时生效（健康租约默认不回收的语义不变：proactive_reclaim 默认
#: False 时此开关无效，只保留 at_max_concurrent 告警）。
DEFAULT_SUCCESSOR_LEAD_HANDOVER = True
#: 5 槽 pushed 全局提交间隔硬底（秒）：相邻两次 kernel 提交必须间隔 >= 4h，
#: 等价于“滚动 4h 内至多提交 1 台”（PLAN 行 61「提交 <=1 台/4h」口径）。
#: 2026-12-18 二次修正（KAGGLE-SHAPING-PUSHGAP）：此前 30min 硬底 + 3.4h/3.18h
#: 相位在滚动 4h 内会出现 2 次提交；改为 4h 后有效提交间隔
#: ``max(相位, 4h) = 4h``，72h 仿真 min online=3、空窗 0、同 tick 替换<=1、
#: 滚动 4h 提交<=1。取舍：4h 硬底优先于“5 槽全轮转”；相位仍保留
#: ``(12h+queue_est)/5`` 审计口径（3.4h/3.18h），但被 4h 硬底托住后有效间距为
#: 4h，queue≈3.9h 场景只轮转 4/5 槽（槽 4 作为备用槽不被 lead_reserved 饿死，
#: 需要补位时可启用），online 仍恒为 3。仅在 stagger_enabled 且多槽账号生效。
DEFAULT_STAGGER_MIN_PUSH_GAP_S = 4 * 3600
#: 相位间隔额外下限（秒）：0 表示不另设门槛，相位基数仍由生命周期/槽数导出；
#: 实际提交间距由 ``max(相位 interval, DEFAULT_STAGGER_MIN_PUSH_GAP_S=4h)``
#: 统一托底（见上），无需也不应再单独把相位下限抬到 4h。
DEFAULT_STAGGER_MIN_INTERVAL_S = 0
#: queue_latency 样本只收**已完成排队**（观测到 RUNNING/ACTIVE）的租约：
#: 仍在排队的租约每个 tick 都把 elapsed 写进 queue_latency_s，那是删失下界
#: 而非实测排队时长；排队超时退休的样本被 28800s 截断、真实值未知。两者进
#: 入 p50/p95 会把 queue_est 与自适应 lead 系统性低估（2026-12-15 审计）。
#: queue_latency 自适应样本窗口（秒）与最少样本数：样本不足时只用配置值。
QUEUE_LATENCY_SAMPLE_WINDOW_S = 7 * 24 * 3600
QUEUE_LATENCY_MIN_SAMPLES = 3
#: 每 tick 最多提前推几个 successor：提前推送会 push kernel（烧 starts 预算），
#: 一次 tick 只推一个，避免同 tick 多槽集中 push 造成创建风暴。
MAX_LEAD_SUCCESSOR_PUSHES_PER_TICK = 1

# —— 五槽相位错峰（2026-12-14，根治羊群同步）——
#
# 现象（控制面 kaggle-lease-state.json + 本文件 _ensure_pool/_start_successors）：
# 单账号 balsercamps 五槽、max_concurrent=5（含 QUEUED）。_ensure_pool 在同一 tick
# 补齐所有空槽、successor 由 clustered drain 触发，全程无相位/抖动：12-14 整批
# 13:00–13:50 提交 → 18:00–18:25 整批启动（queue 4.58–5.01h；近 7 天 p50=4.54h,
# n=79）→ 11h 后整批 drain → 整批退休 → 整批提交，queue≈5h 把接班 lead 压成 0，
# 集群在 5 台 / 0 台之间做方波（物理均值 5×12/(12+5)≈3.5，整批模式把它做成 5/0）。
#
# 修法：每槽目标相位间隔 = (session_max_s + queue_est) / max_concurrent
# （12h + 5h)/5 = 3.4h；同账号相邻两次提交至少间隔一个相位，槽位相位按槽号错开，
# 于是启动/drain/提交/接班全部错峰，稳态在线 11h/3.4h≈3.2 台（min≥3）。
DEFAULT_STAGGER_ENABLED = True
#: 无实测 queue 样本（或样本 < STAGGER_QUEUE_EST_MIN_SAMPLES）时的保守默认：
#: 实测 p50 4.54h、本批 4.58–5.01h → 取整上界 5h（宁可把相位拉宽，不再挤成一批）。
DEFAULT_STAGGER_QUEUE_EST_S = 5 * 3600
#: queue_est 滚动 p50 的最少样本数：不足则用保守默认（detail.source=default）。
STAGGER_QUEUE_EST_MIN_SAMPLES = 3
#: queue_est 滚动窗口（秒）：与 lead 自适应同口径（近 7 天实测 queue_latency）。
STAGGER_QUEUE_EST_WINDOW_S = QUEUE_LATENCY_SAMPLE_WINDOW_S
#: 冷启动（账号池全空且无排队）默认仍按相位逐个补，不整批；
#: 只有显式开启 ``stagger_cold_start_batch``（env/账号文件）才允许整批提交，
#: 且必然打 ``stagger_cold_start_batch`` 日志——禁止静默整批。
DEFAULT_STAGGER_COLD_START_BATCH = False
#: 存量同步批 desync：开启后只对「无会话的空闲槽」提前 drain（逐步、一次一个），
#: 有会话的槽绝不动（见 ``_desync_synchronized_slots``）。
DEFAULT_STAGGER_DESYNC = True
#: 提前 drain 的窗口（秒）：默认一个相位（≈3.4h），即每相位最多提前排空一个空闲槽。
DEFAULT_STAGGER_DESYNC_WINDOW_S = 0
#: 相位门与「接班覆盖」的仲裁（2026-12-14 合并 lane 实证）：错峰只允许在
#: **不危及 lead / 覆盖**的前提下延迟。当一次提交正处于 lead 窗口（前代
#: ``expires - lead`` 之内）时，若「等到相位允许时刻``next_at``才提交」会让
#: 后继最早 ready 时刻 ``next_at + queue_est`` 晚于 ``expires - margin``，
#: 相位门必须放行（reason=expiry_override），否则 queue 会把 lead 吃掉，
#: 前代到期时后继仍在排队 → active 数为 0 的空窗（48h sim 复现）。
#: 关掉该开关即回到「相位优先」的旧语义（stagger 单支行为），便于回滚对照。
DEFAULT_STAGGER_EXPIRY_OVERRIDE = True
#: stagger_wait 审计日志的同键抑制窗口（秒）：被相位挡住的 tick 会持续发生，
#: 不抑制会每 60s 刷一行；每 30min 一条足够扫描/人工核对。
STAGGER_WAIT_LOG_INTERVAL_S = 1800  # 0 → 自动取一个相位
DEFAULT_POLL_S = 60.0
DEFAULT_DATASET_READY_TIMEOUT_S = 300
DEFAULT_DATASET_READY_POLL_S = 10.0
#: dataset 就绪到 kernel push 之间的平台传播沉降窗口（秒，10–30s）。
DEFAULT_DATASET_SETTLE_S = 15.0
#: nonce dataset 里 claim 文件的固定名字（kernel 侧 glob 为 /kaggle/input/*/bridge-claim.json）。
DATASET_CLAIM_FILE = "bridge-claim.json"
#: 首次 RUNNING 后延迟删除 nonce dataset 的兜底宽限（秒）：正常路径在 claim 被消费后
#: 立即删除；控制器重启丢失内存 nonce 或 claim 始终未消费时，至少保留 2700s（> bootstrap
#: 1800s 等待上限 + 余量），避免在挂载/领取完成前把 dataset 删掉（2026-12-07 竞态修复）。
DEFAULT_NONCE_DATASET_DELETE_GRACE_S = 2700
#: 每账号每日 starts 上限；0=不限制（默认），由短线熔断器接管。
DEFAULT_MAX_STARTS_PER_DAY = 0
#: 0=不限制时 balance/remaining 的展示哨兵（远大于任何真实配额）。
UNLIMITED_STARTS_REMAINING = 1_000_000_000
#: Kaggle kernel 单个 batch 会话硬上限（秒）。
KAGGLE_MAX_TIMEOUT_S = 12 * 3600

DEFAULT_ACCOUNTS_FILE = HARNESS_DIR / "kaggle-accounts.json"
DEFAULT_BOOTSTRAP = HARNESS_DIR.parent / "kaggle" / "bootstrap.py"
DEFAULT_CLAIM_URL = "https://colab.uglycat.cc/v1/executor/claim"
DEFAULT_CLAIM_BACKEND = "kaggle"
#: claim nonce TTL：队列 28800 + 注册 1800 + 余量 1800 = 32400（2026-12-08 attempt4）。
DEFAULT_CLAIM_TTL_S = 32400
#: PLAN 2026-12-18：在线目标 3 台 + 2 槽接班（3 online + 2 successor slots）
#: = 总并发票数 5（Kaggle batch CPU 并发上限，含 QUEUED）。
DEFAULT_ONLINE_TARGET = 3
DEFAULT_SUCCESSOR_SLOTS = 2
DEFAULT_MAX_CONCURRENT = DEFAULT_ONLINE_TARGET + DEFAULT_SUCCESSOR_SLOTS
NONCE_DATASET_PREFIX = "bridge-nonce-"
#: 每次启动使用唯一 nonce dataset slug，避免多代 kernel 复用同一 slot 的 dataset ref
#: （固定 slug 会让退役时的 datasets delete 波及仍在排队的同 slug 前代 kernel）。
DEFAULT_UNIQUE_NONCE_DATASET = True
DEFAULT_LEASE_FILE = "~/.config/bridge/kaggle-lease.json"
#: relay /v1/health 探针（健康口径的唯一依据，见 relay_health_probe）。
#: relay 与控制面同 host 网络，探本机回环口；超时短，每 tick 每 ACTIVE 槽一次。
DEFAULT_HEALTH_PROBE_TIMEOUT_S = 3.0
#: 变为 ACTIVE 后的探针宽限（秒）：宽限内发布 health_ok=None（未知），避免
#: bootstrap/REGISTER 还没挂上 relay 时把"刚开始"误记成不健康（刷 False）。
DEFAULT_HEALTH_PROBE_GRACE_S = 60
#: relay 后端在本机监听的地址（relay/执行端隧道都走 host 网络回环）。
HEALTH_PROBE_HOST = "127.0.0.1"
#: relay-backends 模板目录：backend 名 → listen.backend 端口的唯一来源（只读）。
RELAY_BACKENDS_DIR = HARNESS_DIR / "relay-backends"
STATE_FILENAME = "kaggle-lease-state.json"
BUDGET_FILENAME = "kaggle-lease-budget.json"
STORE_VERSION = 1

#: 状态词解析顺序：先判运行/排队，再判终态，避免日志里的词误判。
_STATUS_TOKENS = (
    ("running", "running"),
    ("queued", "queued"),
    ("complete", "complete"),
    ("error", "error"),
    ("cancelled", "canceled"),
    ("canceled", "canceled"),
    ("failed", "failed"),
)
_SECRET_ENV_HINTS = ("KAGGLE_KEY", "KAGGLE_USERNAME", "BRIDGE_CLAIM_NONCE", "BRIDGE_TOKEN")
_TOKEN_SHAPED_RE = re.compile(r"(?<![A-Za-z0-9])[A-Za-z0-9_-]{32,}(?![A-Za-z0-9])")
_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")


def _log(msg: str) -> None:
    print(f"[kaggle-lease {time.strftime('%H:%M:%S')}] {msg}", file=sys.stderr, flush=True)


def _alert(msg: str) -> None:
    """ALERT 级日志（stderr 带 ALERT 前缀 + 结构化字段）。

    本模块只用标准库、不引入 logging；keeper/扫描按 ``ALERT`` 前缀抓取。
    调用方负责抑制重复（同槽每小时一条），这里不做去重。
    """
    print(f"[kaggle-lease {time.strftime('%H:%M:%S')}] ALERT {msg}", file=sys.stderr, flush=True)


def _redact(text: Any, *secrets: str) -> str:
    """把已知秘密和长 token 形字符串从文本里抹掉。"""
    out = str(text)
    for secret in secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return _TOKEN_SHAPED_RE.sub("<redacted-token>", out)


def _redact_bytes(data: bytes, *secrets: str) -> str:
    """把 Kaggle 输出按文本读取并在最终落盘前脱敏。"""
    return _redact(data.decode("utf-8", errors="replace"), *secrets)


def _missing_path_suffix(exc: BaseException) -> str:
    """缺文件异常附带的绝对路径（日志里不能只剩异常类型）。

    ``FileNotFoundError.filename`` 由 ``open``/``subprocess`` 等填好；自己抛的
    bootstrap 错误也必须用 ``(errno, msg, filename)`` 构造，保证这里取得到。
    """
    if not isinstance(exc, FileNotFoundError):
        return ""
    name = getattr(exc, "filename", None)
    return f" path={name}" if name else ""


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_float(value: Any, default: float = 0.0) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _env_flag_opt(name: str) -> bool | None:
    """读三态环境开关：未设置/非法 → ``None``（交给自动判定）。"""
    raw = str(os.environ.get(name) or "").strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    return None


def _as_bool_loose(value: Any, default: bool = False) -> bool:
    """宽松布尔解析（配置/环境）：“false”/“0” 等字符串按 False，不误判为 True。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        raw = value.strip().lower()
        if raw in ("1", "true", "yes", "on"):
            return True
        if raw in ("0", "false", "no", "off", ""):
            return False
    return default


def clamp_successor_lead_s(value: Any, *, minimum: int = SUCCESSOR_LEAD_MIN_S) -> int:
    """lead time 夹取：非数值/<=0 → 默认 5.2h；低于下限 → 下限。

    反向保护：配置写小了（例如历史 4h/1h）也不会退回到
    “退休后才 push”的行为（drain 前 ≥5.2h 是硬底线）。
    """
    try:
        out = int(float(value))
    except (TypeError, ValueError):
        out = DEFAULT_SUCCESSOR_LEAD_S
    if out <= 0:
        out = DEFAULT_SUCCESSOR_LEAD_S
    return max(int(minimum), out)


def queue_latency_p95(samples: Iterable[Any]) -> float | None:
    """queue_latency 的 p95（秒）；空/全非法返回 None。"""
    vals = sorted(
        v
        for v in (_as_float(x, -1.0) for x in samples)
        if math.isfinite(v) and v > 0
    )
    if not vals:
        return None
    idx = max(0, min(len(vals) - 1, math.ceil(0.95 * len(vals)) - 1))
    return vals[idx]


def adaptive_successor_lead_s(
    base_s: Any,
    samples: Iterable[Any],
    *,
    margin_s: float = DEFAULT_SUCCESSOR_LEAD_MARGIN_S,
    minimum_s: int = SUCCESSOR_LEAD_MIN_S,
    min_samples: int = QUEUE_LATENCY_MIN_SAMPLES,
) -> tuple[int, dict[str, Any]]:
    """lead = max(配置值, 下限, queue p95 + margin)；样本不足只用配置值/下限。

    锚点是 ``drain_at``（不是 ``expires_at``）：lead 是「离场前多久必须 push」的
    提前量，调用方按 ``drain_at - now <= lead`` 判定。默认 margin=1h，
    queue p95≈3h → lead=5.2h（要求：drain 前 ≥5.2h push）。

    返回 ``(lead_s, detail)``，detail 供状态文件/报告核对（含 p95 与样本数）。
    """
    base = clamp_successor_lead_s(base_s, minimum=minimum_s)
    vals = [v for v in (_as_float(x, -1.0) for x in samples) if math.isfinite(v) and v > 0]
    p95 = queue_latency_p95(vals)
    detail: dict[str, Any] = {
        "configured_s": int(base),
        "min_s": int(minimum_s),
        "margin_s": int(max(0.0, float(margin_s))),
        "samples": len(vals),
        "p95_s": None if p95 is None else round(p95, 1),
        "adaptive": False,
        "source": "config",
    }
    if p95 is None or len(vals) < max(1, int(min_samples)):
        return base, detail
    adaptive_lead = int(math.ceil(p95 + max(0.0, float(margin_s))))
    lead = max(base, int(minimum_s), adaptive_lead)
    # source 说明“这一 tick 真正起作用的约束”：p95 没超过配置/下限时不虚报自适应。
    detail.update(
        {
            "adaptive": True,
            "source": "queue_p95" if adaptive_lead > max(base, int(minimum_s)) else "config",
        }
    )
    return lead, detail


def queue_latency_p50(samples: Iterable[Any]) -> float | None:
    """queue_latency 的 p50（秒）；空/全非法返回 None。

    相位错峰用 p50 而不是 p95：stagger 的相位宽度是「典型排队」尺度，
    用 p95 会把相位拉宽到接近 queue_timeout，反而降低有效并发。
    """
    vals = sorted(
        v for v in (_as_float(x, -1.0) for x in samples) if math.isfinite(v) and v > 0
    )
    if not vals:
        return None
    mid = len(vals) // 2
    if len(vals) % 2:
        return vals[mid]
    return (vals[mid - 1] + vals[mid]) / 2.0


def rolling_queue_est(
    samples: Iterable[Any],
    *,
    default_s: int = DEFAULT_STAGGER_QUEUE_EST_S,
    min_samples: int = STAGGER_QUEUE_EST_MIN_SAMPLES,
) -> tuple[int, dict[str, Any]]:
    """queue_est = 实测滚动 p50（样本不足 → 保守默认 5h，并在 detail 里注明）。

    返回 ``(queue_est_s, detail)``；detail 供状态文件/报告核对（不写死常量）。
    调用方负责把样本限制在 ``STAGGER_QUEUE_EST_WINDOW_S`` 滚动窗口内。
    """
    vals = [v for v in (_as_float(x, -1.0) for x in samples) if math.isfinite(v) and v > 0]
    p50 = queue_latency_p50(vals)
    default = max(1, int(default_s))
    if p50 is None or len(vals) < max(1, int(min_samples)):
        return default, {
            "value_s": int(default),
            "source": "default",
            "samples": len(vals),
            "min_samples": int(min_samples),
            "p50_s": None if p50 is None else round(p50, 1),
        }
    return int(round(p50)), {
        "value_s": int(round(p50)),
        "source": "state_p50",
        "samples": len(vals),
        "min_samples": int(min_samples),
        "p50_s": round(p50, 1),
    }


def stagger_interval_s(max_concurrent: Any, session_max_s: Any, queue_est_s: Any) -> float:
    """每槽目标相位间隔 = max((session_max_s + queue_est) / max_concurrent, 下限)。

    2026-12-18 冲突修正：5 槽 queue≈5h 时相位 = (12h+5h)/5 = 3.4h (<3h40m)，
    稳态 active 均值 = 11h/3.4h ≈ 3.2、min>=3；4h 整形硬底会让均值上限
    跌到 2.75，已移除（``DEFAULT_STAGGER_MIN_INTERVAL_S=0``）。
    """
    slots = max(1, _as_int(max_concurrent, 1))
    cycle = max(1.0, _as_float(session_max_s, float(SESSION_MAX_S))) + max(
        0.0, _as_float(queue_est_s, 0.0)
    )
    return max(float(DEFAULT_STAGGER_MIN_INTERVAL_S), cycle / slots)


def utc_day(now: float) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(now))


def parse_kernel_status(text: str) -> str:
    """把 `kaggle kernels status` 的文本归一到 5 个状态词。"""
    low = (text or "").lower()
    for token, status in _STATUS_TOKENS:
        if re.search(r"\b" + token + r"\b", low):
            return status
    return "unknown"


def parse_dataset_status(text: Any) -> str:
    """把 `kaggle datasets status` 输出归一为 ready/failed/deleted/processing/unknown。

    Kaggle CLI 返回 DatabundleVersionStatus 的小写名（ready、failed、
    blobs_received、reprocessing 等）；只认状态词，不回显任何凭据或原文。
    """
    low = str(text or "").lower()
    match = re.search(r"\b(failed|error|deleted)\b", low)
    if match:
        return "failed" if match.group(1) in ("failed", "error") else "deleted"
    if re.search(r"\bready\b", low):
        return "ready"
    if re.search(r"\b(complete|completed|succeeded|success)\b", low):
        return "ready"
    if re.search(
        r"\b(not_yet_persisted|blobs_received|blobs_decompressed|blobs_copied_to_sds"
        r"|individual_blobs_compressed|reprocessing|processing|pending|queued|in_progress)\b",
        low,
    ):
        return "processing"
    return "unknown"


def dataset_file_listed(text: Any, filename: str) -> bool:
    """判断 `kaggle datasets files` 输出里是否出现指定文件名（只匹配完整文件名）。

    Kaggle CLI 的清单行形如 ``owner/slug/bridge-claim.json,...``；按 basename 边界
    匹配，避免把 ``bridge-claim.json.bak`` 之类误判为就绪。不回显清单内容。
    """
    name = str(filename or "").strip().lower()
    if not name:
        return False
    low = str(text or "").lower()
    pattern = r"(?<![a-z0-9._-])" + re.escape(name) + r"(?![a-z0-9._-])"
    return re.search(pattern, low) is not None


def parse_claim_nonce(payload: bytes | str) -> str:
    """从远端 ``bridge-claim.json`` 字节里取出 nonce，供新旧版本比对。

    只返回身份字符串；调用方只比较相等性、只记录 match 布尔值，绝不回显明文。
    内容缺失/损坏时返回空串（按未就绪处理，不误判为旧版本已刷新）。

    不校验字段集合（与 ``kaggle/bootstrap.py::read_claim_dataset`` 的严格契约不同）：
    这里只用于“文件里的 nonce 是否已刷成本租约”，对可选 ``register_name`` 等
    额外字段天然宽容，因此不需要随 claim 文档契约变动。
    """
    text = payload.decode("utf-8", errors="replace") if isinstance(payload, bytes) else str(payload or "")
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return ""
    if not isinstance(data, dict):
        return ""
    return str(data.get("nonce") or "")


# —— 配置 ——


@dataclass
class KaggleAccount:
    slug: str
    username: str = ""
    token_file: str = ""
    enabled: bool = True
    max_starts_per_day: int = DEFAULT_MAX_STARTS_PER_DAY
    max_concurrent: int = DEFAULT_MAX_CONCURRENT
    note: str = ""

    @property
    def owner(self) -> str:
        return self.username or self.slug


@dataclass
class KaggleLeaseConfig:
    name: str = "kaggle"
    session_max_s: int = SESSION_MAX_S
    drain_at_s: int = DRAIN_AT_S
    drain_grace_s: int = DEFAULT_DRAIN_GRACE_S
    #: 主动回收开关（默认 OFF）：关闭时不做提前 drain/desync（健康租约跑到
    #: session_max 自然到期或上游回收）；显式 true（账号配置/lease 节或 env
    #: KAGGLE_PROACTIVE_RECLAIM=1）恢复旧的 drain/retire 行为。
    proactive_reclaim: bool = field(
        default_factory=lambda: bool(_env_flag_opt("KAGGLE_PROACTIVE_RECLAIM") or False)
    )
    register_timeout_s: int = DEFAULT_REGISTER_TIMEOUT_S
    queue_timeout_s: int = DEFAULT_QUEUE_TIMEOUT_S
    status_error_timeout_s: int = DEFAULT_STATUS_ERROR_TIMEOUT_S
    status_error_min_failures: int = DEFAULT_STATUS_ERROR_MIN_FAILURES
    successor_backoff_s: int = DEFAULT_SUCCESSOR_BACKOFF_S
    successor_backoff_max_s: int = DEFAULT_SUCCESSOR_BACKOFF_MAX_S
    successor_target_s: int = DEFAULT_SUCCESSOR_TARGET_S
    #: 后继提前推送 lead time（秒）。< SUCCESSOR_LEAD_MIN_S 时按下限（5.2h）执行。
    #: 锚点 = 前代 ``drain_at``（见 :meth:`_lead_anchor_at`）。
    successor_lead_s: int = DEFAULT_SUCCESSOR_LEAD_S
    successor_lead_min_s: int = SUCCESSOR_LEAD_MIN_S
    #: 自适应：lead = max(配置值, 下限, 近期 queue_latency p95 + margin)。
    successor_lead_adaptive: bool = DEFAULT_SUCCESSOR_LEAD_ADAPTIVE
    successor_lead_margin_s: int = DEFAULT_SUCCESSOR_LEAD_MARGIN_S
    #: 同槽 lead 缺口告警的抑制窗口（秒）。
    successor_lead_alert_s: int = DEFAULT_SUCCESSOR_LEAD_ALERT_S
    #: 告警视野（秒）：drain_at-now < 该值且同槽无 starting/live 后继 → ALERT。
    successor_lead_alert_horizon_s: int = DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S
    #: lead 交接：票满时允许提前 drain 无会话的空闲前代腾票（需 proactive_reclaim）。
    successor_lead_handover: bool = DEFAULT_SUCCESSOR_LEAD_HANDOVER
    #: 5 槽 pushed 全局提交间隔硬底（秒）：相邻 kernel 提交 ≥4h（滚动 4h≤1，即便 expiry_override）。
    stagger_min_push_gap_s: int = DEFAULT_STAGGER_MIN_PUSH_GAP_S
    #: 相位错峰：同账号相邻两次 kernel 提交的有效间隔
    #: ``max((session_max_s+queue_est)/max_concurrent, stagger_min_push_gap_s)``；
    #: 2026-12-18 起 5 槽账号由 4h 硬底托底，滚动 4h 至多 1 次提交。
    stagger_enabled: bool = DEFAULT_STAGGER_ENABLED
    #: queue_est 覆盖（秒）；0 = 用状态文件里近 7 天实测 queue_latency 的滚动 p50。
    stagger_queue_est_s: int = 0
    #: 冷启动是否允许整批提交（默认否；开启必然写 stagger_cold_start_batch 日志）。
    stagger_cold_start_batch: bool = DEFAULT_STAGGER_COLD_START_BATCH
    #: 存量同步批：是否允许只提前 drain 无会话空闲槽来 desync。
    stagger_desync: bool = DEFAULT_STAGGER_DESYNC
    #: 提前 drain 窗口（秒）；0 → 自动取一个相位。
    stagger_desync_window_s: int = DEFAULT_STAGGER_DESYNC_WINDOW_S
    #: 相位门与接班覆盖的仲裁：临近到期（lead 窗口）时相位不得阻挡 successor 提交。
    stagger_expiry_override: bool = DEFAULT_STAGGER_EXPIRY_OVERRIDE
    poll_s: float = DEFAULT_POLL_S
    dataset_ready_timeout_s: int = DEFAULT_DATASET_READY_TIMEOUT_S
    dataset_ready_poll_s: float = DEFAULT_DATASET_READY_POLL_S
    dataset_settle_s: float = DEFAULT_DATASET_SETTLE_S
    dataset_claim_file: str = DATASET_CLAIM_FILE
    nonce_dataset_delete_grace_s: int = DEFAULT_NONCE_DATASET_DELETE_GRACE_S
    max_starts_per_day: int = DEFAULT_MAX_STARTS_PER_DAY
    claim_url: str = DEFAULT_CLAIM_URL
    claim_backend: str = DEFAULT_CLAIM_BACKEND
    claim_ttl_s: int = DEFAULT_CLAIM_TTL_S
    #: 多槽位注册名开关，三态：
    #:   None（默认，未设 env）→ 自动：账号 ``max_concurrent > 1`` 时按槽位起名，
    #:                          单槽位部署仍保持裸 ``kaggle``（P1 行为不变）。
    #:   True  → 强制按槽位 ``backend_name`` 注册（多槽位部署显式开启）。
    #:   False → 强制裸 ``kaggle``（单后端 relay 白名单的逃生开关）。
    #: 为什么自动：5 个槽位共用裸 ``kaggle`` 时 relay 只能挂 1 条隧道（后到顶替，
    #: REGISTER-REPLACED），实测 agents 恒为 1 且 host 身份分钟级翻转；多槽位账号
    #: 必须每槽位唯一名，才能让 19018/19020-19023 各自接到隧道（agents>=2）。
    per_slot_register_names: bool | None = field(
        default_factory=lambda: _env_flag_opt("KAGGLE_PER_SLOT_REGISTER_NAMES")
    )
    nonce_channel: str = "dataset"
    nonce_secret_name: str = "BRIDGE_CLAIM_NONCE"
    #: relay /v1/health 探针超时（秒）与 ACTIVE 后的宽限（秒）。
    health_probe_timeout_s: float = DEFAULT_HEALTH_PROBE_TIMEOUT_S
    health_probe_grace_s: int = DEFAULT_HEALTH_PROBE_GRACE_S
    #: backend 名 → 本机 relay 端口覆盖（缺省从 relay-backends 模板推导）。
    health_backend_ports: dict[str, int] = field(default_factory=dict)
    #: relay-status.json 路径；空串走 rotation_controller 默认路径（env
    #: BRIDGE_RELAY_STATUS 或 ~/.local/state/bridge/relay-status.json）。
    health_relay_status_path: str = ""
    state_file: str = DEFAULT_LEASE_FILE
    state_dir: str = ""
    accounts_file: str = str(DEFAULT_ACCOUNTS_FILE)
    bootstrap_path: str = str(DEFAULT_BOOTSTRAP)
    kernel_timeout_s: int = KAGGLE_MAX_TIMEOUT_S
    dataset_sources: list[str] = field(default_factory=list)
    nonce_dataset_unique: bool = DEFAULT_UNIQUE_NONCE_DATASET
    enable_gpu: bool = False
    provisioning: bool = True

    def per_slot_names_for(self, account: KaggleAccount) -> bool:
        """该账号是否按槽位起唯一注册名（``None`` = 自动按并发槽位数判定）。"""
        if self.per_slot_register_names is not None:
            return bool(self.per_slot_register_names)
        slots = max(1, _as_int(getattr(account, "max_concurrent", 1), 1))
        return slots > 1

    def account_state_dir(self) -> Path:
        return Path(self.state_dir).expanduser() if self.state_dir else config.state_dir()

    def state_path(self) -> Path:
        return self.account_state_dir() / STATE_FILENAME

    def budget_path(self) -> Path:
        return self.account_state_dir() / BUDGET_FILENAME


def _account_from_doc(row: Any, default_starts: int) -> KaggleAccount | None:
    if not isinstance(row, dict):
        return None
    slug = str(row.get("slug") or "").strip().lower()
    if not _SLUG_RE.match(slug):
        return None
    # 0 = 不限制（不再回落成默认 10）；缺失时继承文件顶层上限。
    starts = max(0, _as_int(row.get("max_starts_per_day"), default_starts))
    return KaggleAccount(
        slug=slug,
        username=str(row.get("username") or slug),
        token_file=str(row.get("token_file") or ""),
        enabled=bool(row.get("enabled", True)),
        max_starts_per_day=starts,
        max_concurrent=max(1, _as_int(row.get("max_concurrent"), DEFAULT_MAX_CONCURRENT)),
        note=str(row.get("note") or ""),
    )


def load_accounts(path: str | Path = DEFAULT_ACCOUNTS_FILE) -> list[KaggleAccount]:
    """读账号配置；只读路径与开关，**从不打开 token 文件**。"""
    try:
        doc = json.loads(Path(path).expanduser().read_text())
    except (OSError, ValueError):
        return []
    if not isinstance(doc, dict):
        return []
    env_default = config.kaggle_max_starts_per_day()
    raw_default = doc.get("max_starts_per_day")
    default_starts = max(0, _as_int(raw_default, env_default)) if raw_default is not None else env_default
    rows = doc.get("accounts")
    if not isinstance(rows, list):
        return []
    out: list[KaggleAccount] = []
    seen: set[str] = set()
    for row in rows:
        acct = _account_from_doc(row, default_starts)
        if acct is None or acct.slug in seen:
            continue
        seen.add(acct.slug)
        out.append(acct)
    return out


def account_by_slug(accounts: Iterable[KaggleAccount], slug: str) -> KaggleAccount | None:
    for acct in accounts:
        if acct.slug == slug:
            return acct
    return None


#: 可从账号配置文件（顶层或 ``lease`` 节）覆盖的租约旋钮。
_LEASE_CONFIG_KEYS = frozenset(
    {
        "proactive_reclaim",
        "reclaim_enabled",
        "allow_proactive_reclaim",
        "successor_lead_s",
        "successor_lead_min_s",
        "successor_lead_adaptive",
        "successor_lead_margin_s",
        "successor_lead_alert_s",
        "successor_lead_alert_horizon_s",
        "successor_lead_handover",
        "stagger_min_push_gap_s",
        "stagger_enabled",
        "stagger_queue_est_s",
        "stagger_cold_start_batch",
        "stagger_desync",
        "stagger_desync_window_s",
        "stagger_expiry_override",
        "max_starts_per_day",
    }
)


def _lease_config_overrides(path: str | Path) -> dict[str, Any]:
    """读账号文件里的租约旋钮（顶层 key 或 ``lease`` / ``config`` 节）。

    只读配置值，**从不打开 token 文件**；解析失败/非 dict → 空覆盖（全用默认）。
    优先级：``lease`` 节 > 顶层 > 代码默认。
    """
    try:
        doc = json.loads(Path(path).expanduser().read_text())
    except (OSError, ValueError):
        return {}
    if not isinstance(doc, dict):
        return {}
    out: dict[str, Any] = {}
    for src in (doc, doc.get("lease"), doc.get("config")):
        if not isinstance(src, dict):
            continue
        for key in _LEASE_CONFIG_KEYS:
            if key in src:
                out[key] = src[key]
    return out


def apply_lease_config_overrides(
    cfg: KaggleLeaseConfig, overrides: dict[str, Any]
) -> KaggleLeaseConfig:
    """把配置覆盖应用到 ``KaggleLeaseConfig``（不做 I/O，便于测试）。"""
    if not overrides:
        return cfg
    changes: dict[str, Any] = {}
    for key in ("proactive_reclaim", "reclaim_enabled", "allow_proactive_reclaim"):
        if key in overrides:
            changes["proactive_reclaim"] = _as_bool_loose(overrides[key], False)
            break
    if "successor_lead_s" in overrides:
        changes["successor_lead_s"] = clamp_successor_lead_s(overrides["successor_lead_s"])
    if "successor_lead_min_s" in overrides:
        # 下限只能抬高（>= 6h），不允许配置把它调到 6h 以下。
        changes["successor_lead_min_s"] = max(
            SUCCESSOR_LEAD_MIN_S, _as_int(overrides["successor_lead_min_s"], SUCCESSOR_LEAD_MIN_S)
        )
    if "successor_lead_adaptive" in overrides:
        changes["successor_lead_adaptive"] = bool(overrides["successor_lead_adaptive"])
    if "successor_lead_margin_s" in overrides:
        changes["successor_lead_margin_s"] = max(
            0, _as_int(overrides["successor_lead_margin_s"], DEFAULT_SUCCESSOR_LEAD_MARGIN_S)
        )
    if "successor_lead_alert_s" in overrides:
        changes["successor_lead_alert_s"] = max(
            0, _as_int(overrides["successor_lead_alert_s"], DEFAULT_SUCCESSOR_LEAD_ALERT_S)
        )
    if "successor_lead_alert_horizon_s" in overrides:
        changes["successor_lead_alert_horizon_s"] = max(
            0,
            _as_int(
                overrides["successor_lead_alert_horizon_s"],
                DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S,
            ),
        )
    if "successor_lead_handover" in overrides:
        changes["successor_lead_handover"] = bool(overrides["successor_lead_handover"])
    if "stagger_min_push_gap_s" in overrides:
        changes["stagger_min_push_gap_s"] = max(
            0,
            _as_int(overrides["stagger_min_push_gap_s"], DEFAULT_STAGGER_MIN_PUSH_GAP_S),
        )
    if "stagger_enabled" in overrides:
        changes["stagger_enabled"] = bool(overrides["stagger_enabled"])
    if "stagger_queue_est_s" in overrides:
        changes["stagger_queue_est_s"] = max(0, _as_int(overrides["stagger_queue_est_s"], 0))
    if "stagger_cold_start_batch" in overrides:
        changes["stagger_cold_start_batch"] = bool(overrides["stagger_cold_start_batch"])
    if "stagger_desync" in overrides:
        changes["stagger_desync"] = bool(overrides["stagger_desync"])
    if "stagger_desync_window_s" in overrides:
        changes["stagger_desync_window_s"] = max(
            0, _as_int(overrides["stagger_desync_window_s"], 0)
        )
    if "stagger_expiry_override" in overrides:
        changes["stagger_expiry_override"] = bool(overrides["stagger_expiry_override"])
    if "max_starts_per_day" in overrides:
        changes["max_starts_per_day"] = max(
            0,
            _as_int(overrides["max_starts_per_day"], DEFAULT_MAX_STARTS_PER_DAY),
        )
    return replace(cfg, **changes) if changes else cfg


def load_lease_config(
    path: str | Path = DEFAULT_ACCOUNTS_FILE, **kwargs: Any
) -> KaggleLeaseConfig:
    """构造租约配置：代码默认 → 账号文件旋钮 → 环境变量覆盖。

    环境变量：``KAGGLE_SUCCESSOR_LEAD_S`` / ``KAGGLE_SUCCESSOR_LEAD_ADAPTIVE`` /
    ``KAGGLE_SUCCESSOR_LEAD_MARGIN_S``（部署时可临时改，无需改仓内文件）。
    """
    cfg = KaggleLeaseConfig(**kwargs)
    cfg = apply_lease_config_overrides(cfg, _lease_config_overrides(path))
    env_lead = str(os.environ.get("KAGGLE_SUCCESSOR_LEAD_S") or "").strip()
    env_adaptive = _env_flag_opt("KAGGLE_SUCCESSOR_LEAD_ADAPTIVE")
    env_margin = str(os.environ.get("KAGGLE_SUCCESSOR_LEAD_MARGIN_S") or "").strip()
    changes: dict[str, Any] = {}
    if env_lead:
        changes["successor_lead_s"] = clamp_successor_lead_s(env_lead)
    if env_adaptive is not None:
        changes["successor_lead_adaptive"] = env_adaptive
    if env_margin:
        changes["successor_lead_margin_s"] = max(
            0, _as_int(env_margin, DEFAULT_SUCCESSOR_LEAD_MARGIN_S)
        )
    env_proactive = _env_flag_opt("KAGGLE_PROACTIVE_RECLAIM")
    if env_proactive is None:
        env_proactive = _env_flag_opt("KAGGLE_RECLAIM_ENABLED")
    if env_proactive is not None:
        changes["proactive_reclaim"] = env_proactive
    env_stagger = _env_flag_opt("KAGGLE_STAGGER")
    env_cold_batch = _env_flag_opt("KAGGLE_STAGGER_COLD_START_BATCH")
    env_desync = _env_flag_opt("KAGGLE_STAGGER_DESYNC")
    env_expiry_override = _env_flag_opt("KAGGLE_STAGGER_EXPIRY_OVERRIDE")
    env_starts = os.environ.get("COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY")
    if env_starts not in (None, ""):
        changes["max_starts_per_day"] = config.kaggle_max_starts_per_day()
    else:
        legacy_starts = str(os.environ.get("KAGGLE_MAX_STARTS_PER_DAY") or "").strip()
        if legacy_starts:
            changes["max_starts_per_day"] = max(
                0, _as_int(legacy_starts, DEFAULT_MAX_STARTS_PER_DAY)
            )
    env_queue_est = str(os.environ.get("KAGGLE_STAGGER_QUEUE_EST_S") or "").strip()
    env_min_gap = str(os.environ.get("KAGGLE_STAGGER_MIN_PUSH_GAP_S") or "").strip()
    env_horizon = str(os.environ.get("KAGGLE_SUCCESSOR_LEAD_ALERT_HORIZON_S") or "").strip()
    env_handover = _env_flag_opt("KAGGLE_SUCCESSOR_LEAD_HANDOVER")
    if env_min_gap:
        changes["stagger_min_push_gap_s"] = max(
            0, _as_int(env_min_gap, DEFAULT_STAGGER_MIN_PUSH_GAP_S)
        )
    if env_horizon:
        changes["successor_lead_alert_horizon_s"] = max(
            0, _as_int(env_horizon, DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S)
        )
    if env_handover is not None:
        changes["successor_lead_handover"] = env_handover
    if env_stagger is not None:
        changes["stagger_enabled"] = env_stagger
    if env_cold_batch is not None:
        changes["stagger_cold_start_batch"] = env_cold_batch
    if env_desync is not None:
        changes["stagger_desync"] = env_desync
    if env_expiry_override is not None:
        changes["stagger_expiry_override"] = env_expiry_override
    if env_queue_est:
        changes["stagger_queue_est_s"] = max(0, _as_int(env_queue_est, 0))
    return replace(cfg, **changes) if changes else cfg


def backend_name(slug: str, slot: int = 0) -> str:
    """租约 backend 名：slot 0 为 kaggle-<slug>，其余加序号。"""
    return f"kaggle-{slug}" if slot <= 0 else f"kaggle-{slug}-{slot + 1}"


_KERNEL_SLUG_RE = re.compile(r"^bridge-kaggle-([a-z0-9][a-z0-9_-]*)-(\d+)-(\d{8}T\d{6})$")
#: 一等池新 kernel 必须注册为裸 kaggle（执行端 19020 只认此名）；
#: 探针租约（slug/id 含独立 probe 段，或已是 kaggle-<name> 裸名）保留原名。
_FIRST_CLASS_REGISTER_NAME = "kaggle"
_PROBE_TOKEN_RE = re.compile(r"(?:^|[-_/])probe(?:[-_/]|$)", re.I)


def register_name_from_lease_id(lease_id: str) -> str:
    """由 claim lease_id 确定性派生 serve 注册名（无随机、重启同名）。

    一等池生产形态 <owner>/bridge-kaggle-<slug>-<slot+1>-<stamp> 统一返回
    裸 kaggle，供执行端 19020 接收；探针形态（slug 或 id 含独立 ``probe``
    段）仍还原为 backend_name(slug, slot)，已是 ``kaggle-<name>`` 的裸名
    原样透传。其余非生产 id 走净化兜底。与 kaggle/bootstrap.py 同名函数
    逐字镜像：lease 文件 Backend 字段取本函数值，bootstrap serve 注册名取
    镜像函数值，两侧恒等由测试锁住。
    """
    raw = str(lease_id or "").strip()
    slug_part = raw.rsplit("/", 1)[-1]
    m = _KERNEL_SLUG_RE.match(slug_part)
    if m:
        slug, slot_no = m.group(1), int(m.group(2))
        if _PROBE_TOKEN_RE.search(slug) or _PROBE_TOKEN_RE.search(raw):
            return backend_name(slug, slot_no - 1)
        return _FIRST_CLASS_REGISTER_NAME
    cleaned = re.sub(r"[^a-z0-9]+", "-", raw.lower()).strip("-")
    if not cleaned:
        return ""
    if cleaned == "kaggle" or cleaned.startswith("kaggle-"):
        return cleaned
    return f"kaggle-{cleaned}"


def kernel_slug(slug: str, slot: int, now: float) -> str:
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime(now))
    return f"bridge-kaggle-{slug}-{slot + 1}-{stamp}"


def default_health_backend_ports(
    directory: str | Path | None = None,
) -> dict[str, int]:
    """从 relay-backends 模板推导 ``backend 名 → 本机 relay 后端端口``。

    模板（``harness/relay-backends/kaggle-*.json``）是端口分配的**唯一来源**：
    ``kaggle-balsercamps`` → 19018，``kaggle-balsercamps-2..5`` → 19020..19023。
    这里只读模板，不改注册名/端口分配语义；目录缺失或坏文件按空映射处理
    （探针退回"未知"，不误报 False）。

    slot>4（``kaggle-<slug>-6..``）没有模板：端口由
    :mod:`kaggle_slot_backends` 按槽号确定性派生（模板端口之后的顺延端口），
    先铺动态项再由模板覆盖同名项——模板一旦存在就永远是最高优先级。
    """
    base = Path(directory).expanduser() if directory else RELAY_BACKENDS_DIR
    ports: dict[str, int] = {}
    try:
        ports.update(kaggle_slot_backends.dynamic_ports(directory=base))
    except Exception:  # noqa: BLE001 — 派生失败只掉探针精度，不影响租约主流程
        pass
    try:
        files = sorted(base.glob("kaggle*.json"))
    except OSError:
        return ports
    for path in files:
        try:
            doc = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if not isinstance(doc, dict):
            continue
        name = str(doc.get("name") or "").strip()
        listen = doc.get("listen") if isinstance(doc.get("listen"), dict) else {}
        port = _as_int(listen.get("backend"), 0)
        if name and port > 0:
            ports[name] = port
    return ports


def fetch_relay_health(
    host: str,
    port: int,
    timeout_s: float = DEFAULT_HEALTH_PROBE_TIMEOUT_S,
) -> tuple[int, dict[str, Any] | None, str]:
    """拨本机 relay 端口的 ``/v1/health``，返回 ``(status, doc, 失败证据)``。

    只连回环、只读报文；``doc`` 只在 HTTP 200 且 body 是 JSON 对象时非 None。
    证据串只含 URL/状态类与失败类型，不含任何 token。
    """
    url = f"http://{host}:{int(port)}/v1/health"
    try:
        with urllib.request.urlopen(  # noqa: S310 — 只连本机回环
            url, timeout=max(0.1, float(timeout_s))
        ) as resp:
            status = int(getattr(resp, "status", 0) or 0)
            raw = resp.read(65536)
    except urllib.error.HTTPError as exc:
        return 0, None, f"url={url} status={int(getattr(exc, 'code', 0) or 0)}"
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", None)
        name = type(reason).__name__ if reason is not None else "URLError"
        return 0, None, f"url={url} err={name}"
    except (OSError, ValueError):
        return 0, None, f"url={url} err=unreachable"
    if status != 200:
        return status, None, f"url={url} status={status}"
    try:
        doc = json.loads(raw)
    except (ValueError, TypeError):
        return status, None, f"url={url} status=200 err=bad_json"
    if not isinstance(doc, dict):
        return status, None, f"url={url} status=200 err=not_object"
    return status, doc, f"url={url} status=200"


def probe_relay_health(
    host: str,
    port: int,
    timeout_s: float = DEFAULT_HEALTH_PROBE_TIMEOUT_S,
) -> tuple[bool, str]:
    """拨本机 relay 端口的执行端 ``/v1/health``，返回 ``(健康?, 证据串)``。

    判定条件（与 relay 服务面口径一致）：

    * HTTP 200 且 body 是 JSON 对象 → 执行端已挂在 relay 上（健康）；
    * 503（relay 在听但无执行端注册）、拒连、超时、空响应、非 JSON →
      不可接活（不健康）。
    证据串只含 URL/状态类与失败类型，不含任何 token。
    """
    _status, doc, evidence = fetch_relay_health(host, port, timeout_s)
    return doc is not None, evidence


def relay_backend_port(
    rec: dict[str, Any],
    cfg: Any,
    *,
    now: float = 0.0,
    ports: dict[str, int] | None = None,
) -> tuple[int, str]:
    """解析该槽位 relay 后端端口 → ``(port, source)``；拿不到返回 ``(0, "")``。

    端口解析（不改分配语义，只读现有事实）：

    1. relay-status（本机 relay 每 5s 刷盘）里该 backend 条目的 ``port``；
    2. ``cfg.health_backend_ports`` 显式覆盖；
    3. :func:`default_health_backend_ports`（relay-backends 模板）。

    只读本机文件，异常一律收敛为 0（未知），不抛给 tick。
    """
    backend = str(rec.get("backend") or "")
    if not backend:
        return 0, ""
    port = 0
    source = ""
    try:
        import rotation_controller as rc  # 延迟导入：避免循环/重模块装载成本

        evidence = rc.read_relay_target_evidence(
            getattr(cfg, "health_relay_status_path", "") or None, now=float(now)
        )
    except Exception:  # noqa: BLE001 — relay-status 不可读按未知端口处理
        evidence = None
    if isinstance(evidence, dict):
        entry = evidence.get(backend)
        if isinstance(entry, dict):
            port = _as_int(entry.get("port"), 0)
            if port > 0:
                source = "relay-status"
    if port <= 0:
        override = getattr(cfg, "health_backend_ports", None) or {}
        if isinstance(override, dict) and override.get(backend) is not None:
            port = _as_int(override.get(backend), 0)
            source = "override"
    if port <= 0:
        mapping = ports if isinstance(ports, dict) else default_health_backend_ports()
        port = _as_int(mapping.get(backend), 0)
        source = "relay-backends" if port > 0 else ""
    return port, source


def _positive_int_or_none(value: Any) -> int | None:
    """正整数容量；空/布尔/0/负数/非法一律 None（未知），不冒充容量。"""
    if value is None or isinstance(value, bool):
        return None
    try:
        out = int(float(value))
    except (TypeError, ValueError):
        return None
    return out if out > 0 else None


def relay_sessions_max(
    rec: dict[str, Any],
    cfg: Any,
    *,
    now: float = 0.0,
    ports: dict[str, int] | None = None,
) -> int | None:
    """读该槽位 relay/执行端 ``/v1/health`` 的真实 ``max_sessions``。

    这是执行端当前生效的动态/固定会话上限（真实容量来源）；端口/报文
    拿不到或字段缺失一律返回 ``None``（未知），绝不回 0。
    """
    port, _source = relay_backend_port(rec, cfg, now=now, ports=ports)
    if port <= 0:
        return None
    timeout_s = (
        _as_float(getattr(cfg, "health_probe_timeout_s", DEFAULT_HEALTH_PROBE_TIMEOUT_S))
        or DEFAULT_HEALTH_PROBE_TIMEOUT_S
    )
    _status, doc, _evidence = fetch_relay_health(HEALTH_PROBE_HOST, port, timeout_s)
    if not isinstance(doc, dict):
        return None
    for key in ("max_sessions", "max_sessions_cap"):
        cap = _positive_int_or_none(doc.get(key))
        if cap is not None:
            return cap
    return None


def policy_sessions_max(backend: str, *, directory: str | Path | None = None) -> int | None:
    """从 relay 后端注册策略模板读该槽位声明的 ``sessions.max``。

    策略目录缺失、无此 backend、字段缺失/非正数 → ``None``（未知）。
    动态槽位（slot>=5，如 ``kaggle-<slug>-6``）回退到同账号 slot0 模板。
    """
    name = str(backend or "").strip()
    if not name:
        return None
    try:
        docs = kaggle_slot_backends.template_docs(directory)
    except Exception:  # noqa: BLE001 — 模板不可读按未知处理
        return None
    doc = docs.get(name)
    if not isinstance(doc, dict):
        head, sep, tail = name.rpartition("-")
        if sep and tail.isdigit():
            candidate = docs.get(head)
            if isinstance(candidate, dict):
                doc = candidate
    if not isinstance(doc, dict):
        return None
    sessions = doc.get("sessions") if isinstance(doc.get("sessions"), dict) else {}
    return _positive_int_or_none(sessions.get("max"))


def relay_session_count(
    rec: dict[str, Any],
    cfg: Any,
    *,
    now: float = 0.0,
    ports: dict[str, int] | None = None,
) -> int | None:
    """读该槽位 relay 后端的真实会话数；端口/报文拿不到 → ``None``（未知）。

    只用于 **提前 drain 的保守判定**：``0`` 才允许排空，``None``/``>0`` 一律不动。
    因此这里任何失败都收敛成 ``None``，绝不回 0；解析口径与 rotation 侧
    （``rotation_rescue.parse_health_sessions``）一致：``sessions``/``suspended``/
    ``resumable_sessions`` 取最大值。
    """
    port, _source = relay_backend_port(rec, cfg, now=now, ports=ports)
    if port <= 0:
        return None
    timeout_s = (
        _as_float(getattr(cfg, "health_probe_timeout_s", DEFAULT_HEALTH_PROBE_TIMEOUT_S))
        or DEFAULT_HEALTH_PROBE_TIMEOUT_S
    )
    _status, doc, _evidence = fetch_relay_health(HEALTH_PROBE_HOST, port, timeout_s)
    if not isinstance(doc, dict):
        return None
    try:
        from rotation_rescue import parse_health_sessions
    except Exception:  # noqa: BLE001 — 解析器缺失按未知处理（不猜 0）
        return None
    try:
        sessions = parse_health_sessions(doc)
    except Exception:  # noqa: BLE001
        return None
    return sessions if isinstance(sessions, int) else None


def relay_health_probe(
    rec: dict[str, Any], cfg: Any, *, now: float, ports: dict[str, int] | None = None
) -> tuple[bool | None, str]:
    """逐槽位健康探针：relay 端口 ``/v1/health`` → ``(True/False/None, 证据)``。

    端口解析见 :func:`relay_backend_port`。两路都拿不到端口（relay-status 缺失/
    过期且无模板映射）→ ``None``（未知）：不发布 False，避免把"测不到"写成
    "不健康"。本函数只读本机文件/回环端口，异常一律收敛为 None，不抛给 tick。
    """
    backend = str(rec.get("backend") or "")
    if not backend:
        return None, "no_backend"
    port, source = relay_backend_port(rec, cfg, now=now, ports=ports)
    if port <= 0:
        return None, f"backend={backend} no_port"
    ok, detail = probe_relay_health(
        HEALTH_PROBE_HOST,
        port,
        _as_float(getattr(cfg, "health_probe_timeout_s", DEFAULT_HEALTH_PROBE_TIMEOUT_S))
        or DEFAULT_HEALTH_PROBE_TIMEOUT_S,
    )
    return ok, f"{detail} source={source} backend={backend}"


def nonce_dataset_slug_suffix(slot: int, now: float) -> str:
    """生成只含公开时间信息的唯一 slug 后缀（不含 nonce 明文）。

    同一 slot 的连续两代必须有不同 ref，否则前代 kernel 仍排队时，后代退役
    调用的 ``datasets delete <owner>/bridge-nonce-<slot>`` 会一并删掉前代引用。
    后缀用 UTC 秒 + 毫秒，确定性且可由测试注入时钟复现。
    """
    value = float(now)
    stamp = time.strftime("%Y%m%dt%H%M%S", time.gmtime(value))
    millis = int(round((value - int(value)) * 1000)) % 1000
    return f"{stamp}{millis:03d}"


def nonce_dataset_slug(slot: int, now: float) -> str:
    """完整 dataset slug（测试/日志断言用），前缀与 slot 只出现一次。"""
    return f"{NONCE_DATASET_PREFIX}{int(slot)}-{nonce_dataset_slug_suffix(slot, now)}"

# —— starts 预算（跨重启持久） ——


class StartBudget:
    """按账号、按 UTC 日计数；文件 0600、原子写。"""

    def __init__(
        self,
        path: str | Path,
        default_limit: int = DEFAULT_MAX_STARTS_PER_DAY,
        *,
        now: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.path = Path(path).expanduser()
        self.default_limit = default_limit
        #: ENOSPC 容错写封装：降级时以内存态为准（见 _load）。
        self._writer = dg.ResilientStateWriter(
            self.path, label=BUDGET_FILENAME, now=now, sleep=sleep, monotonic=monotonic
        )

    def _load(self) -> dict[str, Any]:
        if self._writer.degraded and self._writer.memory is not None:
            doc = self._writer.memory
        else:
            try:
                doc = json.loads(self.path.read_text())
            except (OSError, ValueError):
                return {"version": STORE_VERSION, "day": "", "accounts": {}}
        if not isinstance(doc, dict):
            return {"version": STORE_VERSION, "day": "", "accounts": {}}
        accounts = doc.get("accounts")
        if not isinstance(accounts, dict):
            accounts = {}
        return {
            "version": STORE_VERSION,
            "day": str(doc.get("day") or ""),
            "accounts": {str(k): max(0, _as_int(v)) for k, v in accounts.items()},
        }

    def _save(self, doc: dict[str, Any]) -> None:
        # ENOSPC 时指数退避重试，仍失败则降级内存态（不抛、不崩）。
        self._writer.write(doc)

    def disk_status(self) -> dict[str, Any]:
        return self._writer.status()

    def _today(self, now: float) -> dict[str, Any]:
        doc = self._load()
        day = utc_day(now)
        if doc["day"] != day:
            doc = {"version": STORE_VERSION, "day": day, "accounts": {}}
            self._save(doc)
        return doc

    def used(self, slug: str, now: float) -> int:
        return _as_int(self._today(now)["accounts"].get(slug), 0)

    def remaining(self, slug: str, now: float, limit: int | None = None) -> int:
        cap = self.default_limit if limit is None else int(limit)
        if cap <= 0:
            return UNLIMITED_STARTS_REMAINING
        return max(0, cap - self.used(slug, now))

    def consume(self, slug: str, now: float, limit: int | None = None) -> bool:
        """原子地占一个 starts 配额；预算耗尽返回 False（cap<=0 恒放行）。"""
        cap = self.default_limit if limit is None else int(limit)
        doc = self._today(now)
        used = _as_int(doc["accounts"].get(slug), 0)
        if cap > 0 and used >= cap:
            return False
        doc["accounts"][slug] = used + 1
        self._save(doc)
        return True

    def snapshot(self, now: float) -> dict[str, Any]:
        doc = self._today(now)
        return {"day": doc["day"], "accounts": dict(doc["accounts"])}


# —— 租约存储 + 发布 ——


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    """原子写（委托 disk_guard：tmp+rename，失败清理 tmp，目标文件不留半截）。"""
    dg.atomic_write_bytes(path, data)


def _atomic_write_json(path: Path, doc: Any) -> None:
    """原子写 JSON（委托 disk_guard，保持既有格式：无尾换行、indent=2）。"""
    dg.atomic_write_json(path, doc)


class LeaseStore:
    """控制器内部状态 + bridge 公开租约文件（与 colab-lease.json 同 schema）。"""

    def __init__(
        self,
        path: str | Path,
        *,
        now: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.path = Path(path).expanduser()
        #: ENOSPC 容错写封装：降级时以内存态为准（见 _load）。
        self._writer = dg.ResilientStateWriter(
            self.path, label=STATE_FILENAME, now=now, sleep=sleep, monotonic=monotonic
        )
        self._publish_writers: dict[str, dg.ResilientStateWriter] = {}
        self._clock = (now, sleep, monotonic)

    def _load(self) -> dict[str, Any]:
        if self._writer.degraded and self._writer.memory is not None:
            doc = self._writer.memory
        else:
            try:
                doc = json.loads(self.path.read_text())
            except (OSError, ValueError):
                return {"version": STORE_VERSION, "updated": 0, "leases": {}}
        if not isinstance(doc, dict):
            return {"version": STORE_VERSION, "updated": 0, "leases": {}}
        leases = doc.get("leases")
        if not isinstance(leases, dict):
            leases = {}
        return {
            "version": STORE_VERSION,
            "updated": _as_int(doc.get("updated")),
            "leases": {str(k): v for k, v in leases.items() if isinstance(v, dict)},
        }

    def _save(self, doc: dict[str, Any]) -> None:
        # ENOSPC 时指数退避重试，仍失败则降级内存态（不抛、不崩）。
        self._writer.write(doc)

    def disk_status(self) -> dict[str, Any]:
        out = self._writer.status()
        out["publish"] = [w.status() for w in self._publish_writers.values()]
        return out

    def all(self) -> list[dict[str, Any]]:
        return list(self._load()["leases"].values())

    def get(self, lease_id: str) -> dict[str, Any] | None:
        rec = self._load()["leases"].get(lease_id)
        return dict(rec) if isinstance(rec, dict) else None

    def upsert(self, rec: dict[str, Any]) -> None:
        doc = self._load()
        doc["leases"][str(rec["id"])] = dict(rec)
        doc["updated"] = _as_int(rec.get("updated") or rec.get("started"))
        self._save(doc)

    def delete(self, lease_id: str) -> None:
        doc = self._load()
        if doc["leases"].pop(str(lease_id), None) is not None:
            doc["updated"] = int(time.time())
            self._save(doc)

    def find(self, *, backend: str = "", account: str = "", status: str = "") -> list[dict[str, Any]]:
        out = []
        for rec in self.all():
            if backend and rec.get("backend") != backend:
                continue
            if account and rec.get("account") != account:
                continue
            if status and rec.get("status") != status:
                continue
            out.append(rec)
        return out

    def publish(self, path: str | Path, now: float) -> bool:
        """原子发布 bridge 公开视图；不含任何 token / nonce。

        走容错封装：ENOSPC 时降级内存态并返回 False（由调用方记账），不抛不崩。
        """
        target = Path(path).expanduser()
        key = str(target)
        writer = self._publish_writers.get(key)
        if writer is None:
            now_f, sleep, monotonic = self._clock
            writer = dg.ResilientStateWriter(
                target, label="kaggle-lease publish", now=now_f, sleep=sleep, monotonic=monotonic
            )
            self._publish_writers[key] = writer
        rows = [public_row(rec) for rec in self.all()]
        rows.sort(key=lambda r: (r["backend"], r["id"]))
        return writer.write({"version": 1, "updated": int(now), "leases": rows})


def public_row(rec: dict[str, Any]) -> dict[str, Any]:
    """把内部记录投影成 bridge ``ColabLease`` 字段（与 colab 发布逐字段对齐）。"""
    return {
        "backend": rec.get("backend") or "",
        "account": rec.get("account") or "",
        "kind": "kaggle",
        "id": rec.get("id") or "",
        "status": rec.get("status") or "",
        "degraded": bool(rec.get("degraded")),
        "role": rec.get("role") or "active",
        "draining": bool(rec.get("draining")),
        "draining_since": int(rec.get("draining_since") or 0),
        "accelerator": rec.get("accelerator") or "CPU",
        "endpoint": rec.get("endpoint") or "",
        "expires_at": int(rec.get("expires_at") or 0),
        "started": int(rec.get("started") or 0),
        "started_at": int(rec.get("started_at") or 0),
        "activated_at": int(
            rec.get("activated_at") or rec.get("started_at") or 0
        ),
        "reclaimed_at": int(rec.get("reclaimed_at") or rec.get("finished") or 0),
        "reclaim_reason": str(
            rec.get("reclaim_reason") or rec.get("lost_reason") or ""
        ),
        "updated": int(rec.get("updated") or 0),
        "probe_failures": int(rec.get("probe_failures") or 0),
        "last_probe_at": int(rec.get("last_probe_at") or 0),
        "last_error": str(rec.get("last_error") or "")[:300],
        "lost_reason": rec.get("lost_reason") or "",
        "queue_latency_s": int(rec.get("queue_latency_s") or 0),
    }


# —— nonce 通道 / 签发 ——


@dataclass
class NonceDataset:
    """临时 nonce dataset 的本地目录与 Kaggle 引用。"""

    path: Path
    ref: str
    slug: str


class KernelNonceChannel:
    """nonce → kernel 的交付通道。

    dataset 模式把 nonce 放进私有 ``bridge-claim.json`` dataset，供 Kaggle
    kernel 的 ``/kaggle/input`` 读取。env/secrets 仅保留兼容；push 进程环境
    不会继承到 kernel，secrets 也只有名字没有值注入路径，因此均不可达 kernel。
    """

    def __init__(self, mode: str = "dataset", secret_name: str = "BRIDGE_CLAIM_NONCE"):
        mode = str(mode).lower()
        self.mode = mode if mode in ("dataset", "env", "secrets") else "dataset"
        self.secret_name = secret_name

    @property
    def uses_dataset(self) -> bool:
        return self.mode == "dataset"

    def push_env(self, nonce: str, claim_url: str, backend: str) -> dict[str, str]:
        if self.uses_dataset:
            return {}
        env = {
            "BRIDGE_CLAIM_URL": claim_url,
            "BRIDGE_CLAIM_NONCE": nonce,
            "BRIDGE_CLAIM_BACKEND": backend,
        }
        return {k: v for k, v in env.items() if v}

    def metadata_extras(self) -> dict[str, Any]:
        if self.mode == "secrets":
            return {"secrets": [self.secret_name]}
        return {}

    def dataset_slug(self, slot: int, suffix: str = "") -> str:
        base = f"{NONCE_DATASET_PREFIX}{int(slot)}"
        if not suffix:
            return base
        clean = re.sub(r"[^a-z0-9_-]+", "-", str(suffix).lower()).strip("-")
        return f"{base}-{clean}" if clean else base

    def build_dataset(
        self,
        root: str | Path,
        *,
        owner: str,
        slot: int,
        claim_url: str,
        claim_backend: str,
        lease_id: str,
        nonce: str,
        slug_suffix: str = "",
        register_name: str = "",
    ) -> NonceDataset:
        slug = self.dataset_slug(slot, slug_suffix)
        path = Path(root) / slug
        path.mkdir(parents=True, exist_ok=True)
        claim = {
            "claim_url": claim_url,
            "claim_backend": claim_backend,
            "lease_id": lease_id,
            "nonce": nonce,
        }
        # 显式注册名：控制面决定，bootstrap 优先使用；旧 claim 无此字段时
        # 仍走 lease_id 派生，保持向前兼容。
        if register_name:
            claim["register_name"] = register_name
        (path / "bridge-claim.json").write_text(
            json.dumps(claim, ensure_ascii=False, sort_keys=True) + "\n"
        )
        (path / "dataset-metadata.json").write_text(
            json.dumps(
                {
                    "title": slug,
                    "id": f"{owner}/{slug}",
                    "licenses": [{"name": "CC0-1.0"}],
                    "is_private": True,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
            + "\n"
        )
        return NonceDataset(
            path=path,
            ref=f"{owner}/{slug}",
            slug=slug,
        )


class LocalClaimIssuer:
    """用 ``harness.claim`` 的 issue 语义签发 nonce（与 8790 端点共享状态目录）。"""

    def __init__(self, store: claim.NonceStore | None = None):
        self.store = store or claim.NonceStore()

    def issue(self, backend: str = DEFAULT_CLAIM_BACKEND, ttl: int = DEFAULT_CLAIM_TTL_S) -> str:
        return self.store.issue(backend, ttl)

    def is_consumed(self, nonce: str, backend: str = DEFAULT_CLAIM_BACKEND) -> bool:
        """只查询 nonce 是否已被消费（不消耗、不改状态），供控制器延迟删 dataset。"""
        return self.store.is_used(nonce, backend)


# —— kernel 目录构建 ——


@dataclass
class KernelSpec:
    workdir: Path
    ref: str
    slug: str
    owner: str

    def metadata(
        self,
        cfg: KaggleLeaseConfig,
        channel: KernelNonceChannel,
        dataset_sources: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        meta: dict[str, Any] = {
            "id": self.ref,
            "title": self.slug,
            "code_file": "script.py",
            "language": "python",
            "kernel_type": "script",
            "is_private": True,
            "enable_gpu": bool(cfg.enable_gpu),
            "enable_internet": True,
            "timeout": min(int(cfg.session_max_s), KAGGLE_MAX_TIMEOUT_S),
            "dataset_sources": list(cfg.dataset_sources) + list(dataset_sources or []),
        }
        meta.update(channel.metadata_extras())
        return meta


class KernelBuilder:
    """写 kernel 目录：bootstrap 原样作 script.py + 无秘密的 metadata。"""

    def __init__(self, bootstrap_path: str | Path = DEFAULT_BOOTSTRAP, root: str | Path | None = None):
        self.bootstrap_path = Path(bootstrap_path).expanduser()
        self.root = Path(root).expanduser() if root else None

    def build(
        self,
        account: KaggleAccount,
        slug: str,
        cfg: KaggleLeaseConfig,
        channel: KernelNonceChannel,
        dataset_sources: Iterable[str] | None = None,
    ) -> KernelSpec:
        if not self.bootstrap_path.is_file():
            raise FileNotFoundError(
                errno.ENOENT, "bootstrap 不存在", str(self.bootstrap_path)
            )
        parent = self.root
        if parent is None:
            parent = Path(tempfile.mkdtemp(prefix="kaggle-lease-"))
        workdir = parent / slug
        workdir.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self.bootstrap_path, workdir / "script.py")
        spec = KernelSpec(
            workdir=workdir,
            ref=f"{account.owner}/{slug}",
            slug=slug,
            owner=account.owner,
        )
        # 只写 metadata；nonce 明文绝不在此出现（env/secrets 通道交付）。
        (workdir / "kernel-metadata.json").write_text(
            json.dumps(spec.metadata(cfg, channel, dataset_sources), ensure_ascii=False, indent=2) + "\n"
        )
        return spec


# —— Kaggle CLI 适配层 ——


def load_kaggle_credentials(token_file: str, username: str = "") -> tuple[str, str]:
    """读 token 文件并返回 (user, key)。三种格式：user:key / JSON / 裸 key。

    调用方保证返回值只用于子进程环境；本函数不打印、不落盘。
    """
    raw = Path(token_file).expanduser().read_text().strip()
    if not raw:
        raise ValueError("Kaggle token 文件为空")
    if raw.startswith("{"):
        doc = json.loads(raw)
        key = str(doc.get("key") or doc.get("api_key") or "")
        if not key:
            raise ValueError("Kaggle token JSON 缺少 key 字段")
        return str(doc.get("username") or username), key
    first = raw.splitlines()[0]
    if ":" in first:
        user, key = first.split(":", 1)
        return (user.strip() or username), key.strip()
    return username, raw


def _push_env(account: KaggleAccount, nonce_env: dict[str, str], cfg: KaggleLeaseConfig) -> dict[str, str]:
    """构造 push 子进程环境：注入 Kaggle 凭据 + nonce 通道变量（非秘密项）。"""
    user, key = load_kaggle_credentials(account.token_file, account.owner)
    env = os.environ.copy()
    env["KAGGLE_USERNAME"] = user
    env["KAGGLE_KEY"] = key
    env["KAGGLE_API_TOKEN"] = key
    env["BRIDGE_LEASE_TTL_S"] = str(cfg.session_max_s)
    env.update(nonce_env)
    return env


class CliKaggleApi:
    """用本机 ``kaggle`` CLI 实现 push/status/delete/list；命令与输出都脱敏。"""

    def __init__(self, bin: str = "kaggle", timeout_s: int = 900):
        self.bin = bin
        self.timeout_s = timeout_s

    def _run(self, args: list[str], env: dict[str, str], timeout: int | None = None) -> str:
        proc = subprocess.run(
            [self.bin, *args],
            capture_output=True,
            text=True,
            env=env,
            timeout=timeout or self.timeout_s,
        )
        text = (proc.stdout or "") + (proc.stderr or "")
        if proc.returncode != 0:
            raise RuntimeError(f"kaggle {' '.join(args)} rc={proc.returncode}")
        return text

    def push(self, spec: KernelSpec, env: dict[str, str]) -> None:
        self._run(["kernels", "push", "-p", str(spec.workdir)], env)

    def status(self, ref: str, env: dict[str, str]) -> str:
        return parse_kernel_status(self._run(["kernels", "status", ref], env, timeout=120))

    def delete(self, ref: str, env: dict[str, str]) -> None:
        self._run(["kernels", "delete", ref, "-y"], env, timeout=120)

    def list_kernels(self, owner: str, env: dict[str, str]) -> str:
        return self._run(["kernels", "list", "--user", owner], env, timeout=120)

    def fetch_kernel_diagnostics(self, ref: str, env: dict[str, str]) -> dict[str, bytes]:
        """拉取 kernel logs 和 output 到临时目录，调用方负责脱敏后落盘。

        logs 与 output 分别尝试：任一成功都保留可用证据，另一路失败写入
        `fetch_errors.txt`（只含来源和异常类型）；两路都失败才抛错。
        """
        temp_parent = "/dev/shm" if Path("/dev/shm").is_dir() else None
        files: dict[str, bytes] = {}
        errors: list[str] = []
        with tempfile.TemporaryDirectory(prefix="kaggle-kernel-output-", dir=temp_parent) as root:
            output_dir = Path(root) / "output"
            output_dir.mkdir()
            try:
                logs = self._run(["kernels", "logs", ref], env, timeout=120)
                files["logs.txt"] = logs.encode("utf-8", errors="replace")
            except Exception as exc:  # noqa: BLE001 — 另一路输出仍可能可用
                errors.append(f"logs:{type(exc).__name__}")
            try:
                self._run(
                    ["kernels", "output", ref, "-p", str(output_dir), "-q", "-o"],
                    env,
                    timeout=300,
                )
                for path in sorted(output_dir.rglob("*")):
                    if path.is_file():
                        rel = path.relative_to(output_dir).as_posix()
                        files[f"output/{rel}"] = path.read_bytes()
            except Exception as exc:  # noqa: BLE001 — logs 仍可能可用
                errors.append(f"output:{type(exc).__name__}")
        if not files:
            raise RuntimeError(";".join(errors) or "empty_diagnostics")
        if errors:
            files["fetch_errors.txt"] = ("\n".join(errors) + "\n").encode()
        return files

    def datasets_create(self, dataset: NonceDataset, env: dict[str, str]) -> None:
        self._run(["datasets", "create", "-p", str(dataset.path)], env)

    def datasets_version(self, dataset: NonceDataset, env: dict[str, str]) -> None:
        self._run(
            ["datasets", "version", "-p", str(dataset.path), "-m", "refresh nonce claim"],
            env,
        )

    def datasets_upsert(self, dataset: NonceDataset, env: dict[str, str]) -> None:
        try:
            self.datasets_create(dataset, env)
        except Exception:
            self.datasets_version(dataset, env)

    def datasets_delete(self, ref: str, env: dict[str, str]) -> None:
        # Kaggle CLI 2.x takes the dataset ref as a positional argument.
        self._run(["datasets", "delete", ref, "-y"], env, timeout=120)

    def datasets_status(self, ref: str, env: dict[str, str]) -> str:
        return parse_dataset_status(
            self._run(["datasets", "status", ref], env, timeout=120)
        )

    def datasets_files(self, ref: str, env: dict[str, str]) -> str:
        """列出 dataset 文件清单（用于确认 claim 文件已可挂载，不只看 status）。"""
        return self._run(["datasets", "files", ref], env, timeout=120)

    def datasets_fetch_file(self, ref: str, filename: str, env: dict[str, str]) -> bytes:
        """下载 dataset 并读取单个文件字节，用于核对 claim 是否为本次新版本。

        ``datasets download`` 得到 zip 后按 basename 精确取 member；整段过程在
        临时目录内完成，异常只带类型与参数（不含 nonce 明文）。
        """
        name = str(filename or "").strip().lower()
        if not name:
            raise ValueError("empty_dataset_filename")
        with tempfile.TemporaryDirectory(prefix="kaggle-dataset-verify-") as root:
            self._run(
                ["datasets", "download", "-d", ref, "-p", root, "--force"],
                env,
                timeout=300,
            )
            archives = sorted(Path(root).glob("*.zip"))
            if not archives:
                raise RuntimeError("dataset_download_no_archive")
            with zipfile.ZipFile(archives[0]) as zf:
                for member in zf.infolist():
                    if member.is_dir():
                        continue
                    if Path(member.filename).name.lower() == name:
                        return zf.read(member)
            raise RuntimeError("dataset_file_not_found")


# —— 控制器 ——


class KaggleLeaseController:
    """按 tick 推进 Kaggle 租约生命周期；依赖全部可注入。"""

    def __init__(
        self,
        cfg: KaggleLeaseConfig,
        accounts: list[KaggleAccount],
        *,
        api: Any,
        store: LeaseStore,
        budget: StartBudget,
        claimer: Any,
        channel: KernelNonceChannel,
        builder: KernelBuilder,
        session_count: Callable[[dict[str, Any]], int | None] | None = None,
        relay_health_probe: Callable[[dict[str, Any]], bool | None] | None = None,
        supply_state: Any = None,
        supply_state_path: str | Path | None = None,
        now: Callable[[], float] = time.time,
        sleep: Callable[[float], None] | None = None,
        monotonic: Callable[[], float] | None = None,
    ):
        self.cfg = cfg
        self.accounts = accounts
        self.api = api
        self.store = store
        self.budget = budget
        self.claimer = claimer
        self.channel = channel
        self.builder = builder
        # 排空判断用的会话数来源。未注入（生产 CLI/主进程默认）时 ``_tick_lease``
        # 沿用既有时间口径（``drain_grace``），行为不变；提前 drain（desync）缺
        # 会话数时另行拨 relay ``/v1/health`` 取真实值（见 ``_desync_sessions``），
        # 拿不到就是 None → 不提前排空。
        self._session_count_injected = session_count is not None
        self._session_count = session_count or (lambda rec: None)
        # 健康探针注入点（测试/离线）：None 时每 tick 拨 relay 端口 /v1/health。
        self._relay_health_probe = relay_health_probe
        self._now = now
        self._sleep = sleep if sleep is not None else time.sleep
        self._monotonic = monotonic if monotonic is not None else time.monotonic
        self._last_error = ""
        #: 本 tick 的 push/预算事件，供 reconcile 末尾的统一决策行使用。
        self._round_events: list[dict[str, Any]] = []
        #: stagger 日志抑制表：key → 上次打印时刻（避免每 tick 刷屏）。
        self._stagger_log_at: dict[str, float] = {}
        # 内存中的 nonce 明文（按租约 id）：只在 push 成功后短暂持有，用于判断 claim
        # 是否已被消费；绝不写入租约文件/日志/快照，删除 dataset 后立即丢弃。
        self._pending_claims: dict[str, str] = {}
        # 短线熔断状态（复用 supply_policy.SupplyState / record_death，跨重启持久）。
        self._supply_state = supply_state
        self._supply_state_path = (
            Path(supply_state_path).expanduser() if supply_state_path else None
        )
        if self._supply_state is None:
            try:
                import supply_policy as sp

                spath = self._supply_state_path or self._default_supply_state_path()
                self._supply_state = sp.SupplyState.load(spath)
                self._supply_state_path = spath
            except Exception as exc:  # noqa: BLE001 — 熔断状态不可用不拖垮控制器
                self._supply_state = None
                _log(f"supply_state_load_failed err={type(exc).__name__}")

    def _default_supply_state_path(self) -> Path:
        """熔断状态与租约配置同目录：优先 state_dir，其次 state_file 的目录。"""
        if self.cfg.state_dir:
            return Path(self.cfg.state_dir).expanduser() / "supply-state.json"
        state_file = str(getattr(self.cfg, "state_file", "") or "")
        if state_file:
            return Path(state_file).expanduser().parent / "supply-state.json"
        try:
            import supply_policy as sp

            return sp.default_state_path()
        except Exception:  # noqa: BLE001
            return config.state_dir() / "supply-state.json"

    def _starts_limit(self, account: KaggleAccount) -> int:
        """账号日启动上限；0=不限制（默认），由熔断器保护。"""
        return max(
            0,
            _as_int(
                getattr(account, "max_starts_per_day", DEFAULT_MAX_STARTS_PER_DAY),
                DEFAULT_MAX_STARTS_PER_DAY,
            ),
        )

    def _circuit_block_reason(self, account: KaggleAccount, now: float) -> str:
        """短线熔断是否阻断该账号；返回原因串或空串。"""
        state = self._supply_state
        if state is None:
            return ""
        try:
            import rotation as rot
            import supply_policy as sp

            if not sp.circuit_open(state, "kaggle", account.slug, now):
                return ""
            entry = state.accounts.get(sp.acct_key("kaggle", account.slug)) or {}
            # 同一 tick 内的整批死亡（例如 5 槽同批 kernel_error）必须允许
            # 同批补齐 5 台；熔断从下一 tick 的创建请求起生效，避免空窗。
            if float(entry.get("last_death_at") or 0.0) >= float(now):
                return ""
            failures = sp.short_lived_failures(state, "kaggle", account.slug)
            limit = self._starts_limit(account)
            # 不限制（0）没有日预算刹车，单次短命死亡即熔断；
            # 显式有限上限保留单次 kernel_error 接班余量，连续 3 次才熔断。
            required = 1 if limit <= 0 else int(rot.SHORT_LIVED_TRIP_COUNT)
            if failures < required:
                return ""
            remain_s = sp.circuit_remaining_s(state, "kaggle", account.slug, now)
            return f"circuit_open:{int(remain_s)}s:failures={failures}"
        except Exception as exc:  # noqa: BLE001 — 熔断判定异常不阻断主流程
            _log(f"circuit_check_failed err={type(exc).__name__}")
            return ""

    def _record_circuit_death(
        self, rec: dict[str, Any], reason: str, now: float, *, lost: bool
    ) -> None:
        """把丢失/正常寿命结束记入短线熔断（复用 supply_policy.record_death）。"""
        state = self._supply_state
        if state is None:
            return
        if not lost and reason not in ("session_max", "drained", "lead_handover_drain"):
            return
        try:
            import supply_policy as sp

            account = str(rec.get("account") or "")
            entry = state.accounts.get(sp.acct_key("kaggle", account)) or {}
            # 同一时间戳的整批死亡（例如 5 槽同批 queue_timeout）按一次事故
            # 记账，避免把一次同步批次放大成连续 5 次失败、误熔断 2h。
            if float(entry.get("last_death_at") or 0.0) >= float(now):
                return
            started = _as_float(rec.get("started_at"))
            if started <= 0:
                started = _as_float(rec.get("activated_at"))
            if started <= 0:
                started = _as_float(rec.get("started"))
            lifetime = max(0.0, float(now) - started) if started > 0 else None
            sp.record_death(
                state,
                "kaggle",
                account,
                lifetime,
                now,
            )
            if self._supply_state_path is not None:
                state.save(self._supply_state_path)
        except Exception as exc:  # noqa: BLE001 — 熔断记账失败不阻断退休
            _log(f"circuit_record_failed err={type(exc).__name__}")

    def _stagger_log(self, key: str, msg: str, now: float) -> None:
        """按 key 抑制的 stagger 日志（同键 30min 一条，避免 60s tick 刷屏）。"""
        last = self._stagger_log_at.get(key, 0.0)
        if last and now - last < STAGGER_WAIT_LOG_INTERVAL_S:
            return
        self._stagger_log_at[key] = now
        _log(msg)

    def _sentinel_marker(self) -> dict[str, Any]:
        return sentinel.load_marker()

    def _apply_sentinel(self, rec: dict[str, Any], marker: dict[str, Any], now: float) -> None:
        if not sentinel.is_sentinel(rec, marker):
            return
        rec["provider"] = "kaggle"
        rec["sentinel"] = True
        sentinel.apply_policy(rec, now)
        rec["sentinel_mode"] = sentinel.kaggle_sentinel_mode(rec)
        row = sentinel.marker_lease(marker, str(rec.get("id") or ""))
        if row is not None and row.get("since"):
            rec.setdefault("sentinel_since", row["since"])

    def _settle_lost_sentinel(self, rec: dict[str, Any], marker: dict[str, Any]) -> None:
        if sentinel.is_sentinel(rec, marker):
            rec["successor_needed"] = sentinel.takeover_allowed(rec, marker)
            self.store.upsert(rec)

    def _sentinel_slot(self, account: KaggleAccount, marker: dict[str, Any]) -> int | None:
        rows = marker.get("leases") if isinstance(marker, dict) else None
        enabled = isinstance(rows, dict) and any(
            isinstance(row, dict) and str(row.get("provider") or "kaggle").lower() == "kaggle"
            for row in rows.values()
        )
        return sentinel.sentinel_slot(account.max_concurrent, enabled=enabled)

    # —— 账号 / 环境 ——

    def _env(self, account: KaggleAccount, nonce: str = "") -> dict[str, str]:
        nonce_env = self.channel.push_env(nonce, self.cfg.claim_url, self.cfg.claim_backend) if nonce else {}
        return _push_env(account, nonce_env, self.cfg)

    def _delete_nonce_dataset(self, rec: dict[str, Any], now: float) -> bool:
        rec_id = str(rec.get("id") or "")
        ref = str(rec.get("nonce_dataset") or "")
        if not ref:
            self._pending_claims.pop(rec_id, None)
            return True
        account = self._account(rec.get("account") or "") or KaggleAccount(
            slug=rec.get("account") or ""
        )
        env = self._env(account)
        try:
            self.api.datasets_delete(ref, env)
        except Exception as exc:  # noqa: BLE001 — cleanup failure is recorded, never swallowed
            detail = _redact(
                str(exc),
                env.get("KAGGLE_KEY", ""),
                env.get("KAGGLE_API_TOKEN", ""),
                env.get("KAGGLE_USERNAME", ""),
            )[:300]
            detail = _redact(f"dataset_delete_failed:{type(exc).__name__}")
            prior = str(rec.get("last_error") or "")
            rec["last_error"] = f"{prior};{detail}" if prior else detail
            rec["updated"] = now
            self._last_error = rec["last_error"]
            self.store.upsert(rec)
            _log(f"dataset_delete_failed id={rec.get('id')} err={type(exc).__name__} detail={detail}")
            return False
        rec["nonce_dataset_deleted_at"] = int(now)
        rec["nonce_dataset"] = ""
        self._pending_claims.pop(str(rec.get("id") or ""), None)
        return True

    def _account(self, slug: str) -> KaggleAccount | None:
        return account_by_slug(self.accounts, slug)

    def _holding(self, account: KaggleAccount, slot: int) -> dict[str, Any] | None:
        for rec in self.store.all():
            if (
                rec.get("account") == account.slug
                and _as_int(rec.get("slot")) == slot
                and rec.get("status") in LIVE_STATUSES
            ):
                return rec
        return None

    # —— nonce dataset ready 等待 ——

    def _wait_for_nonce_dataset_ready(
        self, ref: str, env: dict[str, str], expected_nonce: str = ""
    ) -> float:
        """轮询状态/清单/远端 nonce，确认本次新版本才放行（有界）；只返回耗时。

        Kaggle ``datasets status ready`` 只表示 dataset 处理完成，不等于 kernel
        ``/kaggle/input`` 已挂载（2026-12-07 实证：ready 2s 后 kernel 600s 仍无文件）。
        因此 ready 之后还要求 ``datasets files`` 清单出现 ``bridge-claim.json``，
        并且（F2）远端 claim 文件里的 nonce 必须等于刚签发/写入的 nonce：
        slot 复用时旧版本的 ready + 旧文件清单不再被误判为新版本就绪。
        注入面缺文件 API 或缺 nonce 时退回旧判定（兼容旧 mock），生产 CLI 面始终核验。
        超时或终态失败抛错，由 ``_start_lease`` 的既有 push_failed 清理路径删 dataset。
        """
        status_fn = getattr(self.api, "datasets_status", None)
        if status_fn is None:
            status_fn = getattr(self.api, "dataset_status", None)
        files_fn = getattr(self.api, "datasets_files", None)
        if files_fn is None:
            files_fn = getattr(self.api, "dataset_files", None)
        verify_fn = getattr(self.api, "datasets_fetch_file", None)
        if verify_fn is None:
            verify_fn = getattr(self.api, "dataset_fetch_file", None)
        claim_file = str(getattr(self.cfg, "dataset_claim_file", DATASET_CLAIM_FILE) or DATASET_CLAIM_FILE)
        expected = str(expected_nonce or "")
        if status_fn is None:
            _log(f"dataset_ready_skip ref={ref} reason=no_datasets_status_api dataset_ready_wait_s=0")
            return 0.0
        if files_fn is None:
            _log(f"dataset_files_skip ref={ref} reason=no_datasets_files_api file={claim_file}")
        if verify_fn is None or not expected:
            _log(f"dataset_nonce_verify_skip ref={ref} reason=no_fetch_api_or_nonce")
        timeout_s = max(
            0.0, _as_float(getattr(self.cfg, "dataset_ready_timeout_s", DEFAULT_DATASET_READY_TIMEOUT_S))
        )
        poll_s = max(
            0.0, _as_float(getattr(self.cfg, "dataset_ready_poll_s", DEFAULT_DATASET_READY_POLL_S))
        )
        start = self._monotonic()
        polls = 0
        while True:
            polls += 1
            try:
                status = parse_dataset_status(status_fn(ref, env))
            except Exception as exc:  # noqa: BLE001 — 瞬时轮询失败按未就绪继续等到截止
                status = "unknown"
                _log(
                    f"dataset_ready_wait ref={ref} status=unknown "
                    f"err={type(exc).__name__} polls={polls}"
                )
            elapsed = max(0.0, self._monotonic() - start)
            if status in ("failed", "deleted"):
                _log(
                    f"dataset_ready_failed ref={ref} status={status} "
                    f"dataset_ready_wait_s={elapsed:.1f} polls={polls}"
                )
                raise RuntimeError(f"dataset_status_{status}")

            file_missing = 0
            nonce_stale = 0
            ready = status == "ready"
            if ready:
                file_visible = files_fn is None
                if files_fn is not None:
                    try:
                        file_visible = dataset_file_listed(files_fn(ref, env), claim_file)
                    except Exception as exc:  # noqa: BLE001 — 清单瞬时失败按未就绪继续等
                        file_visible = False
                        _log(
                            f"dataset_files_wait ref={ref} err={type(exc).__name__} polls={polls}"
                        )
                if not file_visible:
                    ready = False
                    file_missing = 1
                elif verify_fn is not None and expected:
                    try:
                        nonce_ok = parse_claim_nonce(verify_fn(ref, claim_file, env)) == expected
                    except Exception as exc:  # noqa: BLE001 — 瞬时取文件失败按未刷新继续等
                        nonce_ok = False
                        _log(
                            f"dataset_nonce_wait ref={ref} err={type(exc).__name__} polls={polls}"
                        )
                    if not nonce_ok:
                        ready = False
                        nonce_stale = 1

            if ready:
                verified = 1 if verify_fn is not None and expected else 0
                _log(
                    f"dataset_ready ref={ref} dataset_ready_wait_s={elapsed:.1f} "
                    f"polls={polls} file={claim_file} nonce_verified={verified}"
                )
                return elapsed
            if elapsed >= timeout_s:
                _log(
                    f"dataset_ready_timeout ref={ref} status={status} "
                    f"file_missing={file_missing} nonce_stale={nonce_stale} "
                    f"dataset_ready_wait_s={elapsed:.1f} timeout_s={timeout_s:.1f} polls={polls}"
                )
                raise TimeoutError("dataset_ready_timeout")
            if file_missing:
                _log(
                    f"dataset_ready_wait ref={ref} status=ready file_missing=1 "
                    f"dataset_ready_wait_s={elapsed:.1f} polls={polls}"
                )
            elif nonce_stale:
                _log(
                    f"dataset_ready_wait ref={ref} status=ready nonce_stale=1 "
                    f"dataset_ready_wait_s={elapsed:.1f} polls={polls}"
                )
            else:
                _log(
                    f"dataset_ready_wait ref={ref} status={status} "
                    f"dataset_ready_wait_s={elapsed:.1f} polls={polls}"
                )
            self._sleep(min(poll_s, timeout_s - elapsed) if poll_s > 0 else 0.0)

    # —— 启动一个租约 ——

    def _register_name_for(self, account: KaggleAccount, slot: int, lease_id: str) -> tuple[str, str]:
        """解析 serve 注册名与其模式，返回 ``(name, name_mode)``。

        多槽位账号必须逐槽位唯一（``kaggle-<slug>[-N]``，与
        ``harness/relay-backends`` 的 5 份策略端口一一对应）；单槽位账号保持
        ``register_name_from_lease_id`` 派生的裸 ``kaggle``（P1 行为不变）。

        共用裸名的后果是决定性的：relay 对同名注册是后到顶替
        （REGISTER-REPLACED），5 个槽位轮番注册只会留下 1 个 agent，其余槽位
        端口持续“空载拒绝连接”。名称来源与模式写进 started 日志
        （``name_mode=slot|shared``），使“agents 只有 1 个”可按行归因。
        """
        if self.cfg.per_slot_names_for(account):
            return backend_name(account.slug, slot), "slot"
        return (
            register_name_from_lease_id(lease_id) or backend_name(account.slug, slot), "shared"
        )

    def _start_lease(
        self, account: KaggleAccount, now: float, slot: int = 0, predecessor: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        limit = self._starts_limit(account)
        circuit_reason = self._circuit_block_reason(account, now)
        if circuit_reason:
            self._round_events.append(
                {
                    "account": account.slug,
                    "action": "circuit_blocked",
                    "reason": circuit_reason,
                }
            )
            _log(
                f"circuit_open account={account.slug} reason={circuit_reason} "
                f"max_starts_per_day={limit}"
            )
            return None
        if not self.budget.consume(account.slug, now, limit):
            self._round_events.append({"account": account.slug, "action": "budget_blocked"})
            _log(f"budget_exhausted account={account.slug} day={utc_day(now)}")
            return None
        slug = kernel_slug(account.slug, slot, now)
        dataset_slug_suffix = (
            nonce_dataset_slug_suffix(slot, now) if self.cfg.nonce_dataset_unique else ""
        )
        nonce = ""
        nonce_dataset: NonceDataset | None = None
        dataset_root: Path | None = None
        dataset_ready_wait_s = 0.0
        dataset_settle_wait_s = 0.0
        try:
            if not account.token_file:
                raise ValueError(f"账号 {account.slug} 未配置 token_file")
            nonce = self.claimer.issue(self.cfg.claim_backend, self.cfg.claim_ttl_s)
            lease_id = f"{account.owner}/{slug}"
            register_name, name_mode = self._register_name_for(account, slot, lease_id)
            if self.channel.uses_dataset:
                dataset_root = Path(tempfile.mkdtemp(prefix="kaggle-nonce-"))
                nonce_dataset = self.channel.build_dataset(
                    dataset_root,
                    owner=account.owner,
                    slot=slot,
                    claim_url=self.cfg.claim_url,
                    claim_backend=self.cfg.claim_backend,
                    lease_id=lease_id,
                    nonce=nonce,
                    slug_suffix=dataset_slug_suffix,
                    register_name=register_name,
                )
                env = self._env(account)
                self.api.datasets_upsert(nonce_dataset, env)
                dataset_ready_wait_s = self._wait_for_nonce_dataset_ready(
                    nonce_dataset.ref, env, nonce
                )
                # 平台传播沉降：ready + nonce 已刷新后仍留 10–30s，再推 kernel。
                dataset_settle_wait_s = max(
                    0.0,
                    _as_float(
                        getattr(self.cfg, "dataset_settle_s", DEFAULT_DATASET_SETTLE_S)
                    ),
                )
                if dataset_settle_wait_s > 0:
                    _log(
                        f"dataset_settle ref={nonce_dataset.ref} "
                        f"dataset_settle_wait_s={dataset_settle_wait_s:.1f}"
                    )
                    self._sleep(dataset_settle_wait_s)
                spec = self.builder.build(
                    account, slug, self.cfg, self.channel, [nonce_dataset.ref]
                )
            else:
                spec = self.builder.build(account, slug, self.cfg, self.channel)
                env = self._env(account, nonce)
            self.api.push(spec, env)
            if nonce:
                # 只在内存里留到 claim 被消费/删除 dataset；不写任何文件或日志。
                self._pending_claims[spec.ref] = nonce
            if self.builder.root is None:
                shutil.rmtree(spec.workdir, ignore_errors=True)
        except Exception as exc:  # noqa: BLE001 — push 失败不拖垮整个 tick
            detail = _missing_path_suffix(exc)
            # 路径是诊断关键信息，只替换已知 nonce，不做通用 token 形脱敏
            # （否则长随机目录名会被打成 <redacted-token>，反而丢失确切路径）。
            safe_detail = detail.replace(nonce, "<redacted>") if nonce else detail
            self._last_error = f"push_failed:{type(exc).__name__}{safe_detail}"
            if nonce_dataset is not None:
                try:
                    self.api.datasets_delete(nonce_dataset.ref, self._env(account))
                except Exception as cleanup_exc:  # noqa: BLE001 — preserve create/push failure
                    self._last_error = _redact(
                        f"push_failed:{type(exc).__name__};dataset_delete_failed:{type(cleanup_exc).__name__}",
                        nonce,
                    )
                    _log(
                        f"dataset_delete_failed account={account.slug} err={type(cleanup_exc).__name__}"
                    )
            self._round_events.append(
                {
                    "account": account.slug,
                    "action": "push_failed",
                    "error": self._last_error,
                }
            )
            _log(
                f"push_failed account={account.slug} "
                f"err={type(exc).__name__}{safe_detail}"
            )
            return None
        finally:
            if dataset_root is not None:
                shutil.rmtree(dataset_root, ignore_errors=True)
            nonce = ""  # 尽早丢掉明文引用（Python 不保证擦除，但不再持有）
        rec = {
            "id": spec.ref,
            # Backend 即 serve 注册名：默认由 lease_id 派生（一等池裸 kaggle，
            # 保持 P1）；开启 per_slot_register_names 时改用槽位 backend_name，
            # 与 relay-backends 的 5 份模板端口一一对应。
            "backend": register_name,
            "account": account.slug,
            "slot": slot,
            "kernel_slug": slug,
            "ref": spec.ref,
            "status": LEASE_STARTING,
            "role": "active",
            "accelerator": "CPU",
            "endpoint": "",
            "created": now,
            "pushed_at": now,
            "started_at": 0,
            "activated_at": 0,
            "started": now,
            "finished": 0,
            "reclaimed_at": 0,
            "reclaim_reason": "",
            "updated": now,
            "expires_at": int(now + self.cfg.session_max_s),
            "drain_at": int(now + self.cfg.drain_at_s),
            "draining": False,
            "draining_since": 0,
            "degraded": False,
            "probe_failures": 0,
            "status_error_since": 0,
            "last_probe_at": now,
            "last_status": "queued",
            "last_error": "",
            "lost_reason": "",
            "successor_needed": False,
            "successor_attempts": 0,
            "predecessor": (predecessor or {}).get("id") or "",
            "nonce_dataset": nonce_dataset.ref if nonce_dataset is not None else "",
            "nonce_dataset_deleted_at": 0,
            "dataset_ready_wait_s": int(round(dataset_ready_wait_s)),
            "dataset_settle_wait_s": int(round(dataset_settle_wait_s)),
            "provider": "kaggle",
            "generation": _as_int((predecessor or {}).get("generation"), 0) + 1,
        }
        self._apply_sentinel(rec, self._sentinel_marker(), now)
        self.store.upsert(rec)
        self._round_events.append(
            {"account": account.slug, "action": "pushed", "ref": rec["ref"]}
        )
        _log(
            f"started account={account.slug} backend={rec['backend']} "
            f"name_mode={name_mode} slot={slot} ref={rec['ref']}"
        )
        survival_log.record(
            "kaggle",
            rec["account"],
            rec["id"],
            survival_log.EVENT_REGISTER_START,
            {"backend": rec["backend"], "slot": slot, "ref": rec["ref"],
             "predecessor": rec["predecessor"]},
            ts=now,
        )
        return rec

    # —— 死亡 / 退休 ——

    def _capture_kernel_error(self, rec: dict[str, Any], now: float) -> None:
        """在删除 kernel 前抓取 logs/output，并将脱敏结果写入 state 目录。

        抓取或落盘失败只写入 `last_error`（含异常类型），不抛错、不阻塞
        后续删除 kernel 与接班逻辑。
        """
        account = self._account(rec.get("account") or "") or KaggleAccount(
            slug=rec.get("account") or ""
        )
        try:
            env = self._env(account)
            files = self.api.fetch_kernel_diagnostics(rec["ref"], env)
            if not isinstance(files, dict) or not files:
                raise RuntimeError("empty_diagnostics")
            root = self.cfg.account_state_dir()
            root.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(root, 0o700)
            except OSError:
                pass
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(now))
            safe_ref = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(rec["ref"]))
            path = root / f"kaggle-kernel-error-{safe_ref}-{stamp}.log"
            lines = [
                f"kernel_ref={safe_ref}",
                f"captured_at={stamp}",
                "lost_reason=kernel_error",
                f"last_status={rec.get('last_status') or ''}",
                f"pushed_at={int(_as_float(rec.get('pushed_at')))}",
                f"started_at={int(_as_float(rec.get('started_at')))}",
                f"queue_latency_s={int(_as_float(rec.get('queue_latency_s')))}",
                f"nonce_dataset={rec.get('nonce_dataset') or ''}",
            ]
            secrets = [
                env.get("KAGGLE_KEY", ""),
                env.get("KAGGLE_API_TOKEN", ""),
                env.get("KAGGLE_USERNAME", ""),
            ]
            for name, data in sorted(files.items()):
                lines.extend([f"\n===== {name} =====", _redact_bytes(bytes(data), *secrets)])
            payload = ("\n".join(lines) + "\n").encode("utf-8")
            _atomic_write_bytes(path, payload)
            rec["kernel_error_log"] = str(path)
            rec["last_error"] = f"kernel_error_diagnostics_saved:{path.name}"
            self._last_error = rec["last_error"]
            return
        except Exception as exc:  # noqa: BLE001 — capture failure is part of state
            rec["last_error"] = f"kernel_error_diagnostics_failed:{type(exc).__name__}"
            self._last_error = rec["last_error"]
            _log(f"kernel_error_diagnostics_failed id={rec.get('id')} err={type(exc).__name__}")

    def _retire(self, rec: dict[str, Any], reason: str, now: float, *, lost: bool) -> None:
        rec["status"] = LEASE_LOST if lost else LEASE_STOPPED
        rec["lost_reason"] = reason
        rec["draining"] = False
        rec["finished"] = int(now)
        rec["reclaimed_at"] = int(now)
        rec["reclaim_reason"] = str(reason)
        rec["updated"] = now
        # 2026-12-13 lead time：退休时同槽已有 live 后继（提前推送/已就绪）则不再
        # 标 successor_needed，避免同一替代链再 push 一次（白烧一次 starts 预算，
        # 并突破并发上限）。只看 live：已死/已停的后继不算，仍需要接班。
        # 2026-12-14 successor 覆盖：链接之外再算账号维度（见 _account_coverage）。
        # 现场问题：max_concurrent 临时抬到 10 时 _ensure_pool 推的 successor 在
        # slot5-9、无 predecessor，旧批 slot0-4 同步退休时链接式判定认不出 → 又推
        # 5 台，形成 5 active + 5 queued 的常驻流水线。账号级判定按 live 总数，
        # 异槽/无链接的存量 queued successor 一样能认出来。
        account = self._account(rec.get("account") or "") or KaggleAccount(slug=rec["account"])
        live_successor, covered_by, coverage = self._live_successor_for_retire(rec)
        if live_successor is not None:
            rec["successor_needed"] = False
            rec["successor_ref"] = str(live_successor.get("id") or "")
            rec["successor_reused"] = True
            rec["successor_since"] = 0
            rec["successor_covered_by"] = covered_by
            rec["successor_covering"] = coverage["covering"] if covered_by == "account_live" else []
            rec["successor_coverage"] = {
                "live_before": coverage["live_before"],
                "live_after": coverage["live_after"],
                "cap": coverage["cap"],
            }
            if covered_by == "account_live":
                _log(
                    f"successor_covered id={rec['id']} account={rec['account']} "
                    f"slot={_as_int(rec.get('slot'), 0)} live_after={coverage['live_after']} "
                    f"cap={coverage['cap']} reused_slot={_as_int(live_successor.get('slot'), 0)}"
                )
        else:
            rec["successor_needed"] = True
            rec["successor_since"] = int(now)
            rec["successor_covered_by"] = ""
            rec["successor_covering"] = []
            rec["successor_coverage"] = {
                "live_before": coverage["live_before"],
                "live_after": coverage["live_after"],
                "cap": coverage["cap"],
            }
        if reason == "kernel_error":
            self._capture_kernel_error(rec, now)
        try:
            self.api.delete(rec["ref"], self._env(account))
        except Exception as exc:  # noqa: BLE001 — 删不掉也按终态记账
            detail = _redact(f"delete_failed:{type(exc).__name__}")
            prior = str(rec.get("last_error") or "")
            rec["last_error"] = f"{prior};{detail}" if prior else detail
        self._delete_nonce_dataset(rec, now)
        self.store.upsert(rec)
        _log(f"retired id={rec['id']} reason={reason} lost={lost}")
        survival_log.record(
            "kaggle",
            rec.get("account") or "",
            rec["id"],
            survival_log.EVENT_DEATH,
            {"cause": reason, "lost": bool(lost)},
            ts=now,
        )
        self._record_circuit_death(rec, reason, now, lost=lost)

    # —— nonce dataset 延迟删除 ——

    def _claim_consumed(self, nonce: str) -> bool:
        """查询 claim nonce 是否已被 kernel 消费；无查询能力时返回 False。"""
        checker = getattr(self.claimer, "is_consumed", None)
        if checker is None or not nonce:
            return False
        try:
            return bool(checker(nonce, self.cfg.claim_backend))
        except Exception as exc:  # noqa: BLE001 — 查询失败按未消费处理，不删 dataset
            _log(f"claim_consumed_check_failed err={type(exc).__name__}")
            return False

    def _maybe_delete_nonce_dataset(self, rec: dict[str, Any], now: float) -> None:
        """claim 被消费后删除 nonce dataset；未消费时保留，避免挂载快照缺文件。

        正常路径：bootstrap 读到 ``bridge-claim.json`` 并领取 relay 配置后 nonce 置
        used，下一次 tick 即删 dataset。兜底：控制器重启丢失内存 nonce，或 claim
        始终未被消费时，在 ``nonce_dataset_delete_grace_s`` 后删除，避免 dataset
        泄漏；未消费且 kernel 卡住的路径会先由 register_timeout 退休并删 dataset。
        """
        ref = str(rec.get("nonce_dataset") or "")
        if not ref:
            return
        rec_id = str(rec.get("id") or "")
        nonce = self._pending_claims.get(rec_id, "")
        if nonce and self._claim_consumed(nonce):
            self._delete_nonce_dataset(rec, now)
            return
        grace = max(
            0.0,
            _as_float(
                getattr(
                    self.cfg,
                    "nonce_dataset_delete_grace_s",
                    DEFAULT_NONCE_DATASET_DELETE_GRACE_S,
                )
            ),
        )
        started_at = _as_float(rec.get("started_at"))
        if grace > 0 and started_at > 0 and now - started_at >= grace:
            _log(
                f"nonce_dataset_delete_fallback id={rec_id} "
                f"grace_s={grace:.0f} started_at={int(started_at)}"
            )
            self._delete_nonce_dataset(rec, now)

    # —— 单租约推进 ——

    def _tick_lease(self, rec: dict[str, Any], now: float) -> None:
        account = self._account(rec.get("account") or "")
        if account is None:
            return
        try:
            status = self.api.status(rec["ref"], self._env(account))
        except Exception as exc:  # noqa: BLE001 — 轮询失败先累计，持续超阈才判死
            rec["probe_failures"] = _as_int(rec.get("probe_failures")) + 1
            rec["degraded"] = rec["probe_failures"] >= 2
            rec["last_error"] = _redact(f"status_error:{type(exc).__name__}")
            rec["updated"] = now
            since_error = _as_float(rec.get("status_error_since"))
            if since_error <= 0:
                since_error = now  # 本轮 status 失败序列的起点（成功后清零）
                rec["status_error_since"] = int(now)
            # 兜底退休：status API 对某 kernel 持续抛错时，queue/register 超时都
            # 判不到（它们在 status 成功返回后才跑），槽位会永久卡死。双条件同时
            # 满足才 retire(lost) 走原有 successor 路径：
            #   1) 连续失败 >= status_error_min_failures（防稀疏轮询误杀）；
            #   2) 失败已持续 >= status_error_timeout_s（熬过平台接口抖动）。
            # 阈值选型沿用现有耐心语义：timeout 默认 7200s = 4×register_timeout_s，
            # 仅 queue_timeout_s 的 1/4——比"仍在排队"的 8h 耐心短（观测不到状态
            # 比排不上队更该退），但远长于平台接口抖动，且额外要求 15 次连续
            # 失败；误 retire 会删掉可能健康的 kernel 并烧一次 successor push，
            # 所以宁保守。
            if (
                rec["probe_failures"] >= self.cfg.status_error_min_failures
                and now - since_error >= self.cfg.status_error_timeout_s
            ):
                rec["status_error_timeout"] = True
                _log(
                    f"status_error_timeout id={rec['id']} "
                    f"failures={rec['probe_failures']} "
                    f"sustained_s={int(now - since_error)} "
                    f"limit={self.cfg.status_error_timeout_s}s "
                    f"min_failures={self.cfg.status_error_min_failures} "
                    f"last_error={rec['last_error']}"
                )
                # 日志里 status_error_timeout 与 queue_timeout / register_timeout
                # 可区分：lost_reason 与 started/log 行都带具体原因。
                self._retire(rec, "status_error_timeout", now, lost=True)
                self._settle_lost_sentinel(rec, self._sentinel_marker())
                return
            self.store.upsert(rec)
            return
        rec["last_status"] = status
        rec["probe_failures"] = 0
        rec["degraded"] = False
        rec["status_error_since"] = 0
        rec["last_probe_at"] = now
        rec["updated"] = now

        since_push = now - _as_float(rec.get("pushed_at"))
        # 1) kernel 终态 → 死亡
        marker = self._sentinel_marker()
        self._apply_sentinel(rec, marker, now)
        if status in ("complete", "error", "canceled", "failed"):
            self._retire(rec, f"kernel_{status}", now, lost=True)
            self._settle_lost_sentinel(rec, marker)
            return
        # 2) QUEUED 超时 → 判 queue_timeout（attempt3：>69 分钟仍 QUEUED，health 503）。
        #    push->active 预算 8 分钟；15 分钟仍排不上就没必要继续等，直接接班。
        if rec.get("status") == LEASE_STARTING and status == "queued":
            # 仍在排队：queue_latency_s 只是已流逝时间（删失样本），UI/审计可看
            # 但绝不能进 p50/p95 样本池（见 _queue_latency_samples 的清洗）。
            rec["queue_latency_s"] = int(max(0.0, since_push))
            rec["queue_latency_censored"] = True
            rec["queue_completed"] = False
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_QUEUED,
                {"latency_s": rec["queue_latency_s"]}, ts=now,
            )
            if since_push >= self.cfg.queue_timeout_s:
                rec["queue_timeout"] = True
                _log(
                    f"queue_timeout id={rec['id']} latency={rec['queue_latency_s']}s "
                    f"limit={self.cfg.queue_timeout_s}s"
                )
                self._retire(rec, "queue_timeout", now, lost=True)
                self._settle_lost_sentinel(rec, marker)
                return
        # 3) REGISTER 超时 → 死亡（按首次 RUNNING 时刻计；旧记录无 started_at 回退 pushed_at）。
        #    本 tick 已观测到 running 时先走激活分支（写入 started_at），不在此判死；
        #    仍 queued 时由 queue_timeout 统辖（长排队耐心内不因 register 超时退休）。
        if rec.get("status") == LEASE_STARTING and status not in ("running", "queued"):
            started_at = _as_float(rec.get("started_at"))
            register_base = started_at if started_at > 0 else _as_float(rec.get("pushed_at"))
            if now > register_base + self.cfg.register_timeout_s:
                # queued/unknown 都算没 REGISTER 上；控制面没等到 bridge serve 心跳。
                self._retire(rec, "register_timeout", now, lost=True)
                self._settle_lost_sentinel(rec, marker)
                return
        if rec.get("status") == LEASE_STARTING and status == "running":
            if _as_float(rec.get("started_at")) <= 0:
                rec["started_at"] = now  # 首次观测到 RUNNING 的时刻
            if _as_float(rec.get("activated_at")) <= 0:
                rec["activated_at"] = int(now)
            rec["queue_latency_s"] = int(max(0.0, since_push))
            # 观测到 RUNNING：排队已完成，这个 queue_latency_s 才是实测样本。
            rec["queue_latency_censored"] = False
            rec["queue_completed"] = True
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_RUNNING,
                {"queue_latency_s": rec["queue_latency_s"]}, ts=now,
            )
            rec["status"] = LEASE_ACTIVE
            rec["started"] = now
            rec["expires_at"] = int(now + self.cfg.session_max_s)
            rec["drain_at"] = int(now + self.cfg.drain_at_s)
            self._maybe_delete_nonce_dataset(rec, now)
            _log(f"active id={rec['id']}")
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_ACTIVE,
                {"queue_latency_s": rec["queue_latency_s"]}, ts=now,
            )
        elif rec.get("status") == LEASE_ACTIVE and status == "running":
            self._maybe_delete_nonce_dataset(rec, now)
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_ALIVE, {}, ts=now
            )

        # 4) 12h 硬上限 → 退休（无论会话是否归零）
        if now >= _as_float(rec.get("expires_at")):
            self.store.upsert(rec)
            self._retire(rec, "session_max", now, lost=False)
            return

        # 5) 11h 主动排空：标 draining，等空后删 kernel。
        # 主动回收开关默认 OFF：不提前 drain，跑到 session_max 自然到期或上游回收。
        if (
            bool(getattr(self.cfg, "proactive_reclaim", False))
            and now >= _as_float(rec.get("drain_at"))
            and not rec.get("skip_drain")
            and self._proactive_reclaim_keeps_online(account)
        ):
            if not rec.get("draining"):
                rec["draining"] = True
                rec["draining_since"] = int(now)
                _log(f"draining id={rec['id']}")
                survival_log.record(
                    "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_DRAINING,
                    {}, ts=now,
                )
            sessions = self._session_count(rec)
            grace_done = now - _as_float(rec.get("draining_since")) >= self.cfg.drain_grace_s
            if sessions == 0 or (sessions is None and grace_done):
                self.store.upsert(rec)
                self._retire(rec, "drained", now, lost=False)
                return
        self.store.upsert(rec)

    def _proactive_reclaim_keeps_online(self, account: KaggleAccount) -> bool:
        """主动排空不得把仍有 shaping 容量的账号打到 ``min_online`` 以下。

        4h push gap + 滚动 4h 提交上限下，5 槽账号稳态恰好 3 个在线。旧口径在
        ``drain_at``（激活后 11h）就回收前代，会制造 1h 在线缺口（min=2）；此时
        应保留前代直到 successor 接班或 ``expires_at`` 自然到期。容量本身不足
        ``DEFAULT_ONLINE_TARGET`` 的账号（如 1/2 槽回归夹具）不套用该下限。
        """
        if not bool(getattr(self.cfg, "stagger_enabled", DEFAULT_STAGGER_ENABLED)):
            return True
        floor = int(DEFAULT_ONLINE_TARGET)
        capacity = _as_int(getattr(account, "max_concurrent", 0), 0)
        if capacity < floor:
            return True
        active = sum(
            1
            for row in self.store.all()
            if row.get("account") == account.slug
            and row.get("status") == LEASE_ACTIVE
            and not row.get("lost_reason")
        )
        return active > floor

    # —— 接班 ——

    def _pick_account(self, now: float, preferred: str = "") -> KaggleAccount | None:
        ordered = list(self.accounts)
        if preferred:
            pref = account_by_slug(ordered, preferred)
            if pref is not None:
                ordered = [pref] + [a for a in ordered if a.slug != preferred]
        for account in ordered:
            if not account.enabled:
                continue
            # 全部槽位都被占用才跳过账号；任一槽空闲即可接班/补位
            # （any 会导致 max_concurrent>1 时单槽退役后整账号被跳过）。
            if all(
                self._holding(account, slot) is not None for slot in range(account.max_concurrent)
            ):
                continue
            if self._circuit_block_reason(account, now):
                continue
            limit = self._starts_limit(account)
            if limit > 0 and self.budget.remaining(account.slug, now, limit) <= 0:
                continue
            return account
        return None

    def _successor_delay(self, attempts: int) -> float:
        """接班退避：首次不等待；第 n 次失败后 base*2**(n-1)，封顶 max。"""
        base = max(1.0, float(self.cfg.successor_backoff_s))
        cap = max(base, float(self.cfg.successor_backoff_max_s))
        step = max(0, min(int(attempts) - 1, 16))
        return min(cap, base * (2**step))

    # —— 提前推送（lead time）——

    @staticmethod
    def _slot_key(rec: dict[str, Any]) -> tuple[str, int]:
        """槽位身份：``(account, slot)``（同槽 = 同号的同一并发票）。"""
        return (str(rec.get("account") or ""), _as_int(rec.get("slot"), 0))

    def _live_count(self, account: KaggleAccount, leases: list[dict[str, Any]]) -> int:
        """账号下 live（starting+active）租约数；并发上限的硬口径（含 QUEUED）。"""
        return sum(
            1
            for rec in leases
            if rec.get("account") == account.slug and rec.get("status") in LIVE_STATUSES
        )

    def _account_live_cap(self, account: KaggleAccount | None) -> int:
        """账号的 live 上限；与 ``_live_count`` 同口径（含 Kaggle 侧仍 QUEUED 的 starting）。"""
        if account is None:
            return 1
        return max(1, _as_int(getattr(account, "max_concurrent", 1), 1))

    def _account_coverage(
        self,
        rec: dict[str, Any],
        leases: list[dict[str, Any]] | None = None,
        account: KaggleAccount | None = None,
    ) -> dict[str, Any]:
        """账号维度「这台退休后还需不需要再推一台」的判定（不看槽号、不看链接）。

        口径（与 :meth:`_live_count` 逐字一致：live = ``LIVE_STATUSES`` =
        starting+active，**含** Kaggle 侧还 QUEUED 的 starting）：

            live_after = 账号 live 总数 - 1（就是本次要退休的这台）
            需要接班 ⇔ live_after < max_concurrent

        为什么按账号而不是按槽号/``predecessor`` 链接：

        * 2026-12-14 现场：临时把 ``max_concurrent`` 抬到 10 后 ``_ensure_pool``
          推的 successor 落在 slot5-9，槽号与旧批 slot0-4 不同、也没有
          ``predecessor``（``_ensure_pool`` 不绑定单一前代）→ 旧的
          :meth:`_live_successor` 认不出，旧批 05:00-06:30 同步退休时又推 5 台，
          变成 5 active + 5 queued 的流水线（10 starts/日）。
        * 存量 queued successor 就是这种无链接形态，链接式修法只能挡住“新推的”，
          挡不住现场；改 ``max_concurrent`` 后槽号也会漂移，槽号相等不可作为依据。

        返回 ``{needed, live_before, live_after, cap, covering}``；``covering`` 是
        账号内其余 live 租约（按最早到期排序，最多 ``_COVERAGE_EVIDENCE_LIMIT`` 条）
        作为“谁在覆盖”的可审计证据（只写 id/slot/status，供状态文件与报告核对）。
        """
        rows = self.store.all() if leases is None else leases
        slug = str(rec.get("account") or "")
        acct = account if account is not None else self._account(slug)
        cap = self._account_live_cap(acct)
        rid = str(rec.get("id") or "")
        others = [
            other
            for other in rows
            if other.get("status") in LIVE_STATUSES
            and str(other.get("account") or "") == slug
            and str(other.get("id") or "") != rid
        ]
        live_before = len(others) + 1
        live_after = len(others)
        others.sort(
            key=lambda r: (
                _as_float(r.get("expires_at"), float("inf")),
                str(r.get("id") or ""),
            )
        )
        covering = [
            {
                "id": str(other.get("id") or ""),
                "slot": _as_int(other.get("slot"), 0),
                "status": str(other.get("status") or ""),
            }
            for other in others[:_COVERAGE_EVIDENCE_LIMIT]
        ]
        return {
            "needed": live_after < cap,
            "account": slug,
            "live_before": live_before,
            "live_after": live_after,
            "cap": cap,
            "covering": covering,
        }

    def _live_successor(
        self, rec: dict[str, Any], leases: list[dict[str, Any]] | None = None
    ) -> dict[str, Any] | None:
        """该槽已有 in-flight/ready 后继时返回它（去重 + 告警门控的统一口径）。

        判定（任一命中即算已有后继，宁可不推也不重复烧 starts）：
        1. ``predecessor`` 指向该 active 的 live 租约（提前推/退休推的后继，可能在别的槽）；
        2. 同 ``(account, slot)`` 的 **starting** 租约（同槽已有 starting 后继）。

        同槽已 active 的租约不算后继（多代同槽重复记录的旧口径，不能拿来当成
        “接班已在路上”的证据，否则待接班会被错误静默）。
        """
        rows = self.store.all() if leases is None else leases
        rid = str(rec.get("id") or "")
        key = self._slot_key(rec)
        for other in rows:
            if str(other.get("id") or "") == rid:
                continue
            if other.get("status") not in LIVE_STATUSES:
                continue
            if rid and str(other.get("predecessor") or "") == rid:
                return other
            if other.get("status") == LEASE_STARTING and self._slot_key(other) == key:
                return other
        return None

    def _live_successor_for_retire(
        self, rec: dict[str, Any], leases: list[dict[str, Any]] | None = None
    ) -> tuple[dict[str, Any] | None, str, dict[str, Any]]:
        """退休去重口径 = 链接式后继（:meth:`_live_successor`）∪ 账号级覆盖。

        账号级覆盖（:meth:`_account_coverage` 的 ``needed is False``，即该账号
        live 数在本次退休后仍 >= ``max_concurrent``）同样算“已有接班人”：
        此时再推一台就会把 live 数推过并发上限（2026-12-14 现场 5 active +
        5 queued 的来源）。

        返回 ``(覆盖者租约 or None, 判定来源, 账号覆盖明细)``；``来源`` 为
        ``live_successor``（链接/同槽 starting）、``account_live``（账号维度
        覆盖，含异槽、无 predecessor 的存量 queued successor）或空串（没人覆盖，
        需要接班）。
        """
        coverage = self._account_coverage(rec, leases)
        successor = self._live_successor(rec, leases)
        if successor is not None:
            return successor, "live_successor", coverage
        if coverage["needed"]:
            return None, "", coverage
        rows = self.store.all() if leases is None else leases
        rid = str(rec.get("id") or "")
        for other in rows:
            if str(other.get("id") or "") == rid:
                continue
            if other.get("status") in LIVE_STATUSES and str(other.get("account") or "") == str(
                rec.get("account") or ""
            ):
                return other, "account_live", coverage
        return None, "", coverage

    @staticmethod
    def _queue_sample_completed(rec: dict[str, Any]) -> bool:
        """该租约的 queue_latency 是否是**已完成排队**的实测样本。

        清洗口径（2026-12-15 审计）：

        * 仍在排队（STARTING/queued）的 ``queue_latency_s`` 每个 tick 被覆写
          成 elapsed——是真实排队时长的删失下界，混入会把 p50/p95 拉低，
        进而低估 queue_est（相位变窄）与自适应 lead（触发太晚）；
        * ``queue_timeout`` 退休租约的样本在超时上限（28800s）被截断，真实
          排队更久、未知，同样是删失样本，不得进样本池；
        * 只有观测到 RUNNING 并激活过（``activated_at``/``started_at``/
          ``started`` 任一有值，或显式 ``queue_completed`` 且未标删失）的
          租约，其 queue_latency 才是 push→RUNNING 的完整实测。
        """
        if rec.get("queue_latency_censored") or rec.get("queue_timeout"):
            return False
        if str(rec.get("lost_reason") or "") == "queue_timeout":
            return False
        if (
            _as_float(rec.get("activated_at"), 0.0) > 0
            or _as_float(rec.get("started_at"), 0.0) > 0
            or _as_float(rec.get("started"), 0.0) > 0
        ):
            return True
        return bool(rec.get("queue_completed"))

    def _queue_latency_samples(self, now: float, leases: list[dict[str, Any]]) -> list[float]:
        """近期**已完成排队**的实测 queue_latency 样本（清洗后），供 lead/相位用。

        仍在排队的 elapsed 与 queue_timeout 的截断值都在
        :meth:`_queue_sample_completed` 里排除；样本不足时调用方回落保守
        默认（5h），不会拿删失样本猜。
        """
        out: list[float] = []
        for rec in leases:
            if not self._queue_sample_completed(rec):
                continue
            q = _as_float(rec.get("queue_latency_s"), 0.0)
            if q <= 0:
                continue
            ref = _as_float(rec.get("updated") or rec.get("created"), 0.0)
            if ref and now - ref > QUEUE_LATENCY_SAMPLE_WINDOW_S:
                continue
            out.append(q)
        return out

    # —— 相位错峰 ——

    def _queue_est(self, now: float, leases: list[dict[str, Any]]) -> tuple[int, dict[str, Any]]:
        """queue_est：配置覆盖 > 实测滚动 p50 > 保守默认（detail 说明来源）。"""
        override = _as_int(getattr(self.cfg, "stagger_queue_est_s", 0), 0)
        if override > 0:
            return override, {
                "value_s": int(override),
                "source": "config",
                "samples": 0,
                "min_samples": STAGGER_QUEUE_EST_MIN_SAMPLES,
                "p50_s": None,
            }
        return rolling_queue_est(self._queue_latency_samples(now, leases))

    def _stagger_interval(
        self, account: KaggleAccount, now: float, leases: list[dict[str, Any]]
    ) -> tuple[float, dict[str, Any]]:
        """该账号的相位间隔 = (session_max_s + queue_est) / max_concurrent。"""
        queue_est, qdetail = self._queue_est(now, leases)
        interval = stagger_interval_s(
            account.max_concurrent, self.cfg.session_max_s, queue_est
        )
        return interval, {
            "cycle_s": int(self.cfg.session_max_s + queue_est),
            "slots": max(1, _as_int(account.max_concurrent, 1)),
            "interval_s": int(round(interval)),
            "queue_est_s": int(queue_est),
            "queue_est": qdetail,
        }

    @staticmethod
    def _account_last_push_at(account: KaggleAccount, leases: list[dict[str, Any]]) -> float:
        """该账号最近一次 kernel 提交时刻（任何状态，含终态）；无 → 0。"""
        latest = 0.0
        for rec in leases:
            if rec.get("account") != account.slug:
                continue
            latest = max(latest, _as_float(rec.get("pushed_at") or rec.get("created"), 0.0))
        return latest

    def _stagger_gate(
        self,
        account: KaggleAccount,
        slot: int,
        now: float,
        leases: list[dict[str, Any]] | None = None,
        *,
        expiry_override: float | None = None,
        discretionary: bool = False,
    ) -> tuple[bool, dict[str, Any]]:
        """相位门：决定「现在能否再向这个账号提交一个 kernel」。

        规则（按优先级）：

        1. ``stagger_enabled`` 关 → 直接放行（reason=disabled，保持旧行为）。
        2. 该账号**无任何租约记录** → 冷启动首次提交放行（reason=cold_start），
           后续槽位仍由相位门按 interval 逐个拉开。
        3. 池全空（无 live，含 QUEUED）且显式开启 ``stagger_cold_start_batch``
           → 放行整批（reason=cold_start_batch_override，调用方必须写日志）。
        4. ``expiry_override``（接班 lead 窗口内前代锚点 ``drain_at``）：等相位会
           丢覆盖时**等到覆盖截止时刻 ``deadline`` 才放行**
           （reason=expiry_override，见 ``_stagger_expiry_override_detail``）；
           deadline 之前仍是 phase_pace——错峰只在截止时刻后才为覆盖破例。
        5. 其余：``now >= 最近一次提交 + interval`` 才放行，否则 phase_pace。
        6. 硬底（2026-12-18 二次裁定）：不论 phase_due 还是 expiry_override，多槽账号
           ``now - last_push < stagger_min_push_gap_s``（默认 4h=14400s）→ 不放行
           （reason=min_push_gap）。有效提交间距 = ``max(相位 interval, 4h)``；
           3.4h/3.18h 相位因此统一落到 4h，满足「滚动 4h 至多 1 台提交」，
           代价是 queue≈3.9h 时仅轮转 4/5 槽（第 5 槽备用补位）。

        返回 ``(allowed, detail)``；detail 含 ``next_allowed_at`` 与槽位相位
        ``phase_s = slot * max(interval, min_push_gap)``，供状态快照/扫描核验。
        """
        if not bool(getattr(self.cfg, "stagger_enabled", DEFAULT_STAGGER_ENABLED)):
            return True, {"allowed": True, "reason": "disabled", "slot": int(slot)}
        if _as_int(account.max_concurrent, 1) <= 1:
            # 单票账号没有「同账号多槽」可错峰，节流只会拖慢接班：直接放行。
            return True, {"allowed": True, "reason": "single_slot_account", "slot": int(slot)}
        rows = self.store.all() if leases is None else leases
        interval, detail = self._stagger_interval(account, now, rows)
        min_gap = max(
            0,
            _as_int(
                getattr(self.cfg, "stagger_min_push_gap_s", DEFAULT_STAGGER_MIN_PUSH_GAP_S),
                DEFAULT_STAGGER_MIN_PUSH_GAP_S,
            ),
        )
        # 生产 shaping：提交间隔取 max(相位, push_gap 硬底)。2026-12-18 起
        # push_gap=4h，故 3.4h/3.18h 相位被 4h 托住；门与审计统一用 effective。
        effective_interval = max(float(interval), float(min_gap))
        mine = [r for r in rows if r.get("account") == account.slug]
        live = [r for r in mine if r.get("status") in LIVE_STATUSES]
        last_push = self._account_last_push_at(account, mine)
        out: dict[str, Any] = {
            **detail,
            "slot": int(slot),
            "min_push_gap_s": int(min_gap),
            "effective_interval_s": int(round(effective_interval)),
            "phase_s": int(round(max(0, int(slot)) * effective_interval)),
            "last_push_at": int(last_push),
        }
        if not mine:
            out.update({"allowed": True, "reason": "cold_start", "next_allowed_at": int(now)})
            return True, out
        if not live and bool(
            getattr(self.cfg, "stagger_cold_start_batch", DEFAULT_STAGGER_COLD_START_BATCH)
        ):
            out.update(
                {"allowed": True, "reason": "cold_start_batch_override", "next_allowed_at": int(now)}
            )
            return True, out
        if not live:
            # 0→1 让位（2026-12-20）：账号只剩终态记录时，4h 整形硬底/相位不得
            # 挡住首台。错峰只管第 2 台起的节奏（live>0）；否则全 lost 现场要等
            # 满一个硬底才恢复，期间没有任何 push。
            out.update(
                {"allowed": True, "reason": "no_live_cold_start", "next_allowed_at": int(now)}
            )
            return True, out
        reserved = self._sentinel_slot(account, self._sentinel_marker())
        live_slots = {_as_int(r.get("slot"), 0) for r in live}
        out["empty_slots"] = len(
            [
                slot_no
                for slot_no in range(max(1, _as_int(account.max_concurrent, 1)))
                if slot_no not in live_slots and slot_no != reserved
            ]
        )
        next_at = last_push + effective_interval
        # 先仲裁“相位 vs 接班覆盖”（可选补槽的保留也要在 phase_due 之前生效：
        # 一旦推出去，相位就被占掉了）。
        override = self._stagger_expiry_override_detail(
            now=now,
            next_at=next_at,
            expiry_override=expiry_override,
            detail=out,
            discretionary=discretionary,
            account=account,
            last_push=last_push,
            interval=effective_interval,
            leases=rows,
        )
        if override is not None:
            out.update(override)
            if bool(override.get("allowed", True)):
                gap = self._min_push_gap_detail(last_push, min_gap, now)
                if gap is not None:
                    out.update(gap)
                    return False, out
            return bool(override.get("allowed", True)), out
        if now + 1e-6 >= next_at:
            gap = self._min_push_gap_detail(last_push, min_gap, now)
            if gap is not None:
                out.update(gap)
                return False, out
            out.update({"allowed": True, "reason": "phase_due", "next_allowed_at": int(next_at)})
            return True, out
        # 相位已到但 4h push_gap 硬底未满：用 min_push_gap 原因留审计（而不是
        # 误报还在等相位）；next_allowed_at 仍是硬底到点时刻。
        if min_gap > 0 and now + 1e-6 >= last_push + float(interval):
            gap = self._min_push_gap_detail(last_push, min_gap, now)
            if gap is not None:
                out.update(gap)
                return False, out
        out.update(
            {
                "allowed": False,
                "reason": "phase_pace",
                "next_allowed_at": int(math.ceil(next_at)),
                "wait_s": int(math.ceil(next_at - now)),
            }
        )
        return False, out

    @staticmethod
    def _min_push_gap_detail(
        last_push: float, min_gap_s: int, now: float
    ) -> dict[str, Any] | None:
        """5 槽 pushed 强制最小间隔硬闸（默认 4h=14400s，滚动 4h<=1 次）：命中返回阻塞明细。

        2026-12-18 起为 PLAN「提交<=1 台/4h」硬底：即使为保覆盖而破相位
        （``expiry_override``），也不得在 4h 内再提交第二台。常态有效提交
        间距由相位门取 ``max(phase_interval, min_gap)``；本闸保留为覆盖路径
        的最终安全闸与审计。
        """
        if min_gap_s <= 0 or last_push <= 0:
            return None
        if now - last_push >= min_gap_s:
            return None
        next_gap_at = int(math.ceil(last_push + min_gap_s))
        return {
            "allowed": False,
            "reason": "min_push_gap",
            "next_allowed_at": next_gap_at,
            "wait_s": int(math.ceil(last_push + min_gap_s - now)),
            "min_push_gap_s": int(min_gap_s),
            "last_push_at": int(last_push),
        }

    def _stagger_coverage_deadline(
        self, expires_at: float, queue_est_s: Any
    ) -> tuple[float, int, int]:
        """最晚可提交时刻 = ``expires - queue_est - margin``。

        口径：后继从 push 到 ready 约一个 queue（相位门自己用的 p50 口径），
        再加 ``successor_lead_margin_s`` 作启动余量（与自适应 lead 同一个余量）。
        晚于这个时刻才 push，后继就会在前代到期之后才接上 → 空窗。
        返回 ``(deadline, queue_est_s, margin_s)``，整数秒便于审计对比。
        """
        queue_est = max(0, _as_int(queue_est_s, DEFAULT_STAGGER_QUEUE_EST_S))
        margin = max(
            0,
            _as_int(
                getattr(self.cfg, "successor_lead_margin_s", DEFAULT_SUCCESSOR_LEAD_MARGIN_S),
                DEFAULT_SUCCESSOR_LEAD_MARGIN_S,
            ),
        )
        return float(expires_at) - queue_est - margin, queue_est, margin

    def _stagger_expiry_override_detail(
        self,
        *,
        now: float,
        next_at: float,
        expiry_override: float | None,
        detail: dict[str, Any],
        discretionary: bool = False,
        account: KaggleAccount | None = None,
        last_push: float = 0.0,
        interval: float = 0.0,
        leases: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None:
        """相位门与接班覆盖的仲裁：等相位会不会把 lead/覆盖吃掉？

        背景（2026-12-14 合并 lane）：stagger 与 successor 单独都绿，合起来
        ``test_lead_time_keeps_a_worker_active_through_48h`` 挂。相位间隔
        ``(session_max+queue_est)/slots`` 在低并发账号（如 2 票：8.5h）上比 lead
        窗口（6h）还宽，于是「前代进入 lead 窗口、该推 successor」的 tick 正好落在
        ``phase_pace`` 里，push 被推迟到 ``last_push+interval``；queue（5.4h）一叠，
        后继 ready 晚于前代到期 → 该 tick active=0（48h 空窗）。

        口径：**错峰只在不危及 lead/覆盖的前提下延迟**，并且靠“优先权”而不是
        “提前偷跑”来保住相位（否则 5 槽 steady state 的 min_push_gap 会破）：

        * 强制推送（lead successor，``discretionary=False``）：最晚提交时刻
          ``deadline = anchor - queue_est - margin``（2026-12-15 起 anchor =
          前代 ``drain_at``，旧版是 ``expires_at``）。若等到相位时刻
          ``next_at`` 已晚于它 → **等到 deadline 本身才破相位**
          （reason=expiry_override）：相位修复前这里在任何时刻都放行、只剩
          旧的 30min 硬底挡，同步波的后继总能以 30min 间隔连推，下一代继续同相位
          （synced-wave attractor）。改成「deadline 前不破相位、deadline 后
          才紧急放行」后，波次的头部提交按相位间隔拉开，只有截止时刻已过、
          等相位必然丢覆盖的槽才允许破相位跟进。且**一次破相位之后、到下
          一个相位时刻之前不得再破**（最近一次提交本身是 override 时，后续
          同样错过 deadline 的槽必须等相位）——否则波次尾部仍以 30min 连推、
          每代把同一簇形态原样复制；改成至多一次后，尾部被推迟到下一个
          相位，remaining 的间距逐代拉开、同步波被打破，并留被跳过的相位
          时刻给审计。
        * 可选推送（``_ensure_pool`` 补空槽，``discretionary=True``）：不抢相位。
          仅当 live 数已达 resident 目标（5 槽 online target=3）时，才看本相位内
          将进入 lead 窗口的前代并置 ``lead_reserved`` 让相位；未达目标时不得
          预留，否则空槽（第 5 槽）会被长期饿死。

        ``expiry_override is None``（``_start_successors`` 等非 lead 路径）或
        开关关闭 → 返回 ``None``，保持纯相位语义。
        """
        if expiry_override is None:
            return None
        if not bool(
            getattr(self.cfg, "stagger_expiry_override", DEFAULT_STAGGER_EXPIRY_OVERRIDE)
        ):
            return None
        expires_at = _as_float(expiry_override, 0.0)
        if expires_at <= 0:
            return None
        deadline, queue_est, margin = self._stagger_coverage_deadline(
            expires_at, detail.get("queue_est_s", DEFAULT_STAGGER_QUEUE_EST_S)
        )
        if discretionary:
            # 可选补槽：如果推出去，这个相位就被占到最后到 ``now + interval``。
            # 只要强制推送的最晚提交时刻落在这段时间内，就让出相位（否则 lead
            # 推送会被逼成同一相位里破相）。
            if interval <= 0:
                interval = _as_float(detail.get("interval_s"), 0.0)
            if deadline < now + interval:
                reserve_until = max(now + interval, next_at)
                return {
                    "allowed": False,
                    "reason": "lead_reserved",
                    "next_allowed_at": int(math.ceil(reserve_until)),
                    "wait_s": int(math.ceil(reserve_until - now)),
                    "interval_s": int(interval),
                    "anchor": "drain_at",
                    "anchor_at": int(expires_at),
                    "lead_deadline_at": int(deadline),
                    "lead_expires_at": int(expires_at),
                    "queue_est_s": int(queue_est),
                    "coverage_margin_s": int(margin),
                }
            return None
        if next_at <= deadline:
            # 等一个相位仍能赶在前代到期前排上 → 相位优先，不破约束。
            return None
        if now < deadline:
            # 还没到最晚提交时刻：等相位虽会晚于 deadline，但现在破相位只会
            # 把同步波以旧的 30min 间隔原样复制到下一代。先按相位等（reason=
            # phase_pace），到 deadline 那一刻仍未轮到才走下面的紧急放行。
            return {
                "allowed": False,
                "reason": "phase_pace",
                "next_allowed_at": int(math.ceil(deadline)),
                "wait_s": int(math.ceil(deadline - now)),
                "deferred_until_at": int(math.ceil(next_at)),
                "anchor": "drain_at",
                "anchor_at": int(expires_at),
                "lead_deadline_at": int(deadline),
                "lead_expires_at": int(expires_at),
                "queue_est_s": int(queue_est),
                "coverage_margin_s": int(margin),
            }
        # 一次破相位窗口：最近一次提交本身就是 override 的，后继槽即便同样已
        # 过 deadline 也必须等到下一个相位时刻（phase_due 在门里另行放行），
        # 不得连续破相位把同步波尾部以旧 30min 间隔整批推出去。
        latest_override_at = 0.0
        for row in leases or []:
            if account is None or str(row.get("account") or "") != str(account.slug):
                continue
            latest_override_at = max(
                latest_override_at,
                _as_float(row.get("lead_successor_expiry_override_at"), 0.0),
            )
        if (
            latest_override_at > 0
            and latest_override_at >= last_push - 1
            and now < last_push + interval
        ):
            return {
                "allowed": False,
                "reason": "phase_pace",
                "next_allowed_at": int(math.ceil(last_push + interval)),
                "wait_s": int(math.ceil(last_push + interval - now)),
                "deferred_until_at": int(math.ceil(next_at)),
                "anchor": "drain_at",
                "anchor_at": int(expires_at),
                "lead_deadline_at": int(deadline),
                "lead_expires_at": int(expires_at),
                "queue_est_s": int(queue_est),
                "coverage_margin_s": int(margin),
                "override_window_until_at": int(math.ceil(last_push + interval)),
            }
        return {
            "allowed": True,
            "reason": "expiry_override",
            "next_allowed_at": int(now),
            # 本来会被推迟到的相位时刻 + 依据，供快照/扫描核验。
            "deferred_until_at": int(math.ceil(next_at)),
            "anchor": "drain_at",
            "anchor_at": int(expires_at),
            "expiry_override_at": int(expires_at),
            "lead_deadline_at": int(deadline),
            "coverage_deadline_at": int(deadline),
            "ready_if_deferred_at": int(next_at + queue_est),
            "queue_est_s": int(queue_est),
            "coverage_margin_s": int(margin),
        }

    def _lead_urgent_expiry(
        self,
        account: KaggleAccount,
        now: float,
        leases: list[dict[str, Any]],
        *,
        lookahead_s: float = 0.0,
    ) -> float | None:
        """该账号最早一个“需要提前接班、且窗口已到（或即将到）的 active”的 ``expires_at``。

        与 ``_start_lead_successors`` 同口径（ACTIVE 未 drain、同槽无 starting/ready
        后继），再用 ``lead_s + lookahead_s`` 圈定“本相位内要动手”的范围：

        * ``lookahead_s=0``（快照/lead 窗口判定）：只算已进 lead 窗口的；
        * ``lookahead_s=interval``（``_ensure_pool`` 的可选补槽）：把**本相位内会进入
          lead 窗口**的前代也算进来。原因：一次可选补槽会占掉相位直到
          ``now+interval``，若某个前代的最晚提交时刻就落在这一段里，补槽会把
          lead 推送逼成同相位破相（5 槽 steady state 的 min_push_gap 就是这样掉的）。
        """
        lead_s, _detail = self._effective_successor_lead_s(now, leases)
        window = lead_s + max(0.0, float(lookahead_s or 0.0))
        urgent: float | None = None
        for rec in leases:
            if rec.get("account") != account.slug:
                continue
            if rec.get("status") != LEASE_ACTIVE or rec.get("draining"):
                continue
            # 2026-12-15：锚点 = drain_at（真正离场时刻），不是 expires_at。
            anchor = self._lead_anchor_at(rec)
            if anchor <= 0:
                continue
            remaining = anchor - now
            if remaining <= 0 or remaining > window:
                continue
            if self._live_successor(rec, leases) is not None:
                continue
            urgent = anchor if urgent is None else min(urgent, anchor)
        return urgent

    def _desync_sessions(self, rec: dict[str, Any], now: float) -> int | None:
        """提前 drain 用的会话数：注入的 provider 优先，否则拨本槽 relay 健康口。

        为什么单独一条通道：``_session_count`` 同时决定 ``_tick_lease`` 的排空
        时机，生产上未注入（走 ``drain_grace`` 时间口径）。desync 只在成簇窗口
        里每相位探一次，用它自己的只读探针，既不改变既有排空语义，又能保证
        「有会话绝不提前排空」。
        """
        if self._session_count_injected:
            return self._session_count(rec)
        return relay_session_count(rec, self.cfg, now=now)

    def _desync_synchronized_slots(self, now: float) -> int:
        """存量同步批 desync：只把「无会话的空闲槽」提前 drain，绝不杀有会话的槽。

        背景：旧逻辑里五槽同 tick 提交 → 同时启动 → 同时 drain → 同时退休，
        相位永远同步。相位门只能错开**新**提交；已经同步的存量批要靠提前排空
        空闲槽来逐步拉开（每账号每相位最多一个）。

        全部条件同时满足才动作：

        * ``stagger_enabled`` 且 ``stagger_desync`` 开启；
        * 租约 ACTIVE、未 draining、未 ``skip_drain``（哨兵不碰）；
        * ``_desync_sessions(rec) == 0``：无会话（注入 provider 或 relay 健康口实测）；``None``（未知）不动——
          宁可少 desync 一次，也不能把可能还在跑会话的槽排空；
        * ``now`` 已进入 ``drain_at - window`` 窗口（window 默认一个相位）；
        * 与同账号另一个 ACTIVE 槽的 ``drain_at`` 相距 < 一个相位（真的成簇）；
        * 该账号上一个相位内没有提前 drain 过（一次一个，逐步拉开）。

        做法只是把 ``drain_at`` 提前到 now（并打标记），真正的 draining/退休仍由
        ``_tick_lease`` 的既有路径完成（同 tick 会话归零才 retire）。
        """
        if not bool(getattr(self.cfg, "proactive_reclaim", False)):
            return 0
        if not bool(getattr(self.cfg, "stagger_enabled", DEFAULT_STAGGER_ENABLED)):
            return 0
        if not bool(getattr(self.cfg, "stagger_desync", DEFAULT_STAGGER_DESYNC)):
            return 0
        rows = self.store.all()
        marked = 0
        for account in self.accounts:
            if not account.enabled:
                continue
            interval, _detail = self._stagger_interval(account, now, rows)
            window = _as_int(getattr(self.cfg, "stagger_desync_window_s", 0), 0) or interval
            actives = [
                r
                for r in rows
                if r.get("account") == account.slug
                and r.get("status") == LEASE_ACTIVE
                and not r.get("draining")
                and not r.get("skip_drain")
                # 提前 drain 只做一次：已经排空过的槽不再重复标记。
                and not r.get("stagger_desync_at")
            ]
            if len(actives) < 2:
                continue
            # 本相位是否已经提前 drain 过（跨重启也看得见：标记写在租约记录上）。
            last_desync = max(
                (_as_float(r.get("stagger_desync_at"), 0.0) for r in rows
                 if r.get("account") == account.slug),
                default=0.0,
            )
            if last_desync and now - last_desync < interval:
                continue
            drains = sorted(
                (_as_float(r.get("drain_at"), 0.0) for r in actives), key=float
            )
            # 成簇判定：任一相邻 drain 相距 < 一个相位。
            clustered = any(
                b - a < interval for a, b in zip(drains, drains[1:], strict=False)
            )
            if not clustered:
                continue
            for rec in sorted(actives, key=lambda r: _as_float(r.get("drain_at"), 0.0)):
                drain_at = _as_float(rec.get("drain_at"), 0.0)
                if drain_at <= 0 or now < drain_at - window:
                    continue
                try:
                    sessions = self._desync_sessions(rec, now)
                except Exception:  # noqa: BLE001 — 会话数探不到就不动（保守）
                    sessions = None
                if sessions != 0:
                    continue
                rec["drain_at"] = int(now)
                rec["stagger_desync_at"] = int(now)
                rec["stagger_desync_prev_drain_at"] = int(drain_at)
                rec["updated"] = now
                self.store.upsert(rec)
                _log(
                    f"stagger_desync_drain account={account.slug} slot={rec.get('slot')} "
                    f"id={rec.get('id')} prev_drain_at={int(drain_at)} interval_s={int(interval)}"
                )
                marked += 1
                break
        return marked

    def _lead_anchor_at(self, rec: dict[str, Any]) -> float:
        """前代真正离场的时刻（lead 锚点 = ``drain_at``）。

        旧口径锚在 ``expires_at``，但生产 proactive_reclaim 下租约在
        ``drain_at = started + 11h`` 就排空退场（比 ``expires_at`` 早 1h），
        按 expires 算 lead 会把 1h 提前量白算进窗口（本批 06:25 drain 的批次
        只提前 0.9h push）。缺 ``drain_at`` 的老记录回退为 ``expires_at -
        (session_max_s - drain_at_s)``。
        """
        drain = _as_float(rec.get("drain_at"), 0.0)
        if drain > 0:
            return drain
        expires = _as_float(rec.get("expires_at"), 0.0)
        if expires > 0:
            tail = max(0.0, float(self.cfg.session_max_s) - float(self.cfg.drain_at_s))
            return expires - tail
        return 0.0

    def _effective_successor_lead_s(
        self, now: float, leases: list[dict[str, Any]] | None = None
    ) -> tuple[int, dict[str, Any]]:
        """本 tick 生效的 lead time（配置/下限/实测 queue p95 三者取大）。

        锚点恒为 ``drain_at``（见 :meth:`_lead_anchor_at`）。
        """
        rows = self.store.all() if leases is None else leases
        cfg_lead = clamp_successor_lead_s(
            getattr(self.cfg, "successor_lead_s", DEFAULT_SUCCESSOR_LEAD_S),
            minimum=max(SUCCESSOR_LEAD_MIN_S, _as_int(getattr(self.cfg, "successor_lead_min_s", SUCCESSOR_LEAD_MIN_S))),
        )
        if not bool(getattr(self.cfg, "successor_lead_adaptive", DEFAULT_SUCCESSOR_LEAD_ADAPTIVE)):
            return cfg_lead, {
                "configured_s": cfg_lead,
                "min_s": SUCCESSOR_LEAD_MIN_S,
                "margin_s": _as_int(getattr(self.cfg, "successor_lead_margin_s", DEFAULT_SUCCESSOR_LEAD_MARGIN_S)),
                "samples": 0,
                "p95_s": None,
                "adaptive": False,
                "source": "config",
                "anchor": "drain_at",
            }
        lead, detail = adaptive_successor_lead_s(
            cfg_lead,
            self._queue_latency_samples(now, rows),
            margin_s=_as_float(
                getattr(self.cfg, "successor_lead_margin_s", DEFAULT_SUCCESSOR_LEAD_MARGIN_S),
                DEFAULT_SUCCESSOR_LEAD_MARGIN_S,
            ),
            minimum_s=max(SUCCESSOR_LEAD_MIN_S, _as_int(getattr(self.cfg, "successor_lead_min_s", SUCCESSOR_LEAD_MIN_S))),
        )
        detail = {**detail, "anchor": "drain_at"}
        return lead, detail

    def _alert_lead_short(
        self,
        rec: dict[str, Any],
        now: float,
        remaining: float,
        lead: float,
        reason: str,
    ) -> bool:
        """同槽 lead 缺口告警；每槽每小时最多一条（状态文件持久抑制）。

        触发条件：active 且 ``drain_at - now < lead``（或告警视野 4h）且同槽无
        starting/ready 后继（由调用方先行校验）。返回是否真的打了这一条。
        """
        window = max(0, _as_int(getattr(self.cfg, "successor_lead_alert_s", DEFAULT_SUCCESSOR_LEAD_ALERT_S)))
        last = _as_float(rec.get("successor_alert_at"), 0.0)
        if last and window and now - last < window:
            rec["successor_alert_suppressed"] = _as_int(rec.get("successor_alert_suppressed")) + 1
            self.store.upsert(rec)
            return False
        rec["successor_alert_at"] = int(now)
        rec["successor_alert_count"] = _as_int(rec.get("successor_alert_count")) + 1
        rec["successor_alert_reason"] = reason
        rec["successor_alert_remaining_s"] = int(remaining)
        rec["updated"] = now
        self.store.upsert(rec)
        account, slot = self._slot_key(rec)
        _alert(
            "successor_lead_short "
            f"account={account} slot={slot} id={rec.get('id')} "
            f"remaining_s={int(remaining)} lead_s={int(lead)} reason={reason}"
        )
        return True

    def _can_lead_handover(
        self,
        account: KaggleAccount,
        rec: dict[str, Any],
        now: float,
        rows: list[dict[str, Any]],
    ) -> bool:
        """票满时能否提前离场这个前代腾票：必须 proactive_reclaim + 该槽无会话。

        2026-12-15 根因之一：5 槽 live 占满 ``max_concurrent`` 后
        ``_start_lead_successors`` 的 live 门一直 ``at_max_concurrent`` 告警，
        直到前代自己 drain/退休才腾出票 → lead 永远被吞成 0（本批 0.9h）。
        这里允许在 lead 窗口内提前离场**无会话的空闲槽**把票让给 successor。

        安全边界：
        * ``proactive_reclaim`` 默认 **False** → 永远 False（健康租约默认不回收的
          语义不变：票满只告警，不动租约）；
        * ``successor_lead_handover`` 可单独关；
        * 会话数必须实测 ``== 0``（``None`` 未知不动，有会话绝不动）；
        * 距最近一次推送 < ``stagger_min_push_gap_s``（多槽账号）→ 先不腾票，
          避免同 tick 连推破 stagger；
        * ``skip_drain`` / 已 desync 标记过的槽不重复动。
        """
        if not bool(getattr(self.cfg, "proactive_reclaim", False)):
            return False
        if not bool(
            getattr(self.cfg, "successor_lead_handover", DEFAULT_SUCCESSOR_LEAD_HANDOVER)
        ):
            return False
        if rec.get("skip_drain") or rec.get("stagger_desync_at"):
            return False
        if (
            bool(getattr(self.cfg, "stagger_enabled", DEFAULT_STAGGER_ENABLED))
            and _as_int(account.max_concurrent, 1) > 1
        ):
            min_gap = max(
                0,
                _as_int(
                    getattr(self.cfg, "stagger_min_push_gap_s", DEFAULT_STAGGER_MIN_PUSH_GAP_S),
                    DEFAULT_STAGGER_MIN_PUSH_GAP_S,
                ),
            )
            last_push = self._account_last_push_at(account, rows)
            if min_gap > 0 and last_push > 0 and now - last_push < min_gap:
                return False
        try:
            sessions = self._desync_sessions(rec, now)
        except Exception:  # noqa: BLE001 — 会话数探不到就不动（保守）
            sessions = None
        return sessions == 0

    def _lead_wave_pending(
        self,
        rec: dict[str, Any],
        now: float,
        leases: list[dict[str, Any]],
        spacing_s: float,
    ) -> list[dict[str, Any]]:
        """同一“离场波次”里还没有 in-flight 后继的槽（用于算 pushed 阶梯）。

        波次的尺度是**一个相位间隔**（周期/槽数，5 槽 queue≈5h 时 ≈3.4h 审计
        口径）；旧 30min 硬底不再作阶梯：anchor 相距不超过一个相位的槽算同一波次，触发窗口
        必须额外提前 ``interval*(n-1)``，让相位门能把这一波的提交按相位逐个
        拉开（修复前用旧 30min min_gap 算阶梯，5 台只提前 2h、然后以 30min
        间隔连推，下一代 drain 仍相距 30min——同步波吸引子）。稳态错峰后相邻 drain
        相距恰好一个相位、波次仍可能把相邻两槽算进去，但此时各自的 lead
        窗口本就相差一个相位，阶梯=interval 正好让两者同 tick 到期触发、
        由相位门串行，不改变稳态节奏。
        """
        account = str(rec.get("account") or "")
        anchor = self._lead_anchor_at(rec)
        out: list[dict[str, Any]] = []
        for other in leases:
            if str(other.get("account") or "") != account:
                continue
            if other.get("status") != LEASE_ACTIVE or other.get("draining"):
                continue
            other_anchor = self._lead_anchor_at(other)
            if other_anchor <= 0 or abs(other_anchor - anchor) > max(1.0, float(spacing_s)):
                continue
            if self._live_successor(other, leases) is not None:
                continue
            out.append(other)
        return out

    def _lead_wave_spacing_s(
        self, account: KaggleAccount | None, now: float, leases: list[dict[str, Any]]
    ) -> float:
        """lead 波次阶梯间距：错峰开启时用该账号相位间隔（周期/槽数）。

        stagger 关闭/单槽账号回落 ``stagger_min_push_gap_s``（默认 4h；门本身
        在这些情况下直接放行，阶梯只影响触发提前量，保持旧行为不横生变数）。
        """
        if (
            account is not None
            and bool(getattr(self.cfg, "stagger_enabled", DEFAULT_STAGGER_ENABLED))
            and _as_int(account.max_concurrent, 1) > 1
        ):
            interval, _detail = self._stagger_interval(account, now, leases)
            return float(interval)
        return float(
            max(
                0,
                _as_int(
                    getattr(self.cfg, "stagger_min_push_gap_s", DEFAULT_STAGGER_MIN_PUSH_GAP_S),
                    DEFAULT_STAGGER_MIN_PUSH_GAP_S,
                ),
            )
        )

    def _start_lead_successors(self, now: float) -> int:
        """前代进入 ``drain_at - now <= lead (+波次阶梯)`` 时提前 push successor。

        2026-12-15 口径（修本批 06:25 drain 只提前 0.9h push 的根因）：

        * **锚点 = ``drain_at``**（:meth:`_lead_anchor_at`），不是 ``expires_at``；
        * **lead = max(下限 4h, 实测 queue p95 + margin 1h)**，可配置：
          ``successor_lead_s / successor_lead_min_s / successor_lead_margin_s /
          successor_lead_adaptive``（账号文件 lease 节或 env）；
        * **票满交接**：live 占满 ``max_concurrent`` 时，若 ``proactive_reclaim`` 开、
          该槽无会话、``successor_lead_handover`` 未关 → 提前离场这个空闲前代腾票，
          同 tick 在其空出的槽 push successor（健康租约默认仍不回收：开关关闭时
          只打 ``at_max_concurrent`` 告警）；
        * **波次阶梯按相位间隔**：同波次 n 个无后继槽时触发窗口再提前
          ``interval*(n-1)``（interval=周期/槽数审计口径），推送由
          ``_stagger_gate`` 按有效间隔 ``max(相位, 4h)`` 串行（4h 是覆盖截止
          后的最终硬底）；同步波的头部后继因此按有效间隔拉开、remaining 离散，
          而不是复制旧的 30min 同步波。
        * **先过相位门、再腾票交接**：handover 退休前代必须在门放行之后，
          否则门挡住时前代已被退休、后继却没 push，纯白丢一个 active。

        约束（不得被提前推送打爆预算/并发）：
        * 同槽已有 live 后继（starting/active）→ **不重复推**；
        * 账号 live 数 >= ``max_concurrent``（含 QUEUED）→ 先试无会话交接，否则告警；
        * 账号 starts 预算剩余 <= 0 → 不推，打告警；
        * 每 tick 最多 ``MAX_LEAD_SUCCESSOR_PUSHES_PER_TICK`` 个 push（防创建风暴）。
        推不出去不是静默降级：同槽每小时一条 ALERT，供 keeper/扫描发现。
        """
        leases = self.store.all()
        lead, _detail = self._effective_successor_lead_s(now, leases)
        started = 0
        # 先处理最早离场的 active（同批多槽时优先级稳定）。
        actives = sorted(
            (
                rec
                for rec in leases
                if rec.get("status") == LEASE_ACTIVE and not rec.get("draining")
            ),
            key=lambda r: (
                self._lead_anchor_at(r),
                _as_int(r.get("slot"), 0),
                str(r.get("id") or ""),
            ),
        )
        for rec in actives:
            anchor = self._lead_anchor_at(rec)
            if anchor <= 0:
                continue
            successor = self._live_successor(rec, self.store.all())
            if successor is not None:
                # 已有 starting/ready 后继：同槽不重复推（starts 预算保护）。
                continue
            rows_now = self.store.all()
            wave_account = self._account(rec.get("account") or "")
            spacing_s = self._lead_wave_spacing_s(wave_account, now, rows_now)
            wave = self._lead_wave_pending(rec, now, rows_now, spacing_s)
            ladder = spacing_s * max(0, len(wave) - 1)
            remaining = anchor - now
            if remaining > lead + ladder:
                continue
            # push 失败退避：不能每 tick 都去推（会烧 creates/starts + 撞并发）。
            if now < _as_float(rec.get("lead_successor_next_at"), 0.0):
                self._alert_lead_short(rec, now, remaining, lead, "push_backoff")
                continue
            account = self._account(rec.get("account") or "")
            reason = ""
            handover_needed = False
            if account is None or not account.enabled:
                reason = "account_disabled"
            else:
                if self._circuit_block_reason(account, now):
                    reason = "circuit_open"
                if not reason and self._live_count(account, rows_now) >= max(1, account.max_concurrent):
                    if self._can_lead_handover(account, rec, now, rows_now):
                        handover_needed = True
                    else:
                        reason = "at_max_concurrent"
                limit = self._starts_limit(account)
                if (
                    not reason
                    and limit > 0
                    and self.budget.remaining(account.slug, now, limit) <= 0
                ):
                    reason = "budget_exhausted"
            if not reason and started >= MAX_LEAD_SUCCESSOR_PUSHES_PER_TICK:
                reason = "push_rate_limited"
            if reason:
                self._alert_lead_short(rec, now, remaining, lead, reason)
                continue
            # 先过相位门再腾票：门挡住（phase_pace/min_push_gap）时前代绝不能已
            # 被 handover 退休——那会白丢一个 active 且后继还没 push。门的决定
            # 只看 last_push/interval/deadline，不看槽是否空闲，故用前代槽位
            # （handover 时）或第一个空槽做预演槽位即可。
            prospective_slot = _as_int(rec.get("slot"), 0) if handover_needed else 0
            if not handover_needed:
                while (
                    prospective_slot < account.max_concurrent
                    and self._holding(account, prospective_slot) is not None
                ):
                    prospective_slot += 1
                if prospective_slot >= account.max_concurrent:
                    self._alert_lead_short(rec, now, remaining, lead, "no_free_slot")
                    continue
            allowed, gate = self._stagger_gate(
                account,
                prospective_slot,
                now,
                self.store.all(),
                expiry_override=anchor,
            )
            if not allowed:
                if str(gate.get("reason") or "") == "min_push_gap":
                    # 5 槽 pushed 阶梯：等下一个 >=4h 窗口（不是失败，不烧 attempts）。
                    rec["lead_successor_stagger_reason"] = "min_push_gap"
                    rec["lead_successor_stagger_next_at"] = int(gate.get("next_allowed_at") or 0)
                    rec["lead_successor_gap_wait_s"] = int(gate.get("wait_s") or 0)
                    rec["updated"] = now
                    self.store.upsert(rec)
                else:
                    # 相位节流（预期行为）：本相位已有别的提交，等下一个相位再推。
                    rec["lead_successor_stagger_reason"] = str(gate.get("reason") or "")
                    rec["lead_successor_stagger_next_at"] = int(gate.get("next_allowed_at") or 0)
                    rec["updated"] = now
                    self.store.upsert(rec)
                self._stagger_log(
                    f"wait:lead_successor:{account.slug}:{prospective_slot}",
                    f"stagger_wait kind=lead_successor account={account.slug} slot={prospective_slot} "
                    f"reason={gate.get('reason')} next_allowed_at={gate.get('next_allowed_at')} "
                    f"interval_s={gate.get('interval_s')}",
                    now,
                )
                continue
            # 门已放行：现在才允许 handover 退休前代腾票（见上方预演注释）。
            if handover_needed:
                # 票满但前代无会话且 proactive_reclaim 开着：提前离场腾票。
                prev_drain = _as_float(rec.get("drain_at"), 0.0)
                self._retire(rec, "lead_handover_drain", now, lost=False)
                rec["lead_handover_at"] = int(now)
                rec["lead_handover_prev_drain_at"] = int(prev_drain)
                rec["updated"] = now
                self.store.upsert(rec)
                _log(
                    f"lead_handover_drain account={account.slug} slot={rec.get('slot')} "
                    f"id={rec.get('id')} prev_drain_at={int(prev_drain)} now={int(now)}"
                )
            slot = prospective_slot
            while slot < account.max_concurrent and self._holding(account, slot) is not None:
                slot += 1
            if slot >= account.max_concurrent:
                self._alert_lead_short(rec, now, remaining, lead, "no_free_slot")
                continue
            if str(gate.get("reason") or "") == "expiry_override":
                # 相位门为保覆盖而让路：必须可审计（不静默破相位）。
                rec["lead_successor_expiry_override_at"] = int(now)
                rec["lead_successor_expiry_override"] = {
                    "anchor": "drain_at",
                    "anchor_at": int(gate.get("expiry_override_at") or 0),
                    "expires_at": int(gate.get("expiry_override_at") or 0),
                    "lead_deadline_at": int(gate.get("lead_deadline_at") or 0),
                    "coverage_deadline_at": int(gate.get("coverage_deadline_at") or 0),
                    "deferred_until_at": int(gate.get("deferred_until_at") or 0),
                    "ready_if_deferred_at": int(gate.get("ready_if_deferred_at") or 0),
                    "queue_est_s": int(gate.get("queue_est_s") or 0),
                }
                self._stagger_log(
                    f"override:lead_successor:{account.slug}:{slot}",
                    f"stagger_expiry_override kind=lead_successor account={account.slug} "
                    f"slot={slot} anchor_at={gate.get('expiry_override_at')} "
                    f"deferred_until_at={gate.get('deferred_until_at')} "
                    f"ready_if_deferred_at={gate.get('ready_if_deferred_at')} "
                    f"queue_est_s={gate.get('queue_est_s')}",
                    now,
                )
            new = self._start_lease(account, now, slot=slot, predecessor=rec)
            if new is None:
                attempts = _as_int(rec.get("lead_successor_attempts")) + 1
                delay = self._successor_delay(attempts)
                rec["lead_successor_attempts"] = attempts
                rec["lead_successor_next_at"] = int(now + delay)
                rec["updated"] = now
                self.store.upsert(rec)
                self._alert_lead_short(rec, now, remaining, lead, "push_failed")
                continue
            rec["successor_needed"] = False
            rec["successor_ref"] = new["id"]
            rec["lead_successor_ref"] = new["id"]
            rec["lead_successor_at"] = int(now)
            rec["lead_successor_slot"] = slot
            rec["lead_lead_s"] = int(lead)
            rec["lead_remaining_s"] = int(remaining)
            rec["lead_wave_slots"] = len(wave)
            rec["lead_wave_interval_s"] = int(round(spacing_s))
            rec["lead_wave_ladder_s"] = int(round(ladder))
            rec["lead_successor_attempts"] = 0
            rec["lead_successor_next_at"] = 0
            rec["updated"] = now
            self.store.upsert(rec)
            started += 1
            _log(
                f"lead_successor account={account.slug} slot={slot} id={new['id']} "
                f"predecessor={rec.get('id')} remaining_s={int(remaining)} lead_s={int(lead)} "
                f"wave={len(wave)} handover={int(handover_needed)}"
            )
            survival_log.record(
                "kaggle",
                rec.get("account") or "",
                rec.get("id") or "",
                survival_log.EVENT_SUCCESSOR,
                {"successor_id": new["id"], "gap_s": 0, "remaining_s": int(remaining), "mode": "lead"},
                ts=now,
            )
        return started

    def _alert_lead_horizon(self, now: float, leases: list[dict[str, Any]] | None = None) -> int:
        """``drain_at - now < 4h`` 且同槽无 starting/live successor → ALERT（state 可判）。

        与 lead 窗口独立：即使 lead 被抬到 6.4h（queue p95 + margin）或推送被
        预算/并发挡住，只要离 drain 不足 ``successor_lead_alert_horizon_s``（默认 4h）
        而该槽还没有在途后继，就必须告警并写状态（``lead_short=True`` +
        ``successor_alert_reason="drain_horizon_no_successor"``）。每小时一条
        （``successor_lead_alert_s`` 持久抑制，跨重启）。
        """
        rows = self.store.all() if leases is None else leases
        horizon = max(
            0,
            _as_int(
                getattr(
                    self.cfg,
                    "successor_lead_alert_horizon_s",
                    DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S,
                ),
                DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S,
            ),
        )
        if horizon <= 0:
            return 0
        lead, _detail = self._effective_successor_lead_s(now, rows)
        fired = 0
        for rec in sorted(
            rows,
            key=lambda r: (self._lead_anchor_at(r), _as_int(r.get("slot"), 0)),
        ):
            if rec.get("status") != LEASE_ACTIVE or rec.get("draining"):
                continue
            anchor = self._lead_anchor_at(rec)
            if anchor <= 0:
                continue
            remaining = anchor - now
            if remaining <= 0 or remaining >= horizon:
                rec["lead_short"] = False
                continue
            if self._live_successor(rec, rows) is not None:
                rec["lead_short"] = False
                continue
            rec["lead_short"] = True
            rec["lead_short_horizon_s"] = int(horizon)
            if self._alert_lead_short(
                rec, now, remaining, lead, "drain_horizon_no_successor"
            ):
                fired += 1
        return fired

    def _start_successors(self, now: float) -> int:
        started = 0
        for rec in self.store.all():
            if not rec.get("successor_needed"):
                continue
            if now < _as_float(rec.get("successor_next_at")):
                continue  # 退避窗口内不重试（避免对排队超时的账号狂刷）
            # 账号维度 live 总数门（2026-12-14）：与 ``_live_count``/``max_concurrent``
            # 同口径（starting+active，含 Kaggle 侧仍 QUEUED 的）。旧批退休时账号里
            # 可能已经有 live successor（异槽、无 predecessor 的存量 queued，如
            # max_concurrent 临时抬高后 ``_ensure_pool`` 推的 slot5-9）：此时再推
            # 就是超额，形成 active+queued 双批流水线。票已满 → 不推，也不计失败
            # （不计 attempts/退避：这是“不缺”而不是“推不出去”）。
            owner = self._account(rec.get("account") or "")
            if owner is not None:
                live_now = self._live_count(owner, self.store.all())
                cap = self._account_live_cap(owner)
                if live_now >= cap:
                    if rec.get("successor_gate") != "at_max_concurrent":
                        rec["successor_gate"] = "at_max_concurrent"
                        rec["successor_gate_at"] = int(now)
                        rec["successor_gate_live"] = live_now
                        rec["successor_gate_cap"] = cap
                        rec["updated"] = now
                        self.store.upsert(rec)
                        _log(
                            f"successor_gated id={rec['id']} account={owner.slug} "
                            f"live={live_now} cap={cap} reason=at_max_concurrent"
                        )
                    continue
            account = self._pick_account(now, preferred=rec.get("account") or "")
            if account is None:
                rec["successor_attempts"] = _as_int(rec.get("successor_attempts")) + 1
                delay = self._successor_delay(rec["successor_attempts"])
                rec["successor_next_at"] = int(now + delay)
                rec["successor_backoff_s"] = int(delay)
                rec["updated"] = now
                self.store.upsert(rec)
                continue
            # 目标账号也必须还有票（``_pick_account`` 可跨账号接替）：
            # 只补到上限，不把接收方自己推过 max_concurrent。
            if self._live_count(account, self.store.all()) >= self._account_live_cap(account):
                continue
            slot = 0
            while slot < account.max_concurrent and self._holding(account, slot) is not None:
                slot += 1
            if slot >= account.max_concurrent:
                continue
            allowed, gate = self._stagger_gate(account, slot, now, self.store.all())
            if not allowed:
                # 相位未到：不是失败，不烧 attempts，也不降级；把下一次允许时刻写回去。
                rec["stagger_wait_reason"] = str(gate.get("reason") or "")
                rec["stagger_next_at"] = int(gate.get("next_allowed_at") or 0)
                rec["successor_next_at"] = int(gate.get("next_allowed_at") or (now + 60))
                rec["updated"] = now
                self.store.upsert(rec)
                self._stagger_log(
                    f"wait:successor:{account.slug}:{slot}",
                    f"stagger_wait kind=successor account={account.slug} slot={slot} "
                    f"reason={gate.get('reason')} next_allowed_at={gate.get('next_allowed_at')} "
                    f"interval_s={gate.get('interval_s')}",
                    now,
                )
                continue
            new = self._start_lease(account, now, slot=slot, predecessor=rec)
            if new is None:
                # push 失败（或预算竞态）与“无号可接”同口径：累计 attempts 并
                # 退避，避免每 tick 都烧一次 starts 预算（与 lead successor 一致）。
                attempts = _as_int(rec.get("successor_attempts")) + 1
                delay = self._successor_delay(attempts)
                rec["successor_attempts"] = attempts
                rec["successor_next_at"] = int(now + delay)
                rec["successor_backoff_s"] = int(delay)
                rec["updated"] = now
                self.store.upsert(rec)
                _log(
                    f"successor_push_failed id={rec['id']} account={account.slug} "
                    f"attempts={attempts} backoff_s={int(delay)}"
                )
                continue
            latency = int(now - _as_float(rec.get("successor_since"), now))
            rec["successor_needed"] = False
            rec["successor_latency_s"] = latency
            rec["successor_ref"] = new["id"]
            rec["successor_next_at"] = 0
            rec["successor_gate"] = ""
            rec["updated"] = now
            self.store.upsert(rec)
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_SUCCESSOR,
                {"successor_id": new["id"], "gap_s": latency}, ts=now,
            )
            started += 1
            if latency > self.cfg.successor_target_s:
                _log(f"successor_slow latency={latency}s target={self.cfg.successor_target_s}s")
        return started

    # —— 首次填充 / 替补 ——

    def _ensure_pool(self, now: float) -> int:
        """为启用账号补齐空槽；有 pending successor 的账号留给接班逻辑。

        0→1 恢复优先：账号 live=0 时不得因 pending successor 的退避
        （``successor_next_at``）整账号让路，否则全 lost 后首台会被退避窗口
        挡住（verify5-C 现场：门已 ``no_live_cold_start`` 仍 pushes=0）。

        2026-12-13 lead time：除了逐槽占用检查，再加一道“live 总数 < max_concurrent”
        硬门。提前推送的 successor 占用的是另一槽，前代退休后该槽会空出来；
        没有这道门就会一边有 in-flight successor、一边把空槽又填满，实际把
        Kaggle 并发票推到 max_concurrent+1（含 QUEUED）而互相抢准入。
        """
        if not self.cfg.provisioning:
            return 0
        pending = [r for r in self.store.all() if r.get("successor_needed")]
        pending_accounts = {r.get("account") for r in pending}
        # 真正 push 失败后的退避要尊重：否则 _start_successors 刚失败写回
        # successor_next_at，_ensure_pool 又以 0→1 为由同 tick 再推一次，
        # 退避失效且重复烧 starts 预算。attempts=0 的 next_at 只是相位门
        # 写回的等待时刻，不应挡住冷启动。
        push_backoff_accounts = {
            r.get("account")
            for r in pending
            if _as_int(r.get("successor_attempts")) > 0
            and now < _as_float(r.get("successor_next_at"))
        }
        started = 0
        marker = self._sentinel_marker()
        for account in self.accounts:
            if not account.enabled:
                continue
            if account.slug in pending_accounts and (
                self._live_count(account, self.store.all()) > 0
                or account.slug in push_backoff_accounts
            ):
                # live>0 才把账号留给接班逻辑；live=0 时只有“相位门等待”
                # 的 successor_next_at 不能阻断 0→1 的首次补台，push 失败的
                # 指数退避仍然生效。
                continue
            if self._live_count(account, self.store.all()) >= max(1, account.max_concurrent):
                continue
            reserved = self._sentinel_slot(account, marker)
            cold_start = self._live_count(account, self.store.all()) == 0
            # 强制推送（lead successor）的最晚提交时刻优先占相位：可选补槽让路。
            # lookahead 一个相位：本相位内会进入 lead 窗口的前代也算“应急”。
            # 2026-12-18 冲突修正：保留量为在线目标留底 —— live 数未达 resident
            # 目标（5 槽 online target=3）时不得 lead_reserved，否则空槽会被长期
            # 饿死。达到目标后才让相位给 lead。注意取舍：resident_floor 只保
            # 第 5 槽不被 lead_reserved 挡住；若全局 4h 提交硬底生效，3.9h queue
            # 场景的有效节奏由 4h 硬底主导（只轮转 4/5 槽），第 5 槽仍可补位但
            # 不参与稳定轮转——这是满足「提交<=1 台/4h」的显式代价。
            resident_floor = min(
                DEFAULT_ONLINE_TARGET,
                max(1, account.max_concurrent - DEFAULT_SUCCESSOR_SLOTS),
            )
            _interval, _gate_detail = self._stagger_interval(account, now, self.store.all())
            live_now = self._live_count(account, self.store.all())
            lead_expiry = (
                self._lead_urgent_expiry(
                    account, now, self.store.all(), lookahead_s=_interval
                )
                if live_now >= resident_floor
                else None
            )
            batch_override = bool(
                cold_start
                and getattr(
                    self.cfg, "stagger_cold_start_batch", DEFAULT_STAGGER_COLD_START_BATCH
                )
            )
            if batch_override and not self._stagger_disabled():
                # 冷启动整批是显式授权的例外，必须能审计：绝不静默。
                self._stagger_log(
                    f"cold_start_batch:{account.slug}",
                    f"stagger_cold_start_batch account={account.slug} "
                    f"slots={account.max_concurrent} reason=explicit_override",
                    now,
                )
            for slot in range(account.max_concurrent):
                if slot == reserved:
                    continue  # marker-enabled slot 2 remains the sentinel placeholder
                if self._holding(account, slot) is not None:
                    continue
                if self._live_count(account, self.store.all()) >= max(1, account.max_concurrent):
                    break
                if not batch_override:
                    allowed, gate = self._stagger_gate(
                        account,
                        slot,
                        now,
                        self.store.all(),
                        expiry_override=lead_expiry,
                        discretionary=True,
                    )
                    if not allowed:
                        # 相位节流：本相位已提交过一个，或槽位相位未到 → 本 tick 不再补。
                        self._stagger_log(
                            f"wait:ensure_pool:{account.slug}:{slot}",
                            f"stagger_wait kind=ensure_pool account={account.slug} "
                            f"slot={slot} reason={gate.get('reason')} "
                            f"next_allowed_at={gate.get('next_allowed_at')} "
                            f"interval_s={gate.get('interval_s')}",
                            now,
                        )
                        break
                if self._start_lease(account, now, slot=slot) is not None:
                    started += 1
                    # 不再无条件 break：相位门本身就是“同 tick 不整批”的闸门
                    # （≥2 个空槽时第二次提交必被 phase_pace 挡下）。
        return started

    def _stagger_disabled(self) -> bool:
        return not bool(getattr(self.cfg, "stagger_enabled", DEFAULT_STAGGER_ENABLED))

    def _health_ok_for(self, rec: dict[str, Any], now: float) -> bool | None:
        """逐槽位健康判定（relay ``/v1/health`` 口径，三态）。

        判定条件：

        * 租约必须 ``active`` 且未在排空：排队/启动/终态都不接活 → ``False``；
          **不探端口**（不浪费一次超时，也不把平台未 RUNNING 记成探针失败）。
        * 刚变 ACTIVE 的 ``health_probe_grace_s`` 内 → ``None``（未知）：
          bootstrap/REGISTER 尚未挂上 relay 时不该记 False。
        * 否则拨本机 relay 后端端口 ``/v1/health``：HTTP 200 + JSON 对象且租约
          active → ``True``；503/拒连/超时/空响应 → ``False``。
        * 端口解析不到（relay-status 不可读且无 relay-backends 模板）→ ``None``
          （未知）：不把"测不到"写成"不健康"。

        旧口径（``not degraded and probe_failures == 0``）量的是 Kaggle 平台
        status 轮询成败，与 19020 上 /v1/health 是否 200 无关：relay 明明健康也
        会被记 False（19020=200 却上万条 health_ok=False 的口径错位）。
        ``degraded``/``probe_failures`` 仍留在租约记录里描述平台面，不再充当
        health_ok。
        """
        status = str(rec.get("status") or "")
        if status != LEASE_ACTIVE:
            # 排队/启动/终态：既不接活也不该被记成"探测失败"，按未知（null）发布，
            # 由 ``state`` 字段说明原因；不探端口，不写 False 噪音。
            return None
        if rec.get("draining"):
            # 仍 ACTIVE 但在排空：relay 可能 200，但不应再接新会话。
            return False
        started = _as_float(rec.get("started"))
        grace = max(0, _as_int(getattr(self.cfg, "health_probe_grace_s", 0), 0))
        if started > 0 and now - started < float(grace):
            return None
        try:
            if self._relay_health_probe is not None:
                result = self._relay_health_probe(rec)
                return result if isinstance(result, bool) else None
            ok, detail = relay_health_probe(rec, self.cfg, now=now)
        except Exception as exc:  # noqa: BLE001 — 探针故障不拖垮 tick，按未知处理
            _log(f"relay_health_probe_error id={rec.get('id')} err={type(exc).__name__}")
            return None
        # 探针诊断日志按"每槽位状态变化"记一次（不是每 tick 一条），
        # 否则秒级探针会把"未知/不可达"的噪音变成新的磁盘增长源。
        sig = getattr(self, "_health_probe_sig", None)
        if not isinstance(sig, dict):
            sig = {}
            self._health_probe_sig = sig
        rec_id = str(rec.get("id") or "")
        if ok is None:
            if sig.get(rec_id) != "unknown":
                _log(f"relay_health_probe_unknown id={rec_id} {detail}")
            sig[rec_id] = "unknown"
            return None
        if ok:
            sig[rec_id] = "ok"
            return True
        if sig.get(rec_id) != "down":
            _log(f"relay_health_probe_down id={rec_id} {detail}")
        sig[rec_id] = "down"
        return False

    def _health_map(self, recs: list[dict[str, Any]], now: float) -> dict[str, bool | None]:
        """并行给每个槽位算 health_ok：5 个端口全不可达时最坏一次超时，而非 5 次。"""
        out: dict[str, bool | None] = {}
        if not recs:
            return out
        workers = min(8, len(recs))
        with futures.ThreadPoolExecutor(max_workers=workers) as pool:
            jobs = {
                pool.submit(self._health_ok_for, rec, now): str(rec.get("id") or "")
                for rec in recs
            }
            for job, rec_id in jobs.items():
                try:
                    out[rec_id] = job.result()
                except Exception:  # noqa: BLE001 — 单槽探针异常不影响其它槽
                    out[rec_id] = None
        return out

    def _sessions_max_for(self, rec: dict[str, Any], display_name: str, now: float) -> int | None:
        """该槽位会话容量（真实来源优先，全部未知返回 None，不造 0）。

        优先级：执行端 ``/v1/health.max_sessions``（当前生效上限）>
        relay 注册策略 ``sessions.max`` > 账号调度配置 ``max_concurrent``。
        """
        try:
            cap = relay_sessions_max(rec, self.cfg, now=now)
            if cap is not None:
                return cap
        except Exception:  # noqa: BLE001 — 探针失败不阻断发布，继续别的真实来源
            pass
        try:
            cap = policy_sessions_max(display_name)
            if cap is not None:
                return cap
        except Exception:  # noqa: BLE001
            pass
        try:
            account = self._account(str(rec.get("account") or ""))
            if account is not None:
                cap = _positive_int_or_none(getattr(account, "max_concurrent", None))
                if cap is not None:
                    return cap
        except Exception:  # noqa: BLE001
            pass
        return None

    def _sessions_max_map(
        self, recs: list[dict[str, Any]], display_names: dict[str, str], now: float
    ) -> dict[str, int | None]:
        """并行算各槽位会话容量；单个探针/配置异常只让该槽为未知。"""
        out: dict[str, int | None] = {}
        if not recs:
            return out
        workers = min(8, len(recs))
        with futures.ThreadPoolExecutor(max_workers=workers) as pool:
            jobs = {
                pool.submit(
                    self._sessions_max_for,
                    rec,
                    display_names.get(str(rec.get("id") or ""), ""),
                    now,
                ): str(rec.get("id") or "")
                for rec in recs
            }
            for job, rec_id in jobs.items():
                try:
                    out[rec_id] = job.result()
                except Exception:  # noqa: BLE001
                    out[rec_id] = None
        return out

    def _publish_provider_status(self, now: float) -> None:
        """统一发布 provider 状态 JSON（冻结契约）：best-effort，失败不影响租约。

        生命周期事件由快照差分生成（onboard/register/drain/offboard/health），
        并经契约日志行落 stderr；starts 日预算以 balance 形式呈现
        （amount=今日剩余次数，currency=starts）。health_ok 取自逐槽位 relay
        ``/v1/health`` 探针（见 :meth:`_health_ok_for`）；sessions.max 来自真实
        容量来源，未知时发布 null（见 :meth:`_sessions_max_for`）。
        """
        try:
            recs = list(self.store.all())
            health_by_id = self._health_map(recs, now)
            display_by_id: dict[str, str] = {}
            for rec in recs:
                account_slug = str(rec.get("account") or "")
                slot = _as_int(rec.get("slot"), 0)
                # 展示名按 slot 唯一：5 个槽位都注册为裸 kaggle（P1 要求），
                # 但状态文档/日志要能逐槽位读。追踪键仍是 instance_id
                # （= claim lease_id），provider_status 不会按 name 差分。
                display_by_id[str(rec.get("id") or "")] = (
                    backend_name(account_slug, slot)
                    if account_slug
                    else str(rec.get("backend") or rec.get("id") or "")
                )
            sessions_max_by_id = self._sessions_max_map(recs, display_by_id, now)
            backends = []
            for rec in recs:
                account_slug = str(rec.get("account") or "")
                rec_id = str(rec.get("id") or "")
                display_name = display_by_id.get(rec_id) or (
                    backend_name(account_slug, _as_int(rec.get("slot"), 0))
                    if account_slug
                    else str(rec.get("backend") or rec_id)
                )
                balance = None
                try:
                    limit = None
                    accounts = getattr(self, "accounts", None)
                    if accounts:
                        acct = account_by_slug(accounts, account_slug)
                        if acct is not None:
                            limit = self._starts_limit(acct)
                    balance = {
                        "amount": float(self.budget.remaining(account_slug, now, limit)),
                        "currency": "starts",
                        "runway_h": None,
                    }
                except Exception:  # noqa: BLE001 — 预算读失败不阻断状态发布
                    balance = None
                try:
                    active = self._session_count(rec)
                except Exception:  # noqa: BLE001
                    active = None
                health_ok = health_by_id.get(rec_id)
                sessions_max = sessions_max_by_id.get(rec_id)
                backends.append({
                    "name": display_name,
                    "state": rec.get("status"),
                    "health_ok": health_ok,
                    "sessions": {"active": active or 0, "max": sessions_max},
                    "lease": {
                        "role": rec.get("role") or "",
                        "expires_at": int(_as_float(rec.get("expires_at"))),
                    },
                    "balance": balance,
                    "instance_id": rec.get("id") or "",
                })

            def _on_events(events: list[dict[str, Any]]) -> None:
                for event in events:
                    suppressed = _as_int(event.get("suppressed"), 0)
                    msg = str(event.get("detail") or event["event"])
                    if suppressed:
                        msg = f"{msg}（此前 {suppressed} 次未记录）"
                    _log(json.dumps(pstatus.make_log_record(
                        level="INFO", provider="kaggle", backend=event["backend"],
                        kind="leased", event=event["event"], msg=msg,
                        instance_id=event.get("instance_id"),
                        suppressed=suppressed,
                        ts=event.get("ts") or int(now),
                    ), ensure_ascii=False))

            pstatus.publish_status(
                "kaggle", kind="leased", backends=backends,
                preferred=str(self.cfg.account_state_dir()), now=now, on_events=_on_events,
            )
        except Exception as exc:  # noqa: BLE001 — 状态发布失败只记账，不影响租约
            self._last_error = _redact(f"provider_status_publish_failed:{type(exc).__name__}")

    def _log_register_collisions(self) -> None:
        """同名注册冲突诊断：多个活跃租约共用一个 serve 名时打一行。

        relay 对同名注册是后到顶替（REGISTER-REPLACED），但控制面原先完全
        看不到这件事：5 个槽位都注册裸 kaggle 时，隧道会在槽位间分钟级翻转。
        这里按活跃租约聚合，仅当冲突集合变化时记录一次（不刷屏）。
        """
        groups: dict[str, list[dict[str, Any]]] = {}
        for rec in self.store.all():
            if rec.get("status") not in LIVE_STATUSES:
                continue
            if rec.get("role") == "draining" or rec.get("draining"):
                continue
            groups.setdefault(str(rec.get("backend") or ""), []).append(rec)
        signature = tuple(
            sorted(
                (name, tuple(sorted(str(r.get("id") or "") for r in rows)))
                for name, rows in groups.items()
                if name and len(rows) > 1
            )
        )
        if signature == getattr(self, "_last_collision_sig", None):
            return
        self._last_collision_sig = signature
        for name, rows in sorted(groups.items()):
            if not name or len(rows) < 2:
                continue
            detail = ";".join(
                "slot=%s id=%s status=%s"
                % (r.get("slot"), r.get("id"), r.get("status"))
                for r in sorted(rows, key=lambda x: (str(x.get("slot")), str(x.get("id"))))[:5]
            )
            # 冲突即“relay agents 恒为 1 / 隧道分钟级翻转”的直接证据：
            # 裸名 kaggle 只对应一个 relay 监听，其余槽位端口必然空载。
            _log(
                "register_name_collision name=%s count=%d %s hint=%s"
                % (
                    name,
                    len(rows),
                    detail,
                    (
                        "shared_register_name; 多槽位需逐槽位唯一名"
                        "（KAGGLE_PER_SLOT_REGISTER_NAMES=1 或账号 max_concurrent>1）"
                        "且 relay 已装对应 relay-backends 模板"
                        if name == "kaggle"
                        else "per_slot_names_duplicated; 检查槽位分配"
                    ),
                )
            )

    # —— 主循环 ——

    def _log_round_decisions(self, now: float) -> None:
        """每轮每个启用账号一行决策审计（push / 点名不推原因 + 下次时刻）。

        沉默=bug：即使没有任何 push（预算耗尽、容量满、相位未到、接班退避），
        也必须留下 ``kaggle_decision`` 行，便于现场直接 grep 而不靠猜日志路径。
        """
        leases = self.store.all()
        for account in self.accounts:
            if not account.enabled:
                continue
            mine = [r for r in leases if r.get("account") == account.slug]
            live = [r for r in mine if r.get("status") in LIVE_STATUSES]
            cap = max(1, _as_int(account.max_concurrent, 1))
            events = [e for e in self._round_events if e.get("account") == account.slug]
            pushed = [e for e in events if e.get("action") == "pushed"]
            failed = [e for e in events if e.get("action") == "push_failed"]
            budget_blocked = [e for e in events if e.get("action") == "budget_blocked"]
            circuit_blocked = [e for e in events if e.get("action") == "circuit_blocked"]
            limit = self._starts_limit(account)
            remaining = self.budget.remaining(account.slug, now, limit)
            next_at = 0
            extra = ""
            if pushed:
                action, result, reason = "push", "ok", "pushed"
                extra = "refs=" + ",".join(str(e.get("ref") or "") for e in pushed)
            elif failed:
                action, result, reason = "push", "failed", "push_failed"
                extra = f"last_error={failed[-1].get('error') or self._last_error}"
            else:
                action, result = "wait", "blocked"
                pending_next = min(
                    (
                        _as_float(r.get("successor_next_at"), 0.0)
                        for r in mine
                        if r.get("successor_needed")
                        and _as_float(r.get("successor_next_at"), 0.0) > now
                    ),
                    default=0.0,
                )
                circuit_reason = self._circuit_block_reason(account, now)
                if circuit_blocked or circuit_reason:
                    reason = "circuit_open"
                    extra = f"circuit={circuit_reason or circuit_blocked[-1].get('reason') or 'open'}"
                elif (limit > 0 and remaining <= 0) or budget_blocked:
                    reason = "budget_exhausted"
                    # 预算按 UTC 日重置：下一次可用时刻就是下一个 UTC 零点。
                    next_at = int((math.floor(now / 86400.0) + 1) * 86400)
                elif len(live) >= cap:
                    reason = "at_capacity"
                elif pending_next > 0:
                    reason = "successor_backoff"
                    next_at = int(math.ceil(pending_next))
                else:
                    slot = 0
                    while slot < cap and self._holding(account, slot) is not None:
                        slot += 1
                    allowed, gate = self._stagger_gate(
                        account, min(slot, cap - 1), now, leases
                    )
                    reason = str(gate.get("reason") or ("ready" if allowed else "unknown"))
                    next_at = _as_int(gate.get("next_allowed_at"), 0)
            _log(
                f"kaggle_decision account={account.slug} action={action} "
                f"result={result} reason={reason} next_at={int(next_at)} "
                f"live={len(live)}/{cap} budget_left={remaining}"
                + (f" {extra}" if extra else "")
            )

    def reconcile(self, now: float | None = None) -> dict[str, Any]:
        now = self._now() if now is None else float(now)
        self._round_events = []
        # 每 tick 一次只读轮询：磁盘从 ENOSPC 恢复后，survival 日志 pending 事件自动补写。
        try:
            survival_log.poll_recovery()
        except Exception:  # noqa: BLE001 — 恢复轮询失败不影响租约主流程
            pass
        # 存量同步批：只把无会话的空闲槽提前 drain（有会话的槽一律不动），
        # 逐步把同步的 drain/退休相位拉开；紧随其后的 tick 会走既有 retire 路径。
        self._desync_synchronized_slots(now)
        for rec in self.store.all():
            if rec.get("status") in LIVE_STATUSES:
                self._tick_lease(rec, now)
        started = self._start_successors(now)
        # 退休推后（successor_needed）优先，再对剩余临时 active 提前推送（lead）。
        # 顺序不能反：退休的槽刚空出来，必须先给待接班记录用。
        started += self._start_lead_successors(now)
        started += self._ensure_pool(now)
        # 兜底告警（2026-12-15）：离 drain <4h 且同槽仍无在途后继 → ALERT + state。
        try:
            self._alert_lead_horizon(now)
        except Exception as exc:  # noqa: BLE001 — 告警失败不影响租约主流程
            self._last_error = _redact(f"lead_horizon_alert_failed:{type(exc).__name__}")
        try:
            self.store.publish(self.cfg.state_file, now)
        except (OSError, ValueError) as exc:  # noqa: BLE001 — 发布失败不影响租约
            self._last_error = _redact(f"publish_failed:{type(exc).__name__}")
        self._publish_provider_status(now)
        self._log_register_collisions()
        self._log_round_decisions(now)
        return self.snapshot(now=now, started=started)

    def snapshot(self, now: float | None = None, started: int = 0) -> dict[str, Any]:
        now = self._now() if now is None else float(now)
        leases = self.store.all()
        lead_s, lead_detail = self._effective_successor_lead_s(now, leases)
        rows = []
        for rec in leases:
            remaining = max(0, int(_as_float(rec.get("expires_at")) - now))
            anchor = self._lead_anchor_at(rec)
            drain_in = max(0, int(anchor - now)) if anchor > 0 else 0
            alert_horizon = max(
                0,
                _as_int(
                    getattr(
                        self.cfg,
                        "successor_lead_alert_horizon_s",
                        DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S,
                    ),
                    DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S,
                ),
            )
            has_live_successor = self._live_successor(rec, leases) is not None
            rows.append(
                {
                    "backend": rec.get("backend"),
                    "account": rec.get("account"),
                    "slot": _as_int(rec.get("slot"), 0),
                    "id": rec.get("id"),
                    "pushed_at": int(_as_float(rec.get("pushed_at"), 0.0)),
                    "status": rec.get("status"),
                    "role": rec.get("role"),
                    "draining": bool(rec.get("draining")),
                    "expires_in_s": remaining,
                    "last_status": rec.get("last_status"),
                    "queue_latency_s": int(rec.get("queue_latency_s") or 0),
                    "successor_needed": bool(rec.get("successor_needed")),
                    "successor_ref": rec.get("successor_ref") or "",
                    "predecessor": rec.get("predecessor") or "",
                    # lead 视野（2026-12-15）：锚点 = drain_at，不是 expires_at。
                    "drain_at": int(rec.get("drain_at") or 0),
                    "drain_in_s": drain_in,
                    "in_lead_window": bool(
                        rec.get("status") == LEASE_ACTIVE
                        and not rec.get("draining")
                        and anchor > 0
                        and drain_in > 0
                        and drain_in <= lead_s
                    ),
                    "has_live_successor": has_live_successor,
                    # state 可判：drain 前 < horizon（默认 4h）且同槽无 in-flight 后继。
                    "lead_short": bool(
                        rec.get("status") == LEASE_ACTIVE
                        and not rec.get("draining")
                        and anchor > 0
                        and 0 < drain_in < alert_horizon
                        and not has_live_successor
                    ),
                    "successor_alert_at": int(rec.get("successor_alert_at") or 0),
                    "successor_alert_reason": rec.get("successor_alert_reason") or "",
                    "lead_successor_at": int(rec.get("lead_successor_at") or 0),
                    "lead_handover_at": int(rec.get("lead_handover_at") or 0),
                    # 相位错峰审计面：等待相位的原因/下次允许时刻/提前 drain 标记。
                    "stagger_wait_reason": rec.get("stagger_wait_reason")
                    or rec.get("lead_successor_stagger_reason")
                    or "",
                    "stagger_next_at": int(
                        rec.get("stagger_next_at")
                        or rec.get("lead_successor_stagger_next_at")
                        or 0
                    ),
                    "stagger_desync_at": int(rec.get("stagger_desync_at") or 0),
                }
            )
        rows.sort(key=lambda r: (str(r["account"]), str(r["backend"])))
        accounts_stagger: dict[str, Any] = {}
        for account in self.accounts:
            if not account.enabled:
                continue
            interval, detail = self._stagger_interval(account, now, leases)
            # 与 lead 路径同口径：若该账号有 active 已进 lead 窗口、且同槽无后继，
            # 则相位门的快照必须按 expiry_override 仲裁后的结果发布（否则扫描看到
            # push_allowed=False 但实际已破相位 push，审计面与行为不一致）。
            urgent_expiry = self._lead_urgent_expiry(account, now, leases)
            allowed, gate = self._stagger_gate(
                account, 0, now, leases, expiry_override=urgent_expiry
            )
            eff_interval = float(
                gate.get("effective_interval_s")
                or max(
                    interval,
                    _as_int(
                        getattr(
                            self.cfg,
                            "stagger_min_push_gap_s",
                            DEFAULT_STAGGER_MIN_PUSH_GAP_S,
                        ),
                        DEFAULT_STAGGER_MIN_PUSH_GAP_S,
                    ),
                )
            )
            accounts_stagger[account.slug] = {
                **detail,
                "effective_interval_s": int(round(eff_interval)),
                "slot_phase_s": [
                    int(round(slot * eff_interval)) for slot in range(account.max_concurrent)
                ],
                "last_push_at": int(gate.get("last_push_at") or 0),
                "next_push_at": int(gate.get("next_allowed_at") or 0),
                "push_allowed": bool(allowed),
                "gate_reason": gate.get("reason"),
                "lead_expiry_at": int(urgent_expiry or 0),
                "lead_deadline_at": int(gate.get("lead_deadline_at") or 0),
                "expiry_override_at": int(gate.get("expiry_override_at") or 0),
            }
        return {
            "now": int(now),
            "leases": rows,
            "started": started,
            "budget": self.budget.snapshot(now),
            "last_error": self._last_error,
            "secret_channel": self.channel.mode,
            # 现行 lead 策略（部署后主会话/扫描核验 gate 的直接依据）。
            "successor_lead": {
                "effective_s": int(lead_s),
                "hours": round(lead_s / 3600.0, 2),
                "anchor": "drain_at",
                "trigger": "drain_at - (queue_p95 + margin)",
                "alert_horizon_s": int(
                    getattr(
                        self.cfg,
                        "successor_lead_alert_horizon_s",
                        DEFAULT_SUCCESSOR_LEAD_ALERT_HORIZON_S,
                    )
                ),
                "handover": bool(
                    getattr(
                        self.cfg, "proactive_reclaim", False
                    )
                    and getattr(
                        self.cfg, "successor_lead_handover", DEFAULT_SUCCESSOR_LEAD_HANDOVER
                    )
                ),
                **lead_detail,
            },
            # 相位错峰策略（部署后核验“不再整批提交”的直接依据）。
            "stagger": {
                "enabled": not self._stagger_disabled(),
                "cold_start_batch": bool(
                    getattr(
                        self.cfg, "stagger_cold_start_batch", DEFAULT_STAGGER_COLD_START_BATCH
                    )
                ),
                "desync": bool(getattr(self.cfg, "stagger_desync", DEFAULT_STAGGER_DESYNC)),
                "expiry_override": bool(
                    getattr(
                        self.cfg,
                        "stagger_expiry_override",
                        DEFAULT_STAGGER_EXPIRY_OVERRIDE,
                    )
                ),
                "queue_est_override_s": int(getattr(self.cfg, "stagger_queue_est_s", 0) or 0),
                "default_queue_est_s": int(DEFAULT_STAGGER_QUEUE_EST_S),
                "min_push_gap_s": int(
                    _as_int(
                        getattr(
                            self.cfg,
                            "stagger_min_push_gap_s",
                            DEFAULT_STAGGER_MIN_PUSH_GAP_S,
                        ),
                        DEFAULT_STAGGER_MIN_PUSH_GAP_S,
                    )
                ),
                "accounts": accounts_stagger,
            },
        }


def build_controller(
    *,
    config_path: str | Path = DEFAULT_ACCOUNTS_FILE,
    state_dir: str = "",
    lease_file: str = "",
    claim_url: str = "",
    nonce_channel: str = "dataset",
    api: Any = None,
    now: Callable[[], float] = time.time,
) -> KaggleLeaseController:
    """按仓库内配置装配控制器；admin 主进程可直接调用后 ``reconcile()``。"""
    accounts = load_accounts(config_path)
    cfg = load_lease_config(
        config_path,
        accounts_file=str(config_path),
        state_dir=state_dir,
        state_file=lease_file or DEFAULT_LEASE_FILE,
        claim_url=claim_url or DEFAULT_CLAIM_URL,
        nonce_channel=nonce_channel,
    )
    channel = KernelNonceChannel(cfg.nonce_channel, cfg.nonce_secret_name)
    return KaggleLeaseController(
        cfg,
        accounts,
        api=api or CliKaggleApi(),
        store=LeaseStore(cfg.state_path()),
        budget=StartBudget(cfg.budget_path(), cfg.max_starts_per_day),
        claimer=LocalClaimIssuer(),
        channel=channel,
        builder=KernelBuilder(cfg.bootstrap_path),
        now=now,
    )


# —— CLI ——


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python3 harness/kaggle_lease.py",
        description="Kaggle batch kernel 租约控制器（batch，非常驻 kernel）",
    )
    p.add_argument("--config", default=str(DEFAULT_ACCOUNTS_FILE), help="账号配置路径")
    p.add_argument("--state-dir", default="", help="状态目录（默认 COLAB_LAB_STATE）")
    p.add_argument("--lease-file", default="", help="发布的租约文件路径")
    p.add_argument("--claim-url", default="", help="控制面 claim 端点 URL")
    p.add_argument("--nonce-channel", choices=("dataset", "env", "secrets"), default="dataset")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="打印租约/预算快照（不含任何秘密）")
    sub.add_parser("tick", help="执行一次 reconcile")
    pr = sub.add_parser("run", help="循环 reconcile（长驻控制器）")
    pr.add_argument("--interval", type=float, default=DEFAULT_POLL_S)
    pl = sub.add_parser("smoke-list", help="只读冒烟：列出账号下的 kernel")
    pl.add_argument("--account", default="", help="账号 slug（默认第一个启用账号）")
    ps = sub.add_parser("stop", help="删除一个 kernel 并把租约标 stopped")
    ps.add_argument("--id", required=True, help="租约 id（owner/slug）")
    return p


def _make(args: argparse.Namespace):
    accounts = load_accounts(args.config)
    cfg = load_lease_config(
        args.config,
        accounts_file=str(args.config),
        state_dir=args.state_dir,
        state_file=args.lease_file or DEFAULT_LEASE_FILE,
        claim_url=args.claim_url or DEFAULT_CLAIM_URL,
        nonce_channel=args.nonce_channel,
    )
    channel = KernelNonceChannel(cfg.nonce_channel, cfg.nonce_secret_name)
    ctrl = KaggleLeaseController(
        cfg,
        accounts,
        api=CliKaggleApi(),
        store=LeaseStore(cfg.state_path()),
        budget=StartBudget(cfg.budget_path(), cfg.max_starts_per_day),
        claimer=LocalClaimIssuer(),
        channel=channel,
        builder=KernelBuilder(cfg.bootstrap_path),
    )
    return ctrl, accounts


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.cmd == "smoke-list":
        accounts = load_accounts(args.config)
        acct = account_by_slug(accounts, args.account) if args.account else None
        if acct is None:
            enabled = [a for a in accounts if a.enabled]
            acct = enabled[0] if enabled else None
        if acct is None:
            print("没有可用账号（检查配置或 enabled）", file=sys.stderr)
            return 2
        if not acct.token_file or not Path(acct.token_file).expanduser().is_file():
            print(f"账号 {acct.slug} 的 token 文件不可用，跳过只读冒烟", file=sys.stderr)
            return 3
        api = CliKaggleApi()
        try:
            env = _push_env(acct, {}, KaggleLeaseConfig())
            out = api.list_kernels(acct.owner, env)
        except Exception as exc:  # noqa: BLE001 — 只读冒烟失败不打印任何凭据
            print(f"smoke-list 失败：{type(exc).__name__}", file=sys.stderr)
            return 1
        # 只输出行数与首行摘要，绝不回显 token。
        lines = [ln for ln in out.splitlines() if ln.strip()]
        print(f"kernels={max(0, len(lines) - 1)}")
        return 0
    ctrl, _accounts = _make(args)
    if args.cmd == "status":
        print(json.dumps(ctrl.snapshot(), ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "tick":
        print(json.dumps(ctrl.reconcile(), ensure_ascii=False, indent=2))
        return 0
    if args.cmd == "run":
        interval = max(1.0, float(args.interval))
        try:
            while True:
                ctrl.reconcile()
                time.sleep(interval)
        except KeyboardInterrupt:
            return 0
    if args.cmd == "stop":
        rec = ctrl.store.get(args.id)
        if rec is None:
            print(f"找不到租约 {args.id}", file=sys.stderr)
            return 2
        now = time.time()
        ctrl._retire(rec, "manual_stop", now, lost=False)
        rec["successor_needed"] = False
        ctrl.store.upsert(rec)
        ctrl.store.publish(ctrl.cfg.state_file, now)
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
