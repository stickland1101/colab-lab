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
* starts 预算按账号、按 UTC 日计数（默认 ≤10/天），状态文件跨重启持久。

用法::

    python3 harness/kaggle_lease.py status
    python3 harness/kaggle_lease.py tick
    python3 harness/kaggle_lease.py run --interval 60
    python3 harness/kaggle_lease.py smoke-list --account balsercamps
    python3 harness/kaggle_lease.py stop --id balsercamps/bridge-kaggle-...
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable

HARNESS_DIR = Path(__file__).resolve().parent
if str(HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(HARNESS_DIR))

import claim  # noqa: E402
import config  # noqa: E402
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

#: 会话上限 12h；11h 主动排空（留 1h 给在跑会话收尾）。
SESSION_MAX_S = 12 * 3600
DRAIN_AT_S = 11 * 3600
DEFAULT_DRAIN_GRACE_S = 300
#: 首次观测到 RUNNING 后多久还没 REGISTER 上判超时（2026-12-05 队列耐心修复：1800=30min）。
DEFAULT_REGISTER_TIMEOUT_S = 1800
#: QUEUED 超过该时长判排队超时（2026-12-05 队列耐心修复：21600=6h，平台 batch CPU 准入是随机彩票，
#: 重推会清零排队位置，故给足长排队耐心）。
DEFAULT_QUEUE_TIMEOUT_S = 21600
#: 接班退避：首次立即试，失败后 base 起翻倍，封顶 max。
DEFAULT_SUCCESSOR_BACKOFF_S = 30
DEFAULT_SUCCESSOR_BACKOFF_MAX_S = 600
#: 接班目标延迟（tick 间隔 + push 预算须落在此值内）。
DEFAULT_SUCCESSOR_TARGET_S = 300
DEFAULT_POLL_S = 60.0
DEFAULT_DATASET_READY_TIMEOUT_S = 300
DEFAULT_DATASET_READY_POLL_S = 10.0
DEFAULT_MAX_STARTS_PER_DAY = 10
#: Kaggle kernel 单个 batch 会话硬上限（秒）。
KAGGLE_MAX_TIMEOUT_S = 12 * 3600

DEFAULT_ACCOUNTS_FILE = HARNESS_DIR / "kaggle-accounts.json"
DEFAULT_BOOTSTRAP = HARNESS_DIR.parent / "kaggle" / "bootstrap.py"
DEFAULT_CLAIM_URL = "https://colab.uglycat.cc/v1/executor/claim"
DEFAULT_CLAIM_BACKEND = "kaggle"
#: claim nonce TTL：队列 21600 + 注册 1800 + 余量 1800 = 25200（2026-12-05 队列耐心修复）。
DEFAULT_CLAIM_TTL_S = 25200
#: 账号默认并发票数：Kaggle batch CPU 并发上限 5（含 QUEUED），占满最大化准入机会。
DEFAULT_MAX_CONCURRENT = 5
NONCE_DATASET_PREFIX = "bridge-nonce-"
DEFAULT_LEASE_FILE = "~/.config/bridge/kaggle-lease.json"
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
    register_timeout_s: int = DEFAULT_REGISTER_TIMEOUT_S
    queue_timeout_s: int = DEFAULT_QUEUE_TIMEOUT_S
    successor_backoff_s: int = DEFAULT_SUCCESSOR_BACKOFF_S
    successor_backoff_max_s: int = DEFAULT_SUCCESSOR_BACKOFF_MAX_S
    successor_target_s: int = DEFAULT_SUCCESSOR_TARGET_S
    poll_s: float = DEFAULT_POLL_S
    dataset_ready_timeout_s: int = DEFAULT_DATASET_READY_TIMEOUT_S
    dataset_ready_poll_s: float = DEFAULT_DATASET_READY_POLL_S
    max_starts_per_day: int = DEFAULT_MAX_STARTS_PER_DAY
    claim_url: str = DEFAULT_CLAIM_URL
    claim_backend: str = DEFAULT_CLAIM_BACKEND
    claim_ttl_s: int = DEFAULT_CLAIM_TTL_S
    nonce_channel: str = "dataset"
    nonce_secret_name: str = "BRIDGE_CLAIM_NONCE"
    state_file: str = DEFAULT_LEASE_FILE
    state_dir: str = ""
    accounts_file: str = str(DEFAULT_ACCOUNTS_FILE)
    bootstrap_path: str = str(DEFAULT_BOOTSTRAP)
    kernel_timeout_s: int = KAGGLE_MAX_TIMEOUT_S
    dataset_sources: list[str] = field(default_factory=list)
    enable_gpu: bool = False
    provisioning: bool = True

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
    starts = _as_int(row.get("max_starts_per_day"), default_starts)
    if starts <= 0:
        starts = default_starts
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
    default_starts = _as_int(doc.get("max_starts_per_day"), DEFAULT_MAX_STARTS_PER_DAY)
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


def backend_name(slug: str, slot: int = 0) -> str:
    """租约 backend 名：slot 0 为 kaggle-<slug>，其余加序号。"""
    return f"kaggle-{slug}" if slot <= 0 else f"kaggle-{slug}-{slot + 1}"


def kernel_slug(slug: str, slot: int, now: float) -> str:
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime(now))
    return f"bridge-kaggle-{slug}-{slot + 1}-{stamp}"

# —— starts 预算（跨重启持久） ——


class StartBudget:
    """按账号、按 UTC 日计数；文件 0600、原子写。"""

    def __init__(self, path: str | Path, default_limit: int = DEFAULT_MAX_STARTS_PER_DAY):
        self.path = Path(path).expanduser()
        self.default_limit = default_limit

    def _load(self) -> dict[str, Any]:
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
        parent = self.path.parent
        parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
        tmp = self.path.with_name(self.path.name + ".tmp")
        data = json.dumps(doc, ensure_ascii=False, sort_keys=True, indent=2).encode()
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, self.path)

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
        return max(0, cap - self.used(slug, now))

    def consume(self, slug: str, now: float, limit: int | None = None) -> bool:
        """原子地占一个 starts 配额；预算耗尽返回 False。"""
        cap = self.default_limit if limit is None else int(limit)
        doc = self._today(now)
        used = _as_int(doc["accounts"].get(slug), 0)
        if used >= cap:
            return False
        doc["accounts"][slug] = used + 1
        self._save(doc)
        return True

    def snapshot(self, now: float) -> dict[str, Any]:
        doc = self._today(now)
        return {"day": doc["day"], "accounts": dict(doc["accounts"])}


# —— 租约存储 + 发布 ——


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(parent, 0o700)
    except OSError:
        pass
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def _atomic_write_json(path: Path, doc: Any) -> None:
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(parent, 0o700)
    except OSError:
        pass
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(doc, f, ensure_ascii=False, indent=2, allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class LeaseStore:
    """控制器内部状态 + bridge 公开租约文件（与 colab-lease.json 同 schema）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path).expanduser()

    def _load(self) -> dict[str, Any]:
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
        _atomic_write_json(self.path, doc)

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

    def publish(self, path: str | Path, now: float) -> None:
        """原子发布 bridge 公开视图；不含任何 token / nonce。"""
        rows = [public_row(rec) for rec in self.all()]
        rows.sort(key=lambda r: (r["backend"], r["id"]))
        _atomic_write_json(
            Path(path).expanduser(),
            {"version": 1, "updated": int(now), "leases": rows},
        )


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

    def dataset_slug(self, slot: int) -> str:
        return f"{NONCE_DATASET_PREFIX}{int(slot)}"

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
    ) -> NonceDataset:
        path = Path(root) / self.dataset_slug(slot)
        path.mkdir(parents=True, exist_ok=True)
        (path / "bridge-claim.json").write_text(
            json.dumps(
                {
                    "claim_url": claim_url,
                    "claim_backend": claim_backend,
                    "lease_id": lease_id,
                    "nonce": nonce,
                },
                ensure_ascii=False,
                sort_keys=True,
            )
            + "\n"
        )
        (path / "dataset-metadata.json").write_text(
            json.dumps(
                {
                    "title": self.dataset_slug(slot),
                    "id": f"{owner}/{self.dataset_slug(slot)}",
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
            ref=f"{owner}/{self.dataset_slug(slot)}",
            slug=self.dataset_slug(slot),
        )


class LocalClaimIssuer:
    """用 ``harness.claim`` 的 issue 语义签发 nonce（与 8790 端点共享状态目录）。"""

    def __init__(self, store: claim.NonceStore | None = None):
        self.store = store or claim.NonceStore()

    def issue(self, backend: str = DEFAULT_CLAIM_BACKEND, ttl: int = DEFAULT_CLAIM_TTL_S) -> str:
        return self.store.issue(backend, ttl)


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
            raise FileNotFoundError(f"bootstrap 不存在：{self.bootstrap_path}")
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
        self._session_count = session_count or (lambda rec: None)
        self._now = now
        self._sleep = sleep if sleep is not None else time.sleep
        self._monotonic = monotonic if monotonic is not None else time.monotonic
        self._last_error = ""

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
        ref = str(rec.get("nonce_dataset") or "")
        if not ref:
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

    def _wait_for_nonce_dataset_ready(self, ref: str, env: dict[str, str]) -> float:
        """轮询 dataset 状态直到 ready（有界）；只返回耗时，绝不记录秘密。

        超时或终态失败抛错，由 ``_start_lease`` 的既有 push_failed 清理路径
        删除 nonce dataset。旧 fake API 无此方法时跳过等待（保持兼容）。
        """
        status_fn = getattr(self.api, "datasets_status", None)
        if status_fn is None:
            status_fn = getattr(self.api, "dataset_status", None)
        if status_fn is None:
            _log(f"dataset_ready_skip ref={ref} reason=no_datasets_status_api dataset_ready_wait_s=0")
            return 0.0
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
            if status == "ready":
                _log(f"dataset_ready ref={ref} dataset_ready_wait_s={elapsed:.1f} polls={polls}")
                return elapsed
            if status in ("failed", "deleted"):
                _log(
                    f"dataset_ready_failed ref={ref} status={status} "
                    f"dataset_ready_wait_s={elapsed:.1f} polls={polls}"
                )
                raise RuntimeError(f"dataset_status_{status}")
            if elapsed >= timeout_s:
                _log(
                    f"dataset_ready_timeout ref={ref} status={status} "
                    f"dataset_ready_wait_s={elapsed:.1f} timeout_s={timeout_s:.1f} polls={polls}"
                )
                raise TimeoutError("dataset_ready_timeout")
            _log(
                f"dataset_ready_wait ref={ref} status={status} "
                f"dataset_ready_wait_s={elapsed:.1f} polls={polls}"
            )
            self._sleep(min(poll_s, timeout_s - elapsed) if poll_s > 0 else 0.0)

    # —— 启动一个租约 ——

    def _start_lease(
        self, account: KaggleAccount, now: float, slot: int = 0, predecessor: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        limit = account.max_starts_per_day or self.cfg.max_starts_per_day
        if not self.budget.consume(account.slug, now, limit):
            _log(f"budget_exhausted account={account.slug} day={utc_day(now)}")
            return None
        slug = kernel_slug(account.slug, slot, now)
        nonce = ""
        nonce_dataset: NonceDataset | None = None
        dataset_root: Path | None = None
        dataset_ready_wait_s = 0.0
        try:
            if not account.token_file:
                raise ValueError(f"账号 {account.slug} 未配置 token_file")
            nonce = self.claimer.issue(self.cfg.claim_backend, self.cfg.claim_ttl_s)
            lease_id = f"{account.owner}/{slug}"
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
                )
                env = self._env(account)
                self.api.datasets_upsert(nonce_dataset, env)
                dataset_ready_wait_s = self._wait_for_nonce_dataset_ready(nonce_dataset.ref, env)
                spec = self.builder.build(
                    account, slug, self.cfg, self.channel, [nonce_dataset.ref]
                )
            else:
                spec = self.builder.build(account, slug, self.cfg, self.channel)
                env = self._env(account, nonce)
            self.api.push(spec, env)
            if self.builder.root is None:
                shutil.rmtree(spec.workdir, ignore_errors=True)
        except Exception as exc:  # noqa: BLE001 — push 失败不拖垮整个 tick
            self._last_error = _redact(f"push_failed:{type(exc).__name__}", nonce)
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
            _log(f"push_failed account={account.slug} err={type(exc).__name__}")
            return None
        finally:
            if dataset_root is not None:
                shutil.rmtree(dataset_root, ignore_errors=True)
            nonce = ""  # 尽早丢掉明文引用（Python 不保证擦除，但不再持有）
        rec = {
            "id": spec.ref,
            "backend": backend_name(account.slug, slot),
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
            "started": now,
            "updated": now,
            "expires_at": int(now + self.cfg.session_max_s),
            "drain_at": int(now + self.cfg.drain_at_s),
            "draining": False,
            "draining_since": 0,
            "degraded": False,
            "probe_failures": 0,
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
            "provider": "kaggle",
            "generation": _as_int((predecessor or {}).get("generation"), 0) + 1,
        }
        self._apply_sentinel(rec, self._sentinel_marker(), now)
        self.store.upsert(rec)
        _log(f"started account={account.slug} backend={rec['backend']} ref={rec['ref']}")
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
        rec["updated"] = now
        rec["successor_needed"] = True
        rec["successor_since"] = int(now)
        account = self._account(rec.get("account") or "") or KaggleAccount(slug=rec["account"])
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

    # —— 单租约推进 ——

    def _tick_lease(self, rec: dict[str, Any], now: float) -> None:
        account = self._account(rec.get("account") or "")
        if account is None:
            return
        try:
            status = self.api.status(rec["ref"], self._env(account))
        except Exception as exc:  # noqa: BLE001 — 轮询失败只累计，不直接判死
            rec["probe_failures"] = _as_int(rec.get("probe_failures")) + 1
            rec["degraded"] = rec["probe_failures"] >= 2
            rec["last_error"] = _redact(f"status_error:{type(exc).__name__}")
            rec["updated"] = now
            self.store.upsert(rec)
            return
        rec["last_status"] = status
        rec["probe_failures"] = 0
        rec["degraded"] = False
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
            rec["queue_latency_s"] = int(max(0.0, since_push))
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
            rec["queue_latency_s"] = int(max(0.0, since_push))
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_RUNNING,
                {"queue_latency_s": rec["queue_latency_s"]}, ts=now,
            )
            rec["status"] = LEASE_ACTIVE
            rec["started"] = now
            rec["expires_at"] = int(now + self.cfg.session_max_s)
            rec["drain_at"] = int(now + self.cfg.drain_at_s)
            self._delete_nonce_dataset(rec, now)
            _log(f"active id={rec['id']}")
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_ACTIVE,
                {"queue_latency_s": rec["queue_latency_s"]}, ts=now,
            )
        elif rec.get("status") == LEASE_ACTIVE and status == "running":
            survival_log.record(
                "kaggle", rec.get("account") or "", rec["id"], survival_log.EVENT_ALIVE, {}, ts=now
            )

        # 4) 12h 硬上限 → 退休（无论会话是否归零）
        if now >= _as_float(rec.get("expires_at")):
            self.store.upsert(rec)
            self._retire(rec, "session_max", now, lost=False)
            return

        # 5) 11h 主动排空：标 draining，等空后删 kernel
        if now >= _as_float(rec.get("drain_at")) and not rec.get("skip_drain"):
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
            limit = account.max_starts_per_day or self.cfg.max_starts_per_day
            if self.budget.remaining(account.slug, now, limit) <= 0:
                continue
            return account
        return None

    def _successor_delay(self, attempts: int) -> float:
        """接班退避：首次不等待；第 n 次失败后 base*2**(n-1)，封顶 max。"""
        base = max(1.0, float(self.cfg.successor_backoff_s))
        cap = max(base, float(self.cfg.successor_backoff_max_s))
        step = max(0, min(int(attempts) - 1, 16))
        return min(cap, base * (2**step))

    def _start_successors(self, now: float) -> int:
        started = 0
        for rec in self.store.all():
            if not rec.get("successor_needed"):
                continue
            if now < _as_float(rec.get("successor_next_at")):
                continue  # 退避窗口内不重试（避免对排队超时的账号狂刷）
            account = self._pick_account(now, preferred=rec.get("account") or "")
            if account is None:
                rec["successor_attempts"] = _as_int(rec.get("successor_attempts")) + 1
                delay = self._successor_delay(rec["successor_attempts"])
                rec["successor_next_at"] = int(now + delay)
                rec["successor_backoff_s"] = int(delay)
                rec["updated"] = now
                self.store.upsert(rec)
                continue
            slot = 0
            while slot < account.max_concurrent and self._holding(account, slot) is not None:
                slot += 1
            if slot >= account.max_concurrent:
                continue
            new = self._start_lease(account, now, slot=slot, predecessor=rec)
            if new is not None:
                latency = int(now - _as_float(rec.get("successor_since"), now))
                rec["successor_needed"] = False
                rec["successor_latency_s"] = latency
                rec["successor_ref"] = new["id"]
                rec["successor_next_at"] = 0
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
        """为启用账号补齐空槽；有 pending successor 的账号留给接班逻辑。"""
        if not self.cfg.provisioning:
            return 0
        pending_accounts = {
            r.get("account") for r in self.store.all() if r.get("successor_needed")
        }
        started = 0
        marker = self._sentinel_marker()
        for account in self.accounts:
            if not account.enabled or account.slug in pending_accounts:
                continue
            reserved = self._sentinel_slot(account, marker)
            for slot in range(account.max_concurrent):
                if slot == reserved:
                    continue  # marker-enabled slot 2 remains the sentinel placeholder
                if self._holding(account, slot) is not None:
                    continue
                if self._start_lease(account, now, slot=slot) is not None:
                    started += 1
        return started

    def _publish_provider_status(self, now: float) -> None:
        """统一发布 provider 状态 JSON（冻结契约）：best-effort，失败不影响租约。

        生命周期事件由快照差分生成（onboard/register/drain/offboard/health），
        并经契约日志行落 stderr；starts 日预算以 balance 形式呈现
        （amount=今日剩余次数，currency=starts）。
        """
        try:
            backends = []
            for rec in self.store.all():
                account_slug = str(rec.get("account") or "")
                balance = None
                try:
                    balance = {
                        "amount": float(self.budget.remaining(account_slug, now)),
                        "currency": "starts",
                        "runway_h": None,
                    }
                except Exception:  # noqa: BLE001 — 预算读失败不阻断状态发布
                    balance = None
                try:
                    active = self._session_count(rec)
                except Exception:  # noqa: BLE001
                    active = None
                backends.append({
                    "name": rec.get("backend") or rec.get("id"),
                    "state": rec.get("status"),
                    "health_ok": not rec.get("degraded") and _as_int(rec.get("probe_failures")) == 0,
                    "sessions": {"active": active or 0, "max": 0},
                    "lease": {
                        "role": rec.get("role") or "",
                        "expires_at": int(_as_float(rec.get("expires_at"))),
                    },
                    "balance": balance,
                    "instance_id": rec.get("id") or "",
                })

            def _on_events(events: list[dict[str, Any]]) -> None:
                for event in events:
                    _log(json.dumps(pstatus.make_log_record(
                        level="INFO", provider="kaggle", backend=event["backend"],
                        kind="leased", event=event["event"], msg=event.get("detail") or event["event"],
                        ts=event.get("ts") or int(now),
                    ), ensure_ascii=False))

            pstatus.publish_status(
                "kaggle", kind="leased", backends=backends,
                preferred=str(self.cfg.account_state_dir()), now=now, on_events=_on_events,
            )
        except Exception as exc:  # noqa: BLE001 — 状态发布失败只记账，不影响租约
            self._last_error = _redact(f"provider_status_publish_failed:{type(exc).__name__}")

    # —— 主循环 ——

    def reconcile(self, now: float | None = None) -> dict[str, Any]:
        now = self._now() if now is None else float(now)
        for rec in self.store.all():
            if rec.get("status") in LIVE_STATUSES:
                self._tick_lease(rec, now)
        started = self._start_successors(now)
        started += self._ensure_pool(now)
        try:
            self.store.publish(self.cfg.state_file, now)
        except (OSError, ValueError) as exc:  # noqa: BLE001 — 发布失败不影响租约
            self._last_error = _redact(f"publish_failed:{type(exc).__name__}")
        self._publish_provider_status(now)
        return self.snapshot(now=now, started=started)

    def snapshot(self, now: float | None = None, started: int = 0) -> dict[str, Any]:
        now = self._now() if now is None else float(now)
        rows = []
        for rec in self.store.all():
            rows.append(
                {
                    "backend": rec.get("backend"),
                    "account": rec.get("account"),
                    "id": rec.get("id"),
                    "status": rec.get("status"),
                    "role": rec.get("role"),
                    "draining": bool(rec.get("draining")),
                    "expires_in_s": max(0, int(_as_float(rec.get("expires_at")) - now)),
                    "last_status": rec.get("last_status"),
                    "queue_latency_s": int(rec.get("queue_latency_s") or 0),
                    "successor_needed": bool(rec.get("successor_needed")),
                }
            )
        rows.sort(key=lambda r: (str(r["account"]), str(r["backend"])))
        return {
            "now": int(now),
            "leases": rows,
            "started": started,
            "budget": self.budget.snapshot(now),
            "last_error": self._last_error,
            "secret_channel": self.channel.mode,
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
    cfg = KaggleLeaseConfig(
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
    cfg = KaggleLeaseConfig(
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
