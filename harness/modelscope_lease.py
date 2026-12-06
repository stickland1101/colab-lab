#!/usr/bin/env python3
"""魔搭（ModelScope）创空间租约控制器（P1-S4B）。

把「魔搭 docker 创空间」建模成与 ``executor_lease`` / ``kaggle_lease`` 同形态的
租约实体：

    create（首次建空间）→ git push → nonce 写 secrets → POST /deploy
      → GET /studios/{o}/{r} 轮询 status（8 值枚举）
      → 12h 会话上限、11h 主动排空（停新会话 → stop）
      → Sleeping（FC 域名已删 = 实例销毁）→ POST /deploy 重建
      → 死亡（Stopped/DeployFailed/BuildFailed/REGISTER 超时/探活失败）→ stop → deploy → 接班
      → 发布与 colab-lease.json 同 schema 的 modelscope-lease.json

双站（``cn`` = modelscope.cn / ``ai`` = modelscope.ai）差异**全部走配置**
（``harness/modelscope-accounts.json`` 的 ``sites`` 段）：base URL、studio git 端点、
应用域名（``ms.show`` / ``ms.fun``）、免费档硬件、token staging **路径**。
本模块只引用路径，从不打印 / 落盘 / 记录 token 值。

秘密纪律：

* 魔搭 API token 只在进程内从 staging 路径读，**不打印、不落盘、不进 argv / 日志**。
* nonce 只经 studio **secrets 通道**（默认）注入空间；明文不写空间文件、不进 git、
  不进日志、不进状态/租约文件。
* relay token 完全不经过本控制器：空间 ``app.py`` 凭 nonce 向控制面 claim 端点领取，
  只进 ``bridge serve`` 子进程环境。

用法::

    python3 harness/modelscope_lease.py status
    python3 harness/modelscope_lease.py tick
    python3 harness/modelscope_lease.py run --interval 60
    python3 harness/modelscope_lease.py stop --id stickland/bridge-ms-stickland#g1
    python3 -m harness modelscope-lease status
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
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

#: 租约状态（与 bridge ColabLease 口径一致：starting/active 才算活；lost 是终态）。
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
#: deploy 后多久还没 Running 判 REGISTER 超时。
DEFAULT_REGISTER_TIMEOUT_S = 1800
#: 连续探活失败多少次判死。
DEFAULT_MAX_PROBE_FAILURES = 5
#: Sleeping 后最多唤醒（重建）几次，超过视为僵尸槽位。
DEFAULT_MAX_WAKE_ATTEMPTS = 3
DEFAULT_SUCCESSOR_TARGET_S = 600
DEFAULT_POLL_S = 60.0
DEFAULT_MAX_DEPLOYS_PER_DAY = 20
#: docker 创空间必须监听 7860（P0 实测 16/16）。
DEFAULT_APP_PORT = 7860

DEFAULT_SITES_FILE = HARNESS_DIR / "modelscope-accounts.json"
DEFAULT_CLAIM_URL = "http://127.0.0.1:8790/v1/executor/claim"
DEFAULT_CLAIM_BACKEND = "modelscope"
DEFAULT_CLAIM_TTL_S = 600
DEFAULT_NONCE_SECRET = "BRIDGE_CLAIM_NONCE"
DEFAULT_LEASE_FILE = "~/.config/bridge/modelscope-lease.json"
STATE_FILENAME = "modelscope-lease-state.json"
BUDGET_FILENAME = "modelscope-lease-budget.json"
STORE_VERSION = 1
MAX_ERROR_CHARS = 300

#: 平台 status 枚举（P0 全站采样到的 8 个值）。
PLATFORM_RUNNING = "running"
PLATFORM_STARTING = ("building", "deploying", "initialized")
PLATFORM_SLEEPING = "sleeping"
PLATFORM_STOPPED = "stopped"
PLATFORM_FAILED = ("deployfailed", "buildfailed", "failed")
PLATFORM_STATUSES = (
    "running",
    "stopped",
    "initialized",
    "sleeping",
    "building",
    "deploying",
    "deployfailed",
    "buildfailed",
)

_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
_SITE_RE = re.compile(r"^[a-z][a-z0-9]{0,15}$")
#: 浏览器 UA：ms.show / ms.fun 前置 WAF 对默认 curl UA 直接 403。
BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)


def _log(msg: str) -> None:
    print(f"[modelscope-lease {time.strftime('%H:%M:%S')}] {msg}", file=sys.stderr, flush=True)


def _redact(text: Any, *secrets: str) -> str:
    """把已知秘密从文本里抹掉；日志/异常落盘前的最后一道闸。"""
    out = str(text)
    for secret in secrets:
        if secret:
            out = out.replace(secret, "<redacted>")
    return out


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


def normalize_status(raw: Any) -> str:
    """把平台 ``status`` / ``runtime.status`` 归一到 8 值枚举（小写）。

    认不出就返回 ``"unknown"``；控制器的判死逻辑据此只累计探活失败，
    不会把一次解析异常当成实例死亡。
    """
    low = str(raw or "").strip().lower()
    if low in PLATFORM_STATUSES:
        return low
    if low.startswith("runtime_"):
        low = low[len("runtime_"):]
        if low in PLATFORM_STATUSES:
            return low
    return "unknown"


# —— 站点 / 账号配置 ——


@dataclass(frozen=True)
class SiteConfig:
    """一个站点的全部差异；``token_file`` 只是**路径**，值永远不读进配置对象。"""

    name: str
    api_base: str
    studio_git_base: str
    app_domain: str
    hardware: str
    token_file: str = ""
    app_port: int = DEFAULT_APP_PORT
    note: str = ""

    def api(self, *parts: str) -> str:
        """拼 API URL：``site.api("studios", owner, repo, "deploy")``。"""
        base = self.api_base.rstrip("/")
        tail = "/".join(str(p).strip("/") for p in parts if str(p).strip("/"))
        return f"{base}/{tail}" if tail else base

    def git_url(self, owner: str, repo: str) -> str:
        return f"{self.studio_git_base.rstrip('/')}/{owner}/{repo}.git"

    def app_url(self, owner: str, repo: str) -> str:
        slug = re.sub(r"[^a-z0-9-]+", "-", f"{owner}-{repo}".lower())
        return f"https://{slug}.{self.app_domain}"


@dataclass
class MsAccount:
    slug: str
    site: str
    owner: str = ""
    token_file: str = ""
    enabled: bool = True
    max_deploys_per_day: int = DEFAULT_MAX_DEPLOYS_PER_DAY
    max_concurrent: int = 1
    note: str = ""

    @property
    def account_owner(self) -> str:
        return self.owner or self.slug


@dataclass
class MsLeaseConfig:
    name: str = "modelscope"
    session_max_s: int = SESSION_MAX_S
    drain_at_s: int = DRAIN_AT_S
    drain_grace_s: int = DEFAULT_DRAIN_GRACE_S
    register_timeout_s: int = DEFAULT_REGISTER_TIMEOUT_S
    max_probe_failures: int = DEFAULT_MAX_PROBE_FAILURES
    max_wake_attempts: int = DEFAULT_MAX_WAKE_ATTEMPTS
    successor_target_s: int = DEFAULT_SUCCESSOR_TARGET_S
    poll_s: float = DEFAULT_POLL_S
    max_deploys_per_day: int = DEFAULT_MAX_DEPLOYS_PER_DAY
    claim_url: str = DEFAULT_CLAIM_URL
    claim_backend: str = DEFAULT_CLAIM_BACKEND
    claim_ttl_s: int = DEFAULT_CLAIM_TTL_S
    nonce_channel: str = "secrets"
    nonce_secret_name: str = DEFAULT_NONCE_SECRET
    visibility: str = "private"
    license: str = "Apache License 2.0"
    state_file: str = DEFAULT_LEASE_FILE
    state_dir: str = ""
    sites_file: str = str(DEFAULT_SITES_FILE)
    app_port: int = DEFAULT_APP_PORT
    bridge_bin: str = "/usr/local/bin/bridge"
    relay_fallback: str = "wss://colab-relay.stickland.top/v1/tunnel/register"

    def account_state_dir(self) -> Path:
        return Path(self.state_dir).expanduser() if self.state_dir else config.state_dir()

    def state_path(self) -> Path:
        return self.account_state_dir() / STATE_FILENAME

    def budget_path(self) -> Path:
        return self.account_state_dir() / BUDGET_FILENAME


def _site_from_doc(name: str, row: Any) -> SiteConfig | None:
    if not isinstance(row, dict):
        return None
    stem = str(name or "").strip().lower()
    if not _SITE_RE.match(stem):
        return None
    api_base = str(row.get("api_base") or "").strip()
    git_base = str(row.get("studio_git_base") or "").strip()
    if not api_base or not git_base:
        return None
    return SiteConfig(
        name=stem,
        api_base=api_base,
        studio_git_base=git_base,
        app_domain=str(row.get("app_domain") or "").strip(),
        hardware=str(row.get("hardware") or "").strip(),
        token_file=str(row.get("token_file") or "").strip(),
        app_port=max(1, _as_int(row.get("app_port"), DEFAULT_APP_PORT)),
        note=str(row.get("note") or ""),
    )


def _account_from_doc(row: Any, default_deploys: int) -> MsAccount | None:
    if not isinstance(row, dict):
        return None
    slug = str(row.get("slug") or "").strip().lower()
    if not _SLUG_RE.match(slug):
        return None
    site = str(row.get("site") or "").strip().lower()
    if not _SITE_RE.match(site):
        return None
    deploys = _as_int(row.get("max_deploys_per_day"), default_deploys)
    if deploys <= 0:
        deploys = default_deploys
    return MsAccount(
        slug=slug,
        site=site,
        owner=str(row.get("owner") or slug),
        token_file=str(row.get("token_file") or "").strip(),
        enabled=bool(row.get("enabled", True)),
        max_deploys_per_day=deploys,
        max_concurrent=max(1, _as_int(row.get("max_concurrent"), 1)),
        note=str(row.get("note") or ""),
    )


@dataclass
class SiteTable:
    sites: dict[str, SiteConfig] = field(default_factory=dict)
    accounts: list[MsAccount] = field(default_factory=list)

    def site(self, name: str) -> SiteConfig | None:
        return self.sites.get(str(name or "").strip().lower())

    def account(self, slug: str) -> MsAccount | None:
        return account_by_slug(self.accounts, slug)

    def token_file(self, account: MsAccount) -> str:
        """账号侧 token 路径优先，回落到站点路径；只回路径，**不读值**。"""
        if account.token_file:
            return account.token_file
        site = self.site(account.site)
        return site.token_file if site else ""


def load_sites(path: str | Path = DEFAULT_SITES_FILE) -> SiteTable:
    """读站点 + 账号配置；**从不打开任何 token 文件**，只保留路径字符串。"""
    try:
        doc = json.loads(Path(path).expanduser().read_text())
    except (OSError, ValueError):
        return SiteTable()
    if not isinstance(doc, dict):
        return SiteTable()
    default_deploys = _as_int(doc.get("max_deploys_per_day"), DEFAULT_MAX_DEPLOYS_PER_DAY)
    sites: dict[str, SiteConfig] = {}
    rows = doc.get("sites")
    if isinstance(rows, dict):
        for name, row in rows.items():
            site = _site_from_doc(name, row)
            if site is not None:
                sites[site.name] = site
    accounts: list[MsAccount] = []
    seen: set[str] = set()
    arows = doc.get("accounts")
    if isinstance(arows, list):
        for row in arows:
            acct = _account_from_doc(row, default_deploys)
            if acct is None or acct.slug in seen or acct.site not in sites:
                continue
            seen.add(acct.slug)
            accounts.append(acct)
    return SiteTable(sites=sites, accounts=accounts)


def account_by_slug(accounts: Iterable[MsAccount], slug: str) -> MsAccount | None:
    for acct in accounts:
        if acct.slug == slug:
            return acct
    return None


def backend_name(account: MsAccount, slot: int = 0) -> str:
    """租约 backend 名：``modelscope-<site>-<slug>``，多槽加序号。"""
    stem = f"modelscope-{account.site}-{account.slug}"
    return stem if slot <= 0 else f"{stem}-{slot + 1}"


def space_name(slug: str, slot: int = 0) -> str:
    """空间仓库名（槽位长期复用；OpenAPI 无删空间路由）。"""
    stem = f"bridge-ms-{slug}"
    return stem if slot <= 0 else f"{stem}-{slot + 1}"


def lease_id(account: MsAccount, slot: int, generation: int) -> str:
    return f"{account.account_owner}/{space_name(account.slug, slot)}#g{max(1, generation)}"


def runtime_id(account: MsAccount, slot: int, generation: int) -> str:
    """执行端自报的运行时 id（``BRIDGE_RUNTIME_ID``）。

    与租约 id 同代同槽，但只含安全字符（不带 ``/`` / ``#``），便于放进 env 与
    health JSON；同代 wake 不变（wake 用的是既有记录，不新起一代）。
    """
    return f"{backend_name(account, slot)}-g{max(1, generation)}"


# —— deploy 预算（跨重启持久） ——


class DeployBudget:
    """按账号、按 UTC 日计 deploy 次数；文件 0600、原子写。"""

    def __init__(self, path: str | Path, default_limit: int = DEFAULT_MAX_DEPLOYS_PER_DAY):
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
        _atomic_write_json(self.path, doc)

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


# —— 原子写 / 租约存储 + 发布 ——


def _atomic_write_json(path: Path, doc: Any) -> None:
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(parent, 0o700)
    except OSError:
        pass
    fd, tmp_name = tempfile.mkstemp(dir=str(parent), prefix=f".{path.name}.tmp", text=False)
    tmp = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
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

    def get(self, lease_ref: str) -> dict[str, Any] | None:
        rec = self._load()["leases"].get(str(lease_ref))
        return dict(rec) if isinstance(rec, dict) else None

    def upsert(self, rec: dict[str, Any]) -> None:
        doc = self._load()
        doc["leases"][str(rec["id"])] = dict(rec)
        doc["updated"] = _as_int(rec.get("updated") or rec.get("created"))
        self._save(doc)

    def delete(self, lease_ref: str) -> None:
        doc = self._load()
        if doc["leases"].pop(str(lease_ref), None) is not None:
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
        rows.sort(key=lambda r: (str(r["backend"]), str(r["id"])))
        _atomic_write_json(
            Path(path).expanduser(),
            {"version": 1, "updated": int(now), "leases": rows},
        )


def public_row(rec: dict[str, Any]) -> dict[str, Any]:
    """把内部记录投影成 bridge ``ColabLease`` 字段（与 colab 发布逐字段对齐）。"""
    return {
        "backend": rec.get("backend") or "",
        "account": rec.get("account") or "",
        "kind": "modelscope",
        "site": rec.get("site") or "",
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
        "updated": int(rec.get("updated") or 0),
        "probe_failures": int(rec.get("probe_failures") or 0),
        "last_probe_at": int(rec.get("last_probe_at") or 0),
        "last_error": str(rec.get("last_error") or "")[:MAX_ERROR_CHARS],
        "lost_reason": rec.get("lost_reason") or "",
        "generation": int(rec.get("generation") or 1),
        "space": f"{rec.get('owner') or ''}/{rec.get('repo') or ''}".strip("/"),
    }


# —— nonce 通道 / 签发 ——


class StudioNonceChannel:
    """nonce → 空间的注入通道。

    ``secrets``（默认）：值只进 ``POST /studios/{o}/{r}/secrets`` 请求体；平台
    ``GET .../secrets`` 只回 key，明文不进空间文件、不进 git、不进日志。
    ``variables``：平台不支持 secrets 时的兼容路径（变量值是明文可读的），
    仍然是**平台侧配置通道**，不落空间文件。
    两条路都不会把明文写进 ``Dockerfile`` / ``app.py`` / 租约文件。
    """

    def __init__(self, mode: str = "secrets", secret_name: str = DEFAULT_NONCE_SECRET):
        self.mode = "variables" if str(mode).lower() == "variables" else "secrets"
        self.secret_name = secret_name or DEFAULT_NONCE_SECRET

    def secret_key(self) -> str:
        return self.secret_name if self.mode == "secrets" else ""

    def inject(
        self,
        api: Any,
        space: Any,
        nonce: str,
        claim_url: str,
        backend: str,
        lease_id: str = "",
        runtime_id: str = "",
    ) -> None:
        """注入 nonce + 两个非秘密 claim 配置项 + 本代运行时租约标识。

        ``BRIDGE_LEASE_ID`` / ``BRIDGE_RUNTIME_ID`` 每代重新注入（wake 同一代沿用
        既有记录 id）：执行端 /v1/health 用它们自报租约与运行时，控制面据此做
        临期排空 / 换代后作废旧 affinity。二者都不是秘密，但仍走同一通道
        （secrets 或 variables），不落空间文件。
        """
        if not nonce:
            raise ValueError("nonce 不能为空")
        pairs = [
            (self.secret_name, nonce),
            ("BRIDGE_CLAIM_URL", claim_url),
            ("BRIDGE_CLAIM_BACKEND", backend),
        ]
        if lease_id:
            pairs.append(("BRIDGE_LEASE_ID", str(lease_id)))
        if runtime_id:
            pairs.append(("BRIDGE_RUNTIME_ID", str(runtime_id)))
        if self.mode == "secrets":
            for key, value in pairs:
                api.put_secret(space, key, value)
        else:
            for key, value in pairs:
                api.put_variable(space, key, value)


class LocalClaimIssuer:
    """用 ``harness.claim`` 的 issue 语义签发 nonce（与控制面 8790 共享状态目录）。"""

    def __init__(self, store: claim.NonceStore | None = None):
        self.store = store or claim.NonceStore()

    def issue(self, backend: str = DEFAULT_CLAIM_BACKEND, ttl: int = DEFAULT_CLAIM_TTL_S) -> str:
        return self.store.issue(backend, ttl)


# —— 空间文件构建（**不含任何秘密**） ——

#: 魔搭新一代执行端 bootstrap 资产：pi ACP 适配器是 **CJS bundle**（607679 字节）。
#: 与 ``harness/artifacts-colab.json`` 的 ``pi-acp-pkg`` 条目同源同 sha256。
PI_ACP_PKG_URL = (
    "https://raw.githubusercontent.com/stickland1101/bridge-artifacts/main/pi-acp-pkg.cjs"
)
PI_ACP_PKG_SHA256 = (
    "306bec7f0942f065026ec678d5ab4a8fe6cb0c6bdc294afe57f8145ff7feea8d"
)
PI_ACP_PKG_CJS = "/work/pi-acp-pkg.cjs"
PI_ACP_PKG_MJS = "/work/pi-acp-pkg.mjs"

DOCKERFILE_TEMPLATE = """FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 \\
    BRIDGE_APP_PORT=@@APP_PORT@@
WORKDIR /app
COPY app.py /app/app.py
EXPOSE @@APP_PORT@@
CMD ["python3", "-u", "/app/app.py"]
"""

APP_PY_TEMPLATE = '''#!/usr/bin/env python3
"""魔搭 docker 创空间执行端启动器（控制器生成，**不含任何秘密**）。

顺序：凭 secrets 注入的 nonce 向控制面 claim 端点领取 relay 配置 → 下载并校验
bridge → 只把 BRIDGE_TOKEN 放进 ``bridge serve`` 子进程环境 → 本地 7860 提供
健康面（平台要求 docker 空间监听 7860）。

nonce 用完即从环境变量里删除；relay token 不写文件、不进 argv、不进日志。
"""

import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BACKEND = "@@BACKEND@@"
APP_PORT = @@APP_PORT@@
SESSION_MAX_S = @@SESSION_MAX_S@@
BRIDGE_BIN = os.environ.get("BRIDGE_BIN") or "@@BRIDGE_BIN@@"
RELAY_FALLBACK = "@@RELAY_FALLBACK@@"
MAX_RESTARTS = 5

# 新一代镜像 /work 是空的（只有 .cache）：这些资产**每次启动自愈**。
PI_ACP_CJS = os.environ.get("PI_ACP_CJS") or "@@PI_ACP_CJS@@"
PI_ACP_MJS = os.environ.get("PI_ACP_MJS") or "@@PI_ACP_MJS@@"
PI_ACP_URL = os.environ.get("PI_ACP_URL") or "@@PI_ACP_URL@@"
PI_ACP_SHA256 = (os.environ.get("PI_ACP_SHA256") or "@@PI_ACP_SHA256@@").lower()
# pi-acp-pkg 是 CJS bundle，直接作 .mjs 跑会 ReferenceError: require is not defined。
# 首行 shebang + 0755：pi 适配器按**可执行文件**直接 execve 这个路径，没有
# shebang（或没有执行位）会 exit 126 / ENOEXEC，会话起不来。
PI_ACP_MJS_SOURCE = """#!/usr/bin/env node
// 由 modelscope bootstrap 生成：pi-acp-pkg 是 CJS bundle，
// 直接作 .mjs 运行会报 "require is not defined"，故用 createRequire 加载。
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const pkg = require('@@CJS@@');

export default pkg;
"""

STATE = {
    "phase": "boot",
    "since": int(time.time()),
    "claim": "",
    "bridge_pid": 0,
    "restarts": 0,
    "exit_code": None,
    "boot_at": int(time.time()),
    "curl": "",
    "pi_acp": "",
}
_LOCK = threading.Lock()
_CFG = {}


def _mark(**kw):
    with _LOCK:
        STATE.update(kw)


def claim_config(url, nonce, backend, timeout=20):
    """与 harness/claim.py 相同的领取语义；失败消息只含状态码/异常类型。"""
    body = json.dumps({"nonce": nonce, "backend": backend}).encode()
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "bridge-executor/2.0"},
    )
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        raise RuntimeError("claim HTTP %s" % exc.code)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError("claim 连接失败: %s" % type(exc).__name__)
    try:
        doc = json.loads(resp.read(65536))
    finally:
        resp.close()
    if not isinstance(doc, dict) or not doc.get("relay_token"):
        raise RuntimeError("claim 响应缺少 relay_token")
    return doc


def _sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _dest_mode(dest, mode=None):
    """落盘权限：下载/安装的是可执行包装器（.mjs/.sh）就必须 0755。

    pi 适配器按可执行文件直接 execve ``/work/pi-acp-pkg.mjs``；0644 会
    ``Permission denied``（exit 126）。.cjs 是 require() 的库文件，保持 0644。
    """
    if mode is not None:
        return int(mode)
    return 0o755 if str(dest).endswith((".mjs", ".sh")) else 0o644


def _download(url, dest, want_sha, mode=None, timeout=60):
    """流式下载到 dest 并校验 sha256；不符即删临时文件报错（不留半成品）。"""
    if not url or not want_sha:
        raise RuntimeError("缺 url/sha256")
    mode = _dest_mode(dest, mode)
    tmp = dest + ".tmp"
    with urllib.request.urlopen(url, timeout=timeout) as resp, open(tmp, "wb") as fh:
        for chunk in iter(lambda: resp.read(1 << 20), b""):
            fh.write(chunk)
    if _sha256(tmp) != str(want_sha).lower():
        os.unlink(tmp)
        raise RuntimeError("sha256 不符：%s" % os.path.basename(dest))
    os.chmod(tmp, mode)
    os.replace(tmp, dest)
    return dest


def ensure_curl():
    """确保 curl 可用 —— bridge 的 ``artifacts ensure`` 把它当必需工具（缺失 exit=4）。

    选定策略：**apt-get 安装为主**（镜像为 Debian 系 python:3.12-slim，容器内是
    root，且 curl 是发行版包）。仅当显式提供 BRIDGE_CURL_URL +
    BRIDGE_CURL_SHA256 时，才用 python 直接下载静态 curl 二进制兜底（新一代镜像
    可能没有 apt 或源不可达）。两条都失败返回空串：只记账、不阻塞 bridge 启动。
    """
    found = shutil.which("curl")
    if found:
        return found
    try:
        subprocess.run(
            ["apt-get", "update", "-qq"],
            check=False,
            timeout=180,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            ["apt-get", "install", "-y", "--no-install-recommends", "curl"],
            check=False,
            timeout=180,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except Exception:  # noqa: BLE001 — 无 apt / 超时 → 走兜底
        pass
    found = shutil.which("curl")
    if found:
        return found
    url = os.environ.get("BRIDGE_CURL_URL") or ""
    want = (os.environ.get("BRIDGE_CURL_SHA256") or "").lower()
    dest = os.environ.get("BRIDGE_CURL_BIN") or "/usr/local/bin/curl"
    if url and want:
        try:
            _download(url, dest, want, mode=0o755)
        except Exception:  # noqa: BLE001
            return ""
        found = shutil.which("curl") or dest
    return found or ""


def install_pi_acp_pkg():
    """安装 pi ACP 适配器：CJS bundle → ``.cjs``（校验 sha256）+ ESM 包装器。

    新一代 generation 的 /work 为空，pi 会话 Initialize 60s 超时成 NULL 空壳；
    bundle 本身是 CJS，直接当 ``.mjs`` 跑报 ``require is not defined``。所以装两份：
    ``/work/pi-acp-pkg.cjs``（原样，sha256 把关）+ ``/work/pi-acp-pkg.mjs``
    （createRequire 包装器，指向 .cjs）。缺文件或 sha 不符就重下，包装器每次对齐。
    """
    ok = os.path.isfile(PI_ACP_CJS) and _sha256(PI_ACP_CJS) == PI_ACP_SHA256
    if not ok:
        _download(PI_ACP_URL, PI_ACP_CJS, PI_ACP_SHA256, mode=0o644)
    source = PI_ACP_MJS_SOURCE.replace("@@CJS@@", PI_ACP_CJS)
    try:
        with open(PI_ACP_MJS, "r", encoding="utf-8") as fh:
            current = fh.read()
    except OSError:
        current = None
    if current != source:
        with open(PI_ACP_MJS, "w", encoding="utf-8") as fh:
            fh.write(source)
    # 内容一致也要校正权限（历史上写成 0644 的残留文件会直接执行失败）。
    if stat.S_IMODE(os.stat(PI_ACP_MJS).st_mode) != 0o755:
        os.chmod(PI_ACP_MJS, 0o755)
    return PI_ACP_MJS


def bootstrap_tooling():
    """启动自检：curl（artifacts ensure 必需）+ pi-acp-pkg 双文件安装。

    失败只记账到 /status，不打断 bridge 启动（保命优先）。
    """
    curl = ensure_curl()
    _mark(curl=curl or "missing")
    if not curl:
        sys.stderr.write("[ms-app] bootstrap: curl 不可用（artifacts ensure 会 exit=4）\\n")
    try:
        install_pi_acp_pkg()
    except Exception as exc:  # noqa: BLE001 — 资产失败不阻塞 bridge
        _mark(pi_acp="failed:%s" % type(exc).__name__)
        sys.stderr.write("[ms-app] bootstrap: pi-acp-pkg 安装失败 %s\\n" % type(exc).__name__)
    else:
        _mark(pi_acp="ok")
    return curl


def ensure_bridge(cfg):
    if os.path.isfile(BRIDGE_BIN) and os.access(BRIDGE_BIN, os.X_OK):
        return BRIDGE_BIN
    url = cfg.get("bridge_url") or ""
    want = str(cfg.get("bridge_sha256") or "").lower()
    if not url or not want:
        raise RuntimeError("缺 bridge_url/bridge_sha256")
    tmp = BRIDGE_BIN + ".tmp"
    with urllib.request.urlopen(url, timeout=60) as resp, open(tmp, "wb") as fh:
        fh.write(resp.read())
    if _sha256(tmp) != want:
        os.unlink(tmp)
        raise RuntimeError("bridge sha256 不符")
    os.chmod(tmp, 0o755)
    os.replace(tmp, BRIDGE_BIN)
    return BRIDGE_BIN


def spawn(cfg):
    binary = ensure_bridge(cfg)
    env = os.environ.copy()
    env.pop("BRIDGE_CLAIM_NONCE", None)
    env["BRIDGE_TOKEN"] = cfg["relay_token"]
    # 运行时租约元数据：由控制面每代经 secrets 注入（BRIDGE_LEASE_ID /
    # BRIDGE_RUNTIME_ID），执行端 /v1/health 自报，用于临期排空与换代作废
    # affinity。显式归一化，空值也写空串，避免继承到别的代。
    env["BRIDGE_RUNTIME_KIND"] = "modelscope"
    env["BRIDGE_LEASE_ID"] = os.environ.get("BRIDGE_LEASE_ID") or ""
    env["BRIDGE_RUNTIME_ID"] = os.environ.get("BRIDGE_RUNTIME_ID") or ""
    env["BRIDGE_LEASE_EXPIRES_AT"] = str(int(cfg.get("lease_expires_at") or 0))
    env["BRIDGE_LEASE_TTL_S"] = str(SESSION_MAX_S)
    tunnel = cfg.get("tunnel") or RELAY_FALLBACK
    args = [binary, "serve", "-connect", tunnel, "-name", BACKEND]
    proc = subprocess.Popen(args, env=env)
    _mark(phase="serving", bridge_pid=proc.pid)
    return proc


def watchdog(cfg, proc):
    restarts = 0
    while True:
        code = proc.wait()
        _mark(exit_code=code)
        if restarts >= MAX_RESTARTS:
            _mark(phase="bridge_dead")
            return
        restarts += 1
        _mark(phase="restarting", restarts=restarts)
        time.sleep(min(60, 5 * restarts))
        try:
            proc = spawn(cfg)
        except Exception as exc:  # noqa: BLE001
            _mark(phase="bridge_dead", claim="respawn_failed:%s" % type(exc).__name__)
            return


def boot():
    bootstrap_tooling()
    url = os.environ.get("BRIDGE_CLAIM_URL") or ""
    nonce = os.environ.pop("BRIDGE_CLAIM_NONCE", "")
    backend = os.environ.get("BRIDGE_CLAIM_BACKEND") or BACKEND
    if not url or not nonce:
        _mark(phase="bridge_off", claim="missing_claim_env")
        return
    try:
        cfg = claim_config(url, nonce, backend)
    except Exception as exc:  # noqa: BLE001 — 消息不含 nonce/token
        _mark(phase="bridge_off", claim=str(exc)[:120])
        return
    nonce = ""
    cfg.setdefault("backend", backend)
    _CFG.update(cfg)
    _mark(phase="claimed", claim="ok")
    try:
        proc = spawn(cfg)
    except Exception as exc:  # noqa: BLE001
        _mark(phase="bridge_off", claim="spawn_failed:%s" % type(exc).__name__)
        return
    threading.Thread(target=watchdog, args=(cfg, proc), name="watchdog", daemon=True).start()


def status_doc():
    with _LOCK:
        snap = dict(STATE)
    snap.update(
        backend=BACKEND,
        port=APP_PORT,
        session_max_s=SESSION_MAX_S,
        now=int(time.time()),
        relay_expires_at=int(_CFG.get("lease_expires_at") or 0),
    )
    return snap


class Handler(BaseHTTPRequestHandler):
    server_version = "bridge-ms/1.0"

    def do_GET(self):  # noqa: N802 — BaseHTTPRequestHandler 约定
        path = self.path.split("?", 1)[0]
        if path in ("/", "/health", "/status", "/probe.json"):
            body = json.dumps(status_doc(), ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, fmt, *args):
        sys.stderr.write("[ms-app] " + (fmt % args) + "\\n")


def main():
    threading.Thread(target=boot, name="boot", daemon=True).start()
    httpd = ThreadingHTTPServer(("0.0.0.0", APP_PORT), Handler)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
'''


@dataclass(frozen=True)
class SpaceRef:
    owner: str
    repo: str

    @property
    def name(self) -> str:
        return f"{self.owner}/{self.repo}"


@dataclass
class SpaceSpec:
    space: SpaceRef
    site: SiteConfig
    workdir: Path

    @property
    def git_url(self) -> str:
        return self.site.git_url(self.space.owner, self.space.repo)

    def file_names(self) -> list[str]:
        return sorted(p.name for p in self.workdir.iterdir() if p.is_file())


class SpaceBuilder:
    """写空间 git 目录（``Dockerfile`` + ``app.py``）；**从不写秘密**。"""

    def __init__(self, root: str | Path | None = None):
        self.root = Path(root).expanduser() if root else None

    def build(
        self, account: MsAccount, site: SiteConfig, space: SpaceRef, cfg: MsLeaseConfig
    ) -> SpaceSpec:
        parent = self.root or Path(tempfile.mkdtemp(prefix="modelscope-lease-"))
        workdir = parent / space.repo
        workdir.mkdir(parents=True, exist_ok=True)
        (workdir / "Dockerfile").write_text(
            DOCKERFILE_TEMPLATE.replace("@@APP_PORT@@", str(cfg.app_port or site.app_port))
        )
        app = APP_PY_TEMPLATE
        for key, value in (
            ("@@BACKEND@@", backend_name(account, 0)),
            ("@@APP_PORT@@", str(cfg.app_port or site.app_port)),
            ("@@SESSION_MAX_S@@", str(int(cfg.session_max_s))),
            ("@@BRIDGE_BIN@@", cfg.bridge_bin),
            ("@@RELAY_FALLBACK@@", cfg.relay_fallback),
            ("@@PI_ACP_CJS@@", PI_ACP_PKG_CJS),
            ("@@PI_ACP_MJS@@", PI_ACP_PKG_MJS),
            ("@@PI_ACP_URL@@", PI_ACP_PKG_URL),
            ("@@PI_ACP_SHA256@@", PI_ACP_PKG_SHA256),
        ):
            app = app.replace(key, value)
        (workdir / "app.py").write_text(app)
        return SpaceSpec(space=space, site=site, workdir=workdir)


# —— 平台 API 适配层 ——


class StudioApiError(RuntimeError):
    """平台错误；``code`` 是平台口径（InvalidAuthentication / QuotaLimitExceed / …）。"""

    def __init__(self, code: str, message: str = ""):
        super().__init__(f"{code}: {_redact(message)}"[:MAX_ERROR_CHARS])
        self.code = code


def _is_duplicate_entity(exc: StudioApiError) -> bool:
    """平台「实体已存在」错误判定（409 / DuplicateEntity）。

    平台响应有/无 ``error`` 信封并存：``code`` 可能是 ``DuplicateEntity``，也可能
    只有 HTTP 码（``_request`` 回落成 ``http_409``）。两路都认。
    """
    code = str(getattr(exc, "code", "") or "").strip().lower()
    text = str(exc).lower()
    if code in ("http_409", "409", "conflict", "duplicateentity", "duplicate_entity"):
        return True
    if "duplicate" in code or "alreadyexists" in code:
        return True
    if "duplicate" in text and "entity" in text:
        return True
    return "already exists" in text


@dataclass
class StudioInfo:
    status: str = "unknown"
    host: str = ""
    app_port: int = 0
    raw: dict[str, Any] | None = None


def _unwrap(doc: Any) -> dict[str, Any]:
    """平台响应有/无 ``data`` 信封并存，统一取出主体。"""
    if not isinstance(doc, dict):
        return {}
    inner = doc.get("data")
    if isinstance(inner, dict) and ("status" in inner or "host" in inner):
        merged = dict(inner)
        for key in ("code", "message", "success", "request_id"):
            if key in doc:
                merged.setdefault(key, doc[key])
        return merged
    return doc


def parse_studio_info(doc: Any) -> StudioInfo:
    body = _unwrap(doc)
    runtime = body.get("runtime") if isinstance(body.get("runtime"), dict) else {}
    status = normalize_status(body.get("status") or runtime.get("status"))
    host = str(body.get("host") or runtime.get("host") or "")
    port = _as_int(body.get("app_port") or runtime.get("app_port"), 0)
    return StudioInfo(status=status, host=host, app_port=port, raw=body)


def load_token(path: str) -> str:
    """从 staging 路径把 token 读进内存；**不打印、不落盘、不进 argv**。"""
    raw = Path(path).expanduser().read_text().strip()
    if not raw:
        raise ValueError("魔搭 token 文件为空")
    return raw


class HttpStudioApi:
    """stdlib urllib 实现的魔搭 OpenAPI 客户端。

    ``transport`` 可注入（测试完全离线）：``(method, url, headers, body) ->
    (status_code, text)``。token 只在 ``Authorization`` 头里，异常与日志先脱敏。
    """

    def __init__(
        self,
        site: SiteConfig,
        token: str,
        *,
        transport: Callable[[str, str, dict[str, str], bytes | None], tuple[int, str]] | None = None,
        timeout_s: int = 120,
    ):
        self.site = site
        self._token = token
        self._transport = transport or self._urllib_transport
        self.timeout_s = timeout_s

    # —— 传输 ——

    def _urllib_transport(
        self, method: str, url: str, headers: dict[str, str], body: bytes | None
    ) -> tuple[int, str]:
        req = urllib.request.Request(url, data=body, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                return resp.status, resp.read(1 << 20).decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read(1 << 20).decode("utf-8", "replace")
        except Exception as exc:  # noqa: BLE001 — 只保留异常类型，不含任何头部
            raise StudioApiError("transport_error", type(exc).__name__) from None

    def _request(
        self, method: str, path: str, body: dict[str, Any] | None = None, query: str = ""
    ) -> dict[str, Any]:
        url = self.site.api(path)
        if query:
            url = f"{url}?{query}"
        headers = {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/json",
            "User-Agent": BROWSER_UA,
        }
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        code, text = self._transport(method, url, headers, data)
        try:
            doc = json.loads(text) if text else {}
        except ValueError:
            doc = {}
        if code >= 400:
            body_doc = _unwrap(doc)
            err = body_doc.get("error") if isinstance(body_doc.get("error"), dict) else {}
            err_code = str(body_doc.get("code") or err.get("code") or f"http_{code}")
            message = str(body_doc.get("message") or err.get("message") or "")
            raise StudioApiError(err_code, f"HTTP {code} {message}")
        return doc if isinstance(doc, dict) else {}

    # —— 平台操作 ——

    def create(self, space: SpaceRef, cfg: MsLeaseConfig) -> bool:
        """建空间（= 建仓）；``AlreadyExists`` 视为幂等成功并返回 False。"""
        body = {
            "owner": space.owner,
            "repo_name": space.repo,
            "display_name": space.repo,
            "description": "bridge leased runtime（由 colab-lab 控制器管理）",
            "sdk_type": "docker",
            "sdk_version": "",
            "hardware": self.site.hardware,
            "visibility": cfg.visibility,
            "private": cfg.visibility != "public",
            "license": cfg.license,
        }
        try:
            self._request("POST", "studios", body)
            return True
        except StudioApiError as exc:
            if "alreadyexists" in exc.code.lower() or "already exists" in str(exc).lower():
                return False
            raise

    def deploy(self, space: SpaceRef) -> None:
        self._request("POST", f"studios/{space.owner}/{space.repo}/deploy")

    def stop(self, space: SpaceRef) -> None:
        self._request("POST", f"studios/{space.owner}/{space.repo}/stop")

    def status(self, space: SpaceRef) -> StudioInfo:
        return parse_studio_info(self._request("GET", f"studios/{space.owner}/{space.repo}"))

    def put_secret(self, space: SpaceRef, key: str, value: str) -> None:
        """写 secret：先 POST 创建，已存在（409 DuplicateEntity）回落 PUT 更新。

        平台语义：空间重启 / 重建时旧 secret 仍在，POST 会回
        ``409 DuplicateEntity``，旧实现直接 start_failed（CN 实测两次）。
        ``PUT`` 同路径 ``{key,value}`` 是幂等更新（监督实测 3 个 key 全部成功）。
        非 409 错误（401 / QuotaLimit / 5xx …）照旧上抛，不做静默降级。
        """
        url = f"studios/{space.owner}/{space.repo}/secrets"
        body = {"key": key, "value": value}
        try:
            self._request("POST", url, body)
            return
        except StudioApiError as exc:
            if not _is_duplicate_entity(exc):
                raise
            _log(f"secret_exists_use_put key={key} space={space.name}")
        self._request("PUT", url, body)

    def put_variable(self, space: SpaceRef, key: str, value: str) -> None:
        self._request(
            "POST", f"studios/{space.owner}/{space.repo}/variables", {"key": key, "value": value}
        )

    def secrets(self, space: SpaceRef) -> list[str]:
        """只回 key（平台从不下发明文）。"""
        doc = self._request("GET", f"studios/{space.owner}/{space.repo}/secrets")
        rows = doc.get("secrets") if isinstance(doc.get("secrets"), list) else doc.get("data")
        if not isinstance(rows, list):
            return []
        out = []
        for row in rows:
            if isinstance(row, str):
                out.append(row)
            elif isinstance(row, dict) and row.get("key"):
                out.append(str(row["key"]))
        return out

    def log_tail(self, space: SpaceRef, kind: str = "run", lines: int = 200) -> str:
        size = max(1, min(int(lines), 500))
        doc = self._request(
            "GET", f"studios/{space.owner}/{space.repo}/logs/{kind}", query=f"page_size={size}"
        )
        logs = _unwrap(doc).get("logs")
        if isinstance(logs, str):
            return logs
        if isinstance(logs, list):
            return "\n".join(str(item) for item in logs)
        return ""


class GitPusher:
    """把空间目录推到魔搭 git 端点。

    token 只经 ``GIT_ASKPASS`` 临时脚本 + 子进程环境交付：不进 argv、不进
    ``.git/config``、不进远端 URL、不进日志。``runner`` 可注入（测试离线）。
    """

    def __init__(self, runner: Callable[..., Any] | None = None, timeout_s: int = 600):
        self._runner = runner or subprocess.run
        self.timeout_s = timeout_s

    def _run(self, argv: list[str], env: dict[str, str]) -> Any:
        proc = self._runner(
            argv, capture_output=True, text=True, env=env, timeout=self.timeout_s
        )
        if getattr(proc, "returncode", 1) != 0:
            tail = ((getattr(proc, "stderr", "") or "") + (getattr(proc, "stdout", "") or ""))[-300:]
            raise StudioApiError("git_push_failed", _redact(tail))
        return proc

    def push(self, spec: SpaceSpec, token: str) -> None:
        if not token:
            raise StudioApiError("token_missing", "魔搭 token 为空")
        workdir = spec.workdir
        env = os.environ.copy()
        env["GIT_TERMINAL_PROMPT"] = "0"
        env["GIT_AUTHOR_NAME"] = env.get("GIT_AUTHOR_NAME", "bridge")
        env["GIT_AUTHOR_EMAIL"] = env.get("GIT_AUTHOR_EMAIL", "bridge@local")
        env["GIT_COMMITTER_NAME"] = env["GIT_AUTHOR_NAME"]
        env["GIT_COMMITTER_EMAIL"] = env["GIT_AUTHOR_EMAIL"]
        self._run(["git", "-C", str(workdir), "init", "-q", "-b", "main"], env)
        self._run(["git", "-C", str(workdir), "add", "-A"], env)
        self._run(
            ["git", "-C", str(workdir), "commit", "-q", "-m", "bridge modelscope space", "--allow-empty"],
            env,
        )
        with tempfile.TemporaryDirectory(prefix="ms-askpass-") as tmp:
            askpass = Path(tmp) / "askpass.sh"
            # 只从环境读值：脚本内容本身不含 token。
            askpass.write_text(
                '#!/bin/sh\ncase "$1" in\n'
                '  *[Uu]sername*) echo "modelscope" ;;\n'
                '  *) printenv MS_GIT_TOKEN ;;\n'
                "esac\n"
            )
            os.chmod(askpass, 0o700)
            env["GIT_ASKPASS"] = str(askpass)
            env["MS_GIT_TOKEN"] = token
            env["GIT_CONFIG_COUNT"] = "0"
            try:
                self._run(
                    [
                        "git",
                        "-C",
                        str(workdir),
                        "-c",
                        "credential.helper=",
                        "-c",
                        "core.askPass=" + str(askpass),
                        "push",
                        "--force",
                        spec.git_url,
                        "HEAD:main",
                    ],
                    env,
                )
            finally:
                env.pop("MS_GIT_TOKEN", None)


# —— 控制器 ——


class ModelscopeLeaseController:
    """按 tick 推进魔搭租约生命周期；依赖全部可注入。"""

    def __init__(
        self,
        cfg: MsLeaseConfig,
        table: SiteTable,
        *,
        api_factory: Callable[[MsAccount, SiteConfig], Any],
        store: LeaseStore,
        budget: DeployBudget,
        claimer: Any,
        channel: StudioNonceChannel,
        builder: SpaceBuilder,
        pusher: Any = None,
        token_loader: Callable[[str], str] = load_token,
        session_count: Callable[[dict[str, Any]], int | None] | None = None,
        now: Callable[[], float] = time.time,
    ):
        self.cfg = cfg
        self.sites = table
        self._api_factory = api_factory
        self.store = store
        self.budget = budget
        self.claimer = claimer
        self.channel = channel
        self.builder = builder
        self.pusher = pusher or GitPusher()
        self.token_loader = token_loader
        self._session_count = session_count or (lambda rec: None)
        self._now = now
        self._last_error = ""

    def _sentinel_marker(self) -> dict[str, Any]:
        return sentinel.load_marker()

    def _sentinel_row(self, rec: dict[str, Any], marker: dict[str, Any]) -> dict[str, Any] | None:
        if not sentinel.is_sentinel(rec, marker):
            return None
        return sentinel.marker_lease(marker, str(rec.get("id") or "")) or {}

    def _record_sentinel_event(
        self, rec: dict[str, Any], marker: dict[str, Any], event: str, now: float
    ) -> None:
        """哨兵接线事件统一经 SNT-1 ``survival_log.record`` 发出（V3 调和）。

        接线初版走 ``sentinel.regime_event`` / ``sentinel.record_event`` 写
        ``COLAB_LAB_SENTINEL_EVENT_LOG`` 旁路 JSONL（且该 env 默认未设时事件被静默
        丢弃）。V3 调和后本接线点不再开任何旁路文件，全部按 SNT-1 已合入的 schema
        （ts/ts_iso/provider/account/lease_id/seq/event/data）落统一生存日志。

        事件名映射（见 ``sentinel.SENTINEL_EVENT_*``）：

        * ``regime`` → ``SENTINEL_EVENT_REGIME``（data.regime="record"）；
        * ``lost``   → ``SENTINEL_EVENT_LOST``（**不用** ``survival_log.EVENT_DEATH``：
          ``_retire(lost=True)`` 已写过 death 行，再写会让死亡计数重复）。
        """
        row = self._sentinel_row(rec, marker)
        if row is None:
            return
        data: dict[str, Any] = {
            "sentinel": True,
            "mode": str(row.get("mode") or ""),
            "pi_version": sentinel.detect_pi_version(),
        }
        if event == "regime":
            name = sentinel.SENTINEL_EVENT_REGIME
            data["regime"] = "record"
        else:
            name = sentinel.SENTINEL_EVENT_LOST
            data["cause"] = f"sentinel_{event}"
            data["lost"] = True
            data["successor_needed"] = False
        survival_log.record(
            "modelscope",
            rec.get("account") or "",
            str(rec.get("id") or ""),
            name,
            data,
            ts=now,
        )

    def _settle_lost_sentinel(self, rec: dict[str, Any], marker: dict[str, Any], now: float) -> None:
        if self._sentinel_row(rec, marker) is None:
            return
        if sentinel.provider_mode(sentinel.sentinel_provider(rec)) == "record":
            rec["successor_needed"] = False
            self.store.upsert(rec)
            self._record_sentinel_event(rec, marker, "lost", now)

    # —— 账号 / 站点 ——

    def _site(self, account: MsAccount | None) -> SiteConfig | None:
        return self.sites.site(account.site) if account is not None else None

    def _api(self, account: MsAccount) -> Any:
        site = self._site(account)
        if site is None:
            raise StudioApiError("unknown_site", account.site)
        return self._api_factory(account, site)

    def _token(self, account: MsAccount) -> str:
        path = self.sites.token_file(account)
        if not path:
            raise StudioApiError("token_missing", f"账号 {account.slug} 未配置 token 路径")
        return self.token_loader(path)

    def _space(self, rec: dict[str, Any]) -> SpaceRef:
        return SpaceRef(owner=str(rec.get("owner") or ""), repo=str(rec.get("repo") or ""))

    def _holding(self, account: MsAccount, slot: int) -> dict[str, Any] | None:
        for rec in self.store.all():
            if (
                rec.get("account") == account.slug
                and _as_int(rec.get("slot")) == slot
                and rec.get("status") in LIVE_STATUSES
            ):
                return rec
        return None

    def _inject_nonce(
        self, api: Any, space: SpaceRef, lease_id: str = "", runtime_id: str = ""
    ) -> str:
        """签发并注入 nonce + 本代租约/运行时标识；明文只在本函数内存在。

        返回空串（nonce 用完即丢弃）。``lease_id`` / ``runtime_id`` 由调用方在
        注入**之前**算好（起租的新记录 id / 唤醒的既有记录 id），保证平台侧
        注入值与本地记录逐字一致。
        """
        nonce = self.claimer.issue(self.cfg.claim_backend, self.cfg.claim_ttl_s)
        try:
            self.channel.inject(
                api,
                space,
                nonce,
                self.cfg.claim_url,
                self.cfg.claim_backend,
                lease_id=lease_id,
                runtime_id=runtime_id,
            )
        finally:
            nonce = ""
        return ""

    # —— 启动一代租约 ——

    def start_lease(
        self, account_slug: str, now: float | None = None, slot: int = 0
    ) -> dict[str, Any] | None:
        """对外入口：按账号 slug 直接起一代租约（admin / CLI 用）。"""
        account = self.sites.account(account_slug)
        if account is None or not account.enabled:
            _log(f"account_unavailable slug={account_slug}")
            return None
        now = self._now() if now is None else float(now)
        if self._holding(account, slot) is not None:
            _log(f"slot_busy account={account_slug} slot={slot}")
            return None
        return self._start_lease(account, now, slot=slot)

    def _start_lease(
        self,
        account: MsAccount,
        now: float,
        slot: int = 0,
        predecessor: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        site = self._site(account)
        if site is None:
            return None
        limit = account.max_deploys_per_day or self.cfg.max_deploys_per_day
        if not self.budget.consume(account.slug, now, limit):
            _log(f"budget_exhausted account={account.slug} day={utc_day(now)}")
            self._last_error = "budget_exhausted"
            return None
        owner = account.account_owner
        repo = space_name(account.slug, slot)
        space = SpaceRef(owner=owner, repo=repo)
        generation = (_as_int((predecessor or {}).get("generation"), 0) or 0) + 1
        # 记录 id / 运行时 id 必须在 inject 之前生成：平台侧注入值要与本地记录一致。
        rec_id = lease_id(account, slot, generation)
        run_id = runtime_id(account, slot, generation)
        try:
            api = self._api(account)
            created = api.create(space, self.cfg)
            if created or predecessor is None:
                spec = self.builder.build(account, site, space, self.cfg)
                try:
                    self.pusher.push(spec, self._token(account))
                finally:
                    if self.builder.root is None:
                        shutil.rmtree(spec.workdir, ignore_errors=True)
            self._inject_nonce(api, space, lease_id=rec_id, runtime_id=run_id)
            api.deploy(space)
        except Exception as exc:  # noqa: BLE001 — 单代失败不拖垮整个 tick
            self._last_error = _redact(f"start_failed:{type(exc).__name__}")
            _log(f"start_failed account={account.slug} err={type(exc).__name__}")
            return None
        rec = {
            "id": rec_id,
            "runtime_id": run_id,
            "backend": backend_name(account, slot),
            "account": account.slug,
            "site": site.name,
            "owner": owner,
            "repo": repo,
            "slot": slot,
            "generation": generation,
            "status": LEASE_STARTING,
            "role": "active",
            "accelerator": "CPU",
            "endpoint": site.app_url(owner, repo),
            "created": int(now),
            "deployed_at": int(now),
            "started": 0,
            "updated": int(now),
            "expires_at": int(now + self.cfg.session_max_s),
            "drain_at": int(now + self.cfg.drain_at_s),
            "draining": False,
            "draining_since": 0,
            "degraded": False,
            "probe_failures": 0,
            "last_probe_at": int(now),
            "last_platform_status": "deploying",
            "wake_attempts": 0,
            "nonce_issued_at": int(now),
            "secret_channel": self.channel.mode,
            "last_error": "",
            "lost_reason": "",
            "successor_needed": False,
            "successor_attempts": 0,
            "predecessor": (predecessor or {}).get("id") or "",
        }
        self.store.upsert(rec)
        self._record_sentinel_event(rec, self._sentinel_marker(), "regime", now)
        self._last_error = ""
        _log(f"started id={rec['id']} backend={rec['backend']} space={space.name}")
        survival_log.record(
            "modelscope", rec["account"], rec["id"], survival_log.EVENT_REGISTER_START,
            {"backend": rec["backend"], "site": site.name, "generation": generation,
             "predecessor": rec["predecessor"]}, ts=now,
        )
        return rec

    # —— Sleeping 唤醒（重建） ——

    def _wake(
        self, rec: dict[str, Any], account: MsAccount, api: Any, now: float
    ) -> None:
        space = self._space(rec)
        rec["wake_attempts"] = _as_int(rec.get("wake_attempts")) + 1
        rec["sleeping_at"] = int(now)
        marker = self._sentinel_marker()
        if rec["wake_attempts"] > self.cfg.max_wake_attempts:
            self._retire(rec, "wake_exhausted", now, lost=True)
            self._settle_lost_sentinel(rec, marker, now)
            return
        limit = account.max_deploys_per_day or self.cfg.max_deploys_per_day
        if not self.budget.consume(account.slug, now, limit):
            self._retire(rec, "budget_exhausted", now, lost=True)
            self._settle_lost_sentinel(rec, marker, now)
            return
        try:
            # 旧实例已销毁，老 nonce 也已消费：重建前必须换一枚新 nonce。
            # 同一代唤醒：沿用既有记录的 id / runtime_id（不新起一代、不换身份）。
            self._inject_nonce(
                api,
                space,
                lease_id=str(rec.get("id") or ""),
                runtime_id=str(rec.get("runtime_id") or ""),
            )
            api.deploy(space)
        except Exception as exc:  # noqa: BLE001
            rec["last_error"] = _redact(f"wake_failed:{type(exc).__name__}")
            self._retire(rec, "wake_failed", now, lost=True)
            self._settle_lost_sentinel(rec, marker, now)
            return
        rec["status"] = LEASE_STARTING
        rec["deployed_at"] = int(now)
        rec["last_platform_status"] = "deploying"
        rec["wake_reason"] = "sleeping"
        rec["updated"] = int(now)
        rec["last_error"] = ""
        self.store.upsert(rec)
        survival_log.record(
            "modelscope", rec.get("account") or "", rec["id"], survival_log.EVENT_WAKE,
            {"attempts": rec["wake_attempts"]}, ts=now,
        )
        _log(
            f"wake space={space.name} attempts={rec['wake_attempts']} "
            f"deploy=ok status=starting"
        )

    # —— 死亡 / 退休 ——

    def _retire(
        self, rec: dict[str, Any], reason: str, now: float, *, lost: bool, successor: bool = True
    ) -> None:
        account = self.sites.account(str(rec.get("account") or ""))
        rec["status"] = LEASE_LOST if lost else LEASE_STOPPED
        rec["lost_reason"] = reason
        rec["draining"] = False
        rec["updated"] = int(now)
        rec["successor_needed"] = bool(successor)
        rec["successor_since"] = int(now)
        if account is not None:
            try:
                self._api(account).stop(self._space(rec))
            except Exception as exc:  # noqa: BLE001 — 停不掉也按终态记账
                rec["last_error"] = _redact(f"stop_failed:{type(exc).__name__}")
        self.store.upsert(rec)
        _log(f"retired id={rec['id']} reason={reason} lost={lost}")
        survival_log.record(
            "modelscope", rec.get("account") or "", rec["id"], survival_log.EVENT_DEATH,
            {"cause": reason, "lost": bool(lost)}, ts=now,
        )

    # —— 单租约推进 ——

    def _tick_lease(self, rec: dict[str, Any], now: float) -> None:
        account = self.sites.account(str(rec.get("account") or ""))
        if account is None:
            return
        space = self._space(rec)
        try:
            api = self._api(account)
            info = api.status(space)
        except Exception as exc:  # noqa: BLE001 — 轮询失败只累计，不直接判死
            rec["probe_failures"] = _as_int(rec.get("probe_failures")) + 1
            rec["degraded"] = rec["probe_failures"] >= 2
            rec["last_error"] = _redact(f"status_error:{type(exc).__name__}")
            rec["updated"] = int(now)
            if rec["probe_failures"] >= self.cfg.max_probe_failures:
                self._retire(rec, "status_probe_failed", now, lost=True)
                return
            self.store.upsert(rec)
            return
        platform = normalize_status(info.status)
        rec["last_platform_status"] = platform
        rec["probe_failures"] = 0
        rec["degraded"] = False
        rec["last_probe_at"] = int(now)
        rec["updated"] = int(now)
        if info.host:
            rec["endpoint"] = info.host

        # 1) Sleeping = 实例销毁（FC 域名已删）→ 只能 deploy 重建
        if platform == PLATFORM_SLEEPING:
            self._wake(rec, account, api, now)
            return
        # 2) 平台失败 / 已停 → 死亡
        marker = self._sentinel_marker()
        if platform in PLATFORM_FAILED:
            self._retire(rec, f"platform_{platform}", now, lost=True)
            self._settle_lost_sentinel(rec, marker, now)
            return
        if platform == PLATFORM_STOPPED:
            self._retire(rec, "platform_stopped", now, lost=True)
            self._settle_lost_sentinel(rec, marker, now)
            return
        # 3) 运行中 / 启动中 / 未知
        if platform == PLATFORM_RUNNING:
            if rec.get("status") == LEASE_STARTING:
                rec["status"] = LEASE_ACTIVE
                rec["started"] = int(now)
                rec["expires_at"] = int(now + self.cfg.session_max_s)
                rec["drain_at"] = int(now + self.cfg.drain_at_s)
                rec["ready_at"] = int(now)
                _log(f"active id={rec['id']} space={space.name}")
                survival_log.record(
                    "modelscope", rec.get("account") or "", rec["id"], survival_log.EVENT_ACTIVE,
                    {"site": rec.get("site")}, ts=now,
                )
            else:
                rec["ready_at"] = int(rec.get("ready_at") or now)
                survival_log.record(
                    "modelscope", rec.get("account") or "", rec["id"], survival_log.EVENT_ALIVE,
                    {}, ts=now,
                )
        elif platform in PLATFORM_STARTING:
            survival_log.record(
                "modelscope", rec.get("account") or "", rec["id"], survival_log.EVENT_QUEUED,
                {"platform": platform}, ts=now,
            )
            if now - _as_float(rec.get("deployed_at")) > self.cfg.register_timeout_s:
                self.store.upsert(rec)
                self._retire(rec, "register_timeout", now, lost=True)
                self._settle_lost_sentinel(rec, marker, now)
                return
        else:  # unknown
            if now - _as_float(rec.get("deployed_at")) > self.cfg.register_timeout_s:
                self.store.upsert(rec)
                self._retire(rec, "register_timeout", now, lost=True)
                self._settle_lost_sentinel(rec, marker, now)
                return

        # 4) 12h 硬上限
        if now >= _as_float(rec.get("expires_at")):
            self.store.upsert(rec)
            self._retire(rec, "session_max", now, lost=False)
            return
        # 5) 11h 主动排空
        if now >= _as_float(rec.get("drain_at")):
            if not rec.get("draining"):
                rec["draining"] = True
                rec["draining_since"] = int(now)
                _log(f"draining id={rec['id']}")
                survival_log.record(
                    "modelscope", rec.get("account") or "", rec["id"],
                    survival_log.EVENT_DRAINING, {}, ts=now,
                )
            sessions = self._session_count(rec)
            grace_done = now - _as_float(rec.get("draining_since")) >= self.cfg.drain_grace_s
            if sessions == 0 or (sessions is None and grace_done):
                self.store.upsert(rec)
                self._retire(rec, "drained", now, lost=False)
                return
        self.store.upsert(rec)

    # —— 接班 ——

    def _pick_account(self, now: float, preferred: str = "") -> MsAccount | None:
        ordered = list(self.sites.accounts)
        if preferred:
            pref = account_by_slug(ordered, preferred)
            if pref is not None:
                ordered = [pref] + [a for a in ordered if a.slug != preferred]
        for account in ordered:
            if not account.enabled or self._site(account) is None:
                continue
            if any(
                self._holding(account, slot) is not None for slot in range(account.max_concurrent)
            ):
                continue
            limit = account.max_deploys_per_day or self.cfg.max_deploys_per_day
            if self.budget.remaining(account.slug, now, limit) <= 0:
                continue
            return account
        return None

    def _start_successors(self, now: float) -> int:
        started = 0
        pending = [rec for rec in self.store.all() if rec.get("successor_needed")]
        pending.sort(key=lambda r: _as_float(r.get("successor_since")))
        for rec in pending:
            account = self._pick_account(now, preferred=str(rec.get("account") or ""))
            if account is None:
                rec["successor_attempts"] = _as_int(rec.get("successor_attempts")) + 1
                rec["updated"] = int(now)
                self.store.upsert(rec)
                continue
            slot = _as_int(rec.get("slot"))
            if slot >= account.max_concurrent or self._holding(account, slot) is not None:
                slot = 0
                while slot < account.max_concurrent and self._holding(account, slot) is not None:
                    slot += 1
                if slot >= account.max_concurrent:
                    continue
            new = self._start_lease(account, now, slot=slot, predecessor=rec)
            if new is None:
                rec["successor_attempts"] = _as_int(rec.get("successor_attempts")) + 1
                rec["updated"] = int(now)
                self.store.upsert(rec)
                continue
            latency = int(now - _as_float(rec.get("successor_since"), now))
            rec["successor_needed"] = False
            rec["successor_latency_s"] = latency
            rec["successor_id"] = new["id"]
            rec["updated"] = int(now)
            self.store.upsert(rec)
            survival_log.record(
                "modelscope", rec.get("account") or "", rec["id"], survival_log.EVENT_SUCCESSOR,
                {"successor_id": new["id"], "gap_s": latency}, ts=now,
            )
            started += 1
            if latency > self.cfg.successor_target_s:
                _log(f"successor_slow latency={latency}s target={self.cfg.successor_target_s}s")
        return started

    def _publish_provider_status(self, now: float) -> None:
        """统一发布 provider 状态 JSON（冻结契约）：best-effort，失败不影响租约。

        生命周期事件由快照差分生成（onboard/register/drain/offboard/health），
        并经契约日志行落 stderr；deploy 日预算以 balance 呈现
        （amount=今日剩余次数，currency=starts，与其他 provider 的
        starts 呈现口径一致；站点信息保留在公开租约文件而非状态契约中）。
        """
        try:
            backends = []
            for rec in self.store.all():
                balance = None
                try:
                    balance = {
                        "amount": float(self.budget.remaining(str(rec.get("account") or ""), now)),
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
                    "region": rec.get("site") or "",
                    "instance_id": rec.get("id") or "",
                })

            def _on_events(events: list[dict[str, Any]]) -> None:
                for event in events:
                    _log(json.dumps(pstatus.make_log_record(
                        level="INFO", provider="modelscope", backend=event["backend"],
                        kind="leased", event=event["event"], msg=event.get("detail") or event["event"],
                        ts=event.get("ts") or int(now),
                    ), ensure_ascii=False))

            pstatus.publish_status(
                "modelscope", kind="leased", backends=backends,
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
                    "site": rec.get("site"),
                    "id": rec.get("id"),
                    "space": f"{rec.get('owner')}/{rec.get('repo')}",
                    "status": rec.get("status"),
                    "role": rec.get("role"),
                    "generation": rec.get("generation"),
                    "draining": bool(rec.get("draining")),
                    "platform": rec.get("last_platform_status"),
                    "expires_in_s": max(0, int(_as_float(rec.get("expires_at")) - now)),
                    "wake_attempts": _as_int(rec.get("wake_attempts")),
                    "successor_needed": bool(rec.get("successor_needed")),
                }
            )
        rows.sort(key=lambda r: (str(r["backend"]), str(r["id"])))
        return {
            "now": int(now),
            "leases": rows,
            "started": started,
            "budget": self.budget.snapshot(now),
            "sites": {name: site.api_base for name, site in sorted(self.sites.sites.items())},
            "secret_channel": self.channel.mode,
            "last_error": self._last_error,
        }


def build_api_factory(
    table: SiteTable,
    *,
    token_loader: Callable[[str], str] = load_token,
    transport: Callable[[str, str, dict[str, str], bytes | None], tuple[int, str]] | None = None,
) -> Callable[[MsAccount, SiteConfig], HttpStudioApi]:
    """默认装配：每个账号一个 ``HttpStudioApi``（token 懒读，进程内缓存）。"""
    cache: dict[str, tuple[str, HttpStudioApi]] = {}

    def factory(account: MsAccount, site: SiteConfig) -> HttpStudioApi:
        path = table.token_file(account)
        hit = cache.get(account.slug)
        if hit is not None and hit[0] == path:
            return hit[1]
        token = token_loader(path) if path else ""
        api = HttpStudioApi(site, token, transport=transport)
        cache[account.slug] = (path, api)
        return api

    return factory


def build_controller(
    *,
    config_path: str | Path = DEFAULT_SITES_FILE,
    state_dir: str = "",
    lease_file: str = "",
    claim_url: str = "",
    nonce_channel: str = "secrets",
    api_factory: Callable[[MsAccount, SiteConfig], Any] | None = None,
    pusher: Any = None,
    transport: Callable[[str, str, dict[str, str], bytes | None], tuple[int, str]] | None = None,
    now: Callable[[], float] = time.time,
) -> ModelscopeLeaseController:
    """按仓库内配置装配控制器；admin 主进程可直接调用后 ``reconcile()``。"""
    table = load_sites(config_path)
    cfg = MsLeaseConfig(
        sites_file=str(config_path),
        state_dir=state_dir,
        state_file=lease_file or DEFAULT_LEASE_FILE,
        claim_url=claim_url or DEFAULT_CLAIM_URL,
        nonce_channel=nonce_channel,
    )
    channel = StudioNonceChannel(cfg.nonce_channel, cfg.nonce_secret_name)
    return ModelscopeLeaseController(
        cfg,
        table,
        api_factory=api_factory or build_api_factory(table, transport=transport),
        store=LeaseStore(cfg.state_path()),
        budget=DeployBudget(cfg.budget_path(), cfg.max_deploys_per_day),
        claimer=LocalClaimIssuer(),
        channel=channel,
        builder=SpaceBuilder(),
        pusher=pusher,
        now=now,
    )


# —— CLI ——


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python3 harness/modelscope_lease.py",
        description="魔搭创空间租约控制器（默认 mock 友好；不自动创建/部署空间）",
    )
    p.add_argument("--config", default=str(DEFAULT_SITES_FILE), help="站点 + 账号配置路径")
    p.add_argument("--state-dir", default="", help="状态目录（默认 COLAB_LAB_STATE）")
    p.add_argument("--lease-file", default="", help="发布的租约文件路径")
    p.add_argument("--claim-url", default="", help="控制面 claim 端点 URL")
    p.add_argument(
        "--nonce-channel", choices=("secrets", "variables"), default="secrets",
        help="nonce 注入通道（默认 secrets）",
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="打印租约/预算快照（不含任何秘密）")
    sub.add_parser("tick", help="执行一次 reconcile")
    pr = sub.add_parser("run", help="循环 reconcile（长驻控制器）")
    pr.add_argument("--interval", type=float, default=DEFAULT_POLL_S)
    ps = sub.add_parser("smoke", help="只读冒烟：查一个空间的状态（不写）")
    ps.add_argument("--account", default="", help="账号 slug（默认第一个启用账号）")
    ps.add_argument("--repo", default="", help="空间仓库名（默认第一个槽位）")
    pst = sub.add_parser("stop", help="停一个租约并标 stopped（不接班）")
    pst.add_argument("--id", required=True, help="租约 id（owner/repo#gN）")
    return p


def _make(args: argparse.Namespace) -> tuple[ModelscopeLeaseController, SiteTable]:
    table = load_sites(args.config)
    cfg = MsLeaseConfig(
        sites_file=str(args.config),
        state_dir=args.state_dir,
        state_file=args.lease_file or DEFAULT_LEASE_FILE,
        claim_url=args.claim_url or DEFAULT_CLAIM_URL,
        nonce_channel=args.nonce_channel,
    )
    channel = StudioNonceChannel(cfg.nonce_channel, cfg.nonce_secret_name)
    ctrl = ModelscopeLeaseController(
        cfg,
        table,
        api_factory=build_api_factory(table),
        store=LeaseStore(cfg.state_path()),
        budget=DeployBudget(cfg.budget_path(), cfg.max_deploys_per_day),
        claimer=LocalClaimIssuer(),
        channel=channel,
        builder=SpaceBuilder(),
    )
    return ctrl, table


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.cmd == "smoke":
        table = load_sites(args.config)
        acct = table.account(args.account) if args.account else None
        if acct is None:
            enabled = [a for a in table.accounts if a.enabled]
            acct = enabled[0] if enabled else None
        if acct is None:
            print("没有可用账号（检查配置或 enabled）", file=sys.stderr)
            return 2
        site = table.site(acct.site)
        path = table.token_file(acct)
        if site is None or not path or not Path(path).expanduser().is_file():
            print(f"账号 {acct.slug} 的 token 路径不可用，跳过只读冒烟", file=sys.stderr)
            return 3
        space = SpaceRef(acct.account_owner, args.repo or space_name(acct.slug))
        try:
            api = HttpStudioApi(site, load_token(path))
            info = api.status(space)
        except Exception as exc:  # noqa: BLE001 — 只读冒烟失败不打印任何凭据
            print(f"smoke 失败：{type(exc).__name__}", file=sys.stderr)
            return 1
        print(
            json.dumps(
                {
                    "site": site.name,
                    "space": space.name,
                    "status": info.status,
                    "app_port": info.app_port,
                    "has_host": bool(info.host),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 0
    ctrl, _table = _make(args)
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
        ctrl._retire(rec, "manual_stop", now, lost=False, successor=False)
        ctrl.store.publish(ctrl.cfg.state_file, now)
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
