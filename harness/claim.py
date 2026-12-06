#!/usr/bin/env python3
"""一次性 nonce 签发/领取：给 Kaggle/魔搭执行端安全领取 relay 配置。

背景：relay token 不能落到 Kaggle dataset / kernel 代码 / 魔搭空间文件这类
外部持久面。控制面先签发一个短时、单次、绑定 backend 的 nonce；执行端
bootstrap 只带这个 nonce，凭它向控制面 `POST /v1/executor/claim` 领取
relay token 与执行端配置。token 只进 serve 子进程环境，不落盘、不进日志。

存储：状态目录下 `claim-nonces.json`（0600），**只存** nonce 的 sha256
哈希、绑定的 backend 名、过期时间、是否已用。明文 nonce 只在签发时返回
一次给签发者，之后无法从存储反推。

并发：签发（本模块 CLI）与领取（admin_app）是不同进程，读写用 sibling
lock 文件的 `fcntl.flock` 串行化，主文件原子替换。

用法::

    python3 -m harness.claim issue --backend kaggle --ttl 600

标准输出只打印明文 nonce（一行），供签发者即时抄进 bootstrp 环境变量；
过期时间只打到 stderr，避免污染 stdout 的单一秘密。
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import time
from pathlib import Path
from typing import Any

HARNESS_DIR = Path(__file__).resolve().parent
if str(HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(HARNESS_DIR))

import config  # noqa: E402

try:  # Linux 容器内一定有；其它平台退化为进程内锁
    import fcntl
except ImportError:  # pragma: no cover - 仅非 POSIX 平台
    fcntl = None  # type: ignore[assignment]

#: 默认存活 10 分钟；上限 2 小时，避免误发长期凭据。
DEFAULT_TTL_S = 600
MIN_TTL_S = 1
#: 上限 25200s（7h）= 队列 21600 + 注册 1800 + 余量 1800（2026-12-05 队列耐心修复，与长排队相容）。
MAX_TTL_S = 25200
#: 256 位随机 → token_urlsafe 约 43 字符，足够抗爆破。
NONCE_BYTES = 32
STORE_FILENAME = "claim-nonces.json"
STORE_VERSION = 1
#: backend 名与账号 slug 同风格：小写字母数字开头，1..32 位。
BACKEND_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")


def _hash_nonce(nonce: str) -> str:
    return hashlib.sha256(nonce.encode("utf-8")).hexdigest()


def _as_float(value: Any, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


class NonceStore:
    """nonce 的签发与一次性领取。路径注入以便测试；默认落在状态目录。"""

    def __init__(self, path: str | Path | None = None) -> None:
        self.path = Path(path) if path else config.state_dir() / STORE_FILENAME
        self._lock_path = self.path.with_name(self.path.name + ".lock")

    # —— 存储 ——

    def _load(self) -> dict[str, Any]:
        try:
            raw = self.path.read_text()
        except FileNotFoundError:
            return {"version": STORE_VERSION, "nonces": {}}
        except OSError:
            return {"version": STORE_VERSION, "nonces": {}}
        try:
            doc = json.loads(raw)
        except ValueError:
            return {"version": STORE_VERSION, "nonces": {}}
        if not isinstance(doc, dict):
            return {"version": STORE_VERSION, "nonces": {}}
        nonces = doc.get("nonces")
        if not isinstance(nonces, dict):
            nonces = {}
        # 只保留结构正确的记录，损坏条目静默丢弃。
        clean: dict[str, dict[str, Any]] = {}
        for h, rec in nonces.items():
            if not isinstance(h, str) or not isinstance(rec, dict):
                continue
            backend = rec.get("backend")
            if not isinstance(backend, str):
                continue
            clean[h] = {
                "backend": backend,
                "expires_at": _as_float(rec.get("expires_at"), 0.0),
                "used": bool(rec.get("used")),
            }
        return {"version": STORE_VERSION, "nonces": clean}

    def _save(self, doc: dict[str, Any]) -> None:
        parent = self.path.parent
        parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
        tmp = self.path.with_name(self.path.name + ".tmp")
        data = json.dumps(doc, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.chmod(tmp, 0o600)
        os.replace(tmp, self.path)

    def _transaction(self, fn, now: float):
        """在跨进程文件锁内做一次读-改-写；fn 返回 (changed, result)。"""
        parent = self.path.parent
        parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(parent, 0o700)
        except OSError:
            pass
        fd = os.open(self._lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX)
            doc = self._load()
            changed, result = fn(doc, now)
            if changed:
                self._save(doc)
            return result
        finally:
            try:
                if fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    @staticmethod
    def _prune(doc: dict[str, Any], now: float) -> bool:
        nonces: dict[str, dict[str, Any]] = doc["nonces"]
        stale = [h for h, rec in nonces.items() if _as_float(rec.get("expires_at"), 0.0) < now]
        for h in stale:
            del nonces[h]
        return bool(stale)

    # —— 签发 / 领取 ——

    def issue(self, backend: str, ttl: int = DEFAULT_TTL_S, now: float | None = None) -> str:
        """签发一个绑定 backend 的 nonce，返回明文（只此一次）。"""
        if not isinstance(backend, str) or not BACKEND_RE.match(backend):
            raise ValueError(f"backend 名非法（需匹配 {BACKEND_RE.pattern}）：{backend!r}")
        ttl = int(ttl)
        if ttl < MIN_TTL_S:
            ttl = MIN_TTL_S
        if ttl > MAX_TTL_S:
            # 2026-12-05 队列耐心修复：超上限直接拒绝（抛错），不封顶——封顶会把 25201 悄悄变成
            # 25200 长期凭据，与裁决口径（25200 可签发、25201 必须被拒）冲突。
            raise ValueError(f"ttl 超过上限 {MAX_TTL_S}s：{ttl}")
        now = time.time() if now is None else float(now)
        nonce = secrets.token_urlsafe(NONCE_BYTES)
        digest = _hash_nonce(nonce)

        def fn(doc, now):
            self._prune(doc, now)
            doc["nonces"][digest] = {
                "backend": backend,
                "expires_at": now + ttl,
                "used": False,
            }
            return True, True

        self._transaction(fn, now)
        return nonce

    def consume(self, nonce: str, backend: str, now: float | None = None) -> bool:
        """校验并立即作废一个 nonce；成功返回 True，任何失败都返回 False。"""
        if not isinstance(nonce, str) or not nonce:
            return False
        if not isinstance(backend, str) or not BACKEND_RE.match(backend):
            return False
        now = time.time() if now is None else float(now)
        candidate = _hash_nonce(nonce)

        def fn(doc, now):
            nonces: dict[str, dict[str, Any]] = doc["nonces"]
            rec = None
            # 常数时间比对：逐个用 compare_digest，避免按存储顺序短路。
            for h, r in nonces.items():
                if hmac.compare_digest(h, candidate):
                    rec = r
                    break
            if rec is None:
                # 未命中也要做一次等长比较，拉平“不存在”与“存在但失败”的时序。
                hmac.compare_digest(candidate, "0" * 64)
                return False, False
            if bool(rec.get("used")):
                return False, False
            if _as_float(rec.get("expires_at"), 0.0) < now:
                return False, False
            if rec.get("backend") != backend:
                return False, False
            rec["used"] = True
            self._prune(doc, now)
            return True, True

        return bool(self._transaction(fn, now))

    def pending(self, now: float | None = None) -> int:
        """未使用且未过期的 nonce 数（诊断用，不泄露明文）。"""
        now = time.time() if now is None else float(now)

        def fn(doc, now):
            self._prune(doc, now)
            live = sum(
                1
                for rec in doc["nonces"].values()
                if not rec.get("used") and _as_float(rec.get("expires_at"), 0.0) >= now
            )
            return True, live

        return int(self._transaction(fn, now))


# —— CLI ——


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python3 -m harness.claim",
        description="一次性 nonce 签发/管理（存储只留 sha256，明文只回显一次）",
    )
    p.add_argument(
        "--state-dir",
        default=None,
        help="状态目录（默认取 COLAB_LAB_STATE 或 ~/.local/state/colab-lab）",
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    pi = sub.add_parser("issue", help="签发一个一次性 nonce（stdout 只打印明文）")
    pi.add_argument("--backend", required=True, help="绑定的 backend 名，如 kaggle")
    pi.add_argument("--ttl", type=int, default=DEFAULT_TTL_S, help="存活秒数（1..25200）")
    sub.add_parser("pending", help="打印未使用且未过期的 nonce 数")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    path = None
    if args.state_dir:
        path = Path(args.state_dir).expanduser() / STORE_FILENAME
    store = NonceStore(path)
    if args.cmd == "issue":
        try:
            nonce = store.issue(args.backend, args.ttl)
        except ValueError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2
        print(nonce)
        ttl = max(MIN_TTL_S, min(MAX_TTL_S, int(args.ttl)))
        print(
            f"# backend={args.backend} ttl={ttl}s expires≈{time.strftime('%H:%M:%S', time.localtime(time.time() + ttl))}",
            file=sys.stderr,
        )
        return 0
    # 注：issue() 对 ttl>MAX_TTL_S 抛 ValueError 由上方捕获返回 2（拒绝而非封顶）。
    if args.cmd == "pending":
        print(store.pending())
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
