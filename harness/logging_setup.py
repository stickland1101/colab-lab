#!/usr/bin/env python3
"""colab-lab 统一日志系统：结构化 JSONL + 轮转 + 脱敏 + 任务日志。

设计目标（按重要性排序）：

1. **机器可读**：每行一个 JSON 对象，字段固定（`ts/level/component/event/msg`
   加业务字段），可以直接 `jq` 过滤，也能被后台「日志」页解析。
2. **不泄漏秘密**：口令、token、Cookie、session 等在进入文件前统一脱敏；
   `ya29.*`、`Bearer …`、`cl_session=…` 即使藏在用户代码输出里也会被打码。
3. **有界**：按大小轮转（默认 10 MiB × 10 份），任务日志默认 2 MiB 截断，
   避免一个死循环任务把磁盘写满。
4. **零第三方依赖**：只用标准库，Colab runtime 与 2C2G 控制面都能跑。

文件布局（默认根目录，可用 `COLAB_LAB_LOG_DIR` / `--log-dir` 覆盖）::

    ~/.local/state/colab-lab/logs/
      admin.jsonl              # 后台：访问日志 + 任务生命周期 + 审计事件镜像
      admin.jsonl.1 …          # 轮转备份
      bridge-executor.jsonl    # Colab 执行端 provider
      colab-proxy.jsonl        # 稳定入口代理
      jobs/<job_id>.log        # 每个任务的完整 stdout/stderr（脱敏、有上限）

环境变量：

* `COLAB_LAB_LOG_DIR`    日志根目录
* `COLAB_LAB_LOG_LEVEL`  DEBUG / INFO / WARNING / ERROR（默认 INFO）
* `COLAB_LAB_LOG_CONSOLE` `0/false/off` 关闭 stderr 输出；默认仅在 TTY 上输出
* `COLAB_LAB_LOG_MAX_BYTES` / `COLAB_LAB_LOG_BACKUPS` 轮转参数

注意：审计日志 `audit.jsonl` 仍然独立存在（安全事件、只追加、测试依赖它）；
本模块只是把同一批事件再镜像到结构化日志里，方便关联 `request_id` 与任务。
"""

from __future__ import annotations

import contextvars
import json
import logging
import logging.handlers
import os
import re
import sys
import threading
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import config

VERSION = 1
DEFAULT_LEVEL = "INFO"
DEFAULT_MAX_BYTES = 10 * 1024**2
DEFAULT_BACKUPS = 10
TAIL_MAX_BYTES = 2 * 1024**2
MAX_VALUE_CHARS = 4000
MAX_EXC_CHARS = 12000
MAX_JOB_LOG_BYTES = 2 * 1024**2
MAX_LOG_DOWNLOAD_BYTES = 20 * 1024**2
DEFAULT_JOB_LOG_FILES = 500
DEFAULT_JOB_LOG_BYTES = 256 * 1024**2

LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}
LEVEL_ALIASES = {"WARN": "WARNING", "FATAL": "CRITICAL"}

JOB_ID_RE = re.compile(r"^[0-9a-f]{12}$")
_LOG_NAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}\.jsonl(\.\d+)?$")

#: 键名命中这些模式的字段一律替换成 [redacted]。
#: ``session_id`` 是任务/会话标识（契约日志字段），非凭据本身，豁免整键脱敏
#: （值仍会过文本脱敏规则）；裸 ``session`` 键仍按敏感处理。
_SENSITIVE_KEY = re.compile(
    r"(?i)(pass(word|wd)?|token|secret|authorization|cookie|session|"
    r"api[_-]?key|credential|private[_-]?key)"
)


def _is_sensitive_key(name: Any) -> bool:
    key = str(name)
    if key == "session_id":
        return False
    return bool(_SENSITIVE_KEY.search(key))

#: 即使值只是一个普通字符串，也把常见秘密形态打码。
_TEXT_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    # Google OAuth access token
    (re.compile(r"(ya\d+\.[A-Za-z0-9_\-]{10})[A-Za-z0-9_\-]{6,}"), r"\1…"),
    # Authorization: Bearer <token>
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/\-]+=*"), r"\1[redacted]"),
    # 会话 Cookie
    (re.compile(r"(?i)(cl_session=)[^;\s]+"), r"\1[redacted]"),
    # 命令行参数：--token secret / --password=secret
    (
        re.compile(r"(?i)(--?(?:password|passwd|token|secret|api[_-]?key|cookie)(?:=|\s+))(\S+)"),
        r"\1[redacted]",
    ),
    # key=value / "key": "value" 形式的常见秘密（含 access_token / refresh_token）
    (
        re.compile(
            r"(?i)((?:\b[\w-]*(?:password|passwd|token|secret|authorization|cookie|"
            r"api[_-]?key)[\w-]*\b)\s*[:=]\s*[\"']?)[^\"'\s,;&}]+"
        ),
        r"\1[redacted]",
    ),
)

#: LogRecord 自带字段；输出 extras 时要跳过，避免把 args/exc_info 之类塞进 JSON。
_RESERVED = frozenset(
    {
        "name",
        "msg",
        "args",
        "levelname",
        "levelno",
        "pathname",
        "filename",
        "module",
        "exc_info",
        "exc_text",
        "stack_info",
        "lineno",
        "funcName",
        "created",
        "msecs",
        "relativeCreated",
        "thread",
        "threadName",
        "processName",
        "process",
        "taskName",
        "message",
        "asctime",
    }
)

_context: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "colab_lab_log_context", default=None
)


# ── 上下文（request_id / job / account）─────────────────────────────────────


def bind_context(**fields: Any) -> None:
    """给当前线程后续日志附加字段；同名字段由显式 extra 覆盖。"""
    merged = dict(_context.get() or {})
    merged.update(fields)
    _context.set(merged)


def clear_context() -> None:
    _context.set({})


def make_extra(
    *, event: str | None = None, component: str | None = None, **fields: Any
) -> dict[str, Any]:
    """构造安全的 `extra=`：LogRecord 保留字段改名，避免 logging 抛 KeyError。

    例如 `filename` 是 LogRecord 自带字段，直接放进 `extra` 会报
    “Attempt to overwrite 'filename' in LogRecord”；这里把它改成 `field_filename`。
    """
    extra: dict[str, Any] = {}
    if event is not None:
        extra["event"] = event
    if component is not None:
        extra["component"] = component
    for key, value in fields.items():
        name = str(key)
        if name in _RESERVED or name in ("event", "component") or name.startswith("_"):
            name = f"field_{name}"
        extra[name] = value
    return extra


# ── 脱敏 ────────────────────────────────────────────────────────────────────


def _truncate(text: str, limit: int = MAX_VALUE_CHARS) -> str:
    return text if len(text) <= limit else text[:limit] + "…(truncated)"


def redact_text(value: Any, *, limit: int = MAX_VALUE_CHARS) -> str:
    text = "" if value is None else str(value)
    for pattern, replacement in _TEXT_RULES:
        text = pattern.sub(replacement, text)
    return _truncate(text, limit)


def redact_data(value: Any, *, _depth: int = 0) -> Any:
    """递归脱敏结构；深度/长度都有上限，恶意 payload 不会撑爆日志。"""
    if _depth > 6:
        return "…(depth)"
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for key, item in value.items():
            name = str(key)
            if _is_sensitive_key(name):
                out[name] = "[redacted]"
            else:
                out[name] = redact_data(item, _depth=_depth + 1)
        return out
    if isinstance(value, (list, tuple, set)):
        return [redact_data(item, _depth=_depth + 1) for item in list(value)[:100]]
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return redact_text(value)


# ── 格式化 ──────────────────────────────────────────────────────────────────


def _iso(created: float) -> str:
    dt = datetime.fromtimestamp(created, UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


class JsonFormatter(logging.Formatter):
    def __init__(self, component: str) -> None:
        super().__init__()
        self.component = component

    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "v": VERSION,
            "ts": _iso(record.created),
            "level": record.levelname,
            "component": getattr(record, "component", self.component),
            "event": getattr(record, "event", "log"),
            "msg": redact_text(record.getMessage()),
            "thread": record.threadName,
        }
        # 先放上下文，再放显式 extra：extra 优先。
        for key, value in (_context.get() or {}).items():
            doc[key] = "[redacted]" if _is_sensitive_key(key) else redact_data(value)
        for key, value in record.__dict__.items():
            if key in _RESERVED or key in ("event", "component"):
                continue
            if key.startswith("_"):
                continue
            doc[key] = "[redacted]" if _is_sensitive_key(key) else redact_data(value)
        if record.exc_info:
            doc["exc"] = redact_text(self.formatException(record.exc_info), limit=MAX_EXC_CHARS)
        return json.dumps(doc, ensure_ascii=False, default=str)


class PlainFormatter(logging.Formatter):
    """前台/终端用：一行可读文本，字段以 key=value 追加。"""

    def __init__(self, component: str) -> None:
        super().__init__()
        self.component = component

    def format(self, record: logging.LogRecord) -> str:
        component = getattr(record, "component", self.component)
        event = getattr(record, "event", "log")
        line = (
            f"{_iso(record.created)} {record.levelname:<7} "
            f"{component} {event} {redact_text(record.getMessage())}"
        )
        extras: list[str] = []
        context = dict(_context.get() or {})
        context.update(
            {
                k: v
                for k, v in record.__dict__.items()
                if k not in _RESERVED and k not in ("event", "component") and not k.startswith("_")
            }
        )
        for key, value in context.items():
            rendered = (
                '"[redacted]"'
                if _is_sensitive_key(key)
                else json.dumps(redact_data(value), ensure_ascii=False, default=str)
            )
            extras.append(f"{key}={rendered}")
        if extras:
            line += " " + " ".join(extras)
        if record.exc_info:
            line += "\n" + redact_text(self.formatException(record.exc_info), limit=MAX_EXC_CHARS)
        return line


class _SecureRotatingFileHandler(logging.handlers.RotatingFileHandler):
    """轮转后新文件也保持 0600（默认会跟随 umask）。"""

    def _open(self):
        stream = super()._open()
        try:
            os.chmod(self.baseFilename, 0o600)
        except OSError:
            pass
        return stream


# ── 配置 ────────────────────────────────────────────────────────────────────


def default_log_dir() -> Path:
    d = config.log_dir()
    if d:
        return d
    return config.state_dir() / "logs"


def _safe_component(component: str) -> str:
    return re.sub(r"[^a-z0-9_-]+", "-", component.lower()).strip("-") or "app"


def get_logger(component: str = "app") -> logging.Logger:
    """取组件 logger；默认没有 handler 时静默（测试/库调用不污染 stderr）。"""
    base = logging.getLogger("colab_lab")
    if not getattr(base, "_colab_lab_null_handler", False):
        base.addHandler(logging.NullHandler())
        base._colab_lab_null_handler = True  # type: ignore[attr-defined]
        base.propagate = False
    return logging.getLogger(f"colab_lab.{component}")


def configure(
    component: str,
    *,
    log_dir: str | Path | None = None,
    level: str | None = None,
    console: bool | None = None,
    filename: str | None = None,
    max_bytes: int | None = None,
    backups: int | None = None,
) -> logging.Logger:
    """安装（或重装）一个组件的文件日志；可重复调用，不会叠 handler。"""
    root = Path(log_dir).expanduser() if log_dir else default_log_dir()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(root, 0o700)
    except OSError:
        pass

    level_name = (level or config.log_level_name() or DEFAULT_LEVEL).upper()
    level_name = LEVEL_ALIASES.get(level_name, level_name)
    if level_name not in LEVELS:
        raise ValueError(f"未知日志级别：{level_name}（可用：{'/'.join(LEVELS)}）")

    if console is None:
        console = config.log_console()
        if console is None:
            # 后台运行时 stderr 通常重定向到文件；此时只写 JSONL，避免双份日志。
            console = bool(getattr(sys.stderr, "isatty", lambda: False)())

    raw_max = max_bytes if max_bytes is not None else config.env_str("COLAB_LAB_LOG_MAX_BYTES")
    raw_backups = backups if backups is not None else config.env_str("COLAB_LAB_LOG_BACKUPS")
    try:
        size = max(1024, int(raw_max or DEFAULT_MAX_BYTES))
        count = max(1, int(raw_backups or DEFAULT_BACKUPS))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"轮转参数必须是整数：{exc}") from None

    name = filename or f"{_safe_component(component)}.jsonl"
    if not _LOG_NAME_RE.fullmatch(name):
        raise ValueError(f"日志文件名不合法：{name}")

    logger = get_logger(component)
    logger.setLevel(LEVELS[level_name])
    logger.propagate = False
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:  # noqa: BLE001
            pass

    file_handler = _SecureRotatingFileHandler(
        root / name, maxBytes=size, backupCount=count, encoding="utf-8"
    )
    file_handler.setLevel(LEVELS[level_name])
    file_handler.setFormatter(JsonFormatter(component))
    logger.addHandler(file_handler)

    if console:
        stream_handler = logging.StreamHandler(sys.stderr)
        stream_handler.setLevel(LEVELS[level_name])
        stream_handler.setFormatter(PlainFormatter(component))
        logger.addHandler(stream_handler)

    logger._colab_lab_configured = True  # type: ignore[attr-defined]
    return logger


def reset(component: str | None = None) -> None:
    """移除本模块安装的 handler；测试用，避免 logger 跨用例互相写文件。"""
    if component is not None:
        names = [f"colab_lab.{component}"]
    else:
        names = [
            name
            for name in list(logging.Logger.manager.loggerDict)
            if name.startswith("colab_lab.")
        ]
    for name in names:
        logger = logging.getLogger(name)
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            try:
                handler.close()
            except Exception:  # noqa: BLE001
                pass
        # configure() 会把 propagate 关掉；这里恢复默认，否则没有 handler 的
        # WARNING+ 会落到 logging.lastResort，直接以裸文本打到 stderr。
        logger.propagate = True
        logger.setLevel(logging.NOTSET)
    clear_context()


# ── 读取 / 下载 ─────────────────────────────────────────────────────────────


def _read_tail_bytes(path: Path, max_bytes: int = TAIL_MAX_BYTES) -> bytes:
    try:
        with path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            end = handle.tell()
            start = max(0, end - max_bytes)
            handle.seek(start)
            raw = handle.read()
    except OSError:
        return b""
    if start > 0:
        # 丢掉第一条不完整的行。
        newline = raw.find(b"\n")
        raw = raw[newline + 1 :] if newline >= 0 else b""
    return raw


def read_entries(
    path: str | Path,
    *,
    limit: int = 200,
    level: str | None = None,
    query: str | None = None,
) -> list[dict[str, Any]]:
    """读 JSONL 文件末尾的若干条，按时间升序返回。

    非 JSON 行（旧日志/崩溃残留）直接跳过，不影响读取。
    """
    target = Path(path)
    minimum = None
    if level:
        wanted = LEVEL_ALIASES.get(level.upper(), level.upper())
        minimum = LEVELS.get(wanted)
        if minimum is None:
            raise ValueError(f"未知日志级别：{level}")
    if target.is_symlink() or not target.is_file():
        return []
    needle = (query or "").strip().lower()
    rows: list[dict[str, Any]] = []
    for raw_line in reversed(_read_tail_bytes(target).splitlines()):
        if not raw_line.strip():
            continue
        try:
            row = json.loads(raw_line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        if minimum is not None:
            row_level = LEVELS.get(str(row.get("level", "")).upper())
            if row_level is None or row_level < minimum:
                continue
        if needle and needle not in json.dumps(row, ensure_ascii=False).lower():
            continue
        rows.append(row)
        if len(rows) >= max(1, int(limit)):
            break
    rows.reverse()
    return rows


def read_entries_many(
    paths: Sequence[str | Path],
    *,
    limit: int = 200,
    level: str | None = None,
    query: str | None = None,
) -> list[dict[str, Any]]:
    """合并多个组件的日志（按 ts 升序），取最后 limit 条。"""
    merged: list[dict[str, Any]] = []
    for path in paths:
        merged.extend(read_entries(path, limit=limit, level=level, query=query))
    merged.sort(key=lambda row: str(row.get("ts", "")))
    return merged[-max(1, int(limit)) :]


def list_files(log_dir: str | Path | None = None) -> list[dict[str, Any]]:
    root = Path(log_dir).expanduser() if log_dir else default_log_dir()
    try:
        candidates = list(root.iterdir())
    except OSError:
        return []
    files: list[dict[str, Any]] = []
    for path in candidates:
        if path.is_symlink() or not path.is_file():
            continue
        if not _LOG_NAME_RE.fullmatch(path.name):
            continue
        try:
            stat = path.stat()
        except OSError:
            continue
        files.append({"name": path.name, "size": stat.st_size, "mtime": stat.st_mtime})
    files.sort(key=lambda item: item["mtime"], reverse=True)
    return files


def active_log_paths(log_dir: str | Path | None = None) -> list[Path]:
    """当前组件日志（不含 .1/.2 轮转备份），供「最近日志」合并视图使用。"""
    root = Path(log_dir).expanduser() if log_dir else default_log_dir()
    paths = []
    for item in list_files(root):
        if re.fullmatch(r".+\.jsonl\.\d+", item["name"]):
            continue  # 轮转备份不进「最近日志」合并视图
        paths.append(root / item["name"])
    return paths


def resolve_file(log_dir: str | Path | None, name: str) -> Path | None:
    """校验下载名并返回真实路径；拒绝路径穿越/符号链接/非日志文件。"""
    if not _LOG_NAME_RE.fullmatch(name or ""):
        return None
    root = Path(log_dir).expanduser() if log_dir else default_log_dir()
    target = root / name
    try:
        if target.is_symlink() or not target.is_file():
            return None
        if not target.resolve().is_relative_to(root.resolve()):
            return None
    except (OSError, ValueError):
        return None
    return target


def read_file(
    log_dir: str | Path | None, name: str, max_bytes: int = MAX_LOG_DOWNLOAD_BYTES
) -> tuple[bytes, bool] | None:
    target = resolve_file(log_dir, name)
    if target is None:
        return None
    try:
        stat = target.stat()
        with target.open("rb") as handle:
            data = handle.read(max_bytes)
    except OSError:
        return None
    truncated = stat.st_size > max_bytes
    if truncated:
        data += b"\n... (log download truncated)\n"
    return data, truncated


# ── 任务日志 ────────────────────────────────────────────────────────────────


def job_log_dir(log_dir: str | Path | None = None) -> Path:
    root = Path(log_dir).expanduser() if log_dir else default_log_dir()
    return root / "jobs"


def job_log_path(root: str | Path, job_id: str) -> Path:
    if not JOB_ID_RE.fullmatch(job_id or ""):
        raise ValueError(f"任务 id 不合法：{job_id}")
    return Path(root).expanduser() / f"{job_id}.log"


def write_job_log(
    root: str | Path,
    job_id: str,
    *,
    header: dict[str, Any] | None = None,
    stdout: str = "",
    stderr: str = "",
    error: str | None = None,
    max_bytes: int = MAX_JOB_LOG_BYTES,
) -> dict[str, Any]:
    """写一份脱敏、有上限的任务日志；返回 {available,size,truncated}。

    日志是纯文本（不是 JSONL）：它首先是给人看的任务输出，其次才用于下载。
    """
    target_root = Path(root).expanduser()
    target_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(target_root, 0o700)
    except OSError:
        pass
    target = job_log_path(target_root, job_id)

    lines = ["# colab-lab job log", f"# generated: {_iso(time.time())}"]
    for key, value in (header or {}).items():
        if value is None:
            continue
        rendered = "[redacted]" if _is_sensitive_key(key) else redact_text(value)
        lines.append(f"{key}: {rendered}")
    if error:
        lines.append(f"error: {redact_text(error)}")
    lines.append("")
    lines.append("--- stdout ---")
    lines.append(redact_text(stdout))
    lines.append("--- stderr ---")
    lines.append(redact_text(stderr))
    text = "\n".join(lines) + "\n"

    raw = text.encode("utf-8", errors="replace")
    truncated = len(raw) > max_bytes
    if truncated:
        raw = raw[:max_bytes] + b"\n... (job log truncated)\n"

    tmp = target_root / f".{job_id}.tmp{os.getpid()}-{threading.get_ident()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass
    prune_job_logs(target_root)
    return {"available": True, "size": len(raw), "truncated": truncated}


def job_log_meta(root: str | Path | None, job_id: str) -> dict[str, Any] | None:
    if not root:
        return None
    try:
        target = job_log_path(root, job_id)
        if target.is_symlink() or not target.is_file():
            return None
        stat = target.stat()
    except (OSError, ValueError):
        return None
    return {"available": True, "size": stat.st_size, "url": f"/api/jobs/{job_id}/log"}


def read_job_log(
    root: str | Path | None, job_id: str, max_bytes: int = MAX_JOB_LOG_BYTES
) -> bytes | None:
    if not root:
        return None
    try:
        target = job_log_path(root, job_id)
        if target.is_symlink() or not target.is_file():
            return None
        with target.open("rb") as handle:
            return handle.read(max_bytes + 1)[:max_bytes]
    except (OSError, ValueError):
        return None


def prune_job_logs(
    root: str | Path,
    *,
    max_files: int = DEFAULT_JOB_LOG_FILES,
    max_bytes: int = DEFAULT_JOB_LOG_BYTES,
) -> int:
    """按数量 + 总大小清理最旧任务日志，返回删除数。"""
    target_root = Path(root).expanduser()
    try:
        entries = [
            p
            for p in target_root.iterdir()
            if p.is_file() and not p.is_symlink() and re.fullmatch(r"[0-9a-f]{12}\.log", p.name)
        ]
    except OSError:
        return 0
    stats = []
    for path in entries:
        try:
            stat = path.stat()
        except OSError:
            continue
        stats.append((stat.st_mtime, stat.st_size, path))
    stats.sort(key=lambda item: item[0])
    total = sum(item[1] for item in stats)
    removed = 0
    # 最旧的一份始终保留：即使单份就超过总预算，也留个证据。
    while len(stats) > 1 and (len(stats) > max(1, max_files) or total > max_bytes):
        _mtime, size, path = stats.pop(0)
        try:
            path.unlink()
            total -= size
            removed += 1
        except OSError:
            pass
    return removed
