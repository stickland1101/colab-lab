#!/usr/bin/env python3
"""集中读环境变量：类型/范围校验 + 唯一事实来源。

仓库里所有 `COLAB_LAB_*` / `COLAB_LEASE_*` 环境变量都在 SETTINGS 里注册，
各模块用下面的命名访问器读，不要再各自 `os.environ.get`。

校验失败时抛 ValueError（启动即失败，而不是带着错误配置悄悄跑）。
路径类默认值跟原来各模块里写死的值一致；数值类在原来“静默兜底”的地方
现在会显式拒绝非法输入（例如 COLAB_LEASE_SESSION_MEM_MB=abc）。

不在这里的变量：
  * `OAUTHLIB_INSECURE_TRANSPORT`：login_finish/admin_app 的 setdefault，
    不是用户配置；
  * `LANG`/`LC_ALL`：cpu_runner 原样透传给子进程的 locale；
  * `BRIDGE_REAP`：Colab 模板内读的开关，跑在远端，不归控制面配置；
  * `RCLONE_CONFIG`/`XDG_CONFIG_HOME`：rclone 自身的标准变量。
"""

from __future__ import annotations

import os
from pathlib import Path

#: （变量名，类型，默认值，说明，用处）
SETTINGS: list[tuple[str, str, str, str, str]] = [
    (
        "COLAB_LAB_CONFIG",
        "path",
        "~/.config/colab-lab",
        "凭证库/状态/审计等配置根目录",
        "cred, scheduler, uploads, vault_backup, admin_app",
    ),
    (
        "COLAB_LAB_STATE",
        "path",
        "~/.local/state/colab-lab",
        "运行时状态与日志根目录",
        "logging_setup, vault_backup",
    ),
    (
        "COLAB_LAB_LOG_DIR",
        "path",
        "（跟随 COLAB_LAB_STATE/logs）",
        "日志目录（优先于 COLAB_LAB_STATE）",
        "logging_setup, admin_app, bridge_executor, colab_proxy",
    ),
    (
        "COLAB_LAB_LOG_LEVEL",
        "str",
        "INFO",
        "日志级别 DEBUG/INFO/WARNING/ERROR/CRITICAL",
        "logging_setup 及各入口",
    ),
    (
        "COLAB_LAB_LOG_MAX_BYTES",
        "int",
        "10485760",
        "单个日志文件上限（字节，至少 1024）",
        "logging_setup",
    ),
    ("COLAB_LAB_LOG_BACKUPS", "int", "10", "日志轮转保留份数（至少 1）", "logging_setup"),
    (
        "COLAB_LAB_LOG_CONSOLE",
        "bool",
        "（跟随 stderr 是否 tty）",
        "强制日志是否同时打到 stderr",
        "logging_setup",
    ),
    ("COLAB_LEASE_SESSION_MEM_MB", "int", "300", "每个 codeg 会话的内存预算（MiB）", "admin_app"),
    (
        "COLAB_LEASE_SUSPEND_TTL",
        "str",
        "2h",
        "断线会话冻结保活时长（Go duration；注入 -session-suspend-ttl）",
        "admin_app, executor_lease",
    ),
    (
        "ADMIN_PASS",
        "str",
        "（空：启动时要求 --password 或交互输入）",
        "管理员初始口令",
        "admin_app",
    ),
    (
        "COLAB_TOKEN",
        "str",
        "（空：走凭证库/文件）",
        "Colab OAuth access token（探测用）",
        "probe_assign",
    ),
    (
        "COLAB_LAB_BACKUP_REMOTE",
        "str",
        "colab-lab-backup:vault",
        "vault 备份的 rclone 远端",
        "vault_backup",
    ),
    ("RCLONE_BIN", "str", "rclone", "rclone 可执行文件路径", "vault_backup"),
    (
        "COLAB_LAB_DATA_DIR",
        "path",
        "（空：不同步业务数据）",
        "Drive Phase 2 业务数据快照的本地源目录",
        "drive_scheduler, admin_app",
    ),
    (
        "COLAB_LAB_DATA_REMOTE",
        "str",
        "gdrive:colab-lab-data",
        "业务数据快照的 rclone 远端根",
        "drive_scheduler, admin_app",
    ),
    (
        "COLAB_LEASE_PROBE_INTERVAL_S",
        "float",
        "60.0",
        "active 租约探活间隔（秒，至少 1）",
        "executor_lease",
    ),
    (
        "COLAB_LEASE_PROBE_FAIL_LIMIT",
        "int",
        "4",
        "探活连续失败多少次后完整恢复/判 lost（至少 1）",
        "executor_lease",
    ),
    (
        "COLAB_LEASE_PROBE_DEGRADED_AT",
        "int",
        "2",
        "探活失败多少次标记 degraded（至少 1，不大于 FAIL_LIMIT）",
        "executor_lease",
    ),
    ("COLAB_LEASE_PROBE_TIMEOUT_S", "int", "30", "单次探活超时（秒，至少 1）", "executor_lease"),
    (
        "COLAB_LEASE_EXECUTOR_PROFILE",
        "str",
        "",
        "执行端装载 profile（空=executor.yaml 的 default_profile）",
        "admin_app, executor_lease",
    ),
    (
        "COLAB_LEASE_EXECUTOR_CONFIG",
        "path",
        "",
        "运行时 executor.yaml 路径（空=配置目录优先，再回退镜像 /app/executor.yaml）",
        "admin_app, executor_lease",
    ),
    (
        "COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY",
        "int",
        "0",
        "Kaggle 每账号每日启动上限（0=不限制，由短线熔断器保护）",
        "kaggle_lease",
    ),
    (
        "COLAB_LAB_SUPPLY_STATE_FILE",
        "path",
        "",
        "补货策略/熔断状态文件（空=状态目录 supply-state.json）",
        "supply_policy",
    ),
    (
        "COLAB_LAB_SUPPLY_SHADOW_FILE",
        "path",
        "",
        "补货 shadow 决策日志（空=状态目录 supply-shadow.jsonl）",
        "supply_policy",
    ),
]

DEFAULT_CONFIG_DIR = Path.home() / ".config" / "colab-lab"
DEFAULT_STATE_DIR = Path.home() / ".local" / "state" / "colab-lab"
DEFAULT_LOG_MAX_BYTES = 10 * 1024**2
DEFAULT_LOG_BACKUPS = 10
DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_BACKUP_REMOTE = "colab-lab-backup:vault"
DEFAULT_DATA_REMOTE = "gdrive:colab-lab-data"


def env_str(name: str, default: str | None = None) -> str | None:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return raw


def env_int(name: str, default: int, *, min: int | None = None, max: int | None = None) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} 必须是整数，收到 {raw!r}") from None
    if min is not None and value < min:
        raise ValueError(f"{name} 不能小于 {min}，收到 {value}")
    if max is not None and value > max:
        raise ValueError(f"{name} 不能大于 {max}，收到 {value}")
    return value


def env_float(
    name: str, default: float, *, min: float | None = None, max: float | None = None
) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{name} 必须是数字，收到 {raw!r}") from None
    if min is not None and value < min:
        raise ValueError(f"{name} 不能小于 {min}，收到 {value}")
    if max is not None and value > max:
        raise ValueError(f"{name} 不能大于 {max}，收到 {value}")
    return value


def env_bool(name: str, default: bool | None = None) -> bool | None:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off", "")


def env_path(name: str, default: Path) -> Path:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return Path(raw).expanduser()


def config_dir() -> Path:
    return env_path("COLAB_LAB_CONFIG", DEFAULT_CONFIG_DIR)


def state_dir() -> Path:
    return env_path("COLAB_LAB_STATE", DEFAULT_STATE_DIR)


def log_dir() -> Path | None:
    raw = os.environ.get("COLAB_LAB_LOG_DIR")
    return Path(raw).expanduser() if raw else None


def log_level_name() -> str | None:
    raw = os.environ.get("COLAB_LAB_LOG_LEVEL")
    return raw.upper() if raw else None


def log_max_bytes() -> int:
    return env_int("COLAB_LAB_LOG_MAX_BYTES", DEFAULT_LOG_MAX_BYTES, min=1)


def log_backups() -> int:
    return env_int("COLAB_LAB_LOG_BACKUPS", DEFAULT_LOG_BACKUPS, min=1)


def log_console() -> bool | None:
    return env_bool("COLAB_LAB_LOG_CONSOLE")


def lease_session_mem_mb() -> int:
    return env_int("COLAB_LEASE_SESSION_MEM_MB", 300, min=1)


def lease_suspend_ttl() -> str:
    """执行端冻结保活时长（Go duration）。默认 2h，过夜停放少走冷恢复。"""
    return env_str("COLAB_LEASE_SUSPEND_TTL", "2h") or "2h"


def admin_password() -> str | None:
    return env_str("ADMIN_PASS")


def colab_token() -> str | None:
    return env_str("COLAB_TOKEN")


def backup_remote() -> str:
    return env_str("COLAB_LAB_BACKUP_REMOTE", DEFAULT_BACKUP_REMOTE) or DEFAULT_BACKUP_REMOTE


def rclone_bin() -> str:
    return env_str("RCLONE_BIN", "rclone") or "rclone"


def data_dir() -> Path | None:
    """业务数据快照源目录；未配置返回 None（T1/手动只跑 vault 备份）。"""
    raw = env_str("COLAB_LAB_DATA_DIR")
    return Path(raw).expanduser() if raw else None


def data_remote() -> str:
    return env_str("COLAB_LAB_DATA_REMOTE", DEFAULT_DATA_REMOTE) or DEFAULT_DATA_REMOTE


def probe_interval_s() -> float:
    return env_float("COLAB_LEASE_PROBE_INTERVAL_S", 60.0, min=1.0)


def probe_fail_limit() -> int:
    return env_int("COLAB_LEASE_PROBE_FAIL_LIMIT", 4, min=1)


def probe_degraded_at() -> int:
    return env_int("COLAB_LEASE_PROBE_DEGRADED_AT", 2, min=1)


def kernel_dead_retire_after() -> int:
    """连续明确 kernel 不存在失败达到该次数才退休租约。

    默认与探活 degraded 阈值（2）同口径；下限 2，确保单次 404/瞬时错误
    绝不触发退休。心跳与 OKX sweep 共享同一个连续失败计数。
    """
    return env_int("COLAB_LEASE_KERNEL_DEAD_RETIRE_AFTER", probe_degraded_at(), min=2)


def probe_timeout_s() -> int:
    return env_int("COLAB_LEASE_PROBE_TIMEOUT_S", 30, min=1)


def lease_executor_profile() -> str:
    """执行端 profile；空字符串表示使用 executor.yaml 的 default_profile。"""
    return env_str("COLAB_LEASE_EXECUTOR_PROFILE", "") or ""


def lease_executor_config() -> str:
    """运行时 executor.yaml 路径；空字符串表示按配置目录 > 镜像内优先级自动选择。"""
    return env_str("COLAB_LEASE_EXECUTOR_CONFIG", "") or ""


def execute_heartbeat_enabled() -> bool:
    """monitor 的 execute_code 心跳开关（默认开）。"""
    return bool(env_bool("COLAB_LEASE_EXECUTE_HEARTBEAT", True))


def execute_heartbeat_interval_s() -> float:
    """execute_code 心跳间隔（秒）：默认 600s，覆盖上游 ~20min idle 回收窗。

    A/B 开关：``COLAB_LEASE_EXECUTE_HEARTBEAT_INTERVAL_S=180`` 为 3min 激进
    组，默认 600s 为对照。2026-12-13 现场 61min 成对死亡时每寿命只有 5–6
    次心跳（600s 间隔的数学结果，不是心跳没跑）；在拿到 ≥3 条/组、连续 3
    条 >3h 之前不改默认值。小于 30s 的值会被 env_float 直接拒绝启动。
    """
    return env_float("COLAB_LEASE_EXECUTE_HEARTBEAT_INTERVAL_S", 600.0, min=30.0)


def execute_heartbeat_timeout_s() -> int:
    """心跳 cell 的 execute_code 超时（秒）：kernel 忙时排队超过即放弃本轮。"""
    return env_int("COLAB_LEASE_EXECUTE_HEARTBEAT_TIMEOUT_S", 60, min=5)


def kaggle_max_starts_per_day() -> int:
    """Kaggle 每账号每日启动上限；0=不限制（默认），由短线熔断器接管。"""
    return env_int("COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY", 0, min=0)


def supply_state_file() -> Path | None:
    raw = env_str("COLAB_LAB_SUPPLY_STATE_FILE")
    return Path(raw).expanduser() if raw else None


def supply_shadow_file() -> Path | None:
    raw = env_str("COLAB_LAB_SUPPLY_SHADOW_FILE")
    return Path(raw).expanduser() if raw else None
