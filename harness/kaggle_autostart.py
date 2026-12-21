#!/usr/bin/env python3
"""Kaggle 租约控制器自启看门狗（cron / keepalive 调用）。

背景（2026-12-17）：宿主机重启后 Colab 看门狗能恢复 admin/relay，但 Kaggle
租约控制器是裸进程、没有纳入任何自启编排；进程消失后 ``kaggle-lease.json``
一停就是十几小时，所有 Kaggle 槽位丢光。

本模块只做一件事：单次检查 + 必要时告警并拉起控制器。
  * 控制器进程缺失 -> ALERT + 拉起（不依赖租约是否过期）。
  * 控制器进程在但租约文件 mtime 超过 15 分钟未更新 -> ALERT + 回收重启。
  * 拉起失败/立刻又挂 -> 指数退避（默认 60/120/300/600/900s），避免每分钟
    重启风暴；恢复健康后重置退避计数。
  * 拉起命令不修改/关闭任何错峰参数（stagger），避免单账号 5 槽同秒提交；
    也不读取或打印任何 token 内容。
  * 状态文件只记录 pid/退避/告警时间等元数据，权限 0600。
  * 子进程 ``close_fds=True`` + ``start_new_session=True``：不继承 keepalive
    的 flock fd 9，也不会因启动它的 shell 退出而被杀。

生产自启机制：容器 entrypoint 以 ``--loop`` 常驻调用本脚本（推荐，重建容器
不丢）；宿主机 cron -> ``harness/keepalive.sh`` 是遗留/兼容路径。两者共用
``kaggle-autostart.lock`` 单实例锁，不会同时拉起两个控制器。
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence

HARNESS_DIR = Path(__file__).resolve().parent
DEFAULT_ROOT = HARNESS_DIR.parent
DEFAULT_LEASE_FILE = "~/.config/bridge/kaggle-lease.json"
DEFAULT_STATE_DIR = "~/.local/state/colab-lab"
STATE_FILE_NAME = "kaggle-autostart.json"
DEFAULT_INTERVAL_S = 60
DEFAULT_STALE_AFTER_S = 15 * 60
DEFAULT_ALERT_INTERVAL_S = 15 * 60
DEFAULT_BACKOFF_SCHEDULE_S: tuple[int, ...] = (60, 120, 300, 600, 900)


def is_controller_cmdline(argv: Sequence[str]) -> bool:
    """是否 Kaggle 租约控制器 ``... kaggle-lease run`` 进程。"""
    args = [str(a) for a in argv]
    if not args:
        return False
    # 直接脚本形态：python3 [opts] harness/kaggle_lease.py [opts] run ...
    for idx, arg in enumerate(args):
        if os.path.basename(arg) == "kaggle_lease.py" and "run" in args[idx + 1 :]:
            return True
    # 统一入口：python3 [opts] -m harness kaggle-lease [opts] run ...
    for idx, arg in enumerate(args):
        if arg == "kaggle-lease":
            before = args[:idx]
            after = args[idx + 1 :]
            if "harness" in before and "run" in after:
                return True
    return False


def scan_processes(proc_root: str | Path = "/proc") -> list[tuple[int, list[str]]]:
    """读取 /proc 里的进程号与 argv；无权限/进程消失的条目直接跳过。"""
    root = Path(proc_root)
    out: list[tuple[int, list[str]]] = []
    try:
        entries = list(root.iterdir())
    except OSError:
        return out
    self_pid = os.getpid()
    for entry in entries:
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == self_pid:
            continue
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if not raw:
            continue
        argv = [part.decode("utf-8", "replace") for part in raw.split(b"\0") if part]
        if argv:
            out.append((pid, argv))
    return out


def find_controllers(
    processes: Iterable[Any] | None = None,
    *,
    proc_root: str | Path = "/proc",
) -> list[tuple[int, list[str]]]:
    """返回匹配到的控制器进程 ``(pid, argv)`` 列表。"""
    items: Iterable[Any]
    items = scan_processes(proc_root) if processes is None else processes
    found: list[tuple[int, list[str]]] = []
    for item in items:
        if (
            isinstance(item, tuple)
            and len(item) == 2
            and isinstance(item[0], int)
            and isinstance(item[1], (list, tuple))
        ):
            pid, argv = item[0], [str(x) for x in item[1]]
        else:
            pid, argv = 0, [str(x) for x in item]
        if is_controller_cmdline(argv):
            found.append((int(pid), argv))
    return found


def inspect_lease(
    lease_file: str | Path,
    *,
    now: float | None = None,
    stale_after_s: int = DEFAULT_STALE_AFTER_S,
) -> dict[str, Any]:
    """以 kaggle-lease.json 的 mtime 判断新鲜度（缺失/不可读也算陈旧）。"""
    now_v = time.time() if now is None else float(now)
    path = Path(lease_file).expanduser()
    try:
        st = path.stat()
    except FileNotFoundError:
        return {
            "path": str(path),
            "exists": False,
            "age_s": None,
            "stale": True,
            "reason": "missing",
            "threshold_s": int(stale_after_s),
        }
    except OSError as exc:
        return {
            "path": str(path),
            "exists": False,
            "age_s": None,
            "stale": True,
            "reason": f"unreadable:{type(exc).__name__}",
            "threshold_s": int(stale_after_s),
        }
    age_s = max(0.0, now_v - float(st.st_mtime))
    stale = age_s > float(stale_after_s)
    return {
        "path": str(path),
        "exists": True,
        "age_s": age_s,
        "stale": stale,
        "reason": "stale" if stale else "fresh",
        "threshold_s": int(stale_after_s),
    }


def _default_state_dir() -> Path:
    raw = os.environ.get("COLAB_LAB_STATE", "")
    return Path(raw or DEFAULT_STATE_DIR).expanduser()


def controller_command(
    root: str | Path = DEFAULT_ROOT,
    *,
    interval_s: int = DEFAULT_INTERVAL_S,
    accounts_file: str | Path | None = None,
    lease_file: str | Path = DEFAULT_LEASE_FILE,
    state_dir: str | Path | None = None,
) -> list[str]:
    """构造控制器命令；不添加任何关闭错峰/强推的参数。

    显式传 ``--lease-file``/``--state-dir``：看门狗检查的租约/状态文件必须与
    控制器读写的是同一份，否则自定义路径下看门狗会盯错文件（verify5-F）。
    """
    del root  # cwd 由 spawn 设置；保留参数便于调用方对称
    py = sys.executable or "python3"
    cmd = [py, "-u", "-m", "harness", "kaggle-lease"]
    if accounts_file:
        cmd.extend(["--config", str(Path(accounts_file).expanduser())])
    cmd.extend(["--lease-file", str(Path(lease_file).expanduser())])
    state_path = Path(state_dir).expanduser() if state_dir else _default_state_dir()
    cmd.extend(["--state-dir", str(state_path)])
    cmd.extend(["run", "--interval", str(int(interval_s))])
    return cmd


def _load_state(path: Path) -> dict[str, Any]:
    default: dict[str, Any] = {
        "version": 1,
        "launch_streak": 0,
        "last_launch_at": 0.0,
        "last_pid": 0,
        "last_action": "",
        "last_alert_at": 0.0,
        "last_alert_kind": "",
    }
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError, TypeError):
        return default
    if not isinstance(data, dict):
        return default
    out = dict(default)
    out.update(data)
    try:
        out["launch_streak"] = max(0, int(out.get("launch_streak", 0) or 0))
    except (TypeError, ValueError):
        out["launch_streak"] = 0
    for key in ("last_launch_at", "last_alert_at"):
        try:
            out[key] = float(out.get(key, 0.0) or 0.0)
        except (TypeError, ValueError):
            out[key] = 0.0
    try:
        out["last_pid"] = int(out.get("last_pid", 0) or 0)
    except (TypeError, ValueError):
        out["last_pid"] = 0
    return out


def _save_state(path: Path, state: Mapping[str, Any]) -> bool:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
        tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(dict(state), fh, ensure_ascii=False, sort_keys=True)
                fh.write("\n")
            os.replace(tmp, path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        return True
    except OSError:
        return False


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _terminate_pid(
    pid: int,
    *,
    grace_s: float = 5.0,
    kill_fn: Callable[[int, int], None] = os.kill,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    """先 SIGTERM 等待，超时再 SIGKILL；确认退出才返回 True。"""
    try:
        kill_fn(pid, signal.SIGTERM)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    deadline = time.monotonic() + max(0.0, grace_s)
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        sleep_fn(0.2)
    try:
        kill_fn(pid, signal.SIGKILL)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        sleep_fn(0.1)
    return not _pid_alive(pid)


def _spawn_controller(
    cmd: Sequence[str],
    *,
    cwd: str,
    log_path: str,
    env: Mapping[str, str],
) -> int:
    """脱离当前会话启动控制器；stdout/stderr 追加到权限 0600 的日志。"""
    logp = Path(log_path).expanduser()
    logp.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(logp.parent, 0o700)
    except OSError:
        pass
    fd = os.open(logp, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.chmod(logp, 0o600)
    except OSError:
        pass
    with os.fdopen(fd, "ab") as log_fh:
        proc = subprocess.Popen(
            list(cmd),
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
        )
    return int(proc.pid)


def run_once(
    *,
    lease_file: str | Path = DEFAULT_LEASE_FILE,
    state_dir: str | Path | None = None,
    root: str | Path = DEFAULT_ROOT,
    log_path: str | Path | None = None,
    now: float | None = None,
    stale_after_s: int = DEFAULT_STALE_AFTER_S,
    backoff_schedule_s: Sequence[int] = DEFAULT_BACKOFF_SCHEDULE_S,
    interval_s: int = DEFAULT_INTERVAL_S,
    alert_interval_s: int = DEFAULT_ALERT_INTERVAL_S,
    processes: Iterable[Any] | None = None,
    proc_root: str | Path = "/proc",
    spawn: Callable[..., int] | None = None,
    terminate: Callable[..., bool] | None = None,
    accounts_file: str | Path | None = None,
    dry_run: bool = False,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """执行一次检查；返回结构化结果（tests/CLI --json 复用）。"""
    now_v = time.time() if now is None else float(now)
    root_path = Path(root).expanduser().resolve()
    lease_path = Path(lease_file).expanduser()
    state_dir_path = Path(state_dir).expanduser() if state_dir else _default_state_dir()
    guard_state_path = state_dir_path / STATE_FILE_NAME
    log_path_v = (
        Path(log_path).expanduser()
        if log_path
        else state_dir_path / "logs" / "kaggle-controller.log"
    )
    schedule = tuple(max(1, int(x)) for x in backoff_schedule_s) or (
        DEFAULT_BACKOFF_SCHEDULE_S
    )

    controllers = find_controllers(processes, proc_root=proc_root)
    pids = sorted({pid for pid, _ in controllers if pid > 0})
    controller_alive = bool(controllers)
    lease = inspect_lease(lease_path, now=now_v, stale_after_s=stale_after_s)
    state = _load_state(guard_state_path)
    alerts: list[str] = []
    messages: list[str] = []

    def result(action: str, **extra: Any) -> dict[str, Any]:
        out: dict[str, Any] = {
            "action": action,
            "controller_alive": controller_alive,
            "controller_pids": pids,
            "lease": lease,
            "alerts": list(alerts),
            "messages": list(messages),
            "state_file": str(guard_state_path),
            "retry_in_s": None,
            "spawned_pid": None,
        }
        out.update(extra)
        return out

    def emit_alert(kind: str, action: str, **extra: Any) -> bool:
        """按告警抑制窗口输出 ALERT，并更新 state 里的告警时间。"""
        last_kind = str(state.get("last_alert_kind", ""))
        last_at = float(state.get("last_alert_at", 0.0) or 0.0)
        suppress = alert_interval_s > 0 and kind == last_kind and (now_v - last_at) < alert_interval_s
        if suppress:
            return False
        ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_v))
        parts = [
            f"[kaggle-autostart {ts}] ALERT {kind}",
            f"action={action}",
            f"controller_pids={','.join(str(p) for p in pids) or 'none'}",
            f"lease={lease['reason']}",
        ]
        if lease.get("age_s") is not None:
            parts.append(f"lease_age_s={int(lease['age_s'])}")
        parts.append(f"threshold_s={int(stale_after_s)}")
        parts.append(f"streak={int(state.get('launch_streak', 0) or 0)}")
        for key, value in extra.items():
            parts.append(f"{key}={value}")
        line = " ".join(parts)
        alerts.append(line)
        print(line, file=sys.stderr, flush=True)
        state["last_alert_at"] = now_v
        state["last_alert_kind"] = kind
        return True

    # 健康：控制器在 + 租约新鲜（<=15min）→ 清退避计数，无动作无日志噪声。
    if controller_alive and not lease["stale"]:
        if int(state.get("launch_streak", 0) or 0) != 0 or state.get("last_action") != "healthy":
            state["launch_streak"] = 0
            state["last_action"] = "healthy"
            if not dry_run:
                _save_state(guard_state_path, state)
        return result("none")

    kinds: list[str] = []
    if not controller_alive:
        kinds.append("controller_missing")
    if lease["stale"]:
        kinds.append("lease_stale")
    alert_kind = ",".join(kinds) or "unhealthy"

    streak = int(state.get("launch_streak", 0) or 0)
    last_launch_at = float(state.get("last_launch_at", 0.0) or 0.0)
    retry_in_s: float | None = None
    if streak > 0 and last_launch_at > 0:
        delay = schedule[min(streak - 1, len(schedule) - 1)]
        due_at = last_launch_at + float(delay)
        if now_v < due_at:
            retry_in_s = max(0.0, due_at - now_v)
            emitted = emit_alert(
                alert_kind,
                "backoff",
                retry_in_s=int(round(retry_in_s)),
            )
            if emitted and not dry_run:
                _save_state(guard_state_path, state)
            return result("backoff", retry_in_s=retry_in_s)

    if dry_run:
        action = "would_recycle" if controller_alive and lease["stale"] else "would_launch"
        emit_alert(alert_kind, action)
        return result(action)

    recycled = False
    if controller_alive and lease["stale"]:
        term_fn = terminate or _terminate_pid
        all_dead = True
        for pid in pids:
            if pid <= 0 or not bool(term_fn(pid)):
                all_dead = False
                break
        if not all_dead:
            state["last_action"] = "terminate_failed"
            emit_alert(alert_kind, "terminate_failed")
            _save_state(guard_state_path, state)
            messages.append(
                f"[kaggle-autostart] terminate_failed pids={pids} action=terminate_failed"
            )
            return result("terminate_failed")
        recycled = True

    action = "recycled" if recycled else "launched"
    cmd = controller_command(
        root_path,
        interval_s=interval_s,
        accounts_file=accounts_file,
        lease_file=lease_path,
        state_dir=state_dir_path,
    )
    child_env = dict(os.environ if env is None else env)
    spawn_fn = spawn or _spawn_controller
    try:
        child_pid = int(spawn_fn(cmd, cwd=str(root_path), log_path=str(log_path_v), env=child_env))
    except Exception as exc:  # noqa: BLE001 - 拉起失败要告警并退避，不能打崩 keepalive
        state["launch_streak"] = streak + 1
        state["last_launch_at"] = now_v
        state["last_action"] = "spawn_failed"
        emit_alert(alert_kind, "spawn_failed", error=type(exc).__name__)
        _save_state(guard_state_path, state)
        line = f"[kaggle-autostart] spawn_failed error={type(exc).__name__}"
        messages.append(line)
        print(line, file=sys.stderr, flush=True)
        return result(
            "spawn_failed",
            retry_in_s=float(schedule[min(streak, len(schedule) - 1)]),
        )

    new_streak = streak + 1
    state["launch_streak"] = new_streak
    state["last_launch_at"] = now_v
    state["last_pid"] = child_pid
    state["last_action"] = action
    emit_alert(alert_kind, action, child_pid=child_pid)
    _save_state(guard_state_path, state)
    line = (
        f"[kaggle-autostart] action={action} child_pid={child_pid} "
        f"lease_reason={lease['reason']} streak={new_streak}"
    )
    messages.append(line)
    print(line, file=sys.stderr, flush=True)
    return result(
        action,
        spawned_pid=child_pid,
        retry_in_s=float(schedule[min(new_streak - 1, len(schedule) - 1)]),
    )


def _acquire_state_lock(state_dir: str | Path) -> int | None:
    """单实例锁：容器 loop 与宿主机 cron 同时调用时只允许一个真正检查。

    flock 跟着打开的 fd 走；返回 fd 由调用方持有到进程/本轮结束。拿不到锁
    （已有实例在跑）返回 None，调用方安静跳过而不是再拉起一个控制器。
    """
    path = Path(state_dir).expanduser() / "kaggle-autostart.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


def run_loop(
    *,
    run: Callable[[], int],
    sleep: Callable[[float], None] = time.sleep,
    interval_s: float = float(DEFAULT_INTERVAL_S),
    iterations: int | None = None,
) -> int:
    """周期性执行 ``run``（容器 entrypoint 用），返回最后一轮 rc。

    ``iterations`` 仅供测试注入；生产为 None 表示一直跑到容器退出。每次
    调用之间固定 sleep，但不会修改任何错峰参数。
    """
    done = 0
    last_rc = 0
    while iterations is None or done < iterations:
        last_rc = int(run())
        done += 1
        if iterations is not None and done >= iterations:
            break
        sleep(max(1.0, float(interval_s)))
    return last_rc


def _parse_backoff(raw: str) -> tuple[int, ...]:
    vals: list[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        value = int(part)
        if value <= 0:
            raise argparse.ArgumentTypeError("backoff values must be > 0")
        vals.append(value)
    if not vals:
        raise argparse.ArgumentTypeError("backoff schedule must not be empty")
    return tuple(vals)


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="kaggle_autostart",
        description="Kaggle lease controller autostart/staleness watchdog (cron safe)",
    )
    p.add_argument(
        "--lease-file",
        default=os.environ.get("KAGGLE_LEASE_FILE") or DEFAULT_LEASE_FILE,
        help="kaggle-lease.json path (mtime freshness, default ~/.config/bridge/kaggle-lease.json)",
    )
    p.add_argument(
        "--state-dir",
        default=None,
        help="state dir (default $COLAB_LAB_STATE or ~/.local/state/colab-lab)",
    )
    p.add_argument("--root", default=str(DEFAULT_ROOT), help="repo root (controller cwd)")
    p.add_argument(
        "--log",
        default=None,
        help="controller stdout/stderr log path (default <state-dir>/logs/kaggle-controller.log)",
    )
    p.add_argument("--interval", type=int, default=DEFAULT_INTERVAL_S)
    p.add_argument("--stale-after", type=int, default=DEFAULT_STALE_AFTER_S)
    p.add_argument("--alert-interval", type=int, default=DEFAULT_ALERT_INTERVAL_S)
    p.add_argument(
        "--backoff",
        type=_parse_backoff,
        default=DEFAULT_BACKOFF_SCHEDULE_S,
        help="comma-separated backoff seconds (default 60,120,300,600,900)",
    )
    p.add_argument(
        "--accounts-file",
        default=os.environ.get("KAGGLE_ACCOUNTS_FILE") or None,
        help="optional explicit kaggle-accounts.json (default: controller's own default)",
    )
    p.add_argument("--proc-root", default="/proc")
    p.add_argument("--now", type=float, default=None, help="override clock (tests)")
    p.add_argument("--dry-run", action="store_true", help="inspect/alert only; do not spawn/kill")
    p.add_argument("--json", action="store_true", help="emit structured result JSON to stdout")
    p.add_argument(
        "--loop",
        action="store_true",
        help="keep checking every --interval seconds (container entrypoint)",
    )
    p.add_argument(
        "--loop-iterations",
        type=int,
        default=0,
        help=argparse.SUPPRESS,
    )
    return p


def _run_from_args(args: argparse.Namespace) -> int:
    state_dir = args.state_dir or str(_default_state_dir())
    log_path = args.log or str(Path(state_dir).expanduser() / "logs" / "kaggle-controller.log")
    try:
        res = run_once(
            lease_file=args.lease_file,
            state_dir=state_dir,
            root=args.root,
            log_path=log_path,
            now=args.now,
            stale_after_s=args.stale_after,
            backoff_schedule_s=args.backoff,
            interval_s=args.interval,
            alert_interval_s=args.alert_interval,
            proc_root=args.proc_root,
            accounts_file=args.accounts_file,
            dry_run=args.dry_run,
        )
    except Exception as exc:  # noqa: BLE001 - keepalive 需要看到明确失败而非 traceback 洪水
        print(
            f"[kaggle-autostart] ERROR {type(exc).__name__}: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return 2
    if args.json:
        print(json.dumps(res, ensure_ascii=False, sort_keys=True))
    if res.get("action") in ("spawn_failed", "terminate_failed"):
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    state_dir = args.state_dir or str(_default_state_dir())
    lock_fd = _acquire_state_lock(state_dir)
    if lock_fd is None:
        print(
            "[kaggle-autostart] another instance holds the lock; skip",
            file=sys.stderr,
            flush=True,
        )
        return 0
    try:
        if not args.loop:
            return _run_from_args(args)
        return run_loop(
            run=lambda: _run_from_args(args),
            interval_s=float(args.interval),
            iterations=args.loop_iterations or None,
        )
    finally:
        os.close(lock_fd)


if __name__ == "__main__":
    raise SystemExit(main())
