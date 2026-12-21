#!/usr/bin/env python3
"""Kaggle 控制器自启看门狗：缺失/陈旧 >15min 告警+拉起、退避、不削弱错峰。

全部离线：不启动真实控制器、不读 token、不写真实状态目录。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import kaggle_autostart as ka  # noqa: E402
import kaggle_lease as kl  # noqa: E402

NOW = 1_800_000_000.0
ALIVE_CMD = ["python3", "-u", "-m", "harness", "kaggle-lease", "run", "--interval", "60"]


def _lease(tmp_path: Path, age_s: float, *, now: float = NOW) -> Path:
    path = tmp_path / "kaggle-lease.json"
    path.write_text(json.dumps({"version": 1, "updated": int(now - age_s), "leases": []}))
    os.utime(path, (now - age_s, now - age_s))
    return path


def _run(tmp_path: Path, *, lease_path: Path, processes, now: float = NOW, **kw):
    calls: dict = {"spawn": [], "terminate": []}

    def spawn(cmd, *, cwd, log_path, env):
        calls["spawn"].append(
            {"cmd": list(cmd), "cwd": str(cwd), "log_path": str(log_path), "env": dict(env)}
        )
        return 42424

    def terminate(pid, **kwargs):
        calls["terminate"].append(pid)
        return True

    result = ka.run_once(
        lease_file=str(lease_path),
        state_dir=str(tmp_path / "state"),
        root=str(ROOT),
        log_path=str(tmp_path / "logs" / "kaggle-controller.log"),
        now=now,
        processes=list(processes),
        spawn=spawn,
        terminate=terminate,
        **kw,
    )
    return result, calls


def test_missing_controller_with_stale_lease_alerts_and_launches(tmp_path):
    """FAIL_TO_PASS：无控制器进程 + kaggle.json 陈旧 >15min → 告警并拉起。"""
    lease = _lease(tmp_path, 20 * 60)
    result, calls = _run(tmp_path, lease_path=lease, processes=[])

    assert result["controller_alive"] is False
    assert result["lease"]["stale"] is True
    assert result["action"] == "launched"
    assert len(calls["spawn"]) == 1
    spawned = calls["spawn"][0]
    assert Path(spawned["cmd"][0]).name.startswith("python")
    # 精确命令形态：python -u -m harness kaggle-lease \
    #   --lease-file <看门狗同一份> --state-dir <同一目录> run --interval 60
    cmd = spawned["cmd"]
    assert cmd[1:5] == ["-u", "-m", "harness", "kaggle-lease"]
    assert cmd[-3:] == ["run", "--interval", "60"]
    assert cmd[cmd.index("--lease-file") + 1] == str(lease)
    assert cmd[cmd.index("--state-dir") + 1] == str(tmp_path / "state")
    assert Path(spawned["cwd"]).resolve() == ROOT.resolve()
    alert = "\n".join(result["alerts"])
    assert "ALERT" in alert
    assert "stale" in alert
    assert "1200" in alert or "20" in alert
    assert "controller_missing" in alert
    # 不读/不打印任何凭据，也不向子进程注入关闭错峰的开关
    assert "KAGGLE_KEY" not in alert
    assert "KAGGLE_STAGGER" not in spawned["env"]
    assert "KAGGLE_STAGGER_COLD_START_BATCH" not in spawned["env"]


def test_controller_killed_sequence_auto_restarts(tmp_path):
    """模拟控制器被杀：前一 tick 健康无动作，进程消失后下一 tick 自动拉起。"""
    lease = _lease(tmp_path, 30)
    r0, c0 = _run(tmp_path, lease_path=lease, processes=[(4321, ALIVE_CMD)])
    assert r0["action"] == "none"
    assert c0["spawn"] == []

    r1, c1 = _run(tmp_path, lease_path=lease, processes=[], now=NOW + 2)
    assert r1["controller_alive"] is False
    assert r1["action"] == "launched"
    assert len(c1["spawn"]) == 1
    assert any("controller_missing" in line for line in r1["alerts"])


def test_stale_threshold_is_strictly_greater_than_15min(tmp_path):
    edge = _lease(tmp_path, 15 * 60)
    assert ka.inspect_lease(edge, now=NOW)["stale"] is False
    older = _lease(tmp_path, 15 * 60 + 1)
    assert ka.inspect_lease(older, now=NOW)["stale"] is True


def test_missing_controller_fresh_lease_still_alerts_and_launches(tmp_path):
    lease = _lease(tmp_path, 60)
    result, calls = _run(tmp_path, lease_path=lease, processes=[])

    assert result["lease"]["stale"] is False
    assert result["action"] == "launched"
    assert len(calls["spawn"]) == 1
    assert any("controller_missing" in line for line in result["alerts"])


def test_alive_controller_fresh_lease_is_noop(tmp_path):
    lease = _lease(tmp_path, 30)
    result, calls = _run(tmp_path, lease_path=lease, processes=[(4321, ALIVE_CMD)])

    assert result["controller_alive"] is True
    assert result["action"] == "none"
    assert calls["spawn"] == []
    assert calls["terminate"] == []
    assert result["alerts"] == []


def test_alive_controller_stale_lease_alerts_and_recycles(tmp_path):
    lease = _lease(tmp_path, 16 * 60)
    result, calls = _run(tmp_path, lease_path=lease, processes=[(4321, ALIVE_CMD)])

    assert result["controller_alive"] is True
    assert result["lease"]["stale"] is True
    assert result["action"] == "recycled"
    assert calls["terminate"] == [4321]
    assert len(calls["spawn"]) == 1
    assert any("lease_stale" in line for line in result["alerts"])


def test_stale_controller_terminate_failure_never_spawns_duplicate(tmp_path):
    lease = _lease(tmp_path, 20 * 60)
    calls: dict = {"spawn": [], "terminate": []}

    def spawn(cmd, *, cwd, log_path, env):
        calls["spawn"].append(cmd)
        return 555

    def terminate(pid, **kwargs):
        calls["terminate"].append(pid)
        return False

    result = ka.run_once(
        lease_file=str(lease),
        state_dir=str(tmp_path / "state"),
        root=str(ROOT),
        log_path=str(tmp_path / "logs" / "kaggle-controller.log"),
        now=NOW,
        processes=[(4321, ALIVE_CMD)],
        spawn=spawn,
        terminate=terminate,
    )
    assert result["action"] == "terminate_failed"
    assert calls["terminate"] == [4321]
    assert calls["spawn"] == []
    assert any("terminate_failed" in line for line in result["alerts"])


def test_backoff_prevents_restart_storm_and_then_allows(tmp_path):
    lease = _lease(tmp_path, 20 * 60)
    result0, calls0 = _run(tmp_path, lease_path=lease, processes=[])
    assert result0["action"] == "launched"
    assert len(calls0["spawn"]) == 1

    # 10s 后：仍在 60s 首档退避内
    result1, calls1 = _run(
        tmp_path, lease_path=lease, processes=[], now=NOW + 10, alert_interval_s=0
    )
    assert result1["action"] == "backoff"
    assert calls1["spawn"] == []
    assert result1["retry_in_s"] == pytest.approx(50)

    # 60s 后：第二次拉起，下一档退避 = 120s
    result2, calls2 = _run(tmp_path, lease_path=lease, processes=[], now=NOW + 61)
    assert result2["action"] == "launched"
    assert len(calls2["spawn"]) == 1

    result3, calls3 = _run(
        tmp_path, lease_path=lease, processes=[], now=NOW + 61 + 60, alert_interval_s=0
    )
    assert result3["action"] == "backoff"
    assert calls3["spawn"] == []
    assert result3["retry_in_s"] == pytest.approx(60)

    result4, calls4 = _run(tmp_path, lease_path=lease, processes=[], now=NOW + 61 + 121)
    assert result4["action"] == "launched"
    assert len(calls4["spawn"]) == 1


def test_healthy_tick_resets_backoff_streak(tmp_path):
    lease = _lease(tmp_path, 20 * 60)
    _run(tmp_path, lease_path=lease, processes=[])
    state_path = tmp_path / "state" / "kaggle-autostart.json"
    assert json.loads(state_path.read_text())["launch_streak"] >= 1

    fresh = _lease(tmp_path, 30, now=NOW + 5)
    _run(tmp_path, lease_path=fresh, processes=[(4321, ALIVE_CMD)], now=NOW + 5)
    assert json.loads(state_path.read_text())["launch_streak"] == 0


def test_missing_lease_counts_as_stale(tmp_path):
    lease = tmp_path / "does-not-exist.json"
    result, calls = _run(tmp_path, lease_path=lease, processes=[])
    assert result["lease"]["exists"] is False
    assert result["lease"]["stale"] is True
    assert result["action"] == "launched"
    assert not calls["terminate"]


def test_process_matcher_handles_module_and_script_forms_only_run():
    assert ka.is_controller_cmdline(ALIVE_CMD)
    assert ka.is_controller_cmdline(["python3", "/x/harness/kaggle_lease.py", "run"])
    assert ka.is_controller_cmdline(
        ["python3", "-u", "/x/harness/kaggle_lease.py", "run", "--interval", "60"]
    )
    assert not ka.is_controller_cmdline(
        ["python3", "-u", "-m", "harness", "kaggle-lease", "status"]
    )
    assert not ka.is_controller_cmdline(["python3", "-m", "harness", "kaggle-lease", "tick"])
    assert not ka.is_controller_cmdline(["python3", "/x/harness/kaggle_autostart.py"])
    assert not ka.is_controller_cmdline(["grep", "kaggle-lease", "run"])
    assert not ka.is_controller_cmdline(["bash", "harness/keepalive.sh"])


def test_stagger_defaults_not_regressed_for_single_account_five_slots():
    cfg = kl.KaggleLeaseConfig()
    assert cfg.stagger_enabled is True
    assert cfg.stagger_cold_start_batch is False
    assert cfg.stagger_min_push_gap_s == 4 * 3600
    assert kl.DEFAULT_STAGGER_MIN_PUSH_GAP_S == 4 * 3600
    assert kl.DEFAULT_STAGGER_ENABLED is True
    assert kl.DEFAULT_STAGGER_COLD_START_BATCH is False


def test_keepalive_wires_kaggle_autostart_guard():
    text = (ROOT / "harness" / "keepalive.sh").read_text()
    assert "kaggle_autostart.py" in text
    assert "kaggle-lease.json" in text
    assert "kaggle-controller.log" in text
    # keepalive 的 cron lock fd 不能被常驻子进程继承
    guard_line = next(
        line for line in text.splitlines() if "kaggle_autostart.py" in line
    )
    assert "9>&-" in guard_line or "9>&-" in text


def test_guard_cli_runs_without_spawning_on_healthy_fixture(tmp_path):
    lease = _lease(tmp_path, 30, now=NOW)
    # 用不存在的 proc-root 模拟无控制器，但用 CLI 只验参数/退出码；
    # 这里给一个健康进程列表不可通过 CLI 注入，故走 run_once 已验证。
    rc = ka.main(
        [
            "--lease-file",
            str(lease),
            "--state-dir",
            str(tmp_path / "state"),
            "--root",
            str(ROOT),
            "--log",
            str(tmp_path / "logs" / "kaggle-controller.log"),
            "--now",
            str(NOW),
            "--proc-root",
            str(tmp_path / "empty-proc"),
            "--dry-run",
        ]
    )
    assert rc == 0


def test_run_loop_repeats_until_iterations_and_sleeps_between_only():
    rcs = iter([0, 1, 2])
    runs: list[int] = []
    sleeps: list[float] = []

    def run() -> int:
        rc = next(rcs)
        runs.append(rc)
        return rc

    rc = ka.run_loop(run=run, sleep=sleeps.append, interval_s=60, iterations=3)

    assert rc == 2
    assert runs == [0, 1, 2]
    assert sleeps == [60.0, 60.0], "最后一轮后不再 sleep"


def test_main_loop_mode_delegates_without_touching_stagger(tmp_path, monkeypatch):
    seen: dict = {}

    def fake_loop(**kwargs):
        seen.update(kwargs)
        return 7

    monkeypatch.setattr(ka, "run_loop", fake_loop)
    monkeypatch.delenv("KAGGLE_STAGGER", raising=False)
    rc = ka.main(
        [
            "--loop",
            "--loop-iterations",
            "1",
            "--state-dir",
            str(tmp_path / "state"),
            "--lease-file",
            str(tmp_path / "kaggle-lease.json"),
            "--dry-run",
        ]
    )

    assert rc == 7
    assert seen["iterations"] == 1
    assert callable(seen["run"])
    assert "KAGGLE_STAGGER" not in os.environ


def test_entrypoint_wires_container_kaggle_autostart_loop():
    text = (ROOT / "docker" / "entrypoint.sh").read_text(encoding="utf-8")
    assert "kaggle-autostart --loop" in text
    assert "COLAB_LAB_KAGGLE_AUTOSTART" in text
    assert "kaggle-autostart.lock" not in text  # 锁在 Python loop 里，不在 shell 重复实现
    # 接线不得顺手关闭/修改错峰参数。
    assert "KAGGLE_STAGGER" not in text
    assert "KAGGLE_PUSH" not in text
