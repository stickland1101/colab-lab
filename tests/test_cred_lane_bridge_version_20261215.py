#!/usr/bin/env python3
"""Cred lane bridge 版本对齐 + updater/env 注入 + 启动前显式版本校验。"""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import acp_env  # noqa: E402
import admin_app as aa  # noqa: E402
import colab_templates as ct  # noqa: E402
import executor_lease as el  # noqa: E402
import gitcred_capability as gc  # noqa: E402


def _bootstrap_defs(monkeypatch, tmp_path: Path) -> dict:
    for key in (
        "BRIDGE_CRED_LANE_VERSION",
        "BRIDGE_CRED_REQUIRED_VERSION",
        "BRIDGE_CRED_BRIDGE_URL",
        "BRIDGE_CRED_BRIDGE_SHA256",
        "BRIDGE_ENV_PASSTHROUGH",
    ):
        monkeypatch.delenv(key, raising=False)
    cfg = el.LeaseConfig(
        bridge_install_path=str(tmp_path / "bridge"),
        log_path=str(tmp_path / "serve.log"),
        pid_path=str(tmp_path / "serve.pid"),
    )
    code = el.build_bootstrap(cfg, "relay-token", include_blocking_wait=False)
    defs = code.split("\nassert_cpu()\n", 1)[0]
    ns: dict = {"__name__": "bootstrap_version_fake"}
    exec(compile(defs, "<bootstrap-version-defs>", "exec"), ns)  # noqa: S102
    return ns


def test_acp_env_renders_bridge_updater_and_lane_version() -> None:
    sha = "a" * 64
    source = {
        "BRIDGE_CRED_DISPATCH": "on",
        "BRIDGE_CRED_BRIDGE_URL": "https://colab.example/dl/bridge/" + sha,
        "BRIDGE_CRED_BRIDGE_SHA256": sha,
        "BRIDGE_CRED_LANE_VERSION": "6e3c366",
        "BRIDGE_CRED_TOKEN": "cbt_must_not_render",
    }
    body = acp_env.render(
        {"ANTHROPIC_BASE_URL": "https://example.invalid"},
        source=source,
    ).decode()
    assert f"export BRIDGE_CRED_BRIDGE_URL='https://colab.example/dl/bridge/{sha}'" in body
    assert f"export BRIDGE_CRED_BRIDGE_SHA256='{sha}'" in body
    assert "export BRIDGE_CRED_LANE_VERSION='6e3c366'" in body
    assert "BRIDGE_CRED_TOKEN" not in body
    assert "cbt_must_not_render" not in body


def test_acp_env_explicit_clear_and_legacy_alias() -> None:
    env = acp_env.static_dispatch_env(
        {
            "BRIDGE_CRED_BRIDGE_URL": "",
            "BRIDGE_CRED_BRIDGE_SHA256": "",
            "BRIDGE_CRED_LANE_VERSION": "",
            "BRIDGE_CRED_REQUIRED_VERSION": "",
        }
    )
    for key in acp_env.BRIDGE_UPDATER_KEYS:
        assert env[key] == ""
    body = acp_env.render({"A": "1"}, source=env).decode()
    for key in acp_env.BRIDGE_UPDATER_KEYS:
        assert f"export {key}=''" in body

    legacy = acp_env.static_dispatch_env({"BRIDGE_CRED_REQUIRED_VERSION": "oldver"})
    assert legacy["BRIDGE_CRED_REQUIRED_VERSION"] == "oldver"
    assert legacy["BRIDGE_CRED_LANE_VERSION"] == "oldver"


def test_acp_env_rejects_non_http_or_credentialed_bridge_url() -> None:
    for bad in (
        "file:///etc/passwd",
        "https://user:pass@colab.example/bridge",
        "not-a-url",
    ):
        with pytest.raises(SystemExit):
            acp_env.static_dispatch_env({"BRIDGE_CRED_BRIDGE_URL": bad})


def test_acp_env_cli_clear_bridge_updater_flag(monkeypatch, tmp_path: Path, capsys) -> None:
    import cred

    vault_path = tmp_path / "vault.json"
    key_path = tmp_path / "master.key"
    out = tmp_path / "acp-remote.env"
    vault = cred.Vault.init(path=vault_path, key_path=key_path)
    vault.put("bridge/acp-remote", {"ANTHROPIC_BASE_URL": "https://example.invalid"})
    for key in acp_env.BRIDGE_UPDATER_KEYS:
        monkeypatch.delenv(key, raising=False)
    rc = acp_env.main(
        [
            "render",
            "--entry",
            "bridge/acp-remote",
            "--out",
            str(out),
            "--vault",
            str(vault_path),
            "--key-file",
            str(key_path),
            "--clear-bridge-updater",
        ]
    )
    assert rc == 0
    body = out.read_text()
    for key in acp_env.BRIDGE_UPDATER_KEYS:
        assert f"export {key}=''" in body
    assert "ANTHROPIC_BASE_URL" in body


def test_build_bootstrap_renders_expected_version_and_env_override(monkeypatch) -> None:
    monkeypatch.delenv("BRIDGE_CRED_LANE_VERSION", raising=False)
    monkeypatch.delenv("BRIDGE_CRED_REQUIRED_VERSION", raising=False)
    cfg = el.LeaseConfig(
        bridge_url="https://colab.example/dl/bridge/" + "b" * 64,
        bridge_sha256="b" * 64,
        bridge_version="6e3c366",
    )
    code = el.build_bootstrap(cfg, "tok", include_blocking_wait=False)
    assert "BRIDGE_VERSION = '6e3c366'" in code
    assert "BRIDGE_CRED_REQUIRED_VERSION" in code
    assert "BRIDGE_ENV_PASSTHROUGH" in code

    monkeypatch.setenv("BRIDGE_CRED_LANE_VERSION", "env-version")
    tuned = el.build_bootstrap(cfg, "tok", include_blocking_wait=False)
    assert "BRIDGE_VERSION = 'env-version'" in tuned


def test_expected_version_env_precedence_and_admin(monkeypatch) -> None:
    monkeypatch.setenv("BRIDGE_CRED_REQUIRED_VERSION", "legacy")
    monkeypatch.setenv("BRIDGE_CRED_LANE_VERSION", "canonical")
    cfg = el.LeaseConfig(bridge_version="from-cfg")
    assert el._expected_bridge_version(cfg) == "canonical"
    assert aa._detect_required_bridge_version("") == "canonical"
    monkeypatch.delenv("BRIDGE_CRED_LANE_VERSION")
    assert el._expected_bridge_version(cfg) == "legacy"
    monkeypatch.delenv("BRIDGE_CRED_REQUIRED_VERSION")
    assert el._expected_bridge_version(cfg) == "from-cfg"
    assert aa._detect_required_bridge_version("") == ""


def test_capability_health_drift_checks_expected_version() -> None:
    mgr = el.LeaseManager.__new__(el.LeaseManager)
    doc = {
        "bridge_version": "old",
        "cred_plane": ["dispatch-env", "git-helper", "lease"],
        "cred_helper": True,
    }
    assert mgr._capability_health_drift(doc, "new") == "version_mismatch:old->new"
    assert mgr._capability_health_drift(doc) == ""
    assert mgr._capability_health_drift(dict(doc, bridge_version="new"), "new") == ""


def test_bootstrap_ensure_bridge_rejects_stale_version_before_shims(
    monkeypatch, tmp_path: Path, capsys
) -> None:
    ns = _bootstrap_defs(monkeypatch, tmp_path)
    bridge = tmp_path / "bridge"
    bridge.write_bytes(b"fake-bridge-bytes")
    sha = hashlib.sha256(bridge.read_bytes()).hexdigest()
    ns["BRIDGE_BIN"] = str(bridge)
    ns["BRIDGE_SHA"] = sha
    ns["BRIDGE_URL"] = ""
    ns["BRIDGE_VERSION"] = "6e3c366"
    ns["GIT_CRED_CAPABILITY"] = False

    calls: list[list[str]] = []

    class Res:
        returncode = 0
        stdout = "bridge olddead\n"
        stderr = ""

    class FakeSubprocess:
        def run(self, cmd, **kwargs):
            calls.append(list(cmd))
            return Res()

    ns["subprocess"] = FakeSubprocess()
    with pytest.raises(SystemExit) as exc:
        ns["ensure_bridge"]()
    assert exc.value.code == 1
    out = capsys.readouterr().out
    assert "__BRIDGE_VERSION_MISMATCH__" in out
    assert "bridge_version_mismatch" in out
    assert "expected=6e3c366" in out
    assert "actual=olddead" in out
    # 版本不匹配必须在 cred install 之前失败
    assert all("cred" not in call for call in calls)


def test_bootstrap_ensure_bridge_passes_matching_version(monkeypatch, tmp_path: Path) -> None:
    ns = _bootstrap_defs(monkeypatch, tmp_path)
    bridge = tmp_path / "bridge"
    bridge.write_bytes(b"fake-bridge-bytes")
    ns["BRIDGE_BIN"] = str(bridge)
    ns["BRIDGE_SHA"] = hashlib.sha256(bridge.read_bytes()).hexdigest()
    ns["BRIDGE_URL"] = ""
    ns["BRIDGE_VERSION"] = "6e3c366"
    ns["GIT_CRED_CAPABILITY"] = False
    calls: list[list[str]] = []

    class Res:
        returncode = 0
        stdout = "bridge 6e3c366\n"
        stderr = ""

    class FakeSubprocess:
        def run(self, cmd, **kwargs):
            calls.append(list(cmd))
            return Res()

    ns["subprocess"] = FakeSubprocess()
    assert ns["ensure_bridge"]() == "cached"
    assert [str(bridge), "--version"] in calls
    assert any(call[1:4] == ["cred", "install", "-dir"] for call in calls)


def test_start_bridge_injects_and_clears_updater_env(monkeypatch, tmp_path: Path) -> None:
    ns = _bootstrap_defs(monkeypatch, tmp_path)
    ns["BRIDGE_BIN"] = "/bin/true"
    ns["LOG"] = str(tmp_path / "serve.log")
    ns["PIDFILE"] = str(tmp_path / "serve.pid")
    ns["BRIDGE_URL"] = "https://colab.example/dl/bridge/" + "c" * 64
    ns["BRIDGE_SHA"] = "c" * 64
    ns["BRIDGE_VERSION"] = "6e3c366"
    captured: dict = {}

    class FakePopen:
        pid = 12345
        returncode = None

        def __init__(self, args, env=None, **kwargs):
            captured["env"] = dict(env)
            self.args = args

        def poll(self):
            return None

    fake_subprocess = types.SimpleNamespace(
        Popen=FakePopen, STDOUT=subprocess.STDOUT, DEVNULL=subprocess.DEVNULL
    )
    ns["subprocess"] = fake_subprocess
    ns["time"] = types.SimpleNamespace(sleep=lambda _s: None)
    monkeypatch.setenv("BRIDGE_ENV_PASSTHROUGH", "LD_LIBRARY_PATH")
    monkeypatch.setenv("BRIDGE_CRED_REQUIRED_VERSION", "stale")
    monkeypatch.setenv("BRIDGE_CRED_LANE_VERSION", "stale")
    monkeypatch.setenv("BRIDGE_CRED_BRIDGE_URL", "https://stale.invalid/bridge")
    monkeypatch.setenv("BRIDGE_CRED_BRIDGE_SHA256", "d" * 64)

    assert ns["start_bridge"]() == 12345
    env = captured["env"]
    assert env["BRIDGE_CRED_BRIDGE_URL"] == ns["BRIDGE_URL"]
    assert env["BRIDGE_CRED_BRIDGE_SHA256"] == ns["BRIDGE_SHA"]
    assert env["BRIDGE_CRED_LANE_VERSION"] == "6e3c366"
    assert env["BRIDGE_CRED_REQUIRED_VERSION"] == "6e3c366"
    passthrough = env["BRIDGE_ENV_PASSTHROUGH"].split(",")
    assert "LD_LIBRARY_PATH" in passthrough
    assert "BRIDGE_CRED_REQUIRED_VERSION" in passthrough
    assert "BRIDGE_CRED_LANE_VERSION" in passthrough

    monkeypatch.setenv("BRIDGE_ENV_PASSTHROUGH", "LD_LIBRARY_PATH,BRIDGE_CRED_REQUIRED_VERSION")
    ns["BRIDGE_URL"] = ""
    ns["BRIDGE_SHA"] = ""
    ns["BRIDGE_VERSION"] = ""
    captured.clear()
    assert ns["start_bridge"]() == 12345
    env2 = captured["env"]
    for key in (
        "BRIDGE_CRED_BRIDGE_URL",
        "BRIDGE_CRED_BRIDGE_SHA256",
        "BRIDGE_CRED_LANE_VERSION",
        "BRIDGE_CRED_REQUIRED_VERSION",
    ):
        assert key not in env2
    assert "BRIDGE_CRED_REQUIRED_VERSION" not in env2.get(
        "BRIDGE_ENV_PASSTHROUGH", ""
    ).split(",")


def test_refresh_code_reports_explicit_version_mismatch(tmp_path: Path) -> None:
    log = tmp_path / "calls.log"
    bridge = tmp_path / "bridge"
    bridge.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "--version" ]; then echo "bridge oldver"; exit 0; fi\n'
        f'echo "$@" >> "{log}"\n'
        "exit 0\n"
    )
    bridge.chmod(0o755)
    code = gc.refresh_code(
        bridge_url="https://colab.example/dl/bridge/" + hashlib.sha256(bridge.read_bytes()).hexdigest(),
        bridge_sha256=hashlib.sha256(bridge.read_bytes()).hexdigest(),
        bridge_install_path=str(bridge),
        install_dir=str(tmp_path / "bin"),
        expected_version="newver",
    )
    res = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=30
    )
    assert res.returncode == 0, res.stderr
    line = next(x for x in res.stdout.splitlines() if x.startswith("__CRED_REFRESH__ "))
    report = json.loads(line.split(" ", 1)[1])
    assert report["ok"] is False
    assert report["reason"] == "bridge_version_mismatch:oldver->newver"
    assert report["bridge_version"] == "oldver"
    assert not log.exists()


def test_refresh_code_runs_install_when_version_matches(tmp_path: Path) -> None:
    log = tmp_path / "calls.log"
    bridge = tmp_path / "bridge"
    bridge.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = "--version" ]; then echo "bridge newver"; exit 0; fi\n'
        f'echo "$@" >> "{log}"\n'
        "exit 0\n"
    )
    bridge.chmod(0o755)
    sha = hashlib.sha256(bridge.read_bytes()).hexdigest()
    code = gc.refresh_code(
        bridge_url="https://colab.example/dl/bridge/" + sha,
        bridge_sha256=sha,
        bridge_install_path=str(bridge),
        install_dir=str(tmp_path / "bin"),
        expected_version="newver",
    )
    res = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=30
    )
    assert res.returncode == 0, res.stderr
    line = next(x for x in res.stdout.splitlines() if x.startswith("__CRED_REFRESH__ "))
    report = json.loads(line.split(" ", 1)[1])
    assert report["install"]["state"] == "installed"
    assert not str(report.get("reason", "")).startswith("bridge_version_mismatch")
    assert "cred install -dir" in log.read_text()
