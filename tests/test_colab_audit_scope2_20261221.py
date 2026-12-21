#!/usr/bin/env python3
"""COLAB-AUDIT-SCOPE2: capability exact-repo 403 fixture + 5-repo scope lock.

失败夹具先复现历史故障形态：只有一份 generic exact-repo capability（这里只
授权 colab-lab）时，其余四仓在该 capability 下 403，provisioning 必须单仓
降级为 auth_or_403、证据脱敏且不得假绿。

转绿夹具：cred-broker 目录提供五仓各自的 lane-<repo>.env（含 2026-12-19
追加的 okx）时，即使 dispatch/process env 的 EXPIRES 更晚，每个仓也必须用
自己的 repo_env，五仓全部 provisioned。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))
sys.path.insert(0, str(ROOT / "tests"))

import workspace_provision as wp  # noqa: E402
from test_workspace_provision_per_repo_env_20261218 import (  # noqa: E402
    _auth_runner,
    _clean_env,
    _env_text,
    _fp,
)

REPO_NAMES = tuple(str(item["name"]) for item in wp.WORKSPACE_REPOS)
assert REPO_NAMES == ("bridge", "colab-lab", "newapi", "one-agent", "okx")


def _five_repo_defs() -> list[dict[str, str]]:
    return [dict(item) for item in wp.WORKSPACE_REPOS]


def test_failure_fixture_single_exact_repo_403_degrades_not_green(tmp_path: Path):
    """失败夹具：单一 exact-repo capability 对其余四仓返回 403，必须降级。"""
    cred = tmp_path / "cred-broker"
    cred.mkdir()
    token = "cbt_audit-scope2-colab-only-0001"
    (cred / "lane.env").write_text(
        _env_text(token, "lane-colab-lab", "lease-colab-lab"), encoding="utf-8"
    )
    env = _clean_env(tmp_path, cred)
    captured: list[dict] = []
    token_by_repo = {
        name: token if name == "colab-lab" else "" for name in REPO_NAMES
    }

    result = wp.provision_workspaces(
        work_root=str(tmp_path / "work"),
        repos=_five_repo_defs(),
        env=env,
        runner=_auth_runner(token_by_repo, captured),
    )

    assert result["complete"] is False
    assert result["degraded"] is True
    assert result["provisioned"] == ["colab-lab"]
    assert result["failed"] == ["bridge", "newapi", "one-agent", "okx"]
    for name in result["failed"]:
        entry = result["repos"][name]
        assert entry["status"] == "failed"
        assert entry["reason"] == "auth_or_403"
        assert "403" in entry["error"]
        assert len(entry["error"]) <= wp.ERROR_TEXT_LIMIT
        assert token not in entry["error"]
        assert not (tmp_path / "work" / name / ".git").exists()
    assert token not in json.dumps(result, ensure_ascii=False)
    assert token not in json.dumps(captured, ensure_ascii=False)
    assert len(captured) == 5


def test_five_repos_use_own_per_repo_env_including_okx(tmp_path: Path):
    """转绿夹具：五仓（含 okx）各用自己的 lane-<repo>.env，不被 process env 遮蔽。"""
    cred = tmp_path / "cred-broker"
    cred.mkdir()
    tokens = {name: f"cbt_audit-scope2-{name}-exact-0002" for name in REPO_NAMES}
    bridge_token = tokens["bridge"]
    (cred / "lane.env").write_text(
        _env_text(bridge_token, "lane-bridge", "lease-bridge"), encoding="utf-8"
    )
    for name in REPO_NAMES:
        (cred / f"lane-{name}.env").write_text(
            _env_text(tokens[name], f"lane-{name}", f"lease-{name}"),
            encoding="utf-8",
        )
    env = _clean_env(tmp_path, cred)
    # dispatch 进程 env 是 bridge-bound 且 EXPIRES 更晚；per-repo 文件仍必须优先。
    env.update(
        {
            "BRIDGE_CRED_URL": "https://cred.example.invalid/v1/cred",
            "BRIDGE_CRED_TOKEN": bridge_token,
            "BRIDGE_CRED_EXPIRES": "2099-12-31T00:00:00Z",
            "BRIDGE_CRED_MAX_EXPIRES": "2099-12-31T01:00:00Z",
            "BRIDGE_CRED_ID": "cap-bridge-process",
            "BRIDGE_CRED_LANE": "lane-bridge",
            "BRIDGE_CRED_LEASE": "lease-bridge",
        }
    )
    captured: list[dict] = []
    result = wp.provision_workspaces(
        work_root=str(tmp_path / "work"),
        repos=_five_repo_defs(),
        env=env,
        runner=_auth_runner(tokens, captured),
    )

    assert result["complete"] is True, {
        "failed": result.get("failed"),
        "reasons": {k: v.get("reason") for k, v in result.get("repos", {}).items()},
    }
    assert result["degraded"] is False
    assert sorted(result["provisioned"]) == sorted(REPO_NAMES)
    by_repo = {item["repo"]: item for item in captured}
    for name in REPO_NAMES:
        assert by_repo[name]["token_fp"] == _fp(tokens[name])
        assert by_repo[name]["lease"] == f"lease-{name}"
        assert by_repo[name]["lane"] == f"lane-{name}"
        cap = result["repos"][name]["capability"]
        assert cap["source"] == "repo_env"
        assert cap["env_file"].endswith(f"lane-{name}.env")
        assert (Path(tmp_path / "work" / name / ".git")).exists()
    dumped = json.dumps(result, ensure_ascii=False)
    for token in tokens.values():
        assert token not in dumped
