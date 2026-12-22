#!/usr/bin/env python3
"""Kaggle 租约控制器：全离线 mock 测试（不触网、不读任何 staging token）。

覆盖：push/status 状态机、12h/11h 排空、starts≤10/天（跨日/跨重启）、
死亡判定与接班、租约文件与 colab schema 对齐、claim 签发参数、
nonce 明文不泄漏（kernel 代码 / metadata / dataset / 日志 / 状态 / 租约文件）。
"""

from __future__ import annotations

import json
import os
import shutil
import stat
import sys
import time
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import kaggle_lease as kl  # noqa: E402
import kaggle_slot_backends as ksb  # noqa: E402

NONCE = "nonce-plaintext-abc123-DO-NOT-LEAK"
FAKE_KEY = "fake-kaggle-key-not-real"
T0 = 1_800_000_000.0


class FakeApi:
    """记录调用，不执行任何真实 Kaggle 命令。"""

    def __init__(self) -> None:
        self.pushed: list[tuple[kl.KernelSpec, dict[str, str]]] = []
        self.deleted: list[str] = []
        self.dataset_created: list[tuple[str, bytes]] = []
        self.dataset_deleted: list[str] = []
        self.dataset_delete_error: Exception | None = None
        self.statuses: dict[str, str] = {}
        self.push_error: Exception | None = None
        self.status_error: Exception | None = None
        self.diagnostics: dict[str, bytes] = {
            "logs.txt": b"startup failed token " + (b"A" * 40),
            "output/error.txt": b"traceback\n",
        }
        self.diagnostics_error: Exception | None = None
        self.diagnostics_calls: list[str] = []
        self.events: list[str] = []
        self.call_order: list[str] = []
        self.dataset_status_sequence: list[str] = []
        self.dataset_status_default = "ready"
        self.dataset_status_calls: list[str] = []
        self.delete_error: Exception | None = None

    def push(self, spec: kl.KernelSpec, env: dict[str, str]) -> None:
        self.call_order.append("push")
        if self.push_error is not None:
            raise self.push_error
        self.pushed.append((spec, dict(env)))
        self.statuses.setdefault(spec.ref, "queued")

    def status(self, ref: str, env: dict[str, str]) -> str:
        if self.status_error is not None:
            raise self.status_error
        return self.statuses.get(ref, "unknown")

    def delete(self, ref: str, env: dict[str, str]) -> None:
        self.events.append("delete")
        if self.delete_error is not None:
            raise self.delete_error
        self.deleted.append(ref)

    def fetch_kernel_diagnostics(self, ref: str, env: dict[str, str]) -> dict[str, bytes]:
        self.events.append("diagnostics")
        self.diagnostics_calls.append(ref)
        if self.diagnostics_error is not None:
            raise self.diagnostics_error
        return dict(self.diagnostics)

    def list_kernels(self, owner: str, env: dict[str, str]) -> str:
        return "ref,status\n"

    def datasets_upsert(self, dataset: kl.NonceDataset, env: dict[str, str]) -> None:
        self.call_order.append("datasets_upsert")
        payload = (dataset.path / "bridge-claim.json").read_bytes()
        self.dataset_created.append((dataset.ref, payload))

    def datasets_status(self, ref: str, env: dict[str, str]) -> str:
        self.call_order.append("datasets_status")
        self.dataset_status_calls.append(ref)
        if self.dataset_status_sequence:
            return self.dataset_status_sequence.pop(0)
        return self.dataset_status_default

    def datasets_delete(self, ref: str, env: dict[str, str]) -> None:
        self.call_order.append("datasets_delete")
        if self.dataset_delete_error is not None:
            raise self.dataset_delete_error
        self.dataset_deleted.append(ref)


class FakeApiWithFiles(FakeApi):
    """带 `datasets files` 清单的假 API（用于 ready 判定加强测试）。"""

    def __init__(self) -> None:
        super().__init__()
        self.dataset_files_calls: list[str] = []
        self.dataset_files_sequence: list[str] = []
        self.dataset_files_default = (
            "ref,status,size,lastUpdated\n"
            "balsercamps/bridge-nonce-0/bridge-claim.json,complete,123,2026-12-07\n"
        )

    def datasets_files(self, ref: str, env: dict[str, str]) -> str:
        self.dataset_files_calls.append(ref)
        if self.dataset_files_sequence:
            return self.dataset_files_sequence.pop(0)
        return self.dataset_files_default


class FakeApiWithNonce(FakeApiWithFiles):
    """按序返回远端 claim 文件的 nonce，模拟 slot 复用时的旧版本/新版本推进。"""

    def __init__(self, nonces: list[str]) -> None:
        super().__init__()
        self.dataset_nonce_sequence = list(nonces)
        self.dataset_nonce_calls: list[str] = []

    def datasets_fetch_file(self, ref: str, filename: str, env: dict[str, str]) -> bytes:
        self.call_order.append("datasets_fetch_file")
        self.dataset_nonce_calls.append(ref)
        nonce = (
            self.dataset_nonce_sequence.pop(0)
            if self.dataset_nonce_sequence
            else NONCE
        )
        return json.dumps(
            {
                "claim_url": "http://127.0.0.1:8790/v1/executor/claim",
                "claim_backend": "kaggle",
                "lease_id": "old-or-new",
                "nonce": nonce,
            }
        ).encode("utf-8")


class FakeIssuer:
    def __init__(self, nonce: str = NONCE) -> None:
        self.nonce = nonce
        self.calls: list[tuple[str, int]] = []
        self.consumed: set[str] = set()

    def issue(self, backend: str = "kaggle", ttl: int = 600) -> str:
        self.calls.append((backend, ttl))
        return self.nonce

    def is_consumed(self, nonce: str, backend: str = "kaggle") -> bool:
        return nonce in self.consumed


def make_account(tmp: Path, slug: str = "balsercamps", **kw) -> kl.KaggleAccount:
    token = tmp / f"token-{slug}"
    token.write_text(f"{slug}:{FAKE_KEY}\n")
    token.chmod(0o600)
    data = {
        "slug": slug,
        "username": slug,
        "token_file": str(token),
        "enabled": True,
        "max_starts_per_day": 10,
        "max_concurrent": 1,
    }
    data.update(kw)
    return kl.KaggleAccount(**data)


def make_ctrl(
    tmp: Path,
    accounts: list[kl.KaggleAccount] | None = None,
    *,
    channel: str = "env",
    session_count=None,
    clock=None,
    max_starts: int = 10,
    dataset_ready_timeout_s: int = kl.DEFAULT_DATASET_READY_TIMEOUT_S,
    dataset_ready_poll_s: float = kl.DEFAULT_DATASET_READY_POLL_S,
    dataset_settle_s: float = 0.0,
    nonce_dataset_delete_grace_s: int = kl.DEFAULT_NONCE_DATASET_DELETE_GRACE_S,
    sleep=None,
    monotonic=None,
    relay_health_probe=None,
    successor_lead_s: int | None = None,
    successor_lead_adaptive: bool | None = None,
    successor_lead_margin_s: int | None = None,
    successor_lead_alert_s: int | None = None,
    proactive_reclaim: bool = False,
):
    accounts = (
        accounts
        if accounts is not None
        else [make_account(tmp, max_starts_per_day=max_starts)]
    )
    cfg = kl.KaggleLeaseConfig(
        state_file=str(tmp / "kaggle-lease.json"),
        claim_url="http://127.0.0.1:8790/v1/executor/claim",
        claim_backend="kaggle",
        claim_ttl_s=600,
        nonce_channel=channel,
        session_max_s=12 * 3600,
        drain_at_s=11 * 3600,
        drain_grace_s=300,
        proactive_reclaim=proactive_reclaim,
        register_timeout_s=1800,
        dataset_ready_timeout_s=dataset_ready_timeout_s,
        dataset_ready_poll_s=dataset_ready_poll_s,
        dataset_settle_s=dataset_settle_s,
        nonce_dataset_delete_grace_s=nonce_dataset_delete_grace_s,
        max_starts_per_day=max_starts,
        bootstrap_path=str(ROOT / "kaggle" / "bootstrap.py"),
        **{
            key: value
            for key, value in (
                ("successor_lead_s", successor_lead_s),
                ("successor_lead_adaptive", successor_lead_adaptive),
                ("successor_lead_margin_s", successor_lead_margin_s),
                ("successor_lead_alert_s", successor_lead_alert_s),
            )
            if value is not None
        },
    )
    api = FakeApi()
    issuer = FakeIssuer()
    ctrl = kl.KaggleLeaseController(
        cfg,
        accounts,
        api=api,
        store=kl.LeaseStore(tmp / "state.json"),
        budget=kl.StartBudget(tmp / "budget.json", max_starts),
        claimer=issuer,
        channel=kl.KernelNonceChannel(channel),
        builder=kl.KernelBuilder(cfg.bootstrap_path, root=tmp / "kernels"),
        session_count=session_count,
        relay_health_probe=relay_health_probe,
        now=clock or (lambda: T0),
        sleep=sleep,
        monotonic=monotonic,
    )
    return ctrl, api, issuer


def active_lease(ctrl, started: float = T0) -> dict:
    rec = ctrl._start_lease(ctrl.accounts[0], started)
    assert rec is not None
    rec["status"] = kl.LEASE_ACTIVE
    rec["started"] = started
    rec["expires_at"] = int(started + ctrl.cfg.session_max_s)
    rec["drain_at"] = int(started + ctrl.cfg.drain_at_s)
    ctrl.store.upsert(rec)
    ctrl.api.statuses[rec["ref"]] = "running"
    return rec


# ── 配置 ─────────────────────────────────────────────────────────────────


def test_accounts_file_keeps_balsercamps_only_enabled():
    accounts = kl.load_accounts(ROOT / "harness" / "kaggle-accounts.json")
    by_slug = {a.slug: a for a in accounts}
    assert by_slug["balsercamps"].enabled is True
    assert by_slug["cozzy1146"].enabled is False
    # 2026-12-22：默认不限每日 starts（0=不限制），由短线熔断器保护。
    assert by_slug["balsercamps"].max_starts_per_day == 0
    # 配置里只有路径，没有 token 值。
    text = (ROOT / "harness" / "kaggle-accounts.json").read_text()
    assert FAKE_KEY not in text
    assert ":\"\"" not in text


def test_disabled_account_is_not_used(tmp_path):
    acct = make_account(tmp_path, "cozzy1146", enabled=False)
    ctrl, api, issuer = make_ctrl(tmp_path, [acct])
    ctrl.reconcile(now=T0)
    assert api.pushed == []
    assert issuer.calls == []
    assert ctrl.store.all() == []


def test_backend_and_kernel_slug_naming():
    assert kl.backend_name("balsercamps") == "kaggle-balsercamps"
    assert kl.backend_name("balsercamps", 1) == "kaggle-balsercamps-2"
    slug = kl.kernel_slug("balsercamps", 0, T0)
    assert slug.startswith("bridge-kaggle-balsercamps-1-")
    assert len(slug) < 60


def test_register_name_from_lease_id_mirrors_bootstrap():
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "kaggle_bootstrap_mirror", ROOT / "kaggle" / "bootstrap.py"
    )
    assert spec is not None and spec.loader is not None
    boot = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(boot)
    first_class = [
        "balsercamps/bridge-kaggle-balsercamps-1-20261210T080000",
        "balsercamps/bridge-kaggle-balsercamps-1-20261211T072127",
        "balsercamps/bridge-kaggle-balsercamps-5-20270115T080000",
        "owner/bridge-kaggle-otheracct-2-20261210T235959",
    ]
    probes = [
        "balsercamps/bridge-kaggle-probe-1-20261211T072127",
        "balsercamps/bridge-kaggle-balsercamps-probe-3-20261211T072127",
        "kaggle-probe",
        "kaggle-balsercamps-2",
        "kaggle-balsercamps",
    ]
    cases = first_class + probes + ["K-LEASE-1", ""]
    for lease_id in cases:
        assert kl.register_name_from_lease_id(lease_id) == boot.register_name_from_lease_id(lease_id), lease_id
    # 一等池生产形态统一裸 kaggle（19020 执行端只认此名）。
    assert all(kl.register_name_from_lease_id(x) == "kaggle" for x in first_class)
    # 探针形态保留原名：生产形态按 backend_name 口径，裸名原样透传。
    assert kl.register_name_from_lease_id(probes[0]) == kl.backend_name("probe", 0)
    assert kl.register_name_from_lease_id(probes[1]) == kl.backend_name("balsercamps-probe", 2)
    assert [kl.register_name_from_lease_id(x) for x in probes[2:]] == probes[2:]
    # 重启同名：纯函数反复派生恒等。
    assert kl.register_name_from_lease_id(first_class[0]) == kl.register_name_from_lease_id(first_class[0])


def test_started_lease_backend_is_register_name(tmp_path):
    ctrl, api, issuer = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    recs = ctrl.store.all()
    assert len(recs) == 1
    rec = recs[0]
    # Backend == 由 lease_id 派生的注册名，且与 lease 文件行一致。
    assert rec["backend"] == kl.register_name_from_lease_id(rec["id"])
    doc = json.loads((tmp_path / "kaggle-lease.json").read_text())
    row = doc["leases"][0]
    assert row["backend"] == rec["backend"]
    assert row["id"] == rec["id"]


def test_slot_templates_match_register_names():
    # 仓库内 relay-backends 槽位模板：名即注册名，slot0 端口与旧通用 kaggle
    # 策略（executor-kaggle.json listen.backend=19018）一致（单租约等价），
    # 其余槽位各占独立端口，relay 组共用 18882。
    old = json.loads((ROOT / "harness" / "executor-kaggle.json").read_text())
    old_port = old["listen"]["backend"]
    expected = {
        "kaggle-balsercamps": old_port,
        "kaggle-balsercamps-2": 19020,
        "kaggle-balsercamps-3": 19021,
        "kaggle-balsercamps-4": 19022,
        "kaggle-balsercamps-5": 19023,
    }
    ports = set()
    for name, port in expected.items():
        doc = json.loads((ROOT / "harness" / "relay-backends" / f"{name}.json").read_text())
        assert doc["name"] == name
        assert doc["kind"] == "kaggle"
        assert doc["listen"]["backend"] == port
        assert doc["listen"]["relay"] == 18882
        assert doc["lease_file"] == "~/.config/bridge/kaggle-lease.json"
        ports.add(port)
    assert len(ports) == len(expected)  # 端口互不撞车


def test_kaggle_slot_count_reconciles_with_relay_templates():
    # 对账：kaggle-accounts.json 的启用账号并发槽位 ↔ relay-backends 模板 ↔
    # 合并健康端口表。模板是注册名/端口的唯一来源；槽位超过模板数时由
    # kaggle_slot_backends 动态顺延。孤儿模板、端口撞车、agents 名单漂移
    # 都说明“Kaggle 台数”和 relay 注册口径已经对不上。
    accounts = kl.load_accounts(ROOT / "harness" / "kaggle-accounts.json")
    enabled = [a for a in accounts if a.enabled]
    assert enabled, "至少要有一个启用账号"
    templates = {
        name: doc
        for name, doc in ksb.template_docs().items()
        if doc.get("kind") == "kaggle"
    }
    merged = ksb.merged_health_ports()
    claimed: dict[int, str] = {}
    slot_names: set[str] = set()
    for acct in enabled:
        plan = ksb.slot_ports(acct.slug, acct.max_concurrent)
        assert sorted(plan) == list(range(acct.max_concurrent))
        for slot, info in plan.items():
            name, port = info["name"], info["port"]
            assert name == ksb.backend_name(acct.slug, slot)
            assert merged.get(name) == port
            assert port not in claimed, (port, name, claimed.get(port))
            claimed[port] = name
            slot_names.add(name)
            if name in templates:
                doc = templates[name]
                assert doc["kind"] == "kaggle"
                assert doc["agents"], f"{name} 未声明 agents"
                assert doc["listen"]["relay"] == 18882
                assert kl.policy_sessions_max(name) == doc["sessions"]["max"]
    # 没有“无主模板”：每份 kaggle 模板都对应一个启用账号的槽位。
    assert set(templates) <= slot_names, sorted(set(templates) - slot_names)
    # 单 relay 组：所有 kaggle 模板共用一个 relay 端口和同一份 agents 名单。
    assert {d["listen"]["relay"] for d in templates.values()} == {18882}
    assert len({tuple(d["agents"]) for d in templates.values()}) == 1


def test_dynamic_slot_ports_do_not_collide_across_accounts(tmp_path):
    # 两个账号各自只有 slot0 模板：slot>=5 的动态端口必须全局唯一，
    # 不能每个 slug 都从 19024 重新起算。
    for slug, port in (("alpha", 19018), ("beta", 19020)):
        doc = {
            "name": f"kaggle-{slug}",
            "kind": "kaggle",
            "listen": {"backend": port, "relay": 18882},
            "agents": ["pi"],
            "sessions": {"max": 1},
        }
        (tmp_path / f"kaggle-{slug}.json").write_text(json.dumps(doc))
    ports = ksb.dynamic_ports(directory=tmp_path)
    assert ports
    assert len(set(ports.values())) == len(ports)
    assert ports["kaggle-alpha-6"] != ports["kaggle-beta-6"]


def test_parse_kernel_status():
    assert kl.parse_kernel_status('Kernel has status "queued"') == "queued"
    assert kl.parse_kernel_status('Kernel has status "running"') == "running"
    assert kl.parse_kernel_status('Kernel has status "complete"') == "complete"
    assert kl.parse_kernel_status("ERROR: not found") == "error"
    assert kl.parse_kernel_status("cancelled by user") == "canceled"
    assert kl.parse_kernel_status("") == "unknown"


def test_timeout_defaults_queue_patience_20261208():
    """2026-12-08 attempt4：queue 28800（8h 排队耐心）、register 1800（按首次 RUNNING 计）、
    claim 32400（= 队列 28800 + 注册 1800 + 余量 1800）。"""
    cfg = kl.KaggleLeaseConfig()
    assert kl.DEFAULT_QUEUE_TIMEOUT_S == 28800
    assert kl.DEFAULT_REGISTER_TIMEOUT_S == 1800
    assert kl.DEFAULT_CLAIM_TTL_S == 32400
    assert cfg.queue_timeout_s == 28800
    assert cfg.register_timeout_s == 1800
    assert cfg.claim_ttl_s == 32400
    assert cfg.claim_ttl_s == cfg.queue_timeout_s + cfg.register_timeout_s + 1800
    assert kl.DEFAULT_MAX_CONCURRENT == 5, "batch CPU 并发上限 5（含 QUEUED），票数占满"


def test_status_error_retire_defaults_are_conservative_20261213():
    """2026-12-13：status_error 退休阈值 = 7200s（4×register、1/4×queue）+15 次连续失败。"""
    cfg = kl.KaggleLeaseConfig()
    assert kl.DEFAULT_STATUS_ERROR_TIMEOUT_S == 7200
    assert kl.DEFAULT_STATUS_ERROR_MIN_FAILURES == 15
    assert cfg.status_error_timeout_s == 7200
    assert cfg.status_error_min_failures == 15
    # 比“仍在排队”的耐心短（观测不到比排不上队更该退），但远长于接口抖动。
    assert cfg.status_error_timeout_s < cfg.queue_timeout_s
    assert cfg.status_error_timeout_s == 4 * cfg.register_timeout_s


def test_queued_5h_then_running_activates_without_register_timeout(tmp_path):
    """2026-12-05 队列耐心：排队 5 小时后才 running，不应被 register_timeout 误杀，
    started_at 记录首次 RUNNING 时刻，queue_latency_s 仍按 push 起计。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)  # push，queued
    rec = ctrl.store.all()[0]
    assert rec["status"] == kl.LEASE_STARTING
    five_h = 5 * 3600
    ctrl.reconcile(now=T0 + five_h - 60)  # 排队 5h-1min，仍 STARTING
    rec = ctrl.store.get(rec["id"])
    assert rec["status"] == kl.LEASE_STARTING, "queue_timeout_s=28800 内不退休"
    api.statuses[rec["ref"]] = "running"
    ctrl.reconcile(now=T0 + five_h)  # 首次观测到 RUNNING
    live = ctrl.store.get(rec["id"])
    assert live["status"] == kl.LEASE_ACTIVE, "长排队后启动应正常激活"
    assert live["started_at"] == T0 + five_h, "started_at = 首次 RUNNING 时刻"
    assert live["queue_latency_s"] == five_h
    # 启动后 20 分钟仍活着（register 窗口 1800s 内 REGISTER 成功，不误杀）
    ctrl.reconcile(now=T0 + five_h + 20 * 60)
    live = ctrl.store.get(rec["id"])
    assert live["status"] == kl.LEASE_ACTIVE
    assert live["lost_reason"] == ""


def test_register_timeout_counts_from_started_at(tmp_path):
    """2026-12-05：register 截止 = started_at + register_timeout_s。
    启动后 31 分钟（>1800s）仍未 REGISTER（仍 STARTING）→ register_timeout；
    而 20 分钟时不判死。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    # 模拟：kernel 已在 T0+100 首次 RUNNING（写入 started_at），但租约仍 STARTING（未 REGISTER）
    rec["started_at"] = T0 + 100
    ctrl.store.upsert(rec)
    api.statuses[rec["ref"]] = "unknown"
    ctrl.reconcile(now=T0 + 100 + 20 * 60)  # 启动后 20 分钟：不判死
    rec = ctrl.store.get(rec["id"])
    assert rec["status"] == kl.LEASE_STARTING
    ctrl.reconcile(now=T0 + 100 + 31 * 60)  # 启动后 31 分钟：判 register_timeout
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "register_timeout"


def test_register_timeout_falls_back_to_pushed_at_without_started_at(tmp_path):
    """旧记录无 started_at：回退 pushed_at 计 register 截止。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    assert not rec.get("started_at"), "新记录 pushed 时 started_at 为 0"
    api.statuses[rec["ref"]] = "unknown"
    ctrl.reconcile(now=T0 + ctrl.cfg.register_timeout_s)  # 恰好到点：未超
    assert ctrl.store.get(rec["id"])["status"] == kl.LEASE_STARTING
    ctrl.reconcile(now=T0 + ctrl.cfg.register_timeout_s + 1)
    dead = ctrl.store.get(rec["id"])
    assert dead["lost_reason"] == "register_timeout"


def test_queue_timeout_at_28800_retires_queued_kernel(tmp_path):
    """2026-12-08 attempt4：QUEUED 满 28800s（8h）才判 queue_timeout 退休。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    ctrl.reconcile(now=T0 + 28800 - 1)
    assert ctrl.store.get(rec["id"])["status"] == kl.LEASE_STARTING
    ctrl.reconcile(now=T0 + 28800)
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "queue_timeout"
    assert dead["queue_timeout"] is True
    assert dead["queue_latency_s"] == 28800


def test_push_env_maps_token_file_to_compatible_keys_without_logging_value(tmp_path, monkeypatch, capsys):
    token_file = tmp_path / "kaggle-token"
    token_file.write_text("source-user:source-secret\n")
    token_file.chmod(0o600)
    seen: list[str] = []

    def load(path, username):
        seen.append(path)
        return username, "source-secret"

    monkeypatch.setattr(kl, "load_kaggle_credentials", load)
    env = kl._push_env(
        kl.KaggleAccount(slug="acct", username="source-user", token_file=str(token_file)),
        {},
        kl.KaggleLeaseConfig(),
    )

    assert seen == [str(token_file)]
    assert "KAGGLE_USERNAME" in env
    assert "KAGGLE_KEY" in env
    assert "KAGGLE_API_TOKEN" in env
    assert "source-secret" not in capsys.readouterr().out
    assert "source-secret" not in capsys.readouterr().err


def test_dependency_declarations_and_default_cli_are_path_resolvable():
    requirements = (ROOT / "requirements.txt").read_text()
    pyproject = (ROOT / "pyproject.toml").read_text()
    assert "kaggle==2.2.5" in requirements
    assert '"kaggle==2.2.5"' in pyproject
    assert kl.CliKaggleApi().bin == "kaggle"
    assert shutil.which(kl.CliKaggleApi().bin) is not None


def test_dataset_delete_uses_kaggle_cli_2_positional_ref(monkeypatch):
    api = kl.CliKaggleApi()
    calls = []
    monkeypatch.setattr(api, "_run", lambda args, env, timeout=None: calls.append((args, timeout)) or "")
    api.datasets_delete("owner/dataset", {})
    assert calls == [(["datasets", "delete", "owner/dataset", "-y"], 120)]

# ── push / status 状态机 ──────────────────────────────────────────────────


def test_start_publishes_colab_schema(tmp_path):
    ctrl, api, issuer = make_ctrl(tmp_path)
    summary = ctrl.reconcile(now=T0)

    assert len(api.pushed) == 1
    assert summary["started"] == 1
    assert issuer.calls == [("kaggle", 600)]
    leases = ctrl.store.all()
    assert len(leases) == 1
    rec = leases[0]
    assert rec["status"] == kl.LEASE_STARTING
    assert rec["backend"] == "kaggle"  # 一等池新 kernel 裸 kaggle 注册
    assert rec["account"] == "balsercamps"
    assert rec["role"] == "active"
    assert rec["accelerator"] == "CPU"
    assert rec["expires_at"] == int(T0 + 12 * 3600)
    assert rec["drain_at"] == int(T0 + 11 * 3600)

    doc = json.loads((tmp_path / "kaggle-lease.json").read_text())
    assert doc["version"] == 1 and doc["updated"] == int(T0)
    row = doc["leases"][0]
    for key in (
        "backend", "account", "kind", "id", "status", "degraded", "role",
        "draining", "draining_since", "accelerator", "endpoint",
        "expires_at", "started", "updated",
    ):
        assert key in row, key
    assert row["kind"] == "kaggle"
    assert row["draining"] is False
    assert row["endpoint"] == ""
    assert stat.S_IMODE(os.stat(tmp_path / "kaggle-lease.json").st_mode) == 0o600


def test_queued_to_running_becomes_active(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    assert rec["status"] == kl.LEASE_STARTING
    assert rec["last_status"] == "queued"

    api.statuses[rec["ref"]] = "running"
    ctrl.reconcile(now=T0 + 120)
    rec = ctrl.store.all()[0]
    assert rec["status"] == kl.LEASE_ACTIVE
    assert rec["last_status"] == "running"
    assert rec["started"] == int(T0 + 120)
    assert rec["expires_at"] == int(T0 + 120 + 12 * 3600)


def test_running_loop_does_not_duplicate(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    api.statuses[rec["ref"]] = "running"
    for i in range(5):
        ctrl.reconcile(now=T0 + 60 * (i + 1))
    assert len(ctrl.store.all()) == 1
    assert len(api.pushed) == 1


def test_poll_error_degrades_then_recovers(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl)
    api.status_error = RuntimeError("boom")
    ctrl.reconcile(now=T0 + 60)
    rec = ctrl.store.get(rec["id"])
    assert rec["degraded"] is False
    assert rec["probe_failures"] == 1
    ctrl.reconcile(now=T0 + 120)
    rec = ctrl.store.get(rec["id"])
    assert rec["degraded"] is True

    api.status_error = None
    ctrl.reconcile(now=T0 + 180)
    rec = ctrl.store.get(rec["id"])
    assert rec["degraded"] is False
    assert rec["probe_failures"] == 0
    assert rec["status_error_since"] == 0, "成功后失败序列归零"
    assert rec["status"] == kl.LEASE_ACTIVE
    assert not rec.get("status_error_timeout")


def test_status_error_sustained_retires_lost_with_successor(tmp_path):
    """2026-12-13：status API 持续抛错超阈 → retire(lost) 走 successor，不再永久卡槽。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.cfg.status_error_timeout_s = 300
    ctrl.cfg.status_error_min_failures = 3
    rec = active_lease(ctrl)
    api.status_error = RuntimeError("slot3 boom")

    ctrl.reconcile(now=T0 + 60)  # 首次失败：起点 = T0+60
    rec = ctrl.store.get(rec["id"])
    assert rec["probe_failures"] == 1
    assert rec["status_error_since"] == int(T0 + 60)
    assert rec["status"] == kl.LEASE_ACTIVE, "单次抖动不判死，只降级计数"

    ctrl.reconcile(now=T0 + 360)  # 已持续 300s，但失败次数 2 < 3
    rec = ctrl.store.get(rec["id"])
    assert rec["status"] == kl.LEASE_ACTIVE, "双条件：次数不足不判死"

    ctrl.reconcile(now=T0 + 420)  # 3 次且持续 360s >= 300s → 退休
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "status_error_timeout", "与 queue/register timeout 可区分"
    assert dead["status_error_timeout"] is True
    assert dead["successor_ref"], "已起接班，不留 pending 标记"
    assert ctrl.api.deleted == [rec["ref"]], "status 观测不到的 kernel 要删掉，别占配额"
    live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
    assert len(live) == 1, "同 tick 起接班，槽位不卡死"
    assert live[0]["ref"] != dead["ref"]
    assert dead["successor_ref"] == live[0]["id"]
    assert len(api.pushed) == 2


def test_status_error_brief_blip_then_recovery_never_retires(tmp_path):
    """短暂 status 抖动后恢复 → 不 retire、不烧 starts。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.cfg.status_error_timeout_s = 300
    ctrl.cfg.status_error_min_failures = 3
    rec = active_lease(ctrl)
    api.status_error = RuntimeError("blip")
    ctrl.reconcile(now=T0 + 60)
    ctrl.reconcile(now=T0 + 120)
    api.status_error = None
    api.statuses[rec["ref"]] = "running"
    ctrl.reconcile(now=T0 + 180)  # 恢复：计数与起点清零
    rec = ctrl.store.get(rec["id"])
    assert rec["status"] == kl.LEASE_ACTIVE
    assert rec["probe_failures"] == 0
    assert rec["status_error_since"] == 0
    assert ctrl.api.deleted == []
    assert len(api.pushed) == 1, "未误 retire，不烧 successor push"


def test_status_error_restarts_episode_after_recovery(tmp_path):
    """恢复后再次持续失败：从新的起点重新计时，不沿用旧起点。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.cfg.status_error_timeout_s = 300
    ctrl.cfg.status_error_min_failures = 3
    rec = active_lease(ctrl)
    api.status_error = RuntimeError("first")
    ctrl.reconcile(now=T0 + 60)
    api.status_error = None
    ctrl.reconcile(now=T0 + 600)  # 恢复，清零
    api.status_error = RuntimeError("second")
    ctrl.reconcile(now=T0 + 660)
    rec = ctrl.store.get(rec["id"])
    assert rec["status_error_since"] == int(T0 + 660)
    assert rec["status"] == kl.LEASE_ACTIVE


def test_status_ok_path_still_uses_queue_and_register_timeouts(tmp_path):
    """status 正常返回时旧路径行为不变：queued 仍然走 queue_timeout，不误判 status_error。"""
    ctrl, _api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    ctrl.cfg.queue_timeout_s = 300
    ctrl.cfg.provisioning = False  # 只看判死，不补池
    ctrl.reconcile(now=T0 + 301)
    dead = ctrl.store.get(rec["id"])
    assert dead["lost_reason"] == "queue_timeout"
    assert not dead.get("status_error_timeout")
    assert dead["status_error_since"] == 0


# ── 12h 上限 / 11h 排空 ──────────────────────────────────────────────────


def test_11h_marks_draining_but_keeps_running_sessions(tmp_path):
    ctrl, api, _ = make_ctrl(
        tmp_path, session_count=lambda rec: 2, proactive_reclaim=True
    )
    rec = active_lease(ctrl)
    ctrl.reconcile(now=T0 + 11 * 3600)
    rec = ctrl.store.get(rec["id"])
    assert rec["draining"] is True
    assert rec["draining_since"] == int(T0 + 11 * 3600)
    assert rec["status"] == kl.LEASE_ACTIVE, "有会话时不能直接杀"
    assert api.deleted == []


def test_drain_waits_for_empty_then_retires_and_succeeds(tmp_path):
    sessions = {"n": 2}
    ctrl, api, _ = make_ctrl(
        tmp_path, session_count=lambda rec: sessions["n"], proactive_reclaim=True
    )
    rec = active_lease(ctrl)
    ctrl.reconcile(now=T0 + 11 * 3600)
    assert ctrl.store.get(rec["id"])["draining"] is True

    sessions["n"] = 0
    summary = ctrl.reconcile(now=T0 + 11 * 3600 + 60)
    old = ctrl.store.get(rec["id"])
    assert old["status"] == kl.LEASE_STOPPED
    assert old["lost_reason"] == "drained"
    assert old["successor_needed"] is False
    assert rec["ref"] in api.deleted
    assert summary["started"] == 1, "退休后应同 tick 接班"
    assert len(ctrl.store.all()) == 2


def test_drain_grace_kills_when_session_count_unknown(tmp_path):
    ctrl, api, _ = make_ctrl(
        tmp_path, session_count=lambda rec: None, proactive_reclaim=True
    )
    rec = active_lease(ctrl)
    ctrl.reconcile(now=T0 + 11 * 3600)
    assert ctrl.store.get(rec["id"])["status"] == kl.LEASE_ACTIVE

    ctrl.reconcile(now=T0 + 11 * 3600 + 299)
    assert ctrl.store.get(rec["id"])["status"] == kl.LEASE_ACTIVE
    ctrl.reconcile(now=T0 + 11 * 3600 + 300)
    assert ctrl.store.get(rec["id"])["status"] == kl.LEASE_STOPPED


def test_session_max_forces_retire_even_with_sessions(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, session_count=lambda rec: 5)
    rec = active_lease(ctrl)
    ctrl.reconcile(now=T0 + 12 * 3600)
    old = ctrl.store.get(rec["id"])
    assert old["status"] == kl.LEASE_STOPPED
    assert old["lost_reason"] == "session_max"
    assert rec["ref"] in api.deleted


# ── 死亡判定 / 接班 ──────────────────────────────────────────────────────


def test_kernel_error_marks_dead_and_successor_within_target(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl)
    api.statuses[rec["ref"]] = "error"
    ctrl.reconcile(now=T0 + 60)

    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "kernel_error"
    assert dead["successor_needed"] is False
    assert dead["successor_latency_s"] <= ctrl.cfg.successor_target_s
    assert len(ctrl.store.all()) == 2, "应同 tick 接班"
    assert api.deleted == [rec["ref"]]


def test_kernel_complete_is_dead_too(tmp_path):
    ctrl, _, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl)
    ctrl.api.statuses[rec["ref"]] = "complete"
    ctrl.reconcile(now=T0 + 60)
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "kernel_complete"


def test_kernel_error_captures_redacted_diagnostics_before_delete(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.cfg.state_dir = str(tmp_path / "diag-state")
    rec = active_lease(ctrl)
    api.statuses[rec["ref"]] = "error"

    ctrl.reconcile(now=T0 + 60)

    dead = ctrl.store.get(rec["id"])
    assert api.diagnostics_calls == [rec["ref"]]
    assert api.events == ["diagnostics", "delete"]
    assert api.deleted == [rec["ref"]]
    path = Path(dead["kernel_error_log"])
    assert path.is_file()
    text = path.read_text()
    assert "logs.txt" in text and "output/error.txt" in text
    assert "lost_reason=kernel_error" in text
    assert "A" * 40 not in text
    assert "<redacted-token>" in text
    assert dead["last_error"].startswith("kernel_error_diagnostics_saved:")
    assert path.stat().st_mode & 0o777 == 0o600


def test_kernel_error_capture_failure_is_recorded_and_does_not_block_delete(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.cfg.state_dir = str(tmp_path / "diag-state")
    rec = active_lease(ctrl)
    api.statuses[rec["ref"]] = "error"
    api.diagnostics_error = RuntimeError("output unavailable")

    ctrl.reconcile(now=T0 + 60)

    dead = ctrl.store.get(rec["id"])
    assert api.diagnostics_calls == [rec["ref"]]
    assert api.events == ["diagnostics", "delete"]
    assert api.deleted == [rec["ref"]]
    assert dead["last_error"] == "kernel_error_diagnostics_failed:RuntimeError"
    assert "kernel_error_diagnostics_failed" in ctrl.snapshot()["last_error"]


def test_cli_diagnostics_uses_logs_and_output_commands(tmp_path, monkeypatch):
    api = kl.CliKaggleApi()
    commands = []

    def run(args, env, timeout=None):
        commands.append((args, timeout))
        if args[1] == "logs":
            return "kernel log\n"
        output_dir = Path(args[args.index("-p") + 1])
        (output_dir / "result.txt").write_text("output\n")
        return ""

    monkeypatch.setattr(api, "_run", run)
    files = api.fetch_kernel_diagnostics("owner/kernel", {})
    assert files == {"logs.txt": b"kernel log\n", "output/result.txt": b"output\n"}
    assert commands[0] == (["kernels", "logs", "owner/kernel"], 120)
    assert commands[1][0][:3] == ["kernels", "output", "owner/kernel"]
    assert commands[1][1] == 300


def test_register_timeout_marks_dead(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)  # push, status stays queued
    rec = ctrl.store.all()[0]
    # 平台没给任何状态（unknown），既不是 queued 也不是 running：只能等 REGISTER 超时。
    api.statuses[rec["ref"]] = "unknown"
    ctrl.reconcile(now=T0 + ctrl.cfg.register_timeout_s + 1)
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "register_timeout"


def test_queued_within_15min_is_not_retired(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    ctrl.reconcile(now=T0 + 14 * 60)
    rec = ctrl.store.get(rec["id"])
    assert rec["status"] == kl.LEASE_STARTING
    assert rec["last_status"] == "queued"
    assert rec["queue_latency_s"] == 14 * 60, "排队耗时持续累计"
    assert rec["successor_needed"] is False
    assert len(api.pushed) == 1


def test_queued_15min_marks_queue_timeout_with_latency_and_successor(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    assert rec["status"] == kl.LEASE_STARTING
    over = ctrl.cfg.queue_timeout_s + 6
    ctrl.reconcile(now=T0 + over)
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["lost_reason"] == "queue_timeout"
    assert dead["queue_latency_s"] == over
    assert dead["queue_timeout"] is True
    assert ctrl.api.deleted == [rec["ref"]], "排队超时的 kernel 要删掉，别占配额"
    # 同 tick 已起接班：version（ref）换了新时间戳
    live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
    assert len(live) == 1
    assert live[0]["ref"] != dead["ref"]
    assert dead["successor_ref"] == live[0]["id"], "接班不留 pending 标记"
    assert len(api.pushed) == 2


def test_queue_timeout_respects_config_and_records_reason_in_public_row(tmp_path):
    ctrl, _api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    ctrl.cfg.queue_timeout_s = 300
    ctrl.cfg.provisioning = False  # 只看判死，不补池
    ctrl.reconcile(now=T0 + 301)
    dead = ctrl.store.get(rec["id"])
    assert dead["lost_reason"] == "queue_timeout"
    row = kl.public_row(dead)
    assert row["lost_reason"] == "queue_timeout"
    assert row["queue_latency_s"] == 301


def test_queue_latency_recorded_when_becoming_active(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    rec = ctrl.store.all()[0]
    api.statuses[rec["ref"]] = "running"
    ctrl.reconcile(now=T0 + 120)
    live = ctrl.store.get(rec["id"])
    assert live["status"] == kl.LEASE_ACTIVE
    assert live["queue_latency_s"] == 120
    assert not live.get("queue_timeout"), "成功激活不应留超时标记"


def test_successor_retry_uses_exponential_backoff(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, max_starts=1)
    assert ctrl._successor_delay(1) == ctrl.cfg.successor_backoff_s
    assert ctrl._successor_delay(2) == ctrl.cfg.successor_backoff_s * 2
    assert ctrl._successor_delay(50) == ctrl.cfg.successor_backoff_max_s

    rec = active_lease(ctrl)
    api.statuses[rec["ref"]] = "error"
    ctrl.reconcile(now=T0 + 60)  # 死亡；配额已尽 → 第 1 次失败并设退避
    dead = ctrl.store.get(rec["id"])
    assert dead["successor_needed"] is True
    assert dead["successor_attempts"] == 1
    assert dead["successor_backoff_s"] == ctrl.cfg.successor_backoff_s
    assert dead["successor_next_at"] == int(T0 + 60 + ctrl.cfg.successor_backoff_s)
    # 退避窗口内不重试
    ctrl.reconcile(now=T0 + 60 + 5)
    assert ctrl.store.get(rec["id"])["successor_attempts"] == 1
    assert len(api.pushed) == 1
    # 窗口到了 → 第 2 次失败，退避翻倍
    ctrl.reconcile(now=T0 + 60 + ctrl.cfg.successor_backoff_s)
    dead = ctrl.store.get(rec["id"])
    assert dead["successor_attempts"] == 2
    assert dead["successor_backoff_s"] == ctrl.cfg.successor_backoff_s * 2
    # 次日配额恢复 → 接班成功（新 version push）
    ctrl.reconcile(now=T0 + 86400 + 120)
    live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
    assert len(live) == 1
    assert live[0]["ref"] != dead["ref"]
    assert len(api.pushed) == 2


def test_successor_push_failure_counts_attempt_and_sets_backoff(tmp_path):
    """普通 successor 的 push 失败要像 lead/无号路径一样累计 attempts 并退避。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl)
    api.push_error = RuntimeError("no network")
    api.statuses[rec["ref"]] = "error"
    ctrl.reconcile(now=T0 + 60)
    dead = ctrl.store.get(rec["id"])
    assert dead["successor_needed"] is True
    assert dead["successor_attempts"] == 1
    assert dead["successor_backoff_s"] == ctrl.cfg.successor_backoff_s
    assert dead["successor_next_at"] == int(T0 + 60 + ctrl.cfg.successor_backoff_s)
    # 退避窗口内不重试，也不再多扣 starts 预算。
    used = ctrl.budget.used("balsercamps", T0 + 65)
    ctrl.reconcile(now=T0 + 65)
    assert ctrl.store.get(rec["id"])["successor_attempts"] == 1
    assert ctrl.budget.used("balsercamps", T0 + 65) == used
    # 窗口到期 → 第 2 次失败，退避翻倍。
    ctrl.reconcile(now=T0 + 60 + ctrl.cfg.successor_backoff_s)
    dead = ctrl.store.get(rec["id"])
    assert dead["successor_attempts"] == 2
    assert dead["successor_backoff_s"] == ctrl.cfg.successor_backoff_s * 2


def test_push_failure_leaves_no_lease_and_consumes_budget(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    api.push_error = RuntimeError("no network")
    summary = ctrl.reconcile(now=T0)
    assert summary["started"] == 0
    assert ctrl.store.all() == []
    assert ctrl.budget.used("balsercamps", T0) == 1
    assert "push_failed" in summary["last_error"]


def test_successor_prefers_another_enabled_account(tmp_path):
    first = make_account(tmp_path, "balsercamps", max_starts_per_day=1)
    second = make_account(tmp_path, "altacct", max_starts_per_day=10)
    ctrl, api, _ = make_ctrl(tmp_path, [first, second])
    rec = active_lease(ctrl)
    # 第一号当天配额已用尽（active_lease 用掉 1/1）。
    assert ctrl.budget.remaining("balsercamps", T0, 1) == 0
    api.statuses[rec["ref"]] = "error"
    ctrl.reconcile(now=T0 + 60)
    live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
    assert len(live) == 1
    assert live[0]["account"] == "altacct"
    assert live[0]["backend"] == "kaggle"  # 一等池接班仍裸 kaggle 注册


def test_no_successor_when_all_budgets_exhausted(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, max_starts=1)
    rec = active_lease(ctrl)
    api.statuses[rec["ref"]] = "error"
    ctrl.reconcile(now=T0 + 60)
    dead = ctrl.store.get(rec["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["successor_needed"] is True, "预算耗尽时保持待接班，下日重试"
    assert dead["successor_attempts"] >= 1
    assert len(ctrl.store.all()) == 1


# ── _pick_account 槽位占用回归（any→all）────────────────────────────────


def _active_lease_in_slot(ctrl, slot: int, started: float = T0, account=None) -> dict:
    account = account or ctrl.accounts[0]
    rec = ctrl._start_lease(account, started, slot=slot)
    assert rec is not None
    rec["status"] = kl.LEASE_ACTIVE
    rec["started"] = started
    rec["expires_at"] = int(started + ctrl.cfg.session_max_s)
    rec["drain_at"] = int(started + ctrl.cfg.drain_at_s)
    ctrl.store.upsert(rec)
    ctrl.api.statuses[rec["ref"]] = "running"
    return rec


def test_pick_account_with_free_slot_succeeds_and_successor_same_tick(tmp_path):
    """回归：max_concurrent=4 三槽 live 一槽退役 → pick 仍选该账号，
    同 tick 接班成功且 successor_attempts 保持 0（any 缺陷下整账号被跳过）。"""
    acct = make_account(tmp_path, "balsercamps", max_concurrent=4)
    ctrl, api, _ = make_ctrl(tmp_path, [acct])
    for slot in (0, 1, 2):
        _active_lease_in_slot(ctrl, slot)
    # 任一槽空闲即可 pick（不再是任一槽占用即跳过）
    assert ctrl._pick_account(T0).slug == "balsercamps"
    dying = _active_lease_in_slot(ctrl, 3)
    api.statuses[dying["ref"]] = "error"
    now = T0 + 60
    ctrl.reconcile(now=now)
    dead = ctrl.store.get(dying["id"])
    assert dead["status"] == kl.LEASE_LOST
    # 相位错峰（fix/kaggle-slot-stagger-20261214）：本相位刚提交过 → 接班排到下一相位，
    # 空槽仍然是“可 pick”的，只是不再同 tick 补位（同 tick 整批正是羊群同步的成因）。
    assert dead["successor_needed"] is True
    assert dead["stagger_wait_reason"] == "phase_pace"
    assert dead["successor_attempts"] == 0, "被相位挡住不算失败，不累计退避次数"
    interval = kl.stagger_interval_s(4, ctrl.cfg.session_max_s, kl.DEFAULT_STAGGER_QUEUE_EST_S)
    ctrl.reconcile(now=now + interval + 1)
    dead = ctrl.store.get(dying["id"])
    assert dead["successor_needed"] is False, "下一相位应接班"
    assert dead["successor_attempts"] == 0, "pick 成功不应累计退避次数"
    assert dead["successor_ref"], "应记录接班 ref"
    successor = ctrl.store.get(dead["successor_ref"])
    assert successor["status"] in kl.LIVE_STATUSES
    assert successor["slot"] == 3, "接班应补回退役的槽位"
    assert successor["predecessor"] == dead["id"]
    live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
    assert len(live) == 4


def test_pick_account_none_and_backoff_when_all_slots_live(tmp_path):
    """全槽 live 时不再 push；多代同槽的重复记录退役按“账号已满”算已覆盖。

    2026-12-14 successor 覆盖：退役时账号 live 数（本台之外）仍 >= max_concurrent
    就不需要接班——旧口径把这种“重复代”当成待接班（successor_needed=True + 指数
    退避），账号已经满票，推下去只能把 live 推过 max_concurrent。征活的那层语义
    （不再 push、live 不超上限、`_pick_account` 全槽占用时返回 None）不变。
    """
    acct = make_account(tmp_path, "balsercamps", max_concurrent=2)
    ctrl, api, _ = make_ctrl(tmp_path, [acct])
    _active_lease_in_slot(ctrl, 0)
    _active_lease_in_slot(ctrl, 1)
    # 同槽再起一个租约（时间戳不同 → ref 不同）：它退役后 slot0 仍被另一个 live 租约占用
    extra = _active_lease_in_slot(ctrl, 0, started=T0 + 60)
    assert ctrl._pick_account(T0 + 61) is None, "全槽占用才跳过账号"
    api.statuses[extra["ref"]] = "error"
    ctrl.reconcile(now=T0 + 120)
    dead = ctrl.store.get(extra["id"])
    assert dead["status"] == kl.LEASE_LOST
    assert dead["successor_needed"] is False, "账号 live 已满，不应再挂待接班"
    assert dead["successor_covered_by"] == "account_live"
    assert dead["successor_coverage"] == {
        "live_before": 3,
        "live_after": 2,
        "cap": 2,
    }
    assert dead["successor_attempts"] == 0, "不缺票就不该烧退避次数"
    assert not dead.get("successor_next_at"), "无待接班则没有退避时刻"
    live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
    assert len(live) == 2, "全槽占用不应再 push"


def test_pick_account_none_when_budget_exhausted(tmp_path):
    """预算耗尽（槽位尚有空闲）时 pick 返回 None。"""
    acct = make_account(tmp_path, "balsercamps", max_concurrent=2, max_starts_per_day=1)
    ctrl, _api, _ = make_ctrl(tmp_path, [acct], max_starts=1)
    _active_lease_in_slot(ctrl, 0)  # 用掉当天唯一配额，slot1 空闲
    assert ctrl._pick_account(T0) is None, "预算耗尽应跳过账号"


# ── starts 预算 ──────────────────────────────────────────────────────────


def test_budget_caps_at_ten_per_day(tmp_path):
    budget = kl.StartBudget(tmp_path / "b.json", 10)
    for i in range(10):
        assert budget.consume("balsercamps", T0) is True, i
    assert budget.consume("balsercamps", T0) is False
    assert budget.used("balsercamps", T0) == 10
    assert budget.remaining("balsercamps", T0) == 0
    assert budget.consume("other", T0) is True, "预算按账号独立"


def test_budget_resets_on_next_utc_day(tmp_path):
    budget = kl.StartBudget(tmp_path / "b.json", 10)
    assert budget.consume("balsercamps", T0) is True
    assert budget.used("balsercamps", T0) == 1
    nxt = T0 + 24 * 3600
    assert budget.used("balsercamps", nxt) == 0
    assert budget.consume("balsercamps", nxt) is True


def test_budget_persists_across_restart(tmp_path):
    path = tmp_path / "b.json"
    first = kl.StartBudget(path, 10)
    assert first.consume("balsercamps", T0) is True
    second = kl.StartBudget(path, 10)
    assert second.used("balsercamps", T0) == 1
    assert second.remaining("balsercamps", T0) == 9


def test_budget_file_is_0600(tmp_path):
    path = tmp_path / "b.json"
    kl.StartBudget(path, 10).consume("balsercamps", T0)
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600


# ── nonce / 秘密不泄漏 ───────────────────────────────────────────────────


def _scan_no_secret(root: Path, secret: str) -> None:
    for path in root.rglob("*"):
        if not path.is_file() or path.name.startswith(("state.json", "token-")):
            continue
        data = path.read_bytes()
        assert secret.encode() not in data, f"秘密泄漏到 {path}"


def test_dataset_nonce_channel_builds_private_claim_and_attaches_source(tmp_path, capsys):
    ctrl, api, issuer = make_ctrl(tmp_path, channel="dataset")
    ctrl.reconcile(now=T0)
    spec, env = api.pushed[0]

    assert issuer.calls == [("kaggle", 600)]
    assert len(api.dataset_created) == 1
    ref, payload = api.dataset_created[0]
    claim = json.loads(payload)
    assert ref == f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"
    assert claim == {
        "claim_backend": "kaggle",
        "claim_url": "http://127.0.0.1:8790/v1/executor/claim",
        "lease_id": "balsercamps/bridge-kaggle-balsercamps-1-20270115T080000",
        "nonce": NONCE,
        "register_name": "kaggle",
    }
    meta = json.loads((spec.workdir / "kernel-metadata.json").read_text())
    assert meta["dataset_sources"] == [ref]
    assert "BRIDGE_CLAIM_NONCE" not in env
    assert NONCE not in (spec.workdir / "script.py").read_text()
    assert NONCE not in json.dumps(meta)
    assert NONCE not in capsys.readouterr().err


def test_parse_dataset_status_tokens():
    assert kl.parse_dataset_status("ready") == "ready"
    assert kl.parse_dataset_status("READY\n") == "ready"
    assert kl.parse_dataset_status('{"status": "ready"}') == "ready"
    assert kl.parse_dataset_status("blobs_received") == "processing"
    assert kl.parse_dataset_status("reprocessing") == "processing"
    assert kl.parse_dataset_status("not_yet_persisted") == "processing"
    assert kl.parse_dataset_status("failed") == "failed"
    assert kl.parse_dataset_status("deleted") == "deleted"
    assert kl.parse_dataset_status("") == "unknown"
    assert kl.parse_dataset_status("something else") == "unknown"


def test_dataset_ready_processing_then_ready_waits_before_push(tmp_path, capsys):
    clock = [0.0]
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    ctrl, api, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=300,
        dataset_ready_poll_s=10.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api.dataset_status_sequence = ["processing", "blobs_received", "ready"]
    rec = ctrl._start_lease(ctrl.accounts[0], T0)
    assert rec is not None
    assert api.call_order == [
        "datasets_upsert",
        "datasets_status",
        "datasets_status",
        "datasets_status",
        "push",
    ], "必须等 dataset ready 后才 push kernel"
    assert api.dataset_status_calls == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"] * 3
    assert len(api.pushed) == 1
    assert sleeps == [10.0, 10.0]
    assert rec["dataset_ready_wait_s"] == 20
    assert ctrl.budget.used("balsercamps", T0) == 1
    err = capsys.readouterr().err
    assert "dataset_ready_wait_s=20.0" in err
    assert NONCE not in err
    assert FAKE_KEY not in err
    assert NONCE not in json.dumps(rec)


def test_dataset_ready_timeout_walks_push_failed_cleanup(tmp_path, capsys):
    clock = [0.0]

    def fake_sleep(seconds: float) -> None:
        clock[0] += seconds

    ctrl, api, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=30,
        dataset_ready_poll_s=10.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api.dataset_status_default = "processing"
    rec = ctrl._start_lease(ctrl.accounts[0], T0)
    assert rec is None
    assert api.pushed == [], "超时不得 push kernel"
    assert api.dataset_deleted == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"], "走既有 push_failed 清理删 dataset"
    assert ctrl.store.all() == []
    assert ctrl.budget.used("balsercamps", T0) == 1, "budget.consume 在 build 前的语义不变"
    assert ctrl._last_error.startswith("push_failed:TimeoutError")
    assert api.call_order[0] == "datasets_upsert"
    assert api.call_order[-1] == "datasets_delete"
    assert "push" not in api.call_order
    err = capsys.readouterr().err
    assert "dataset_ready_timeout" in err
    assert "dataset_ready_wait_s=30.0" in err
    assert NONCE not in err
    assert FAKE_KEY not in err


def test_dataset_ready_failed_status_walks_push_failed_cleanup(tmp_path, capsys):
    ctrl, api, _ = make_ctrl(tmp_path, channel="dataset")
    api.dataset_status_sequence = ["processing", "failed"]
    ctrl._sleep = lambda _s: None
    ctrl._monotonic = lambda: 0.0
    rec = ctrl._start_lease(ctrl.accounts[0], T0)
    assert rec is None
    assert api.pushed == []
    assert api.dataset_deleted == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"]
    assert ctrl._last_error.startswith("push_failed:RuntimeError")
    err = capsys.readouterr().err
    assert "dataset_ready_failed" in err
    assert NONCE not in err
    assert FAKE_KEY not in err


def test_dataset_ready_requires_claim_file_in_listing(tmp_path, capsys):
    clock = [0.0]
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    ctrl, _, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=300,
        dataset_ready_poll_s=10.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api = FakeApiWithFiles()
    api.dataset_status_default = "ready"
    api.dataset_files_sequence = [
        "ref,status,size,lastUpdated\nbalsercamps/bridge-nonce-0/other.txt,complete,1,2026-12-07\n",
        "ref,status,size,lastUpdated\nbalsercamps/bridge-nonce-0/bridge-claim.json,complete,1,2026-12-07\n",
    ]
    ctrl.api = api

    rec = ctrl._start_lease(ctrl.accounts[0], T0)

    assert rec is not None
    assert len(api.pushed) == 1, "claim 文件出现在清单后才 push"
    assert api.dataset_files_calls == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"] * 2
    assert sleeps == [10.0]
    assert rec["dataset_ready_wait_s"] == 10
    err = capsys.readouterr().err
    assert "file_missing=1" in err
    assert "dataset_ready_wait_s=10.0" in err
    assert NONCE not in err
    assert FAKE_KEY not in err


def test_dataset_ready_file_listing_timeout_cleans_up(tmp_path, capsys):
    clock = [0.0]

    def fake_sleep(seconds: float) -> None:
        clock[0] += seconds

    ctrl, _, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=30,
        dataset_ready_poll_s=10.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api = FakeApiWithFiles()
    api.dataset_status_default = "ready"
    api.dataset_files_default = (
        "ref,status,size,lastUpdated\nbalsercamps/bridge-nonce-0/other.txt,complete,1,2026-12-07\n"
    )
    ctrl.api = api

    rec = ctrl._start_lease(ctrl.accounts[0], T0)

    assert rec is None
    assert api.pushed == []
    assert api.dataset_deleted == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"]
    assert ctrl._last_error.startswith("push_failed:TimeoutError")
    err = capsys.readouterr().err
    assert "dataset_ready_timeout" in err
    assert "file_missing=1" in err
    assert NONCE not in err
    assert FAKE_KEY not in err


def test_stale_ready_version_is_not_accepted_until_nonce_advances(tmp_path, capsys):
    """旧版本 ready + 旧 claim 文件不得误判；nonce 推进到本次值后才 push。"""
    clock = [0.0]
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds

    ctrl, _, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=300,
        dataset_ready_poll_s=10.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api = FakeApiWithNonce(["nonce-from-previous-generation", NONCE])
    api.dataset_status_default = "ready"
    ctrl.api = api

    rec = ctrl._start_lease(ctrl.accounts[0], T0)

    ref = f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"
    assert rec is not None
    assert len(api.pushed) == 1
    assert api.dataset_nonce_calls == [ref, ref], "旧版本和新版本都必须读取远端 nonce 比对"
    assert api.call_order == [
        "datasets_upsert",
        "datasets_status",
        "datasets_fetch_file",
        "datasets_status",
        "datasets_fetch_file",
        "push",
    ]
    assert sleeps == [10.0]
    assert rec["dataset_ready_wait_s"] == 10
    err = capsys.readouterr().err
    assert "nonce_stale=1" in err
    assert "nonce_verified=1" in err
    assert NONCE not in err
    assert FAKE_KEY not in err
    assert NONCE not in json.dumps(rec)


def test_stale_nonce_ready_never_advances_times_out_and_cleans_up(tmp_path, capsys):
    """平台一直报 ready 但 claim 仍属旧版本：必须超时、不 push、走清理。"""
    clock = [0.0]

    def fake_sleep(seconds: float) -> None:
        clock[0] += seconds

    ctrl, _, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=30,
        dataset_ready_poll_s=10.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api = FakeApiWithNonce(["old-1", "old-2", "old-3", "old-4"])
    api.dataset_status_default = "ready"
    ctrl.api = api

    rec = ctrl._start_lease(ctrl.accounts[0], T0)

    ref = f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"
    assert rec is None
    assert api.pushed == []
    assert api.dataset_deleted == [ref]
    assert api.dataset_nonce_calls == [ref, ref, ref, ref]
    assert ctrl._last_error.startswith("push_failed:TimeoutError")
    err = capsys.readouterr().err
    assert "dataset_ready_timeout" in err
    assert "nonce_stale=1" in err
    assert "dataset_ready_wait_s=30.0" in err
    assert NONCE not in err


def test_dataset_settle_wait_happens_between_ready_and_push(tmp_path, capsys):
    """settle 等待必须落在 dataset 就绪核验之后、kernel push 之前。"""
    clock = [0.0]
    sleeps: list[float] = []
    api_holder: list[FakeApiWithNonce] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds
        if api_holder:
            api_holder[0].call_order.append("settle")

    ctrl, _, _ = make_ctrl(
        tmp_path,
        channel="dataset",
        dataset_ready_timeout_s=300,
        dataset_ready_poll_s=10.0,
        dataset_settle_s=15.0,
        sleep=fake_sleep,
        monotonic=lambda: clock[0],
    )
    api = FakeApiWithNonce([NONCE])
    api.dataset_status_default = "ready"
    ctrl.api = api
    api_holder.append(api)

    rec = ctrl._start_lease(ctrl.accounts[0], T0)

    assert rec is not None
    assert api.call_order == [
        "datasets_upsert",
        "datasets_status",
        "datasets_fetch_file",
        "settle",
        "push",
    ]
    assert sleeps == [15.0]
    assert rec["dataset_settle_wait_s"] == 15
    err = capsys.readouterr().err
    assert "dataset_settle_wait_s=15.0" in err
    assert NONCE not in err


def test_default_dataset_settle_window_is_within_policy():
    assert 10.0 <= kl.DEFAULT_DATASET_SETTLE_S <= 30.0
    assert kl.KaggleLeaseConfig().dataset_settle_s == kl.DEFAULT_DATASET_SETTLE_S


def test_dataset_file_listed_matches_basename_only():
    listing = "ref,status\nowner/slug/bridge-claim.json,complete,1,2026\n"
    assert kl.dataset_file_listed(listing, "bridge-claim.json") is True
    assert kl.dataset_file_listed(listing, "bridge-claim.json.bak") is False
    assert kl.dataset_file_listed("owner/slug/other.txt,complete", "bridge-claim.json") is False
    assert kl.dataset_file_listed("", "bridge-claim.json") is False


def test_cli_datasets_fetch_file_reads_claim_from_downloaded_zip(tmp_path, monkeypatch):
    api = kl.CliKaggleApi(bin="kaggle-fake")
    payload = json.dumps({"nonce": NONCE}).encode("utf-8")

    def fake_run(args: list[str], env: dict[str, str], timeout: int | None = None) -> str:
        assert args[:3] == ["datasets", "download", "-d"]
        target = Path(args[args.index("-p") + 1])
        slug = args[3].split("/")[-1]
        with zipfile.ZipFile(target / f"{slug}.zip", "w") as zf:
            zf.writestr(f"{slug}/bridge-claim.json", payload)
            zf.writestr(f"{slug}/other.txt", b"x")
        return ""

    monkeypatch.setattr(api, "_run", fake_run)
    assert api.datasets_fetch_file("balsercamps/bridge-nonce-0", "bridge-claim.json", {}) == payload
    assert kl.parse_claim_nonce(payload) == NONCE


def test_dataset_nonce_delete_fallback_after_grace(tmp_path, capsys):
    ctrl, api, _ = make_ctrl(
        tmp_path, channel="dataset", nonce_dataset_delete_grace_s=100
    )
    rec = ctrl._start_lease(ctrl.accounts[0], T0)
    assert rec is not None
    api.statuses[rec["ref"]] = "running"

    ctrl._tick_lease(rec, T0 + 1)
    assert api.dataset_deleted == [], "宽限期内不删"

    ctrl._tick_lease(rec, T0 + 101)
    assert api.dataset_deleted == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"]
    assert rec["nonce_dataset_deleted_at"] == int(T0 + 101)
    assert "nonce_dataset_delete_fallback" in capsys.readouterr().err


def test_dataset_nonce_is_not_deleted_until_claim_consumed(tmp_path):
    ctrl, api, issuer = make_ctrl(tmp_path, channel="dataset")
    rec = ctrl._start_lease(ctrl.accounts[0], T0)
    assert rec is not None
    assert rec["nonce_dataset"] == f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"
    api.statuses[rec["ref"]] = "running"

    ctrl._tick_lease(rec, T0 + 1)

    assert api.dataset_deleted == [], "claim 未消费前不得删 dataset（挂载快照竞态）"
    assert rec["nonce_dataset"] == f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"
    assert rec["nonce_dataset_deleted_at"] == 0

    issuer.consumed.add(NONCE)
    ctrl._tick_lease(rec, T0 + 2)

    assert api.dataset_deleted == [f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"]
    assert rec["nonce_dataset"] == ""
    assert rec["nonce_dataset_deleted_at"] == int(T0 + 2)


def test_dataset_delete_failure_is_recorded_without_secret(tmp_path, capsys):
    ctrl, api, issuer = make_ctrl(tmp_path, channel="dataset")
    rec = ctrl._start_lease(ctrl.accounts[0], T0)
    assert rec is not None
    issuer.consumed.add(NONCE)
    api.dataset_delete_error = RuntimeError(f"dataset unavailable {FAKE_KEY}")
    api.statuses[rec["ref"]] = "running"

    ctrl._tick_lease(rec, T0 + 1)

    assert rec["nonce_dataset"] == f"balsercamps/{kl.nonce_dataset_slug(0, T0)}"
    assert rec["nonce_dataset_deleted_at"] == 0
    assert rec["last_error"] == "dataset_delete_failed:RuntimeError"
    log = capsys.readouterr().err
    assert "dataset_delete_failed" in log
    assert "RuntimeError" in log
    assert FAKE_KEY not in log
    assert NONCE not in json.dumps(rec)


def test_nonce_never_written_to_kernel_files(tmp_path, capsys):
    ctrl, api, issuer = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    spec, env = api.pushed[0]

    script = (spec.workdir / "script.py").read_text()
    meta_text = (spec.workdir / "kernel-metadata.json").read_text()
    assert NONCE not in script
    assert NONCE not in meta_text
    # 代码里只有 env 变量名，没有值；script.py 是 bootstrap 的逐字节拷贝。
    assert script == (ROOT / "kaggle" / "bootstrap.py").read_text()

    # nonce 只在 push 子进程 env 里（env 模式）。
    assert env["BRIDGE_CLAIM_NONCE"] == NONCE
    assert env["BRIDGE_CLAIM_BACKEND"] == "kaggle"
    assert env["BRIDGE_CLAIM_URL"].endswith("/v1/executor/claim")
    assert "KAGGLE_KEY" in env  # 只进子进程 env
    assert "KAGGLE_API_TOKEN" in env
    assert FAKE_KEY not in meta_text

    # 状态文件 / 租约文件 / 日志都不含明文。
    _scan_no_secret(tmp_path, NONCE)
    _scan_no_secret(tmp_path, FAKE_KEY)
    err = capsys.readouterr().err
    assert NONCE not in err
    assert FAKE_KEY not in err


def test_secrets_mode_metadata_has_name_only(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, channel="secrets")
    ctrl.reconcile(now=T0)
    spec, env = api.pushed[0]
    meta = json.loads((spec.workdir / "kernel-metadata.json").read_text())
    assert meta["secrets"] == ["BRIDGE_CLAIM_NONCE"], "只写名字，不写明文"
    assert NONCE not in json.dumps(meta)
    assert env["BRIDGE_CLAIM_NONCE"] == NONCE


def test_lease_and_snapshot_never_contain_nonce(tmp_path):
    ctrl, _, _ = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    snap = ctrl.snapshot()
    assert NONCE not in json.dumps(snap)
    doc = (tmp_path / "kaggle-lease.json").read_text()
    assert NONCE not in doc
    state = (tmp_path / "state.json").read_text()
    assert NONCE not in state and FAKE_KEY not in state


def test_claim_issue_uses_kaggle_backend_and_ttl(tmp_path):
    ctrl, _, issuer = make_ctrl(tmp_path)
    ctrl.reconcile(now=T0)
    assert issuer.calls == [("kaggle", 600)]


def test_local_claim_issuer_uses_claim_store(tmp_path):
    import claim as claim_mod

    store = claim_mod.NonceStore(tmp_path / "claim-nonces.json")
    issuer = kl.LocalClaimIssuer(store)
    nonce = issuer.issue("kaggle", 600)
    assert isinstance(nonce, str) and len(nonce) >= 20
    assert store.consume(nonce, "kaggle") is True
    assert tmp_path.joinpath("claim-nonces.json").exists()
    assert nonce not in (tmp_path / "claim-nonces.json").read_text()


# ── 租约文件 / 收尾 ──────────────────────────────────────────────────────


def test_public_row_matches_colab_publish_keys():
    rec = {
        "backend": "kaggle-a", "account": "a", "id": "a/k", "status": "active",
        "role": "active", "draining": True, "draining_since": 5,
        "accelerator": "CPU", "endpoint": "", "expires_at": 9, "started": 1,
        "updated": 2, "degraded": False, "probe_failures": 0, "last_probe_at": 0,
        "last_error": "", "lost_reason": "",
    }
    row = kl.public_row(rec)
    expected = {
        "backend", "account", "kind", "id", "status", "degraded", "role",
        "draining", "draining_since", "accelerator", "endpoint",
        "expires_at", "started", "updated",
    }
    assert expected.issubset(set(row))
    for key in ("expires_at", "started", "updated", "draining_since"):
        assert isinstance(row[key], int), key
    assert row["kind"] == "kaggle"


def test_manual_stop_clears_successor(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path)
    ctrl.cfg.provisioning = False  # 人工停机后不自动补池
    rec = active_lease(ctrl)
    ctrl._retire(rec, "manual_stop", T0 + 30, lost=False)
    rec = ctrl.store.get(rec["id"])
    rec["successor_needed"] = False
    ctrl.store.upsert(rec)
    ctrl.reconcile(now=T0 + 60)
    assert ctrl.store.get(rec["id"])["status"] == kl.LEASE_STOPPED
    assert len(ctrl.store.all()) == 1, "手动停止不接班"


def test_kernel_builder_rejects_missing_bootstrap(tmp_path):
    builder = kl.KernelBuilder(tmp_path / "nope.py", root=tmp_path)
    acct = make_account(tmp_path)
    with pytest.raises(FileNotFoundError):
        builder.build(acct, "s", kl.KaggleLeaseConfig(), kl.KernelNonceChannel())


def test_empty_sentinel_marker_keeps_existing_drain_behavior(tmp_path, monkeypatch):
    marker = tmp_path / "sentinel.json"
    marker.write_text("{}")
    monkeypatch.setenv("COLAB_LAB_SENTINEL_STATE", str(marker))
    ctrl, api, _ = make_ctrl(
        tmp_path, session_count=lambda rec: 1, proactive_reclaim=True
    )
    rec = active_lease(ctrl)
    before = set(rec)
    ctrl._tick_lease(rec, T0 + ctrl.cfg.drain_at_s + 1)
    assert rec["draining"] is True
    assert "sentinel" not in set(rec) - before
    assert "skip_drain" not in rec


def test_marker_hit_applies_policy_and_allows_lost_takeover(tmp_path, monkeypatch):
    marker = tmp_path / "sentinel.json"
    ctrl, api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl)
    marker.write_text(json.dumps({"leases": {rec["id"]: {"provider": "kaggle", "slot": 2}}}))
    monkeypatch.setenv("COLAB_LAB_SENTINEL_STATE", str(marker))
    api.statuses[rec["ref"]] = "error"
    ctrl._tick_lease(rec, T0 + 1)
    assert rec["expires_at"] == int(T0 + 13 * 3600)
    assert rec["drain_at"] == rec["expires_at"]
    assert rec["skip_drain"] is True
    assert rec["sentinel_mode"] == "idle"  # generation 1
    assert rec["status"] == kl.LEASE_LOST
    assert rec["successor_needed"] is True


def test_marker_enables_slot_two_placeholder(tmp_path, monkeypatch):
    marker = tmp_path / "sentinel.json"
    marker.write_text(json.dumps({"leases": {"sentinel-id": {"provider": "kaggle"}}}))
    monkeypatch.setenv("COLAB_LAB_SENTINEL_STATE", str(marker))
    account = make_account(tmp_path, max_concurrent=3)
    ctrl, api, _ = make_ctrl(tmp_path, [account])
    # 相位门：多槽账号一个相位只提交一个 kernel（旧行为是同 tick 把空槽全部填满）。
    assert ctrl._ensure_pool(T0) == 1
    interval = kl.stagger_interval_s(3, ctrl.cfg.session_max_s, kl.DEFAULT_STAGGER_QUEUE_EST_S)
    assert ctrl._ensure_pool(T0 + interval - 1) == 0
    assert ctrl._ensure_pool(T0 + interval + 1) == 1
    # slot 2 是 sentinel 预留位：无论几个相位，都不会被普通租约占用。
    assert {int(row["slot"]) for row in ctrl.store.all()} == {0, 1}


def test_ensure_pool_starts_first_lease_despite_pending_successor_backoff(tmp_path):
    """0→1：pending successor 的 successor_next_at 在未来时不得挡住首台补池。"""
    ctrl, api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl)
    ctrl._retire(rec, "session_max", T0 + 30, lost=True)
    rec = ctrl.store.get(rec["id"])
    assert rec["successor_needed"] is True
    rec["successor_next_at"] = int(T0 + 3600)
    ctrl.store.upsert(rec)
    assert ctrl._live_count(ctrl.accounts[0], ctrl.store.all()) == 0
    assert ctrl._ensure_pool(T0 + 60) == 1, "0→1 不能被 successor 退避挡住"


def test_nonce_dataset_slug_is_unique_and_secret_free():
    first = kl.nonce_dataset_slug(0, T0)
    second = kl.nonce_dataset_slug(0, T0 + 0.001)
    assert first != second, "同一 slot 的连续两代必须拿到不同 dataset ref"
    assert first.startswith("bridge-nonce-0-")
    assert NONCE not in first
    assert NONCE not in second
    channel = kl.KernelNonceChannel("dataset")
    suffix = kl.nonce_dataset_slug_suffix(0, T0)
    assert channel.dataset_slug(0, suffix) == first


def test_successor_start_uses_isolated_nonce_dataset_ref(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, channel="dataset", max_starts=2)
    first = ctrl._start_lease(ctrl.accounts[0], T0)
    second = ctrl._start_lease(ctrl.accounts[0], T0 + 1)
    assert first is not None and second is not None
    assert first["nonce_dataset"] != second["nonce_dataset"]
    assert [ref for ref, _payload in api.dataset_created] == [
        first["nonce_dataset"],
        second["nonce_dataset"],
    ]
    assert len(api.pushed) == 2
    for rec, (spec, _env) in zip((first, second), api.pushed):
        meta = json.loads((spec.workdir / "kernel-metadata.json").read_text())
        assert meta["dataset_sources"] == [rec["nonce_dataset"]]

    first_dataset = first["nonce_dataset"]
    ctrl._retire(first, "kernel_error", T0 + 2, lost=True)
    assert api.dataset_deleted == [first_dataset]
    assert second["nonce_dataset"] not in api.dataset_deleted, "前代退役不得删掉后代仍在用的 dataset"


# —— 多槽位注册名：opt-in 对齐 relay-backends 模板，默认仍裸 kaggle（P1） ——


def _relay_template(name: str) -> dict:
    return json.loads((ROOT / "harness" / "relay-backends" / f"{name}.json").read_text())


def test_per_slot_register_names_align_relay_templates(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, channel="dataset")
    ctrl.cfg.per_slot_register_names = True
    rec0 = ctrl._start_lease(ctrl.accounts[0], T0, slot=0)
    rec1 = ctrl._start_lease(ctrl.accounts[0], T0, slot=3)
    assert rec0 is not None and rec1 is not None
    assert rec0["backend"] == "kaggle-balsercamps"
    assert rec1["backend"] == "kaggle-balsercamps-4"
    # 与模板名/端口口径对齐：slot0→19018，slot3→19022。
    assert rec0["backend"] == _relay_template("kaggle-balsercamps")["name"]
    assert rec1["backend"] == _relay_template("kaggle-balsercamps-4")["name"]
    assert _relay_template("kaggle-balsercamps-4")["listen"]["backend"] == 19022
    claims = [json.loads(payload) for _ref, payload in api.dataset_created]
    assert [c["register_name"] for c in claims] == [
        "kaggle-balsercamps",
        "kaggle-balsercamps-4",
    ]


def test_default_register_names_stay_bare_kaggle(tmp_path):
    ctrl, api, _ = make_ctrl(tmp_path, channel="dataset")
    rec0 = ctrl._start_lease(ctrl.accounts[0], T0, slot=0)
    rec1 = ctrl._start_lease(ctrl.accounts[0], T0, slot=3)
    assert rec0 is not None and rec1 is not None
    assert rec0["backend"] == rec1["backend"] == "kaggle"
    claims = [json.loads(payload) for _ref, payload in api.dataset_created]
    assert [c["register_name"] for c in claims] == ["kaggle", "kaggle"]


def test_register_name_collision_is_logged_once(tmp_path, capsys):
    ctrl, _api, _ = make_ctrl(tmp_path, channel="dataset")
    for slot in (0, 1):
        rec = ctrl._start_lease(ctrl.accounts[0], T0, slot=slot)
        assert rec is not None
        rec["status"] = kl.LEASE_ACTIVE
        ctrl.store.upsert(rec)
    capsys.readouterr()  # 丢掉起租约日志
    ctrl._log_register_collisions()
    err = capsys.readouterr().err
    assert "register_name_collision name=kaggle count=2" in err
    assert "slot=0" in err and "slot=1" in err
    # 冲突集合未变化：不重复刷屏。
    ctrl._log_register_collisions()
    assert capsys.readouterr().err == ""


# —— 多槽位注册名自动判定（production max_concurrent>1 → 逐槽位唯一名） ——


def test_multi_slot_account_auto_uses_per_slot_register_names(tmp_path):
    """5 槽位账号必须逐槽位起名：共用裸 kaggle 时 relay 只能挂 1 条隧道。

    这是“relay 18882 agents 恒为 1 / host 身份分钟级翻转”的代码级根因：
    注册名由 lease_id 派生恒为裸 kaggle，5 个槽位后到顶替，只剩 1 个 agent。
    """
    account = make_account(tmp_path, max_concurrent=5)
    ctrl, api, _ = make_ctrl(tmp_path, accounts=[account], channel="dataset")
    assert ctrl.cfg.per_slot_register_names is None, "未设 env 时应为自动（三态 None）"
    assert ctrl.cfg.per_slot_names_for(account) is True
    recs = [
        ctrl._start_lease(account, T0, slot=slot) for slot in range(5)
    ]
    assert all(rec is not None for rec in recs)
    names = [rec["backend"] for rec in recs]
    assert names == [
        "kaggle-balsercamps",
        "kaggle-balsercamps-2",
        "kaggle-balsercamps-3",
        "kaggle-balsercamps-4",
        "kaggle-balsercamps-5",
    ], names
    assert len(set(names)) == 5, "多槽位注册名必须两两不同，否则 relay 只能留 1 个"
    # 每份策略模板都必须有对应名字与独立后端端口（19018/19020-19023）。
    ports = [_relay_template(name)["listen"]["backend"] for name in names]
    assert ports == [19018, 19020, 19021, 19022, 19023]
    claims = [json.loads(payload) for _ref, payload in api.dataset_created]
    assert [c["register_name"] for c in claims] == names, "claim 下发名必须与租约行同名"


def test_single_slot_account_keeps_bare_kaggle_by_default(tmp_path):
    """单槽位部署行为不变：仍派生裸 kaggle（P1 白名单兼容）。"""
    account = make_account(tmp_path, max_concurrent=1)
    ctrl, api, _ = make_ctrl(tmp_path, accounts=[account], channel="dataset")
    assert ctrl.cfg.per_slot_names_for(account) is False
    rec = ctrl._start_lease(account, T0, slot=0)
    assert rec is not None
    assert rec["backend"] == "kaggle"
    claims = [json.loads(payload) for _ref, payload in api.dataset_created]
    assert [c["register_name"] for c in claims] == ["kaggle"]


def test_explicit_env_switch_overrides_auto_decision(tmp_path, monkeypatch):
    """env 显式开关压过自动判定：False 可退回单后端白名单，True 可强制逐槽位。"""
    account = make_account(tmp_path, max_concurrent=5)
    monkeypatch.setenv("KAGGLE_PER_SLOT_REGISTER_NAMES", "0")
    ctrl, _api, _ = make_ctrl(tmp_path, accounts=[account], channel="dataset")
    assert ctrl.cfg.per_slot_register_names is False
    assert ctrl.cfg.per_slot_names_for(account) is False
    rec = ctrl._start_lease(account, T0, slot=3)
    assert rec is not None and rec["backend"] == "kaggle"

    single = make_account(tmp_path, slug="solo", max_concurrent=1)
    monkeypatch.setenv("KAGGLE_PER_SLOT_REGISTER_NAMES", "1")
    ctrl2, _api2, _ = make_ctrl(tmp_path / "b", accounts=[single], channel="dataset")
    assert ctrl2.cfg.per_slot_register_names is True
    assert ctrl2.cfg.per_slot_names_for(single) is True
    rec2 = ctrl2._start_lease(single, T0, slot=2)
    assert rec2 is not None and rec2["backend"] == "kaggle-solo-3"


def test_invalid_env_value_falls_back_to_auto(tmp_path, monkeypatch):
    account = make_account(tmp_path, max_concurrent=3)
    monkeypatch.setenv("KAGGLE_PER_SLOT_REGISTER_NAMES", "maybe")
    ctrl, _api, _ = make_ctrl(tmp_path, accounts=[account], channel="dataset")
    assert ctrl.cfg.per_slot_register_names is None
    assert ctrl.cfg.per_slot_names_for(account) is True


def test_collision_hint_points_at_the_fix(tmp_path, capsys):
    """裸名冲突日志要给出可执行提示（否则“agents 只有 1 个”只能干看）。"""
    ctrl, _api, _ = make_ctrl(tmp_path, channel="dataset")
    for slot in (0, 1):
        rec = ctrl._start_lease(ctrl.accounts[0], T0, slot=slot)
        assert rec is not None
        rec["status"] = kl.LEASE_ACTIVE
        ctrl.store.upsert(rec)
    capsys.readouterr()
    ctrl._log_register_collisions()
    err = capsys.readouterr().err
    assert "register_name_collision name=kaggle count=2" in err
    assert "hint=shared_register_name" in err
    assert "KAGGLE_PER_SLOT_REGISTER_NAMES" in err or "max_concurrent" in err


# —— 健康口径：逐槽 relay /v1/health（问题清单 #45② / #47①） ————————————


def test_health_ok_follows_relay_probe_and_lease_state(tmp_path):
    """health_ok = relay /v1/health 200 且 lease active；503/超时 → False。"""
    ctrl, _api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl, started=T0 - 3600)
    ctrl._relay_health_probe = lambda r: True
    assert ctrl._health_ok_for(rec, T0) is True
    ctrl._relay_health_probe = lambda r: False
    assert ctrl._health_ok_for(rec, T0) is False
    # 非 active（排队/启动/终态）：不接活也不探端口 → null（由 state 说明）。
    starting = dict(rec, status=kl.LEASE_STARTING)
    ctrl._relay_health_probe = lambda r: True
    assert ctrl._health_ok_for(starting, T0) is None
    # 仍 active 但在排空：不接新会话 → False。
    assert ctrl._health_ok_for(dict(rec, draining=True), T0) is False


def test_health_ok_is_unknown_during_register_grace(tmp_path):
    ctrl, _api, _ = make_ctrl(tmp_path)
    rec = active_lease(ctrl, started=T0)
    ctrl._relay_health_probe = lambda r: False
    # 刚变 ACTIVE：REGISTER 尚未挂上，不能记 False。
    assert ctrl._health_ok_for(rec, T0 + 30) is None
    assert ctrl._health_ok_for(rec, T0 + ctrl.cfg.health_probe_grace_s + 1) is False


def test_health_ok_is_unknown_when_probe_cannot_resolve_port(tmp_path):
    """端口解析不到（无 relay-status/模板）→ None，不把“测不到”写成“不健康”。"""
    ctrl, _api, _ = make_ctrl(tmp_path)
    ctrl.cfg.health_relay_status_path = str(tmp_path / "no-relay-status.json")
    ctrl.cfg.health_backend_ports = {}
    rec = active_lease(ctrl, started=T0 - 3600)
    rec["backend"] = "kaggle-no-such-slot"
    ctrl.store.upsert(rec)
    assert ctrl._health_ok_for(rec, T0) is None


def test_relay_health_probe_maps_slot_ports_from_templates():
    ports = kl.default_health_backend_ports()
    assert ports["kaggle-balsercamps"] == 19018
    assert [ports[f"kaggle-balsercamps-{n}"] for n in (2, 3, 4, 5)] == [
        19020, 19021, 19022, 19023
    ]
    # 5 个槽位端口互不相同（逐槽探针的前提）。
    assert len({ports[f"kaggle-balsercamps{n}"] for n in ("", *("-" + str(i) for i in range(2, 6)))}) == 5


def _serve_once(payload: bytes, status: int = 200):
    """起一个只答一次 /v1/health 的本机 HTTP 服务，返回 (port, thread)。"""
    import http.server
    import threading

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802 — http.server 约定
            if self.path != "/v1/health":
                self.send_error(404)
                return
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_args):  # 静音测试输出
            return

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server.server_address[1], server, thread


def test_probe_relay_health_200_true_503_false():
    port, server, thread = _serve_once(b'{"ok": true, "name": "kaggle"}', 200)
    try:
        ok, detail = kl.probe_relay_health("127.0.0.1", port)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    assert ok is True, detail
    assert "status=200" in detail

    port, server, thread = _serve_once(b"no executor registered", 503)
    try:
        ok, detail = kl.probe_relay_health("127.0.0.1", port)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    assert ok is False, detail
    assert "status=503" in detail


def test_probe_relay_health_connection_refused_is_false():
    import socket

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()  # 端口已关闭 → 拒连
    ok, detail = kl.probe_relay_health("127.0.0.1", port, timeout_s=0.5)
    assert ok is False, detail
    assert "url=http://127.0.0.1:" in detail


def test_relay_health_probe_uses_relay_status_port(tmp_path):
    """relay-status 里的端口优先于模板（只读证据，不改端口分配）。"""
    port, server, thread = _serve_once(b'{"ok": true}', 200)
    try:
        ctrl, _api, _ = make_ctrl(tmp_path)
        ctrl.cfg.health_relay_status_path = str(tmp_path / "relay-status.json")
        (tmp_path / "relay-status.json").write_text(json.dumps({
            "updated": int(T0),
            "groups": [{
                "port": 19100,
                "backend_states": [{
                    "name": "kaggle-balsercamps-2",
                    "addr": f"127.0.0.1:{port}",
                    "listen": True,
                }],
            }],
        }))
        rec = {"id": "balsercamps/bridge-kaggle-balsercamps-2-20261212T000000",
               "backend": "kaggle-balsercamps-2"}
        ok, detail = kl.relay_health_probe(rec, ctrl.cfg, now=T0, ports={})
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
    assert ok is True, detail
    assert "source=relay-status" in detail
    assert str(port) in detail


def test_five_slots_publish_unique_names_and_per_slot_health(tmp_path, capsys):
    """5 个槽位逐槽发布：不塌成一条，health 日志能逐槽区分活/死。"""
    acct = make_account(tmp_path, "balsercamps", max_concurrent=5)
    healthy = {0, 1, 3, 4}
    ctrl, _api, _ = make_ctrl(tmp_path, [acct])
    ctrl.cfg.state_dir = str(tmp_path)
    ctrl.cfg.provisioning = False
    ctrl._relay_health_probe = lambda rec: int(rec.get("slot") or 0) in healthy
    for slot in range(5):
        _active_lease_in_slot(ctrl, slot, started=T0 - 3600)
    capsys.readouterr()
    now = T0
    ctrl._publish_provider_status(now)

    doc = json.loads(
        (tmp_path / "provider-status" / "kaggle.json").read_text()
    )
    assert len(doc["backends"]) == 5
    assert len({b["instance_id"] for b in doc["backends"]}) == 5
    assert [b["health_ok"] for b in doc["backends"]] == [True, True, False, True, True]
    names = {b["name"] for b in doc["backends"]}
    assert names == {
        "kaggle-balsercamps",
        "kaggle-balsercamps-2",
        "kaggle-balsercamps-3",
        "kaggle-balsercamps-4",
        "kaggle-balsercamps-5",
    }
    health = [e for e in doc["events"] if e["event"] == "health"]
    assert len(health) == 5, "首见逐槽各记一条 health"
    assert {e["instance_id"] for e in health} == set(doc["backends"][i]["instance_id"] for i in range(5))
    assert [e["detail"] for e in health] == [
        "health_ok=True", "health_ok=True", "health_ok=False", "health_ok=True", "health_ok=True"
    ]
    err = capsys.readouterr().err
    assert "health_ok=False" in err
    assert "kaggle-balsercamps-3" in err, "health 日志必须能定位到具体槽位"


# ── 后继提前推送 lead time（2026-12-13 问题 #45） ────────────────────────
#
# 背景：queue_latency 实测 4.6–5.4h（p95 5.4h），旧策略只在 retire 之后才 push
# successor，4 个 active 集中到期时接续缺口 = queue 时长。新策略：active 进入
# expires-6h 窗口就提前推，同槽已有 starting successor 不重复推，推不出去打
# ALERT（同槽每小时一条）。


def test_successor_lead_default_is_four_hours_and_cannot_go_below():
    """PLAN 口径：锚 drain_at、lead = max(5.2h 下限, queue p95 + 1h margin)；相位 3.4h、提交硬底 4h。"""
    cfg = kl.KaggleLeaseConfig()
    assert kl.SUCCESSOR_LEAD_MIN_S == int(5.2 * 3600)
    assert kl.DEFAULT_SUCCESSOR_LEAD_S == int(5.2 * 3600)
    assert kl.DEFAULT_SUCCESSOR_LEAD_MARGIN_S == 3600
    assert cfg.successor_lead_s == int(5.2 * 3600)
    assert cfg.successor_lead_margin_s == 3600
    assert cfg.successor_lead_alert_s == 3600
    assert cfg.successor_lead_alert_horizon_s == int(5.2 * 3600)
    assert cfg.stagger_min_push_gap_s == kl.DEFAULT_STAGGER_MIN_PUSH_GAP_S == 4 * 3600
    assert kl.DEFAULT_STAGGER_MIN_INTERVAL_S == 0
    # 配置写小了也按 5.2h 下限执行；写大了（8h）尊重配置。
    assert kl.clamp_successor_lead_s(3600) == int(5.2 * 3600)
    assert kl.clamp_successor_lead_s(0) == int(5.2 * 3600)
    assert kl.clamp_successor_lead_s("bogus") == int(5.2 * 3600)
    assert kl.clamp_successor_lead_s(10 * 3600) == 10 * 3600


def test_successor_lead_configurable_via_accounts_file_and_env(tmp_path, monkeypatch):
    path = tmp_path / "accounts.json"
    path.write_text(
        json.dumps({"lease": {"successor_lead_s": 3600, "successor_lead_adaptive": False}})
    )
    cfg = kl.load_lease_config(path)
    assert cfg.successor_lead_s == int(5.2 * 3600), "低于下限应被夹到 5.2h"
    assert cfg.successor_lead_adaptive is False
    path.write_text(json.dumps({"lease": {"successor_lead_s": 28800}}))
    assert kl.load_lease_config(path).successor_lead_s == 28800
    # 仓内账号配置显式带 lease 旋钮（部署默认值可核对；先于 env 断言，避免 env 污染）。
    repo = kl.load_lease_config(ROOT / "harness" / "kaggle-accounts.json")
    assert repo.successor_lead_s == int(5.2 * 3600)
    assert repo.successor_lead_margin_s == 3600
    assert repo.successor_lead_alert_horizon_s == int(5.2 * 3600)
    assert repo.stagger_min_push_gap_s == 4 * 3600
    monkeypatch.setenv("KAGGLE_SUCCESSOR_LEAD_S", "32400")
    assert kl.load_lease_config(path).successor_lead_s == 32400


def test_adaptive_lead_uses_queue_p95_but_never_below_four_hours():
    # PLAN 口径：queue p95≈3h + margin 1h = 4h < 5.2h 下限，按下限 5.2h，source=config。
    lead, detail = kl.adaptive_successor_lead_s(4 * 3600, [int(3 * 3600)] * 5)
    assert lead == int(5.2 * 3600)
    assert detail["p95_s"] == int(3 * 3600)
    assert detail["source"] == "config"
    # p95 涨到 5.4h：自适应抬到 5.4h + 1h margin（高于 5.2h 下限）。
    lead, detail = kl.adaptive_successor_lead_s(4 * 3600, [int(5.4 * 3600)] * 5)
    assert lead == int(5.4 * 3600) + kl.DEFAULT_SUCCESSOR_LEAD_MARGIN_S
    assert detail["adaptive"] is True
    assert detail["source"] == "queue_p95"
    # 样本不足：只用配置值/下限。
    lead, detail = kl.adaptive_successor_lead_s(4 * 3600, [int(7 * 3600)])
    assert lead == int(5.2 * 3600) and detail["samples"] == 1


def test_lead_successor_pushed_four_hours_before_drain(tmp_path):
    """drain 前 >=4h 就推 successor（锚 drain_at，不再锚 expires_at）。

    2026-12-15 改口径：lead 锚点从 ``expires_at`` 改成 ``drain_at``，下限 4h，
    margin 默认 1h。相位门仍只在「等相位会丢覆盖」时让路（expiry_override）。
    """
    acct = make_account(tmp_path, max_concurrent=2)
    ctrl, api, _ = make_ctrl(tmp_path, [acct])
    ctrl.cfg.provisioning = False  # 隔离 lead 推送，不让 _ensure_pool 先填空槽
    rec = _active_lease_in_slot(ctrl, 0)
    anchor = rec["drain_at"]
    pushes = len(api.pushed)
    # 距离 drain 还有 5.2h+1min：不在窗口，不 push。
    ctrl.reconcile(now=anchor - kl.SUCCESSOR_LEAD_MIN_S - 60)
    assert len(api.pushed) == pushes
    # 进入 5.2h 窗口：2 槽 → 相位 8.5h，等到下一相位（T0+8.5h）才推会让后继
    # ready（8.5h+5h）晚于前代离场 → 覆盖会丢，相位门必须让路（expiry_override）。
    interval = kl.stagger_interval_s(2, ctrl.cfg.session_max_s, kl.DEFAULT_STAGGER_QUEUE_EST_S)
    now = anchor - kl.SUCCESSOR_LEAD_MIN_S + 1
    ctrl.reconcile(now=now)
    assert len(api.pushed) == pushes + 1, "lead 窗口内的首 tick 就要 push（覆盖优先）"
    pred = ctrl.store.get(rec["id"])
    assert pred["lead_successor_ref"], "覆盖优先：必须产生 lead 后继"
    assert pred.get("lead_successor_stagger_reason") in (None, ""), "没有被相位挡下"
    assert pred["lead_remaining_s"] == int(anchor - now)
    ov = pred["lead_successor_expiry_override"]
    assert ov["anchor"] == "drain_at"
    assert ov["anchor_at"] == int(anchor)
    assert ov["expires_at"] == int(anchor), "override 审计里的锚点 = drain_at"
    assert ov["deferred_until_at"] == int(T0 + interval), "被跳过的相位时刻留档可审计"
    queue_est = kl.DEFAULT_STAGGER_QUEUE_EST_S
    margin = ctrl.cfg.successor_lead_margin_s
    # 最晚提交时刻 = drain(离场) - queue_est(5h) - margin(1h)；相位时刻已晚于它 → 必须现在推。
    assert ov["lead_deadline_at"] == int(anchor) - queue_est - margin
    assert ov["coverage_deadline_at"] == ov["lead_deadline_at"]
    assert ov["ready_if_deferred_at"] == int(T0 + interval + queue_est)
    assert ov["deferred_until_at"] > ov["lead_deadline_at"], "等相位已来不及：才允许破相"
    succ = ctrl.store.get(pred["lead_successor_ref"])
    assert succ["status"] == kl.LEASE_STARTING
    assert succ["predecessor"] == pred["id"]
    assert succ["slot"] == 1, "提前推送使用空闲槽，不抢 active 的槽"
    # 快照暴露 lead 策略（锚 drain_at）+ 每槽窗口状态，供部署后扫描核验 gate。
    snap = ctrl.snapshot(now=now)
    assert snap["successor_lead"]["effective_s"] == kl.SUCCESSOR_LEAD_MIN_S
    assert snap["successor_lead"]["anchor"] == "drain_at"
    row = [r for r in snap["leases"] if r["id"] == pred["id"]][0]
    assert row["in_lead_window"] is True
    assert row["has_live_successor"] is True
    assert row["drain_at"] == int(anchor)


def test_lead_successor_keeps_phase_when_queue_has_slack(tmp_path):
    """反向保证：queue 有富余时相位仍然是闸门（expiry_override 不是万能放行）。

    同一个 2 槽/4h lead 场景，把 queue_est 覆盖成 2.5h：相位间隔变成 7.25h
    （> lead 4h），最晚提交时刻 ``drain-2.5h-1h``，等到下一个相位（7.25h）推仍能
    在离场前排上 → 相位门必须继续 ``phase_pace``，并把等待原因写进审计字段。
    """
    acct = make_account(tmp_path, max_concurrent=2)
    ctrl, api, _ = make_ctrl(tmp_path, [acct])
    ctrl.cfg.provisioning = False
    ctrl.cfg.stagger_queue_est_s = 9000
    rec = _active_lease_in_slot(ctrl, 0)
    anchor = rec["drain_at"]
    pushes = len(api.pushed)
    ctrl.reconcile(now=anchor - kl.SUCCESSOR_LEAD_MIN_S + 1)
    assert len(api.pushed) == pushes, "queue 有富余：相位优先，不提前偷跑"
    pred = ctrl.store.get(rec["id"])
    assert pred.get("lead_successor_ref") in (None, "")
    assert pred["lead_successor_stagger_reason"] == "phase_pace"
    interval = kl.stagger_interval_s(2, ctrl.cfg.session_max_s, ctrl.cfg.stagger_queue_est_s)
    now = T0 + interval + 1
    ctrl.reconcile(now=now)
    assert len(api.pushed) == pushes + 1, "下一个相位立刻补上"
    pred = ctrl.store.get(rec["id"])
    assert pred["lead_successor_ref"]
    assert pred["lead_successor_at"] == int(now)
    assert "lead_successor_expiry_override" not in pred, "有富余时不留破相审计痕迹"
    # 逃生开关：关掉仲裁即回到“相位优先”的旧语义。
    off = tmp_path / "off"
    off.mkdir()
    ctrl2, api2, _ = make_ctrl(off, [make_account(off, max_concurrent=2)])
    ctrl2.cfg.provisioning = False
    ctrl2.cfg.stagger_expiry_override = False
    rec2 = _active_lease_in_slot(ctrl2, 0)
    pushes2 = len(api2.pushed)
    ctrl2.reconcile(now=rec2["drain_at"] - kl.SUCCESSOR_LEAD_MIN_S + 1)
    assert len(api2.pushed) == pushes2
    assert ctrl2.store.get(rec2["id"])["lead_successor_stagger_reason"] == "phase_pace"


def test_lead_successor_not_repeated_when_slot_already_has_starting_successor(tmp_path):
    acct = make_account(tmp_path, max_concurrent=2)
    ctrl, api, _ = make_ctrl(tmp_path, [acct])
    ctrl.cfg.provisioning = False
    rec = _active_lease_in_slot(ctrl, 0)
    # 同槽已有 starting successor（另一槽、predecessor 指向该 active）。
    succ = ctrl._start_lease(acct, T0 - 60, slot=1, predecessor=rec)
    assert succ is not None and succ["status"] == kl.LEASE_STARTING
    pushes = len(api.pushed)
    now = rec["drain_at"] - kl.SUCCESSOR_LEAD_MIN_S + 1
    ctrl.reconcile(now=now)
    assert len(api.pushed) == pushes, "已有 starting successor 不得重复推"
    # 退休时同样不重复推：接班直接复用已启动的后继。
    ctrl._retire(ctrl.store.get(rec["id"]), "session_max", now, lost=False)
    dead = ctrl.store.get(rec["id"])
    assert dead["successor_needed"] is False
    assert dead["successor_reused"] is True
    assert dead["successor_ref"] == succ["id"]
    ctrl.reconcile(now=now + 60)
    assert len(api.pushed) == pushes, "退休后也不得二次 push"


def test_lead_alert_fires_once_per_slot_per_hour(tmp_path, capsys):
    acct = make_account(tmp_path, max_concurrent=1)  # 满并发：推不出去
    ctrl, api, _ = make_ctrl(tmp_path, [acct])
    ctrl.cfg.provisioning = False
    rec = _active_lease_in_slot(ctrl, 0)
    pushes = len(api.pushed)
    now = rec["drain_at"] - kl.SUCCESSOR_LEAD_MIN_S + 1
    ctrl.reconcile(now=now)
    err = capsys.readouterr().err
    assert "ALERT successor_lead_short" in err
    assert "reason=at_max_concurrent" in err
    assert f"slot=0" in err and f"account={acct.slug}" in err
    assert len(api.pushed) == pushes, "满并发不得 push"
    # 1 分钟内重复扫描：同槽抑制，不再打 ALERT。
    ctrl.reconcile(now=now + 60)
    assert "ALERT successor_lead_short" not in capsys.readouterr().err
    alerting = ctrl.store.get(rec["id"])
    assert alerting["successor_alert_count"] == 1
    assert alerting["successor_alert_suppressed"] >= 1
    # 超过 1h 抑制窗口：允许再报一条。
    ctrl.reconcile(now=now + 3601)
    assert "ALERT successor_lead_short" in capsys.readouterr().err


def test_lead_time_keeps_a_worker_active_through_48h(tmp_path):
    """48h 滚动时序：queue 实测 5.4h → 自适应 lead 6.4h 时单链不出现空窗。

    2026-12-15 口径：lead 锚 ``drain_at``，自适应 = max(4h 下限, queue p95 + 1h)。
    状态文件里近 7 天有实测 queue_latency=5.4h 的样本（生产常态）→ lead=6.4h；
    在 ``drain-6.4h`` 推 successor，排队 5.4h 后在 ``drain-1h`` 就绪，前代退休前
    已接上，48h 内 active 数从未为 0。
    """
    queue_s = int(5.4 * 3600)
    acct = make_account(tmp_path, max_concurrent=2, max_starts_per_day=20)
    clock = [T0]
    ctrl, api, _ = make_ctrl(
        tmp_path,
        [acct],
        clock=lambda: clock[0],
        session_count=lambda rec: 1,
    )
    ctrl.cfg.provisioning = False
    # 近 7 天实测 queue_latency 样本（生产状态文件常态）→ 自适应 lead = 5.4h+1h。
    for i in range(kl.QUEUE_LATENCY_MIN_SAMPLES):
        ctrl.store.upsert(
            {
                "id": f"balsercamps/history-queue-sample-{i}",
                "account": acct.slug,
                "slot": 0,
                "status": kl.LEASE_STOPPED,
                "queue_latency_s": queue_s,
                # 历史样本必须曾完成排队（观测到 RUNNING）才进清洗后的样本池。
                "queue_completed": True,
                "queue_latency_censored": False,
                "started": T0 - 3600 - i - queue_s,
                "started_at": T0 - 3600 - i - queue_s,
                "activated_at": T0 - 3600 - i - queue_s,
                "created": T0 - 3600 - i - queue_s,
                "updated": T0 - 3600 - i,
            }
        )
    first = active_lease(ctrl, started=T0)
    push_times = {first["ref"]: T0}
    min_active = 10**9
    max_active = 0
    for step in range(1, int(48 * 3600 / 1800) + 1):
        now = T0 + step * 1800
        clock[0] = now
        # 本轮 reconcile 可能 push 新 kernel：按观测时刻记 push 时间。
        for spec, _env in api.pushed:
            push_times.setdefault(spec.ref, now)
        # 排队满 5.4h 才转 RUNNING（平台 queue 实测口径）。
        for ref, pushed_at in push_times.items():
            if api.statuses.get(ref) == "queued" and now >= pushed_at + queue_s:
                api.statuses[ref] = "running"
        ctrl.reconcile(now=now)
        rows = ctrl.store.all()
        active = sum(1 for r in rows if r.get("status") == kl.LEASE_ACTIVE)
        min_active = min(min_active, active)
        max_active = max(max_active, active)
    assert len(api.pushed) >= 4, "48h 内应完成多代接班"
    assert min_active >= 1, "任何 tick 都必须至少有一个 active（lead 覆盖 queue）"
    assert max_active <= 2, "交接窗口最多 1 个 successor 并行，不能无限堆叠"


def test_lead_push_respects_starts_budget(tmp_path, capsys):
    acct = make_account(tmp_path, max_concurrent=2, max_starts_per_day=1)
    ctrl, api, _ = make_ctrl(tmp_path, [acct], max_starts=1)
    ctrl.cfg.provisioning = False
    rec = _active_lease_in_slot(ctrl, 0)  # 用掉当天唯一 starts 配额
    pushes = len(api.pushed)
    ctrl.reconcile(now=rec["drain_at"] - kl.SUCCESSOR_LEAD_MIN_S + 1)
    assert len(api.pushed) == pushes, "starts 预算耗尽不得提前 push"
    err = capsys.readouterr().err
    assert "ALERT successor_lead_short" in err and "reason=budget_exhausted" in err
