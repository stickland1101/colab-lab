#!/usr/bin/env python3
"""生命周期状态机 + leased adapter 对齐测试。

覆盖：onboard 四门通过->active；任一门失败->failed 可重试且不重复
provision；offboard 顺序 drain->deregister->destroy->revoke 且幂等；
状态跨实例恢复；token 不落盘；dash 数据含 balance/runway/state；
colab/kaggle/modelscope adapter 只做接口对齐（假控制器注入）。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import provider_lifecycle as pl  # noqa: E402
import providers as prov  # noqa: E402

TOKEN = "relay-token-sentinel-DO-NOT-LEAK"


class FakeProvider(prov.Provider):
    name = "fakebox"
    kind = prov.KIND_RESIDENT
    profile = prov.PROFILE_VM_SYSTEMD

    def __init__(self) -> None:
        self.events: list[str] = []
        self.provision_calls = 0
        self.bootstrap_calls = 0
        self.health_ok = True
        self.pause_calls = 0

    def provision(self, spec):
        self.provision_calls += 1
        self.events.append("provision")
        return prov.Instance(
            id="inst-1",
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=spec.name,
            exec_endpoint="fakebox:inst-1",
            region=spec.region,
            size=spec.size,
        )

    def bootstrap(self, instance, profile="", token_delivery="file", **kw):
        self.bootstrap_calls += 1
        self.events.append("bootstrap")
        # 断言 token 只在 kw 里以参数形式传入（不拼进任何字符串）
        assert kw.get("token") == TOKEN or kw.get("nonce")
        return {"profile": profile or instance.profile, "rc": 0}

    def health(self, instance):
        return prov.HealthResult(ok=self.health_ok, status="ok" if self.health_ok else "down")

    def pause(self, instance):
        self.pause_calls += 1
        self.events.append("pause")
        return {"paused": True}

    def resume(self, instance):
        self.events.append("resume")
        return {"resumed": True}

    def destroy(self, instance):
        self.events.append("destroy")
        return {"destroyed": True}

    def deregister(self, instance):
        self.events.append("deregister")
        return {"deregistered": True}

    def revoke_token(self, instance):
        self.events.append("revoke")
        return {"revoked": True}

    def balance(self):
        return {"amount": 100.0, "runway_h": 12.5}


def make_lifecycle(tmp_path, provider: FakeProvider, **kw) -> pl.ProviderLifecycle:
    kw.setdefault("session_turn_check", lambda inst: True)
    kw.setdefault("register_check", lambda inst: True)
    return pl.ProviderLifecycle(provider, tmp_path / "lifecycle.json", **kw)


def spec() -> prov.ProvisionSpec:
    return prov.ProvisionSpec(provider="fakebox", name="fb-1", region="r1", size="s")


# —— onboard ——


def test_onboard_happy_path_four_gates(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    rec = lc.onboard(spec())
    assert rec["state"] == pl.STATE_ACTIVE
    gates = rec["gates"]
    assert gates[pl.GATE_HEALTH]["ok"] is True
    assert gates[pl.GATE_SESSION_TURN]["ok"] is True
    assert gates[pl.GATE_BUILD_TIMING]["ok"] is True
    assert gates[pl.GATE_PAUSE_MIGRATION]["ok"] is True
    # token 不落盘
    raw = (tmp_path / "lifecycle.json").read_text()
    assert TOKEN not in raw
    assert (tmp_path / "lifecycle.json").stat().st_mode & 0o777 == 0o600


def test_onboard_idempotent_and_resume_from_disk(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    lc.onboard(spec())
    rec2 = lc.onboard(spec())
    assert rec2["state"] == pl.STATE_ACTIVE
    assert provider.provision_calls == 1
    # 新实例读盘恢复
    lc2 = make_lifecycle(tmp_path, FakeProvider())
    restored = lc2.get_record("fakebox", "fb-1")
    assert restored["state"] == pl.STATE_ACTIVE
    assert restored["instance"]["id"] == "inst-1"


def test_gate_failure_retryable_without_reprovision(tmp_path):
    provider = FakeProvider()
    provider.health_ok = False
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    rec = lc.onboard(spec())
    assert rec["state"] == pl.STATE_FAILED
    assert rec["retryable"] is True
    assert pl.GATE_HEALTH in rec["failed_stage"]
    # 修好后重试：不重复 provision/bootstrap
    provider.health_ok = True
    rec2 = lc.retry("fakebox", "fb-1")
    assert rec2["state"] == pl.STATE_ACTIVE
    assert provider.provision_calls == 1
    assert provider.bootstrap_calls == 1


def test_session_turn_gate_failure(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(
        tmp_path, provider,
        token_source=lambda delivery: TOKEN,
        session_turn_check=lambda inst: False,
    )
    rec = lc.onboard(spec())
    assert rec["state"] == pl.STATE_FAILED
    assert rec["gates"][pl.GATE_SESSION_TURN]["ok"] is False


def test_build_timing_gate_failure(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN, build_budget_s=-1.0)
    rec = lc.onboard(spec())
    assert rec["state"] == pl.STATE_FAILED
    assert rec["gates"][pl.GATE_BUILD_TIMING]["ok"] is False


def test_missing_session_probe_is_skipped_not_faked(tmp_path):
    provider = FakeProvider()
    lc = pl.ProviderLifecycle(provider, tmp_path / "lifecycle.json", token_source=lambda d: TOKEN)
    rec = lc.onboard(spec())
    assert rec["state"] == pl.STATE_ACTIVE
    assert rec["gates"][pl.GATE_SESSION_TURN]["ok"] is None  # skipped 明示，不伪造


def test_unsupported_pause_gate_skipped(tmp_path):
    class NoPause(FakeProvider):
        def pause(self, instance):
            raise prov.ProviderError("no pause")

    provider = NoPause()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    rec = lc.onboard(spec())
    assert rec["state"] == pl.STATE_ACTIVE
    assert rec["gates"][pl.GATE_PAUSE_MIGRATION]["ok"] is None


# —— offboard ——


def test_offboard_order_and_idempotence(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    lc.onboard(spec())
    provider.events.clear()
    rec = lc.offboard("fakebox", "fb-1")
    assert rec["state"] == pl.STATE_DESTROYED
    assert provider.events == ["deregister", "destroy", "revoke"]
    assert rec["gates"]["drain"]["ok"] is True
    rec2 = lc.offboard("fakebox", "fb-1")
    assert rec2["state"] == pl.STATE_DESTROYED
    assert provider.events == ["deregister", "destroy", "revoke"]  # 不重复


def test_drain_gate_blocks_offboard(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(
        tmp_path, provider,
        token_source=lambda delivery: TOKEN,
        drain_check=lambda inst: False,
    )
    lc.onboard(spec())
    provider.events.clear()
    rec = lc.offboard("fakebox", "fb-1")
    assert rec["state"] == pl.STATE_FAILED
    assert "destroy" not in provider.events


def test_pause_resume_lifecycle(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    lc.onboard(spec())
    assert lc.pause("fakebox", "fb-1")["state"] == pl.STATE_PAUSED
    assert lc.resume("fakebox", "fb-1")["state"] == pl.STATE_ACTIVE


# —— dash ——


def test_dash_state_publishes_balance_runway_state(tmp_path):
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    lc.onboard(spec())
    dash_path = tmp_path / "dash.json"
    dash = lc.publish_dash_state(dash_path, name="fb-1")
    assert dash["state"] == pl.STATE_ACTIVE
    assert dash["balance"] == {"amount": 100.0, "runway_h": 12.5}
    assert dash["runway_h"] == 12.5
    on_disk = json.loads(dash_path.read_text())
    assert on_disk["provider"] == "fakebox"
    assert TOKEN not in dash_path.read_text()


def test_dash_state_matches_frozen_contract_schema(tmp_path):
    # 冻结契约：provider/kind/updated_at/backends/events 必备，
    # backends 子项含 name/state/exec_endpoint/region/size/balance，
    # events 子项含 ts/kind/note；旧扁平键向后兼容保留。
    provider = FakeProvider()
    lc = make_lifecycle(tmp_path, provider, token_source=lambda delivery: TOKEN)
    lc.onboard(spec())
    lc.onboard(prov.ProvisionSpec(provider="fakebox", name="fb-2", region="r1", size="s"))
    dash_path = tmp_path / "dash.json"
    dash = lc.publish_dash_state(dash_path, name="fb-1")
    # —— 契约键集 ——
    assert {"provider", "kind", "updated_at", "backends", "events"} <= set(dash)
    assert dash["provider"] == "fakebox"
    assert dash["kind"] == prov.KIND_RESIDENT
    assert isinstance(dash["updated_at"], int)
    assert dash["updated_at"] == dash["updated"]  # 与旧键同值
    # —— backends：该 provider 全部记录，按 name 定序 ——
    assert isinstance(dash["backends"], list)
    assert [b["name"] for b in dash["backends"]] == ["fb-1", "fb-2"]
    fb1 = dash["backends"][0]
    assert fb1["state"] == pl.STATE_ACTIVE
    assert fb1["exec_endpoint"] == "fakebox:inst-1"
    assert fb1["region"] == "r1" and fb1["size"] == "s"
    assert fb1["balance"] == {"amount": 100.0, "runway_h": 12.5}
    # —— events：history 映射为 {ts,kind,note} ——
    assert isinstance(dash["events"], list) and dash["events"]
    for ev in dash["events"]:
        assert {"ts", "kind", "note"} <= set(ev)
        assert isinstance(ev["ts"], int) and isinstance(ev["kind"], str) and ev["kind"]
    assert any(ev["kind"] == pl.STATE_ACTIVE for ev in dash["events"])
    # —— 向后兼容旧键 ——
    for old in ("updated", "name", "profile", "state", "balance", "runway_h",
                "amount", "instance_id", "region", "size", "exec_endpoint", "version"):
        assert old in dash, old
    assert dash["state"] == pl.STATE_ACTIVE and dash["runway_h"] == 12.5
    on_disk = json.loads(dash_path.read_text())
    assert on_disk == dash
    assert TOKEN not in dash_path.read_text()


# —— leased adapters 接口对齐 ——


class FakeColabManager:
    def __init__(self) -> None:
        self.created = None
        self.stopped = None

    def create(self, account, name=None, async_=True):
        self.created = (account, name, async_)
        return {"id": "lease-1", "name": name, "status": "active", "endpoint": "ep1"}

    def get(self, lease_id):
        return {"id": lease_id, "status": "active"}

    def stop(self, lease_id, async_=True):
        self.stopped = lease_id
        return {"id": lease_id, "status": "stopped"}


def test_colab_adapter_alignment():
    manager = FakeColabManager()
    adapter = prov.ColabProviderAdapter(manager)
    assert adapter.capabilities()["leased"] is True
    assert adapter.balance() is None
    inst = adapter.provision(prov.ProvisionSpec(provider="colab", name="colab-a", account="acct"))
    assert inst.id == "lease-1" and inst.kind == "leased" and inst.profile == "kernel-blocking"
    assert adapter.health(inst).ok is True
    assert adapter.bootstrap(inst)["already_bootstrapped"] is True
    with pytest.raises(prov.ProviderError):
        adapter.pause(inst)
    adapter.destroy(inst)
    assert manager.stopped == "lease-1"


class FakeKaggleController:
    def __init__(self) -> None:
        self.reconciled = 0

    def reconcile(self, now=None):
        self.reconciled += 1
        return {}

    def snapshot(self, now=None):
        return {"leases": [{"id": "kag-1", "backend": "kaggle", "status": "active", "account": "a1"}]}


def test_kaggle_adapter_alignment():
    adapter = prov.KaggleProviderAdapter(FakeKaggleController())
    caps = adapter.capabilities()
    assert caps["kind"] == "leased" and caps["systemd"] is False
    assert adapter.balance() is None
    inst = adapter.provision(prov.ProvisionSpec(provider="kaggle", account="a1"))
    assert inst.id == "kag-1" and inst.name == "kaggle"
    assert adapter.health(inst).ok is True


class FakeMsController:
    def start_lease(self, slug, now=None, slot=0):
        return {"id": "ms-1", "backend": "modelscope", "status": "active", "account": slug}

    def snapshot(self, now=None):
        return {"leases": [{"id": "ms-1", "backend": "modelscope", "status": "active"}]}


def test_modelscope_adapter_alignment():
    adapter = prov.ModelScopeProviderAdapter(FakeMsController())
    inst = adapter.provision(prov.ProvisionSpec(provider="modelscope", account="slug1"))
    assert inst.id == "ms-1"
    assert adapter.health(inst).ok is True
    assert adapter.capabilities()["leased"] is True


def test_registry_builtins():
    prov.clear_registry()
    try:
        names = prov.register_builtins()
        assert "ssh" in names and "prized" in names and "instabox" in names
        assert prov.get_provider("ssh").kind == "resident"
        assert prov.get_provider("prized").kind == "resident"
        assert prov.get_provider("instabox").kind == "leased"
        assert prov.list_providers() == ["instabox", "prized", "ssh"]
    finally:
        prov.clear_registry()
