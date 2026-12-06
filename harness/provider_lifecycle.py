#!/usr/bin/env python3
"""生命周期状态机：onboard / offboard，状态落盘可恢复、失败可重试且幂等。

onboard（四门）：provision -> bootstrap -> register -> verify
    verify 四门 = health 200（provider.health ok）/ 真会话回合（注入的
    session_turn 探针）/ 构建计时（provision+bootstrap 总时长 vs 预算）/
    暂停迁移（pause->resume 后仍健康；provider 不支持 pause 时该门记
    ``skipped`` 不计失败，并注明原因）。

offboard：drain -> 迁移确认 -> deregister -> destroy -> 吊销 token/route。
    drain 与迁移确认是注入探针（缺省放行并记录），deregister/revoke_token
    走 provider 可选钩子，destroy 走 provider。

状态落盘：原子写 0600 JSON（flock 串行化），只存公开元数据，绝不存
token/nonce/key。重试语义：已完成步骤按 ``steps_done`` 跳过，重复
onboard/offboard 不重复 provision（instance 已落盘）。

dash 数据：publish_dash_state 把 resident provider 的 balance/runway/state
写到状态文件，供三池页读取（字段无秘密）。
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Callable

_HARNESS_DIR = Path(__file__).resolve().parent
if str(_HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(_HARNESS_DIR))

from providers import (  # noqa: E402
    TOKEN_FILE,
    TOKEN_NONCE_CLAIM,
    Instance,
    Provider,
    ProviderError,
    ProvisionSpec,
    as_health,
    redact,
)

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

# —— 状态 ——
STATE_NEW = "new"
STATE_PROVISIONING = "provisioning"
STATE_PROVISIONED = "provisioned"
STATE_BOOTSTRAPPING = "bootstrapping"
STATE_BOOTSTRAPPED = "bootstrapped"
STATE_REGISTERING = "registering"
STATE_REGISTERED = "registered"
STATE_VERIFYING = "verifying"
STATE_ACTIVE = "active"
STATE_PAUSED = "paused"
STATE_FAILED = "failed"
STATE_DRAINING = "draining"
STATE_DEREGISTERING = "deregistering"
STATE_DESTROYING = "destroying"
STATE_REVOKING = "revoking"
STATE_DESTROYED = "destroyed"
STATE_LOST = "lost"

ONBOARD_STATES = (
    STATE_NEW,
    STATE_PROVISIONING,
    STATE_PROVISIONED,
    STATE_BOOTSTRAPPING,
    STATE_BOOTSTRAPPED,
    STATE_REGISTERING,
    STATE_REGISTERED,
    STATE_VERIFYING,
    STATE_ACTIVE,
)
OFFBOARD_STATES = (STATE_DRAINING, STATE_DEREGISTERING, STATE_DESTROYING, STATE_REVOKING, STATE_DESTROYED)

GATE_HEALTH = "health_200"
GATE_SESSION_TURN = "session_turn"
GATE_BUILD_TIMING = "build_timing"
GATE_PAUSE_MIGRATION = "pause_migration"
VERIFY_GATES = (GATE_HEALTH, GATE_SESSION_TURN, GATE_BUILD_TIMING, GATE_PAUSE_MIGRATION)

DEFAULT_BUILD_BUDGET_S = 3600.0
STORE_VERSION = 1


class LifecycleError(ProviderError):
    pass


def _atomic_write_json(path: Path, doc: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}")
    data = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False).encode()
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


class LifecycleStore:
    """生命周期记录存储：一个 JSON 文件，键为 provider/name。"""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).expanduser()

    def _lock_path(self) -> Path:
        return self.path.with_name(self.path.name + ".lock")

    def load(self) -> dict[str, Any]:
        try:
            doc = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {"version": STORE_VERSION, "records": {}}
        if not isinstance(doc, dict) or not isinstance(doc.get("records"), dict):
            return {"version": STORE_VERSION, "records": {}}
        return {"version": STORE_VERSION, "records": doc["records"]}

    def _save(self, doc: dict[str, Any]) -> None:
        _atomic_write_json(self.path, doc)

    def transaction(self, mutator: Callable[[dict[str, Any]], Any]) -> Any:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self._lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX)
            doc = self.load()
            result = mutator(doc)
            self._save(doc)
            return result
        finally:
            try:
                if fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def get(self, key: str) -> dict[str, Any] | None:
        rec = self.load()["records"].get(key)
        return dict(rec) if isinstance(rec, dict) else None

    def put(self, key: str, rec: dict[str, Any]) -> dict[str, Any]:
        def _mut(doc: dict[str, Any]) -> dict[str, Any]:
            doc["records"][key] = dict(rec)
            doc["updated"] = int(rec.get("updated") or 0)
            return dict(rec)

        return self.transaction(_mut)

    def delete(self, key: str) -> bool:
        def _mut(doc: dict[str, Any]) -> bool:
            return doc["records"].pop(key, None) is not None

        return bool(self.transaction(_mut))


def record_key(provider: str, name: str) -> str:
    return f"{provider}/{name}"


class ProviderLifecycle:
    """一个 provider 实例的 onboard/offboard 状态机。

    注入面（全部可选，缺省给保守默认）：
    * token_source(token_delivery) -> str：file 模式返回 relay token 明文
      （只在内存传给 provider.bootstrap），nonce-claim 模式返回 nonce。
      缺省 None 时 file 模式要求调用方在 onboard(token=...) 显式传。
    * session_turn_check(instance) -> bool：真会话回合探针。缺省 None =
      该门记 skipped（注明未注入），不伪造通过。
    * build_budget_s：构建计时门预算（provision 起到 verify 起）。
    * drain_check / migration_check(instance) -> bool：offboard 前置探针。
    * register_check(instance) -> bool：register 门（隧道已注册）。
    * now/sleep：时钟注入，单测免等。
    """

    def __init__(
        self,
        provider: Provider,
        store_path: str | Path,
        *,
        token_source: Callable[[str], str] | None = None,
        session_turn_check: Callable[[Instance], bool] | None = None,
        register_check: Callable[[Instance], bool] | None = None,
        drain_check: Callable[[Instance], bool] | None = None,
        migration_check: Callable[[Instance], bool] | None = None,
        build_budget_s: float = DEFAULT_BUILD_BUDGET_S,
        now: Callable[[], float] | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self.provider = provider
        self.store = LifecycleStore(store_path)
        self.token_source = token_source
        self.session_turn_check = session_turn_check
        self.register_check = register_check
        self.drain_check = drain_check
        self.migration_check = migration_check
        self.build_budget_s = float(build_budget_s)
        self._now = now or time.time
        self._sleep = sleep or time.sleep
        self._secrets_seen: list[str] = []

    # —— 记录 helpers ——
    def _redact(self, text: Any) -> str:
        return redact(text, *[s for s in self._secrets_seen if s])

    def get_record(self, provider: str, name: str) -> dict[str, Any] | None:
        return self.store.get(record_key(provider, name))

    def _save_step(self, rec: dict[str, Any], **fields: Any) -> dict[str, Any]:
        rec.update(fields)
        rec["updated"] = int(self._now())
        rec.setdefault("history", []).append(
            {"state": rec.get("state"), "ts": int(rec["updated"]), "note": str(fields.get("state") or "")}
        )
        rec["history"] = rec["history"][-200:]
        return self.store.put(record_key(rec["provider"], rec["name"]), rec)

    def _fail(self, rec: dict[str, Any], stage: str, exc: Exception) -> dict[str, Any]:
        rec["state"] = STATE_FAILED
        rec["failed_stage"] = stage
        rec["retryable"] = True
        rec["error"] = self._redact(f"{type(exc).__name__}: {exc}")
        rec["updated"] = int(self._now())
        rec.setdefault("history", []).append(
            {"state": STATE_FAILED, "ts": int(rec["updated"]), "note": self._redact(stage)}
        )
        return self.store.put(record_key(rec["provider"], rec["name"]), rec)

    def _step_done(self, rec: dict[str, Any], step: str) -> bool:
        return step in (rec.get("steps_done") or [])

    def _mark_done(self, rec: dict[str, Any], step: str) -> None:
        done = list(rec.get("steps_done") or [])
        if step not in done:
            done.append(step)
        rec["steps_done"] = done

    # —— onboard ——
    def onboard(
        self,
        spec: ProvisionSpec,
        *,
        token_delivery: str = TOKEN_FILE,
        claim_url: str = "",
        token: str | None = None,
        nonce: str | None = None,
        bootstrap_overrides: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """provision -> bootstrap -> register -> verify（四门）。幂等可重入。"""
        if spec.provider != self.provider.name:
            raise LifecycleError(
                f"spec.provider {spec.provider!r} != lifecycle provider {self.provider.name!r}"
            )
        key = record_key(spec.provider, spec.name)
        rec = self.store.get(key)
        now = self._now()
        if rec is None:
            rec = {
                "version": STORE_VERSION,
                "provider": spec.provider,
                "name": spec.name,
                "kind": self.provider.kind,
                "profile": spec.profile or self.provider.profile,
                "state": STATE_NEW,
                "spec": spec.public(),
                "instance": None,
                "steps_done": [],
                "gates": {},
                "history": [{"state": STATE_NEW, "ts": int(now), "note": "created"}],
                "created": int(now),
                "updated": int(now),
                "started_at": now,
                "error": None,
                "failed_stage": None,
                "retryable": False,
                "retry_count": 0,
                "token_delivery": token_delivery,
            }
            rec = self.store.put(key, rec)
        elif rec.get("state") == STATE_ACTIVE:
            return rec  # 已 onboard，幂等直接返回
        elif rec.get("state") == STATE_FAILED:
            rec["retry_count"] = int(rec.get("retry_count") or 0) + 1
            rec["started_at"] = rec.get("started_at") or now
        rec["token_delivery"] = token_delivery
        instance: Instance | None = None
        if rec.get("instance"):
            try:
                instance = Instance.from_public(rec["instance"])
            except Exception:
                instance = None

        # 1) provision
        if not self._step_done(rec, "provision"):
            rec["state"] = STATE_PROVISIONING
            self._save_step(rec)
            try:
                instance = self.provider.provision(spec)
            except Exception as exc:  # noqa: BLE001
                return self._fail(rec, "provision", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            rec["instance"] = instance.to_public()
            self._mark_done(rec, "provision")
            rec["state"] = STATE_PROVISIONED
            self._save_step(rec)
        assert instance is not None

        # 2) bootstrap
        if not self._step_done(rec, "bootstrap"):
            rec["state"] = STATE_BOOTSTRAPPING
            self._save_step(rec)
            try:
                secret = token if token_delivery == TOKEN_FILE else nonce
                if secret is None and self.token_source is not None:
                    secret = self.token_source(token_delivery)
                if secret:
                    self._secrets_seen.append(secret)
                if token_delivery == TOKEN_FILE and not secret:
                    raise LifecycleError("file token delivery requires token (arg or token_source)")
                if token_delivery == TOKEN_NONCE_CLAIM and not secret:
                    raise LifecycleError("nonce-claim token delivery requires nonce (arg or token_source)")
                overrides = dict(bootstrap_overrides or {})
                summary = self.provider.bootstrap(
                    instance,
                    instance.profile,
                    token_delivery,
                    token=secret if token_delivery == TOKEN_FILE else None,
                    nonce=secret if token_delivery == TOKEN_NONCE_CLAIM else None,
                    claim_url=claim_url,
                    spec_overrides=overrides or None,
                )
                rec["bootstrap_summary"] = {
                    k: v for k, v in (summary or {}).items() if k not in ("token", "nonce")
                }
            except Exception as exc:  # noqa: BLE001
                return self._fail(rec, "bootstrap", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            self._mark_done(rec, "bootstrap")
            rec["state"] = STATE_BOOTSTRAPPED
            self._save_step(rec)

        # 3) register
        if not self._step_done(rec, "register"):
            rec["state"] = STATE_REGISTERING
            self._save_step(rec)
            try:
                if self.register_check is not None:
                    ok = bool(self.register_check(instance))
                else:
                    ok = True  # 无探针时以 bootstrap 成功记账，并在 gates 注明
                rec.setdefault("gates", {})["register"] = {
                    "ok": bool(ok),
                    "detail": "injected register_check" if self.register_check else "no probe injected; assumed from bootstrap",
                }
                if not ok:
                    raise LifecycleError("register check failed")
            except Exception as exc:  # noqa: BLE001
                return self._fail(rec, "register", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            self._mark_done(rec, "register")
            rec["state"] = STATE_REGISTERED
            self._save_step(rec)

        # 4) verify 四门
        if not self._step_done(rec, "verify"):
            rec["state"] = STATE_VERIFYING
            self._save_step(rec)
            gates = self._run_verify_gates(rec, instance)
            rec["gates"] = gates
            failed = [g for g, v in gates.items() if v.get("ok") is False]
            if failed:
                err = LifecycleError(f"verify gates failed: {','.join(sorted(failed))}")
                return self._fail(rec, f"verify:{','.join(sorted(failed))}", err)
            self._mark_done(rec, "verify")
            rec["state"] = STATE_ACTIVE
            rec["error"] = None
            rec["failed_stage"] = None
            rec["retryable"] = False
            self._save_step(rec)
        return self.store.get(key) or rec

    def _run_verify_gates(self, rec: dict[str, Any], instance: Instance) -> dict[str, Any]:
        gates: dict[str, Any] = {}
        started = float(rec.get("started_at") or self._now())
        # 门 1：health 200
        t0 = self._now()
        try:
            health = as_health(self.provider.health(instance))
            gates[GATE_HEALTH] = {
                "ok": bool(health.ok),
                "status": health.status,
                "detail": self._redact(health.detail),
                "duration_s": round(self._now() - t0, 3),
            }
        except Exception as exc:  # noqa: BLE001
            gates[GATE_HEALTH] = {"ok": False, "detail": self._redact(f"{type(exc).__name__}: {exc}")}
        # 门 2：真会话回合
        if self.session_turn_check is None:
            gates[GATE_SESSION_TURN] = {"ok": None, "detail": "skipped: no session_turn_check injected"}
        else:
            t0 = self._now()
            try:
                ok = bool(self.session_turn_check(instance))
                gates[GATE_SESSION_TURN] = {"ok": ok, "duration_s": round(self._now() - t0, 3)}
            except Exception as exc:  # noqa: BLE001
                gates[GATE_SESSION_TURN] = {"ok": False, "detail": self._redact(f"{type(exc).__name__}: {exc}")}
        # 门 3：构建计时
        elapsed = self._now() - started
        gates[GATE_BUILD_TIMING] = {
            "ok": elapsed <= self.build_budget_s,
            "elapsed_s": round(elapsed, 3),
            "budget_s": self.build_budget_s,
        }
        # 门 4：暂停迁移（不支持 pause 的 provider 记 skipped）
        t0 = self._now()
        try:
            self.provider.pause(instance)
            self.provider.resume(instance)
            health2 = as_health(self.provider.health(instance))
            gates[GATE_PAUSE_MIGRATION] = {
                "ok": bool(health2.ok),
                "detail": "pause->resume->health",
                "duration_s": round(self._now() - t0, 3),
            }
        except ProviderError:
            gates[GATE_PAUSE_MIGRATION] = {"ok": None, "detail": "skipped: provider pause/resume unsupported"}
        except Exception as exc:  # noqa: BLE001
            gates[GATE_PAUSE_MIGRATION] = {
                "ok": False,
                "detail": self._redact(f"{type(exc).__name__}: {exc}"),
                "duration_s": round(self._now() - t0, 3),
            }
        return gates

    def retry(self, provider_name: str, name: str, **kwargs: Any) -> dict[str, Any]:
        rec = self.get_record(provider_name, name)
        if rec is None:
            raise LifecycleError(f"no lifecycle record {provider_name}/{name}")
        if rec.get("state") not in (STATE_FAILED, STATE_NEW):
            return rec
        spec_doc = rec.get("spec") or {}
        spec = ProvisionSpec(
            provider=provider_name,
            name=name,
            kind=str(spec_doc.get("kind") or ""),
            profile=str(spec_doc.get("profile") or ""),
            region=str(spec_doc.get("region") or ""),
            size=str(spec_doc.get("size") or ""),
            account=str(spec_doc.get("account") or ""),
            auto_pause=bool(spec_doc.get("auto_pause", True)),
            extra=dict(spec_doc.get("extra") or {}),
        )
        return self.onboard(
            spec,
            token_delivery=str(rec.get("token_delivery") or TOKEN_FILE),
            **kwargs,
        )

    # —— pause/resume（resident）——
    def pause(self, provider_name: str, name: str) -> dict[str, Any]:
        rec = self._require(provider_name, name)
        instance = self._instance_of(rec)
        self.provider.pause(instance)
        rec["state"] = STATE_PAUSED
        return self._save_step(rec)

    def resume(self, provider_name: str, name: str) -> dict[str, Any]:
        rec = self._require(provider_name, name)
        instance = self._instance_of(rec)
        self.provider.resume(instance)
        rec["state"] = STATE_ACTIVE
        return self._save_step(rec)

    def _require(self, provider_name: str, name: str) -> dict[str, Any]:
        rec = self.get_record(provider_name, name)
        if rec is None:
            raise LifecycleError(f"no lifecycle record {provider_name}/{name}")
        return rec

    def _instance_of(self, rec: dict[str, Any]) -> Instance:
        if not rec.get("instance"):
            raise LifecycleError(f"record {rec.get('provider')}/{rec.get('name')} has no instance")
        return Instance.from_public(rec["instance"])

    # —— offboard ——
    def offboard(self, provider_name: str, name: str) -> dict[str, Any]:
        """drain -> 迁移确认 -> deregister -> destroy -> 吊销。幂等可重入。"""
        rec = self._require(provider_name, name)
        instance = self._instance_of(rec)
        if rec.get("state") == STATE_DESTROYED and self._step_done(rec, "revoke"):
            return rec

        # drain + 迁移确认（探针缺省放行，记账注明）
        if not self._step_done(rec, "drain"):
            rec["state"] = STATE_DRAINING
            self._save_step(rec)
            try:
                drain_ok = bool(self.drain_check(instance)) if self.drain_check else True
                if not drain_ok:
                    raise LifecycleError("drain check failed: sessions still attached")
                mig_ok = bool(self.migration_check(instance)) if self.migration_check else True
                if not mig_ok:
                    raise LifecycleError("migration confirm failed: sessions not migrated")
            except LifecycleError as exc:
                return self._fail(rec, "drain", exc)
            except Exception as exc:  # noqa: BLE001
                return self._fail(rec, "drain", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            rec.setdefault("gates", {})["drain"] = {"ok": True}
            rec.setdefault("gates", {})["migration_confirm"] = {"ok": True}
            self._mark_done(rec, "drain")
            self._save_step(rec)

        if not self._step_done(rec, "deregister"):
            rec["state"] = STATE_DEREGISTERING
            self._save_step(rec)
            try:
                result = self.provider.deregister(instance)
                rec["deregister_result"] = {k: v for k, v in (result or {}).items() if isinstance(v, (str, int, float, bool, type(None)))}
            except Exception as exc:  # noqa: BLE001
                return self._fail(rec, "deregister", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            self._mark_done(rec, "deregister")
            self._save_step(rec)

        if not self._step_done(rec, "destroy"):
            rec["state"] = STATE_DESTROYING
            self._save_step(rec)
            try:
                result = self.provider.destroy(instance)
                rec["destroy_result"] = {k: v for k, v in (result or {}).items() if isinstance(v, (str, int, float, bool, type(None)))}
            except Exception as exc:  # noqa: BLE001
                return self._fail(rec, "destroy", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            self._mark_done(rec, "destroy")
            self._save_step(rec)

        if not self._step_done(rec, "revoke"):
            rec["state"] = STATE_REVOKING
            self._save_step(rec)
            try:
                result = self.provider.revoke_token(instance)
                rec["revoke_result"] = {k: v for k, v in (result or {}).items() if isinstance(v, (str, int, float, bool, type(None)))}
            except Exception as exc:  # noqa: BLE001
                # destroy 已完成时 revoke 失败仍算 failed/retryable，
                # 重试只补 revoke 这步（前面 steps_done 跳过）。
                return self._fail(rec, "revoke", exc if isinstance(exc, Exception) else LifecycleError(str(exc)))
            self._mark_done(rec, "revoke")
            rec["state"] = STATE_DESTROYED
            rec["error"] = None
            rec["failed_stage"] = None
            self._save_step(rec)
        return self.store.get(record_key(provider_name, name)) or rec

    # —— dash 数据 ——
    def publish_dash_state(self, dash_path: str | Path, *, provider_name: str = "", name: str = "") -> dict[str, Any]:
        """把 resident provider 的 balance/runway/state 写到 dash 状态文件。

        文件 schema（冻结契约 + 向后兼容，字段无秘密）：
        契约键 ``provider/kind/updated_at/backends/events`` 必备，其中
        ``backends`` 为该 provider 全部记录的数组，每项含
        ``{name,state,exec_endpoint,region,size,balance:{amount,runway_h}}``
        （另带 ``provider/kind/profile/instance_id`` 镜像字段）；
        ``events`` 为所选记录 ``history`` 的 ``{ts,kind,note}`` 列表
        （``kind`` 取 history 的 state）。旧扁平键
        ``{version,updated,name,profile,state,balance,runway_h,amount,
        instance_id,region,size,exec_endpoint}`` 全部保留，``updated_at``
        与 ``updated`` 同值（int 秒），存量三池页读取不受影响。
        """
        provider_name = provider_name or self.provider.name
        doc = self.store.load()
        rows_all = [r for r in doc["records"].values() if r.get("provider") == provider_name]
        if name:
            rec = self._require(provider_name, name)
        elif rows_all:
            rec = max(rows_all, key=lambda r: int(r.get("updated") or 0))
        else:
            raise LifecycleError(f"no lifecycle record for provider {provider_name!r}")
        try:
            bal = self.provider.balance()
        except Exception:  # noqa: BLE001 — dash 发布不因余额查询失败而整体失败
            bal = None
        instance = rec.get("instance") or {}
        # backends：该 provider 全部记录（按 name 定序），确保所选 rec 在列
        rows = sorted(rows_all, key=lambda r: str(r.get("name") or ""))
        if not any(r.get("name") == rec.get("name") for r in rows):
            rows = [rec, *rows]

        def _backend(r: dict[str, Any]) -> dict[str, Any]:
            inst = r.get("instance") if isinstance(r.get("instance"), dict) else {}
            return {
                "name": r.get("name"),
                "provider": r.get("provider"),
                "kind": r.get("kind"),
                "profile": r.get("profile"),
                "state": r.get("state"),
                "instance_id": inst.get("id"),
                "exec_endpoint": inst.get("exec_endpoint"),
                "region": inst.get("region"),
                "size": inst.get("size"),
                "balance": {
                    "amount": bal.get("amount") if isinstance(bal, dict) else None,
                    "runway_h": bal.get("runway_h") if isinstance(bal, dict) else None,
                },
            }

        events = [
            {
                "ts": int(h.get("ts") or 0) if isinstance(h, dict) else 0,
                "kind": str(h.get("state") or h.get("note") or "") if isinstance(h, dict) else "",
                "note": str(h.get("note") or "") if isinstance(h, dict) else "",
            }
            for h in (rec.get("history") or [])
        ]
        now = int(self._now())
        dash = {
            "version": STORE_VERSION,
            "updated": now,
            "updated_at": now,
            "provider": rec.get("provider"),
            "name": rec.get("name"),
            "kind": rec.get("kind"),
            "profile": rec.get("profile"),
            "state": rec.get("state"),
            "balance": bal,
            "runway_h": bal.get("runway_h") if isinstance(bal, dict) else None,
            "amount": bal.get("amount") if isinstance(bal, dict) else None,
            "instance_id": instance.get("id") if isinstance(instance, dict) else None,
            "region": instance.get("region") if isinstance(instance, dict) else None,
            "size": instance.get("size") if isinstance(instance, dict) else None,
            "exec_endpoint": instance.get("exec_endpoint") if isinstance(instance, dict) else None,
            "backends": [_backend(r) for r in rows],
            "events": events,
        }
        _atomic_write_json(Path(dash_path).expanduser(), dash)
        return dash
