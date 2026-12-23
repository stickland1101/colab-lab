#!/usr/bin/env python3
"""provider 泛用接口：「随接随用」provisioner 抽象（colab-lab 侧）。

共享契约（与 bridge 侧 lane 同一口径，不得单方改）：

* 策略 kind：``resident | leased``；provider 字符串；register 路由
  ``wss://code.stickland.top/v1/tunnel/register-<provider>``；
  bootstrap profile：``vm-systemd | kernel-blocking | docker``；
  token 交付：``file | nonce-claim``；pi 版本与 artifacts 清单沿用 harness
  现行口径（见 ``provider_bootstrap``）。
* Provider 接口：

    provision(spec) -> Instance{id, exec_endpoint, region, size}
    bootstrap(instance, profile, token_delivery[, token|nonce, channel])
    health(instance) -> {ok, ...}
    pause(instance) / resume(instance) / destroy(instance)
    balance() -> {amount, runway_h} | None（无余额概念返回 null）
    capabilities() -> {kind/resident|leased, systemd, docker, outbound}

* 注册路由 ``register-<provider>`` 由 ``provider_bootstrap.register_url``
  统一生成。

现有 Colab/Kaggle/魔搭作为 **leased** provider 在这里只做接口对齐
（adapter 委托其现有控制器公开方法，不重写控制器）；Prized（Box API）
作为第一个 resident provider 实例，通用 SSH 服务器是第二个，
分别在 ``prized_provider`` / ``ssh_provider``。
"""

from __future__ import annotations

import sys
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_HARNESS_DIR = Path(__file__).resolve().parent
if str(_HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(_HARNESS_DIR))

import provider_bootstrap as pb  # noqa: E402

# 契约常量透传（单一定义点在 provider_bootstrap）
KIND_RESIDENT = pb.KIND_RESIDENT
KIND_LEASED = pb.KIND_LEASED
KINDS = pb.KINDS
PROFILE_VM_SYSTEMD = pb.PROFILE_VM_SYSTEMD
PROFILE_KERNEL_BLOCKING = pb.PROFILE_KERNEL_BLOCKING
PROFILE_DOCKER = pb.PROFILE_DOCKER
PROFILES = pb.PROFILES
TOKEN_FILE = pb.TOKEN_FILE
TOKEN_NONCE_CLAIM = pb.TOKEN_NONCE_CLAIM
TOKEN_DELIVERIES = pb.TOKEN_DELIVERIES
register_url = pb.register_url
validate_provider_name = pb.validate_provider_name

MAX_ERROR_CHARS = 500


class ProviderError(Exception):
    """provider 业务错误；消息必须已打码，不含 token/nonce/key。"""


def redact(text: Any, *secrets: str) -> str:
    out = str(text or "")
    for secret in secrets:
        if secret:
            out = out.replace(secret, "…")
    return out[:MAX_ERROR_CHARS]


@dataclass
class ProvisionSpec:
    """provision 入参（全部非秘密）。账号/主机等定位信息放 account/extra。"""

    provider: str
    name: str = ""
    kind: str = ""
    profile: str = ""
    region: str = ""
    size: str = ""
    account: str = ""
    auto_pause: bool = True
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        validate_provider_name(self.provider)
        if self.kind and self.kind not in KINDS:
            raise ValueError(f"invalid provider kind {self.kind!r}: want one of {KINDS}")
        if self.profile and self.profile not in PROFILES:
            raise ValueError(f"invalid bootstrap profile {self.profile!r}: want one of {PROFILES}")
        if not self.name:
            self.name = self.provider

    def public(self) -> dict[str, Any]:
        return {
            "provider": self.provider,
            "name": self.name,
            "kind": self.kind,
            "profile": self.profile,
            "region": self.region,
            "size": self.size,
            "account": self.account,
            "auto_pause": bool(self.auto_pause),
            "extra": {k: v for k, v in self.extra.items() if "key" not in k.lower() or k.endswith("_path")},
        }


@dataclass
class Instance:
    """provision 产物。exec_endpoint 是通道定位符（ssh://… / prized:<id>），非秘密。"""

    id: str
    provider: str
    kind: str = KIND_RESIDENT
    profile: str = PROFILE_VM_SYSTEMD
    name: str = ""
    exec_endpoint: str = ""
    region: str = ""
    size: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        validate_provider_name(self.provider)
        if self.kind not in KINDS:
            raise ValueError(f"invalid provider kind {self.kind!r}")
        if self.profile not in PROFILES:
            raise ValueError(f"invalid bootstrap profile {self.profile!r}")
        if not self.name:
            self.name = self.provider

    def to_public(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "provider": self.provider,
            "kind": self.kind,
            "profile": self.profile,
            "name": self.name,
            "exec_endpoint": self.exec_endpoint,
            "region": self.region,
            "size": self.size,
            "extra": dict(self.extra),
        }

    @classmethod
    def from_public(cls, doc: dict[str, Any]) -> "Instance":
        doc = doc if isinstance(doc, dict) else {}
        return cls(
            id=str(doc.get("id") or ""),
            provider=str(doc.get("provider") or ""),
            kind=str(doc.get("kind") or KIND_RESIDENT),
            profile=str(doc.get("profile") or PROFILE_VM_SYSTEMD),
            name=str(doc.get("name") or ""),
            exec_endpoint=str(doc.get("exec_endpoint") or ""),
            region=str(doc.get("region") or ""),
            size=str(doc.get("size") or ""),
            extra=dict(doc.get("extra") or {}),
        )


@dataclass
class HealthResult:
    ok: bool
    status: str = ""
    detail: str = ""

    def to_public(self) -> dict[str, Any]:
        return {"ok": bool(self.ok), "status": self.status, "detail": redact(self.detail)}


def as_health(value: Any) -> HealthResult:
    if isinstance(value, HealthResult):
        return value
    if isinstance(value, bool):
        return HealthResult(ok=value, status="ok" if value else "fail")
    if isinstance(value, dict):
        ok = bool(value.get("ok", value.get("alive", False)))
        return HealthResult(
            ok=ok,
            status=str(value.get("status") or ("ok" if ok else "fail")),
            detail=str(value.get("detail") or value.get("output") or ""),
        )
    return HealthResult(ok=bool(value), status="ok" if value else "fail")


class Provider(ABC):
    """provider 接口基类。子类必须实现 provision/bootstrap/health/pause/resume/destroy/balance/capabilities。

    bootstrap 的缺省实现委托 ``provider_bootstrap.deploy``：子类只需实现
    ``open_exec_channel(instance)`` 提供通道（run/write_file），token 只走
    write_file 字节通道。leased adapter 例外：其 bootstrap 已在各自控制器
    内部完成，只做幂等对齐说明。
    """

    name: str = "base"
    kind: str = KIND_RESIDENT
    profile: str = PROFILE_VM_SYSTEMD

    def open_exec_channel(self, instance: Instance):  # noqa: ANN204
        raise ProviderError(f"provider {self.name} does not expose an exec channel")

    def provision(self, spec: ProvisionSpec) -> Instance:
        raise ProviderError(f"provider {self.name} provision not implemented")

    def bootstrap(
        self,
        instance: Instance,
        profile: str = "",
        token_delivery: str = TOKEN_FILE,
        *,
        token: str | None = None,
        nonce: str | None = None,
        claim_url: str = "",
        channel: Any = None,
        spec_overrides: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        use_profile = profile or instance.profile or self.profile
        overrides = dict(spec_overrides or {})
        overrides.setdefault("provider", self.name)
        overrides.setdefault("name", instance.name)
        overrides.setdefault("claim_url", claim_url)
        bspec = pb.BootstrapSpec(
            profile=use_profile,
            token_delivery=token_delivery,
            **overrides,
        )
        exec_channel = channel if channel is not None else self.open_exec_channel(instance)
        return pb.deploy(bspec, exec_channel, token=token, nonce=nonce)

    @abstractmethod
    def health(self, instance: Instance) -> HealthResult: ...

    def pause(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError(f"provider {self.name} pause not supported")

    def resume(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError(f"provider {self.name} resume not supported")

    def destroy(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError(f"provider {self.name} destroy not implemented")

    def balance(self) -> dict[str, Any] | None:
        """无余额概念的 provider 返回 None（契约里的 null）。"""
        return None

    def capabilities(self) -> dict[str, Any]:
        caps = {
            "kind": self.kind,
            KIND_RESIDENT: self.kind == KIND_RESIDENT,
            KIND_LEASED: self.kind == KIND_LEASED,
            "systemd": self.profile == PROFILE_VM_SYSTEMD,
            "docker": self.profile == PROFILE_DOCKER,
            "outbound": True,
        }
        return caps

    # —— 生命周期可选钩子（缺省 no-op，offboard 时调用）——
    def deregister(self, instance: Instance) -> dict[str, Any]:
        return {"deregistered": False, "note": "no deregister hook"}

    def revoke_token(self, instance: Instance) -> dict[str, Any]:
        return {"revoked": False, "note": "no revoke hook"}


# —— 注册表 ——

_REGISTRY: dict[str, Any] = {}


def register_provider(provider: Any) -> Any:
    """按 provider.name 注册（对象或类均可；类在 get 时实例化）。"""
    name = getattr(provider, "name", "")
    validate_provider_name(str(name))
    _REGISTRY[str(name)] = provider
    return provider


def get_provider(name: str) -> Provider:
    validate_provider_name(name)
    entry = _REGISTRY.get(name)
    if entry is None:
        raise ProviderError(f"unknown provider {name!r}; registered: {sorted(_REGISTRY)}")
    if isinstance(entry, type):
        return entry()
    return entry  # type: ignore[return-value]


def list_providers() -> list[str]:
    return sorted(_REGISTRY)


def clear_registry() -> None:
    _REGISTRY.clear()


def register_builtins(*, prized_key_file: str = "", ssh_key_path: str = "") -> list[str]:
    """注册内置 providers（懒导入，避免无凭据时 import 即失败）。

    prized 构造只记录 key 文件路径、不读 key（读在首次 API 调用时），
    所以没有 key 文件时注册本身不报错，只有 provision/balance 会明确失败。
    instabox 是 Kaggle 模式 leased adapter：无控制器也能注册，但 start/provision
    会 fail-closed（不伪造真 lane）。
    """
    from ssh_provider import SSHProvider  # noqa: F401  (checked below)

    registered: list[str] = []
    try:
        from prized_provider import PrizedProvider

        register_provider(PrizedProvider(key_file=prized_key_file))
        registered.append("prized")
    except Exception:
        pass
    register_provider(SSHProvider(default_key_path=ssh_key_path))
    registered.append("ssh")
    from instabox_provider import InstaBoxProvider

    register_provider(InstaBoxProvider())
    registered.append("instabox")
    return registered


# —— leased adapters（接口对齐，不重写控制器）——


class ColabProviderAdapter(Provider):
    """Colab leased adapter：委托 LeaseManager 公开方法 create/get/stop。

    LeaseManager.create() 内部已完成 kernel-blocking bootstrap，所以
    adapter.bootstrap 是幂等对齐：active 时直接返回已装状态，不重复装。
    pause 在 Colab 语义里不存在（停即 stop，恢复需新建租约），显式报错。
    """

    name = "colab"
    kind = KIND_LEASED
    profile = PROFILE_KERNEL_BLOCKING

    def __init__(self, manager: Any = None) -> None:
        self.manager = manager

    def _require_manager(self):
        if self.manager is None:
            raise ProviderError("colab adapter requires an injected LeaseManager")
        return self.manager

    def provision(self, spec: ProvisionSpec) -> Instance:
        manager = self._require_manager()
        account = spec.account or str(spec.extra.get("account") or "")
        if not account:
            raise ProviderError("colab provision requires spec.account")
        rec = manager.create(account, name=spec.name, async_=False)
        return Instance(
            id=str(rec.get("id") or ""),
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=str(rec.get("name") or spec.name),
            exec_endpoint=str(rec.get("endpoint") or ""),
            region="",
            size="",
            extra={"account": account, "lease_id": str(rec.get("id") or "")},
        )

    def bootstrap(
        self,
        instance: Instance,
        profile: str = "",
        token_delivery: str = TOKEN_FILE,
        **kwargs: Any,
    ) -> dict[str, Any]:
        manager = self._require_manager()
        rec = manager.get(instance.id)
        return {
            "already_bootstrapped": rec.get("status") == "active",
            "status": rec.get("status"),
            "note": "colab bootstrap runs inside LeaseManager.create (kernel-blocking)",
        }

    def health(self, instance: Instance) -> HealthResult:
        manager = self._require_manager()
        try:
            rec = manager.get(instance.id)
        except Exception as exc:  # noqa: BLE001
            return HealthResult(False, "missing", redact(f"{type(exc).__name__}: {exc}"))
        return HealthResult(
            ok=rec.get("status") == "active",
            status=str(rec.get("status") or ""),
            detail=str(rec.get("error") or ""),
        )

    def pause(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError("colab leased provider has no pause; stop via destroy/rotation")

    def resume(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError("colab leased provider has no resume; provision a new lease")

    def destroy(self, instance: Instance) -> dict[str, Any]:
        manager = self._require_manager()
        rec = manager.stop(instance.id, async_=False)
        return {"destroyed": True, "status": rec.get("status") if isinstance(rec, dict) else None}

    def balance(self) -> dict[str, Any] | None:
        return None

    def capabilities(self) -> dict[str, Any]:
        caps = super().capabilities()
        caps["outbound"] = True
        return caps


class _ControllerLeasedAdapter(Provider):
    """Kaggle/ModelScope 共用骨架：委托控制器公开的 reconcile/snapshot/start。

    两家控制器的起租入口签名不同（ModelScope 有公开 start_lease(account_slug)；
    Kaggle 只有 reconcile() 池驱动），故 provision 做鸭子分派并在文档里写明；
    真实接线（账号池/预算）仍归各自控制器，adapter 不碰其内部状态机。
    destroy：控制器没有公开 stop 入口时返回明确错误，交由其自身 reconcile
    退休路径处理（offboard 的 revoke/deregister 钩子仍可记录）。
    """

    kind = KIND_LEASED
    profile = PROFILE_KERNEL_BLOCKING

    def __init__(self, controller: Any = None) -> None:
        self.controller = controller

    def _require_controller(self):
        if self.controller is None:
            raise ProviderError(f"{self.name} adapter requires an injected controller")
        return self.controller

    def _find_row(self, instance: Instance) -> dict[str, Any] | None:
        controller = self._require_controller()
        snapshot = controller.snapshot() if hasattr(controller, "snapshot") else {}
        for row in (snapshot.get("leases") or []) if isinstance(snapshot, dict) else []:
            if str(row.get("id") or "") == instance.id or str(row.get("backend") or "") == instance.name:
                return row
        # snapshot 无此行时退回 store.get（两家 LeaseStore 都有 get）
        store = getattr(controller, "store", None)
        if store is not None and hasattr(store, "get"):
            rec = store.get(instance.id)
            if isinstance(rec, dict):
                return rec
        return None

    def bootstrap(
        self,
        instance: Instance,
        profile: str = "",
        token_delivery: str = TOKEN_NONCE_CLAIM,
        **kwargs: Any,
    ) -> dict[str, Any]:
        return {
            "already_bootstrapped": True,
            "note": f"{self.name} kernel bootstrap (nonce-claim) runs inside its controller",
        }

    def health(self, instance: Instance) -> HealthResult:
        row = self._find_row(instance)
        if row is None:
            return HealthResult(False, "missing", "lease row not found")
        status = str(row.get("status") or "")
        ok = status in ("active", "running", "ready", "registered")
        return HealthResult(ok=ok, status=status, detail=str(row.get("last_error") or ""))

    def pause(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError(f"{self.name} leased provider has no pause")

    def resume(self, instance: Instance) -> dict[str, Any]:
        raise ProviderError(f"{self.name} leased provider has no resume")

    def destroy(self, instance: Instance) -> dict[str, Any]:
        controller = self._require_controller()
        for method in ("stop_lease", "delete_lease", "retire_lease"):
            fn = getattr(controller, method, None)
            if callable(fn):
                result = fn(instance.id)
                return {"destroyed": True, "result": str(result)[:100]}
        raise ProviderError(
            f"{self.name} controller exposes no public stop; retirement stays with its reconcile loop"
        )

    def balance(self) -> dict[str, Any] | None:
        return None


class KaggleProviderAdapter(_ControllerLeasedAdapter):
    name = "kaggle"

    def provision(self, spec: ProvisionSpec) -> Instance:
        controller = self._require_controller()
        # Kaggle 控制器只有池驱动 reconcile()：provision = 触发一次 reconcile
        # 后按 backend 名找行；找不到（无可用账号/预算耗尽）明确报错。
        if hasattr(controller, "reconcile"):
            controller.reconcile()
        probe = Instance(
            id="",
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=spec.name or "kaggle",
        )
        row = self._find_row(probe)
        if row is None:
            raise ProviderError("kaggle provision: no lease row after reconcile (pool/budget?)")
        return Instance(
            id=str(row.get("id") or ""),
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=str(row.get("backend") or probe.name),
            exec_endpoint=str(row.get("endpoint") or ""),
            extra={"account": str(row.get("account") or spec.account)},
        )


class ModelScopeProviderAdapter(_ControllerLeasedAdapter):
    name = "modelscope"

    def provision(self, spec: ProvisionSpec) -> Instance:
        controller = self._require_controller()
        slug = spec.account or str(spec.extra.get("account") or "")
        slot = int(spec.extra.get("slot") or 0)
        rec = None
        if slug and hasattr(controller, "start_lease"):
            rec = controller.start_lease(slug, slot=slot)
        elif hasattr(controller, "reconcile"):
            controller.reconcile()
        if isinstance(rec, dict) and rec.get("id"):
            return Instance(
                id=str(rec.get("id") or ""),
                provider=self.name,
                kind=self.kind,
                profile=self.profile,
                name=str(rec.get("backend") or spec.name or "modelscope"),
                exec_endpoint=str(rec.get("endpoint") or ""),
                extra={"account": slug},
            )
        probe = Instance(
            id="",
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=spec.name or "modelscope",
        )
        row = self._find_row(probe)
        if row is None:
            raise ProviderError("modelscope provision: start_lease returned no lease")
        return Instance(
            id=str(row.get("id") or ""),
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=str(row.get("backend") or probe.name),
            exec_endpoint=str(row.get("endpoint") or ""),
            extra={"account": str(row.get("account") or slug)},
        )
