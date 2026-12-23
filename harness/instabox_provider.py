#!/usr/bin/env python3
"""InstaBox leased provider 最小接线（Kaggle 模式）。

InstaBox 是 **leased** provider：租约在 Kaggle 内核内运行（kernel-blocking），
控制面通过注入的 Kaggle LeaseManager 驱动 reconcile/snapshot/stop。本模块只做
接口接线，不重写 Kaggle 控制器状态机。

四条硬口径（本模块单点定义，不接受调用方静默改写）：

* ``mode``：只支持 ``kaggle``（``MODE_KAGGLE``）。其它模式构造即拒绝。
* ``cred_ref``：只保存引用 ``cred://cloud/instabox``。本模块从不解析、读取、
  回显或落盘凭据值；引用本身不是秘密。
* ``backend``：bootstrap 的 claim/register backend 固定为 ``instabox``；
  relay 路由由 ``provider_bootstrap.register_url("instabox")`` 生成
  （``wss://code.stickland.top/v1/tunnel/register-instabox``）。
* **fail-closed**：``start()`` / ``provision()`` 在模式、backend、凭据引用、
  控制器或 8075 provider 载荷任一不满足时明确拒绝；``health()`` 无控制器时
  返回不健康而不是猜 PASS。

8075 provider 载荷不存在时 ``start()``（非 dry-run）必然失败；这是预期行为，
不是可降级的警告。dry-run 只跳过载荷探针，仍要求控制器存在。
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any
from urllib.request import urlopen

_HARNESS_DIR = Path(__file__).resolve().parent
if str(_HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(_HARNESS_DIR))

import provider_bootstrap as pb  # noqa: E402
from providers import (  # noqa: E402
    TOKEN_DELIVERIES,
    TOKEN_NONCE_CLAIM,
    HealthResult,
    Instance,
    KaggleProviderAdapter,
    ProviderError,
    ProvisionSpec,
    register_provider,
)

NAME = "instabox"
MODE_KAGGLE = "kaggle"
MODES = (MODE_KAGGLE,)
DEFAULT_MODE = MODE_KAGGLE
BACKEND = "instabox"
CRED_REF = "cred://cloud/instabox"
CRED_PREFIX = "cred://"
#: 8075 是 InstaBox provider 载荷端口；可在构造时显式覆盖。
DEFAULT_PROVIDER_URL = "http://127.0.0.1:8075"
PROBE_TIMEOUT_S = 1.5


def validate_mode(mode: Any) -> str:
    """只接受 Kaggle 模式；错误消息不回显原始配置值。"""
    text = str(mode or "").strip().lower()
    if text not in MODES:
        raise ProviderError(f"instabox mode unsupported: want one of {MODES}")
    return text


def validate_backend(backend: Any) -> str:
    """registration backend 必须就是 ``instabox``（bootstrap 单点）。"""
    text = str(backend or "").strip()
    if text != BACKEND:
        raise ProviderError(f"instabox backend must be {BACKEND!r} (got a different name)")
    return text


def validate_cred_ref(ref: Any) -> str:
    """校验 ``cred://<entry>`` 引用形状；永不回显入参（可能是误传的裸 key）。"""
    text = str(ref or "").strip()
    if text != str(ref or "") or not text.startswith(CRED_PREFIX):
        raise ProviderError("instabox credential must be a cred:// reference, never a raw key")
    entry = text[len(CRED_PREFIX) :]
    if not entry or entry != entry.strip() or any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in entry):
        raise ProviderError("instabox credential reference has an invalid cred entry name")
    return text


class InstaBoxProvider(KaggleProviderAdapter):
    """InstaBox = Kaggle 模式下的 leased adapter（接口对齐，不重写控制器）。"""

    name = NAME
    kind = pb.KIND_LEASED
    profile = pb.PROFILE_KERNEL_BLOCKING

    def __init__(
        self,
        controller: Any = None,
        *,
        mode: str = DEFAULT_MODE,
        cred_ref: str = CRED_REF,
        backend: str = BACKEND,
        endpoint: str = DEFAULT_PROVIDER_URL,
        dry_run: bool = False,
    ) -> None:
        super().__init__(controller)
        self.mode = validate_mode(mode)
        self.cred_ref = validate_cred_ref(cred_ref)
        self.backend = validate_backend(backend)
        self.endpoint = str(endpoint or "").strip()
        self.dry_run = bool(dry_run)

    # —— 配置/身份 ——
    def public_config(self) -> dict[str, Any]:
        """可打印/可落盘视图：只有引用与端点，没有凭据值。"""
        return {
            "provider": self.name,
            "kind": self.kind,
            "profile": self.profile,
            "mode": self.mode,
            "backend": self.backend,
            "cred_ref": self.cred_ref,
            "credential_resolved": False,
            "endpoint": self.endpoint,
            "dry_run": self.dry_run,
        }

    def _require_identity(self) -> None:
        # 构造时已校验；这里再核一次，防对象字段被外部改写后静默跑偏。
        if validate_mode(self.mode) != MODE_KAGGLE:
            raise ProviderError("instabox start refused: Kaggle mode is required (fail-closed)")
        if validate_backend(self.backend) != BACKEND:
            raise ProviderError("instabox start refused: backend must be instabox (fail-closed)")
        validate_cred_ref(self.cred_ref)

    def _require_startable(self) -> None:
        self._require_identity()
        if self.controller is None:
            raise ProviderError(
                "instabox start refused: no Kaggle lease controller injected (fail-closed)"
            )

    # —— 8075 provider 载荷探针（真 HTTP 调用，只报状态不报正文） ——
    def probe_payload(self, timeout: float = PROBE_TIMEOUT_S) -> dict[str, Any]:
        url = self.endpoint
        if not url:
            raise ProviderError("instabox provider payload URL is empty (fail-closed)")
        try:
            with urlopen(url, timeout=float(timeout)) as resp:  # noqa: S310 - operator-configured endpoint
                status = int(getattr(resp, "status", 0) or 0)
                resp.read(256)  # 丢弃正文：载荷内容不进日志/报告
        except Exception as exc:  # noqa: BLE001
            raise ProviderError(
                f"instabox provider payload unreachable at {url} "
                f"({type(exc).__name__}); fail-closed"
            ) from exc
        return {"url": url, "http_status": status, "body_read": False}

    # —— 启动门 ——
    def start(self) -> dict[str, Any]:
        """fail-closed 启动：先验身份/控制器，再（非 dry-run）探 8075。"""
        self._require_startable()
        if self.dry_run:
            payload: dict[str, Any] = {"probed": False, "reason": "dry-run"}
        else:
            payload = self.probe_payload()
        return {
            "started": True,
            "provider": self.name,
            "mode": self.mode,
            "backend": self.backend,
            "kind": self.kind,
            "profile": self.profile,
            "cred_ref": self.cred_ref,
            "credential_resolved": False,
            "payload": payload,
        }

    # —— bootstrap：claim/register backend 固定 instabox ——
    def bootstrap_spec(
        self,
        instance: Instance,
        *,
        profile: str = "",
        token_delivery: str = TOKEN_NONCE_CLAIM,
        claim_url: str = "",
        overrides: dict[str, Any] | None = None,
    ) -> pb.BootstrapSpec:
        if token_delivery not in TOKEN_DELIVERIES:
            raise ProviderError(f"instabox bootstrap: invalid token delivery {token_delivery!r}")
        fields = dict(overrides or {})
        for key, expected in (("provider", NAME), ("claim_backend", self.backend)):
            if key in fields and str(fields[key]) != expected:
                raise ProviderError(
                    f"instabox bootstrap override {key} conflicts with {expected!r} (fail-closed)"
                )
        fields["provider"] = NAME
        fields["claim_backend"] = self.backend
        fields.setdefault("name", instance.name or NAME)
        fields.setdefault("profile", profile or self.profile)
        fields.setdefault("token_delivery", token_delivery)
        if claim_url:
            fields.setdefault("claim_url", claim_url)
        try:
            return pb.BootstrapSpec(**fields)
        except (TypeError, ValueError) as exc:
            raise ProviderError(f"instabox bootstrap refused: {type(exc).__name__}") from exc

    def bootstrap(
        self,
        instance: Instance,
        profile: str = "",
        token_delivery: str = TOKEN_NONCE_CLAIM,
        **kwargs: Any,
    ) -> dict[str, Any]:
        self._require_identity()
        spec = self.bootstrap_spec(
            instance,
            profile=profile,
            token_delivery=token_delivery,
            claim_url=str(kwargs.get("claim_url") or ""),
            overrides=kwargs.get("spec_overrides"),
        )
        base = super().bootstrap(instance, profile, token_delivery, **kwargs)
        argv = pb.build_serve_argv(spec)
        result = dict(base or {})
        result.update(
            {
                "mode": self.mode,
                "backend": self.backend,
                "claim_backend": spec.claim_backend,
                "register_url": spec.relay_url,
                "serve_connect": argv[argv.index("-connect") + 1],
                "serve_name": argv[argv.index("-name") + 1],
                "bootstrap_profile": spec.profile,
                "token_delivery": spec.token_delivery,
                "cred_ref": self.cred_ref,
                "credential_resolved": False,
            }
        )
        return result

    # —— 其余生命周期：沿用 Kaggle adapter，但缺控制器时显式不健康 ——
    def provision(self, spec: ProvisionSpec) -> Instance:
        self._require_startable()
        inst = super().provision(spec)
        inst.extra.update(
            {"mode": self.mode, "backend": self.backend, "cred_ref": self.cred_ref}
        )
        return inst

    def health(self, instance: Instance) -> HealthResult:
        if self.controller is None:
            return HealthResult(
                False, "fail-closed", "instabox controller not configured; not a real lane"
            )
        return super().health(instance)

    def capabilities(self) -> dict[str, Any]:
        caps = super().capabilities()
        caps.update(
            {
                "mode": self.mode,
                "backend": self.backend,
                "cred_ref": self.cred_ref,
                "credential_resolved": False,
            }
        )
        return caps


def register(controller: Any = None, **kwargs: Any) -> InstaBoxProvider:
    """构造并注册 InstaBox provider；无控制器时注册成功但 start/provision 失败。"""
    provider = InstaBoxProvider(controller=controller, **kwargs)
    register_provider(provider)
    return provider


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="InstaBox leased provider (Kaggle mode) 最小接线")
    parser.add_argument("--endpoint", default=DEFAULT_PROVIDER_URL, help="8075 provider 载荷 URL")
    parser.add_argument("--dry-run", action="store_true", help="跳过 8075 探针（仍要求控制器）")
    args = parser.parse_args(argv)

    provider = InstaBoxProvider(endpoint=args.endpoint, dry_run=args.dry_run)
    doc: dict[str, Any] = {"config": provider.public_config()}
    try:
        doc["start"] = provider.start()
        rc = 0
    except ProviderError as exc:
        doc["start_error"] = str(exc)
        rc = 2
    print(json.dumps(doc, ensure_ascii=False, sort_keys=True))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
