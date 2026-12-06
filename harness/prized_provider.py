#!/usr/bin/env python3
"""Prized (Box API) resident provider —— 第一个 resident 实例，全 mock 可测。

API 客户端口径（lane 内只用 mock，不调用真实 API）：

* 基址 ``https://api.prized.dev/api/v1``，Bearer key **只**从控制面 0600 文件读
  （构造时仅记路径，首次调用时读并校验权限位；key 永不进 argv/日志/报告/git）。
* create box：``POST /boxes {name, size, region, auto_pause}`` →
  poll ``GET /boxes/{id}`` 直到 ``status=running``（超时/终态失败明确报错）。
* pause/resume/delete：``POST /boxes/{id}/pause|/resume``、``DELETE /boxes/{id}``。
* balance：``GET /balance`` → ``{amount}``；runway_h = amount / 小时燃速
  （``burn_rate_per_h``，由舰队规模配置；未知燃速时 runway_h=None）。
  4 小时舰队余额门：``ensure_fleet_balance(min_runway_h=4.0)`` 不足即抛错。
* capacity 503：指数退避重试（只对 503/429；注入 sleep 可测）。
* auto-pause off 开关：``POST /boxes/{id}/auto-pause {auto_pause:false}``，
  典型时机是 plan/topup 之后调用 ``disable_auto_pause_after_topup`` 重新武装。
* exec 通道二选一结论：**edge /exec 为主通道**（``POST /boxes/{id}/exec``，
  与 API 同基址、同 Bearer、HTTPS；文件写入走 ``stdin_b64`` 独立字段，
  秘密不进 command 串），放弃 prized CLI——CLI 需在控制面另装二进制并处理
  其交互式登录态，cron/headless 场景更脆弱。exec 通道实现见
  :class:`PrizedExecChannel`，满足 ``provider_bootstrap.ExecChannel`` 协议。

以下端点路径是本 lane 的 mock 契约（真实路径以 Prized API 文档为准，
只需改 ``PrizedClient`` 里的路径常量，provider 层不受影响）。
"""

from __future__ import annotations

import base64
import json
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable

_HARNESS_DIR = Path(__file__).resolve().parent
if str(_HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(_HARNESS_DIR))

from providers import (  # noqa: E402
    KIND_RESIDENT,
    PROFILE_VM_SYSTEMD,
    HealthResult,
    Instance,
    Provider,
    ProviderError,
    ProvisionSpec,
    redact,
)

API_BASE = "https://api.prized.dev/api/v1"
DEFAULT_FLEET_MIN_RUNWAY_H = 4.0
TERMINAL_FAILURE_STATUSES = frozenset({"failed", "error", "deleted"})

Transport = Callable[[str, str, dict[str, str], dict[str, Any] | None, float], "tuple[int, dict[str, Any]]"]


class PrizedApiError(ProviderError):
    def __init__(self, message: str, *, status: int = 0) -> None:
        super().__init__(message)
        self.status = status


class InsufficientBalance(ProviderError):
    pass


def _urllib_transport(method: str, url: str, headers: dict[str, str], body: dict[str, Any] | None, timeout: float):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            doc = json.loads(raw) if raw else {}
            return int(resp.status), doc if isinstance(doc, dict) else {"value": doc}
    except urllib.error.HTTPError as exc:
        raw = exc.read() if hasattr(exc, "read") else b""
        try:
            doc = json.loads(raw) if raw else {}
        except ValueError:
            doc = {}
        return int(exc.code), doc if isinstance(doc, dict) else {}
    except Exception as exc:  # noqa: BLE001 — 只带异常类型，不带 url/正文
        raise PrizedApiError(f"prized transport failed: {type(exc).__name__}") from exc


class PrizedClient:
    """Prized Box API 客户端（transport 可注入，全 mock 单测）。"""

    def __init__(
        self,
        *,
        key_file: str = "",
        api_key: str | None = None,
        base_url: str = API_BASE,
        transport: Transport | None = None,
        timeout_s: float = 30.0,
        max_retries: int = 4,
        backoff_base_s: float = 1.0,
        sleep: Callable[[float], None] | None = None,
        now: Callable[[], float] | None = None,
    ) -> None:
        # api_key 明文入参仅供测试注入假 key；生产路径必须走 key_file（0600）。
        self.key_file = str(key_file or "")
        self._api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.transport = transport or _urllib_transport
        self.timeout_s = float(timeout_s)
        self.max_retries = int(max_retries)
        self.backoff_base_s = float(backoff_base_s)
        self._sleep = sleep or time.sleep
        self._now = now or time.time

    # —— key（只从控制面 0600 文件读）——
    def _key(self) -> str:
        if self._api_key:
            return self._api_key
        if not self.key_file:
            raise ProviderError("prized api key file not configured (control-plane 0600 file required)")
        path = Path(self.key_file).expanduser()
        if not path.is_file():
            raise ProviderError(f"prized api key file not found: {path}")
        mode = path.stat().st_mode & 0o777
        if mode & 0o077:
            raise ProviderError(
                f"prized api key file {path} must be 0600 (found {oct(mode)}); refusing to read"
            )
        key = path.read_text(encoding="utf-8").strip()
        if not key:
            raise ProviderError(f"prized api key file {path} is empty")
        return key

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._key()}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "colab-lab-prized-provider/1.0",
        }

    def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        retry_capacity: bool = True,
    ) -> dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        attempts = 0
        while True:
            status, doc = self.transport(method, url, self._headers(), body, self.timeout_s)
            if status == 503 and retry_capacity and attempts < self.max_retries:
                # capacity 退避：指数退避 + 确定性序列（测试可断言 sleep 值）
                delay = self.backoff_base_s * (2**attempts)
                self._sleep(delay)
                attempts += 1
                continue
            if status == 429 and retry_capacity and attempts < self.max_retries:
                self._sleep(self.backoff_base_s * (2**attempts))
                attempts += 1
                continue
            if 200 <= status < 300:
                return doc if isinstance(doc, dict) else {"value": doc}
            detail = redact(str(doc.get("error") or doc.get("message") or ""), self._api_key or "")
            raise PrizedApiError(
                f"prized {method} {path} failed HTTP {status}" + (f": {detail}" if detail else ""),
                status=status,
            )

    # —— boxes ——
    def create_box(
        self, *, name: str = "", size: str = "", region: str = "", auto_pause: bool = True
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"auto_pause": bool(auto_pause)}
        if name:
            body["name"] = name
        if size:
            body["size"] = size
        if region:
            body["region"] = region
        return self.request("POST", "/boxes", body)

    def get_box(self, box_id: str) -> dict[str, Any]:
        return self.request("GET", f"/boxes/{box_id}")

    def poll_running(
        self, box_id: str, *, timeout_s: float = 600.0, interval_s: float = 15.0
    ) -> dict[str, Any]:
        deadline = self._now() + float(timeout_s)
        while True:
            box = self.get_box(box_id)
            status = str(box.get("status") or "").lower()
            if status == "running":
                return box
            if status in TERMINAL_FAILURE_STATUSES:
                raise ProviderError(f"prized box {box_id} entered failure state {status!r}")
            if self._now() >= deadline:
                raise ProviderError(f"prized box {box_id} not running within {timeout_s}s (last={status!r})")
            self._sleep(float(interval_s))

    def pause_box(self, box_id: str) -> dict[str, Any]:
        return self.request("POST", f"/boxes/{box_id}/pause", {})

    def resume_box(self, box_id: str) -> dict[str, Any]:
        return self.request("POST", f"/boxes/{box_id}/resume", {})

    def delete_box(self, box_id: str) -> dict[str, Any]:
        return self.request("DELETE", f"/boxes/{box_id}")

    def set_auto_pause(self, box_id: str, enabled: bool) -> dict[str, Any]:
        return self.request("POST", f"/boxes/{box_id}/auto-pause", {"auto_pause": bool(enabled)})

    def disable_auto_pause_after_topup(self, box_id: str) -> dict[str, Any]:
        """plan/topup 后重新武装：关掉 auto-pause，防余额恢复后立刻被暂停。"""
        return self.set_auto_pause(box_id, False)

    # —— balance ——
    def get_balance(self) -> float:
        doc = self.request("GET", "/balance")
        amount = doc.get("amount", doc.get("balance"))
        try:
            return float(amount)
        except (TypeError, ValueError) as exc:
            raise ProviderError("prized /balance response missing numeric amount") from exc

    def exec_box(self, box_id: str, command: str, stdin_b64: str = "") -> dict[str, Any]:
        body: dict[str, Any] = {"command": command}
        if stdin_b64:
            body["stdin_b64"] = stdin_b64
        return self.request("POST", f"/boxes/{box_id}/exec", body, retry_capacity=False)


class PrizedExecChannel:
    """edge /exec 通道（满足 ExecChannel 协议）。write_file 走 stdin_b64。"""

    def __init__(self, client: PrizedClient, box_id: str) -> None:
        self.client = client
        self.box_id = box_id

    def run(self, script: str, *, timeout_s: float = 600) -> tuple[int, str, str]:
        doc = self.client.exec_box(self.box_id, script)
        rc = int(doc.get("exit_code", doc.get("rc", -1)))
        return rc, str(doc.get("stdout") or ""), str(doc.get("stderr") or "")

    def write_file(self, path: str, data: bytes, mode: int = 0o600) -> None:
        # 命令串固定模式（路径单独引用），文件内容只走 stdin_b64 字段。
        quoted = "'" + str(path).replace("'", "'\\''") + "'"
        command = f"install -m {mode:04o} /dev/stdin {quoted}"
        doc = self.client.exec_box(
            self.box_id, command, stdin_b64=base64.b64encode(data).decode()
        )
        rc = int(doc.get("exit_code", doc.get("rc", -1)))
        if rc != 0:
            raise ProviderError(f"prized write_file failed rc={rc} for {path}")


class PrizedProvider(Provider):
    """Prized resident provider（vm-systemd）。"""

    name = "prized"
    kind = KIND_RESIDENT
    profile = PROFILE_VM_SYSTEMD

    def __init__(
        self,
        client: PrizedClient | None = None,
        *,
        key_file: str = "",
        burn_rate_per_h: float | None = None,
        poll_timeout_s: float = 600.0,
        poll_interval_s: float = 15.0,
    ) -> None:
        self.client = client or PrizedClient(key_file=key_file)
        self.burn_rate_per_h = burn_rate_per_h
        self.poll_timeout_s = float(poll_timeout_s)
        self.poll_interval_s = float(poll_interval_s)
        self._channel_cache: dict[str, PrizedExecChannel] = {}

    # —— provision / bootstrap ——
    def provision(self, spec: ProvisionSpec) -> Instance:
        box = self.client.create_box(
            name=spec.name,
            size=spec.size,
            region=spec.region,
            auto_pause=spec.auto_pause,
        )
        box_id = str(box.get("id") or "")
        if not box_id:
            raise ProviderError("prized create_box response missing id")
        running = self.client.poll_running(
            box_id, timeout_s=self.poll_timeout_s, interval_s=self.poll_interval_s
        )
        return Instance(
            id=box_id,
            provider=self.name,
            kind=self.kind,
            profile=self.profile,
            name=str(running.get("name") or spec.name),
            exec_endpoint=f"prized:{box_id}",
            region=str(running.get("region") or spec.region),
            size=str(running.get("size") or spec.size),
            extra={"auto_pause": bool(spec.auto_pause)},
        )

    def open_exec_channel(self, instance: Instance) -> PrizedExecChannel:
        box_id = instance.id or instance.exec_endpoint.removeprefix("prized:")
        if box_id not in self._channel_cache:
            self._channel_cache[box_id] = PrizedExecChannel(self.client, box_id)
        return self._channel_cache[box_id]

    # bootstrap 走基类：profile 缺省 vm-systemd，token 经 PrizedExecChannel.write_file。

    def health(self, instance: Instance) -> HealthResult:
        try:
            box = self.client.get_box(instance.id)
        except Exception as exc:  # noqa: BLE001
            return HealthResult(False, "error", redact(f"{type(exc).__name__}: {exc}"))
        status = str(box.get("status") or "")
        ok = status.lower() == "running"
        detail = status
        if ok:
            try:
                rc, out, _err = self.open_exec_channel(instance).run(
                    "systemctl is-active bridge-executor 2>/dev/null || pgrep -f 'bridge serve' >/dev/null && echo alive || echo dead",
                    timeout_s=30,
                )
                detail = str(out or "").strip()[-300:]
                ok = rc == 0 and "dead" not in detail
            except Exception as exc:  # noqa: BLE001 — exec 探活失败即不健康，盒子本身仍在
                ok = False
                detail = redact(f"exec probe failed: {type(exc).__name__}")
        return HealthResult(ok=ok, status=status, detail=detail)

    def pause(self, instance: Instance) -> dict[str, Any]:
        return self.client.pause_box(instance.id)

    def resume(self, instance: Instance) -> dict[str, Any]:
        return self.client.resume_box(instance.id)

    def destroy(self, instance: Instance) -> dict[str, Any]:
        return self.client.delete_box(instance.id)

    # —— balance / 舰队门 ——
    def _runway_h(self, amount: float) -> float | None:
        if self.burn_rate_per_h is None or self.burn_rate_per_h <= 0:
            return None
        return amount / float(self.burn_rate_per_h)

    def balance(self) -> dict[str, Any] | None:
        amount = self.client.get_balance()
        return {"amount": amount, "runway_h": self._runway_h(amount)}

    def ensure_fleet_balance(self, min_runway_h: float = DEFAULT_FLEET_MIN_RUNWAY_H) -> dict[str, Any]:
        """4 小时舰队余额门：runway 不足（含未知燃速）直接抛错，禁止开新盒。"""
        bal = self.balance()
        assert bal is not None  # prized 恒有余额概念
        runway = bal.get("runway_h")
        if runway is None:
            raise InsufficientBalance(
                "prized fleet balance gate: burn rate unknown, runway cannot be verified"
            )
        if float(runway) < float(min_runway_h):
            raise InsufficientBalance(
                f"prized fleet balance gate: runway {float(runway):.2f}h < {float(min_runway_h):.2f}h (amount={bal.get('amount')})"
            )
        return bal

    def fleet_burn_rate_per_h(self, hourly_costs: list[float]) -> float:
        """由各盒小时价估算舰队燃速（中位数抗离群，空列表返回 0）。"""
        vals = [float(c) for c in hourly_costs if isinstance(c, (int, float)) and not isinstance(c, bool)]
        return float(statistics.median(vals)) * max(1, len(vals)) if vals else 0.0

    def capabilities(self) -> dict[str, Any]:
        caps = super().capabilities()
        caps["outbound"] = True
        # Prized box 是带 systemd 的 VM；docker 能力以盒内实测为准，保守报 False。
        caps["docker"] = False
        return caps

    # —— 生命周期钩子 ——
    def revoke_token(self, instance: Instance) -> dict[str, Any]:
        channel = self.open_exec_channel(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, _out, _err = channel.run(
            f"rm -f /etc/{unit}.env /etc/{unit}.env.nonce",
            timeout_s=60,
        )
        return {"revoked": rc == 0, "rc": rc}

    def deregister(self, instance: Instance) -> dict[str, Any]:
        # 停服务即从 relay 注销其隧道（serve 退出后 relay 侧记录自然消失）；
        # 若 relay 侧有显式注销端点，在此处补调用。
        channel = self.open_exec_channel(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, _out, _err = channel.run(f"systemctl stop {unit} 2>/dev/null || true", timeout_s=120)
        return {"deregistered": True, "rc": rc}
