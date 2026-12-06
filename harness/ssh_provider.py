#!/usr/bin/env python3
"""通用 SSH provider —— 第二个 resident 实例：给定现成服务器，随接随用。

* provision 直通：instance = 现成服务器（host/user/key 路径来自 spec.extra，
  只记 key **路径**，永不读 key 内容、永不进 argv 之外的地方）。
* bootstrap 经 ssh+scp：命令走 ``ssh … bash -s``（脚本经 stdin，不拼进 argv），
  文件走 scp 0600 临时文件再 ``install -m`` 落位（秘密不进命令串）。
* health 经 ssh 探活：``systemctl is-active <unit>`` + bridge 进程在册。
* pause = 停 systemd 服务（service 级）；destroy = disable 服务并删 unit/env
  文件（不抹服务器本身）；balance 恒 None（无余额概念）。

runner 可注入（``runner(argv, input_bytes, timeout) -> (rc, stdout, stderr)``），
单测全离线。真实实现用 subprocess 且 ``BatchMode=yes``，绝不交互输密码。
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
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

Runner = Callable[[list[str], bytes | None, float], "tuple[int, str, str]"]


def _subprocess_runner(argv: list[str], input_bytes: bytes | None, timeout: float) -> tuple[int, str, str]:
    proc = subprocess.run(
        argv,
        input=input_bytes,
        capture_output=True,
        timeout=float(timeout),
    )
    return (
        int(proc.returncode),
        (proc.stdout or b"").decode("utf-8", "replace"),
        (proc.stderr or b"").decode("utf-8", "replace"),
    )


class SSHExecChannel:
    """ssh 通道：run 经 stdin 喂脚本，write_file 经 scp + install -m。"""

    def __init__(
        self,
        *,
        host: str,
        user: str = "",
        key_path: str = "",
        port: int = 0,
        runner: Runner | None = None,
    ) -> None:
        self.host = str(host)
        self.user = str(user or "")
        self.key_path = str(key_path or "")
        self.port = int(port or 0)
        self.runner: Runner = runner or _subprocess_runner
        self.label = f"{self.user}@{self.host}" if self.user else self.host

    def _ssh_argv(self, remote_command: str) -> list[str]:
        argv = ["ssh"]
        if self.port:
            argv += ["-p", str(self.port)]
        if self.key_path:
            argv += ["-i", self.key_path]
        argv += [
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "-o",
            "ConnectTimeout=15",
            self.label,
            remote_command,
        ]
        return argv

    def run(self, script: str, *, timeout_s: float = 600) -> tuple[int, str, str]:
        # 脚本经 stdin 交给远端 bash -s，脚本本体不出现在 argv 里。
        return self.runner(self._ssh_argv("bash -s"), script.encode(), float(timeout_s))

    def write_file(self, path: str, data: bytes, mode: int = 0o600) -> None:
        # 秘密只经 scp 的临时文件（本地 0600、远端临时名）与 install -m 落位。
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(data)
            local_path = tmp.name
        try:
            Path(local_path).chmod(0o600)
            remote_tmp = f"/tmp/.bridge-stage-{Path(path).name}"
            scp_argv = ["scp"]
            if self.port:
                scp_argv += ["-P", str(self.port)]
            if self.key_path:
                scp_argv += ["-i", self.key_path]
            scp_argv += ["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new", local_path, f"{self.label}:{remote_tmp}"]
            rc, _out, err = self.runner(scp_argv, None, 120.0)
            if rc != 0:
                raise ProviderError(redact(f"scp failed rc={rc}: {err}", ))
            quoted = "'" + str(path).replace("'", "'\\''") + "'"
            quoted_tmp = "'" + remote_tmp.replace("'", "'\\''") + "'"
            rc, _out, err = self.run(
                f"install -m {mode:04o} {quoted_tmp} {quoted} && rm -f {quoted_tmp}",
                timeout_s=120,
            )
            if rc != 0:
                raise ProviderError(redact(f"install failed rc={rc}: {err}"))
        finally:
            try:
                Path(local_path).unlink()
            except OSError:
                pass


class SSHProvider(Provider):
    """现成 SSH 服务器 resident provider（默认 vm-systemd）。"""

    name = "ssh"
    kind = KIND_RESIDENT
    profile = PROFILE_VM_SYSTEMD

    def __init__(
        self,
        *,
        default_key_path: str = "",
        runner: Runner | None = None,
        channel_factory: Callable[[Instance], Any] | None = None,
    ) -> None:
        self.default_key_path = str(default_key_path or "")
        self.runner = runner
        self._channel_factory = channel_factory
        self._channels: dict[str, Any] = {}

    def _channel_for(self, instance: Instance) -> Any:
        if self._channel_factory is not None:
            return self._channel_factory(instance)
        extra = instance.extra or {}
        host = str(extra.get("host") or "")
        endpoint = instance.exec_endpoint or ""
        if not host and endpoint.startswith("ssh://"):
            host = endpoint.removeprefix("ssh://")
        user = str(extra.get("user") or "")
        if "@" in host and not user:
            user, host = host.split("@", 1)
        if not host:
            raise ProviderError("ssh instance missing host (spec.extra.host or ssh://user@host endpoint)")
        key = instance.key_path if hasattr(instance, "key_path") else ""
        key_path = str(extra.get("key_path") or key or self.default_key_path)
        cache_key = f"{user}@{host}:{key_path}"
        if cache_key not in self._channels:
            self._channels[cache_key] = SSHExecChannel(
                host=host,
                user=user,
                key_path=key_path,
                port=int(extra.get("port") or 0),
                runner=self.runner,
            )
        return self._channels[cache_key]

    def open_exec_channel(self, instance: Instance):
        return self._channel_for(instance)

    def provision(self, spec: ProvisionSpec) -> Instance:
        """直通：现成服务器即 instance，不创建/销毁任何机器。"""
        extra = dict(spec.extra or {})
        host = str(extra.get("host") or "")
        user = str(extra.get("user") or "")
        if not host and "@" in str(extra.get("endpoint") or ""):
            host = str(extra["endpoint"])
        if not host:
            raise ProviderError("ssh provision requires spec.extra.host (existing server)")
        if "@" in host and not user:
            user, host = host.split("@", 1)
        key_path = str(extra.get("key_path") or self.default_key_path)
        instance_id = str(extra.get("instance_id") or spec.name or f"ssh-{user}@{host}")
        return Instance(
            id=instance_id,
            provider=self.name,
            kind=str(extra.get("kind") or self.kind),
            profile=str(spec.profile or extra.get("profile") or self.profile),
            name=spec.name or host,
            exec_endpoint=f"ssh://{user}@{host}" if user else f"ssh://{host}",
            region=str(extra.get("region") or spec.region),
            size=str(extra.get("size") or spec.size),
            extra={
                "host": host,
                "user": user,
                "key_path": key_path,
                "port": int(extra.get("port") or 0),
            },
        )

    def health(self, instance: Instance) -> HealthResult:
        channel = self._channel_for(instance)
        unit = f"bridge-executor-{instance.name}"
        try:
            rc, out, err = channel.run(
                f"systemctl is-active {unit} 2>/dev/null || echo inactive; "
                "pgrep -f 'bridge serve' >/dev/null && echo proc-alive || echo proc-dead",
                timeout_s=60,
            )
        except Exception as exc:  # noqa: BLE001
            return HealthResult(False, "error", redact(f"{type(exc).__name__}: {exc}"))
        text = (out or "").strip()
        ok = rc == 0 and "active" in text and "inactive" not in text and "proc-dead" not in text
        return HealthResult(ok=ok, status="active" if ok else "inactive", detail=(text or err.strip())[-300:])

    def pause(self, instance: Instance) -> dict[str, Any]:
        channel = self._channel_for(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, out, err = channel.run(f"systemctl stop {unit}", timeout_s=120)
        if rc != 0:
            raise ProviderError(redact(f"ssh pause (stop {unit}) failed rc={rc}: {out} {err}"))
        return {"paused": True, "unit": unit}

    def resume(self, instance: Instance) -> dict[str, Any]:
        channel = self._channel_for(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, out, err = channel.run(f"systemctl start {unit}", timeout_s=120)
        if rc != 0:
            raise ProviderError(redact(f"ssh resume (start {unit}) failed rc={rc}: {out} {err}"))
        return {"resumed": True, "unit": unit}

    def destroy(self, instance: Instance) -> dict[str, Any]:
        """服务级 destroy：stop+disable+删 unit/env（不抹服务器）。"""
        channel = self._channel_for(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, out, err = channel.run(
            f"systemctl disable --now {unit} 2>/dev/null; "
            f"rm -f /etc/systemd/system/{unit}.service /etc/{unit}.env /etc/{unit}.env.nonce; "
            "systemctl daemon-reload",
            timeout_s=180,
        )
        if rc != 0:
            raise ProviderError(redact(f"ssh destroy failed rc={rc}: {out} {err}"))
        return {"destroyed": True, "unit": unit, "note": "service removed; server untouched"}

    def balance(self) -> dict[str, Any] | None:
        return None

    def capabilities(self) -> dict[str, Any]:
        caps = super().capabilities()
        caps["docker"] = True  # 通用服务器多数可装 docker；此处声明可选 profile 可达
        caps["outbound"] = True
        return caps

    def revoke_token(self, instance: Instance) -> dict[str, Any]:
        channel = self._channel_for(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, _out, _err = channel.run(
            f"rm -f /etc/{unit}.env /etc/{unit}.env.nonce",
            timeout_s=60,
        )
        return {"revoked": rc == 0, "rc": rc}

    def deregister(self, instance: Instance) -> dict[str, Any]:
        channel = self._channel_for(instance)
        unit = f"bridge-executor-{instance.name}"
        rc, _out, _err = channel.run(f"systemctl stop {unit} 2>/dev/null || true", timeout_s=120)
        return {"deregistered": True, "rc": rc}
