#!/usr/bin/env python3
"""统一入口：python3 -m harness <tool> [args...]。

在仓库根目录跑。每个工具仍可直接当脚本跑（`python3 harness/<tool>.py …`），
这里只是把入口收敛到一处：工具名 -> 模块名，argv 原样透传，`__main__`
守卫照常触发（runpy 以 run_name="__main__" 执行）。
"""

from __future__ import annotations

import runpy
import sys

TOOLS: dict[str, str] = {
    "admin": "admin_app",
    "bridge-executor": "bridge_executor",
    "deploy-cf": "deploy_cf",
    "env-report": "env_report",
    "bench": "bench_matmul",
    "login-start": "login_start",
    "login-finish": "login_finish",
    "probe": "probe_assign",
    "run-remote": "run_remote",
    "gpu-run": "run_remote",
    "waf": "waf_exempt",
    "cred": "cred",
    "vault-backup": "vault_backup",
    "proxy": "colab_proxy",
    "kaggle-lease": "kaggle_lease",
    "modelscope-lease": "modelscope_lease",
}


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] not in TOOLS:
        print("用法：python3 -m harness <tool> [args...]", file=sys.stderr)
        print("可用工具：", file=sys.stderr)
        for name in TOOLS:
            print(f"  {name}", file=sys.stderr)
        print("各工具也可直接跑：python3 harness/<tool>.py [args...]", file=sys.stderr)
        return 2
    tool = argv[0]
    module = TOOLS[tool]
    sys.argv = [f"harness/{module}.py", *argv[1:]]
    try:
        runpy.run_module(f"harness.{module}", run_name="__main__")
    except SystemExit as exc:
        code = exc.code
        return code if isinstance(code, int) else (0 if code is None else 1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
