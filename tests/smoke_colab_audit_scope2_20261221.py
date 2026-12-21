#!/usr/bin/env python3
"""Real broker smoke for capability exact-repo scope audit (no token output).

用法：
  python3 tests/smoke_colab_audit_scope2_20261221.py \
      --cred-dir /tmp/.colab-lab/cred-broker

读取当前 process env 以及 cred-dir 下的 *.env（含 per-repo lane-<repo>.env
与 generic lane.env），对五个工作区仓逐一真跑 `git ls-remote ... HEAD`
（经 broker insteadOf + cred-git-helper），验证每个 exact-repo 凭据只对自
己的仓 rc=0，对其它仓 rc=128 / HTTP 403。只打印脱敏元数据与 rc，不打印任何
凭据值。
"""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import workspace_provision as wp  # noqa: E402

CAPABILITY_KEYS = wp.CAPABILITY_KEYS
REPO_NAMES = [str(item["name"]) for item in wp.WORKSPACE_REPOS]
SECRET_RE = re.compile(
    r"(cbt_[A-Za-z0-9_-]+|cbk_[A-Za-z0-9_-]+|cba_[A-Za-z0-9_-]+"
    r"|gh[pousr]_[A-Za-z0-9]+|github_pat_[A-Za-z0-9_]+"
    r"|Bearer\s+\S+)"
)


def redact(text: str) -> str:
    return SECRET_RE.sub("<redacted>", text)


def fingerprint(values: dict[str, str]) -> str:
    token = values.get("BRIDGE_CRED_TOKEN", "")
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:12] if token else ""


def parse_env_file(path: Path) -> dict[str, str]:
    parsed = wp._parse_lane_env_text(path.read_text(encoding="utf-8"))
    return {k: parsed[k] for k in CAPABILITY_KEYS if parsed.get(k)}


def context_expected_repo(name: str, values: dict[str, str], process_repo: str) -> str:
    if name == "process_env":
        return process_repo
    if name.endswith(".env") and name.startswith("lane-") and name != "lane.env":
        return name[len("lane-") : -len(".env")]
    if name == "lane.env":
        return "bridge"
    return ""


def ls_remote(url: str, values: dict[str, str], gitconfig: Path, home: Path) -> tuple[int, str]:
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "HOME": str(home),
        "GIT_CONFIG_GLOBAL": str(gitconfig),
        "GIT_TERMINAL_PROMPT": "0",
        "LANG": "C",
    }
    env.update(values)
    last = (1, "")
    for _attempt in range(3):
        proc = subprocess.run(
            ["git", "ls-remote", url, "HEAD"],
            env=env,
            text=True,
            capture_output=True,
            timeout=45,
        )
        detail = redact(((proc.stderr or "") + "\n" + (proc.stdout or "")).strip())
        last = (proc.returncode, detail)
        if proc.returncode == 0:
            return last
        if not re.search(r"returned error: 5\d\d", detail):
            return last
    return last


def classify(rc: int, detail: str) -> str:
    if rc == 0:
        return "OK"
    if "returned error: 403" in detail:
        return "DENIED403"
    if "returned error: 401" in detail:
        return "DENIED401"
    return "ERR"


def build_gitconfig(directory: Path) -> Path:
    broker = "https://code.stickland.top/v1/cred/v1/git/git/github/"
    path = directory / "gitconfig"
    path.write_text(
        "[credential]\n"
        "\thelper = !cred-git-helper\n"
        f'[url "{broker}"]\n'
        "\tinsteadOf = https://github.com/\n"
        "\tinsteadOf = git@github.com:\n",
        encoding="utf-8",
    )
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cred-dir", default="/tmp/.colab-lab/cred-broker")
    parser.add_argument("--process-repo", default="colab-lab")
    args = parser.parse_args(argv)

    cred_dir = Path(args.cred_dir)
    contexts: dict[str, dict[str, str]] = {}
    proc_values = {
        k: str(os.environ.get(k) or "")
        for k in CAPABILITY_KEYS
        if os.environ.get(k)
    }
    if len(proc_values) == len(CAPABILITY_KEYS):
        contexts["process_env"] = proc_values
    if cred_dir.is_dir():
        for path in sorted(cred_dir.glob("*.env")):
            values = parse_env_file(path)
            if len(values) == len(CAPABILITY_KEYS):
                contexts[path.name] = values
    if not contexts:
        print("NO_CAPABILITY_CONTEXTS", file=sys.stderr)
        return 1

    missing_per_repo = [
        name for name in REPO_NAMES if f"lane-{name}.env" not in contexts
    ]
    print(f"REPOS={REPO_NAMES}")
    print(f"MISSING_PER_REPO_ENV={missing_per_repo}")

    print("== selection under current process env ==")
    for repo in REPO_NAMES:
        pairs, meta = wp._select_repo_capability_pairs(dict(os.environ), repo)
        print(
            f"SELECT repo={repo} source={meta.get('source')} "
            f"env_file={meta.get('env_file') or '-'} fp={fingerprint(pairs or {})}"
        )

    ok = True
    with tempfile.TemporaryDirectory(prefix="audit-scope2-smoke-") as tmp:
        tmp_path = Path(tmp)
        home = tmp_path / "home"
        home.mkdir()
        gitconfig = build_gitconfig(tmp_path)
        print("== real git ls-remote matrix (broker rewrite) ==")
        for ctx_name, values in contexts.items():
            expected = context_expected_repo(ctx_name, values, args.process_repo)
            print(
                f"CTX name={ctx_name} lane={values.get('BRIDGE_CRED_LANE')} "
                f"lease={values.get('BRIDGE_CRED_LEASE')} fp={fingerprint(values)} "
                f"expected_repo={expected or '-'}"
            )
            for repo in REPO_NAMES:
                url = wp.REPO_URLS[repo]
                rc, detail = ls_remote(url, values, gitconfig, home)
                klass = classify(rc, detail)
                want_ok = repo == expected
                passed = (rc == 0 and klass == "OK") if want_ok else (
                    rc != 0 and klass == "DENIED403"
                )
                ok = ok and passed
                first = "; ".join(
                    line for line in detail.splitlines()[-2:] if line.strip()
                )
                print(
                    f"  repo={repo} rc={rc} class={klass} "
                    f"expect={'OK' if want_ok else 'DENIED403'} "
                    f"{'PASS' if passed else 'MISMATCH'} detail={first[:200]}"
                )
    print("REAL_SMOKE_OK" if ok else "REAL_SMOKE_MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
