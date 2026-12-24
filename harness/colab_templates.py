#!/usr/bin/env python3
"""Colab 侧执行的脚本模板（纯字符串常量）。

从 executor_lease.py 拆出：三个模板合起来近 600 行，且与“本地租约管理”
不是同一职责。渲染仍在 executor_lease.py（_render / build_bootstrap /
build_kill_script / build_probe_script），这里只放模板原文。

模板里的 @@PLACEHOLDER@@ 由 _render 用 repr() 替换；模板本身不在控制面
执行，只经 execute_code 发到 Colab runtime 上跑。
"""

from __future__ import annotations

#: git 凭证 staging 片段（bootstrap 自带；根治 lane Gate0 依赖外部 sync push 才能
#: 拿到凭据的问题）。作为独立常量被 _BOOTSTRAP_TEMPLATE 拼接，也被
#: provider_bootstrap.render_kernel_blocking 原样嵌入，两处一份实现不漂移。
#:
#: 安全边界：凭据值永不打印、永不进返回值/日志/渲染产物；结果只含
#: 路径、mode、字节数与 ls-remote 的 rc。显式远端，禁止从租约文件推断。
#: staging 候选根都是既有安全通道的落点（relay sync push 目标
#: /work/gitcred-stage，lane 既往 staging 区 /work/credstage）。
_GIT_CRED_STAGE_TEMPLATE = r'''

#: 显式 git 远端（自证用），禁止从租约文件推断。
GIT_CRED_REMOTE = "https://github.com/stickland1101/colab-lab.git"
#: staging 候选根（既有安全通道落点），每个根下按标准文件名查找。
GIT_CRED_STAGE_ROOTS = ("/work/credstage", "/work/gitcred-stage")
GIT_CRED_STAGE_FILES = (".git-credentials", ".config/git/credentials", "credentials")
GIT_CRED_LSREMOTE_TIMEOUT_S = 60
#: 默认凭据路径与 helper 值（2026-12-09：匿名 HTTPS 在租约出口系统性 401）。
#: 只写路径，不写凭据值。
GIT_CRED_DEFAULT_STAGE_FILE = "/work/gitcred-stage/.git-credentials"
GIT_CRED_DEFAULT_HELPER = "store --file=/work/gitcred-stage/.git-credentials"
#: bootstrap 以 root/HOME=/root 跑，lane 会话以 root/HOME=/tmp 跑；
#: 两处 .gitconfig 都是租约上 git 实际会读的全局配置，都要覆盖。
GIT_CRED_SESSION_HOMES = ("/root", "/tmp")


def _git_cred_stage_candidates(stage_roots=None):
    roots = tuple(stage_roots) if stage_roots else GIT_CRED_STAGE_ROOTS
    for root in roots:
        for rel in GIT_CRED_STAGE_FILES:
            yield os.path.join(root, rel)


def ensure_git_default_credential(stage_file=None, homes=None, home=None):
    """staged 凭据存在时，把租约 git 全局 helper 指向它（不复制、不落空文件）。

    - ``/work/gitcred-stage/.git-credentials`` 不存在时静默跳过，返回 skipped=True，
      绝不抛错、绝不创建空凭据文件，也不改变既有 helper。
    - 覆盖 bootstrap 的 HOME（root=/root）与 lane 会话的 HOME（/tmp），
      通过 ``git config --file`` 精确写入各自的 .gitconfig。
    - 返回值只含 helper 与配置路径，不含任何凭据值。
    """
    stage_file = stage_file or GIT_CRED_DEFAULT_STAGE_FILE
    if not os.path.isfile(stage_file):
        return {"helper": GIT_CRED_DEFAULT_HELPER, "configs": [], "skipped": True}
    primary = home or os.path.expanduser("~")
    selected = []
    for candidate in (primary,) + tuple(homes if homes is not None else GIT_CRED_SESSION_HOMES):
        if candidate and candidate not in selected and os.path.isdir(candidate):
            selected.append(candidate)
    written = []
    for candidate in selected:
        cfg = os.path.join(candidate, ".gitconfig")
        subprocess.run(
            ["git", "config", "--file", cfg, "credential.helper", GIT_CRED_DEFAULT_HELPER],
            check=True, capture_output=True, timeout=30,
        )
        written.append(cfg)
    return {"helper": GIT_CRED_DEFAULT_HELPER, "configs": written, "skipped": False}


def ensure_git_credentials(stage_roots=None, remote=None, home=None):
    """把 staging 区的 git 凭据装到 ~/.config/git/credentials（0600），并做 ls-remote 自证。

    - 自动 mkdir -p ~/.config/git（租约 HOME 可能是 /tmp，目录可能不存在）。
    - 凭据只从既有安全通道的 staging 路径复制，落位后 chmod 0600，
      并把 credential.helper 设为 store（写 $HOME/.gitconfig）。
    - staged 原文件存在时，再把默认 helper 指向它（覆盖 root/lane 两个 HOME），
      缺文件时静默跳过，不因此失败、不创建空凭据文件。
    - git ls-remote 显式远端自证；只记录 rc，stdout/stderr 一律不上抛。
    - 任一候选路径都找不到时抛 RuntimeError：bootstrap 明确失败，不静默放行。
    - 返回 dict 仅含 src/dst/mode/bytes/ls_remote_rc/default_helper，不含任何凭据值。
    """
    home = home or os.path.expanduser("~")
    dst_dir = os.path.join(home, ".config", "git")
    os.makedirs(dst_dir, exist_ok=True)
    dst = os.path.join(dst_dir, "credentials")
    src = next((p for p in _git_cred_stage_candidates(stage_roots) if os.path.isfile(p)), None)
    if src is None:
        roots = list(stage_roots) if stage_roots else list(GIT_CRED_STAGE_ROOTS)
        raise RuntimeError(
            "gitcred staging missing: roots=%s files=%s" % (roots, list(GIT_CRED_STAGE_FILES))
        )
    shutil.copyfile(src, dst)
    os.chmod(dst, 0o600)
    subprocess.run(
        ["git", "config", "--global", "credential.helper", "store"],
        check=True, capture_output=True, timeout=30,
    )
    env = dict(os.environ)
    env["GIT_TERMINAL_PROMPT"] = "0"
    r = subprocess.run(
        ["git", "ls-remote", remote or GIT_CRED_REMOTE, "HEAD"],
        capture_output=True, text=True, timeout=GIT_CRED_LSREMOTE_TIMEOUT_S, env=env,
    )
    # 默认 helper 指向 staged 原文件：只在本租约确实 staging 过时写入，
    # 缺文件时静默跳过，不影响本函数既有 staging 语义。
    default_helper = ensure_git_default_credential(home=home)
    return {
        "src": src,
        "dst": dst,
        "mode": oct(os.stat(dst).st_mode & 0o777),
        "bytes": os.path.getsize(dst),
        "ls_remote_rc": r.returncode,
        "default_helper": default_helper,
    }
'''

#: capability-only 模式片段（bridge cred-broker 契约的租约侧）。与 staging
#: 片段并列：默认关时不执行、不改变旧路径；开启后不再落任何 .git-credentials
#: 副本、不再设 store helper，只校验 BRIDGE_CRED_* 七值并把 helper 指向
#: cred-git-helper（lane 镜像自带），同时 scrub 既有副本与 store 指针。
#: 只输路径/键名元数据，永不输出任何凭据值。
_GIT_CRED_CAPABILITY_TEMPLATE = r'''

#: bridge cred-broker 契约的七个 lane 环境键（internal/credbroker 同源）。
GIT_CRED_CAPABILITY_KEYS = (
    "BRIDGE_CRED_URL",
    "BRIDGE_CRED_TOKEN",
    "BRIDGE_CRED_EXPIRES",
    "BRIDGE_CRED_MAX_EXPIRES",
    "BRIDGE_CRED_ID",
    "BRIDGE_CRED_LANE",
    "BRIDGE_CRED_LEASE",
)
#: git 经 shell 调 helper；helper 只从环境读票，不落盘、不进 argv。
GIT_CRED_CAPABILITY_HELPER = "!cred-git-helper --direct"
GIT_CRED_CAPABILITY_HELPER_PATH = "/usr/local/bin/cred-git-helper"
#: scrub 路径清单（只 stat/unlink，不读内容）。
GIT_CRED_SCRUB_DIRS = ("/work/gitcred-stage", "/work/credstage")
GIT_CRED_SCRUB_FILES = (
    "/root/.git-credentials",
    "/tmp/.git-credentials",
    "/root/.config/git/credentials",
    "/tmp/.config/git/credentials",
)
GIT_CRED_HELPER_CONFIGS = ("/root/.gitconfig", "/tmp/.gitconfig")
#: bootstrap 以 root/HOME=/root 跑，lane 会话以 root/HOME=/tmp 跑。
GIT_CRED_SESSION_HOMES = ("/root", "/tmp")


def git_cred_capability_pairs():
    """校验七个 BRIDGE_CRED_* 存在；缺任一键即 fail-closed（不回退 PAT）。

    报错只列键名，绝不打印任何值。
    """
    missing = [
        k for k in GIT_CRED_CAPABILITY_KEYS
        if not str(os.environ.get(k, "")).strip()
    ]
    if missing:
        raise RuntimeError(
            "gitcred capability missing keys: %s" % ", ".join(missing)
        )
    return {k: str(os.environ[k]).strip() for k in GIT_CRED_CAPABILITY_KEYS}


def scrub_git_cred_staging():
    """删除既有 staged 凭据副本与 store helper 指针。

    - 目录/文件只 stat 后 unlink/rmtree，**不打开、不读取**任何凭据内容。
    - helper 指针只清 ``store`` / ``store --file=...`` 一类（旧链路写法），
      其他 helper 值原样保留；读到的只是命令/路径，不是凭据。
    - 返回只含路径与 helper 动作的元数据。
    """
    removed, absent = [], []
    for path in GIT_CRED_SCRUB_DIRS:
        if os.path.isdir(path):
            try:
                shutil.rmtree(path)
                removed.append(path)
            except OSError:
                absent.append(path)
        else:
            absent.append(path)
    for path in GIT_CRED_SCRUB_FILES:
        if os.path.isfile(path):
            try:
                os.unlink(path)
                removed.append(path)
            except OSError:
                absent.append(path)
        else:
            absent.append(path)
    helper_unset = []
    for cfg in GIT_CRED_HELPER_CONFIGS:
        if not os.path.isfile(cfg):
            continue
        try:
            got = subprocess.run(
                ["git", "config", "--file", cfg, "--get-all", "credential.helper"],
                capture_output=True, text=True, timeout=30,
            )
        except (OSError, subprocess.SubprocessError):
            continue
        values = [v.strip() for v in (got.stdout or "").splitlines() if v.strip()]
        stale = [
            v for v in values
            if v == "store"
            or v.startswith("store --file=")
            or "/work/gitcred-stage" in v
            or "/work/credstage" in v
        ]
        if not stale:
            continue
        keep = [v for v in values if v not in stale]
        try:
            subprocess.run(
                ["git", "config", "--file", cfg, "--unset-all", "credential.helper"],
                check=True, capture_output=True, timeout=30,
            )
            for val in keep:
                subprocess.run(
                    ["git", "config", "--file", cfg, "--add", "credential.helper", val],
                    check=True, capture_output=True, timeout=30,
                )
            helper_unset.append(cfg)
        except (OSError, subprocess.SubprocessError):
            pass
    return {"removed": removed, "absent": absent, "helper_unset": helper_unset}


def ensure_git_cred_capability(homes=None, helper=None, require_helper=True):
    """capability-only：校验七值 → scrub 旧副本 → helper 指向 cred-git-helper。

    不创建、不复制任何 ``.git-credentials``；写入的只有 helper 命令（不含票）。
    helper 二进制缺失时 fail-closed（默认 require_helper=True）：没有 helper
    就等于没有 git 能力，绝不静默回退到 store/PAT。
    """
    pairs = git_cred_capability_pairs()
    helper = helper or GIT_CRED_CAPABILITY_HELPER
    found = shutil.which("cred-git-helper") or (
        GIT_CRED_CAPABILITY_HELPER_PATH
        if os.path.isfile(GIT_CRED_CAPABILITY_HELPER_PATH)
        else ""
    )
    if require_helper and not found:
        raise RuntimeError(
            "gitcred capability needs cred-git-helper on the lane image "
            "(PATH or %s)" % GIT_CRED_CAPABILITY_HELPER_PATH
        )
    scrub = scrub_git_cred_staging()
    written = []
    rewritten = []
    cred_url = str(pairs.get("BRIDGE_CRED_URL") or "").strip().rstrip("/")
    rewrite_prefix = ""
    if cred_url and "://" in cred_url and "@" not in cred_url.split("://", 1)[1].split("/", 1)[0]:
        rewrite_prefix = cred_url + "/v1/git/git/github/"
    for home in tuple(homes if homes is not None else GIT_CRED_SESSION_HOMES):
        if not home or not os.path.isdir(home):
            continue
        cfg = os.path.join(home, ".gitconfig")
        subprocess.run(
            ["git", "config", "--file", cfg, "credential.helper", helper],
            check=True, capture_output=True, timeout=30,
        )
        written.append(cfg)
        # direct helper：github https/ssh 只写 pushInsteadOf（fetch 直连），
        # helper 限定到 github 主机并带 useHttpPath，与 bridge cred install
        # 的 direct 形态一致。旧租约残留的 https insteadOf 必须 unset，
        # 否则 fetch 仍被导流到 broker。
        if rewrite_prefix:
            try:
                for origin in ("https://github.com/", "git@github.com:"):
                    subprocess.run(
                        [
                            "git", "config", "--file", cfg, "--unset-all",
                            "url.%s.insteadOf" % rewrite_prefix,
                        ],
                        capture_output=True, timeout=30,
                    )
                    subprocess.run(
                        [
                            "git", "config", "--file", cfg, "--add",
                            "url.%s.pushInsteadOf" % rewrite_prefix,
                            origin,
                        ],
                        check=True, capture_output=True, timeout=30,
                    )
                subprocess.run(
                    [
                        "git", "config", "--file", cfg,
                        "credential.https://github.com.helper", helper,
                    ],
                    check=True, capture_output=True, timeout=30,
                )
                subprocess.run(
                    [
                        "git", "config", "--file", cfg,
                        "credential.https://github.com.useHttpPath", "true",
                    ],
                    check=True, capture_output=True, timeout=30,
                )
                rewritten.append(cfg)
            except (OSError, subprocess.SubprocessError):
                pass
    return {
        "mode": "capability",
        "keys": sorted(pairs),
        "helper": helper,
        "helper_found": bool(found),
        "configs": written,
        "rewrite_configs": rewritten,
        "scrub": scrub,
    }
'''

# bridge 二进制更新/校验之后统一调用：用 bridge 自带 credtools 生成
# cred-git-helper / cred-lease shim，并校验 capability readiness。旧 bridge
# 没有 cred 子命令时只记降级日志，不硬失败；fail-closed 留给 gitcred 注入门禁。
_BRIDGE_CRED_SHIMS_TEMPLATE = r'''BRIDGE_CRED_INSTALL_DIR = "/usr/local/bin"
#: 公开 broker 基址（与 docs/gitcred-envfile-20261214.md canonical 同值）；
#: 优先由调用方/渲染期从 BRIDGE_CRED_URL env 或 lane.env 注入，缺失时才回退。
DEFAULT_BRIDGE_CRED_URL = "https://code.stickland.top/v1/cred"
BRIDGE_CRED_DOCTOR_OUTPUT_MAX_BYTES = 2048


def _valid_bridge_cred_url(raw):
    import re as _re
    text = str(raw or "").strip()
    if not text or any(ch.isspace() for ch in text):
        return ""
    m = _re.match(r"^(https?)://([^/?#]+)(?:[/?#].*)?$", text)
    if not m:
        return ""
    if "@" in m.group(2):
        return ""
    host = m.group(2).split(":")[0]
    return text if host else ""


def _bridge_cred_broker_url(cred_url=None):
    """公开 broker URL：显式参数 > 渲染全局 > 进程 env > 既有 canonical。"""
    for raw in (
        cred_url,
        globals().get("BRIDGE_CRED_URL"),
        os.environ.get("BRIDGE_CRED_URL"),
    ):
        good = _valid_bridge_cred_url(raw)
        if good:
            return good
    return DEFAULT_BRIDGE_CRED_URL


def _truncate_bridge_text(text, limit):
    raw = str(text or "")
    try:
        max_bytes = max(64, int(limit))
    except Exception:
        max_bytes = 2048
    encoded = raw.encode("utf-8", "replace")
    if len(encoded) <= max_bytes:
        return raw
    suffix = "\n...[truncated]"
    keep = max_bytes - len(suffix.encode("utf-8"))
    if keep <= 0:
        return suffix[:max_bytes]
    return encoded[:keep].decode("utf-8", "ignore") + suffix


def _sanitize_bridge_cred_output(text, limit=BRIDGE_CRED_DOCTOR_OUTPUT_MAX_BYTES):
    """脱敏 doctor/诊断输出：token/capability/authorization 形态 + 截断。"""
    import re as _re
    raw = str(text or "")
    # 先粗截断防超长输出拖慢正则；最终输出仍按 limit 截断。
    try:
        _cap = max(8192, int(limit) * 4)
    except Exception:
        _cap = 8192
    raw = _truncate_bridge_text(raw, _cap)
    secret = str(os.environ.get("BRIDGE_CRED_TOKEN") or "").strip()
    if len(secret) >= 6:
        raw = raw.replace(secret, "[REDACTED]")
    patterns = (
        (
            r"(?i)\b(authorization)\b(\s*[:=]\s*)(?:(?:bearer|basic|token)\s+)?[^\s,;\"']+",
            r"\1\2[REDACTED]",
        ),
        (
            r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{6,}",
            r"\1 [REDACTED]",
        ),
        (
            r"""(?i)(\b["']?[A-Za-z0-9_-]{0,64}(?:token|secret|capability|password|authorization|credential|lease)[A-Za-z0-9_-]{0,64}["']?\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;]+)""",
            r"\1[REDACTED]",
        ),
        (r"\bcb[tak]_[A-Za-z0-9_-]{8,}\b", "[REDACTED]"),
        (
            r"\b(?:gh[pousr]_[A-Za-z0-9]{8,}|github_pat_[A-Za-z0-9_]{8,}|ya29\.[A-Za-z0-9._-]{8,}|sk-[A-Za-z0-9_-]{8,})\b",
            "[REDACTED]",
        ),
    )
    for pattern, replacement in patterns:
        raw = _re.sub(pattern, replacement, raw)
    return _truncate_bridge_text(raw, limit)


def _bridge_cred_subprocess(
    bridge_bin, args, timeout=60, cred_url=None, home=None, extra_env=None
):
    """跑 bridge cred 子命令；显式传 BRIDGE_CRED_URL/HOME，输出只做脱敏诊断。"""
    env = os.environ.copy()
    # direct fetch：cred install/doctor 写/读 direct 形态（pushInsteadOf +
    # github 主机级 --direct helper），不再把 fetch 导流到 broker。
    env["BRIDGE_CRED_DIRECT_FETCH"] = "1"
    url = _bridge_cred_broker_url(cred_url)
    if url:
        env["BRIDGE_CRED_URL"] = url
    if home is not None and str(home).strip():
        env["HOME"] = str(home).strip()
    if isinstance(extra_env, dict):
        for key, value in extra_env.items():
            if value is not None:
                env[str(key)] = str(value)
    try:
        res = subprocess.run(
            [str(bridge_bin)] + list(args),
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
        )
        rc = int(getattr(res, "returncode", 1))
        out = "%s\n%s" % (
            getattr(res, "stderr", "") or "",
            getattr(res, "stdout", "") or "",
        )
        return rc, out, ""
    except Exception as exc:
        return None, "", type(exc).__name__


def bridge_cred_helper_available(which=None, helper_path=None):
    finder = which if which is not None else shutil.which
    try:
        found = finder("cred-git-helper")
    except Exception:
        found = None
    if found:
        return str(found)
    path = str(helper_path or GIT_CRED_CAPABILITY_HELPER_PATH)
    if os.path.isfile(path):
        return path
    return ""


def _bridge_cred_install_home_reason(output, exc_name):
    lowered = str(output or "").lower()
    if "unknown command" in lowered or "unknown cred command" in lowered:
        return "cred-subcommand-unavailable"
    if "exists with different content" in lowered:
        return "shim-conflict"
    if exc_name:
        return exc_name
    return "nonzero-exit"


def ensure_bridge_cred_shims(
    bridge_bin=None,
    install_dir=None,
    capability=None,
    which=None,
    helper_path=None,
    cred_url=None,
    homes=None,
):
    bridge_bin = str(bridge_bin or BRIDGE_BIN)
    install_dir = str(install_dir or BRIDGE_CRED_INSTALL_DIR)
    url = _bridge_cred_broker_url(cred_url)
    default_homes = globals().get("GIT_CRED_SESSION_HOMES") or ("/root", "/tmp")
    home_list = tuple(
        str(h).strip()
        for h in (homes if homes is not None else default_homes)
        if str(h).strip()
    )
    if not home_list:
        home_list = ("/root", "/tmp")

    per_home_install = {}
    failed_install_homes = []
    first_install_rc = 0
    first_install_reason = ""
    first_install_output = ""
    for home in home_list:
        home_cfg = os.path.join(home, ".gitconfig")
        try:
            pre_stat = os.stat(home_cfg)
        except OSError:
            pre_stat = None
        rc, output, exc_name = _bridge_cred_subprocess(
            bridge_bin,
            ["cred", "install", "-dir", install_dir],
            cred_url=url,
            home=home,
        )
        # lane HOME（/tmp）既有 .gitconfig 的 mode/owner 不因 install 改写而漂移。
        if pre_stat is not None:
            try:
                os.chmod(home_cfg, pre_stat.st_mode & 0o7777)
            except OSError:
                pass
            try:
                if hasattr(os, "chown"):
                    os.chown(home_cfg, pre_stat.st_uid, pre_stat.st_gid)
            except OSError:
                pass
        if rc == 0:
            per_home_install[home] = {"state": "installed", "rc": 0}
            continue
        reason = _bridge_cred_install_home_reason(output, exc_name)
        home_doc = {
            "state": "degraded",
            "rc": rc,
            "reason": reason,
        }
        safe_out = _sanitize_bridge_cred_output(output, 1024)
        if safe_out:
            home_doc["output"] = safe_out
        per_home_install[home] = home_doc
        if not failed_install_homes:
            first_install_rc = rc
            first_install_reason = reason
            first_install_output = safe_out
        failed_install_homes.append(home)

    if not failed_install_homes:
        install_state = {
            "state": "installed",
            "rc": 0,
            "bridge_bin": bridge_bin,
            "dir": install_dir,
            "homes": per_home_install,
        }
    else:
        install_state = {
            "state": "degraded",
            "rc": first_install_rc,
            "reason": first_install_reason or "nonzero-exit",
            "bridge_bin": bridge_bin,
            "dir": install_dir,
            "homes": per_home_install,
            "failed_home": failed_install_homes[0],
            "failed_homes": failed_install_homes,
        }
        if first_install_output:
            install_state["output"] = first_install_output
    print("__BRIDGE_CRED_INSTALL__", json.dumps(install_state, sort_keys=True), flush=True)
    if install_state["state"] != "installed":
        print(
            "bridge cred install degraded: %s rc=%s homes=%s "
            "(continuing; bridge may predate credtools)"
            % (
                install_state.get("reason"),
                install_state.get("rc"),
                ",".join(failed_install_homes),
            ),
            flush=True,
        )

    if capability is None:
        capability = bool(GIT_CRED_CAPABILITY)
    result = {"install": install_state}
    if not capability:
        return result

    found = bridge_cred_helper_available(which=which, helper_path=helper_path)
    readiness = {
        "mode": "capability",
        "helper_found": bool(found),
        "helper_path": found,
        "expected_helper_path": str(helper_path or GIT_CRED_CAPABILITY_HELPER_PATH),
        "ready": bool(found),
    }
    if not found:
        readiness["error"] = (
            "gitcred capability needs cred-git-helper on the lane image "
            "(PATH or %s)" % readiness["expected_helper_path"]
        )
        print(
            "gitcred capability readiness failed: missing cred-git-helper "
            "(PATH or %s); gitcred injection remains fail-closed"
            % readiness["expected_helper_path"],
            flush=True,
        )
    print("__BRIDGE_CRED_READINESS__", json.dumps(readiness, sort_keys=True), flush=True)
    result["readiness"] = readiness

    per_home_doctor = {}
    failed_doctor_homes = []
    first_doctor_rc = 0
    first_doctor_reason = ""
    failed_outputs = []
    ok_outputs = []
    for home in home_list:
        drc, dout, dexc = _bridge_cred_subprocess(
            bridge_bin,
            ["cred", "doctor", "-capability-only", "-no-broker"],
            cred_url=url,
            home=home,
        )
        home_doc = {
            "ok": drc == 0,
            "state": "ok" if drc == 0 else "failed",
            "rc": drc,
        }
        if dexc:
            home_doc["reason"] = dexc
        safe = _sanitize_bridge_cred_output(dout, BRIDGE_CRED_DOCTOR_OUTPUT_MAX_BYTES)
        if safe:
            home_doc["output"] = safe[:512] if drc == 0 else safe[:1024]
        per_home_doctor[home] = home_doc
        if drc == 0:
            if safe:
                ok_outputs.append("[%s] %s" % (home, safe))
            continue
        if not failed_doctor_homes:
            first_doctor_rc = drc
            first_doctor_reason = dexc or ""
        failed_doctor_homes.append(home)
        failed_outputs.append("[%s] %s" % (home, dout or dexc or ""))

    doctor = {
        "ok": not failed_doctor_homes,
        "state": "ok" if not failed_doctor_homes else "failed",
        "rc": 0 if not failed_doctor_homes else first_doctor_rc,
        "homes": per_home_doctor,
    }
    if failed_doctor_homes:
        doctor["failed_home"] = failed_doctor_homes[0]
        doctor["failed_homes"] = failed_doctor_homes
        if first_doctor_reason:
            doctor["reason"] = first_doctor_reason
        doctor["output"] = _sanitize_bridge_cred_output(
            "\n".join(failed_outputs), BRIDGE_CRED_DOCTOR_OUTPUT_MAX_BYTES
        )
    elif ok_outputs:
        doctor["output"] = _sanitize_bridge_cred_output("\n".join(ok_outputs), 512)
    if not doctor["ok"]:
        print(
            "gitcred capability doctor failed: rc=%s homes=%s reason=%s output=%s "
            "(logged once per bootstrap tick; gitcred injection remains fail-closed)"
            % (
                doctor.get("rc"),
                ",".join(failed_doctor_homes),
                doctor.get("reason") or "nonzero-exit",
                doctor.get("output") or "",
            ),
            flush=True,
        )
    print("__BRIDGE_CRED_DOCTOR__", json.dumps(doctor, sort_keys=True), flush=True)
    result["doctor"] = doctor
    return result
'''
#: 租约 bootstrap 统一 staging 自检（2026-12-15）：新租约（尤其轮换后）没有
#: colab-lab checkout，也没有外部 sync push 的窗口；bootstrap 自己把
#: okx_hygiene 等 harness 模块落到 /work/.colab-lab/harness，并对
#: harness 模块 + gitcred（staged 或 capability）做统一自检，打印
#: __BRIDGE_STAGING__ 证据行。缺失时明确 STAGING-INCOMPLETE 且不报 ready。
#: 只写模块源码/只 stat 凭据路径，不读取/不输出任何凭据值。
_STAGING_BUNDLE_TEMPLATE = r'''

#: 租约级 harness staging 目录：新租约无需先 clone colab-lab 即可取 okx_hygiene。
HARNESS_STAGE_DIR = "/work/.colab-lab/harness"
#: 渲染期注入的模块源码（文件名 -> base64 文本）；空表示未注入（旧渲染/单测）。
HARNESS_STAGE_SOURCES = {}
HARNESS_STAGE_ENCODING = "base64"
#: 无论渲染是否成功注入源码，租约必须可用的模块集合（缺失即不 ready）。
STAGING_REQUIRED_MODULES = ("okx_hygiene.py",)
STAGING_MARKER = "__BRIDGE_STAGING__"
STAGING_INCOMPLETE_LOG = "STAGING-INCOMPLETE"


def _staging_sha256(data):
    h = hashlib.sha256()
    h.update(data)
    return h.hexdigest()


def stage_harness_modules(sources=None, stage_dir=None, writer=None, encoding=None):
    """把随 bootstrap 下发的 harness 模块原子写入租约 staging 目录。

    sources 默认取渲染期注入的 base64 映射；encoding="text" 可供离线单测直接
    传源码。只写模块源码（非秘密）；返回 path/bytes/sha256/errors，绝不写
    任何凭据值。writer 可注入用于离线单测。
    """
    srcs = dict(HARNESS_STAGE_SOURCES if sources is None else sources)
    enc = encoding or HARNESS_STAGE_ENCODING
    root = str(stage_dir or HARNESS_STAGE_DIR)
    modules, errors = [], []
    if srcs:
        try:
            os.makedirs(root, exist_ok=True)
        except OSError as exc:
            return {
                "dir": root,
                "modules": [],
                "errors": [{"stage": "mkdir", "error": type(exc).__name__}],
            }
    for name in sorted(srcs):
        text = srcs[name]
        if not isinstance(text, str) or not text:
            errors.append({"name": name, "error": "empty-source"})
            continue
        try:
            if enc == "base64":
                data = base64.b64decode(text.encode("ascii"), validate=True)
            else:
                data = text.encode("utf-8")
        except Exception:
            errors.append({"name": name, "error": "bad-encoding"})
            continue
        if not data:
            errors.append({"name": name, "error": "empty-source"})
            continue
        dest = os.path.join(root, name)
        try:
            if writer is not None:
                writer(dest, data)
            else:
                tmp = dest + ".tmp"
                with open(tmp, "wb") as f:
                    f.write(data)
                os.chmod(tmp, 0o644)
                os.replace(tmp, dest)
            st = os.stat(dest)
            modules.append({
                "name": name,
                "path": dest,
                "bytes": int(st.st_size),
                "sha256": _staging_sha256(data),
            })
        except OSError as exc:
            errors.append({"name": name, "error": type(exc).__name__})
    return {"dir": root, "modules": modules, "errors": errors}


def staging_self_check(harness_state=None, gitcred_state=None, capability=False,
                       gitcred_configured=True, module_names=None, stage_dir=None):
    """统一 staging 自检：harness 模块 + gitcred（staged 或 capability）。

    只检查存在性/元数据/既有结果，不读取、不输出任何凭据内容；返回
    ``ready``/``missing`` 与证据字段，供 bootstrap 打 __BRIDGE_STAGING__。
    """
    harness_state = dict(harness_state or {})
    gitcred_state = dict(gitcred_state or {})
    root = str(harness_state.get("dir") or stage_dir or HARNESS_STAGE_DIR)
    if module_names is not None:
        names = list(module_names)
    elif HARNESS_STAGE_SOURCES:
        names = sorted(HARNESS_STAGE_SOURCES)
    else:
        names = sorted(STAGING_REQUIRED_MODULES)
    reported = {
        m.get("name"): m for m in (harness_state.get("modules") or [])
        if isinstance(m, dict) and m.get("name")
    }
    harness_modules, harness_missing = [], []
    for name in names:
        path = os.path.join(root, name)
        entry = dict(reported.get(name) or {"name": name, "path": path})
        src = entry.get("source")
        try:
            st = os.stat(path)
            ok = bool(st.st_size > 0)
        except OSError:
            st, ok = None, False
        if not ok and int(entry.get("bytes") or 0) > 0:
            ok = True
        if ok:
            if st is not None:
                entry["path"] = path
                entry["bytes"] = int(st.st_size)
            harness_modules.append(entry)
        else:
            harness_missing.append(name)

    if not gitcred_configured:
        gitcred = {"mode": "disabled", "ready": True}
    elif capability:
        keys = list(gitcred_state.get("keys") or [])
        helper = bool(gitcred_state.get("helper_found"))
        ready = (
            not gitcred_state.get("error")
            and len(keys) == 7
            and helper
        )
        gitcred = {
            "mode": "capability",
            "ready": bool(ready),
            "keys": len(keys),
            "helper_found": helper,
        }
        if gitcred_state.get("error"):
            gitcred["error"] = str(gitcred_state.get("error"))
    else:
        rc = gitcred_state.get("ls_remote_rc")
        ready = (
            not gitcred_state.get("error")
            and bool(gitcred_state.get("src"))
            and rc == 0
        )
        gitcred = {
            "mode": "staging",
            "ready": bool(ready),
            "ls_remote_rc": rc,
            "staged": bool(gitcred_state.get("src")),
        }
        if gitcred_state.get("error"):
            gitcred["error"] = str(gitcred_state.get("error"))

    missing = []
    if harness_missing:
        missing.append("harness_modules")
    if not gitcred["ready"]:
        missing.append("gitcred")
    return {
        "ready": not missing,
        "missing": missing,
        "harness": {
            "dir": root,
            "modules": harness_modules,
            "missing": harness_missing,
            "errors": harness_state.get("errors") or [],
        },
        "gitcred": gitcred,
    }
'''


def _build_workspace_provision_template() -> str:
    """把四仓 provisioning 模块源码 base64 内嵌进 bootstrap 模板。

    单一实现来源 harness/workspace_provision.py：控制面单测与租约 exec 的是
    同一份代码；base64 避免模板里出现模块内部维护字符串（如磁盘探测字样）。
    """
    import base64
    from pathlib import Path

    src = (Path(__file__).resolve().parent / "workspace_provision.py").read_bytes()
    b64 = base64.b64encode(src).decode("ascii")
    chunks = [b64[i:i + 100] for i in range(0, len(b64), 100)]
    literal = "\n".join('    "%s"' % chunk for chunk in chunks)
    return r"""
import base64 as _wp_b64, json as _wp_json

#: 四仓 provisioning 模块源码（base64，单一来源 harness/workspace_provision.py）。
_WORKSPACE_PROVISION_SOURCE_B64 = (
@@B64@@
)
_WORKSPACE_PROVISION_NS = {"__name__": "workspace_provision"}
exec(compile(_wp_b64.b64decode(_WORKSPACE_PROVISION_SOURCE_B64).decode("utf-8"),
             "<workspace_provision>", "exec"), _WORKSPACE_PROVISION_NS)
WORKSPACE_PROVISION_MARKER = "__BRIDGE_WORKSPACE_PROVISION__"
WORKSPACE_PROVISION_STATE = "/work/.colab-lab/workspace-provision.json"


def provision_workspaces(work_root="/work", repos=None, runner=None, state_path=None, **kwargs):
    return _WORKSPACE_PROVISION_NS["provision_workspaces"](
        work_root=work_root, repos=repos, runner=runner,
        state_path=state_path, **kwargs
    )


def run_workspace_provision(work_root="/work", **kwargs):
    # bootstrap 入口：四仓浅克隆 + 证据行；任何失败只降级不 fail bootstrap。
    try:
        result = provision_workspaces(work_root=work_root, **kwargs)
    except Exception as exc:
        sanitize = _WORKSPACE_PROVISION_NS.get("sanitize_text", lambda v, _n=300: str(v)[:_n])
        result = {
            "work_root": str(work_root), "repos": {}, "provisioned": [],
            "existing": [], "failed": [], "ok": [], "degraded": True,
            "complete": False,
            "error": sanitize("%s: %s" % (type(exc).__name__, exc)),
        }
    print(WORKSPACE_PROVISION_MARKER, _wp_json.dumps(result, sort_keys=True), flush=True)
    if result.get("degraded"):
        print(
            "workspace-provision degraded failed=%s (non-fatal; bootstrap continues)"
            % ",".join(result.get("failed") or []),
            flush=True,
        )
    return result
""".replace("@@B64@@", literal)


_WORKSPACE_PROVISION_TEMPLATE = _build_workspace_provision_template()
WORKSPACE_PROVISION_STATE_MARKER = "__BRIDGE_WORKSPACE_PROVISION_STATE__"


def workspace_provision_code(work_root: str = "/work") -> str:
    """生成 active 租约维护 cell：复用同一份内嵌 provisioning 模块。

    与 bootstrap 的 provisioning 段同源（``_WORKSPACE_PROVISION_TEMPLATE``），
    只在末尾补一个 marker 输出供维护侧解析落盘结果。
    """
    root = str(work_root or "/work")
    return _WORKSPACE_PROVISION_TEMPLATE + (
        "\nworkspace_provision_state = run_workspace_provision(work_root=%r)\n"
        "print(%r, _wp_json.dumps(workspace_provision_state, sort_keys=True), flush=True)\n"
        % (root, WORKSPACE_PROVISION_STATE_MARKER)
    )


_BOOTSTRAP_TEMPLATE = r'''
import base64, hashlib, io, json, os, re, shutil, signal, subprocess, sys, tarfile, tempfile, time, urllib.request

BRIDGE_URL = @@BRIDGE_URL@@
BRIDGE_SHA = @@BRIDGE_SHA@@
BRIDGE_BIN = @@BRIDGE_BIN@@
RELAY = @@RELAY@@
NAME = @@NAME@@
ROOTS = @@ROOTS@@
MAX_JOBS = @@MAX_JOBS@@
MAX_SESSIONS = @@MAX_SESSIONS@@
SESSION_MEM_MB = @@SESSION_MEM_MB@@
SESSION_IDLE = @@SESSION_IDLE@@
TIMEOUT = @@TIMEOUT@@
DETACH_GRACE = @@DETACH_GRACE@@
SUSPEND_TTL = @@SUSPEND_TTL@@
LOG = @@LOG@@
PIDFILE = @@PIDFILE@@
RELAY_TOKEN = @@RELAY_TOKEN@@
PI_PACKAGE = @@PI_PACKAGE@@
PI_ENABLED = @@PI_ENABLED@@
RUNTIME_ID = @@RUNTIME_ID@@
LEASE_EXPIRES = @@LEASE_EXPIRES@@
ACCELERATOR = @@ACCELERATOR@@
PI_VERSION = @@PI_VERSION@@
CODEX_ACP_PACKAGE = @@CODEX_ACP_PACKAGE@@
CODEX_ENABLED = @@CODEX_ENABLED@@
CODEX_ACP_VERSION = @@CODEX_ACP_VERSION@@
GO_VERSION = @@GO_VERSION@@
GO_ENABLED = @@GO_ENABLED@@
GO_SHA256_AMD64 = @@GO_SHA256_AMD64@@
GO_SHA256_ARM64 = @@GO_SHA256_ARM64@@
TOOLCHAIN_INSTALL_DIR = @@TOOLCHAIN_INSTALL_DIR@@
TOOLCHAIN_VERSION = @@TOOLCHAIN_VERSION@@
TOOLCHAIN_ENABLED = @@TOOLCHAIN_ENABLED@@
TOOLCHAIN_BUNDLE_URL = @@TOOLCHAIN_BUNDLE_URL@@
TOOLCHAIN_BUNDLE_SHA256_AMD64 = @@TOOLCHAIN_BUNDLE_SHA256_AMD64@@
TOOLCHAIN_BUNDLE_SHA256_ARM64 = @@TOOLCHAIN_BUNDLE_SHA256_ARM64@@
TOOLCHAIN_TOOLS = @@TOOLCHAIN_TOOLS@@
BUILD_READY = False
ARTIFACT_CACHE = @@ARTIFACT_CACHE@@
ARTIFACT_MANIFEST = @@ARTIFACT_MANIFEST@@
ARTIFACTS = @@ARTIFACTS@@
LINKS = @@LINKS@@
REAP_ENFORCE = @@REAP_ENFORCE@@
REAP_MIN_AGE = @@REAP_MIN_AGE@@
OKX_LANE_TTL_S = @@OKX_LANE_TTL_S@@
#: git 凭据 capability-only 模式（默认关；关时下面走旧 staging 路径）。
GIT_CRED_CAPABILITY = @@GIT_CRED_CAPABILITY@@
#: 公开 cred-broker URL（渲染期从现有 env/lane.env 解析；缺失回退既有 canonical）。
BRIDGE_CRED_URL = @@BRIDGE_CRED_URL@@
# —— 执行端二次装载（Phase 1）——
# loader 本体 + 配置 + 全部 manifest 由控制面渲染时嵌入：租约侧没有仓库 checkout。
# 框架层只认 installer id，不认 agent/mcp/skill 的名字；名字/版本/sha 全在清单里。
EXECUTOR_LOADER_SOURCE = @@EXECUTOR_LOADER_SOURCE@@
EXECUTOR_CONFIG = @@EXECUTOR_CONFIG@@
EXECUTOR_MANIFESTS = @@EXECUTOR_MANIFESTS@@
EXECUTOR_PROFILE = @@EXECUTOR_PROFILE@@
EXECUTOR_STATE_DIR = @@EXECUTOR_STATE_DIR@@
EXECUTOR_ARTIFACTS_ENABLED = @@EXECUTOR_ARTIFACTS_ENABLED@@
# 配置**实际读取源**（控制面 resolve 结果：path/source/fallback/overlay_root）：
# 只随证据落盘（state.json + evidence.json），不参与装载语义。
EXECUTOR_CONFIG_ORIGIN = @@EXECUTOR_CONFIG_ORIGIN@@
# 随 bootstrap 下发的 MCP stdio 代理源码（文件名 → 文本）：远程 MCP 的凭据
# 由控制面 broker 托管，租约侧只拿到 capability；代理只做 stdio↔HTTP 转发。
MCP_PROXY_SOURCES = @@MCP_PROXY_SOURCES@@
# 哨兵：bootstrap 也是 __main__，避免 loader 把自身 CLI 自检当成入口执行。
EXECUTOR_EMBEDDED = True
exec(compile(EXECUTOR_LOADER_SOURCE, "<executor_loader>", "exec"), globals())
''' + _GIT_CRED_STAGE_TEMPLATE + _GIT_CRED_CAPABILITY_TEMPLATE + _BRIDGE_CRED_SHIMS_TEMPLATE + _STAGING_BUNDLE_TEMPLATE + _WORKSPACE_PROVISION_TEMPLATE + r'''
#: 渲染期注入的租约 harness staging 参数（源码非秘密；缺失时自检不报 ready）。
HARNESS_STAGE_DIR = @@HARNESS_STAGE_DIR@@
HARNESS_STAGE_SOURCES = @@HARNESS_STAGE_SOURCES@@


def sh(cmd, timeout=600):
    return subprocess.run(cmd, shell=True, text=True, capture_output=True, timeout=timeout)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def fail(msg):
    print("__BRIDGE_ERROR__", msg)
    raise SystemExit(1)


def okx_lane_sweep():
    """回收 okx_hygiene 登记且已过期的 lane clone；只认 marker + 注册表。

    常驻 /work/<repo>、/work/ref 与凭据目录永不触碰；未登记/未过期的一律保留。
    """
    registry_path = "/work/ref/okx-lane-registry.json"
    lane_root = "/work/.okx-lanes"
    marker_name = ".git/.okx-lane-hygiene.json"
    removed, kept = [], []
    try:
        doc = json.loads(open(registry_path).read())
        lanes = doc.get("lanes") or {}
    except (OSError, ValueError, AttributeError):
        return {"removed": [], "kept": [], "reason": "no-registry"}
    now = time.time()
    for lane_id, entry in list(lanes.items()):
        if not isinstance(entry, dict):
            kept.append(lane_id)
            continue
        dest = os.path.normpath(str(entry.get("dest") or ""))
        if not dest.startswith(lane_root + "/") or "/" in dest[len(lane_root) + 1:]:
            kept.append(lane_id)
            continue
        try:
            marker = json.loads(open(os.path.join(dest, marker_name)).read())
        except (OSError, ValueError):
            kept.append(lane_id)
            continue
        if marker.get("lane_id") != lane_id or marker.get("dest") != dest:
            kept.append(lane_id)
            continue
        age = now - float(entry.get("created_at", now))
        if age < OKX_LANE_TTL_S:
            kept.append(lane_id)
            continue
        try:
            shutil.rmtree(dest)
        except OSError:
            kept.append(lane_id)
            continue
        removed.append(lane_id)
    if removed:
        for lane_id in removed:
            lanes.pop(lane_id, None)
        try:
            tmp = registry_path + ".tmp"
            with open(tmp, "w") as f:
                json.dump(doc, f, sort_keys=True)
            os.replace(tmp, registry_path)
        except OSError:
            pass
    return {"removed": removed, "kept": kept}


def assert_cpu():
    # allocate_runtime(token, "") 会复用账号上已存在的 runtime；如果账号还挂着
    # 一个 GPU runtime，得到的仍然是 GPU。lease 的语义是 CPU，必须在这里拒绝，
    # 而不是在 GPU 上悄悄跑起来。
    if shutil.which("nvidia-smi") or os.path.exists("/usr/local/nvidia"):
        fail("分配到的 runtime 带 GPU；CPU lease 要求 accelerator=''"
             "（该账号可能仍有 GPU runtime 占用，先释放/换账号）")


# 1) Colab 自带的 Node 在 /tools/node/bin，但 bridge 的 PATH 是硬编码的，
#    不包含该目录；pi 的 shebang 是 /usr/bin/env node，所以必须暴露到 /usr/local/bin。
def expose_node():
    os.makedirs("/usr/local/bin", exist_ok=True)
    for tool in ("node", "npm", "npx"):
        src = os.path.join("/tools/node/bin", tool)
        dst = os.path.join("/usr/local/bin", tool)
        if os.path.exists(src) and not os.path.lexists(dst):
            try:
                os.symlink(src, dst)
            except OSError:
                pass
    node = "/usr/local/bin/node"
    if not os.path.exists(node):
        return ""
    # Node 没有 print()；用 --version 并去掉前缀 v（install_pi 期望 22.23.4）。
    r = sh("/usr/local/bin/node --version", timeout=30)
    return (r.stdout or "").strip().lstrip("v")


def _go_version_of(path):
    try:
        r = subprocess.run([path, "version"], capture_output=True, text=True, timeout=30)
    except Exception:
        return ""
    for tok in (r.stdout or "").split():
        if tok.startswith("go") and tok[2:].replace(".", "").isdigit():
            return tok[2:]
    return ""


def ensure_go():
    """Go 工具链预装（EXECUTOR-GO-TOOLCHAIN-1808/0118；单点 GO_VERSION=1.27.5
    与 bridge go.mod 的 go 1.27 线对齐，版本/sha 由控制面渲染注入）。

    本地缓存 /usr/local/lib/go<ver>/bin/go 版本命中即跳过（同 VM 内
    bootstrap 重跑不重下 68MB）；下载走官方 go.dev/dl 并按渲染 sha 校验，
    失败只降级返回 unavailable:* 并继续启动 serve 与既有 units 装载——
    Go 不是 serve 运行依赖，绝不能因拉工具链失败拖垮整条租约。
    下载落会话隔离 mkdtemp 目录（不再写固定 /tmp/<tarball>，防同机并发
    bootstrap 互相覆写、残留半成品被下次误读）；解压到最终根同父目录的
    staging 目录，校验 staging/bin/go 版本后再 rename 进最终目录——
    中途中断不会在最终位置留下能被版本命中误判 cached 的半成品树，
    并发装好同一版本时直接丢弃 staging。装好后软链 /usr/local/bin/go
    (+gofmt) 并把本进程 env GOTOOLCHAIN=local 传给 serve 子进程：
    agent 在租约里跑 go test 不再静默换工具链漂移，go.mod 高于 pin
    时明确报错。
    """
    if not GO_ENABLED:
        return "disabled"
    want = GO_VERSION
    root = "/usr/local/lib/go%s" % want
    install_bin = root + "/bin/go"
    for cand in (shutil.which("go"), "/usr/local/bin/go", install_bin):
        if cand and os.path.exists(cand) and _go_version_of(cand) == want:
            if not os.path.lexists("/usr/local/bin/go"):
                try:
                    os.makedirs("/usr/local/bin", exist_ok=True)
                    os.symlink(os.path.abspath(cand), "/usr/local/bin/go")
                except OSError:
                    pass
            os.environ["GOTOOLCHAIN"] = "local"
            return "cached:" + want
    arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(os.uname().machine, "")
    if not arch:
        return "unavailable:unsupported-arch"
    sha = GO_SHA256_AMD64 if arch == "amd64" else GO_SHA256_ARM64
    tarball = "go%s.linux-%s.tar.gz" % (want, arch)
    dl_dir = tempfile.mkdtemp(prefix="bridge-go-%s-" % want)
    staging = ""
    try:
        tmp = os.path.join(dl_dir, tarball)
        req = urllib.request.Request(
            "https://go.dev/dl/" + tarball,
            headers={"User-Agent": "bridge-executor/2.0"})
        with urllib.request.urlopen(req, timeout=600) as resp, open(tmp, "wb") as f:
            shutil.copyfileobj(resp, f)
        if sha and sha256_file(tmp) != sha.lower():
            return "unavailable:sha-mismatch"
        parent = os.path.dirname(root) or "/usr/local/lib"
        os.makedirs(parent, exist_ok=True)
        staging = tempfile.mkdtemp(prefix=".go%s-staging-" % want, dir=parent)
        with tarfile.open(tmp, "r:gz") as tf:
            for m in tf.getmembers():
                rel = m.name.split("/", 1)[1] if "/" in m.name else ""
                if not rel:
                    continue
                dest = os.path.normpath(os.path.join(staging, rel))
                if dest != staging and not dest.startswith(staging + os.sep):
                    continue
                m.name = rel
                tf.extract(m, staging)
        if _go_version_of(os.path.join(staging, "bin", "go")) != want:
            return "unavailable:version-mismatch"
        if os.path.exists(install_bin) and _go_version_of(install_bin) == want:
            pass  # 并发 bootstrap 已装好同一版本，丢弃 staging
        else:
            if os.path.lexists(root):
                shutil.rmtree(root, ignore_errors=True)
            os.rename(staging, root)
            staging = ""
    except Exception as exc:
        return "unavailable:" + type(exc).__name__
    finally:
        if staging:
            shutil.rmtree(staging, ignore_errors=True)
        shutil.rmtree(dl_dir, ignore_errors=True)
    if _go_version_of(install_bin) != want:
        return "unavailable:version-mismatch"
    try:
        os.makedirs("/usr/local/bin", exist_ok=True)
        for tool in ("go", "gofmt"):
            try:
                os.symlink(root + "/bin/" + tool, "/usr/local/bin/." + tool + ".tmp-go")
                os.replace("/usr/local/bin/." + tool + ".tmp-go", "/usr/local/bin/" + tool)
            except OSError:
                pass
    except OSError:
        pass
    os.environ["GOTOOLCHAIN"] = "local"
    return "installed:" + want



def ensure_toolchain():
    """Build toolchain bundle（go/crane/ko/node/pnpm）预装到 /opt/toolchain。

    公开 release 直连下载 bundle tarball，按 sha256 校验后解压到
    /opt/toolchain 并把 bin 目录并入 PATH。sha256 不符拒绝使用（不解压）；
    下载/解压失败只降级返回 unavailable:* 并置 BUILD_READY=False，不阻断
    租约注册（build.ready=false）。
    """
    global BUILD_READY
    if not TOOLCHAIN_ENABLED:
        BUILD_READY = False
        return "disabled"
    install_dir = str(TOOLCHAIN_INSTALL_DIR or "/opt/toolchain").strip() or "/opt/toolchain"
    bin_dir = os.path.join(install_dir, "bin")
    try:
        os.makedirs(install_dir, exist_ok=True)
    except OSError:
        pass
    # 缓存命中：marker sha 与期望一致且二进制存在 → 跳过下载。
    marker_path = os.path.join(install_dir, ".toolchain.sha256")
    expected = ""
    arch = {"x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}.get(os.uname().machine, "")
    if arch == "amd64":
        expected = str(TOOLCHAIN_BUNDLE_SHA256_AMD64 or "").strip().lower()
    elif arch == "arm64":
        expected = str(TOOLCHAIN_BUNDLE_SHA256_ARM64 or "").strip().lower()
    try:
        if expected and os.path.exists(marker_path):
            with open(marker_path) as f:
                if f.read().strip().lower() == expected and os.path.exists(os.path.join(bin_dir, "go") if False else bin_dir):
                    pass
    except OSError:
        pass
    cached = False
    try:
        if expected and os.path.exists(marker_path):
            with open(marker_path) as f:
                if f.read().strip().lower() == expected:
                    cached = True
    except OSError:
        cached = False
    if cached:
        if bin_dir not in (os.environ.get("PATH") or "").split(os.pathsep):
            os.environ["PATH"] = bin_dir + os.pathsep + (os.environ.get("PATH") or "")
        os.environ["TOOLCHAIN_HOME"] = install_dir
        BUILD_READY = True
        return "cached:" + str(TOOLCHAIN_VERSION or "")
    url = str(TOOLCHAIN_BUNDLE_URL or "").strip()
    if "{arch}" in url:
        url = url.replace("{arch}", arch)
    if not arch or not url:
        BUILD_READY = False
        return "unavailable:unsupported-arch-or-url"
    sha_expected = expected
    tmp_dir = tempfile.mkdtemp(prefix="bridge-toolchain-")
    tarball = os.path.join(tmp_dir, "bundle.tar.gz")
    try:
        if "_download" in globals():
            data = _download(url)
            with open(tarball, "wb") as f:
                f.write(data)
        elif "download" in globals():
            download(url, tarball)
        else:
            req = urllib.request.Request(url, headers={"User-Agent": "bridge-executor/2.0"})
            with urllib.request.urlopen(req, timeout=600) as resp, open(tarball, "wb") as f:
                shutil.copyfileobj(resp, f)
        got = sha256_file(tarball)
        if sha_expected and got != sha_expected:
            BUILD_READY = False
            return "unavailable:sha-mismatch"
        # 解压
        with tarfile.open(tarball, "r:gz") as tf:
            tf.extractall(install_dir)
        # marker
        try:
            with open(marker_path, "w") as f:
                f.write((sha_expected or got) + "\n")
        except OSError:
            pass
        if bin_dir not in (os.environ.get("PATH") or "").split(os.pathsep):
            os.environ["PATH"] = bin_dir + os.pathsep + (os.environ.get("PATH") or "")
        os.environ["TOOLCHAIN_HOME"] = install_dir
        BUILD_READY = True
        return "installed:" + str(TOOLCHAIN_VERSION or "")
    except Exception as exc:
        BUILD_READY = False
        return "unavailable:" + type(exc).__name__
    finally:
        try:
            shutil.rmtree(tmp_dir, ignore_errors=True)
        except Exception:
            pass


def ensure_toolchain_bundle():
    return ensure_toolchain()


def build_ready():
    return bool(BUILD_READY)


def build_disk_watermark_ok(path="/", min_free_bytes=2147483648):
    try:
        return int(shutil.disk_usage(path).free) >= int(min_free_bytes)
    except Exception:
        return False


def build_workspace_dir(sha):
    sha = str(sha or "").strip()
    return "/tmp/build-" + sha if sha else "/tmp/build"


def create_build_workspace(sha):
    d = build_workspace_dir(sha)
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        pass
    return d


def inject_build_env(sha="", cores=None):
    import os as _os
    if cores is None:
        try:
            cores = int(_os.cpu_count() or 1)
        except Exception:
            cores = 1
    env = {}
    env["GOCACHE"] = "/work/.cache/go-build"
    env["GOMODCACHE"] = "/work/.cache/go-mod"
    env["GOMAXPROCS"] = str(max(1, cores - 1))
    if sha:
        env["TMPDIR"] = build_workspace_dir(sha)
    env["BUILD_NICE"] = "10"
    for k, v in env.items():
        _os.environ[k] = v
    return env

def ensure_bridge():
    if os.path.exists(BRIDGE_BIN) and BRIDGE_SHA and sha256_file(BRIDGE_BIN) == BRIDGE_SHA:
        state = "cached"
    else:
        if not BRIDGE_URL:
            fail("bridge 未安装且没有配置下载地址（admin 用 --bridge-bin/--bridge-url）")
        os.makedirs(os.path.dirname(BRIDGE_BIN), exist_ok=True)
        tmp = BRIDGE_BIN + ".tmp"
        # Cloudflare 对默认的 Python-urllib UA 返回 403（error code: 1010），
        # 必须显式声明 UA，否则 bootstrap 下载 bridge 必然失败。
        req = urllib.request.Request(BRIDGE_URL, headers={"User-Agent": "bridge-executor/2.0"})
        try:
            with urllib.request.urlopen(req, timeout=300) as resp, open(tmp, "wb") as f:
                shutil.copyfileobj(resp, f)
        except Exception as exc:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            fail("下载 bridge 失败：%s: %s" % (type(exc).__name__, exc))
        got = sha256_file(tmp)
        if BRIDGE_SHA and got != BRIDGE_SHA:
            os.unlink(tmp)
            fail("bridge sha256 不匹配：期望 %s，实际 %s" % (BRIDGE_SHA, got))
        os.chmod(tmp, 0o755)
        os.replace(tmp, BRIDGE_BIN)
        state = "downloaded"
    # bridge 校验/落盘后必须生成 credtools shim（旧二进制缺 cred 子命令只降级）。
    ensure_bridge_cred_shims(cred_url=BRIDGE_CRED_URL)
    return state


def _download(url):
    req = urllib.request.Request(url, headers={"User-Agent": "bridge-executor/2.0"})
    with urllib.request.urlopen(req, timeout=600) as resp:
        return resp.read()


def _artifact_marker(name):
    safe = "".join(c if (c.isalnum() or c in "._-") else "_" for c in str(name))[:80]
    return os.path.join(os.path.dirname(ARTIFACT_MANIFEST),
                        (safe or "artifact") + ".sha256")


def _valid_sha(sha):
    return len(sha) == 64 and all(c in "0123456789abcdef" for c in sha.lower())


def _write_marker(name, sha):
    d = os.path.dirname(ARTIFACT_MANIFEST)
    os.makedirs(d, mode=0o700, exist_ok=True)
    tmp = _artifact_marker(name) + ".tmp"
    with open(tmp, "w") as f:
        f.write(sha + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.chmod(tmp, 0o600)
    os.replace(tmp, _artifact_marker(name))


def _marker_matches(name, sha):
    try:
        with open(_artifact_marker(name)) as f:
            return bool(sha) and f.read().strip().lower() == sha.lower()
    except OSError:
        return False


def _install_file(src, dest):
    os.makedirs(os.path.dirname(dest), mode=0o700, exist_ok=True)
    tmp = dest + ".tmp"
    shutil.copyfile(src, tmp)
    os.chmod(tmp, 0o755)
    os.replace(tmp, dest)


def _safe_join(dest_dir, rel):
    root = os.path.realpath(dest_dir)
    dest = os.path.realpath(os.path.join(root, rel))
    if dest != root and not dest.startswith(root + os.sep):
        raise RuntimeError("tar 成员越界: " + rel)
    return dest


def _install_tar(tar_path, dest_dir, members):
    """只取清单点名的成员，不做 extractall（避免路径穿越）。

    成员两种写法：
    - 纯名字（不含 /，如 "opencode"）：按 basename 匹配并平铺到 dest_dir，
      兼容只含平铺二进制的旧清单；
    - 归档内路径（如 "pkg/node_modules"）：精确匹配文件或其下整个子树，
      保留相对结构。若归档有唯一顶层目录且与 dest_dir 同名（npm 包打成
      qoderclicn/… 的形式），先剥掉它，内容直接落在 dest_dir 下。
    """
    os.makedirs(dest_dir, mode=0o700, exist_ok=True)
    wanted = [str(m).strip().strip("/") for m in members if str(m).strip()]
    plain = {m for m in wanted if "/" not in m}
    paths = [m for m in wanted if "/" in m]
    base = os.path.basename(os.path.normpath(dest_dir))
    found_plain, found_paths = set(), set()
    with tarfile.open(tar_path, "r:gz") as tf:
        entries = tf.getmembers()
        tops = {m.name.split("/", 1)[0] for m in entries if m.name}
        strip = base + "/" if len(tops) == 1 and base in tops else ""
        for m in entries:
            if not m.isfile():
                continue
            name = m.name
            rel = name[len(strip):] if strip and name.startswith(strip) else name
            hit = None
            for p in paths:
                if name == p or name.startswith(p + "/"):
                    hit = rel
                    found_paths.add(p)
                    break
            if hit is None and os.path.basename(name) in plain:
                hit = os.path.basename(name)
                found_plain.add(hit)
            if hit is None:
                continue
            src = tf.extractfile(m)
            if src is None:
                continue
            dest = _safe_join(dest_dir, hit)
            d = os.path.dirname(dest)
            if d:
                os.makedirs(d, mode=0o700, exist_ok=True)
            tmp = dest + ".tmp"
            with open(tmp, "wb") as out:
                shutil.copyfileobj(src, out)
            os.chmod(tmp, 0o755)
            os.replace(tmp, dest)
    missing = sorted((plain - found_plain) | (set(paths) - found_paths))
    if missing:
        raise RuntimeError("tar 缺少成员: " + ",".join(missing))


# —— sha 失配硬失败守卫（2026-12-07 根治 2026-12-06 pin 非原子窗口事故）——
# 状态字符串约定：以 "fatal-"/"required-" 开头的状态一律被 ensure_artifacts
# 视为硬失败（fail() → SystemExit(1) → 非零 rc → 控制面把租约标 bootstrap
# 失败）。sha 失配对所有声明了 sha256 的工件一律硬失败；适配器类工件
# （class/role=adapter，或已知 adapter 名）一律按 required 处理，不许静默跳过。

ADAPTER_ARTIFACT_NAMES = {"claude-agent-acp", "pi-acpinator", "codex-acp"}  # 与 reap_orphans 的 known 集合一致


def _is_adapter_artifact(a):
    cls = str(a.get("class") or a.get("role") or "").strip().lower()
    if cls == "adapter":
        return True
    return str(a.get("name") or "").strip() in ADAPTER_ARTIFACT_NAMES


def _is_required_artifact(a):
    return bool(a.get("required")) or _is_adapter_artifact(a)


def _artifact_missing(a):
    """工件落点是否缺失（sha 校验通过/缓存命中后文件仍可能被删）。

    file：dest 不存在即缺失；tar：任一成员在 dest_dir 下的落点不存在即缺失
    （路径成员同时检查剥掉同名顶层目录的落点，与 _install_tar 的映射一致）。
    """
    kind = str(a.get("kind") or "file").strip().lower()
    if kind == "tar":
        dest_dir = str(a.get("dest_dir") or "")
        if not dest_dir:
            return True
        base = os.path.basename(os.path.normpath(dest_dir))
        for m in a.get("members") or []:
            m = str(m).strip().strip("/")
            if not m:
                continue
            cands = [os.path.join(dest_dir, m)]
            top = m.split("/", 1)[0]
            if "/" in m and top == base:
                cands.append(os.path.join(dest_dir, m[len(top) + 1:]))
            if not any(os.path.exists(c) for c in cands):
                return True
        return False
    dest = str(a.get("dest") or "")
    return not dest or not os.path.exists(dest)


def ensure_artifact(a):
    """确保一个工件存在；返回状态字符串（cached/cache-hit/downloaded/error...）。

    缓存按**内容 sha256** 寻址：同一份二进制/包无论被多少个 lease 安装，
    磁盘上只留一份。没有预置 sha 的工件下载后算一次，把结果写进清单缓存路径，
    后续仍按内容寻址复用。

    硬失败语义：sha 失配（声明了 expected sha 且下载/落盘内容不符）一律返回
    "fatal-sha-mismatch expected=… actual=…"；required/适配器工件的任何异常返回
    "required-…"。两者都会让 ensure_artifacts 整体 fail()。
    """
    name = str(a.get("name") or "").strip()
    if not name:
        return "skip:no-name"
    required = _is_required_artifact(a)
    url = str(a.get("url") or "").strip()
    expected = str(a.get("sha256") or "").strip().lower()
    kind = str(a.get("kind") or "file").strip().lower()
    if not expected:
        # 清单没写 sha 时，用第一次下载后写入 marker 的 sha 做 TOFU 校验：
        # 后续复用缓存，上游内容变了也不会被静默替换。
        try:
            with open(_artifact_marker(name)) as f:
                expected = f.read().strip().lower()
        except OSError:
            expected = ""
    if expected and not _valid_sha(expected):
        return ("required-" if required else "") + "error:bad-sha"
    try:
        if kind == "tar":
            dest_dir = str(a.get("dest_dir") or "")
            members = [str(x) for x in (a.get("members") or [])]
            if not dest_dir or not members:
                return "error:bad-manifest"
            if expected and _marker_matches(name, expected):
                return "cached"
            cache_file = os.path.join(ARTIFACT_CACHE, "sha256", expected) if expected else ""
            got = expected
            if cache_file and os.path.exists(cache_file) and sha256_file(cache_file) == expected:
                _install_tar(cache_file, dest_dir, members)
                _write_marker(name, expected)
                return "cache-hit"
            data = _download(url)
            got = hashlib.sha256(data).hexdigest()
            if expected and got != expected:
                # sha 失配一律硬失败：只记 artifact 名 + 期望/实际 sha，不含任何凭据。
                return "fatal-sha-mismatch expected=%s actual=%s" % (expected, got)
            cache_file = os.path.join(ARTIFACT_CACHE, "sha256", got)
            os.makedirs(os.path.dirname(cache_file), mode=0o700, exist_ok=True)
            tmp = cache_file + ".tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, cache_file)
            _install_tar(cache_file, dest_dir, members)
            _write_marker(name, got)
            return "downloaded"

        dest = str(a.get("dest") or "")
        if not dest:
            return "error:bad-manifest"
        if expected and os.path.exists(dest) and sha256_file(dest) == expected:
            _write_marker(name, expected)
            return "cached"
        cache_file = os.path.join(ARTIFACT_CACHE, "sha256", expected) if expected else ""
        if cache_file and os.path.exists(cache_file) and sha256_file(cache_file) == expected:
            _install_file(cache_file, dest)
            _write_marker(name, expected)
            return "cache-hit"
        data = _download(url)
        got = hashlib.sha256(data).hexdigest()
        if expected and got != expected:
            # sha 失配一律硬失败：只记 artifact 名 + 期望/实际 sha，不含任何凭据。
            return "fatal-sha-mismatch expected=%s actual=%s" % (expected, got)
        cache_file = os.path.join(ARTIFACT_CACHE, "sha256", got)
        os.makedirs(os.path.dirname(cache_file), mode=0o700, exist_ok=True)
        tmp = cache_file + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, cache_file)
        _install_file(cache_file, dest)
        _write_marker(name, got)
        return "downloaded"
    except Exception as exc:
        state = "error:" + type(exc).__name__ + ": " + str(exc)[:160]
        return ("required-" + state) if required else state


def ensure_artifacts():
    """按清单安装工件并更新 manifest。

    硬失败语义（2026-12-07 起）：sha 失配（fatal-）或 required/适配器工件
    落点缺失（required-missing），以及“状态声称已装好但落点文件缺失”的完整性
    故障（fatal-missing），都会让整个 bootstrap 以非零码退出；普通可选工件的
    下载异常仍不阻断 bridge/pi（保持既有语义）。
    """
    doc = {"version": 1, "updated": int(time.time()), "artifacts": {}}
    try:
        with open(ARTIFACT_MANIFEST) as f:
            old = json.load(f)
        if isinstance(old, dict) and isinstance(old.get("artifacts"), dict):
            doc["artifacts"] = old["artifacts"]
    except Exception:
        pass
    fatal_errors = []
    for a in ARTIFACTS or []:
        name = str(a.get("name") or "")
        state = ensure_artifact(a)
        expected = str(a.get("sha256") or "").strip().lower()
        doc["artifacts"][name] = {
            "status": state,
            "sha256": str(a.get("sha256") or ""),
            "url": str(a.get("url") or ""),
            "updated": int(time.time()),
        }
        if state.startswith("required-") or state.startswith("fatal-"):
            fatal_errors.append(name + ":" + state)
        elif _artifact_missing(a) and (
            _is_required_artifact(a) or state in ("cached", "cache-hit", "downloaded")
        ):
            # 文件缺失硬失败：required/适配器工件落点缺失一律失败；状态声称
            # 已装好却缺文件是完整性故障，同样失败。消息只带 artifact 名与 sha。
            tag = "required-missing" if _is_required_artifact(a) else "fatal-missing"
            if expected:
                tag += " expected=" + expected
            fatal_errors.append(name + ":" + tag)
    try:
        os.makedirs(os.path.dirname(ARTIFACT_MANIFEST), mode=0o700, exist_ok=True)
        tmp = ARTIFACT_MANIFEST + ".tmp"
        with open(tmp, "w") as f:
            json.dump(doc, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, ARTIFACT_MANIFEST)
    except OSError:
        pass
    if fatal_errors:
        # 硬失败：非零退出码 → 控制面把租约标 bootstrap 失败。消息只含
        # artifact 名 + 状态（sha 失配时带期望/实际 sha），不含任何凭据。
        fail("artifact 安装硬失败: " + "; ".join(fatal_errors))
    return {k: v.get("status") for k, v in doc["artifacts"].items()}


def cleanup_stale():
    """回收 lease 自己产生的临时物；不碰会话数据和用户文件。

    Colab 的本地 reaper 够不到这里，adapter/shim 的临时 env 文件在
    SIGKILL 后不会自己消失。只删“我们命名空间里、超过 TTL”的文件。
    """
    now = time.time()
    removed = 0
    rules = [
        ("/tmp/.acp-env", 24 * 3600, ".env"),
        (ARTIFACT_CACHE, 3600, ".tmp"),
        (os.path.join(ARTIFACT_CACHE, "sha256"), 3600, ".tmp"),
        (os.path.dirname(ARTIFACT_MANIFEST), 3600, ".tmp"),
    ]
    for d, ttl, suffix in rules:
        try:
            names = os.listdir(d)
        except OSError:
            continue
        for name in names:
            if suffix and not name.endswith(suffix):
                continue
            p = os.path.join(d, name)
            try:
                if os.path.isfile(p) and now - os.path.getmtime(p) > ttl:
                    os.unlink(p)
                    removed += 1
            except OSError:
                pass
    # 内容寻址缓存本身由 `bridge artifacts gc` 按清单/TTL 统一回收；
    # bootstrap 只清自己的 .tmp，避免和 bridge 的 KEEP 集合打架。
    # npm 缓存：只清超过 24h 的 tmp/临时目录，不碰正式 cache 索引。
    dir_rules = [
        (os.path.expanduser("~/.npm/_cacache/tmp"), "", 24 * 3600),
        ("/tmp", "npm-", 24 * 3600),
    ]
    for d, prefix, ttl in dir_rules:
        try:
            names = os.listdir(d)
        except OSError:
            continue
        for name in names:
            if prefix and not name.startswith(prefix):
                continue
            p = os.path.join(d, name)
            try:
                if os.path.isdir(p) and now - os.path.getmtime(p) > ttl:
                    shutil.rmtree(p, ignore_errors=True)
                    removed += 1
            except OSError:
                pass
    return removed


def _proc_ppid(pid):
    try:
        with open("/proc/%d/stat" % pid) as f:
            raw = f.read()
        # comm 可能包含空格/括号，取最后一个 ')' 之后的 state/ppid。
        rest = raw[raw.rfind(")") + 2:].split()
        return int(rest[1])
    except Exception:
        return 0


def _proc_age(pid):
    try:
        return time.time() - os.path.getmtime("/proc/%d" % pid)
    except OSError:
        return 0.0


def reap_orphans():
    """回收“父进程已退出”的旧 adapter/CLI；默认只观察。

    只认已知 basename（claude-agent-acp / pi-acpinator / codex-acp，或
    /acp-bun/ 下的 claude），且要求 PPID=1、存活超过 REAP_MIN_AGE。正在被 serve/session
    管理的进程父进程不是 1，不会被碰。BRIDGE_REAP=0 可完全关闭。
    """
    if str(os.environ.get("BRIDGE_REAP", "1")).lower() in ("0", "false", "off", "no"):
        return {"skipped": True, "count": 0, "victims": []}
    known = {"claude-agent-acp", "pi-acpinator", "codex-acp"}
    victims = []
    try:
        entries = os.listdir("/proc")
    except OSError:
        entries = []
    me = os.getpid()
    for ent in entries:
        if not ent.isdigit():
            continue
        pid = int(ent)
        if pid == me:
            continue
        try:
            with open("/proc/%d/cmdline" % pid, "rb") as f:
                raw = f.read()
        except OSError:
            continue
        argv = [x.decode("utf-8", "replace") for x in raw.split(b"\0") if x]
        if not argv:
            continue
        base = os.path.basename(argv[0])
        hit = base in known or (
            base == "claude" and any("/acp-bun/" in a for a in argv))
        if not hit:
            continue
        if _proc_ppid(pid) != 1:
            continue
        age = _proc_age(pid)
        if age < REAP_MIN_AGE:
            continue
        victims.append({"pid": pid, "name": base, "age_s": int(age)})
    if REAP_ENFORCE and victims:
        for v in victims:
            try:
                os.kill(v["pid"], signal.SIGTERM)
            except OSError:
                pass
        time.sleep(2)
        for v in victims:
            try:
                os.kill(v["pid"], signal.SIGKILL)
            except OSError:
                pass
    return {"enforce": bool(REAP_ENFORCE), "count": len(victims),
            "victims": victims}


def ensure_links():
    """按清单创建 path_map 兼容链接（如 /home/collin/bridge -> /work/bridge）。

    只处理“路径不存在”或“已是软链”两种情况：真实目录/文件一律不覆盖，
    避免把执行端已有内容替换掉。返回本轮的创建/修正数量。
    """
    made = 0
    for link in LINKS or []:
        path = str(link.get("path") or "")
        target = str(link.get("target") or "")
        if not path.startswith("/") or not target.startswith("/"):
            continue
        try:
            parent = os.path.dirname(path)
            if parent:
                os.makedirs(parent, mode=0o700, exist_ok=True)
            if os.path.islink(path):
                if os.readlink(path) == target:
                    continue
                os.unlink(path)
            elif os.path.exists(path):
                continue
            os.symlink(target, path)
            made += 1
        except OSError:
            pass
    return made


def _node_ok(node_version, min_node):
    """installer 共用的 node 前置判定；返回 None 表示通过，否则返回状态字符串。"""
    if not node_version:
        return "no-node"
    try:
        major, minor = [int(x) for x in node_version.split(".")[:2]]
    except ValueError:
        return "bad-node-version"
    if min_node:
        try:
            want = tuple(int(x) for x in min_node.split(".")[:2])
        except ValueError:
            return "bad-node-version"
        if (major, minor) < want:
            return "node-too-old:%s" % node_version
    return None


def _node_version_of(facts):
    """从 facts 里取 node 版本。

    loader 把整个 ``facts`` 映射传给 installer（携带 env/cache_key 等上下文），
    而探活/自愈路径直接传版本字符串；这里两种都接，避免再出现
    “installer 把 dict 当字符串 split” 的隐性降级。
    """
    if isinstance(facts, dict):
        return str(facts.get("node_version") or facts.get("node") or "")
    return str(facts or "")


def npm_cache_dir():
    """npm 分层缓存落点：`<state>/cache/npm`，可被 EXECUTOR_NPM_CACHE 覆盖。

    跨租约持久化留点由租约决定（现在只有本地盘）；配置哈希靠 state.json 里的
    cache.key 体现，store 本身跨键共享，换键仍可能命中旧包。
    """
    explicit = os.environ.get("EXECUTOR_NPM_CACHE") or ""
    if explicit:
        return explicit
    return os.path.join(EXECUTOR_STATE_DIR, CACHE_DIR_NAME, NPM_CACHE_DIR_NAME)


def npm_env(cache_dir=""):
    """npm 调用统一环境：env -i 收敛 PATH/HOME，并指定共享 cache 目录。

    只含路径和 npm 自己的开关；不继承任何可能带凭据的环境变量。
    """
    cache = cache_dir or npm_cache_dir()
    return (
        "env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp "
        "npm_config_cache=%s npm_config_prefer_offline=true "
        "npm_config_audit=false npm_config_fund=false npm_config_update_notifier=false"
        % cache
    )


def _split_npm_spec(spec):
    """把 `@scope/name@1.2.3` / `name@1.2.3` 拆成 (名字, 版本)。"""
    spec = str(spec or "").strip()
    at = spec.find("@", 1) if spec.startswith("@") else spec.find("@")
    if at <= 0:
        return spec, ""
    return spec[:at], spec[at + 1:]


def npm_store_has(package, cache_dir=""):
    """离线粗查 npm 内容寻址缓存里是否已有这个包（用于命中统计）。

    只看 `<cache>/_cacache/index-v5` 的 key：命中不保证 100% 免网（依赖树可能
    还缺别的包），所以它只标“命中预测”，真实速度仍由 npm 自己决定。
    """
    name, version = _split_npm_spec(package)
    if not name:
        return False
    base = name.split("/")[-1]
    index_root = os.path.join(cache_dir or npm_cache_dir(), "_cacache", "index-v5")
    if not os.path.isdir(index_root):
        return False
    needles = []
    if version:
        needles.append("- %s-%s.tgz" % (base, version))
        needles.append("/%s-%s.tgz" % (base, version))
    else:
        needles.append("/%s/-/" % base)
    for root, _dirs, files in os.walk(index_root):
        for fn in files:
            path = os.path.join(root, fn)
            try:
                blob = open(path, "rb").read()
            except OSError:
                continue
            text = blob.decode("utf-8", "replace")
            for needle in needles:
                if needle in text:
                    return True
    return False


def npm_installer(unit, facts):
    """通用 npm 全局安装器：包名/版本/落点/健康检查全部来自 manifest。

    原 install_pi 在这里降格：它只剩一个兼容 wrapper（探活自愈复用），
    真正的幂等和命令都由这份通用实现承担；本函数不认识 pi/codex 等名字。
    Phase 5 起 npm 走分层缓存（`npm_cache_dir()`），并区分 `cache-hit:`
    （复用共享缓存）/ `installed:`（真的从网络装），供 loader 算命中率。
    """
    source = unit.get("source") or {}
    package = str(source.get("package") or "")
    prefix = str(source.get("prefix") or "/usr/local")
    dest = str(unit.get("dest") or "")
    version = str(unit.get("version") or "")
    deps = unit.get("dependencies") or {}
    min_node = str(deps.get("node_min") or "")
    node_version = _node_version_of(facts)
    if unit.get("enabled") is False:
        return "disabled"
    bad_node = _node_ok(node_version, min_node)
    if bad_node:
        return bad_node
    npm = "/usr/local/bin/npm"
    if not os.path.exists(npm):
        return "no-npm"
    # 幂等：版本一致就不跑 npm。npm i -g 每次都会重写 node_modules，
    # 在 2 vCPU 的 Colab 上要几十秒，且会让正在跑的会话短暂看到半装的包。
    health = unit.get("health_check") or {}
    check = str(health.get("command") or ((dest + " --version") if dest else ""))
    if version and dest and os.path.exists(dest) and check:
        r = sh("%s %s" % (npm_env(), check), timeout=60)
        have = (r.stdout or r.stderr or "").strip()
        if r.returncode == 0 and have == version:
            return "cached:" + have
    hit = npm_store_has(package) if package else False
    r = sh("%s %s i -g --prefix %s %s" % (npm_env(), npm, prefix, package), timeout=600)
    if r.returncode != 0:
        return "npm-failed"
    agent_dir = str(unit.get("agent_dir") or "")
    if agent_dir:
        os.makedirs(agent_dir, mode=0o700, exist_ok=True)
        os.chmod(agent_dir, 0o700)
    if not dest or not os.path.exists(dest):
        return "install-missing"
    # 用 bridge 执行端真正会用到的 PATH 验证，避免“交互式能跑、执行端找不到”。
    r = sh("%s %s" % (npm_env(), check), timeout=60)
    have = (r.stdout or r.stderr or "").strip()[:80]
    if r.returncode != 0:
        return "exec-failed"
    return ("cache-hit:" if hit else "installed:") + have


def npm_prefix_installer(unit, facts):
    """非全局 npm 安装（`npm install --prefix <dir>`）：codex-acp 这类包。

    和 npm_installer 的区别只在 npm 参数与幂等判据（看 dist 文件），缓存语义
    完全一致：同一个 cache 目录、同一套 `cache-hit:` / `installed:` 前缀。
    """
    source = unit.get("source") or {}
    package = str(source.get("package") or "")
    prefix = str(source.get("prefix") or "")
    dest = str(unit.get("dest") or "")
    version = str(unit.get("version") or "")
    deps = unit.get("dependencies") or {}
    if unit.get("enabled") is False:
        return "disabled"
    if not package or not prefix:
        return "bad-manifest"
    bad_node = _node_ok(
        _node_version_of(facts), str(deps.get("node_min") or "")
    )
    if bad_node:
        return bad_node
    npm = "/usr/local/bin/npm"
    if not os.path.exists(npm):
        return "no-npm"
    if dest and os.path.exists(dest):
        return "cached:" + (version or "1")
    hit = npm_store_has(package)
    r = sh("%s %s install --prefix %s --no-audit --no-fund %s"
           % (npm_env(), npm, prefix, package), timeout=900)
    if r.returncode != 0:
        return "npm-failed"
    if dest and not os.path.exists(dest):
        return "install-missing"
    return ("cache-hit:" if hit else "installed:") + (version or "1")


def install_pi(node_version):
    """探活自愈兼容入口：不再是完整安装逻辑，只是 npm_installer 的薄 wrapper。"""
    if not PI_ENABLED:
        return ""
    return npm_installer({
        "version": PI_VERSION,
        "source": {"package": PI_PACKAGE, "prefix": "/usr/local"},
        "dest": "/usr/local/bin/pi",
        "agent_dir": "/tmp/.pi/agent",
        "health_check": {"command": "/usr/local/bin/pi --version"},
        "dependencies": {"node_min": "22.19"},
    }, node_version)


def install_artifact_unit(unit, _facts):
    """通用 artifact 安装器：复用已验证的 sha256 内容寻址安装。

    artifact 缓存关掉时直接使用 `skipped`，不去碰内容寻址目录（也不发 sha）。
    """
    if not EXECUTOR_ARTIFACTS_ENABLED:
        return "skipped"
    artifact = dict(unit.get("artifact") or unit)
    if not artifact.get("name"):
        artifact["name"] = unit.get("name")
    return ensure_artifact(artifact)


def _mcp_proxy_registration(unit):
    """把 manifest.proxy 声明的 stdio 代理落到 <state>/bin 并返回注册字段。

    源码随 bootstrap 嵌入（MCP_PROXY_SOURCES），不在租约上下载；写 0700，
    只含转发逻辑，不含任何凭据。源码缺失时返回 {"error": ...}，注册里照写
    这个错误，单元本身仍算 configured（可选单元，不拖垮 bootstrap）。
    """
    proxy = unit.get("proxy") if isinstance(unit.get("proxy"), dict) else {}
    script = str(proxy.get("script") or "").strip()
    if not script:
        return {}
    env_names = [str(e) for e in (proxy.get("env") or []) if isinstance(e, str) and e]
    src = (MCP_PROXY_SOURCES or {}).get(script)
    if not src:
        return {"script": script, "error": "proxy-source-missing", "env_names": env_names}
    bindir = os.path.join(EXECUTOR_STATE_DIR, "bin")
    os.makedirs(bindir, mode=0o700, exist_ok=True)
    dest = os.path.join(bindir, script)
    try:
        with open(dest, encoding="utf-8") as f:
            current = f.read()
    except OSError:
        current = ""
    if current != src:
        tmp = dest + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(src)
        os.chmod(tmp, 0o700)
        os.replace(tmp, dest)
    return {
        "script": script, "path": dest, "transport": "stdio",
        "command": ["python3", dest], "env_names": env_names,
        "auth": "capability",
    }


def install_mcp_unit(unit, _facts):
    """MCP 单元：按 Registry server.json 装包，并写一份**无凭据**注册文件。

    注册文件只记名字/版本/启动命令/环境变量**名**、remotes URL 与 auth
    元数据；取值一律不写。stdin 包走 staged 凭据 + piauth，远程 OAuth 单元
    只记 broker/capability 形态，真实 token 不进注册文件、不进租约。
    remotes-only 的 server 不装包，只写注册（状态 `configured`）。
    """
    name = str(unit.get("name") or "")
    version = str(unit.get("version") or "")
    packages = unit.get("packages") or []
    remotes = unit.get("remotes") or []
    slug = re.sub(r"[^A-Za-z0-9_.-]", "_", name)[:80] or "mcp"
    root = os.path.join(EXECUTOR_STATE_DIR, MCP_DIR_NAME)
    reg_path = os.path.join(root, slug + ".json")
    pkg = None
    for entry in packages:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("registryType") or entry.get("registry_type") or "") == "npm":
            pkg = entry
            break
    if pkg is None:
        if not remotes:
            return "bad-manifest"
        auth = unit.get("auth") if isinstance(unit.get("auth"), dict) else {}
        if auth:
            assert_no_credentials(auth, "mcp.auth")
        proxy = _mcp_proxy_registration(unit)
        registration = {
            "name": name, "version": version, "transport": "remote",
            "command": [], "remotes": [
                {"type": str(r.get("type") or "streamable-http"), "url": str(r.get("url") or "")}
                for r in remotes if isinstance(r, dict)
            ],
            "env_names": [], "credentials": "staged+piauth",
            "auth_mode": "broker-capability" if auth else "staged+piauth",
        }
        if auth:
            registration["auth"] = auth
        if proxy:
            registration["stdio_proxy"] = proxy
        os.makedirs(root, mode=0o700, exist_ok=True)
        tmp = reg_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(registration, f, indent=2, sort_keys=True)
        os.chmod(tmp, 0o600)
        os.replace(tmp, reg_path)
        return "configured:" + (version or "1")
    identifier = str(pkg.get("identifier") or "")
    ver = str(pkg.get("version") or version or "")
    package = identifier + (("@" + ver) if ver else "")
    prefix = os.path.join(root, slug)
    npm = "/usr/local/bin/npm"
    if not os.path.exists(npm):
        return "no-npm"
    bin_rel = str(pkg.get("bin") or "")
    dist = os.path.join(prefix, "node_modules", identifier, bin_rel) if bin_rel else ""
    env_names = [
        str(e.get("name")) for e in (pkg.get("environmentVariables") or [])
        if isinstance(e, dict) and e.get("name")
    ]
    if os.path.exists(reg_path) and (not dist or os.path.exists(dist)):
        return "cached:" + (ver or "1")
    hit = npm_store_has(package)
    r = sh("%s %s install --prefix %s --no-audit --no-fund %s"
           % (npm_env(), npm, prefix, package), timeout=900)
    if r.returncode != 0:
        return "npm-failed"
    if dist and not os.path.exists(dist):
        return "install-missing"
    registration = {
        "name": name, "version": ver, "transport": "stdio",
        "command": ["node", dist] if dist else ["npx", "-y", package],
        "args": [str(a) for a in (pkg.get("packageArguments") or []) if isinstance(a, str)],
        "remotes": [], "env_names": env_names, "credentials": "staged+piauth",
        "auth_mode": "staged+piauth",
        "registry_type": "npm", "identifier": identifier,
    }
    os.makedirs(root, mode=0o700, exist_ok=True)
    tmp = reg_path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(registration, f, indent=2, sort_keys=True)
    os.chmod(tmp, 0o600)
    os.replace(tmp, reg_path)
    return ("cache-hit:" if hit else "installed:") + (ver or "1")


def install_skill_unit(unit, _facts):
    """skill 单元：把 SKILL.md 及附件**原样**落盘到 <state>/skills/<name>/。

    不解析正文、不改 frontmatter（三级渐进披露的索引由 loader 写）；已存在且
    内容一致就返回 cached，不重写文件。
    """
    name = str(unit.get("name") or "")
    files = unit.get("skill_files") or {}
    if not files.get("SKILL.md"):
        files = {"SKILL.md": str(unit.get("skill_body") or "")}
    if not name or not files.get("SKILL.md"):
        return "bad-manifest"
    root = os.path.join(EXECUTOR_STATE_DIR, SKILLS_DIR_NAME,
                        re.sub(r"[^A-Za-z0-9_.-]", "_", name)[:80])
    wrote = 0
    for rel, text in files.items():
        rel = str(rel).strip().lstrip("/")
        if not rel or ".." in rel.split("/"):
            continue
        dest = os.path.join(root, rel)
        os.makedirs(os.path.dirname(dest) or root, mode=0o700, exist_ok=True)
        try:
            with open(dest) as f:
                if f.read() == text:
                    continue
        except OSError:
            pass
        tmp = dest + ".tmp"
        with open(tmp, "w") as f:
            f.write(text)
        os.chmod(tmp, 0o600)
        os.replace(tmp, dest)
        wrote += 1
    return "installed-skills" if wrote else "cached"


def executor_installers():
    """框架层 installer 注册表：loader 只按 manifest 里的 id 找函数。"""
    return {
        "npm": npm_installer,
        "npm-prefix": npm_prefix_installer,
        "artifact": install_artifact_unit,
        "mcp": install_mcp_unit,
        "skill": install_skill_unit,
        # 清单里写了本阶段还没实现的 installer 时只降级该单元，不拖垮租约。
        "unavailable": lambda _unit, _facts: "unavailable",
    }


def _executor_loader():
    return ExecutorLoader(
        EXECUTOR_CONFIG,
        config_dir=EXECUTOR_STATE_DIR,
        manifests=EXECUTOR_MANIFESTS,
        # 证据用：这条租约的配置到底是从哪个路径/来源读的。
        origin=EXECUTOR_CONFIG_ORIGIN,
    )


def run_executor_units(node_version, warmup=None):
    """框架层入口：装载器自己读清单、跑 installer、记结果。

    warmup=True 走 loader.warmup()（只预装 warm-up profile，不启 bridge）。
    """
    if warmup is None:
        warmup = os.environ.get("EXECUTOR_WARMUP") == "1"
    try:
        loader = _executor_loader()
        skip = () if EXECUTOR_ARTIFACTS_ENABLED else ("artifacts",)
        facts = {
            "node": node_version or "",
            "node_version": node_version or "",
            "npm_cache": npm_cache_dir(),
        }
        if warmup:
            result = loader.warmup(
                installers=executor_installers(), facts=facts, skip_sections=skip,
                profile=EXECUTOR_PROFILE,
            )
        else:
            result = loader.install(
                EXECUTOR_PROFILE, installers=executor_installers(), facts=facts,
                skip_sections=skip,
            )
    except Exception as exc:
        fail("executor loader failed: %s: %s" % (type(exc).__name__, exc))
    if result["fatal"]:
        fail("executor 单元硬失败: " + "; ".join(result["fatal"]))
    return result


# —— chromium deps 预装（Playwright chromium install-deps 同源清单，五落点同值，见 tests/test_chromium_deps.py）——
CHROMIUM_DEPS_LIBS = (
    "libasound.so.2",
    "libatk-1.0.so.0",
    "libatk-bridge-2.0.so.0",
    "libatspi.so.0",
    "libcairo.so.2",
    "libcups.so.2",
    "libdbus-1.so.3",
    "libdrm.so.2",
    "libgbm.so.1",
    "libgio-2.0.so.0",
    "libglib-2.0.so.0",
    "libgobject-2.0.so.0",
    "libnspr4.so",
    "libnss3.so",
    "libnssutil3.so",
    "libpango-1.0.so.0",
    "libsmime3.so",
    "libssl3.so",
    "libX11.so.6",
    "libXcomposite.so.1",
    "libXdamage.so.1",
    "libXext.so.6",
    "libXfixes.so.3",
    "libXrandr.so.2",
    "libxcb.so.1",
    "libxkbcommon.so.0",
)
CHROMIUM_DEPS_PACKAGES = (
    "libasound2",
    "libatk-bridge2.0-0",
    "libatk1.0-0",
    "libatspi2.0-0",
    "libcairo2",
    "libcups2",
    "libdbus-1-3",
    "libdrm2",
    "libgbm1",
    "libglib2.0-0",
    "libnspr4",
    "libnss3",
    "libpango-1.0-0",
    "libx11-6",
    "libxcb1",
    "libxcomposite1",
    "libxdamage1",
    "libxext6",
    "libxfixes3",
    "libxkbcommon0",
    "libxrandr2",
)
CHROMIUM_DEPS_PACKAGES_T64 = (
    "libasound2t64",
    "libatk-bridge2.0-0t64",
    "libatk1.0-0t64",
    "libatspi2.0-0t64",
    "libcairo2",
    "libcups2t64",
    "libdbus-1-3",
    "libdrm2",
    "libgbm1",
    "libglib2.0-0t64",
    "libnspr4",
    "libnss3",
    "libpango-1.0-0",
    "libx11-6",
    "libxcb1",
    "libxcomposite1",
    "libxdamage1",
    "libxext6",
    "libxfixes3",
    "libxkbcommon0",
    "libxrandr2",
)

def _chromium_deps_missing_libs():
    try:
        r = subprocess.run(["ldconfig", "-p"], capture_output=True, text=True, timeout=60)
        out = (r.stdout or "") + (r.stderr or "")
    except Exception:
        out = ""
    return [lib for lib in CHROMIUM_DEPS_LIBS if lib not in out]


def _chromium_deps_fingerprint():
    joined = "".join(x + "\n" for x in CHROMIUM_DEPS_LIBS + CHROMIUM_DEPS_PACKAGES + CHROMIUM_DEPS_PACKAGES_T64)
    return hashlib.sha256(joined.encode()).hexdigest()


def _chromium_deps_write_cache():
    path = os.environ.get("BRIDGE_CHROMIUM_DEPS_CACHE", "/tmp/chromium-deps.sha256")
    try:
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(path, "w") as f:
            f.write(_chromium_deps_fingerprint() + "\n")
    except OSError:
        pass


def ensure_chromium_deps():
    # BRIDGE_CHROMIUM_DEPS=0 可关；全在则零 apt；缺失才整表 apt（先旧名、失败换 -t64），
    # 失败日志带 rc + 尾部错误，仍缺则明确 missing:<libs> 不静默。
    if os.environ.get("BRIDGE_CHROMIUM_DEPS") == "0":
        return "disabled"
    if not _chromium_deps_missing_libs():
        _chromium_deps_write_cache()
        return "cached:all-libs-present"
    for label, pkgs in (("base", CHROMIUM_DEPS_PACKAGES), ("t64", CHROMIUM_DEPS_PACKAGES_T64)):
        ok = True
        for argv in (["apt-get", "update"], ["apt-get", "install", "-y", "--no-install-recommends"] + list(pkgs)):
            try:
                r = subprocess.run(argv, capture_output=True, text=True, timeout=900)
                rc = r.returncode
                tail = ((r.stderr or "") + (r.stdout or ""))[-500:]
            except Exception as exc:
                rc = -1
                tail = "%s: %s" % (type(exc).__name__, exc)
            if rc != 0:
                print("chromium-deps apt %s failed rc=%s tail=%s" % (label, rc, tail.replace("\n", " ")), flush=True)
                ok = False
                break
        if ok:
            break
    missing = _chromium_deps_missing_libs()
    if not missing:
        _chromium_deps_write_cache()
        return "installed:all-libs-present"
    return "missing:" + ",".join(missing)


def kill_old():
    # 列表形式调 pkill（不用 shell）：NAME 即便含元字符也不会被解释；
    # 另有 LeaseConfig.__post_init__ 的白名单做第一道防线。
    subprocess.run(["pkill", "-f", "bridge serve .* -name " + NAME],
                   capture_output=True, text=True, timeout=30)
    try:
        if os.path.exists(PIDFILE):
            os.unlink(PIDFILE)
    except OSError:
        pass
    time.sleep(0.5)


def ensure_roots():
    """确保 -roots 里的目录真实存在。

    Colab 只有 /content，没有 /work；控制面 path_map 默认把 /home/collin
    映射到 /work，缺这个目录时 `bridge exec -cwd /home/collin` 会直接
    400（cwd not a directory）。root 用户可以直接 mkdir。
    """
    for root in str(ROOTS or "").split(","):
        root = root.strip()
        if not root:
            continue
        try:
            os.makedirs(root, exist_ok=True)
        except OSError:
            pass


def start_bridge():
    # 远端 env 优先于控制面下发的默认值：运维仍可只改
    # BRIDGE_SESSION_SUSPEND_TTL 调整冻结窗口，无需重渲染租约。
    suspend_ttl = os.environ.get("BRIDGE_SESSION_SUSPEND_TTL") or SUSPEND_TTL
    args = [BRIDGE_BIN, "serve", "-connect", RELAY, "-name", NAME,
            "-roots", ROOTS, "-max-jobs", str(MAX_JOBS),
            "-max-sessions", str(MAX_SESSIONS), "-session-idle", SESSION_IDLE,
            "-session-mem-mb", str(SESSION_MEM_MB),
            "-timeout", TIMEOUT, "-session-detach-grace", DETACH_GRACE,
            # 冻结保活时长：过夜停放少走冷恢复。默认 2h，可被
            # COLAB_LEASE_SUSPEND_TTL / 控制面 --lease-suspend-ttl 覆盖。
            "-session-suspend-ttl", suspend_ttl,
            "-env-passthrough", "BRIDGE_CRED_DIRECT_FETCH"]
    env = os.environ.copy()
    env["BRIDGE_TOKEN"] = RELAY_TOKEN
    # 子进程（kernel 里的 bridge cred install）必须继承 direct 形态；
    # serve 只透传显式列出的变量。
    env["BRIDGE_CRED_DIRECT_FETCH"] = "1"
    # 运行时租约：执行端 /v1/health 会把它自报给控制面，调度器据此做
    # "临期排空 / runtime 换代后作废旧 affinity"。这里只有元数据，没有 token。
    env["BRIDGE_RUNTIME_KIND"] = "colab"
    env["BRIDGE_RUNTIME_ID"] = str(RUNTIME_ID or "")
    env["BRIDGE_LEASE_STATUS"] = "active"
    if LEASE_EXPIRES:
        env["BRIDGE_LEASE_EXPIRES_AT"] = str(int(LEASE_EXPIRES))
    env["BRIDGE_ACCELERATOR"] = str(ACCELERATOR or "CPU")
    # Go 已预装时钉 GOTOOLCHAIN=local（ensure_go 已写本进程 env，这里对
    # 显式覆盖过 environ 的路径兜底）：租约内不得静默再下拉工具链漂移。
    if GO_ENABLED and _go_version_of("/usr/local/bin/go") == GO_VERSION:
        env["GOTOOLCHAIN"] = "local"
    # 绝不把 token 放进 argv（ps 可见）；env 只对 root 可读。
    os.makedirs(os.path.dirname(LOG) or "/tmp", exist_ok=True)
    with open(LOG, "ab", buffering=0) as log:
        p = subprocess.Popen(args, env=env, stdout=log, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL, start_new_session=True,
                             close_fds=True)
    with open(PIDFILE, "w") as f:
        f.write(str(p.pid))
    time.sleep(2.0)
    if p.poll() is not None:
        tail = ""
        try:
            tail = open(LOG, "r", errors="replace").read()[-800:]
        except OSError:
            pass
        fail("bridge serve 启动后立即退出 rc=%s log=%s" % (p.returncode, tail))
    return p.pid


assert_cpu()
# OKX lane 残留回收：必须在任何 clone/下载之前执行。磁盘闸门**不在**
# bootstrap 层：20 GiB /work 门只属于 OKX lane，已下移到 lane 派发层
# harness/okx_hygiene.clone_lane（check_free_space），非 OKX lane 不受影响。
lane_sweep = okx_lane_sweep()
print("__BRIDGE_OKX_LANE_SWEEP__", json.dumps(lane_sweep, sort_keys=True))
node_version = expose_node()
# Go 预装在 units 装载之前完成（agent 会话起来后 which go 直接可用）；
# 失败降级不 fail，证据行 __BRIDGE_GO__ 供控制面落 go_version。
go_state = ensure_go()
print("__BRIDGE_GO__", go_state)
toolchain_state = ensure_toolchain()
print("__BRIDGE_TOOLCHAIN__", toolchain_state)
print("__BRIDGE_BUILD_READY__", BUILD_READY)
# 构建缓存/隔离约定：GOCACHE/GOMODCACHE 指向租约本地持久目录，水位检查函数可用。
inject_build_env(cores=None)
bridge_state = ensure_bridge()
ensure_roots()
# git 凭据：capability 模式只校验 BRIDGE_CRED_* 七值、scrub 旧副本、把 helper
# 指向 cred-git-helper（不落任何凭据文件）；默认关仍走旧 staging 路径，行为不变。
# 失败也先落 staging 自检证据行再 fail，缺失时绝不打印 ready/__BRIDGE_BOOTSTRAP__ ok。
gitcred_error = None
try:
    if GIT_CRED_CAPABILITY:
        gitcred_state = ensure_git_cred_capability()
    else:
        gitcred_state = ensure_git_credentials()
except Exception as exc:
    gitcred_error = exc
    gitcred_state = {
        "mode": "capability" if GIT_CRED_CAPABILITY else "staging",
        "keys": [],
        "helper_found": False,
        "src": "",
        "ls_remote_rc": None,
        "error": "%s: %s" % (type(exc).__name__, exc),
    }
if gitcred_error is not None:
    print("__BRIDGE_GITCRED__ failed error=%s:%s" % (
        type(gitcred_error).__name__, gitcred_error,
    ))
else:
    print("__BRIDGE_GITCRED__", json.dumps(gitcred_state, sort_keys=True))
# 统一 staging：先落 harness 模块（okx_hygiene），再自检 harness + gitcred。
harness_staged = stage_harness_modules()
staging_state = staging_self_check(
    harness_staged,
    gitcred_state,
    capability=bool(GIT_CRED_CAPABILITY),
    gitcred_configured=True,
)
print(STAGING_MARKER, json.dumps(staging_state, sort_keys=True))
if not staging_state["ready"]:
    print(STAGING_INCOMPLETE_LOG, json.dumps({
        "missing": staging_state["missing"],
        "harness_missing": staging_state["harness"]["missing"],
        "gitcred_ready": staging_state["gitcred"]["ready"],
    }, sort_keys=True))
if gitcred_error is not None:
    fail("gitcred %s failed: %s: %s" % (
        "capability" if GIT_CRED_CAPABILITY else "staging",
        type(gitcred_error).__name__,
        gitcred_error,
    ))
if not staging_state["ready"]:
    fail("staging incomplete: " + ",".join(staging_state["missing"]))
links_made = ensure_links()
cleaned = cleanup_stale()
reap_state = reap_orphans()
# 默认 profile 只装 pi（+ 必需 pi-acp-pkg）；codex/其它 artifacts 不再 bootstrap
# 全量安装。loader 自己打印 __EXECUTOR_UNITS__ 与各单元 marker。
executor_state = run_executor_units(node_version)
# install_codex_acp 后（codex-acp 经 executor units 的 npm-prefix installer 落盘）预装 chromium 系统库。
print("__BRIDGE_CHROMIUM_DEPS__", ensure_chromium_deps(), flush=True)
# 四仓 bootstrap provisioning（git 凭据已就绪后、bridge 启动前）：幂等浅克隆 + 单仓失败降级。
workspace_provision_state = run_workspace_provision(work_root="/work")
print("__BRIDGE_WORKSPACE_PROVISION_STATE__", json.dumps(workspace_provision_state, sort_keys=True), flush=True)
kill_old()
pid = start_bridge()
print("__BRIDGE_PID__", pid)
print("__BRIDGE_NODE__", node_version or "none")
print("__BRIDGE_STATE__", bridge_state)
print("__BRIDGE_ARTIFACTS__", json.dumps(executor_state["by_section"].get("artifacts", {}), sort_keys=True))
print("__BRIDGE_LINKS__", links_made)
print("__BRIDGE_CLEANUP__", cleaned)
print("__BRIDGE_REAP__", json.dumps(reap_state, sort_keys=True))
print("__BRIDGE_OKX_LANE_SWEEP__", json.dumps(lane_sweep, sort_keys=True))
print("__BRIDGE_BOOTSTRAP__ ok")
'''


def _extract_template_function(template: str, name: str) -> str:
    """从已渲染前的 bootstrap 模板里按函数名取原文，保证探活自愈复用同一实现。

    只取顶层 `def NAME(` 到下一个顶层语句前的连续行；bootstrap 本体一个字不改，
    probe 模板拼进去的 expose_node/install_pi 与 bootstrap 永远同源。
    """
    marker = "def " + name + "("
    start = template.find(marker)
    if start < 0:
        raise RuntimeError("template function not found: " + name)
    out: list[str] = []
    for line in template[start:].splitlines(keepends=True):
        if out and line and not line[0].isspace():
            break
        out.append(line)
    return "".join(out).rstrip() + "\n"


#: 探活自愈只复用 bootstrap 已经验证过的两个幂等片段（同源，不漂移）。
_NODE_EXPOSE_TEMPLATE = _extract_template_function(_BOOTSTRAP_TEMPLATE, "expose_node")
_PI_INSTALL_TEMPLATE = (
    _extract_template_function(_BOOTSTRAP_TEMPLATE, "_node_ok")
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "_node_version_of")
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "npm_cache_dir")
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "npm_env")
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "_split_npm_spec")
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "npm_store_has")
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "npm_installer")
    + "\n"
    + _extract_template_function(_BOOTSTRAP_TEMPLATE, "install_pi")
)

#: pi 探活片段： checking/repair 都走 `/usr/local/bin/pi --version`，与 bootstrap 的
#: install_pi 完全同一口径。REPAIR_PI=True 时先 check，缺失或版本不一致才调用
#: install_pi()（幂等：版本一致直接 cached，不会反复 npm）。
_PI_TEMPLATE_HEADER = r'''
import json, os, subprocess

PI_PACKAGE = @@PI_PACKAGE@@
PI_ENABLED = @@PI_ENABLED@@
PI_VERSION = @@PI_VERSION@@
PI_BIN = "/usr/local/bin/pi"
REPAIR_PI = @@REPAIR_PI@@
# 与 bootstrap 同口径的 npm 分层缓存落点（探活只用它，不写任何状态）。
EXECUTOR_STATE_DIR = "/work/.executor"
CACHE_DIR_NAME = "cache"
NPM_CACHE_DIR_NAME = "npm"


def sh(cmd, timeout=600):
    return subprocess.run(cmd, shell=True, text=True, capture_output=True, timeout=timeout)

''' + _NODE_EXPOSE_TEMPLATE + _PI_INSTALL_TEMPLATE + r'''

def _pi_probe_status():
    status = {
        "ok": False, "missing": False, "version": "", "expected": PI_VERSION,
        "warning": "", "repair_attempted": False, "repair": "", "repair_ok": False,
    }
    if not PI_ENABLED:
        status["ok"] = True
        status["disabled"] = True
        return status
    if not (os.path.isfile(PI_BIN) and os.access(PI_BIN, os.X_OK)):
        status["missing"] = True
        status["warning"] = "pi_not_executable"
        return status
    r = sh("env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp %s --version" % PI_BIN, timeout=60)
    version = (r.stdout or r.stderr or "").strip()[:80] if r.returncode == 0 else ""
    status["version"] = version
    if not version:
        status["missing"] = True
        status["warning"] = "pi_version_unavailable"
        return status
    status["ok"] = True
    if PI_VERSION and version != PI_VERSION:
        status["warning"] = "pi_version_mismatch"
    return status


PI_PROBE_STATUS = _pi_probe_status()
if REPAIR_PI and (PI_PROBE_STATUS["missing"] or
                  PI_PROBE_STATUS["warning"] == "pi_version_mismatch"):
    PI_PROBE_STATUS["repair_attempted"] = True
    node_version = expose_node()
    PI_PROBE_STATUS["node_version"] = node_version
    PI_PROBE_STATUS["repair"] = install_pi(node_version)
    after = _pi_probe_status()
    PI_PROBE_STATUS["version"] = after["version"]
    PI_PROBE_STATUS["missing"] = after["missing"]
    PI_PROBE_STATUS["warning"] = after["warning"]
    PI_PROBE_STATUS["ok"] = after["ok"]
    PI_PROBE_STATUS["repair_ok"] = bool(after["ok"] and not after["missing"])
'''

#: bridge serve-health 主路径用这个独立片段经 serve_exec 验证 pi；
#: kernel-probe fallback 用 _PROBE_TEMPLATE（同一 header + pgrep 合成）。
_PI_PROBE_TEMPLATE = _PI_TEMPLATE_HEADER + r'''

print("__BRIDGE_PI_PROBE__", json.dumps(PI_PROBE_STATUS, sort_keys=True))
'''

_BLOCKING_BOOTSTRAP_SUFFIX = r'''

BOOTSTRAP_BLOCKING_DEFAULT = @@BOOTSTRAP_BLOCKING_DEFAULT@@


def _bridge_pid_alive(pid):
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, ValueError, TypeError):
        return False


def _bridge_log_tail():
    try:
        with open(LOG, "r", errors="replace") as f:
            return f.read()[-800:]
    except OSError:
        return ""


def wait_for_bridge(pid):
    blocking = str(os.environ.get("BRIDGE_BOOTSTRAP_BLOCKING", "1" if BOOTSTRAP_BLOCKING_DEFAULT else "0")).lower()
    if blocking not in ("1", "true", "yes", "on"):
        return
    while _bridge_pid_alive(pid):
        time.sleep(30)
        if _bridge_pid_alive(pid):
            print("__BRIDGE_HEARTBEAT__", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "pid=" + str(pid), flush=True)
    tail = _bridge_log_tail()
    print("__BRIDGE_EXIT__ pid=" + str(pid) + " log_tail=" + tail, flush=True)
    raise SystemExit(2)


wait_for_bridge(pid)
'''

# Standalone second-stage blocking cell (F3): after _bootstrap's first cell
# has started serve and the lease has already migrated STARTING->ACTIVE, this
# header restores the names the suffix assumes in the bootstrap cell
# (os/time/LOG/pid) on the same live kernel, then the same suffix follows.
_BLOCKING_WAIT_TEMPLATE = r'''
import os, time
LOG = @@LOG@@
pid = @@PID@@
'''

_KILL_TEMPLATE = r"""
import os, signal, subprocess, time
NAME = @@NAME@@
PIDFILE = @@PIDFILE@@
pids = []
try:
    with open(PIDFILE) as f:
        pids.append(int(f.read().strip()))
except Exception:
    pass
try:
    out = subprocess.run(["pgrep", "-f", "bridge serve .* -name " + NAME],
                         capture_output=True, text=True, timeout=10).stdout
    pids += [int(x) for x in out.split() if x.strip().isdigit()]
except Exception:
    pass
for pid in sorted(set(pids)):
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
time.sleep(0.5)
for pid in sorted(set(pids)):
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
try:
    os.unlink(PIDFILE)
except OSError:
    pass
print("__BRIDGE_KILLED__", len(set(pids)))
"""

_PROBE_TEMPLATE = r"""
import json, os, subprocess

NAME = @@NAME@@
r = subprocess.run(["pgrep", "-af", "bridge serve .* -name " + NAME],
                   capture_output=True, text=True, timeout=15)
""" + _PI_TEMPLATE_HEADER + r"""
_serve_alive = r.returncode == 0
_alive = bool(_serve_alive and PI_PROBE_STATUS["ok"])
print("__BRIDGE_PROBE__", json.dumps({
    "alive": _alive,
    "serve_alive": _serve_alive,
    "output": (r.stdout or "")[-300:],
    "pi": PI_PROBE_STATUS,
}, sort_keys=True))
print("__BRIDGE_PI_PROBE__", json.dumps(PI_PROBE_STATUS, sort_keys=True))
"""
