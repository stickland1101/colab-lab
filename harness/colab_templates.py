#!/usr/bin/env python3
"""Colab 侧执行的脚本模板（纯字符串常量）。

从 executor_lease.py 拆出：三个模板合起来近 600 行，且与“本地租约管理”
不是同一职责。渲染仍在 executor_lease.py（_render / build_bootstrap /
build_kill_script / build_probe_script），这里只放模板原文。

模板里的 @@PLACEHOLDER@@ 由 _render 用 repr() 替换；模板本身不在控制面
执行，只经 execute_code 发到 Colab runtime 上跑。
"""

from __future__ import annotations

_BOOTSTRAP_TEMPLATE = r'''
import hashlib, io, json, os, shutil, signal, subprocess, sys, tarfile, time, urllib.request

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
ARTIFACT_CACHE = @@ARTIFACT_CACHE@@
ARTIFACT_MANIFEST = @@ARTIFACT_MANIFEST@@
ARTIFACTS = @@ARTIFACTS@@
LINKS = @@LINKS@@
REAP_ENFORCE = @@REAP_ENFORCE@@
REAP_MIN_AGE = @@REAP_MIN_AGE@@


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


def ensure_bridge():
    if os.path.exists(BRIDGE_BIN) and BRIDGE_SHA and sha256_file(BRIDGE_BIN) == BRIDGE_SHA:
        return "cached"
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
    return "downloaded"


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


def ensure_artifact(a):
    """确保一个工件存在；返回状态字符串（cached/cache-hit/downloaded/error...）。

    缓存按**内容 sha256** 寻址：同一份二进制/包无论被多少个 lease 安装，
    磁盘上只留一份。没有预置 sha 的工件下载后算一次，把结果写进清单缓存路径，
    后续仍按内容寻址复用。
    """
    name = str(a.get("name") or "").strip()
    if not name:
        return "skip:no-name"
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
        return "error:bad-sha"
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
                return "sha-mismatch"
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
            return "sha-mismatch"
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
        required = bool(a.get("required"))
        state = "error:" + type(exc).__name__ + ": " + str(exc)[:160]
        return ("required-" + state) if required else state


def ensure_artifacts():
    """按清单安装工件并更新 manifest；单个失败不阻断 bridge/pi。"""
    doc = {"version": 1, "updated": int(time.time()), "artifacts": {}}
    try:
        with open(ARTIFACT_MANIFEST) as f:
            old = json.load(f)
        if isinstance(old, dict) and isinstance(old.get("artifacts"), dict):
            doc["artifacts"] = old["artifacts"]
    except Exception:
        pass
    required_errors = []
    for a in ARTIFACTS or []:
        name = str(a.get("name") or "")
        state = ensure_artifact(a)
        doc["artifacts"][name] = {
            "status": state,
            "sha256": str(a.get("sha256") or ""),
            "url": str(a.get("url") or ""),
            "updated": int(time.time()),
        }
        if state.startswith("required-"):
            required_errors.append(name + ":" + state)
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
    if required_errors:
        fail("必需工件安装失败: " + "; ".join(required_errors))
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

    只认已知 basename（claude-agent-acp / pi-acpinator，或 /acp-bun/ 下的
    claude），且要求 PPID=1、存活超过 REAP_MIN_AGE。正在被 serve/session
    管理的进程父进程不是 1，不会被碰。BRIDGE_REAP=0 可完全关闭。
    """
    if str(os.environ.get("BRIDGE_REAP", "1")).lower() in ("0", "false", "off", "no"):
        return {"skipped": True, "count": 0, "victims": []}
    known = {"claude-agent-acp", "pi-acpinator"}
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


def install_pi(node_version):
    if not PI_ENABLED:
        return ""
    if not node_version:
        return "no-node"
    try:
        major, minor = [int(x) for x in node_version.split(".")[:2]]
    except ValueError:
        return "bad-node-version"
    if (major, minor) < (22, 19):
        return "node-too-old:%s" % node_version
    npm = "/usr/local/bin/npm"
    if not os.path.exists(npm):
        return "no-npm"
    pi = "/usr/local/bin/pi"
    # 幂等：版本一致就不跑 npm。npm i -g 每次都会重写 node_modules，
    # 在 2 vCPU 的 Colab 上要几十秒，且会让正在跑的会话短暂看到半装的包。
    if PI_VERSION and os.path.exists(pi):
        r = sh("env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp %s --version" % pi,
               timeout=60)
        have = (r.stdout or r.stderr or "").strip()
        if r.returncode == 0 and have == PI_VERSION:
            return "cached:" + have
    r = sh("%s i -g --prefix /usr/local %s" % (npm, PI_PACKAGE), timeout=600)
    if r.returncode != 0:
        return "npm-failed"
    agent_dir = "/tmp/.pi/agent"
    os.makedirs(agent_dir, mode=0o700, exist_ok=True)
    os.chmod(agent_dir, 0o700)
    if not os.path.exists(pi):
        return "pi-missing"
    # 用 bridge 执行端真正会用到的 PATH 验证，避免“交互式能跑、执行端找不到”。
    r = sh("env -i PATH=/usr/local/bin:/usr/bin:/bin HOME=/tmp %s --version" % pi, timeout=60)
    return (r.stdout or r.stderr or "").strip()[:80] if r.returncode == 0 else "pi-exec-failed"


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
            "-session-suspend-ttl", suspend_ttl]
    env = os.environ.copy()
    env["BRIDGE_TOKEN"] = RELAY_TOKEN
    # 运行时租约：执行端 /v1/health 会把它自报给控制面，调度器据此做
    # "临期排空 / runtime 换代后作废旧 affinity"。这里只有元数据，没有 token。
    env["BRIDGE_RUNTIME_KIND"] = "colab"
    env["BRIDGE_RUNTIME_ID"] = str(RUNTIME_ID or "")
    env["BRIDGE_LEASE_STATUS"] = "active"
    if LEASE_EXPIRES:
        env["BRIDGE_LEASE_EXPIRES_AT"] = str(int(LEASE_EXPIRES))
    env["BRIDGE_ACCELERATOR"] = str(ACCELERATOR or "CPU")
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
node_version = expose_node()
bridge_state = ensure_bridge()
ensure_roots()
links_made = ensure_links()
artifact_state = ensure_artifacts()
cleaned = cleanup_stale()
reap_state = reap_orphans()
pi_version = install_pi(node_version)
kill_old()
pid = start_bridge()
print("__BRIDGE_PID__", pid)
print("__BRIDGE_NODE__", node_version or "none")
print("__BRIDGE_PI__", pi_version or "none")
print("__BRIDGE_STATE__", bridge_state)
print("__BRIDGE_ARTIFACTS__", json.dumps(artifact_state, sort_keys=True))
print("__BRIDGE_LINKS__", links_made)
print("__BRIDGE_CLEANUP__", cleaned)
print("__BRIDGE_REAP__", json.dumps(reap_state, sort_keys=True))
print("__BRIDGE_BOOTSTRAP__ ok")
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
import json, subprocess
NAME = @@NAME@@
r = subprocess.run(["pgrep", "-af", "bridge serve .* -name " + NAME],
                   capture_output=True, text=True, timeout=15)
print("__BRIDGE_PROBE__", json.dumps({"alive": r.returncode == 0,
                                      "output": (r.stdout or "")[-300:]}))
"""
