#!/bin/bash
# 稳定入口代理（方案 A）的 cron 看护：不在就拉起。
#
# 与 harness/keepalive.sh 同款：flock 防重入、setsid 脱离 cgroup、子进程 9>&-。
# 上线前先手动启动一次，确认 backends.json 已改到 127.0.0.1:19000，再加 cron。
#
# upstream 动态推导（2026-12-06 foldback，取代旧静态表）：启动前用 python3
# 解析 ~/.config/bridge/backends.json，兼容顶层 list、{"backends": [...]}、
# dict 三种形态；取 name 以 colab- 开头且 url 含 :19 端口的条目，端口取 url
# 冒号后整数，按 name 排序逐条生成 --upstream name=127.0.0.1:端口。
# 旧静态表（colab-a=19002 … colab-f=19007）已与 backends.json 漂移
# （a/e/f 端口错位、缺 g/h/i），rotation 切 target 到 colab-h 时代理拒收、
# 19000 一度 503；动态推导与控制面已实证的 hostpatch 同口径，消除漂移。
# 推导为空（文件缺失/无效/无匹配条目）时：写 keepalive.log 一行 abort
# 日志、释放已持有的锁（exec 9>&-）、exit 1，绝不以空 upstream 启动代理。
# backends.json 只输出推导出的 name:端口 对，其余字段（如 token_file）不回显。
set -u
umask 077
ROOT=$(cd "$(dirname "$0")/.." && pwd)
STATE="$HOME/.local/state/colab-lab"
LOG_DIR="$STATE/logs"
LOG="$LOG_DIR/colab-proxy.out"
mkdir -p "$STATE" "$LOG_DIR"; chmod 700 "$STATE" "$LOG_DIR" 2>/dev/null || true
exec 9>"$STATE/colab-proxy-keepalive.lock"
flock -n 9 || exit 0

if pgrep -f "[c]olab_proxy.py --listen 127.0.0.1:19000" >/dev/null; then
  exec 9>&-
  exit 0
fi

BACKENDS_JSON="$HOME/.config/bridge/backends.json"

derive_upstreams() {
  python3 - "$BACKENDS_JSON" <<'PYEOF'
import json
import re
import sys

path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
except Exception:
    # 文件缺失/无效 JSON：什么都不输出（不回显文件内容），由 shell 走 abort。
    raise SystemExit(0)


def _items_from_mapping(mapping):
    out = []
    for key, val in mapping.items():
        if isinstance(val, dict):
            entry = dict(val)
            entry.setdefault("name", key)
            out.append(entry)
        elif isinstance(val, str):
            out.append({"name": key, "url": val})
        elif isinstance(val, int):
            out.append({"name": key, "url": f"127.0.0.1:{val}"})
    return out


if isinstance(data, list):
    items = data
elif isinstance(data, dict) and isinstance(data.get("backends"), list):
    items = data["backends"]
elif isinstance(data, dict) and isinstance(data.get("backends"), dict):
    items = _items_from_mapping(data["backends"])
elif isinstance(data, dict):
    items = _items_from_mapping(data)
else:
    items = []

ports = {}
for entry in items:
    if not isinstance(entry, dict):
        continue
    name = entry.get("name")
    url = entry.get("url")
    if not isinstance(name, str) or not name.startswith("colab-"):
        continue
    if not isinstance(url, str) or ":19" not in url:
        continue
    match = re.search(r":(\d+)", url)
    if not match:
        continue
    port = int(match.group(1))
    if not str(port).startswith("19"):
        continue
    ports.setdefault(name, port)

for name in sorted(ports):
    print(f"{name}=127.0.0.1:{ports[name]}")
PYEOF
}

_derived=$(derive_upstreams)
UPSTREAM_ARGS=()
while IFS= read -r _line; do
  [ -n "$_line" ] && UPSTREAM_ARGS+=(--upstream "$_line")
done <<EOF
$_derived
EOF

if [ "${#UPSTREAM_ARGS[@]}" -eq 0 ]; then
  echo "$(date '+%F %T') colab proxy abort: no colab-* upstream derived from $BACKENDS_JSON (empty derivation), refuse to start with empty --upstream" >>"$STATE/keepalive.log"
  exec 9>&-
  exit 1
fi

echo "$(date '+%F %T') colab proxy down -> start" >>"$STATE/keepalive.log"
(
  cd "$ROOT" || exit 1
  exec setsid nohup python3 -I harness/colab_proxy.py \
    --listen 127.0.0.1:19000 \
    --control "$STATE/colab-proxy.json" \
    --status "$STATE/colab-proxy-status.json" \
    "${UPSTREAM_ARGS[@]}" \
    --default-target colab-a \
    --log-dir "$LOG_DIR" --log-no-console \
    >>"$LOG" 2>&1 </dev/null
) 9>&- &
exec 9>&-
exit 0
