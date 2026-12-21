# Colab beta promote check · colab-lab · 2026-12-21

- Lane / 分支：`fix/colab-beta-promote-check-20261221`
- Marker：`COLAB-BETA-PROMOTE-CHECK-DONE`
- 性质：只读整提核；只推本支，不合 `beta`/`main`，不部署。
- 判定：**GO（代码侧发车）**；部署后 30 分钟 canary/背压为放量门，失败即回滚（见 §5/§6）。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| hostname 非 `hcss-ecs-47d5` | `30c7d39f4e5e`（12-hex 不单独作为沙箱证明） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work/colab-lab` 存在；`git rev-parse --is-inside-work-tree` → `true` | PASS |
| remote 经 `insteadOf` 指向 broker | 4 条 rewrite：GitHub HTTPS/SSH、CNB HTTPS/SSH；`origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；无匿名直连 github.com | PASS |
| 磁盘 | `df -h /work` → overlay 108G，可用 107G（2% used） | PASS |
| 凭据 | 全程 capability broker；日志/报告/提交不含任何凭据值 | PASS |

## 1. 基线（`ls-remote`，只读）

```text
$ git ls-remote origin refs/heads/beta refs/heads/main
f113a73fb19724f220e15481cc0b4558617a429e  refs/heads/beta
9af86124c9705bd07076aa38851394d3dedfccd3  refs/heads/main
```

- 待核 beta 头：`f113a73`；对照 main 头：`9af8612`。
- 以 `git fetch --depth=100 origin beta` 取得 beta 有界历史；未使用 `--unshallow`/`--no-filter`/`--find-object`，未做批量 blob 比对。
- 核验用树：`git archive origin/beta` → `/tmp/verify-beta`；main 基线树：`git archive 9af8612` → `/tmp/verify-main`（不在共享仓内跑改）。

## 2. beta 超前 / 独有清单

```text
$ git merge-base --is-ancestor 9af8612 origin/beta   # rc=0
$ git rev-list --count 9af8612..origin/beta          # 8
$ git rev-list --count origin/beta..9af8612          # 0
```

beta = main + 8 个提交，0 落后（无分叉，可 fast-forward 提升）：

```text
f113a73 docs(reports): merge-colab-batch2-20261221 (MERGE-COLAB-BATCH2-DONE)
6187205 Merge fix/colab-supply-thin2-20261221 into beta (no-ff; merge-colab-batch2)
0fbc52d fix(rotation): unblock supply thin top-up and register relay policy before create
25ea8f3 chore(checkpoint): start colab supply thin2 lane
1a6b887 Merge branch 'fix/colab-replenish-stagger-minserving-20261221' into beta
c8dfd4b fix(rotation): 低于 min_serving 时错峰不挡补位
aa5e176 docs: finalize dedup inventory (DONE marker, verified counts)
c7191b9 docs: dedup inventory checkpoint (hypotheses + family quantification)
```

合并结构：`f113a73^=6187205`；`6187205^1=1a6b887`、`^2=0fbc52d`（no-ff，7628 合 7611/supply-thin2）。净 diff `9af8612..f113a73`：10 文件，+1625/−8；代码面仅 `harness/rotation.py`、`harness/rotation_controller.py`、`tests/test_rotation.py`，其余为新增测试/冒烟/报告。beta 报告 marker 自核：`MERGE-COLAB-BATCH2-DONE`、`COLAB-SUPPLY-THIN2-DONE` 均在。

## 3. 独立验收

### 3.1 定向回归

```text
$ python3 -m pytest -q -p no:cacheprovider \
    tests/test_rotation.py tests/test_rotation_controller.py tests/test_colab_supply_thin2_20261221.py
337 passed, 8 subtests passed in 5.52s
TARGET_RC=0
```

### 3.2 修改模块真实冒烟（非仅 unit/build）

- 模块：`harness/rotation.py` + `harness/rotation_controller.py`（经 `tests/smoke_colab_supply_thin2_20261221.py` 真跑 `RotationController.tick()`、真 `mgr.create`、真写 relay 策略/账号状态/`StateStore`，并真调用 `supply_policy.evaluate_supply` shadow 出口；非 mock）。
- 确切命令：`PYTHONPATH=harness python3 tests/smoke_colab_supply_thin2_20261221.py`
- rc 原文：`SMOKE_RC=0`，首行 `SMOKE_OK`。
- 关键 stdout：`actions=["CreateLease"]`；`policy_seen_at_create={"colab-c": true}`；`policy={"backend":19004,"relay":18881}`；`pool_state={serviceable:2,min_serving:4,gap:2,stagger_wait_s:438.0,stagger_bypass:"below_min_serving",top_up:"warm"}`；`primary_cooldown_until=0.0`；`shadow_outlet={"consumed":false,"mode":"shadow",...}`。
- 判定：**PASS**（生产台数/30min canary 因不部署保持 UNKNOWN，不以本地冒烟替代）。

### 3.3 整树门（全量 pytest）

```text
$ python3 -m pytest -q -p no:cacheprovider --durations=20 -rf tests
25 failed, 2460 passed, 9 skipped, 4 warnings, 68 subtests passed in 2180.82s (0:36:20)
FULL_PYTEST_RC=1
```

同 25 个失败节点在 main 基线 `/tmp/verify-main@9af8612` 原样复现：

```text
$ python3 -m pytest -q -p no:cacheprovider <25 个 FAILED 节点>
25 failed in 2.64s
MAIN_SUBSET_RC=1
```

- 失败集合差：`comm -23 beta_failed main_failed` → **空**（无 beta 增量失败）。
- 失败集中在 `test_colab_auth`/`test_login_*`/`test_remote_runner`/`test_run_remote`（`mcp_server_colab_exec` 缺失）、`test_config`/`test_env_report`（HOME/宿主环境）、`test_okx_sweep_lifecycle`（文档路径）。皆为既有环境基线债务，非本批引入。
- 整树判定：**PASS（无 beta 增量失败；既有 25 项环境失败如实保留，不冒充全绿）**。限制：本机 Python 3.13，镜像为 `python:3.11-slim`，容器内结果标注 UNKNOWN。

### 3.4 部署形态 / entrypoint 真起

- `Dockerfile`：`ENTRYPOINT ["/usr/local/bin/entrypoint"]`；`CMD ["admin","--host","0.0.0.0","--port","8790"]`；`HEALTHCHECK` 探 `/api/session`；entrypoint 在 git 中为 `100755`。
- `docker/entrypoint.sh`：`bash -n` → rc=0；`cd /app` 后 `exec python3 -m harness "$@"`，零参数时补与 CMD 相同的默认值。
- 真起实测：临时把 `/app` 指向解出的 beta 树，隔离 `HOME`/state 并设置一次性本地口令后执行
  `docker/entrypoint.sh admin --host 127.0.0.1 --port 18790`；
  `curl -fsS http://127.0.0.1:18790/api/session` → `{"authenticated": false, "configured": true}`（CURL_RC=0），随后主动 kill（退出 143），并已删除 `/app` 链接。
- 未构建镜像（本沙箱无 docker）：镜像层仅按 Dockerfile 静态核对，标注为限制而非 PASS。

### 3.5 shadow 出口

`harness/supply_policy.py::evaluate_supply`：`enabled=False` 只写 shadow JSONL，返回 `{"mode":"shadow","consumed":False}`，不调用 `BudgetGate.admit`、不扣预算、不建租约；`enabled=True` 才 `admit(consume=True)` 并返回 `consumed=True`。出口 = `enabled` 开关 + JSONL 可回放对比（`replay_compare`）。测试：`tests/test_supply_policy.py` → `43 passed`（rc=0），含 `test_shadow_does_not_change_production_selection`、`test_live_mode_consumes_global_budget`。

### 3.6 回滚点

- `9af8612`（main 头，beta 祖先）：`9af8612..beta` = 8 个提交。
- `1a6b887`（本批合入前 beta 头，beta 祖先）：`1a6b887..beta` = 4 个提交。
- `6187205`（本批 no-ff 合并提交，beta 祖先）。
- 三点均可达；部署回滚可回前一镜像 tag 或 `git reset --hard 9af8612`（保留 vault/租约状态文件，不删卷）。

## 4. GO/HOLD 判定

**GO（代码侧发车）**。理由：beta 相对 main 仅超前 8、0 落后；独有提交全部可核；定向 337 passed；真实冒烟 rc=0 且 shadow `consumed=false`；整树无 beta 增量失败；entrypoint 真起并健康出口可用；回滚点可达。

**放量门（部署后，未过前不扩量）**：`relay colab agents` 数、min_serving 缺口、8/hr 预算、背压/canary 均为 **UNKNOWN**（本沙箱不可见生产），必须由部署方在 30 分钟窗口实测；失败即按 §3.6 回滚。

## 5. keeper 催主会话部署清单

1. 把 `beta@f113a73` 提升到 `main`（可 fast-forward；不要 force，不带无关分支），记录提升后 main 头。
2. 从提升后的 main 头重建 admin 镜像并打 `<7位短SHA>` tag；核对镜像内 `entrypoint`、`executor.yaml`、`kaggle/` 存在。
3. 部署 admin 容器（沿用 bridge/vault/租约卷）；**保留当前镜像 tag 作为回滚点**（不可用则回 `9af8612`/`1a6b887`）。
4. 部署后立即验：`/api/session` 200；`relay colab agents` 不再只有 2（目标 ≥ `min_serving=4`）；`supply-shadow.jsonl` 新行仍 `mode=shadow`；`last_plan.pool_state` 出现 `stagger_bypass=below_min_serving` 且缺口收敛；无重复 `relay_policy_register_failed`。
5. 30 分钟 canary：serviceable 台数、创建成功率、8/hr 预算、背压；达标后才扩量。
6. 任何一项不达标：回滚镜像/`main` 到 §3.6 的点，保留状态卷，登记 PLAN。
7. 不把本报告当作“已部署”证据：本 lane 只做了只读核验与分支推送。

## 6. 新问题与观察

- 产品/代码新问题：**无**（beta 未引入整树新失败，无新告警）。
- 既有债务（非本批新造）：整树 25 项环境基线失败（见 §3.3）；`mcp_server_colab_exec`/`rclone` 在本沙箱缺失；本机 Python 3.13 与镜像 3.11 不一致。
- 生产状态 `relay colab agents=2`、`容器 9af8612 未部署` 来自任务前提，本沙箱不可独立观察 → 记 **UNKNOWN**，不按 PASS。
- beta 报告中源支删除 HTTP 403 仍保留待清理窗口重试。
- 未发现需要 HOLD 的代码/树/入口/出口/回滚阻断项。

## 7. 全流程资源清单与 PLAN 欠账

| 资源/路径 | 用途 | 不存在/异常时怎么办 | 本次 |
|---|---|---|---|
| `/work/colab-lab` | 目标 git 仓（Gate0） | 缺失即 BLOCKED（lane_notify blocked + 零写停） | 存在，PASS |
| broker remote + `insteadOf` | fetch beta / push 本支 | 缺失先补 GitHub→broker rewrite；仍不通则 blocked 零写停 | 正常 |
| `/tmp/verify-beta` | beta 树验收（含整树/冒烟/entrypoint） | 可从 `git archive origin/beta` 重建 | 已建 |
| `/tmp/verify-main` | main 基线失败对比 | 可从 `git archive 9af8612` 重建 | 已建 |
| `/tmp/verify-home`、`/tmp/verify-state` | 隔离 admin 运行态/口令 | 缺失则 mkdir；不碰生产卷 | 已建 |
| `/app` 临时链接 | 让 entrypoint 的 `cd /app` 真跑 | 已存在则不覆盖；跑完删除 | 已创建并删除 |
| `fix/colab-beta-promote-check-20261221` | checkpoint/结算支 | 15 分钟内首推，之后每 30 分钟续推 | 已推 `0cc5bde`→`d79031c`→最终提交 |
| docker / 生产 relay / canary | 镜像构建与放量验收 | 本沙箱不可用 → 标注限制/UNKNOWN，不冒充 | UNKNOWN |

PLAN 欠账：
1. 部署 beta 提升后的 main 镜像，并完成 30 分钟 canary/背压验收（当前 UNKNOWN）。
2. 整树 25 项环境失败：对齐容器 Python 3.11 或修 `mcp_server_colab_exec`/HOME/`/content`/文档路径断言，避免长期红基线。
3. 源支 `fix/colab-supply-thin2-20261221` 删除遇 403，待清理窗口重试。
4. 部署后复核 `relay colab agents`、8/hr 预算与 shadow `consumed=false` 的出口行为。

`COLAB-BETA-PROMOTE-CHECK-DONE`
