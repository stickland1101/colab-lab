# Colab beta promote 核对与提升清单 · colab-lab · 2026-12-22

- Lane / 分支：`fix/colab-beta-promote-20261222`
- Marker：`COLAB-BETA-PROMOTE-20261222`
- 性质：隔离 clone 全量拓扑核对 + 提升前验收；只推本报告分支，**不直接推 `main`**，**不删备份分支**，不部署。
- 判定：**GO（整提 / fast-forward）**；源 `beta@d6f88f8`，目标 `main@9af8612`，无分叉、无文本冲突，`merge-tree` 结果树等于 `beta` 树。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| 非控制面主机且 `/work` 存在 | hostname `9bbb559ad697`；`/work` 存在且 `/work/colab-lab` 为 git 仓；控制面 workspace_info 的 `control_bash=true` 仅作环境信息，本执行端实际有 `/work` | PASS |
| 磁盘 | `/work` 与 `/tmp` 同 overlay，总量 108G、可用约 106G（> 20G 门限） | PASS |
| 凭据/远端 | `BRIDGE_CRED_*`、broker rewrite、`credential.helper=!cred-git-helper` 均在；拉取/推送经 broker 重写，未匿名直连 github.com 私仓 | PASS |
| 隔离 | 共享 `/work/colab-lab` 是浅克隆（存在 `.git/shallow`、`main=9af8612`），**未用于全量比对**；在专属目录 `/tmp/lane-colab-beta-promote-20261222-12220235-b17aec` 建全量 clone（`git rev-parse --is-shallow-repository=false`；未用 `--unshallow` / `--filter`），worktree 全部留在该 lane 内 | PASS |
| 日志/报告凭据 | 全程无 token/口令/身份信息写入；冒烟使用隔离 HOME 与临时一次性口令，日志未记录口令值 | PASS |

隔离目录：
- clone：`/tmp/lane-colab-beta-promote-20261222-12220235-b17aec/repo`
- 本报告分支 worktree：`.../wt-12220235-b17aec`（`fix/colab-beta-promote-20261222`，基于 `origin/main`）
- `beta` 只读验收 worktree：`.../wt-beta-12220235-b17aec`（detached at `origin/beta`）

## 1. 远端头与拓扑（`ls-remote` + 全量对象本地核对）

### 1.1 当前远端头

```text
$ git ls-remote --heads origin main beta ...
d6f88f8ef63c7cc921dcaa2fe63f6af290274d67	refs/heads/beta
9af86124c9705bd07076aa38851394d3dedfccd3	refs/heads/main
```

- `main = 9af86124c9705bd07076aa38851394d3dedfccd3`（`Merge pull request #16 from stickland1101/beta`）
- `beta = d6f88f8ef63c7cc921dcaa2fe63f6af290274d67`（`docs(reports): merge-colab-thin3b-20261222`）
- 任务给的旧哈希在当前历史中的关系（均已不是当前头）：
  - `859647e` = `Merge fix/cred-resign-refresh-main-20261218 (1f8e49c) into beta`（2026-12-18）：是当前 `main` 与 `beta` 的共同祖先。
  - `d61da98` = `Merge pull request #8 from stickland1101/fix/provision-degraded-3repo-20261218`（2026-12-18）：是当前 `main` 与 `beta` 的共同祖先。
  - 从 `d61da98` 到当前 `main`/`beta` 分别走了 288/300 个提交；从 `859647e` 分别走了 284/296 个提交。

### 1.2 祖先/分叉判定（本地全量，无懒取回）

```text
$ git merge-base --is-ancestor origin/main origin/beta
rc=0
$ git merge-base --is-ancestor origin/beta origin/main
rc=1
$ git rev-list --left-right --count origin/main...origin/beta
0	12
$ git merge-base origin/main origin/beta
9af86124c9705bd07076aa38851394d3dedfccd3
```

结论：`main` 是 `beta` 的祖先；`main` 独有 0、`beta` 独有 12；**无分叉**。

### 1.3 合并冲突预判

```text
$ git rev-parse origin/main^{tree} origin/beta^{tree}
7dd88d960c78e45d1ee6291fa793071309a13bb8
cc9f334993b8639878134f60d25ff30d33825015
$ git merge-tree --write-tree origin/main origin/beta
cc9f334993b8639878134f60d25ff30d33825015
rc=0
```

`merge-tree` 无冲突，结果树与 `origin/beta` 树完全一致（`cc9f334...`）；因此 `beta -> main` 可直接 fast-forward（或经 PR 以 fast-forward/merge 无冲突方式合入）。净差异 13 文件、+2132/−16，运行代码只改：
- `harness/rotation.py`（+44/−5；错峰放行 + thinning 归因字段）
- `harness/rotation_controller.py`（+164/−8；创建前 relay 策略注册、READY 清冷却、relay agents 分 group 归因）

其余 11 文件均为测试、冒烟和报告文档（详见 §2）。

## 2. `beta` 独有 12 提交逐项清单与价值判定

判定口径：当前拓扑允许整棵 `beta` fast-forward，故推荐 **整提**（12 项随 fast-forward 全部进入 `main`）；三选一结论如下（“整提”包含 merge 胶水与文档留档，文档/merge 项不单独 cherry-pick）。

| # | 提交 | 日期 | 主题/内容 | 触达文件（增删概览） | 价值判定 |
|---:|---|---|---|---|---|
| 1 | `c7191b9` | 12-21 | `docs: dedup inventory checkpoint (hypotheses + family quantification)` | `reports/dedup-inventory-20261221.md` 新增 296 行 | **整提**（文档留档，无运行风险；单独 cherry-pick 价值低） |
| 2 | `aa5e176` | 12-21 | `docs: finalize dedup inventory (DONE marker, verified counts)` | 同报告 11+/12- | **整提**（文档定稿；无运行风险） |
| 3 | `c8dfd4b` | 12-21 | `fix(rotation): 低于 min_serving 时错峰不挡补位` | `harness/rotation.py` 23 行；`tests/test_rotation.py` 115 行；新增错峰冒烟/报告 | **整提**（关键修复：低于 floor 先补缺口；达标后错峰语义不变，无新增估算帽） |
| 4 | `1a6b887` | 12-21 | Merge `fix/colab-replenish-stagger-minserving-20261221` into beta | merge 提交，带入 #3 及 #1/#2 文档 | **整提**（merge 胶水；fast-forward 自然保留，单独 cherry-pick 不适用） |
| 5 | `25ea8f3` | 12-21 | `chore(checkpoint): start colab supply thin2 lane` | `reports/colab-supply-thin2-20261221.md` 新增 25 行 | **整提**（checkpoint 文档；也是后续报告修改的父提交） |
| 6 | `0fbc52d` | 12-21 | `fix(rotation): unblock supply thin top-up and register relay policy before create` | `harness/rotation_controller.py` +140；`harness/rotation.py` 23 行（与 #3 同一错峰补丁）；新增薄供测试/冒烟 + `tests/test_rotation.py`；报告更新 | **整提**（关键修复：CreateLease 前写 relay 策略；READY 清持久化账号冷却；rotation.py 部分已由 #3 覆盖，合并后无重复） |
| 7 | `6187205` | 12-21 | Merge `fix/colab-supply-thin2-20261221` into beta（no-ff；merge-colab-batch2） | merge 提交，带入 #5/#6 及前三项代码/测试 | **整提**（merge 胶水；保留 no-ff 历史） |
| 8 | `f113a73` | 12-21 | `docs(reports): merge-colab-batch2-20261221 (MERGE-COLAB-BATCH2-DONE)` | `reports/merge-colab-batch2-20261221.md` 新增 171 行 | **整提**（合并验收留档） |
| 9 | `1f0fa1a` | 12-21 | `chore(checkpoint): start colab supply thin3 lane (Gate0 + beta baseline evidence)` | `reports/colab-supply-thin3-20261222.md` 新增 47 行 | **整提**（checkpoint 文档） |
| 10 | `85f6c28` | 12-21 | `fix(rotation): scope relay agents evidence per group; expose thinning attribution in pool_state` | `harness/rotation.py` +26；`harness/rotation_controller.py` +32；`tests/test_rotation.py` +33；`tests/test_rotation_proxy_target.py` +58；报告定稿 | **整提**（关键修复：relay agents 跨 group 串证改为按声明分组判定；`pool_state` 暴露 `accounts/unreachable/starting/starting_stalled/backoff_accounts` 归因字段） |
| 11 | `9dfecd4` | 12-21 | Merge `fix/colab-supply-thin3-20261222` into beta（no-ff；merge-colab-thin3b） | merge 提交，带入 #9/#10 | **整提**（merge 胶水；保留 no-ff 历史） |
| 12 | `d6f88f8` | 12-21 | `docs(reports): merge-colab-thin3b-20261222 (COLAB-MERGE-THIN3B-DONE)` | `reports/merge-colab-thin3b-20261222.md` 新增 172 行 | **整提**（合并验收留档） |

### 2.1 cherry-pick 备选实跑数据（仅预判，不替代整提）

在临时 worktree（基于 `origin/main`，测后已移除）实测：
- 逐个按 beta 顺序 cherry-pick 全部 9 个非 merge 提交 `c7191b9 aa5e176 c8dfd4b 25ea8f3 0fbc52d f113a73 1f0fa1a 85f6c28 d6f88f8`：**全部 rc=0**，最终树与 `origin/beta` 无 diff（equiv）。
- 若只 cherry-pick 三个代码提交 `c8dfd4b -> 0fbc52d -> 85f6c28`：`c8dfd4b` 干净；`0fbc52d` 在 `reports/colab-supply-thin2-20261221.md` 报 modify/delete（缺前置 #5 checkpoint；代码文件自动合并无冲突）；单独 `85f6c28` 在 `reports/colab-supply-thin3-20261222.md` 报 modify/delete（缺前置 #9 checkpoint）。
- 因此若必须 cherry-pick，需连前置文档/checkpoint 提交一起按序挑选；但当前 `main` 是 `beta` 祖先，**整提 fast-forward 更简单、零冲突、保留 merge 历史**。

## 3. `Kaggle shaping 1234619` 待合状态

```text
1234619fed8e63be41e74de9b91cb4c39f7cb051 docs(kaggle-stagger): shaping conflict report + marker KAGGLE-SHAPING-CONFLICT-DONE
merge-base --is-ancestor 1234619 origin/main -> YES
merge-base --is-ancestor 1234619 origin/beta -> YES
```

- 源支尖端 `1234619` 是 `84a345f`（`Merge fix/kaggle-shaping-conflict-20261218 (1234619) into beta`）的第二父，已于 2026-12-18 合入 `beta`；随后 `main` 经 PR #16 吸收 beta，所以当前 `main`/`beta` **均包含** `1234619` 与 `84a345f`。
- 同批/后续 shaping 修正 `9d4853c`（4h shaping push gap 4-of-5 rotation）与 `37f1910`（proactive reclaim 保持 online floor）也均为当前 `main`/`beta` 祖先。
- `ls-remote --heads origin '*shaping*' '*kaggle-shaping*'` 无匹配远端分支；当前无待合 shaping 分支，冲突已在旧合并时解除，**不构成本次提升的新增待合项**。

## 4. 登记面清单（逐项）

### 4.1 本 lane 交付/治理登记面

| 登记面 | 内容/位置 | 状态/备注 |
|---|---|---|
| 报告文件 | `reports/colab-beta-promote-20261222.md`（本文件） | 新增，随本 lane 分支提交 |
| 结算 marker | `COLAB-BETA-PROMOTE-20261222` | 本报告末尾单独一行 |
| 推送分支 | `fix/colab-beta-promote-20261222`（= `main` + 本报告提交，仅报告） | 只推本支；不直推 `main`；不删任何备份分支 |
| PR 元数据 | 源 `beta@d6f88f8` → 目标 `main@9af8612`；fast-forward、无冲突；说明 12 独有提交/验收命令 | 供 keeper 开/执行提升 PR |
| 远端受保护/备份分支 | `main`、`beta`、`colab-lab-backup-20261207`、`colab-lab-backup-20261207-local` 等 | 本 lane 未改、未删；推送后再次核对 `main`/`beta` 头未变 |

### 4.2 代码/运行可观测登记面（`beta` 已含、提升后生效）

| 登记面 | 具体字段/路径/事件 | 说明 |
|---|---|---|
| `rotation.json` 决策状态 | `last_plan.pool_state.stagger_bypass` / `stagger_bypass_detail`；既有 `serviceable/min_serving/gap/stagger_wait_s/top_up/top_up_blocked` | 低于 `min_serving` 放行时记录理由与缺口；随每 tick 落盘 |
| `rotation.json` thinning 归因 | `pool_state.accounts`、`unreachable`、`starting`、`starting_stalled`、`backoff_accounts` | 只读派生归因，不参与调度判定；部署后可直接回读 |
| 告警出口 | `rotation.json.alerts` 新告警 `relay_policy_register_failed`、`relay_policy_port_missing`；日志 `rotation relay policy ready backend=... port=...`、`rotation account cooldown cleared account=...` | 创建前策略失败拒绝拉起未注册租约；READY 清冷却留痕 |
| relay 策略文件 | `<relay_policy_dir>/<backend>.json`（`listen.backend`） | CreateLease 前写入；迁移 pending/verifying 期间由迁移状态机独占；未配置 `relay_policy_dir` 的离线/回放保持无副作用 |
| relay 证据输入 | `relay-status.json` 的 `groups[].backend_states[].name` 与 `groups[].agents` | 只对声明了该 backend 的 group 判“无 agents → 无执行端”；任一缺 agents 字段则未知，回落探活 |
| 账号状态存储 | scheduler `StateStore` 账号行 `cooldown_until` / `consecutive_failures` | ACTIVE+serving READY 时经 `scheduler.on_success` 清理；只更新已有账号 |
| Shadow 供给出口 | `supply_policy.evaluate_supply(enabled=False)` → `supply-shadow.jsonl`（`COLAB_SUPPLY_SHADOW_FILE` 可覆盖） | `mode=shadow`、`consumed=false`；不扣 8/hr、不建租约 |
| 代码级事件登记面 | `harness/sentinel.py:record_event` / `regime_event` | 仓库内唯一明确“登记面”提法；本次 beta 差异未改 sentinel，无新增事件；保留现状 |

### 4.3 已登记未解决/不因提升自动消失的 PLAN 欠账

1. 生产部署与 30 分钟验收仍 **UNKNOWN**：本 lane 不部署、看不到现网 `rotation.json`/`relay-status.json`/`account-backends.json`；提升后需由 keeper 部署并回读，`active>=4 AND relay>=4` 持续 30min 才 PASS。
2. `_pool_replace_dead` 对任意 STARTING pool 成员无 grace 挡补位（既有测试锁定语义，未改）。
3. 8/hr 创建限流对 floor 补位仍可能排队；限流后 `pool_state` 可能残留上一轮 `stagger_bypass`。
4. 手动映射端口冲突路径沿用旧契约：只告警 `port_conflict_manual`，不覆盖用户策略。
5. `read_relay_backend_states` 不携带 per-backend `agents`，相关分支为既有死代码；relay 真实 `groups[].agents` 是否齐全需部署后确认。
6. `effective_min_serving` 随启用账号数 N 截断、unreachable ACTIVE 占 holding 槽位等审计 A/B/C/D 边界保留。
7. 旧报告登记的环境基线债务（`mcp_server_colab_exec`/`rclone` 缺失、HOME/路径相关既有失败 25 项等）未因本提升改变；本 lane 仅跑定向回归与冒烟。

## 5. 验收命令与结果（2026-12-22，隔离 `beta` worktree）

### 5.1 定向回归

```bash
cd /tmp/lane-colab-beta-promote-20261222-12220235-b17aec/wt-beta-12220235-b17aec
TMPDIR=.../tmp PYTHONPATH=.:harness python3 -m pytest -q -p no:cacheprovider \
  tests/test_rotation.py tests/test_rotation_controller.py \
  tests/test_rotation_proxy_target.py tests/test_rotation_portfix.py \
  tests/test_colab_supply_thin2_20261221.py \
  tests/test_bringup_backoff_counted_20261220.py \
  tests/test_supply_policy.py tests/test_pool_scaleout_optimizations.py \
  tests/test_rotation_reachability.py tests/test_rotation_dual_lease.py \
  tests/test_rotation_executor_events.py tests/test_rotation_tiers.py \
  tests/test_scheduler.py
```

结果：`531 passed, 8 subtests passed in 16.93s`，`PYTEST_TARGET_RC=0`。

### 5.2 相关模块真实冒烟（非 mock）

```bash
PYTHONPATH=<wt>/harness:<wt>/tests python3 tests/smoke_colab_supply_thin2_20261221.py
PYTHONPATH=<wt>/harness:<wt>/tests python3 tests/smoke_replenish_stagger_minserving_20261221.py
PYTHONPATH=<wt>/harness:<wt>/tests python3 tests/smoke_bringup_backoff_counted_20261220.py
```

各自 rc 与关键输出：
- `smoke_colab_supply_thin2_20261221.py`：**rc=0**，首行 `SMOKE_OK`；真跑 `RotationController.tick()`/`mgr.create`，创建瞬间策略已存在（`policy_seen_at_create={"colab-c": true}`），`actions=["CreateLease"]`，`pool_state` 含 `serviceable=2/min_serving=4/gap=2/stagger_bypass="below_min_serving"`，`primary_cooldown_until=0.0`，shadow `consumed=false`。
- `smoke_replenish_stagger_minserving_20261221.py`：**rc=0**，首行 `SMOKE_OK`；`2/4` 时放行（`stagger_bypass_detail` 缺口 2）且 `actions` 补位；`4/4` 时仍按错峰等待（`top_up_blocked="stagger"`）；全冷却场景如实报告。
- `smoke_bringup_backoff_counted_20261220.py`：**rc=0**，首行 `SMOKE_OK`；退避计数截断、冷却/创建动作与 `pool_state` 边界符合预期。

### 5.3 admin entrypoint 真起 + `/api/session` 关键路径

在隔离 HOME/config/state 下，将 `docker/entrypoint.sh` 的 `/app` 指到隔离 beta 树，设置一次性本地口令后执行 `entrypoint admin --host 127.0.0.1 --port 18765`：
- 进程正常启动，未提前退出；
- `GET /api/session` → HTTP **200**，正文 `{"authenticated": false, "configured": true}`；
- `GET /` → HTTP **200**；
- 主动 kill（退出 143），清理临时会话输出；日志无凭据值。
- 判定：**PASS**（本地真实启动；未构建/部署生产镜像，镜像层与线上状态仍 UNKNOWN）。

### 5.4 未重跑项（如实限制）

- 本次未重跑约 36 分钟的整树 pytest（前次 promote-check 已有整树基线 25 项环境失败/无 beta 增量失败）；本 lane 以 531 项定向回归 + 3 条真实冒烟 + entrypoint 真起作为提升前门。
- 线上 relay 台数、租约/rotation 状态、30min canary 本执行端不可见 → **UNKNOWN**，不写成 PASS。

## 6. 可直接用于 PR 的清单

- **源分支**：`beta`
- **源头**：`d6f88f8ef63c7cc921dcaa2fe63f6af290274d67`
- **目标分支**：`main`
- **目标头**：`9af86124c9705bd07076aa38851394d3dedfccd3`
- **关系**：`main` 是 `beta` 祖先；`main..beta = 12` 提交，`beta..main = 0`；无分叉。
- **冲突预判**：无冲突；`git merge-tree --write-tree origin/main origin/beta` rc=0，结果树 `cc9f334993b8639878134f60d25ff30d33825015` == `beta` 树；应 fast-forward（不要 force）。
- **净改动**：13 文件，+2132/−16；运行代码仅 `harness/rotation.py`、`harness/rotation_controller.py`，其余为测试/冒烟/报告。
- **PR 标题建议**：`Promote beta to main: colab supply thin2/thin3 rotation fixes (12 commits)`
- **PR 验收摘要**：`main` 祖先核对通过（0/12）；`merge-tree` 无冲突且树等于 beta；定向 531 passed + 3 条真实冒烟 rc=0 + entrypoint `/api/session` 200；`1234619` shaping 已在 main/beta 均包含，无待合 shaping 分支。
- **合并后动作（keeper）**：按既有部署流程重建/重启 admin 镜像并保留回滚点；30min 现网验收回读 `pool_state`/relay agents；不要用本报告替代部署验收。
- **回滚点**：`9af8612`（当前 main），`f113a73`（thin3 前 beta 头），`d6f88f8`（当前 beta）。

## 7. 全流程资源与安全护栏

| 资源/路径 | 用途 | 缺失/异常时 | 本次 |
|---|---|---|---|
| `/work/colab-lab` | Gate0 目标仓 | 缺失/控制面主机即 BLOCKED 零写 | 存在，PASS |
| 全量隔离 clone `.../repo` | 本地全量拓扑/merge-tree/cherry-pick 预判 | 共享仓浅克隆不用于全量核对 | 已建，未懒取回 |
| `.../wt-12220235-b17aec` | 报告分支 `fix/colab-beta-promote-20261222` | 仅提交本报告 | 已建 |
| `.../wt-beta-12220235-b17aec` | `beta@d6f88f8` 只读验收 | 定向回归/冒烟/entrypoint | 已建 |
| broker rewrite | 拉取/推送 | 失败则 blocked 零写停 | 正常，仅推报告分支 |
| 生产 relay/rotation/30min canary | 上线验收 | 本执行端不可见 → UNKNOWN | 留待部署后 |

护栏：未直推 `main`；未 force push；未删任何分支（含备份支）；未写共享 `/work/colab-lab`；未触碰生产卷/服务；报告与提交不含任何凭据/口令。

`COLAB-BETA-PROMOTE-20261222`
