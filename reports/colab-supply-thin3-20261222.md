# Colab 供台变薄核查 thin3：supply / bringup / backoff 现状与卡点（2026-12-22）

- Lane：`fix/colab-supply-thin3-20261222`
- Marker：`COLAB-SUPPLY-THIN3-DONE`
- Repo：`colab-lab`
- 工作区：`/work/colab-lab-thin3`（`git worktree`，从 `origin/beta` 切出）
- 会话临时：`/tmp/thin3-smoke-*.out`（仅本机日志，不入提交）
- 基线：`beta` = `f113a73fb19724f220e15481cc0b4558617a429e`（`git ls-remote` 实核；任务给的 promote-check GO 头）
- 部署：**未部署**。只推本分支；不合 beta/main。生产台数与部署 revision 仍是 **UNKNOWN**（见 §6）。

## 0. Gate0（正面核）

| 条件 | 实际值 | 结论 |
| --- | --- | --- |
| 主机名不是控制面 `hcss-ecs-47d5` | `ba6b8d04279a`（12 位 hex 不单独当沙箱证明，其余条件同时正面核） | 通过 |
| `/work` 存在 | 存在（`colab-lab`/`newapi`/`okx`/`one-agent`/`codexacp`） | 通过 |
| 目标仓是 git 仓 | `/work/colab-lab` 是 git 仓（HEAD `9af8612` main） | 通过 |
| remote 经 insteadOf 指向 broker | `url.https://code.stickland.top/.../github/.insteadOf https://github.com/`；`origin` = broker 上的 `stickland1101/colab-lab.git` | 通过 |
| 磁盘充足 | `df -h /work`：108G，107G avail（2% used） | 通过 |

## 1. 现状：beta f113a73 里到底有什么

`beta` 相对 `main` 只多 thin2（`0fbc52d`）与 7496（`c8dfd4b`），没有别的供台改动：

```
$ git log --oneline -6 origin/beta
f113a73 docs(reports): merge-colab-batch2-20261221 (MERGE-COLAB-BATCH2-DONE)
6187205 Merge fix/colab-supply-thin2-20261221 into beta (no-ff; merge-colab-batch2)
0fbc52d fix(rotation): unblock supply thin top-up and register relay policy before create
25ea8f3 chore(checkpoint): start colab supply thin2 lane
1a6b887 Merge branch 'fix/colab-replenish-stagger-minserving-20261221' into beta
c8dfd4b fix(rotation): 低于 min_serving 时错峰不挡补位

$ git diff --stat origin/main..origin/beta -- harness/rotation.py harness/rotation_controller.py harness/supply_policy.py harness/scheduler.py
 harness/rotation.py            |  23 +++++--
 harness/rotation_controller.py | 140 +++++++++++++++++++++++++++++++++++++++++
 2 files changed, 158 insertions(+), 5 deletions(-)
```

- `main`（9af8612）**不含** 7496 与 thin2；`beta`（f113a73）含。
- promote-check GO 是对 beta 内容说的；**是否部署到线上镜像仍是 UNKNOWN**：本执行端看不到线上镜像 revision、`relay-status.json`、租约/rotation 状态文件。`docs/DEPLOY.md` 的口径是代码合并后还要重建/重启容器才算部署（由 keeper 做）。
- 结论：**P0 修复在发布线 beta 上齐全，缺的是部署，不是代码**。

## 2. supply / bringup / backoff 代码路径（只读，rg 定位后小段读）

| 机制 | 位置 | 现状 |
| --- | --- | --- |
| min_serving 推导 | `harness/rotation.py:621` `derive_min_serving` | N≤3→2；N≥4→ceil(N/2)；上限 N-1。**N 变小本身会让下限变低**，台数变薄不必然是补位失效 |
| 生效下限/上限 | `harness/rotation.py:649` `effective_min_serving` / `max_serving` | 显式覆盖仍受 N-1 约束 |
| 可服务口径 | `harness/rotation.py:888` `serviceable_leases` | 只算 `status=ACTIVE` 且可达；`STARTING` 不算；`unreachable` 按 backend 名剔除 |
| 常驻补位 | `harness/rotation.py:1985` `_capacity_actions` | 低于 floor 立即补；错峰只在达标后生效（7496）；fresh STARTING 仍短暂挡并行（既有回放校准） |
| pool 失联补位 | `harness/rotation.py:2486` `_pool_replace_dead` | 任意 pool 成员 STARTING 时不重复补（无 grace 区分，见 §8） |
| 全局创建熔断 | `harness/rotation.py:1763` `_apply_create_rate_limit` | 8/hr 只约束 warm/pool，active 接班永远放行；超限丢动作并告警 |
| supply 预算门 | `harness/supply_policy.py:294` `BudgetGate.admit` | 分档周限 + 日启动 + 24h 时长；全局 8/hr **排队不丢**（`release_queued` 下一窗口放行） |
| bring-up 退避 | `harness/rotation_controller.py:2653` `_update_bringup_backoff` | bring-up 指数退避 1m→15m 与死亡短冷却 120s 两套分离；READY 清两套并清持久化账号冷却；短命计数只在存活 ≥1800s 清零 |
| relay 证据 | `harness/rotation_controller.py:594` `read_relay_target_evidence` | `backend_states` + `group.agents` → `connected` 三态；文件缺失/过期/坏 → None（fail-safe） |
| 后继分发门 | `harness/rotation_controller.py:5235` `_successor_dispatch_gate` | staging 就绪且 `_backend_executor_verdict` 不为 False 才切 target/停旧租约 |
| relay 策略下发 | `harness/rotation_controller.py:2253` `_ensure_policy_before_create` | thin2 起在 `manager.create` 前写 `listen.backend`（primary 迁移期由迁移状态机独占） |

## 3. 本轮小修

### 3.1 relay agents 证据跨 group 串证（行为修复）

`read_relay_target_evidence` 用**全局**的 `has_backend_agents`：只要任意 group 有 `agents` 列表，另一个**根本没给 agents 字段**的 group 里的 backend 就被判 `connected=False`。多 group（colab relay 18881 / kaggle relay 18882 各一个）时这就是“健康的台被判死”：

```
$ PYTHONPATH=harness python3 - <<'PY'   # 修复前实测
... groups: [18881 agents=[{backend: colab-a}], 18882 无 agents 字段]
{'colab-a': True, 'kaggle-x': False}    # kaggle-x 没有任何 agents 证据却被判 False
```

`connected=False` 会经 `_backend_executor_verdict` 让 `_successor_dispatch_gate` 判 `successor_unreachable`，后继不接管 → 旧 active 死后台数直接少一台（正是 4→3 的形状）。修复：否定判断只落在“声明了该 backend 的每个 group 都给了 agents 列表、且都没有它”时；任一 group 缺 agents 字段就是未知（None，回落到 `/v1/health` 探活）。单 group 行为逐字不变。

先失败夹具：`tests/test_rotation_proxy_target.py::TargetSelectionTest::test_agents_evidence_does_not_leak_across_groups`

```
修复前：AssertionError: False is not None : 没有 agents 证据的 group 不能因别组 agents 被判 False
修复后：5 passed in 0.94s
```

修复后同一真实接口调用：

```
$ PYTHONPATH=harness python3 ... read_relay_target_evidence(真实 relay-status 文件)
{'colab-a': True, 'kaggle-x': None}
```

### 3.2 `last_plan.pool_state` 增加台数归因输入（可观测性）

`harness/rotation.py:_capacity_actions` 的 pool_state 新增（只读派生，不参与任何调度判定）：

| 字段 | 含义 | 为什么 |
| --- | --- | --- |
| `accounts` | 启用账号数 N | floor/max_serving 的推导输入；N 掉下来本身就是“变薄”，与补位失效要分开 |
| `unreachable` | ACTIVE 但被可达性剔除的租约数 | 正是 relay agents / 探活掉线的口径；与“租约没了”区分 |
| `starting` / `starting_stalled` | bring-up 中 / 超过 `bringup_grace_s` 的租约数 | 补台卡住 vs 补台在路上的区分 |
| `backoff_accounts` | 仍在 bring-up/死亡/短认领退避里的账号数 | 退避饱和时 `pick_account` 无号可选，只看 `min_serving_unmet` 查不到原因 |

`unreachable` 复用 `serviceable_leases` 单一真相源（`len(serviceable_leases(live)) - len(serviceable_leases(live, unreachable))`），没有复制筛选逻辑。

回归夹具：`tests/test_rotation.py::MinServingPlanTest::test_pool_state_exposes_thinning_attribution`

## 4. 测试与真冒烟（确切命令 + rc 原文）

定向回归：

```
$ PYTHONPATH=harness python3 -m pytest \
    tests/test_rotation.py tests/test_rotation_controller.py \
    tests/test_rotation_proxy_target.py tests/test_rotation_portfix.py \
    tests/test_colab_supply_thin2_20261221.py tests/test_bringup_backoff_counted_20261220.py \
    tests/test_supply_policy.py tests/test_pool_scaleout_optimizations.py -q
430 passed, 8 subtests passed in 16.20s
```

更宽的 rotation/supply/lease/sched 选择：

```
$ PYTHONPATH=.:harness python3 -m pytest tests/ -q -k 'rotation or supply or bringup or backoff or pool or lease or sched'
2 failed, 1323 passed, 2 skipped, 1169 deselected, 39 subtests passed in 151.38s
# 2 个失败是既有环境缺口，与本轮无关：
#   tests/test_remote_runner.py::RunCodeTest::{test_success_releases,test_execute_failure_still_releases}
#   ModuleNotFoundError: No module named 'mcp_server_colab_exec'
```

真冒烟（模块：`tests/smoke_colab_supply_thin2_20261221.py`；真启动 `RotationController.tick()` enabled、真实写 relay 策略文件/状态文件/`StateStore`、调用 `supply_policy.evaluate_supply` 影子出口）：

```
$ PYTHONPATH=harness python3 tests/smoke_colab_supply_thin2_20261221.py
SMOKE_OK
SMOKE_RC=0
```

stdout 关键实测（含本轮新增字段）：

```
"actions": ["CreateLease"],
"plan_reason": "healthy, remaining=21600s + min_serving unmet 2/4（缺口 2）, warm 创建中，错峰放行（低于 min_serving 先补缺口）",
"policy": {"backend": 19004, "relay": 18881}, "policy_seen_at_create": {"colab-c": true},
"pool_state": {"accounts": 8, "backoff_accounts": 0, "gap": 2, "max_serving": 7,
  "min_serving": 4, "serviceable": 2, "stagger_bypass": "below_min_serving",
  "stagger_wait_s": 438.0, "starting": 0, "starting_stalled": 0,
  "top_up": "warm", "top_up_blocked": null, "unreachable": 0, ...},
"primary_cooldown_until": 0.0,
"shadow_outlet": {"consumed": false, "mode": "shadow", ...}
```

## 5. 假设表（相对 thin-verify H1–H6 的增量）

| # | 假设 | 本轮证据 | 状态 |
| --- | --- | --- | --- |
| H1 | 7496 未部署，低于 floor 仍被错峰挡住 | beta 含 `c8dfd4b`；main 不含；线上 revision 不可见 | **代码已修**；部署 UNKNOWN |
| H2 | 可用账号 N 变小，floor 自动从 4 降到 3 | `derive_min_serving` N=6→3；本轮把 N 写进 `pool_state.accounts`，部署后可直接回读 | 代码可观测；线上 N UNKNOWN |
| H3 | bringup_backoff 饱和，剩余账号全被排除 | 退避两套分离、逐账号生效；本轮把 `backoff_accounts` 写进 pool_state | 线上明细 UNKNOWN |
| H4 | fresh STARTING / 并行上限压住第二台 | `_capacity_actions` 对 fresh STARTING 仍挡（既有回放校准锁定） | 既有行为，未改 |
| H5 | STARTING 不注册（策略未下发/端口未监听） | thin2 已在 create 前注册；smoke 断言 create 瞬间策略文件存在 | 代码已修；线上 UNKNOWN |
| H6 | relay agents 口径与 backend 数不同，台数被低估 | **本轮实证**：多 group 时 agents 证据跨组串证，健康 backend 被判 False；已修 | **已修**（单 group 口径不变） |

## 6. 部署缺口（UNKNOWN，不洗成 PASS）

- 已确认：修复都在 `beta f113a73`；`main 9af8612` 没有；任务给的 7652 promote-check 是 GO。
- UNKNOWN：线上镜像实际 revision、`relay-status.json` 的 colab agents 数、租约/rotation 状态、`account-backends.json` 映射。本执行端没有这些文件。
- 因此“relay colab agents 4→3 是否已恢复”**不能**由本地测试替代；部署后需在现网回读 `last_plan.pool_state`（`serviceable/min_serving/gap/accounts/unreachable/starting_stalled/backoff_accounts`）与 relay agents，`active>=4 AND relay>=4` 持续 30min 才算 PASS。
- kaggle/常驻归 keeper；本 lane 不动。

## 7. 全流程节（资源 / 不存在怎么办 / 欠账）

| 资源 | 用途 | 缺失/异常时 |
| --- | --- | --- |
| `/work/colab-lab-thin3` | 本 lane 隔离 worktree | 缺失则从 `origin/beta` 重新 `git worktree add`；不碰共享 checkout |
| `origin/beta`/`origin/main` 引用 | 基线与祖先核对 | 引用过期/缺失时 `git fetch origin <branch>:refs/remotes/...` 重新实核（本轮已做） |
| `harness/rotation.py` / `harness/rotation_controller.py` | 供台/relay 证据 | 若被回退：`test_rotation.py::...thinning_attribution`、`test_rotation_proxy_target.py::...does_not_leak_across_groups` 先失败 |
| `/tmp/thin3-smoke-*.out` | 冒烟日志 | 不存在则重跑冒烟命令；日志不入提交 |
| 线上 `relay-status.json` / `rotation.json` / 租约状态 | 现网台数核验 | 本执行端不可见 → 保持 UNKNOWN，不伪造；部署后在控制面回读 |

**欠账进 PLAN**：
1. keeper 部署 beta f113a73（promote-check GO），部署后跑 30min 台数验收并回读新 pool_state 字段。
2. `_pool_replace_dead` 对任意 STARTING pool 成员无 grace 挡补位（`_capacity_actions` 已区分 stalled/fresh）：本轮不盲改被既有测试锁定的语义，登记待校准。
3. `_apply_create_rate_limit` 在低于 min_serving 时仍会丢掉 warm/pool 补位动作（8/hr 是硬预算，改它需要 keeper 决策）；pool_state 里限流后可能残留上一轮的 `stagger_bypass`。
4. 手动映射端口冲突路径仍只告警不写策略（既有契约）。
5. `read_relay_backend_states` 不携带 per-backend `agents` 字段，`read_relay_target_evidence` 里读 `state.get("agents")` 的分支实际是死代码（本轮未动）。
6. 本分支只推 `fix/colab-supply-thin3-20261222`，合并归 keeper 队列。

## 8. 新问题

- relay-status 的 `group.agents` 在真实部署里是否每个 group 都有，本执行端无法确认；修复把“缺 agents 字段”判为未知（回落到探活），最坏只是多探活一次，不会把健康台判死。
- `tests/test_remote_runner.py` 两个用例因环境缺 `mcp_server_colab_exec` 失败（既有，与本轮无关）。
- 12 位 hex 主机名本身不构成沙箱证明；本报告只把它作为 Gate0 的一项，其余条件正面核过。

## 9. 护栏

只推 `fix/colab-supply-thin3-20261222`；未合 beta/main；未部署/重启；未触碰其他 merge-queue 条目；未用 `--no-filter`/`--unshallow`/`--find-object`/批量 blob 比对；未匿名直连 github.com 私仓；凭据只走 capability broker，日志/报告/提交不含任何凭据值。

`COLAB-SUPPLY-THIN3-DONE`
