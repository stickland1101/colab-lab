# Colab 供台变薄核验：7496 祖先/独有 + replenish/bringup_backoff/min_serving 部署缺口（2026-12-21）

- Lane：`fix/colab-supply-thin-verify-20261221`
- Marker：`COLAB-SUPPLY-THIN-VERIFY-DONE`
- Repo：`colab-lab`
- 隔离目录：`/work/colab-lab-supply-thin-1803-r2`
- 会话临时：`/tmp/lane-supply-thin-1803/`
- 基线：`beta` = `1a6b887d2c50af8bf39800a87bc9176b0a876fae`，`main` = `9af86124c9705bd07076aa38851394d3dedfccd3`（`git ls-remote` 实核）
- 部署：**未部署**。只推本分支；合并归 keeper 队列。
- 凭据：capability broker；凭据值不进日志/报告/提交。

## 0. Gate0

| 条件 | 实际值 | 结论 |
| --- | --- | --- |
| 主机名不是控制面 `hcss-ecs-47d5` | `075ed08acbca`（12 位 hex 不单独当沙箱证明，其余条件同时正面核） | 通过 |
| `/work` 存在 | 存在 | 通过 |
| 目标仓是 git 仓 | `/work/colab-lab` 是 git 仓（HEAD `9af8612` main） | 通过 |
| remote 经 insteadOf 指向 broker | `https://github.com/` → `https://code.stickland.top/.../github/`；`origin=https://code.stickland.top/.../colab-lab.git` | 通过 |
| 磁盘充足 | `df -h /work`：108G，97G avail（11%） | 通过 |

## 1. ls-remote 头与 7496 祖先/独有

远端实核：

```
$ git ls-remote origin refs/heads/beta refs/heads/main
1a6b887d2c50af8bf39800a87bc9176b0a876fae	refs/heads/beta
9af86124c9705bd07076aa38851394d3dedfccd3	refs/heads/main
```

`7496` 在远端没有同名分支；`git ls-remote origin | grep -Ei '7496|replenish|stagger'` 无匹配（rc=1）。按其结算记录（replenish 冒烟 rc0、已合 beta）与 beta 合并历史，对应的是：

- 合并提交 `1a6b887`（`Merge branch 'fix/colab-replenish-stagger-minserving-20261221' into beta`），父：`aa5e176` + `c8dfd4b`；
- 代码提交 `c8dfd4b`（`fix(rotation): 低于 min_serving 时错峰不挡补位`）。

祖先/独有实核：

```
$ git merge-base --is-ancestor c8dfd4b origin/beta ; echo rc=$?
rc=0
$ git merge-base --is-ancestor c8dfd4b origin/main ; echo rc=$?
rc=1
$ git log --oneline origin/main..c8dfd4b
c8dfd4b fix(rotation): 低于 min_serving 时错峰不挡补位
$ git show --stat --oneline c8dfd4b
 harness/rotation.py                                |  23 ++-
 reports/replenish-stagger-minserving-20261221.md   | 160 ++++++
 tests/smoke_replenish_stagger_minserving_20261221.py| 146 ++++++
 tests/test_rotation.py                             | 115 +++-
```

结论：`c8dfd4b` **已在 beta、不在 main**；相对 main 的独有代码提交只有这一个。重跑 7496 冒烟：

```
$ python3 tests/smoke_replenish_stagger_minserving_20261221.py
SMOKE_OK
... "2of4_pool_state": {"gap": 2, "min_serving": 4, "serviceable": 2,
    "stagger_bypass": "below_min_serving", ... "top_up": "warm", ...}
rc=0
```

## 2. 代码路径（只读，rg 定位后小段读）

| 机制 | 位置 | 行为 |
| --- | --- | --- |
| min_serving 推导 | `harness/rotation.py:621` `derive_min_serving` | N=8 → 4；N=6 → 3；N≤3 → 2。**台数变薄也可能是 N 变小**，不一定是补位失效。 |
| 可服务口径 | `harness/rotation.py:888` `serviceable_leases` | 只算 `status=ACTIVE` 且可达；`STARTING` 不算。 |
| 常驻补位 | `harness/rotation.py:1985` `_capacity_actions` | active 仍 STARTING 且未过 grace → 直接 return；有 fresh STARTING → `bringup_blocked`；`warm_valid` 只排除 stalled。 |
| 错峰 | `harness/rotation.py:1941` `_warm_stagger_remaining` | 达标后才等待；低于 floor 的放行是 7496 修的。 |
| bring-up 退避 | `harness/rotation_controller.py:2517` `_update_bringup_backoff` | 逐账号指数退避（1m→…→15m）；无全局锁，但退避账号会被 `pick_account` 排除；若剩余账号全在退避，只能报 `min_serving_unmet`，不会补位。 |
| relay 证据 | `harness/rotation_controller.py:599` `read_relay_target_evidence` | 从 `relay-status.json` 的 `backend_states/agents` 得 `connected` 三态；缺失/过期=None。 |
| relay 策略下发 | `harness/rotation_controller.py:2209` `_ensure_relay_policy` | 只在端口对账/迁移验证时下发；新租约创建路径不直接下发，依赖 keepalive 的 `relay_policy.reconcile`。 |

## 3. 部署缺口

`main..beta` 在三个相关文件上的差异只有 7496：

```
$ git log --oneline origin/main..origin/beta -- harness/rotation.py harness/rotation_controller.py harness/supply_policy.py
c8dfd4b fix(rotation): 低于 min_serving 时错峰不挡补位

$ git diff --stat origin/main..origin/beta -- harness/rotation.py harness/rotation_controller.py harness/supply_policy.py
 harness/rotation.py | 23 ++++++++++++++++++-----
 1 file changed, 18 insertions(+), 5 deletions(-)
```

`/work/colab-lab` 当前 HEAD 是 `main 9af8612`，即**不含** 7496。`docs/DEPLOY.md:227` 明确“代码合并后才算部署完成”，部署是 admin 容器镜像重建/重启。本执行端看不到线上镜像 revision（无 relay-status、无租约/rotation 状态文件），所以：

- **已确认**：修复只在 beta，main/当前控制面工作区没有；若线上跟 main，则确定未部署。
- **UNKNOWN**：线上实际镜像 revision。不能把“已合 beta”洗成“已部署”。

## 4. 验收脚本（先失败；UNKNOWN 不洗白）

新增 `tests/acceptance_supply_thin_20261221.py`：

- `--relay-status`：真 `relay-status.json`，复用 `read_relay_target_evidence`；colab 连接数 <4 → FAIL；`connected=None` → UNKNOWN。
- `--relay-summary`：只有台数汇总时（keeper 快照）；colab<4 → FAIL，并标注“持续=UNKNOWN 但已违约”。
- `--leases`：`status=starting` 且超过 `--bringup-grace`（默认 120s）仍不在 relay agents → FAIL；没有租约状态 → UNKNOWN。
- `--repo/--deployed-rev`：部署 revision 是否含 `c8dfd4b`；不含 → FAIL，未给 revision → UNKNOWN。
- `--self-test`：内置 7 个夹具（thin-c3、registered-starting、unregistered-starting、no-lease-state、missing-relay、connected-none、c3-persistent）。
- 退出码：0=PASS，1=FAIL，2=UNKNOWN；整体取最坏。

真跑原文：

```
$ python3 tests/acceptance_supply_thin_20261221.py --self-test
... thin-c3: ok rc=1 ... registered-starting: ok rc=0 ... unregistered-starting: ok rc=1 ...
SELF_TEST_OK
self_test_rc=0

$ python3 tests/acceptance_supply_thin_20261221.py --relay-summary '{"colab":3,"kaggle":3,"resident":1}' --label 'keeper 18:06'
label: keeper 18:06
CHECK relay-summary FAIL    colab<4 已发生（持续跨度 0s；持续=UNKNOWN 但已违约）
CHECK starting      UNKNOWN 没有租约状态，无法排除 starting 不注册
OVERALL FAIL
rc=1

$ python3 tests/acceptance_supply_thin_20261221.py --relay-status /tmp/lane-supply-thin-1803/does-not-exist.json
CHECK relay         UNKNOWN relay 证据缺失/过期/不可解析，不能判台数
CHECK starting      UNKNOWN 没有租约状态，无法排除 starting 不注册
OVERALL UNKNOWN
rc=2

$ python3 tests/acceptance_supply_thin_20261221.py --repo /work/colab-lab --deployed-rev 9af8612
CHECK starting      UNKNOWN 没有租约状态，无法排除 starting 不注册
CHECK deploy        FAIL    9af8612 不含 7496 修复 c8dfd4b（部署缺口）
OVERALL FAIL
rc=1
```

（`--deployed-rev 1a6b887` 的 deploy 检查为 PASS，但 starting 仍 UNKNOWN，整体 UNKNOWN rc=2，不会洗成 PASS。）

## 5. 假设表 + probe 证据

| # | 假设 | 代码/数据证据 | 状态 | 需要的 probe |
| --- | --- | --- | --- | --- |
| H1 | 7496 未部署，低于 floor 时仍被错峰挡住 | `c8dfd4b` beta-only；main 无；任务给 17:33→5、17:48→4、18:06→3 | **部署缺口已确认**（线上 revision UNKNOWN） | 线上镜像 revision + `last_plan.pool_state.stagger_bypass` |
| H2 | 可用账号 N 变小，floor 自动从 4 降到 3 | `derive_min_serving`：N=6→3；relay colab=3 恰好等于 N=6 的 floor | UNKNOWN | `rotation.json` 启用账号数、`account-backends.json` 映射数 |
| H3 | bringup_backoff 饱和，剩余账号全被排除 | 逐账号退避最长 900s；全退避时只报 `min_serving_unmet` 不创建 | UNKNOWN | rotation 状态 `bringup_backoff` 每账号剩余秒数 + eligibility 日志 |
| H4 | fresh STARTING 串行/并行上限压住第二台 | `_capacity_actions`：active STARTING 早退；`bringup_blocked=fresh_starting`；`max_parallel_bringups` | UNKNOWN | 租约列表 status/started/account + `max_parallel_bringups` |
| H5 | STARTING 租约不注册（策略未下发/端口未监听） | `_ensure_relay_policy` 不在建租约主路径；keepalive reconcile 是外部路径 | UNKNOWN | relay-status 对应 backend `listen/connected` + 策略目录文件 + 端口探活 |
| H6 | relay agents 口径与 backend 数不同，台数被低估 | 验收按“connected colab backend”取保守下界，group.agents 可能有多个 agent | UNKNOWN | 原始 `groups[].agents` 列表 |

本次没有改生产代码：H1 的处置是 keeper 合并/部署；H2–H6 缺少线上租约/relay 状态，任何单机制改动都只能靠猜，先交验收脚本与 probe 口径。

## 6. 测试

```
$ python3 -m pytest tests/test_rotation.py -q -k 'Stagger or backoff or min_serving or capacity'
21 passed, 92 deselected, 2 subtests passed in 0.35s
pytest_rc=0

$ python3 -m pytest tests/test_bringup_backoff_counted_20261220.py -q
5 passed in 0.90s
pytest_rc=0

$ python3 -m pytest tests/test_rotation_controller.py -q -k 'capacity or relay or min_serving or backoff'
72 passed, 149 deselected in 15.26s
pytest_rc=0
```

## 7. 全流程节（资源 / 不存在怎么办 / 欠账）

- 碰的资源：`/work/colab-lab-supply-thin-1803-r2`（隔离 worktree）、`/tmp/lane-supply-thin-1803/`（会话临时）、本分支、`tests/acceptance_supply_thin_20261221.py`、本报告、lane inbox 通知。
- 不存在/丢失时：
  - 原隔离目录 `/work/colab-lab-supply-thin-1803` 在会话迁移后只剩 `.bridge-preserve`（不是 git 仓）→ 不删除他人保留物，改在带唯一后缀的 `-r2` 重建；分支从 `origin/beta` 重切，未强 apply 旧 patch。
  - `/tmp/lane-supply-thin-1803/` 迁移后不存在 → 重建（仅临时日志，不入提交）。
  - `origin/beta` 引用一度丢失 → 重新 `git fetch origin beta:refs/remotes/origin/beta` 实核。
  - 本执行端没有 `relay-status.json`、租约文件、rotation 状态 → 验收脚本把这些如实判 UNKNOWN，不伪造。
  - 凭据：全程走 broker，日志/报告/提交不含凭据值。
- 欠账（入 PLAN）：① keeper 合并 7496 到发布线并部署，部署后跑本验收直至 `relay>=4` 持续 30min；② 收 H2–H6 的 probe（账号数、backoff 明细、starting 列表、relay 原始 agents、策略目录）；③ 本 lane 分支合并归 keeper 队列。

## 8. 新问题

- 7496 的远端分支已删除，`7496` 没有同名 ref；本报告按结算记录/合并历史对应到 `1a6b887`/`c8dfd4b`，若要机器可核对，需要 keeper 提供 7496→commit 的队列记录。
- 执行端看不到线上镜像 revision 与 relay/租约状态，`starting 不注册` 与 `relay 台数` 的真实现场只能用验收脚本在控制面/宿主机跑。
- 12 位 hex 主机名本身不构成沙箱证明；本报告只把它作为 Gate0 的一项，其他条件正面核过。

## 9. 护栏

只推 `fix/colab-supply-thin-verify-20261221`；未合 beta/main；未部署/重启；未触碰其他 merge-queue 条目；未使用 `--no-filter`、`--unshallow`、`--find-object` 或批量 blob 比对；未直连 github.com 私仓。
