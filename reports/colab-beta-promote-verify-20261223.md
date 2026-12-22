# Colab beta promote verify · colab-lab · 2026-12-23

- Lane / 分支：`fix/colab-beta-promote-verify-20261223`
- 结算 marker：`COLAB-BETA-PROMOTE-VERIFY-DONE`
- 性质：**只读核验 beta 提升候选 + 整树门 + 修改模块真冒烟 + 报告分支**。未改产品代码，未推/未合 `main` 或 `beta`，未删分支，未部署；只推本 fix 支。
- 冻结基线：`beta=b4ada1ce338b2054dfee1d347d7aa0e9130a6ed3`，`main=7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a`
- 定版建议：**整提（beta → main）**。理由：`main` 是 `beta` 的严格祖先，无冲突、可 fast-forward；beta 独有内容为 1 个真实 rotation 修复 + 回归/冒烟/报告 + 历史报告与 merge 胶水。**不建议 cherry-pick 单挑**（会丢测试/报告与已合拓扑）；**不建议作废**（9f076a6 是实际缺陷修复）。
- 状态：**已结算待合**（本 lane 未合并；合并/PR 由主会话或 merge lane 执行）。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| 租约宿主 / 非控制面 | 会话带 `BRIDGE_CRED_*` 租约环境；hostname `2d5ac45c732e`（12-hex 不单独作为沙箱证明，另由 `/work`、git 仓、broker remote 共同佐证） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work/colab-lab` 存在，`git rev-parse --is-inside-work-tree` = `true` | PASS |
| remote 经 `insteadOf` 指向 broker | `git config --get-regexp insteadOf`：GitHub HTTPS/SSH、CNB HTTPS/SSH → `https://code.stickland.top/v1/cred/v1/git/git/...`；隔离 clone 的 `origin` 为 broker 地址；未匿名直连 `github.com` 私仓 | PASS |
| 磁盘充足 | `/work`、`/tmp` 同 overlay：108G 总量，约 101G 可用（≥ 20G 门限） | PASS |
| 凭据 | 全程 capability broker；本报告/日志/提交不含任何 token、口令或身份值 | PASS |
| 隔离 | 独立全量 clone `/work/colab-promoteverify-15daa9e1`（唯一后缀，未用共享 checkout）；会话临时目录 `/tmp/colab-promoteverify-15daa9e1`。未使用 `--no-filter`/`--unshallow`/`--find-object` | PASS |

## 1. 基线（`ls-remote`，只读）

```text
$ git ls-remote origin refs/heads/main refs/heads/beta
b4ada1ce338b2054dfee1d347d7aa0e9130a6ed3	refs/heads/beta
7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a	refs/heads/main
```

| 分支 | 头 | 说明 |
|---|---|---|
| `beta` | `b4ada1ce338b2054dfee1d347d7aa0e9130a6ed3` | `docs(reports): merge batch 0303 (MERGE-COLAB-BATCH-0303-DONE)` |
| `main` | `7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a` | `Merge pull request #19 from stickland1101/beta` |

## 2. 拓扑 / 独有提交 / 冲突预判 / 三选一

```text
$ git merge-base origin/main origin/beta
7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a
$ git merge-base --is-ancestor origin/main origin/beta ; echo rc=$?
rc=0
$ git merge-base --is-ancestor origin/beta origin/main ; echo rc=$?
rc=1
$ git rev-list --left-right --count origin/main...origin/beta
0	5
$ git merge-tree --write-tree origin/main origin/beta
522cad3841c5df05c3fee991d30c76a5ea3c0c61
MERGE_TREE_RC=0
$ git diff --check origin/main origin/beta ; echo rc=$?
rc=0
```

- **祖先方向**：`main@7fd7cee` 是 `beta@b4ada1c` 的严格祖先；`main` 独有提交 0，beta 独有 5（3 非 merge + 2 merge）。提升可 fast-forward，无反向落后。
- **冲突预判**：`merge-tree` 写出树 `522cad3841...`、`rc=0`；`diff --check` 干净；beta 增量不触碰 main 上任何新提交（main 无独有提交），**无冲突、无需手工解冲突**。冻结树分别为 `main=7aa35ead...`、`beta=522cad38...`。
- **变更面（`main...beta`）**：`6 files changed, 779 insertions(+)`，无删除/改配置：
  - `harness/rotation.py`（M，+5 行）
  - `tests/test_relay_supply_thinning_r2_20261223.py`（A）
  - `tests/smoke_relay_supply_thinning_r2_20261223.py`（A）
  - `reports/relay-supply-thinning-r2-20261223.md`（A）
  - `reports/colab-beta-promote-prep-20261223.md`（A，历史报告）
  - `reports/merge-colab-batch-20261223-0303.md`（A，merge 批报告）

### 2.1 beta 独有提交逐条分类

| 提交 | 类型 | 判定 |
|---|---|---|
| `9f076a6` `fix(rotation): clear stale stagger bypass when rate limit drops floor top-up` | 产品代码 + 回归/冒烟夹具 + 报告 | **保留并提升**：修复限流全丢补位后 `stagger_bypass*` 残留发布态 |
| `f0b214d` `docs(reports): colab beta promote prep check 20261223` | 纯报告 | 保留（归档；其“旧 beta no-op”结论针对旧头 `1673f09`，不改变本次判定） |
| `ad577ef` merge `fix/relay-supply-thinning-r2-20261223` into beta | merge 胶水 | 保留（纳入 9f076a6） |
| `acbd321` merge `fix/colab-beta-promote-prep-20261223` into beta | merge 胶水 | 保留（纳入 f0b214d 报告） |
| `b4ada1c` `docs(reports): merge batch 0303` | 纯报告 | 保留（批次归档） |

### 2.2 三选一定版建议

| 选项 | 判定 | 理由 |
|---|---|---|
| **整提** | **YES（推荐）** | `main` 严格祖先、无冲突；一次 PR 纳入真实修复、回归/冒烟与批次报告，保留 merge 拓扑；可 fast-forward/常规 PR merge |
| **cherry-pick** | **NO（备选仅在要求最小面时）** | 只挑 `9f076a6` 会漏掉已随批合入的测试/报告与 merge 记录，并制造与 beta 分叉；没有必要 |
| **作废** | **NO** | 9f076a6 是真实缺陷修复（限流时旧 `stagger_bypass` 残留误导巡检），不应丢弃 |

- **回滚点**：`main=7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a`（提升前）；`beta` 保持 `b4ada1c`。
- **canary 判据（供合并/部署侧）**：若随提升重建/部署，先 1 台 canary 真启动 rc=0、连续 3 次重启成功、健康端点 200；至少 1 次真实 rotation tick/lease 关键路径（本次已做离线真冒烟），观察 30 分钟无新增 ERROR；失败回滚到 `7fd7cee`。生产部署状态本执行端不可见 → **UNKNOWN**。

## 3. 验收（隔离 clone，beta 头 `b4ada1c` 真跑）

### 3.1 定向回归（受影响 rotation 模块）

```text
$ TMPDIR=/tmp/colab-promoteverify-15daa9e1/target PYTHONPATH=.:harness \
    python3 -m pytest -q -p no:cacheprovider \
    tests/test_relay_supply_thinning_r2_20261223.py \
    tests/test_rotation.py tests/test_rotation_controller.py \
    tests/test_colab_supply_thin2_20261221.py \
    tests/test_bringup_backoff_counted_20261220.py tests/test_rotation_dual_lease.py
370 passed, 8 subtests passed in 17.75s
TARGET_RC=0
```

### 3.2 修改模块冒烟（冒烟节）

- **修改模块**：`harness/rotation.py`（`_apply_create_rate_limit` 清理限流全丢后的 `stagger_bypass`/`stagger_bypass_detail`/`stagger_wait_s`）。
- **冒烟形态**：真启动 `RotationController.tick()`（`enabled`，临时部署目录真实落盘 `rotation.json`/状态/策略；非 unit/build）。
- **确切命令**：

```text
$ TMPDIR=/tmp/colab-promoteverify-15daa9e1/smoke PYTHONPATH=harness \
    python3 tests/smoke_relay_supply_thinning_r2_20261223.py
```

- **结果原文（已脱敏，无凭据）**：

```text
SMOKE_OK
{"actions": ["Alert"], "alerts": ["create_rate_limited"], "creates": [], "creates_last_hour": 8, "max_creates_per_hour": 8, "plan_reason": "healthy, remaining=21600s + min_serving unmet 1/2（缺口 1）, 未补位原因: rate limited（近 1h 已创建 8/8）", "pool_state": {"accounts": 3, "backoff_accounts": 0, "gap": 1, "max_serving": 2, "min_serving": 2, "serviceable": 1, "starting": 0, "starting_stalled": 0, "top_up": "warm", "top_up_blocked": "rate_limited", "top_up_blocked_detail": "近 1h 已创建 8/8", "unreachable": 0, "warm_present": false, "warm_valid": false}}
SMOKE_RC=0
```

- **冒烟判定**：**PASS**（真 tick 返回 `SMOKE_OK` / `rc=0`，`pool_state` 无 stagger 残留且 `top_up_blocked=rate_limited`）。生产镜像重建/线上台数与 30min canary 未执行 → **UNKNOWN**；本执行端无 docker CLI，且本增量无 Dockerfile/依赖变更。

### 3.3 整树门（全量 unittest，beta 头）

```text
$ cd /work/colab-promoteverify-15daa9e1/tests
$ COLAB_LAB_CONFIG=/tmp/colab-promoteverify-15daa9e1/lab-config \
  TMPDIR=/tmp/colab-promoteverify-15daa9e1/full python3 -m unittest discover
Ran 1864 tests in 534.576s

FAILED (failures=3, errors=22, skipped=9)
FULLTEST_RC=1
```

失败分类（均非 beta 增量引入）：

| 类别 | 数量 | 明细 |
|---|---:|---|
| 缺 `mcp_server_colab_exec` | 21 errors | `test_colab_auth` 7、`test_login_finish` 3、`test_login_start` 4、`test_remote_runner` 2、`test_run_remote` 5 |
| 宿主环境断言 | 3 failures | `test_config...test_defaults_with_clean_env`（`HOME=/tmp` 路径期望）；`test_env_report.CollectHostTest.test_keys_present`（本机 Python 3.13）；`test_env_report.CollectHostTest.test_runtime_quirks_keys`（本机存在 `/content`） |
| 临时目录清理抖动 | 1 error | `test_executor_lease.LeaseManagerTest.test_create_is_async_by_default` tearDown `OSError: Directory not empty`；单测隔离复跑 `Ran 1 test ... ok` / `RERUN_RC=0` |

基线对照（`origin/main@7fd7cee` 独立 worktree，仅复跑上述失败文件 + 该灰测）：

```text
$ COLAB_LAB_CONFIG=/tmp/colab-promoteverify-15daa9e1/base-config \
  TMPDIR=/tmp/colab-promoteverify-15daa9e1/base-tmp python3 -m unittest \
  test_colab_auth test_config test_env_report \
  test_executor_lease.LeaseManagerTest.test_create_is_async_by_default \
  test_login_finish test_login_start test_remote_runner test_run_remote
Ran 66 tests in 5.923s
FAILED (failures=3, errors=21)
BASE_SUBSET_RC=1
```

- **整树判定**：**PASS（带既有环境基线失败；beta 增量无新增失败）**，不把整树写成全绿。3 failures + 21 missing-module errors 在 `main` 基线原样复现；额外 1 条为隔离复跑即过的临时目录清理抖动。
- 变更 Python 文件 `py_compile` rc=0。

## 4. 登记面清单（逐项）

| 登记面 | 本 lane / beta 增量内容 | 结果/理由 |
|---|---|---|
| registry | 无新增服务/注册表/入口；沿用既有 `RotationController` 与 CLI 调用 | **无 registry 改动**（无需登记新入口） |
| env | 无新增环境变量；沿用既有 rotation 配置/状态/策略与 `PYTHONPATH` 入口；验证仅用会话隔离 `TMPDIR`/`COLAB_LAB_CONFIG` | **无 env 缺口** |
| 双写面 | 无新增双写；rotation 状态单写者；本 lane 只新增一份报告，未写 `main`/`beta` | **无双写** |
| 冲突面 | `main` 为 `beta` 严格祖先；`merge-tree rc=0`、`diff --check rc=0`；本 lane 报告为本支独立新文件，不与 beta 增量路径重叠 | **无冲突**（预判 main↔beta 与本 fix 支↔main 均无冲突） |
| schema | 无 DB/表结构/配置 schema 变更；仅从 `last_plan.pool_state` 移除限流全丢后的既有 `stagger_bypass*` 键 | **无 schema 变更**（仅发布态清理） |
| 分支/保护面 | 只推 `fix/colab-beta-promote-verify-20261223`；不推 `main`/`beta`；无删除尝试、无 403 | 合规 |
| 生产部署面 | 未部署/未重启/未重建镜像；线上状态与 30min canary 不可见 | **UNKNOWN**（不冒充已验收） |

## 5. 新问题与观察

- **新问题：无**（无新增仓库缺陷、无新增回归、无阻塞；未发 blocked）。
- 观察：
  - 历史报告 `f0b214d` 记录的是旧 `beta@1673f09` no-op；当前 `beta@b4ada1c` 已新增真实修复 `9f076a6`，因此本次不是作废而是整提。
  - 整树既有环境基线债务（缺 `mcp_server_colab_exec`、Python 3.13/`/content`、`HOME=/tmp`）与 beta 增量无关；另有 1 条临时目录 teardown 抖动隔离复跑通过。
  - 生产部署/现网状态本执行端不可见，保持 **UNKNOWN**。

## 6. 全流程节（资源 / 隔离 / 欠账）

- 隔离 clone：`/work/colab-promoteverify-15daa9e1`（独立全量 clone，未用共享 checkout）；会话临时目录：`/tmp/colab-promoteverify-15daa9e1`；broker remote + insteadOf；凭据不入日志/报告。
- 只推本 fix 支；checkpoint/最终推送均为 `fix/colab-beta-promote-verify-20261223`；未直推 `main`/`beta`；未删分支。
- 欠账（PLAN）：① 主会话/merge lane 开 PR 将 `beta@b4ada1c` 整提合入 `main`；② 若合并触发部署，按 canary 判据做台数与 30min 观察；③ 既有整树环境基线债务仍待环境侧补依赖/对齐宿主。

COLAB-BETA-PROMOTE-VERIFY-DONE
