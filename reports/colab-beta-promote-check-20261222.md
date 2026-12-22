# Colab beta promote check · colab-lab · 2026-12-22

- Lane / 分支：`fix/colab-beta-promote-check-20261222`
- 结算 marker：`COLAB-BETA-PROMOTE-CHECK-DONE`
- 性质：**纯只读核验 + 报告分支**。未改代码，未合 `main`/`beta`，未删任何分支，未部署；只推本支。
- 待核 beta 头：`d6f88f8ef63c7cc921dcaa2fe63f6af290274d67`
- 当前状态：**核验完成（纯只读 + 报告分支）**；整树四 chunk 真跑全部完成（2461 passed / 26 failed / 9 skipped，rc=1；失败均为既有环境基线/既有测试问题，见 §3.4/§5）；未合 `main`/`beta`、未删支、未部署。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| hostname 非控制面 `hcss-ecs-47d5` | 初始执行端 `b8ae46af1eab`；迁移执行端 `d3c1945ee9ca`、`b3c21dcf8a4d`、`01792fca2a27`、`9d58896745c0`（均非控制面；12-hex 不单独作为沙箱证明） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work/colab-lab` 存在，`git rev-parse --is-inside-work-tree` = `true` | PASS |
| remote 经 `insteadOf` 指向 broker | 全局 rewrite：GitHub HTTPS/SSH、CNB HTTPS/SSH → `https://code.stickland.top/v1/cred/v1/git/git/...`；`origin` = `https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；无匿名直连 `github.com` | PASS |
| 磁盘充足 | `/work` 与 `/tmp` 同 overlay 108G，可用约 104–107G（各执行端复核） | PASS |
| 凭据 | 全程 capability broker；报告/日志/提交不含任何凭据值 | PASS |
| 隔离 | 独立全量 clone `/work/colab-promote-check-20261222`（未用共享浅克隆；共享 `/work/colab-lab` 当时处于在飞 merge-colab 分支且有未提交 `.lane-1403-results.tsv`，本 lane 未触碰）；`wt-beta` detached at `origin/beta=d6f88f8`，`wt-report` 本支每次迁移后从远端已推 checkpoint 重建（第 4 次迁移后从 `72fc64e` 重建） | PASS |

未使用 `--no-filter`/`--unshallow`/`--find-object`，未做批量 blob 比对；仅按需读取报告小段与运行验收命令。

## 1. 基线（`ls-remote`，只读）

```text
$ git ls-remote origin refs/heads/main refs/heads/beta refs/heads/fix/colab-beta-promote-check-20261222
d6f88f8ef63c7cc921dcaa2fe63f6af290274d67	refs/heads/beta
b5533208f8d407ac266155ce8aafab73e4428897	refs/heads/main
（本支推送前不存在）
```

| 分支 | 头 |
|---|---|
| `beta`（任务开始时） | `d6f88f8ef63c7cc921dcaa2fe63f6af290274d67` |
| `main` | `b5533208f8d407ac266155ce8aafab73e4428897`（`Merge pull request #17 from stickland1101/beta`） |

**结算前复核（2026-12-22T12:10Z，`ls-remote`）**：`main` 仍为 `b553320...`，但 `beta` 已被其他 lane 推进到 `55ef46a1525029eb970b6d06202d445e214dec4d`（`docs(reports): merge batch 1403 (MERGE-COLAB-BATCH-1403-DONE)`）。本 lane 未写 `beta`；任务指定目标 `d6f88f8` 的核验结论不变；同时如实登记 live `beta`：`origin/main...origin/beta` = `0 20`（beta 独有 20、main 独有 0），`main` 是 `beta` 祖先（live beta 可 FF），`d6f88f8..beta` 改 5 文件、+961/-20，含其他 lane 的 fix/report/test；不在本 lane 合入/部署授权内，本 lane 未合入。

## 2. 拓扑 / 独有提交清单 / 可 FF 判定

```text
$ git merge-base origin/main origin/beta
d6f88f8ef63c7cc921dcaa2fe63f6af290274d67
$ git merge-base --is-ancestor origin/beta origin/main ; echo rc=$?
rc=0
$ git merge-base --is-ancestor origin/main origin/beta ; echo rc=$?
rc=1
$ git rev-list --left-right --count origin/main...origin/beta
1	0
$ git log --oneline origin/main..origin/beta
（空）
$ git log --oneline origin/beta..origin/main
b553320 Merge pull request #17 from stickland1101/beta
```

- `beta@d6f88f8` 已是 `main@b553320` 的祖先：**beta 独有提交 = 0**，main 独有提交 = 1（仅 PR #17 的 merge commit `b553320`，两父为 `9af8612`、`d6f88f8`）。
- **可 FF 判定**：`beta -> main` **不可 fast-forward / 已无待合提交**（`main` 已包含 `beta` 全部内容；若把 main 指向 beta 反而会丢掉 PR #17 merge 结构，且不会快进）。当前 `merge-tree --write-tree origin/main origin/beta` rc=0，结果树 `cc9f334993b8639878134f60d25ff30d33825015` 与 main/beta 树相同；PR 层面属于已合入/no-op，无冲突、无新改动。
- 树相等自核：`origin/beta^{tree}` = `origin/main^{tree}` = `cc9f334993b8639878134f60d25ff30d33825015`；`git diff --stat origin/beta origin/main` 为空。
- 参考：`beta` 相对上一版 main `9af8612` 的 12 个提交（c7191b9、aa5e176、c8dfd4b、1a6b887、25ea8f3、0fbc52d、6187205、f113a73、1f0fa1a、85f6c28、9dfecd4、d6f88f8）已全部经 PR #17 进入当前 `main`。
- beta 报告 marker 自核：`COLAB-SUPPLY-THIN2-DONE`、`COLAB-SUPPLY-THIN3-DONE`、`MERGE-COLAB-BATCH2-DONE`、`COLAB-MERGE-THIN3B-DONE` 均在。

## 3. 验收（在隔离 `wt-beta@d6f88f8` 真跑）

### 3.1 定向回归

```text
$ cd /work/colab-promote-check-20261222/wt-beta
$ TMPDIR=/tmp/colab-promote-check-20261222/tmp PYTHONPYCACHEPREFIX=/tmp/colab-promote-check-20261222/pycache \
  PYTHONPATH=.:harness python3 -m pytest -q -p no:cacheprovider \
  tests/test_rotation.py tests/test_rotation_controller.py tests/test_rotation_proxy_target.py \
  tests/test_rotation_portfix.py tests/test_colab_supply_thin2_20261221.py \
  tests/test_bringup_backoff_counted_20261220.py tests/test_supply_policy.py \
  tests/test_pool_scaleout_optimizations.py tests/test_rotation_reachability.py \
  tests/test_rotation_dual_lease.py tests/test_rotation_executor_events.py \
  tests/test_rotation_tiers.py tests/test_scheduler.py
531 passed, 8 subtests passed in 26.34s
TARGET_RC=0
```

### 3.2 修改/相关模块真实冒烟（非仅 unit/build）

模块：`harness/rotation.py` + `harness/rotation_controller.py`（真启动 `RotationController.tick()`、真写 relay 策略/账号状态/`StateStore`、真调 `supply_policy.evaluate_supply` shadow 出口）：

| 脚本 | 确切命令 | rc / 关键原文 |
|---|---|---|
| thin2 补给/错峰 | `cd wt-beta && PYTHONPATH=.:harness python3 tests/smoke_colab_supply_thin2_20261221.py` | `rc=0`；首行 `SMOKE_OK`；`actions=["CreateLease"]`；`policy_seen_at_create={"colab-c": true}`；`pool_state.serviceable=2/min_serving=4/gap=2/stagger_bypass="below_min_serving"`；`primary_cooldown_until=0.0`；`shadow_outlet={"consumed": false, "mode": "shadow", ...}` |
| min_serving 错峰放行 | `cd wt-beta && PYTHONPATH=.:harness python3 tests/smoke_replenish_stagger_minserving_20261221.py` | `rc=0`；首行 `SMOKE_OK`；2/4 放行（`stagger_bypass="below_min_serving"`，缺口 2），4/4 `top_up_blocked="stagger"` |
| bring-up 退避计数 | `cd wt-beta && PYTHONPATH=.:harness python3 tests/smoke_bringup_backoff_counted_20261220.py` | `rc=0`；首行 `SMOKE_OK`；`backoff_counted_in=216/backoff_counted_out=200`；`plan_actions=["UnassignLease","UnassignLease","Alert","CreateLease"]` |

### 3.3 admin entrypoint 真起 + `/api/session` 关键路径

在隔离 `HOME`/config/state 下临时将 `/app` 指向隔离 beta 树，一次性本地口令写入临时 vault（值未入日志），真起：

```text
$ COLAB_LAB_KAGGLE_AUTOSTART=0 docker/entrypoint.sh admin --host 127.0.0.1 --port 18766
$ curl -fsS http://127.0.0.1:18766/api/session
{"authenticated": false, "configured": true}
CURL_RC=0
$ curl ... -w 'ROOT_HTTP=%{http_code}\n' http://127.0.0.1:18766/
ROOT_HTTP=200
```

进程正常启动，随后主动 kill；临时 `/app` 链接已删除。判定：**PASS（本地真启动）**。未构建/部署生产镜像。

### 3.4 整树门（全量 pytest）

**已完成（结算）**：`pytest --collect-only -q tests` 共 **2496 tests / 137 files**（在 `d6f88f8` 上 16.47s/14.34s 两次一致）。因执行端约每小时被网关错误迁移、整只容器和 `/tmp` 丢失，单次完整 pytest 连续两次在 92%/约 75% 被中断；改为按收集顺序、文件边界将 137 文件均衡拆为 4 个 chunk（`chunk1..4.files`，631/625/800/440 tests），在隔离 `wt-beta@d6f88f8` 逐块真跑并把每块结果落盘到本报告/已推分支，迁移后只重跑丢失的当前块，不重头重跑已完成块。

整树四块执行端：chunk1-3 on `01792fca2a27`（11:18–11:58Z），chunk4 on `9d58896745c0`（12:10:54Z 启动，目标 `d6f88f8`）实测：

| chunk | tests | 命令（`TMPDIR=... PYTHONPYCACHEPREFIX=... PYTHONPATH=.:harness`） | rc / 结果 |
|---|---|---|---|
| chunk1 | 631 | `python3 -m pytest -q -p no:cacheprovider --durations=10 -rf $(cat chunk1.files)`（文件清单存于该执行端 `/tmp/colab-promote-check-20261222/chunk1.files`，为 137 文件顺序前 47 个） | `rc=1`；`11 failed, 619 passed, 1 skipped in 466.07s (0:07:46)` |
| chunk2 | 625 | 同上，清单 `chunk2.files`（29 files） | `rc=0`；`625 passed, 2 warnings, 45 subtests passed in 457.21s (0:07:37)` |
| chunk3 | 800 | 同上，清单 `chunk3.files`（36 files） | `rc=1`；`10 failed, 782 passed, 8 skipped, 2 warnings, 23 subtests passed in 1178.35s (0:19:38)` |
| chunk4 | 440 | 同上，清单 `chunk4.files`（25 files） | `rc=1`；`5 failed, 435 passed in 396.70s (0:06:36)`（第 4 次迁移后在 `9d58896745c0` 启动 `2026-12-22T12:10:54Z`；`wt-beta` 明确 detached at `d6f88f8`；chunk4 文件清单与迁移前一致） |

**整树汇总（四块均在目标 `d6f88f8`；chunk1-3 on `01792fca2a27`，chunk4 on `9d58896745c0`）**：
- 测试数：2496 = 2461 passed + 26 failed + 9 skipped；subtests passed 68；四块耗时 466.07 + 457.21 + 1178.35 + 396.70 = 2498.33s（约 41m38s，跨 4 次容器执行）；整树 **`rc=1`（非全绿，不洗成 PASS）**。
- 统一失败分类（对 26 条失败用例单跑复现：`25 failed, 1 passed in 7.78s`）：
  1. `ModuleNotFoundError: No module named 'mcp_server_colab_exec'`：21 条（`test_colab_auth` 7、`test_login_finish` 3、`test_login_start` 4、`test_remote_runner` 2、`test_run_remote` 5）。
  2. 环境/HOME 路径与宿主 `/content` 假设断言：3 条（`test_config.py::NamedAccessorsTest::test_defaults_with_clean_env` 期望 `/root/.config/colab-lab`、实际 `/tmp/.config/colab-lab`；`test_env_report.py` 2 条宿主环境断言）。
  3. 既有文档路径/内容断言：1 条（`test_okx_sweep_lifecycle_20261211.py::test_lane_instructions_and_docs_force_clone_lane`）。
  4. 顺序/环境相关 flaky：1 条（`test_account_prep.py::AccountPrepDryRunTest::test_proxy_coverage_gap_reported` 在 chunk1 失败，单跑通过；不据此判 PASS）。
- `d6f88f8` 与 `main@b553320` 树完全相同（`cc9f334...`），以上均非本 lane 改动，也不是 `d6f88f8` 新增回归。

chunk4 失败清单（均为 `test_run_remote.py::MainTest` 的 `mcp_server_colab_exec` 缺失）：`test_main_artifact_written`、`test_main_remote_failure_rc`、`test_main_returns_remote_rc`、`test_no_args_returns_2`、`test_template_executes_locally`。

chunk1 失败清单（**既有环境基线失败**，非本 lane 改动；详见 §5）：
`test_account_prep.py::AccountPrepDryRunTest::test_proxy_coverage_gap_reported`；`test_colab_auth.py::GetCredentialsTest::{test_expired_creds_refresh_and_store,test_expired_without_refresh_token,test_get_account_token_no_token,test_get_account_token_refreshes,test_get_account_token_valid,test_install_patches_both_modules,test_valid_creds_no_refresh}`；`test_config.py::NamedAccessorsTest::test_defaults_with_clean_env`；`test_env_report.py::CollectHostTest::{test_keys_present,test_runtime_quirks_keys}`。

chunk3 失败清单（同为既有环境基线失败）：
`test_login_finish.py::MainArgsTest::{test_empty_arg_returns_2,test_no_args_returns_2,test_url_without_code_returns_2}`；`test_login_start.py::PkceTest::{test_charset_and_length,test_pair_consistent,test_random_each_time,test_redirect_uri}`；`test_okx_sweep_lifecycle_20261211.py::test_lane_instructions_and_docs_force_clone_lane`；`test_remote_runner.py::RunCodeTest::{test_execute_failure_still_releases,test_success_releases}`。

历史：执行端 `b8ae46af1eab` 09:01Z、`d3c1945ee9ca` 09:20Z（10:04Z 约 92%）、`b3c21dcf8a4d` 10:09Z（11:11Z 前约 75%）启动的整树运行均因容器迁移中断；`01792fca2a27` 上 chunk1-3 已完成并落盘本报告，chunk4 在 11:58:46Z 启动后于 12:08:17Z 遭遇第 4 次迁移丢失；在 `9d58896745c0` 重建隔离 clone 后以同一算法重建 4 个 chunk（2496 tests；chunk4 25 files/440 tests 与迁移前一致），只重跑 chunk4，不重跑已落盘的 chunk1-3。**不把中断前 partial 当完成**；最终合并四块结果在结算提交给出总判定，不提前写成 PASS。

### 3.5 Shadow 出口

`harness/supply_policy.py::evaluate_supply`：`enabled=False` 仅写 shadow JSONL，返回 `{"mode":"shadow","consumed":false}`，不扣预算/不建租约；本次 thin2 冒烟已真调用并观察 `shadow_outlet.consumed=false`。本 lane **无 shadow 代码改动**，登记面结论：**shadow 无**（无新增 shadow 分支/开关）。

## 4. 登记面清单（逐项）

| 登记面 | 本 lane 内容/位置 | 状态/理由 |
|---|---|---|
| 代码改动 | **无** | 纯核验/报告任务；不改产品代码、测试或部署配置，故无修改模块代码 |
| 报告文件 | `reports/colab-beta-promote-check-20261222.md`（本文件） | 新增，仅本支提交 |
| 结算 marker | `COLAB-BETA-PROMOTE-CHECK-DONE` | 最终结算提交末尾单独一行 |
| 推送分支 | `fix/colab-beta-promote-check-20261222`（基于 `origin/main=b553320` + 本报告） | 只推本支；不推 `main`/`beta`，不删支 |
| 冲突面（与 7852 merge-colab 核） | 7852 的元数据未在仓库 refs/报告中出现（不可直读其内部态，标 **UNKNOWN**）；据当前可见在飞面，共享 `/work/colab-lab` 正处于 `fix/merge-colab-batch-20261222-1403` 且有未提交 `.lane-1403-results.tsv`（merge-colab 工作区）；本 lane 只读 `beta@d6f88f8`/`main@b553320`、只新增独立报告文件、只推独立报告支，不写 `beta`/`main`、不删支、不改代码、不写共享 `/work/colab-lab`；文件面与分支面无重叠。唯一共享面为 broker remote/只读远端头，无写冲突 | **无代码/工作区冲突面；7852 具体内部态 UNKNOWN，不冒充已核对** |
| shadow | 无新增/修改 shadow 分支或开关；既有 shadow 出口仍为 `mode=shadow, consumed=false` | **shadow 无** |
| 远端受保护分支 | `main`、`beta`、备份支等 | 未改、未删；推送后再次 `ls-remote` 自核头未变 |

## 5. 新问题与观察

- 当前 `main` 已通过 PR #17 合入 `beta@d6f88f8`（merge 结构 `b553320`），因此任务指定的 `beta@d6f88f8` 相对当前 main **独有 0**、不可再 FF；PR 材料应按“已包含/no-op、无冲突”口径处理，不应重复合或强推。
- 新问题（环境/流程）：会话中途四次网关错误迁移（执行端 `b8ae46af1eab` → `d3c1945ee9ca` → `b3c21dcf8a4d` → `01792fca2a27` → `9d58896745c0`），每次 `/work/colab-promote-check-20261222` 与 `/tmp/colab-promote-check-20261222` 均随旧容器丢失；各次分别中断约 92%、约 75% 的整树 pytest 及 chunk4。已四次从远端已推 checkpoint 分支重建隔离 clone（最新从 `72fc64e`），并在各执行端重跑 3 条真冒烟（rc=0）与 entrypoint（rc=0/HTTP 200）。为抗周期性迁移，整树改为 4 个 chunk 顺序真跑并逐块把结果写入本报告/已推分支（chunk1-3 结果在迁移中幸存于远端报告，只重跑丢失的 chunk4）。迁移后曾在负载≈8 时重跑定向 pytest 180s 超时（进度 52%，非断言失败），不以此冒充通过，改由整树覆盖。
- 新问题（broker 瞬断）：10:00Z 推送 checkpoint-3 (`677934d`) 时客户端报 HTTP 520/522，但随后 `ls-remote` 自核远端已含 `677934d`（提交实际落地，无强推、历史未改）。
- 新问题（共享工作区观察）：`/work/colab-lab` 当前为 `fix/merge-colab-batch-20261222-1403` 且有未提交 `.lane-1403-results.tsv`，本 lane 全程未触碰；与 7852 merge-colab 的登记面重叠风险仅限共享 broker remote，无本地写冲突。
- 新问题（第 4 次迁移 + beta 头被推进）：`2026-12-22T12:08:17Z` 会话再次迁移，执行端由 `01792fca2a27` 变为 `9d58896745c0`，当时正在跑 chunk4，结果丢失（chunk1-3 已有 checkpoint-8 落盘/推送）。重建 clone 时发现其他 lane 已把远端 `beta` 从 `d6f88f8` 推进到 `55ef46a`（merge-colab-batch-1403），而 `main` 仍 `b553320`；本 lane 仍只按任务目标 `d6f88f8` 跑整树（`wt-beta` 明确 checkout `d6f88f8`），不触碰/合并/推送 `beta` 或 `main`。live `beta` 当前为 main 后 20 提交、可 FF，交主会话/对应 lane 决定。
- 既有环境基线债务（整树已完成）：2496 条中 26 failed / 2461 passed / 9 skipped（rc=1），失败集中在 `mcp_server_colab_exec` 缺失（21）、HOME/宿主环境断言（3）、既有文档断言（1）、顺序相关 flaky（1，单跑通过）；`main@b553320` 与目标树相同，不把既有失败洗成全绿，也不判整树全绿。
- 生产部署/canary 状态本执行端不可见 → **UNKNOWN**，不按 PASS。

## 6. 全流程资源清单与 PLAN 欠账

| 资源/路径 | 用途 | 不存在/异常时怎么办 | 本次 |
|---|---|---|---|
| `/work/colab-lab` | Gate0 目标 git 仓 | 缺失/控制面主机即 BLOCKED（lane_notify blocked + 零写停） | 存在，PASS |
| broker remote + `insteadOf` | clone/fetch/推送本支 | 缺失先补 GitHub→broker rewrite 后隔离 clone 验证；仍不通则 blocked 零写停 | 正常 |
| `/work/colab-promote-check-20261222` | 隔离全量 clone + worktrees | 缺失/迁移丢失时从远端分支重建；不写共享仓 | 每次迁移后重建（最近在 `9d58896745c0`） |
| `wt-beta` / `wt-report` | beta 只读验收树 / 报告支 | 可分别从 `origin/beta`、`origin/main` 重建 | 已建 |
| `/tmp/colab-promote-check-20261222` | 测试临时目录/输出日志/隔离 HOME | 缺失则 mkdir；不碰生产状态 | 已建（随迁移丢失后重建） |
| `/app` 临时链接 | 让 `docker/entrypoint.sh` 真起 | 已存在则不覆盖；跑完删除 | 已创建并删除 |
| `fix/colab-beta-promote-check-20261222` | checkpoint/结算支 | 15 分钟内首推，之后每 30 分钟续推 | 已推最终结算提交；只推本支 |
| docker / 生产部署 / canary | 镜像构建与现网验收 | 本执行端不可用/不可见 → 标注限制/UNKNOWN，不冒充 | UNKNOWN |

PLAN 欠账：
1. 生产部署/canary 与现网状态验收不在本 lane（UNKNOWN），本 lane 未部署。
2. 整树既有环境基线失败已如实登记（26 failed，25 条可复现、1 条顺序相关 flaky；`mcp_server_colab_exec` 缺失、HOME/路径断言、既有文档断言）保留为长期欠账，不在本 lane 修复。
3. 7852 merge-colab 核内部元数据本执行端不可见（UNKNOWN）；若需严格登记面互查，需由主会话提供其报告/分支清单后补核。
4. 远端 `beta` 在核验期间被其他 lane 从 `d6f88f8` 推进到 `55ef46a`（20 commits ahead of main，可 FF）；本 lane 未触碰，需由主会话/对应 merge lane 决定其后续 PR，不把本报告对目标 `d6f88f8` 的 no-op 结论套到 live `beta`。

COLAB-BETA-PROMOTE-CHECK-DONE
