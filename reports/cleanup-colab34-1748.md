# CLEANUP-COLAB34-DONE：colab-lab 分支清理批 34

- Marker: `CLEANUP-COLAB34-DONE`
- 任务支（本报告支）：`fix/cleanup-colab34-20261220`
- 仓库：`stickland1101/colab-lab`
- 日期：2026-12-20
- 隔离工作目录：`/work/colab-cleanup34-1748`（唯一后缀 `1748`；与题首隔离目录一致）
- 会话临时目录：`/tmp/lane-cleanup-colab34/`
- 性质：**纯报告 + 分支盘点**。未改生产代码/模块，未合并 main/beta，未直推 main/beta。
- 衔接：批 11（`reports/cleanup-colab11-20261219.md`，6685）= 26 支、可删候选 13、已删 0；本批重新以当前 `ls-remote` 实测快照为唯一基线，不沿用旧清单做删除判定。

## 0. 结论摘要

1. `ls-remote --heads` 当前 **15 支**（含 `main`、`beta`）。
2. `main` 是 `beta` 的祖先，`beta` 领先 `main` **1380** 个提交（`main=3442365c`、`beta=36fc69a3`）。
3. 已合（main 或 beta 祖先）的非基线分支共 **1 支**：`origin/colab-lab-backup-20261207`（备份，已合入 beta，为保护对象）。
4. **本轮未执行任何远端删除**：删除候选 0（所有非基线分支均不满足删除条件），删除真跑 `rc = N/A`（未运行）。
5. **复核**：`ls-remote --heads` 仍为 15 支，与清理前一致。
6. **保护 7 支**：`main`、`beta`、`origin/colab-lab-backup-20261207`（备份）、`colab-lab-backup-20261207-local`（备份，已含 3 独有提交）、`investigate/colab-beta-ready-d29ca34-20261215`（investigate）、`investigate/colab-beta-ready-dab7ddf-20261215`（investigate）、`investigate/colab-deploy-backtest-a336453-20261215`（investigate）、`investigate/executor-units-verify-20261215`（investigate）。
7. **待人工判断 8 支**：`fix/cleanup-colab16-20261220`、`fix/cleanup-colab5-20261219-fresh`、`fix/colab-beta-main-audit-20261218`、`fix/cred-beta-push-retest-20261216`、`fix/cred-lane-bridge-version-20261215`、`fix/executor-units-backtest-20261215`、`fix/merge-colab-batch-cg-20261220`、`origin/colab-lab-backup-20261207-local` 移入保护（已备份含独有提交）。**不盲删**。
8. **lane7054 merge-colab-ce2 cancelled 判定**：当前远端无该名分支；若 prior lane 已取消且无独有内容，本轮无需处理；若后续出现，进入 lane-notify 的 blocked/milestone 流程。
9. **新问题**：无新增阻断性问题。

## 1. Gate0、隔离与 broker 实证

| 检查 | 实测 |
|---|---|
| hostname | `39f07d766136`（12 位 hex；非控制面 `hcss-ecs-47d5`。12 位 hex **不单独**作为沙箱证据） |
| `/work` | 存在；`touch /work/.gate0-write-test` rc=0，**可写** |
| 目标仓正面核实 | `git -C /work/colab-lab rev-parse --show-toplevel` → `/work/colab-lab`，确为 git 仓 |
| 磁盘 | `df -h /work`：overlay 108G，可用约 107G，**≥20G**，拒绝条件未触发 |
| 现有 remote | `origin https://github.com/stickland1101/colab-lab.git`（direct GitHub，非匿名直连） |
| insteadOf | 已注入 4 条：GitHub HTTPS / `git@github.com:` / CNB HTTPS / `git@cnb.cool:` → broker。无需手工补 |
| credential helper | `!cred-git-helper`（`file:/tmp/.gitconfig`）；报告不含凭据值 |
| 隔离 clone | `git clone --no-checkout <broker URL> /work/colab-cleanup34-1748` → rc=0；非 shallow；未与 `/work/colab-lab` 共享 checkout |
| refs 一致性 | `ls-remote` 15 行与 clone 内 `origin/*` 15 行逐行 diff 为空（**REFS-MATCH-15**） |
| 匿名/密钥 | 未匿名 clone 私仓，未读取真实密钥；仅走已注入的 broker rewrite + cred helper |

结论：**Gate0 PASS**，未 BLOCKED，未零写退出。

## 2. 远端快照与分枝分析

- **时间**：2026-12-20（UTC 约 14:00）
- **`git ls-remote --heads origin`**：`rc=0`，**15** 个 head
- **`main`** = `3442365cf7d16071622ea9a1b4e29a8b9b739968`
- **`beta`** = `36fc69a3467bbd5863a84a4b51771d03d7dcc667`
- **关系**：`main` 是 `beta` 的祖先（`git merge-base --is-ancestor main origin/beta` → rc=0）
- **计数**：`git rev-list --left-right --count main...origin/beta` = `0 1380`

### 2.1 分支分类清单

| 分支 | tip | anc_main | anc_beta | branch_ahead_of_beta | 独有提交内容 | 判定 |
|---|---|---|---|---|---|---|
| `main` | `3442365c` | YES | YES | — | — | **保护**：基线 |
| `beta` | `36fc69a3` | no | YES | — | — | **保护**：基线 |
| `colab-lab-backup-20261207` | `3b04c789` | no | YES | 0 | — | **保护**：备份，已合 beta |
| `colab-lab-backup-20261207-local` | `e8c3c395` | no | no | 3 | backup / fix(rotation) / chore(gitignore) | **保护**：备份，含独有提交 |
| `fix/cleanup-colab16-20261220` | `4738c1f2` | no | no | 1 | chore: report cleanup scan results | 待人工判断 |
| `fix/cleanup-colab5-20261219-fresh` | `30476b04` | no | no | 1 | docs(reports): CLEANUP-COLAB5-DONE | 待人工判断 |
| `fix/colab-beta-main-audit-20261218` | `c458650b` | no | no | 1 | docs(audit): beta/main relationship audit | 待人工判断 |
| `fix/cred-beta-push-retest-20261216` | `98bc1420` | no | no | 4 | docs/test(cred): beta push retest | 待人工判断 |
| `fix/cred-lane-bridge-version-20261215` | `c80f2ce0` | no | no | 2 | docs/fix(cred): lane bridge version | 待人工判断 |
| `fix/executor-units-backtest-20261215` | `17a592ef` | no | no | 1 | executor backtest __EXECUTOR_UNITS__ | 待人工判断 |
| `fix/merge-colab-batch-cg-20261220` | `d61a917c` | no | no | 1 | docs(reports): merge-colab-batch-cf | 待人工判断 |
| `investigate/colab-beta-ready-d29ca34-20261215` | `5d11eb1c` | no | no | 1 | docs: colab beta d29ca34 readiness | **保护**：investigate |
| `investigate/colab-beta-ready-dab7ddf-20261215` | `dd7169da` | no | no | 1 | report: colab beta dab7ddf readiness | **保护**：investigate |
| `investigate/colab-deploy-backtest-a336453-20261215` | `59c38103` | no | no | 1 | reports: a336453 部署回测 | **保护**：investigate |
| `investigate/executor-units-verify-20261215` | `a56194f2` | no | no | 1 | docs(executor): verify lease units | **保护**：investigate |

计数核对：15 = 2 (基线) + 1 (备份已合) + 1 (备份含独有) + 4 (investigate 保护) + 8 (待人工判断)

## 3. 保护清单（7 支）

| 类别 | 分支 | 原因 |
|---|---|---|
| 基线 | `main`、`beta` | 基线，永不删 |
| 备份 | `origin/colab-lab-backup-20261207` | 已合 beta，备份，永不删 |
| 备份 | `colab-lab-backup-20261207-local` | 含 3 独有提交，备份，永不删 |
| investigate | `investigate/colab-beta-ready-d29ca34-20261215` | investigate，保留 |
| investigate | `investigate/colab-beta-ready-dab7ddf-20261215` | investigate，保留 |
| investigate | `investigate/colab-deploy-backtest-a336453-20261215` | investigate，保留 |
| investigate | `investigate/executor-units-verify-20261215` | investigate，保留 |

## 4. 待人工判断清单（8 支，不盲删）

| 分支 | tip | 独有提交数 | 样例提交 | 建议 |
|---|---|---|---|---|
| `fix/cleanup-colab16-20261220` | `4738c1f2` | 1 | chore: report cleanup scan results | owner 决定归档或合并 |
| `fix/cleanup-colab5-20261219-fresh` | `30476b04` | 1 | docs(reports): CLEANUP-COLAB5-DONE | owner 决定归档或合并 |
| `fix/colab-beta-main-audit-20261218` | `c458650b` | 1 | docs(audit): beta/main relationship audit | owner 决定归档或合并 |
| `fix/cred-beta-push-retest-20261216` | `98bc1420` | 4 | docs/test(cred): beta push retest | owner 决定归档或合并 |
| `fix/cred-lane-bridge-version-20261215` | `c80f2ce0` | 2 | docs/fix(cred): lane bridge version | owner 决定归档或合并 |
| `fix/executor-units-backtest-20261215` | `17a592ef` | 1 | executor backtest __EXECUTOR_UNITS__ | owner 决定归档或合并 |
| `fix/merge-colab-batch-cg-20261220` | `d61a917c` | 1 | docs(reports): merge-colab-batch-cf | owner 决定归档或合并 |

以上均对 main/beta `ahead > 0`，无祖先合并证明；需 owner 决定合并、归档或另行批准删除。**不盲删，不盲合**。

## 5. lane7054 merge-colab-ce2 cancelled 判定

- **当前远端**：`git ls-remote --heads origin` 中 **不存在** `merge-colab-ce2`、`lane7054`、`colab-ce2` 等名分支。
- **结论**：本轮无该 lane 的分支需判定；若后续 lane-notify 触及 lane7054，应按其实际内容判断（独有内容是否已并入主干，是否有冲突，是否在飞）。本轮标记为“不适用/无该分支”。

## 6. 删除执行与复核

可删公式：`(main 祖先 OR beta 祖先) AND 非保护 AND 仍在 ls-remote`

| 项 | 结果 |
|---|---|
| main 的祖先 | `main`、`colab-lab-backup-20261207` |
| beta 的祖先 | `beta`、`colab-lab-backup-20261207` |
| 祖先已合且非保护（删除候选） | **0** |
| 本轮已删 | **0** |
| 403 清单 | **空**（未执行删除，无 403） |
| 失败清单 | **空**（未执行删除） |
| 删后 `ls-remote` 复核 | 仍 **15** 支，与清理前一致 |

说明：唯一已合的非基线分支是备份支 `colab-lab-backup-20261207`，已按保护处理，故本轮不删除任何远端分支。

## 7. 冒烟节

纯报告批，未改模块；真跑相关 CLI 与测试如下（均已脱敏，无凭据）。

模块/入口：`git ls-remote`（本批核心操作）、`tests/test_env_report.py`、`python3 -m harness env-report`。

```text
$ cd /work/colab-cleanup34-1748 && git ls-remote --heads origin | wc -l
15
lsremote_rc=0
```

```text
$ cd /work/colab-cleanup34-1748 && python3 -m pytest tests/test_env_report.py -q
.........FF.                                                             [100%]
FAILED tests/test_env_report.py::CollectHostTest::test_keys_present
FAILED tests/test_env_report.py::CollectHostTest::test_runtime_quirks_keys
2 failed, 10 passed in 18.41s
pytest_rc=1
```

2 个失败为**既有环境口径**，非本批引入：测试硬编码 Python `3.11`（本机 `3.13.18`），且断言本机无 `/content`（本执行端存在 `/content`）；仓库历史报告已多次记录同一对失败。

```text
$ cd /work/colab-cleanup34-1748 && python3 -m harness env-report --skip-net --quiet --out /tmp/lane-cleanup-colab34/env.json
cli_rc=3
```

`--quiet` 无 stdout；`env.json` 已写出，`schema=colab-lab/env_report/1`，`gpu_name=None`。`rc=3` 是代码文档化的“无 GPU”退出码（`tests/test_env_report.py::MainTest::test_main_no_gpu_returns_3_and_writes_report` 通过），CLI 真实启动并走完了采集/写报告关键路径。

## 8. 新问题节

无新增阻断性新问题。已知既有 2F（`test_env_report` 的 Python 版本与 `/content` 环境假设）不阻塞本批纯报告清理。

## 9. 推送与自核

- 本报告支：`fix/cleanup-colab34-20261220`（只推此支；未推 main/beta）。
- 推送后以 `git ls-remote origin refs/heads/fix/cleanup-colab34-20261220` 自核 head，结果见本 lane 的 done 通知（含 commit）。