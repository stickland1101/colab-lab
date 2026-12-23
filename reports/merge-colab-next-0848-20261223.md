# merge-colab-next-0848：合并 fix/colab-supply-r7-0818-20261223（8204）入 beta

- Lane：`merge-colab-next-0848-0848`（任务分支 `fix/merge-colab-next-0848-20261223`）
- Marker：`MERGE-COLAB-NEXT-0848-DONE`
- 合入源：`fix/colab-supply-r7-0818-20261223` @ `e3d5717`（已结算待合，8204）
- 目标：`beta`
- 合并提交：`d6c33ab`（no-ff）
- 状态：**已合并入任务分支并推送；beta/main 未直推**，等待主会话整提。

## 头与 no-op 核验（ls-remote 为准）

| ref | 头 |
| --- | --- |
| `origin/beta` | `6561fa48`（任务描述约 `b703e63` 已过时；beta 已被 0818 等推进） |
| `origin/main` | `7fd7cee4` |
| `origin/fix/colab-supply-r7-0818-20261223` | `e3d5717c` |
| `origin/fix/merge-colab-next-0848-20261223` | `d6c33abc`（本 lane 推送） |

- `git merge-base --is-ancestor e3d5717c origin/beta` → rc=1：**非祖先，需合并**。
- `git rev-list --left-right --count origin/beta...e3d5717c` → `9  2`（beta 独有 9，fix 独有 2）。
- 与 beta 独有的 9 个提交无文件重叠（beta 侧改 executor_canary/rotation_controller/r6 报告等），合并没有冲突。

## 整树门（合并后 d6c33ab）

命令：`python3 -m pytest -q -p no:cacheprovider tests`

结果原文：`29 failed, 2561 passed, 9 skipped, 4 warnings, 70 subtests passed in 765.81s`

- 29 个失败在 `origin/beta`（6561fa4，未合并）独立 worktree 上重跑同一批用例：
  `29 failed in 3.32s`，失败集与合并后**完全一致**（diff 为空，IDENTICAL_FAILURE_SET）。
  均为环境性既有失败（google-auth/login/remote_runner 等 `ModuleNotFound`/环境断言），
  **本次合并新增失败 = 0**。
- lint 工具缺口：本环境未安装 ruff/black/mypy（`No module named ...`），
  以 `python3 -m py_compile` 三个改动 py 文件兜底 → OK。欠账：lint 门需在有 dev 依赖的环境补跑。

## 冒烟（真跑，非仅 unit）

改动模块：`harness/supply_watermark.py`。

1. 新增 CLI 冒烟：`python3 tests/smoke_supply_watermark_realrows_20261223.py` → rc=0
   输出：`SMOKE_OK` + `{"cmd_rc": 0, ..., "unknown_groups": 1}`（真实临时 relay-status.json，走 `--json`）。
2. 文本模式 CLI：`python3 harness/supply_watermark.py --relay-status <tmp>/relay.json --now 1790000000` → rc=0
   输出：`supply ts=1790000000 fresh=True observed={'colab': 1, 'kaggle': 1} unknown_groups=0`。
3. 定向回归：`pytest -q tests/test_supply_watermark_realrows_20261223.py tests/test_colab_supply_thin2_20261221.py tests/smoke_supply_watermark_alert_20261223.py tests/smoke_colab_supply_thin2_20261221.py` → `9 passed`。

## 登记面清单

- registry/env 登记：**无**。改动是供给水位的读侧归属判据，不新增/读取环境变量，
  不写 registry、不写状态（`git diff` 无 `environ/getenv` 行）。
- 双写面：**无**。无持久化写入，只有采样与输出；无双写一致性问题。
- schema/表登记：**无**。不涉及数据库表或 JSON schema 版本字段。
- 与在飞/已结算未合支冲突面：供相关分支（r6=5d776d3、thin-verify=9159e01、
  lease-relay-supply=cdc2936、refill-closure=23cfe2a、kaggle-supply=930657e、
  merge-thin3=6a2cdd9、beta-promote-prep=f0b214d）均**不**触碰
  `harness/supply_watermark.py`（逐支 diff 计数=0）→ 无文件级冲突面。

## beta/main 头与 FF 整提

- `origin/main` = `7fd7cee4`，`origin/beta` = `6561fa48`。
- `git merge-base --is-ancestor origin/main origin/beta` → rc=0：
  **main 是 beta 祖先，FF 整提 main→beta 仍成立**（`main...beta` = `0  50`，main 无独有提交）。
- 合并分支 `d6c33abc` 同样以 main 为祖先（`MAIN_IS_ANCESTOR_OF_MERGED=yes`）。
- 整提清单更新：beta 头未变（6561fa48），合入本 lane 后 beta 将再前进一个 merge 提交；
  main 仍可 FF 到 beta 新头。

## 新问题

- 无功能性问题。环境欠账：lint 工具（ruff/black/mypy）未安装，整树 lint 门未跑。
- 任务描述中的 beta 头 `b703e63` 已过时（实际 `6561fa48`），以 ls-remote 为准，不影响合并。
