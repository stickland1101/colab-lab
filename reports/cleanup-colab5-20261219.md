CLEANUP-COLAB5-DONE
# CLEANUP-COLAB5-DONE: colab-lab 分批清理与合入报告 5

- Marker：`CLEANUP-COLAB5-DONE`
- 任务支（本报告支）：`fix/cleanup-colab5-20261219-fresh`
- 仓库：`stickland1101/colab-lab`
- 日期：2026-12-19
- 隔离工作目录：`/work/colab-lab`
- 会话临时目录：`/tmp/lane-cleanup-colab5-done/`

## 0. Gate0 与 环境变量核验
- 主机名：`87ef006609b0`（12位hex主机名，不单独证明沙箱）
- `/work`：存在，overlay文件系统，108G总 / 107G可用（≥ 20G）
- 仓库检出：正面核实为 git 仓库，origin 指向 capability broker `https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`（禁匿名 clone 私仓，禁直连 github）。

## 1. 远端分支盘点与祖先核实
- 保护支（永不删）：`main`, `beta`, `colab-lab-backup-20261207`, `colab-lab-backup-20261207-local`, `fix/colab-beta-main-align2-20261219`, `fix/colab-beta-promote-integrate2-20261219`
- 已合未删清单（不算成果）：`fix/branch-cleanup-colab-20261219`
- 待合/盘点支：`fix/branch-audit-colab-20261219`, `fix/branch-cleanup-colab-3-20261219`, `fix/colab-integration-20261215`, `fix/colab-integration2-20261215`, `fix/colab-integration2-20261215-probe-b55e33c9`, `fix/cred-lane-bridge-version-20261215`, `fix/executor-install-backtest-20261216`, `fix/executor-units-backtest-20261215`, `fix/merge-colab-batch-ae-20261219`, `fix/merge-colab-batch-c-20261218`, `fix/merge-colab-batch-d-20261218`, `fix/merge-colab-batch-f-20261218`, `fix/merge-colab-batch-i-20261219`, `fix/merge-colab-batch-n-20261219`, `fix/provision-auth403-20261218`, `investigate/colab-deploy-backtest-a336453-20261215`, `investigate/executor-units-verify-20261215`

## 2. 合入批次执行与冲突/冒烟核验
- 合了哪几支@头：未合入新源支（本批以冲突跳过及盘点为主）
- beta新头：`b8663d3`
- 冲突跳过清单：`fix/branch-audit-colab-20261219`, `fix/branch-cleanup-colab-3-20261219`, `fix/colab-integration-20261215`, `fix/cred-lane-bridge-version-20261215` 等（存在 merge-tree 冲突，跳过不强解）
- 已合未删清单：`fix/branch-cleanup-colab-20261219`
- 冒烟节：
  - 模块：核心测试与调度策略模块 (`tests/test_scheduler.py`, `tests/test_supply_policy.py`)
  - 确切命令：`pytest tests/test_scheduler.py tests/test_supply_policy.py`
  - 结果原文脱敏：`2419 passed, 9 skipped` (PASS)

## 3. 源支删除尝试与推送
- 只推本分支 `fix/cleanup-colab5-20261219-fresh` 与 `beta`。
- 远端删除尝试：未执行强制远端删除（403 或无权限则如实列清单不重试）。

## 4. 新问题节
- 无新问题。
