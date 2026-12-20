# MERGE-COLAB-B-DONE（colab-lab）

- Lane：`fix/merge-colab-batch-20261221b`
- Marker：`MERGE-COLAB-B-DONE`
- 仓库：`stickland1101/colab-lab`（origin 经 `insteadOf` 走 broker）
- 目标：`beta`；合入前 `bbf7189`，本报告提交时远端仍为 `bbf7189`（beta push 403）
- 源支：`fix/kaggle-successor-push-backoff-20261221` @ `8960bbc`（任务号 7345，源报告冒烟 PASS）
- 隔离 worktree：`/work/colab-lab-lane-merge-colab-batch-20261221b-20261220T231359Z-d48725`
- 会话临时目录：`/tmp/lane-merge-colab-batch-20261221b-20261220T231359Z-d48725`
- 性质：merge 批 B。源支是 `beta` 的直接后继（beta 为祖先，ahead=1），本地 `--ff-only` 合入成功；beta 推送与源支删除均被服务端 403 拒绝，按实记录。

## 0. Gate0

| 检查 | 实测 | 判定 |
|---|---|---|
| `/work` 正面证实 | `ls -la /work` 存在且含 provisioned repo；`pwd` → `/work/colab-lab` | PASS |
| 主机 | `hostname` → `fcb60708248d`（12 位 hex，**不单独证明沙箱**；以 `/work` 存在为正面证据） | 记录 |
| 磁盘 | `df -h /work` → overlay 108G，可用约 104G（≥ 20G） | PASS |
| remote 走 broker | `insteadOf` 4 条（GitHub HTTPS / `git@github.com:` / CNB HTTPS / `git@cnb.cool:`）；`origin=https://code.stickland.top/.../github/stickland1101/colab-lab.git`；未匿名克隆私仓 | PASS |
| 隔离 | 从 provisioned `/work/colab-lab` 建独立 worktree（唯一时间戳+随机后缀），合入/推送均在此进行 | PASS |

- 共享 checkout 未用于合入或推送。一次带环境变量笔误的预合并冒烟命令曾在共享 checkout 的 detached 源支上执行（只写会话 TMPDIR，未改文件/未提交）；随即 `git checkout main` 复原，并在隔离 worktree 重跑。共享 checkout 当前 `## main...origin/main`。

## 1. 合并前核验

### 1.1 ls-remote 核头

```text
$ git ls-remote origin refs/heads/beta refs/heads/fix/kaggle-successor-push-backoff-20261221
bbf718915bde25ce2277a671b785761b18acaea1	refs/heads/beta
8960bbc7f803f5228fbf970009c5106af6d38553	refs/heads/fix/kaggle-successor-push-backoff-20261221
```

### 1.2 祖先 / 独有内容

```text
$ git merge-base --is-ancestor origin/beta origin/fix/kaggle-successor-push-backoff-20261221
rc=0                       # beta 是源支祖先
$ git merge-base origin/beta origin/fix/kaggle-successor-push-backoff-20261221
bbf718915bde25ce2277a671b785761b18acaea1
$ git log --oneline -2 origin/fix/kaggle-successor-push-backoff-20261221
8960bbc fix(kaggle): count successor push failures toward attempts/backoff (KAGGLE-SUCCESSOR-PUSH-BACKOFF-DONE)
bbf7189 docs(kaggle): verify autostart #4 first-push, attempts, and CLI chain (KAGGLE-AUTOSTART-VERIFY4-DONE)
```

净改动（源支相对 beta）：`harness/kaggle_lease.py`、`tests/test_kaggle_lease.py`、`reports/kaggle-successor-push-backoff-20261221.{md,py}`（4 files，+330/-13）。可 fast-forward，无冲突面。

### 1.3 合并前冒烟（源支 tip，隔离 worktree）

模块：`harness/kaggle_lease.py`（`KaggleLeaseController.reconcile` + 真 `CliKaggleApi` 子进程链；仅最外层 `kaggle` 可执行为桩）。

```text
$ cd /work/colab-lab-lane-merge-colab-batch-20261221b-20261220T231359Z-d48725
$ git checkout --detach origin/fix/kaggle-successor-push-backoff-20261221
$ TMPDIR=/tmp/lane-merge-colab-batch-20261221b-20261220T231359Z-d48725 \
    python3 reports/kaggle-successor-push-backoff-20261221.py
[kaggle-lease ...] retired id=smoke-user/bridge-kaggle-balsercamps-1-20270115T080000 reason=queue_timeout lost=True
SUCCESSOR_PUSH_BACKOFF attempts=1 backoff_s=30 next_in_s=30 pushes_after_fail=2 window_pushes=0 retry_started=1 successor_live=1
SMOKE RC=0
PRE_MERGE_SMOKE_RC=0
```

## 2. 合入

```text
$ git checkout fix/merge-colab-batch-20261221b
$ git merge --ff-only origin/fix/kaggle-successor-push-backoff-20261221
Updating bbf7189..8960bbc
Fast-forward
 harness/kaggle_lease.py                           |  40 +++--
 reports/kaggle-successor-push-backoff-20261221.md |  86 ++++++++++
 reports/kaggle-successor-push-backoff-20261221.py | 193 ++++++++++++++++++++++
 tests/test_kaggle_lease.py                        |  24 ++++
 4 files changed, 330 insertions(+), 13 deletions(-)
MERGE_RC=0
POST_HEAD=8960bbc7f803f5228fbf970009c5106af6d38553
```

- 合入一次，0 冲突，无跳过项。未合 `main`。

## 3. 合后冒烟

### 3.1 真实 smoke（模块：`harness/kaggle_lease.py`）

```text
$ cd /work/colab-lab-lane-merge-colab-batch-20261221b-20261220T231359Z-d48725
$ TMPDIR=/tmp/lane-merge-colab-batch-20261221b-20261220T231359Z-d48725 \
    python3 reports/kaggle-successor-push-backoff-20261221.py
[kaggle-lease ...] retired id=smoke-user/bridge-kaggle-balsercamps-1-20270115T080000 reason=queue_timeout lost=True
SUCCESSOR_PUSH_BACKOFF attempts=1 backoff_s=30 next_in_s=30 pushes_after_fail=2 window_pushes=0 retry_started=1 successor_live=1
SMOKE RC=0
POST_MERGE_SMOKE_RC=0
```

### 3.2 定向回归（补充，不作为 smoke 判定）

```text
$ TMPDIR=... python3 -m pytest -q -p no:cacheprovider tests/test_kaggle_lease.py
104 passed in 30.83s
POST_MERGE_PYTEST_RC=0
```

### 3.3 判定

**PASS**：合后真实控制器 + 真 CLI 子进程链冒烟 `RC=0`，定向回归 104 passed。

## 4. 推送与源支删除尝试

| 操作 | 命令 | 结果 |
|---|---|---|
| beta 推送（仅一次） | `git push origin HEAD:beta` | `HTTP 403` / `PUSH_BETA_RC=1`；随后 `ls-remote` 仍 `bbf7189`，远端未变 |
| 源支删除 | `git push origin --delete fix/kaggle-successor-push-backoff-20261221` | `HTTP 403` / `DELETE_SOURCE_RC=1`；源支仍为 `8960bbc` |
| 本报告支 | `git push -u origin fix/merge-colab-batch-20261221b` | 见 lane_notify / 分支头（本报告提交之后执行） |

- 403 清单：beta 推送、源支删除。合入已在本地完成，但 beta 未被远端更新。
- 未直推 `main`，未强推，未删任何已合入分支。

## 5. 新问题（new issues）

- **beta push 403**：`git push origin HEAD:beta` 被服务端拒绝（`RPC failed; HTTP 403`），beta 仍停在 `bbf7189`。需要有 beta 写权限的凭据/通道重推 `8960bbc`。
- **源支删除 403**：`fix/kaggle-successor-push-backoff-20261221` 删除被拒，仍存在。
- 无合并冲突；无测试失败。
- 环境记录：预合并冒烟第一次因 shell 环境变量笔误在共享 checkout 上跑，已立即复原 `main` 并在隔离 worktree 重跑；无文件修改、无提交、无推送。

## 6. 结算

- 合并：`beta`（`bbf7189`）→ `8960bbc`（fast-forward，本地完成）。
- 冒烟：合前/合后真实控制器 smoke 均 `RC=0`；定向 pytest `104 passed`。
- 远端：beta push 403、源支 delete 403，均如实记录；beta 未更新。
- 标记：`MERGE-COLAB-B-DONE`
- 报告支：`fix/merge-colab-batch-20261221b`
