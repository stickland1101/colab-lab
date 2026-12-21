# MERGE-COLAB-B-DONE（colab-lab）

- Lane：`fix/merge-colab-batch-20261221b`
- Marker：`MERGE-COLAB-B-DONE`
- 仓库：`stickland1101/colab-lab`（origin 经 `insteadOf` 走 broker）
- 目标：`beta`；合入前 `40e5d39`，合入并推送后 `ea42bfb`
- 源支：`fix/kaggle-verify7-20261221` @ `ea42bfb`（任务 7405 已结算；源报告 `KAGGLE-VERIFY7-DONE`）
- 隔离目录：`/work/colab-merge-b-1048`
- 会话临时目录：`/tmp/lane-fix-merge-colab-batch-20261221b`
- 性质：merge 批 B。源支是 `beta` 的直接后继（beta 为祖先，ahead=2），本地 `--ff-only` 合入成功；beta 已推送一次，源支已删除。

## 0. Gate0

| 检查 | 实测 | 判定 |
|---|---|---|
| `/work` 正面证实 | `/work` 存在，含 provisioned repo（`bridge`、`colab-lab` 等）；隔离目录建在 `/work` 下 | PASS |
| 主机 | `hostname` → `89140bf74f25`（12 位 hex，**不单独证明沙箱**；以 `/work` 存在为正面证据） | 记录 |
| 磁盘 | `df -h /work` → overlay 108G，可用约 106G（≥ 20G） | PASS |
| remote 走 broker | `insteadOf` 4 条（GitHub HTTPS / `git@github.com:` / CNB HTTPS / `git@cnb.cool:`）；`origin=https://code.stickland.top/.../github/stickland1101/colab-lab.git`；未匿名克隆私仓、未直连 github | PASS |
| 隔离 | 独立 clone `/work/colab-merge-b-1048`，合入/冒烟/推送均在此进行 | PASS |

## 1. 合并前核验

### 1.1 ls-remote 核头

```text
$ git ls-remote origin refs/heads/beta refs/heads/fix/kaggle-verify7-20261221
40e5d3953a4981cabcc53e96cd9b5e014f0909f8	refs/heads/beta
ea42bfb2bcb95c2d3b6ed82a9f2643299b587479	refs/heads/fix/kaggle-verify7-20261221
```

### 1.2 祖先 / 独有内容

```text
$ git merge-base --is-ancestor origin/beta origin/fix/kaggle-verify7-20261221
rc=0                       # beta 是源支祖先
$ git merge-base origin/beta origin/fix/kaggle-verify7-20261221
40e5d3953a4981cabcc53e96cd9b5e014f0909f8
$ git log --oneline -2 origin/fix/kaggle-verify7-20261221
ea42bfb docs(reports): kaggle verify7 real CLI round and relay reconciliation (KAGGLE-VERIFY7-DONE)
bc8b83b fix(kaggle): allocate dynamic slot ports across accounts (KAGGLE-VERIFY7-DONE)
```

净改动（源支相对 beta）：`harness/kaggle_slot_backends.py`、`reports/kaggle-verify7-20261221.{md,py}`、`tests/test_kaggle_lease.py`（4 files，+460/-1）。可 fast-forward，无冲突面。

### 1.3 合并前冒烟（源支 tip，隔离目录）

模块：`harness/kaggle_slot_backends.py`（经 `harness/kaggle_lease.py` 真 CLI tick + `harness/kaggle_autostart.py` 真子进程链；仅最外层 `kaggle` 可执行为桩）。

```text
$ cd /work/colab-merge-b-1048
$ git checkout --detach origin/fix/kaggle-verify7-20261221   # PRE_HEAD=ea42bfb2bcb95c2d3b6ed82a9f2643299b587479
$ TMPDIR=/tmp/lane-fix-merge-colab-batch-20261221b timeout 400 python3 reports/kaggle-verify7-20261221.py
KAGGLE_VERIFY7 cli_round_rc=0 cold_start_started=1 push_fail_attempts=1 backoff_s=30 same_tick_pushes=1 window_pushes=0 autostart_action=launched lease_arg_passed=True state_arg_passed=True child_reaped=True
SMOKE RC=0
PRE_MERGE_SMOKE_RC=0
```

## 2. 合入

```text
$ git checkout -B beta origin/beta
$ git merge --ff-only origin/fix/kaggle-verify7-20261221
Updating 40e5d39..ea42bfb
Fast-forward
 harness/kaggle_slot_backends.py    |   8 +-
 reports/kaggle-verify7-20261221.md | 102 +++++++++++++
 reports/kaggle-verify7-20261221.py | 293 +++++++++++++++++++++++++++++++++++++
 tests/test_kaggle_lease.py         |  58 ++++++++
 4 files changed, 460 insertions(+), 1 deletion(-)
MERGE_RC=0
POST_HEAD=ea42bfb2bcb95c2d3b6ed82a9f2643299b587479
```

- 合入一次，0 冲突，无跳过项。未合 `main`。

## 3. 合后冒烟

### 3.1 真实 smoke（模块：`harness/kaggle_slot_backends.py`）

```text
$ cd /work/colab-merge-b-1048
$ TMPDIR=/tmp/lane-fix-merge-colab-batch-20261221b timeout 400 python3 reports/kaggle-verify7-20261221.py
KAGGLE_VERIFY7 cli_round_rc=0 cold_start_started=1 push_fail_attempts=1 backoff_s=30 same_tick_pushes=1 window_pushes=0 autostart_action=launched lease_arg_passed=True state_arg_passed=True child_reaped=True
SMOKE RC=0
POST_MERGE_SMOKE_RC=0
```

### 3.2 定向回归（补充，不作为 smoke 判定）

```text
$ TMPDIR=/tmp/lane-fix-merge-colab-batch-20261221b timeout 500 python3 -m pytest -q -p no:cacheprovider tests/test_kaggle_lease.py
107 passed in 14.00s
POST_MERGE_PYTEST_RC=0
```

### 3.3 判定

**PASS**：合后真实控制器 + 真 CLI 子进程链冒烟 `RC=0`，定向回归 `107 passed`。

## 4. 推送与源支删除

| 操作 | 命令 | 结果 |
|---|---|---|
| beta 推送（仅一次） | `git push origin HEAD:beta` | `40e5d39..ea42bfb` / `PUSH_BETA_RC=0` |
| beta 核头 | `git ls-remote origin refs/heads/beta` | `ea42bfb2bcb95c2d3b6ed82a9f2643299b587479` |
| 源支删除 | `git push origin --delete fix/kaggle-verify7-20261221` | `- [deleted]` / `DELETE_SOURCE_RC=0` |
| 源支复核 | `git ls-remote origin refs/heads/fix/kaggle-verify7-20261221` | 空（已删除） |

- 403 清单：beta 推送、源支删除均**无** 403。仅本报告支首次 `--force-with-lease` 推送被 403（服务端禁 force）；改在远端 tip 上合并后 fast-forward 推送成功：`f2a5f9f..ffd388e`。
- `main` 未动：`d1fe1e090bff83540d22a0e8b74f3a7de00e20c5`。
- 本报告支 `fix/merge-colab-batch-20261221b`：`f2a5f9f..ffd388e`（fast-forward，`PUSH_LANE_RC=0`）。

## 5. Kaggle supply evidence

静态口径（本次在合入后的树上实测）：

| 项 | 值 | 来源 |
|---|---|---|
| 启用账号 / 并发槽位（active） | `balsercamps`，`max_concurrent=5`（`cozzy1146` disabled） | `harness/kaggle-accounts.json` |
| relay 模板（relay） | 5 份：`kaggle-balsercamps`、`-2`…`-5` | `harness/relay-backends/kaggle-*.json` |
| backend 端口 | 19018、19020、19021、19022、19023 | 同上 `listen.backend` |
| relay 组 | 单一 `18882` | 同上 `listen.relay` |
| agents 名单 | 每份 `["pi"]` | 同上 `agents` |
| sessions 容量 | 每份 `max=2` | 同上 `sessions.max` |
| 理论上限 | 5 个 agent 名 / 10 个 session | 5×1 / 5×2 |

- active 槽位：**5**；relay 模板：**5**；relay 组：**1**（`18882`）。
- 现网 live relay agents 实数：**UNKNOWN**（本沙箱不可得）。verify7 的证据：`relay-status.json` 在 `/tmp`、`/root` 的 bridge 状态目录均缺失；`127.0.0.1:{18882,18881,19018}/v1/agents` → HTTP `000`；`https://code.stickland.top/v1/agents` → `404`；`https://colab.uglycat.cc/v1/agents` → `401`。5 是上限，不是当前在线数；10 是 session 容量，不是台数。

## 6. 新问题（new issues）

- 无新增合并/推送问题；本次无 403、无冲突、无测试失败。
- [ENV][拆分] 现网 relay agents 实数仍不可得，需在 relay 宿主只读 `relay-status.json` / `/v1/agents` 实捞（沿用 verify7 §4 建议）。

## 7. 结算

- 合并：`beta` `40e5d39` → `ea42bfb`（fast-forward），**已推送**。
- beta head：`ea42bfb2bcb95c2d3b6ed82a9f2643299b587479`。
- Kaggle supply：active 槽位 5、relay 模板 5、relay 组 1（18882）、sessions 容量 10；live agents 实数 UNKNOWN。
- 冒烟：合前/合后真实 CLI smoke 均 `RC=0`；定向 pytest `107 passed`。
- 源支 `fix/kaggle-verify7-20261221` 已删除。
- 标记：`MERGE-COLAB-B-DONE`
