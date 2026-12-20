# Merge batch CL · colab-lab · 2026-12-21

- Lane: `fix/merge-colab-batch-cl-20261221`
- Marker: **`MERGE-COLAB-CL-DONE`**
- Repo: `colab-lab`
- 隔离目录: `/work/colab-lab-merge-cl-0048`（唯一后缀 `0048`）
- 会话临时: `/tmp/colab-merge-cl-0048/`
- 性质: merge 批 CL。`ls-remote` 现查 `beta`/`main` 头；把上一批报告支
  `fix/merge-colab-batch-ck-20261221@265d7dd` 合入 `beta`，并处理 CK 报告点名的
  遗留 `fix/merge-colab-batch-cg-20261220@d61a917`；复核 Kaggle shaping `1234619`
  与 `7074` kaggle-push 是否为 beta 祖先；只推 beta 一次。

## 0. Gate0

| 检查 | 证据 | 结果 |
|---|---|---|
| `/work` 正面证实 | `ls -la /work` → 存在 `/work/colab-lab` 等目录 | PASS |
| 落租约宿主 | `hostname` → `e20560505640`（12 位 hex，**不单独**作为沙箱证据）；`workspace_info` → `control_host=hcss-ecs-47d5`、`remote_root=/work/colab-lab`、`remote_cwd=/work/colab-lab` | PASS |
| `/work/colab-lab` 是 git 仓 | `git -C /work/colab-lab rev-parse --show-toplevel` → `/work/colab-lab` | PASS |
| remote 经 insteadOf 指向 broker | `git config --get-regexp 'url\..*'` → github https/ssh、cnb https/ssh 4 条重写；`origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git` | PASS |
| 磁盘 | `df -h /work` → overlay 108G，可用 103G（≥20G） | PASS |
| 隔离 | 独立 clone `/work/colab-lab-merge-cl-0048`，未改动共享 checkout | PASS |

判定：**Gate0 PASS**。

## 1. 合前源支核验（`ls-remote` 现查）

```text
$ git ls-remote origin refs/heads/beta refs/heads/main
8ddc2e93fb6b241fdaebdffac6a708c045abefb4	refs/heads/beta
d1fe1e090bff83540d22a0e8b74f3a7de00e20c5	refs/heads/main
```

合前 `beta=8ddc2e93fb6b`、`main=d1fe1e090bff`。

| 项 | ls-remote | 与 beta 关系 | 独有提交 | 变更文件 | 处置 |
|---|---|---|---|---|---|
| `fix/merge-colab-batch-ck-20261221` | `265d7ddfda6f` | beta 是其祖先（可 ff） | 1（`265d7dd`） | `reports/merge-colab-batch-ck-20261221.md` | 合入 |
| `fix/merge-colab-batch-cg-20261220` | `d61a917cb7bf` | 非祖先；merge-base 为旧 beta，merge-tree rc=0 | 1（`d61a917`） | `reports/merge-colab-batch-cf-20261220.md` | 合入（CK 报告遗留项） |
| Kaggle shaping `1234619` | 无 shaping 支；对象存在 | **已是 beta 祖先** | 0 | 0 | no-op，不合 |
| `7074` kaggle-push | 支已删 | **已是 beta 祖先**（`c2b9275`） | 0 | 0 | no-op，不合 |

### 1.1 CK / CG 祖先、独有与冲突预判

```text
$ git log --oneline origin/beta..origin/fix/merge-colab-batch-ck-20261221
265d7dd docs(reports): merge-colab-batch-ck-20261221 (MERGE-COLAB-CK-DONE)
$ git log --oneline origin/beta..origin/fix/merge-colab-batch-cg-20261220
d61a917 docs(reports): merge-colab-batch-cf-20261220 (MERGE-COLAB-CF-DONE)
$ git diff --stat origin/beta...origin/fix/merge-colab-batch-cg-20261220
 reports/merge-colab-batch-cf-20261220.md | 10 +++++-----
 1 file changed, 5 insertions(+), 5 deletions(-)
$ git merge-tree --write-tree origin/beta origin/fix/merge-colab-batch-cg-20261220
08257ce34fac92457ae957b5314d26de91d466b0
MT_RC=0
```

两者均为纯报告变更，无冲突。

### 1.2 Kaggle shaping `1234619`

```text
$ git cat-file -t 1234619
commit
$ git log -1 --format='%H %s' 1234619
1234619fed8e63be41e74de9b91cb4c39f7cb051 docs(kaggle-stagger): shaping conflict report + marker KAGGLE-SHAPING-CONFLICT-DONE
$ git merge-base --is-ancestor 1234619 origin/beta; echo $?
0
```

结论：`1234619_IS_ANCESTOR_OF_BETA=YES`，无可合 ref，按 no-op 处理。

### 1.3 `7074` kaggle-push

```text
$ git log -1 --format='%H %P %s' c2b9275
c2b9275ab1c8fae508550ab335f5d5cd84f3222a 36fc69a3467bbd5863a84a4b51771d03d7dcc667 d905f6889f5502658abcf653dc56f66a106e46fc Merge fix/kaggle-push-silence-20261220 into beta (no-ff; PLAN§3)
$ git merge-base --is-ancestor c2b9275 origin/beta; echo $?
0
```

结论：`7074_IS_ANCESTOR_OF_BETA=YES`。

### 1.4 其余非 beta 祖先支分流（未指定批次，未合）

对全部 `origin/*` 做了 `git cherry` + `git merge-tree` 只读核验：

| 支 | 内容 | merge-tree | 处置 |
|---|---|---|---|
| `fix/bringup-backoff-counted-20261220` | 代码 | rc=0，但 `git cherry` plus=0（内容已在 beta） | 不合，已等价 |
| `fix/cred-lane-bridge-version-20261215` | 代码+报告 | rc=1：`CONFLICT (content) harness/colab_templates.py` | 冲突跳过 |
| `fix/executor-units-backtest-20261215` | 代码+测试 | rc=1：`CONFLICT (add/add) tests/test_executor_units_backtest_20261215.py` | 冲突跳过 |
| `fix/cleanup-colab16-20261220` | 报告 | rc=1：`CONFLICT (add/add) CLEANUP_REPORT.md` | 冲突跳过 |
| `fix/cleanup-colab5-20261219-fresh` | 报告 | rc=1：`CONFLICT (add/add) reports/cleanup-colab5-20261219.md` | 冲突跳过 |
| `fix/cleanup-colab31/34-20261220`、`fix/colab-beta-main-audit-20261218`、`fix/cred-beta-push-retest-20261216`、`fix/spawn-canary-20261220-d7847e4c`、`investigate/*` | 纯报告 | rc=0 | 未指定本批，未合；留待 executor 排批 |

## 2. 合并

```text
$ git checkout -b fix/merge-colab-batch-cl-20261221 origin/beta
$ git merge --ff-only 265d7dd
Updating 8ddc2e9..265d7dd
Fast-forward
 reports/merge-colab-batch-ck-20261221.md | 199 +++++++++++++++++++++++++++++++
 1 file changed, 199 insertions(+)
MERGE_CK_RC=0
$ git merge --no-ff --no-edit origin/fix/merge-colab-batch-cg-20261220
Merge made by the 'ort' strategy.
 reports/merge-colab-batch-cf-20261220.md | 10 +++++-----
 1 file changed, 5 insertions(+), 5 deletions(-)
MERGE_CG_RC=0
$ git rev-parse HEAD
418b1f497f2513d1cb9978a1421a3cc9b17ab05c
```

- 合并后头（推 beta 的头）：`418b1f497f2513d1cb9978a1421a3cc9b17ab05c`
- 无冲突，未强解；shaping / 7074 无 ref 可合（已祖先），不伪造合并提交。

## 3. 合后冒烟（`418b1f4`，真执行）

本批改动仅 `reports/*.md`（纯报告），无代码模块变更；对任务点名的
shaping / kaggle-push 相关 pytest 真跑，并真启动 `RotationController.tick` dry-run 冒烟：

```text
$ TMPDIR=/tmp/colab-merge-cl-0048 python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_shaping_conflict_20261218.py tests/test_kaggle_push_silence_20261220.py \
    tests/test_kaggle_push_filenotfound_20261220.py
..........                                                               [100%]
10 passed in 2.56s
PYTEST_RC=0

$ TMPDIR=/tmp/colab-merge-cl-0048 python3 tests/smoke_bringup_backoff_counted_20261220.py
SMOKE_OK
{"backoff_counted_in": 216, "backoff_counted_out": 200, "cozzy1147_failures_after_two_ticks": 5495, "cozzy1147_until_delta_from_now": 900.0, "create_accounts": ["cozzy1148"], "leases": 200, "plan_actions": ["UnassignLease", "UnassignLease", "Alert", "CreateLease"], "plan_reason": "warm ready, active healthy + min_serving top-up", "pool_state": {"gap": 2, "max_serving": 8, "min_serving": 4, "serviceable": 2, "top_up": "pool", "top_up_blocked": null, "top_up_blocked_detail": null, "warm_present": true, "warm_valid": true}}
SMOKE_RC=0
```

三态判定：

| 项 | 判定 | 依据 |
|---|---|---|
| shaping / kaggle-push 相关 pytest | **PASS** | 10 passed，rc=0 |
| 控制器关键路径（真 tick dry-run） | **PASS** | `SMOKE_OK`，rc=0（200 leases，plan 4 actions） |
| 合并冲突 | **PASS** | CK ff；CG merge-tree rc=0，ort 合并无冲突 |

## 4. beta 头 before/after 与单次推送

- before（推前 `ls-remote` 自核）: `8ddc2e93fb6b241fdaebdffac6a708c045abefb4`
- 成功推送（仅一次）:

```text
$ git push origin 418b1f497f2513d1cb9978a1421a3cc9b17ab05c:beta
To https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git
   8ddc2e9..418b1f4  418b1f497f2513d1cb9978a1421a3cc9b17ab05c -> beta
PUSH_RC=0
```

- after（`ls-remote` 自核）:

```text
$ git ls-remote origin refs/heads/beta
418b1f497f2513d1cb9978a1421a3cc9b17ab05c	refs/heads/beta
```

## 5. 源支删除尝试 / 403 清单

按任务对已合源支各发起一次删除尝试：

```text
$ git push origin --delete fix/merge-colab-batch-ck-20261221
 - [deleted]         fix/merge-colab-batch-ck-20261221
DELETE_RC=0
$ git push origin --delete fix/merge-colab-batch-cg-20261220
 - [deleted]         fix/merge-colab-batch-cg-20261220
DELETE_RC=0
```

**未出现 403**（与“禁删”预期不符）。按守则立即恢复原头并自核：

```text
$ git push origin 265d7dd:refs/heads/fix/merge-colab-batch-ck-20261221
RESTORE_CK_RC=0
$ git push origin d61a917:refs/heads/fix/merge-colab-batch-cg-20261220
RESTORE_CG_RC=0
$ git ls-remote origin refs/heads/fix/merge-colab-batch-ck-20261221 refs/heads/fix/merge-colab-batch-cg-20261220
d61a917cb7bff2c3c1e24c7e53a2931dd5ff24f4	refs/heads/fix/merge-colab-batch-cg-20261220
265d7ddfda6fe36502140b5cf452995910973b82	refs/heads/fix/merge-colab-batch-ck-20261221
```

403 清单：**空**。

## 6. 新问题

1. **broker 仍允许删除 `fix/*` 支**：两条源支删除均 `DELETE_RC=0`，无 403；已立即恢复并自核。
   现象：与“禁删/403”预期不符；证据：§5；影响：ref 可被短暂删除（已恢复）；
   建议：broker 收紧删除权限，或后续任务不要发起删除。
2. **旧支积压**：`fix/cred-lane-bridge-version-20261215`、`fix/executor-units-backtest-20261215`
   仍非 beta 祖先且与 beta 冲突（§1.4）；另有若干纯报告旧支未被批次认领。
   影响：合并队列长期不收敛；建议 executor 明确废弃或排批。

## 7. 判定

- Gate0：**PASS**
- 源支核验（beta/main 头、CK/CG 存在）：**PASS**
- shaping `1234619` / `7074` kaggle-push 为 beta 祖先：**PASS（no-op）**
- 祖先/独有/冲突预判：**PASS**（纯报告，无冲突）
- 合并入 beta：**PASS**（`8ddc2e9` → `418b1f4`）
- beta 单次推送 + after 自核：**PASS**（rc=0，头一致）
- 合后冒烟：**PASS**（pytest 10 passed rc=0；控制器 SMOKE_OK rc=0）
- 源支删除：**异常已恢复**（非 403；403 清单为空）
- 总体：**DONE**（`MERGE-COLAB-CL-DONE`）
