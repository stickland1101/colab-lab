# MERGE-COLAB-D-DONE（colab-lab）

- Lane：`fix/merge-colab-batch-d-20261221`
- Marker：`MERGE-COLAB-D-DONE`
- 仓库：`stickland1101/colab-lab`（origin 经 `insteadOf` 走 capability broker）
- 目标：`beta`；合入前 `f5a4004`，合入后 `aa5e176`
- 源支：`fix/colab-dedup-inventory-20261221` @ `aa5e176`（任务 7460；**纯报告**，34 克隆组：harness 8 + tests 26）
- 隔离目录：`/work/colab-d-1418`
- 会话临时目录：`/tmp/lane-colabd-1418/`
- 性质：merge 批 D。源支是 `beta` 的直接后继（`beta` 为祖先，ahead=2）；本地 `--ff-only` 合入；`beta` 只推送一次。

## 0. Gate0

| 检查 | 实测 | 判定 |
|---|---|---|
| hostname 不是控制面 `hcss-ecs-47d5` | `eb45f7b22a44`（12 位 hex，按规则**不单独**证明沙箱） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work` 存在；`/work/colab-lab`、新建 `/work/colab-d-1418` 均为 git 仓 | PASS |
| remote 经 `insteadOf` 指向 `code.stickland.top` broker | 全局 4 条 rewrite（GitHub HTTPS / `git@github.com:` / CNB HTTPS / `git@cnb.cool:`）；origin 显示 broker URL | PASS |
| df 充足 | `df -h /work`：overlay 108G，可用约 104G | PASS |
| 隔离 | 独立 clone `/work/colab-d-1418`，未用共享 checkout | PASS |

凭据只来自既有 broker/env 通路；本报告不含任何凭据值。

## 1. 合并前核验

### 1.1 ls-remote 核头

```text
$ git ls-remote origin refs/heads/beta refs/heads/fix/colab-dedup-inventory-20261221 refs/heads/main
f5a4004a970794f4ba81238e00b7c3b22f5ba150	refs/heads/beta
aa5e1762f6bfff27452b7721f26ba6a92a5d0850	refs/heads/fix/colab-dedup-inventory-20261221
9af86124c9705bd07076aa38851394d3dedfccd3	refs/heads/main
LSREMOTE_RC=0
```

任务给的期望头 `aa5e176` 与实核一致。

### 1.2 祖先 / 独有

```text
$ git merge-base --is-ancestor origin/beta origin/fix/colab-dedup-inventory-20261221
IS_ANCESTOR_RC=0            # beta 是源支祖先
$ git merge-base origin/beta origin/fix/colab-dedup-inventory-20261221
f5a4004a970794f4ba81238e00b7c3b22f5ba150
$ git rev-list --left-right --count origin/beta...origin/fix/colab-dedup-inventory-20261221
0	2                       # beta 独有 0；源支独有 2
$ git log --oneline --no-decorate origin/beta..origin/fix/colab-dedup-inventory-20261221
aa5e176 docs: finalize dedup inventory (DONE marker, verified counts)
c7191b9 docs: dedup inventory checkpoint (hypotheses + family quantification)
$ git diff --stat origin/beta...origin/fix/colab-dedup-inventory-20261221
 reports/dedup-inventory-20261221.md | 295 ++++++++++++++++++++++++++++++++++++
 1 file changed, 295 insertions(+)
```

净改动只有 1 个 Markdown 报告，无代码、无模板、无测试改动。

### 1.3 no-op 清理清单

对现存 merge 批报告支逐一核祖先（完整 DAG，commit-only 只读核查）：

| 分支 | 头 | 对 beta | 处理 |
|---|---|---|---|
| `fix/merge-colab-batch-cg-20261220` | `d61a917` | 祖先 | no-op，不重复合并 |
| `fix/merge-colab-batch-ci-20261220` | `1d2dd15` | 祖先 | no-op，不重复合并 |
| `fix/merge-colab-batch-cj-20261220` | `8ddc2e9` | 祖先 | no-op，不重复合并 |
| `fix/merge-colab-batch-ck-20261221` | `265d7dd` | 祖先 | no-op，不重复合并 |

其余远端分支不在本批 D 的源支清单内，未合、未删（含 `fix/merge-colab-batch-cl-20261221`、`fix/merge-colab-batch-20261221b`、`fix/lease-relay-supply-20261221` 等）。

## 2. 合入

```text
$ git merge --ff-only origin/fix/colab-dedup-inventory-20261221
Updating f5a4004..aa5e176
Fast-forward
 reports/dedup-inventory-20261221.md | 295 ++++++++++++++++++++++++++++++++++++
 1 file changed, 295 insertions(+)
 create mode 100644 reports/dedup-inventory-20261221.md
MERGE_RC=0
POST_HEAD=aa5e1762f6bfff27452b7721f26ba6a92a5d0850
```

- 合入一次，0 冲突，无跳过项；未合 `main`。
- 非报告路径等价：`git diff --stat f5a4004..aa5e176 -- . ':(exclude)reports'` 为空（`NON_REPORT_DIFF_RC=0`）。

## 3. 合后整树等价门（pytest）

命令（隔离目录，后台跑完整套）：

```text
$ cd /work/colab-d-1418
$ TMPDIR=/tmp/lane-colabd-1418/tmp python3 -m pytest -q -p no:cacheprovider tests
25 failed, 2454 passed, 9 skipped, 4 warnings, 68 subtests passed in 832.38s (0:13:52)
POST_MERGE_PYTEST_RC=1
```

2488 collected。25 个失败逐一核对是否既存：

```text
$ git worktree add --detach /tmp/lane-colabd-1418/baseline f5a4004
$ cd /tmp/lane-colabd-1418/baseline
$ TMPDIR=/tmp/lane-colabd-1418/tmp python3 -m pytest -q -p no:cacheprovider <25 个失败 test id>
25 failed in 2.92s
BASELINE_REDS_RC=1
```

- 合后失败的 25 个 test id 在**合入前** `f5a4004` 上同样 25 failed，集合一致 → **既存红，非本批引入**。
- 分类：21 个 `ModuleNotFoundError: No module named 'mcp_server_colab_exec'`（环境缺依赖）；4 个环境/断言相关（`test_config` 的 HOME `/tmp` vs `/root`、`test_env_report` ×2、`test_okx_sweep_lifecycle`）。
- 等价判定：**PASS（整树等价）**；套件整体为 RED 仅因既存环境红，与纯报告合入无关。合入前后代码树逐字节相同，仅多一个未被测试 import 的 Markdown 报告。

## 4. 冒烟

- 模块：**无**（纯报告；未改任何产品模块）。
- 三态：**N/A（模块冒烟）**；**PASS（真实 CLI --help）**。

真实调用：

```text
$ cd /work/colab-d-1418
$ python3 harness/kaggle_lease.py --help
usage: python3 harness/kaggle_lease.py [-h] [--config CONFIG]
                                       [--state-dir STATE_DIR]
                                       [--lease-file LEASE_FILE]
                                       [--claim-url CLAIM_URL]
                                       [--nonce-channel {dataset,env,secrets}]
                                       {status,tick,run,smoke-list,stop} ...
    Kaggle batch kernel 租约控制器（batch，非常驻 kernel）
HELP_RC=0
```

补充：`harness/rotation_controller.py`、`harness/executor_lease.py` 是库模块（无 `__main__`/argparse），以脚本方式执行 `--help` 均为 rc=0 且无输出，**不计作冒烟**。

## 5. 推送 / 源支删除 / 403 清单

| 操作 | 命令 | 结果 |
|---|---|---|
| beta 推送（仅一次） | `git push origin HEAD:beta` | `f5a4004..aa5e176  HEAD -> beta` / `PUSH_BETA_RC=0` |
| beta 核头（推后自核） | `git ls-remote origin refs/heads/beta` | `aa5e1762f6bfff27452b7721f26ba6a92a5d0850	refs/heads/beta` |
| 源支删除尝试 | `git push origin --delete fix/colab-dedup-inventory-20261221` | `- [deleted]` / `DELETE_SOURCE_RC=0` |
| 源支复核 | `git ls-remote origin refs/heads/fix/colab-dedup-inventory-20261221` | 空（已删除） |

- **403 清单：空**（beta 推送、源支删除均未出现 403）。
- 推送前远端 beta 为 `f5a4004`，本地为 `aa5e176`；非强推，无并发冲突。
- `main` 未动：`9af86124c9705bd07076aa38851394d3dedfccd3`。
- 报告支 `fix/merge-colab-batch-d-20261221`：已推；最终头以推送后 `git ls-remote` 为准（见 lane_notify）。

## 6. 新问题

1. 全量 pytest 耗 `13:52`，且存在 **25 个既存红**（21 个缺 `mcp_server_colab_exec`，4 个环境/断言相关）；不是本批引入，但会长期掩盖真实回归。
2. 源支删除**未被拒绝**（`DELETE_SOURCE_RC=0`），broker 当前允许删 `fix/*`；与历史批次记录的 403 预期不同。
3. no-op 批次支 `cg/ci/cj/ck` 仍在远端；本批不删，避免撤回其它 lane 已恢复的 ref。
4. 仓内无通用 `PLAN.md`，欠账只能记在本报告 §7。

## 7. 全流程资源与欠账（PLAN）

| 资源 | 本次状态 | 不存在怎么办 | 欠账/PLAN |
|---|---|---|---|
| `/work` | 存在 | 不存在即 BLOCKED、零写停 | 无 |
| `/work/colab-d-1418` | 开始时不存在 | 先查 `insteadOf`，再隔离 clone；仍不通则 blocked | 已由隔离 clone 创建 |
| `/tmp/lane-colabd-1418/` | 开始时不存在 | 创建会话目录并 checkpoint | 已创建 |
| `/tmp/lane-colabd-1418/ancestry.git` | 新建（commit-only，576K） | 仅用于精确祖先核查，不取 blob | 用完保留为证据，可清理 |
| `/tmp/lane-colabd-1418/baseline` | 临时 worktree | 用于既存红复核 | 已 `git worktree remove` |
| `/work/colab-lab` | 存在（main `9af8612`） | 无 | 未用于合入/推送 |
| 目标仓 remote | broker URL | `insteadOf` 缺失时手动补 rewrite 后验证 | 无 |
| PLAN 文件 | 仓内无通用 `PLAN.md` | 欠账写入本报告 §7 | 建议新增 `docs/PLAN.md` |
| 全量 pytest | 2488 tests，13:52 | 超时则后台跑并记录 | 建议拆分/并行；首轮前台跑在 ~50% 处超时（1400s），已改为后台完成 |
| beta 删除权限 | 允许删 `fix/*` | 403 则记清单 | 若需保护证据支，应由 broker 收紧或改用保留策略 |

## 8. 结算

- 合并：`beta` `f5a4004` → `aa5e176`（fast-forward）。
- beta head：`aa5e1762f6bfff27452b7721f26ba6a92a5d0850`（推送后 `ls-remote` 自核一致）。
- 冒烟：模块冒烟 **N/A（纯报告）**；真实 CLI `harness/kaggle_lease.py --help` **PASS rc=0**。
- 整树门：全量 pytest `25 failed / 2454 passed / 9 skipped`；25 个失败在合入前同集合复现 → **既存红**，等价判定 **PASS**。
- 403 清单：**空**；源支 `fix/colab-dedup-inventory-20261221` 已删除。
- 标记：`MERGE-COLAB-D-DONE`
- 报告支：`fix/merge-colab-batch-d-20261221`
