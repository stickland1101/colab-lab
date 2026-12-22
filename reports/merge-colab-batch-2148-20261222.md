# merge 批 2148 · colab-lab · 7951 + 7955 合 beta

- 任务：`fix/merge-colab-batch-20261222-2148`
- 本支：`fix/merge-colab-batch-20261222-2148`
- marker：`MERGE-COLAB-BATCH-2148-DONE`
- 性质：单写者 merge 批，只合 `beta`；不合 `main`，不部署。
- `beta` before：`55ef46a1525029eb970b6d06202d445e214dec4d`
- 源支：
  - 7951：`fix/colab-kaggle-autostart-check-20261222@c274ebaf98b274f2aed7b4ae4c864ee0d1044a64`（回归夹具 + 文档 + 报告；真 entrypoint 冷启/重启冒烟）
  - 7955：`fix/colab-supply-thinning-check-20261222@a6699e07dc7bbab7d7094f40cc0d8b700033522f`（rotation 修复 + 回归/冒烟 + 报告）

## 0. Gate0 正面核验

| 项 | 实测 | 判定 |
|---|---|---|
| hostname | `85f8c0c22a7e`（12-hex 不单独作为沙箱证明；本会话按租约宿主运行） | PASS |
| `/work` | 存在；`/work/colab-lab` 是 git 工作区（`git rev-parse --is-inside-work-tree` = `true`） | PASS |
| remote | `origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git` | PASS |
| `insteadOf` | 4 条：GitHub HTTPS/SSH、cnb HTTPS/SSH；无匿名直连 github.com | PASS |
| df | overlay 108G，可用 107G（2% used，≥20G） | PASS |
| 凭据 | 全流程走 capability broker；日志/报告/提交不含 token/lease 值 | PASS |
| 隔离目录 | `/work/colab-merge2148`（唯一后缀）；会话临时目录 `/tmp/colab-merge2148-4869`；未共享 checkout | PASS |

## 1. 合前源支核验（`ls-remote` + 隔离 clone）

合前自核：

```text
$ git ls-remote origin refs/heads/beta \
    refs/heads/fix/colab-kaggle-autostart-check-20261222 \
    refs/heads/fix/colab-supply-thinning-check-20261222
55ef46a1525029eb970b6d06202d445e214dec4d  refs/heads/beta
c274ebaf98b274f2aed7b4ae4c864ee0d1044a64  refs/heads/fix/colab-kaggle-autostart-check-20261222
a6699e07dc7bbab7d7094f40cc0d8b700033522f  refs/heads/fix/colab-supply-thinning-check-20261222
```

| 项 | 7951 | 7955 |
|---|---|---|
| head | `c274ebaf`（与任务书一致） | `a6699e07`（与任务书一致） |
| `beta` 是祖先 | `git merge-base --is-ancestor origin/beta <src>` → `rc=0` | 同左，`rc=0` |
| merge-base | `55ef46a`（= `beta` head） | 同左 |
| behind beta | 0 | 0 |
| 独有提交 | 2：`88210ef` test(kaggle)、`c274eba` docs(reports) | 2：`fee0ee9` fix(rotation)、`a6699e0` test+docs |
| 内容足迹 | `docs/DEPLOY.md` +23；`reports/colab-kaggle-autostart-check-20261222.md` +164；`tests/test_kaggle_autostart_deploy_20261222.py` +197 | `harness/rotation.py` +19/−6；`reports/colab-supply-thinning-check-20261222.md` +133；`tests/smoke_colab_supply_thinning_check_20261222.py` +143；`tests/test_pool_scaleout_optimizations.py` +58/−? |
| marker | `COLAB-KAGGLE-AUTOSTART-CHECK-DONE` | `COLAB-SUPPLY-THINNING-CHECK-DONE` |
| 合前复跑 | `pytest tests/test_kaggle_autostart.py tests/test_kaggle_autostart_deploy_20261222.py` → `24 passed in 10.85s`，`rc=0`；真 entrypoint 冷启 `ENTRY_RC=0`，拉起 1 loop + 1 控制器，lease `0600`，`LEFTOVER=0` | `PYTHONPATH=.:harness pytest tests/test_rotation.py tests/test_pool_scaleout_optimizations.py` → `131 passed, 8 subtests passed in 1.33s`，`rc=0`；`smoke_colab_supply_thinning_check_20261222.py` → `SMOKE_OK`，`rc=0` |
| 结论 | 可合 | 可合 |

## 2. 合并（不强合、无冲突）

- 合前 `git merge-tree --write-tree origin/beta <src>`：7951 `rc=0`（tree `b26b9b0`）、7955 `rc=0`（tree `f3a1416`）。
- 先 `--no-ff` 合 7951：`44aa4ff8cf4937188560917561a63845fb9878d9`（3 files，+384，`ort`）。
- 再 `--no-ff` 合 7955：`d6e9bd8e2dfb8fc75efd2423dae9bfa5136052aa`（4 files，+347/−6，`ort`）。
- 无冲突、无强解、无扣押；冲突面为空，因此没有跳过任何一支。
- checkpoint：合后已推 `origin/fix/merge-colab-batch-20261222-2148@d6e9bd8`（30 分钟内），`ls-remote` 自核一致。

## 3. 合后测试与真实冒烟

### 3.1 定向回归

```text
$ TMPDIR=/tmp/colab-merge2148-4869/post1 python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_autostart.py tests/test_kaggle_autostart_deploy_20261222.py
24 passed in 10.74s
TARGET_KAGGLE_RC=0

$ TMPDIR=/tmp/colab-merge2148-4869/post2 PYTHONPATH=.:harness python3 -m pytest -q -p no:cacheprovider \
    tests/test_rotation.py tests/test_pool_scaleout_optimizations.py \
    tests/test_rotation_controller.py tests/test_colab_supply_thin2_20261221.py \
    tests/test_bringup_backoff_counted_20261220.py tests/test_rotation_dual_lease.py
385 passed, 8 subtests passed in 7.44s
TARGET_ROTATION_RC=0
```

### 3.2 整树 pytest（全量）

```text
$ TMPDIR=/tmp/colab-merge2148-4869/full PYTHONPATH=.:harness \
    timeout 1800 python3 -m pytest tests/ -q -p no:cacheprovider
25 failed, 2473 passed, 9 skipped, 4 warnings, 68 subtests passed in 1054.51s (0:17:34)
FULLTEST_RC=1
```

失败集合（25 项，8 个文件）在合前 `beta@55ef46a` 干净 worktree 上原样复跑：

```text
$ TMPDIR=/tmp/colab-merge2148-4869/base PYTHONPATH=.:harness \
    python3 -m pytest -q -p no:cacheprovider \
    tests/test_colab_auth.py tests/test_config.py tests/test_env_report.py \
    tests/test_login_finish.py tests/test_login_start.py \
    tests/test_okx_sweep_lifecycle_20261211.py tests/test_remote_runner.py tests/test_run_remote.py
25 failed, 48 passed in 7.29s
BASELINE_RC=1
$ diff <(baseline FAILED) <(merged FAILED)
（空）FAILED_SET_DIFF_EMPTY
```

- 失败集合与合并树**完全一致**：`mcp_server_colab_exec` 模块缺失（`test_colab_auth`/`test_login_*`/`test_run_remote`/`test_remote_runner`）、`XDG/HOME` 配置路径断言（`test_config`）、宿主 runtime quirks（`test_env_report`）、`test_okx_sweep_lifecycle` 文档路径断言。
- 整树判定：**PASS（带既有环境基线失败；合并增量无新增失败）**。裸整树并非全绿，不洗成 PASS。

### 3.3 修改模块真实冒烟（非仅 unit/build）

模块：rotation/supply（7955）与 kaggle 自启/entrypoint（7951）。

```text
$ TMPDIR=/tmp/colab-merge2148-4869/post2 PYTHONPATH=.:harness \
    python3 tests/smoke_colab_supply_thinning_check_20261222.py
SMOKE_OK
{"create": [{"account": "f", "role": "pool"}], "plan_reason": "pool replace lost", "policy": {"backend": 19007, "relay": 18881}, "policy_seen_at_create": {"colab-f": true}, "pool_state": {"accounts": 6, "backoff_accounts": 1, "gap": 0, "max_serving": 5, "min_serving": 1, "serviceable": 4, "starting": 1, "starting_stalled": 1, "top_up": null, "top_up_blocked": null, "top_up_blocked_detail": null, "unreachable": 0, "warm_present": true, "warm_valid": true}}
SMOKE_RC=0
```

kaggle entrypoint 冷启 + 控制器被杀后重启（真进程，accounts 空表）：

```text
$ ln -sfn /work/colab-merge2148 /app
$ HOME="$T" COLAB_LAB_STATE="$T/state" KAGGLE_LEASE_FILE="$T/kaggle-lease.json" \
    KAGGLE_ACCOUNTS_FILE="$T/accounts.json" COLAB_LAB_KAGGLE_AUTOSTART=auto \
    KAGGLE_AUTOSTART_INTERVAL_S=1 timeout 30 bash /app/docker/entrypoint.sh admin --help
ENTRY_RC=0 PID1=8095 ALIVE1=true PID2=8109 RESTART_OK=true waited=1s
--- state
{"last_action": "launched", "last_alert_at": 1797948435.0431893, "last_alert_kind": "controller_missing", "last_launch_at": 1797948437.05786, "last_pid": 8109, "launch_streak": 1, "version": 1}
--- lease
-rw------- 1 root root 59 ... kaggle-lease.json
LEFTOVER=0
```

（首次用固定 `sleep 4` 读状态得到 `RESTART_OK=false`，是读状态时机竞态；改为 1s 轮询后 1s 内看到新 `last_pid`，重启路径确认可用。）

冒烟判定：**PASS**。生产镜像重建 / compose 重启 / 线上台数与 30min canary 因不部署保持 **UNKNOWN**（不以本地冒烟替代）。

## 4. `beta` 推送与源支删除尝试

- `beta` before：`55ef46a1525029eb970b6d06202d445e214dec4d`
- 合并提交：`d6e9bd8e2dfb8fc75efd2423dae9bfa5136052aa`（本报告提交后一次性推送 `HEAD:beta`；最终 beta 头由 `git ls-remote origin refs/heads/beta` 自核并报 keeper）
- 只推 `beta` 一次；不推 `main`，不部署。checkpoint 支另推一次 `fix/merge-colab-batch-20261222-2148@d6e9bd8`。

源支删除尝试（**勘误**：`beta@1673f09` 中的本报告副本写于删除尝试之前，当时预填了任务书预期的 403；实测并非 403，两个源支均删除成功。以下为本 checkpoint 支修订的实测原文）：

```text
$ git push origin --delete fix/colab-kaggle-autostart-check-20261222
To https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git
 - [deleted]         fix/colab-kaggle-autostart-check-20261222
DELETE_SRC_RC=0

$ git push origin --delete fix/colab-supply-thinning-check-20261222
To https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git
 - [deleted]         fix/colab-supply-thinning-check-20261222
DELETE_SRC_RC=0

$ git ls-remote origin refs/heads/fix/colab-kaggle-autostart-check-20261222 refs/heads/fix/colab-supply-thinning-check-20261222
（空）
```

删除清单：`fix/colab-kaggle-autostart-check-20261222`、`fix/colab-supply-thinning-check-20261222`（均 `rc=0`，已删除；删除前头分别为 `c274eba`、`a6699e0`）。任务书预期的 403 未复现，不伪造 403。

## 5. 登记面清单

| 面 | 逐项结果 | 判定 |
|---|---|---|
| registry | `harness/__main__.py:38` 已注册 `kaggle-autostart`；`Dockerfile` 安装 entrypoint 并设 `ENTRYPOINT`；rotation 由既有 `RotationController` 调用；本批未新增服务 | 无缺口 |
| env（7951） | 沿用 `COLAB_LAB_KAGGLE_AUTOSTART`（默认 `auto`，`1/0` 强制）、`KAGGLE_LEASE_FILE`、`COLAB_LAB_STATE`、`KAGGLE_AUTOSTART_INTERVAL_S`、可选 `KAGGLE_ACCOUNTS_FILE`；夹具实测 `auto/0/1`；无新增/漂移 | 无缺口 |
| env（7955） | 无新增环境变量；沿用 rotation/policy/state 路径与 `PYTHONPATH=harness` 入口 | 无缺口 |
| schema | 无 DB schema/表变更；`kaggle-autostart.json` 仍 `version=1`；rotation 策略/状态 JSON 字段未改结构（仅行为修复） | 无缺口 |
| systemd | 无新增 unit；生产自启走容器 entrypoint，cron/keepalive 为遗留兼容 | 无缺口 |
| 双写 | kaggle 由 `kaggle-autostart.lock` flock 串行化，真冒烟恰好 1 loop + 1 控制器；rotation 策略单写者；本批只对 `beta` 推一次 | 无 |
| 冲突面 | 7951 足迹 `docs/DEPLOY.md`+report+test；7955 足迹 `harness/rotation.py`+report+smoke+test；交集为空；`merge-tree` 两支均 `rc=0`，无跳过 | 无交集 |
| 生产部署面 | 镜像 revision、compose 重启、线上 `pgrep`/lease mtime、台数与 30min canary 本执行端不可见 | **UNKNOWN**（不把“合 beta”当“已部署”） |

## 6. 新问题与观察

- 新问题（产品/代码）：**无**（本节照实保留）。
- 环境/流程观察：
  - 整树既有 25 项环境失败见 3.2；已在 `beta` 基线复现同一失败集合，不冒充全绿。
  - 本工作区无 docker/compose/crontab，真实 compose 重建/重启与 cron 安装只能由部署 lane 复核。
  - 源支删除实测成功（`rc=0`，两个 ref 已删除），并非预期的 403；`beta@1673f09` 报告副本中的 403 记载已在本 checkpoint 支勘误。
  - 生产 `rotation.json`/`relay-status`/台数与 30min 验收不可见，保持 UNKNOWN；不部署。
  - kaggle 重启检查首次固定等待 4s 读状态出现假阴性，轮询后 1s 内通过；非代码问题。

## 7. 全流程资源清单与 PLAN 欠账

| 资源/路径 | 用途 | 不存在/异常时怎么办 |
|---|---|---|
| `/work/colab-lab` | 目标 git 仓（Gate0） | 缺失即 BLOCKED（lane_notify blocked + 零写停）；本次存在 |
| `/work/colab-merge2148` | 隔离 clone（唯一后缀） | 不存在先查 `insteadOf` 再隔离 clone；本次成功 |
| `/work/colab-merge2148-wt7951`、`-wt7955`、`-base` | 逐支核验/基线 worktree | 只读隔离；不共享 checkout |
| broker remote + `insteadOf` | fetch/push/删除 | 缺失先补 GitHub→broker rewrite；仍不通则 blocked 零写停；本次正常，仅删除 403 |
| `/tmp/colab-merge2148-4869` | 会话临时目录（pytest/冒烟/日志） | 每次重建；不是真相源 |
| `fix/colab-kaggle-autostart-check-20261222@c274eba`、`fix/colab-supply-thinning-check-20261222@a6699e0` | 待合源支 | 头变/独有=0/marker/冒烟证据缺 → 跳过并点名；本次齐备后合入 |
| `fix/merge-colab-batch-20261222-2148@d6e9bd8` | checkpoint/整合支 | 已推；结算提交同支续推 |
| `beta` | 合入目标 | 只在整树/冒烟核验后推一次；before `55ef46a`，最终头以 `ls-remote` 自核 |
| 源支两个 ref | 删除尝试 | 实测 `rc=0`，两个 ref 已删除（非 403）；不影响已合对象 |
| 生产镜像/compose/`rotation.json`/`relay-status`/canary | 现网验收 | 本 lane 不部署不可见 → UNKNOWN |

PLAN 欠账：

1. 本批只合 `beta`，未合 `main`、未部署；生产台数/背压/30min canary 仍 UNKNOWN，待授权部署后跑现网验收。
2. 源支 `fix/colab-kaggle-autostart-check-20261222`、`fix/colab-supply-thinning-check-20261222` 已删除（`rc=0`）；`beta@1673f09` 报告副本中的 403 记载以本 checkpoint 支勘误为准。
3. 整树既有 25 项环境失败（`mcp_server_colab_exec` 缺失、`XDG/HOME` 配置路径、宿主 runtime quirks、文档路径断言）属仓库既有测试基线债务，建议后续环境对齐或测试隔离；非本合并引入。
4. 真实 compose 重建/重启、镜像 revision、线上 `pgrep`/lease mtime 验收需部署 lane 在控制面完成。

`MERGE-COLAB-BATCH-2148-DONE`
