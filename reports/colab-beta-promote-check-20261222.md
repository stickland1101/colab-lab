# Colab beta promote check · colab-lab · 2026-12-22

- Lane / 分支：`fix/colab-beta-promote-check-20261222`
- 结算 marker：`COLAB-BETA-PROMOTE-CHECK-DONE`
- 性质：**纯只读核验 + 报告分支**。未改代码，未合 `main`/`beta`，未删任何分支，未部署；只推本支。
- 待核 beta 头：`d6f88f8ef63c7cc921dcaa2fe63f6af290274d67`
- 当前状态：**CHECKPOINT-4**（第二次迁移后在新执行端 `b3c21dcf8a4d` 重建隔离 clone 并重跑整树 pytest；最终提交补全整树结果与 marker）。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| hostname 非控制面 `hcss-ecs-47d5` | 初始执行端 `b8ae46af1eab`；迁移后执行端 `d3c1945ee9ca`；再迁移后执行端 `b3c21dcf8a4d`（均非控制面；12-hex 不单独作为沙箱证明） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work/colab-lab` 存在，`git rev-parse --is-inside-work-tree` = `true` | PASS |
| remote 经 `insteadOf` 指向 broker | 全局 rewrite：GitHub HTTPS/SSH、CNB HTTPS/SSH → `https://code.stickland.top/v1/cred/v1/git/git/...`；`origin` = `https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；无匿名直连 `github.com` | PASS |
| 磁盘充足 | `/work` 与 `/tmp` 同 overlay 108G，可用约 104G | PASS |
| 凭据 | 全程 capability broker；报告/日志/提交不含任何凭据值 | PASS |
| 隔离 | 独立全量 clone `/work/colab-promote-check-20261222`（未用共享浅克隆；共享 `/work/colab-lab` 当时处于在飞 merge-colab 分支且有未提交 `.lane-1403-results.tsv`，本 lane 未触碰）；`wt-beta` detached at `origin/beta=d6f88f8`，`wt-report` 本支从已推 checkpoint `7a97e25` 重建 | PASS |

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
| `beta` | `d6f88f8ef63c7cc921dcaa2fe63f6af290274d67` |
| `main` | `b5533208f8d407ac266155ce8aafab73e4428897`（`Merge pull request #17 from stickland1101/beta`） |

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

**进行中（CHECKPOINT-2）**：迁移后在重建的隔离 `wt-beta@d6f88f8` 后台启动

```text
$ TMPDIR=/tmp/colab-promote-check-20261222/tmp PYTHONPYCACHEPREFIX=/tmp/colab-promote-check-20261222/pycache \
  PYTHONPATH=.:harness python3 -m pytest -q -p no:cacheprovider --durations=20 -rf tests
```

当前执行端 `b3c21dcf8a4d` 开始时间 `2026-12-22T10:09:57Z`。历史：旧执行端 09:01:31Z 启动的套件与迁移后执行端 `d3c1945ee9ca` 09:20:53Z 启动的套件（10:04Z 已到约 92%）均因会话迁移/容器丢失而中断，**不把中断前的 partial 结果当完成**；最终以当前执行端整树结果为准，在结算提交补全，不提前写成 PASS。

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
- 新问题（环境/流程）：会话中途两次网关错误迁移（执行端 `b8ae46af1eab` → `d3c1945ee9ca` → `b3c21dcf8a4d`），每次 `/work/colab-promote-check-20261222` 与 `/tmp/colab-promote-check-20261222` 均随旧容器丢失；第二次迁移时上一整树 pytest 已到约 92% 但仍被中断。已两次从远端已推 checkpoint 分支重建隔离 clone（当前 `677934d`），并在当前执行端重跑 3 条真冒烟（rc=0）与 entrypoint（rc=0/HTTP 200）；整树 pytest 已于 10:09:57Z 在当前执行端重新启动。迁移后曾在负载≈8 时重跑定向 pytest 180s 超时（进度 52%，非断言失败），不以此冒充通过，改由整树覆盖。
- 新问题（broker 瞬断）：10:00Z 推送 checkpoint-3 (`677934d`) 时客户端报 HTTP 520/522，但随后 `ls-remote` 自核远端已含 `677934d`（提交实际落地，无强推、历史未改）。
- 新问题（共享工作区观察）：`/work/colab-lab` 当前为 `fix/merge-colab-batch-20261222-1403` 且有未提交 `.lane-1403-results.tsv`，本 lane 全程未触碰；与 7852 merge-colab 的登记面重叠风险仅限共享 broker remote，无本地写冲突。
- 既有环境基线债务（整树 pytest 预期仍有历史环境失败）待 §3.4 完成后如实登记；不把既有失败洗成全绿。
- 生产部署/canary 状态本执行端不可见 → **UNKNOWN**，不按 PASS。

## 6. 全流程资源清单与 PLAN 欠账

| 资源/路径 | 用途 | 不存在/异常时怎么办 | 本次 |
|---|---|---|---|
| `/work/colab-lab` | Gate0 目标 git 仓 | 缺失/控制面主机即 BLOCKED（lane_notify blocked + 零写停） | 存在，PASS |
| broker remote + `insteadOf` | clone/fetch/推送本支 | 缺失先补 GitHub→broker rewrite 后隔离 clone 验证；仍不通则 blocked 零写停 | 正常 |
| `/work/colab-promote-check-20261222` | 隔离全量 clone + worktrees | 缺失/迁移丢失时从远端分支重建（本次已重建）；不写共享仓 | 已重建 |
| `wt-beta` / `wt-report` | beta 只读验收树 / 报告支 | 可分别从 `origin/beta`、`origin/main` 重建 | 已建 |
| `/tmp/colab-promote-check-20261222` | 测试临时目录/输出日志/隔离 HOME | 缺失则 mkdir；不碰生产状态 | 已建 |
| `/app` 临时链接 | 让 `docker/entrypoint.sh` 真起 | 已存在则不覆盖；跑完删除 | 已创建并删除 |
| `fix/colab-beta-promote-check-20261222` | checkpoint/结算支 | 15 分钟内首推，之后每 30 分钟续推 | checkpoint 已推；最终提交续推 |
| docker / 生产部署 / canary | 镜像构建与现网验收 | 本执行端不可用/不可见 → 标注限制/UNKNOWN，不冒充 | UNKNOWN |

PLAN 欠账：
1. 生产部署/canary 与现网状态验收不在本 lane（UNKNOWN），本 lane 未部署。
2. 整树既有环境基线失败（如 `mcp_server_colab_exec` 缺失、HOME/路径断言等）待整树跑完登记并保留为长期欠账。
3. 7852 merge-colab 核内部元数据本执行端不可见（UNKNOWN）；若需严格登记面互查，需由主会话提供其报告/分支清单后补核。

CHECKPOINT-4-20261222（第二次迁移后当前执行端整树 pytest 进行中；最终提交补全整树结果与 `COLAB-BETA-PROMOTE-CHECK-DONE`）
