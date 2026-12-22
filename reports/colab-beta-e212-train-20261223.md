# Colab beta e212 提升发车清单（单切面）· colab-lab · 2026-12-23

- Lane：`fix/colab-beta-e212-train-20261223`
- Marker：`COLAB-BETA-E212-TRAIN-DONE`
- 冻结头（任务给定，本 lane 开工与结算前两次 `ls-remote` 均一致）：
  - `main=7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a`
  - `beta=e212dded82c0ef2cda9b934f13d67294c93abc41`
- 任务口径：`e212dde/main7fd7cee`，8151/8165 合批后；本 lane 只做**提升发车清单**一个切面：
  `beta 领先构成 / 前置 PASS-FAIL-UNKNOWN / 回滚点`。
- 性质：只读核验 + 纯报告。**不推 `main`/`beta`，只推本 lane 的 `fix` 支**；不部署、不删分支。
- 本报告所有账号/主机输出均为已脱敏文本；不含凭据值。

## 0. Gate0（正面条件）

| 条件 | 证据 | 判定 |
|---|---|---|
| 落租约宿主、非控制面 | 执行端 `hostname=c9dd51f89371`；控制面 `workspace_info.control_host=hcss-ecs-47d5`；映射 control `/home/collin/colab-lab` ↔ executor `/work/colab-lab`。**12-hex 主机名不单独作为沙箱证明**，以租约/工作区映射交叉核对 | PASS（带上述口径） |
| `/work/colab-lab` 是 git 仓 | `git rev-parse --show-toplevel` → `/work/colab-lab` | PASS |
| remote 经 `insteadOf` 指向 broker | 全局 rewrite：GitHub HTTPS/SSH、CNB HTTPS/SSH → `https://code.stickland.top/v1/cred/v1/git/git/...`；隔离 clone 的 `origin` 解析为 `.../github/stickland1101/colab-lab.git`；无匿名直连 `github.com` 私仓 | PASS |
| 磁盘 ≥ 20G | `df -h /work`：overlay 108G，已用 1.7G，可用 **107G** | PASS |
| 凭据 | 全程 capability broker（`cred-git-helper`）；报告/日志/提交不含凭据值 | PASS |
| 隔离 | 独立 clone `/work/colab-train-e212-60872835`（唯一后缀，未用共享 checkout）；会话临时目录 `/tmp/colab-train-e212-60872835`；`git worktree` 用于 main 基线复跑，也在本 lane 自己的 clone 内 | PASS |

## 1. 头与拓扑（`ls-remote` + 本地对象）

```text
$ cd /work/colab-train-e212-60872835
$ git ls-remote origin refs/heads/main refs/heads/beta
e212dded82c0ef2cda9b934f13d67294c93abc41	refs/heads/beta
7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a	refs/heads/main
$ git rev-list --count origin/main..beta   # ahead
34
$ git rev-list --count beta..origin/main   # behind
0
$ git merge-base origin/main beta
7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a
```

- **merge-base = main 头**，`main` 是 `beta` 的祖先，`main-only=0`：拓扑上是 **fast-forward 可整提**，无 main 独有提交。
- `beta` 领先 **34 = 23 内容提交 + 11 merge**。

### 1.1 beta 领先构成

```text
$ git diff --name-only origin/main..beta | wc -l
35
$ git diff --name-status origin/main..beta   # 摘要
6 harness 文件：A executor_canary.py / A routing_shadow.py / A supply_watermark.py /
                A unicom_accept.py / M rotation.py / M rotation_controller.py
12 tests 文件：8 个 test_*.py + 4 个 smoke_*.py
3 docs 文件 + 14 reports 文件
```

| 维度 | 构成 |
|---|---|
| 内容提交类型（23） | `docs` 13、`fix` 4、`feat` 4、`test` 1、`unicom` 1 |
| 代码足迹（35 文件） | harness 6（2 改 4 增）、tests 12（8 test + 4 smoke）、docs 3、reports 14 |
| merge 批（11） | 编号批 8071、8081、8095、8097、8103、8104、8120、8127、8146、8156，另 1 个 0603/0518/0633 并发 reconcile merge |
| 8151 | `merge-0603` 内容按 `reports/merge-colab-batch-20261223-0603.md` §1.1 已由 0518 批合入，本区间没有重复 merge |
| 8165 | 本执行端无法从 beta 历史独立识别 8165 的内部元数据 → **UNKNOWN**；不据此冒充已核对 |

风险热点：`harness/rotation.py`、`harness/rotation_controller.py` 为改动面；新增
`executor_canary.py`、`routing_shadow.py`、`supply_watermark.py`、`unicom_accept.py`；
`cred` S2 mirror 合同门为 beta-only fail-first（见 §2）。

## 2. 前置清单：PASS / FAIL / UNKNOWN

| # | 前置项 | 证据 | 判定 |
|---|---|---|---|
| 1 | Gate0 宿主/仓/broker/磁盘/凭据/隔离 | §0 | **PASS** |
| 2 | 冻结头与任务口径一致 | 开工与结算前 `ls-remote` 两次均为 `beta=e212dde`、`main=7fd7cee` | **PASS** |
| 3 | main 为 beta 祖先、可 fast-forward | `merge-base=7fd7cee`；`main-only=0` | **PASS** |
| 4 | 冲突预判 | ff 拓扑下无路径级 merge 冲突；唯一冲突面是 beta 并发推进（见 §4） | **PASS**（冻结头） |
| 5 | 定向回归（beta 领先面 8 个 test 文件） | `4 failed, 81 passed, 2 subtests passed`，4 红全为 `test_cred_traffic_s2_mirror_gate_20261223.py::test_gate_*` fail-first 合同门 | **FAIL**（预期红，未洗成 PASS） |
| 6 | 整树 pytest | **30 failed, 2548 passed, 9 skipped, 70 subtests passed**（rc=1，876.07s） | **FAIL**（见 §2.1 逐类对账） |
| 7 | 修改/相关模块真实冒烟 | 4 个 smoke 全部 rc=0（§5） | **PASS** |
| 8 | 只读 CLI 真跑 | `harness/env_report.py` 真跑完成并写 JSON；无 GPU → `usable=False`，rc=3 | **PASS**（CLI 跑通）；GPU/生产可用性 **UNKNOWN** |
| 9 | 代码回滚点 | `main=7fd7cee`（§3） | **PASS** |
| 10 | 部署 known-good / manifest / canary / 现网验收 | 无生产 state、无 manifest 指针可读；本 lane 不部署 | **UNKNOWN** |

### 2.1 整树红分类（30 项逐项对账）

```text
$ cd /work/colab-train-e212-60872835
$ TMPDIR=/tmp/colab-train-e212-60872835 PYTHONPYCACHEPREFIX=/tmp/colab-train-e212-60872835/pycache \
  python3 -m pytest -q -p no:cacheprovider
30 failed, 2548 passed, 9 skipped, 4 warnings, 70 subtests passed in 876.07s (0:14:36)
FULL_PYTEST_RC=1
```

| 类别 | 数量 | 说明 |
|---|---|---|
| 既有环境基线 | 25 | `test_colab_auth` 7、`test_run_remote` 5、`test_login_start` 4、`test_login_finish` 3、`test_remote_runner` 2、`test_env_report` 2、`test_config` 1、`test_okx_sweep_lifecycle_20261211` 1 |
| beta-only fail-first 合同门 | 4 | `test_cred_traffic_s2_mirror_gate_20261223.py::test_gate_{mirror_freshness,single_repo_isolation,revocation_unreadable,traffic_comparison}`；原文 `S2 contract missing: harness/cred_mirror.py is not wired yet (ModuleNotFoundError: No module named 'cred_mirror')`；由 `2ffee60` 引入，接线前必须为红 |
| 偶发 tearDown 抖动 | 1 | `test_executor_lease.py::LeaseManagerTest::test_bootstrap_spawns_workspace_sync`：整树运行时 `tempfile` 清理竞态；**单跑该测试 `1 passed in 0.61s`**，不复现 |

main 基线子集（`wt-main@7fd7cee`，8 个基线失败文件 + 上述 executor_lease 单测）：

```text
$ cd /work/colab-train-e212-60872835-wt-main
$ TMPDIR=/tmp/colab-train-e212-60872835/main-tmp PYTHONPYCACHEPREFIX=/tmp/colab-train-e212-60872835/main-pycache \
  python3 -m pytest -q -p no:cacheprovider <上述文件>
25 failed, 49 passed in 15.26s
MAIN_SUBSET_RC=1
```

结论：**beta 相对 main 无“未解释的新增红”**；差集只有 4 条 fail-first 合同门，另 1 条为已知偶发 tearDown。整树仍判 **FAIL(rc=1)**，不是全绿。

## 3. 回滚点

| 回滚对象 | 点/状态 | 说明 |
|---|---|---|
| 代码（提升前） | **`main=7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a`** | beta 的 merge-base，也是本清单冻结的 main 头；整提后回滚基准 |
| beta | `e212dde` 保持不变 | 本 lane 不推/不改 beta，无 beta 回滚动作 |
| 部署 / known-good 指针 | **UNKNOWN** | 无生产 state 目录或指针文件可读；20261219 报告的 `d61da98` 已过期，不能当当前 known-good |
| 回滚方式 | 部署回滚优先；main 回滚需显式批准 | 保留历史用 `git revert -m 1 <merge>`；`--force-with-lease` 改写公共分支须单独批准 |
| 触发回滚的 canary 判据 | 任一项失败即回滚 | 真启动进程 rc=0、连续 3 次重启成功、健康端点 200、至少 1 次真实 lease/rotation 或真实 CLI 关键路径（unit/build 不算）、观察 30 分钟无新增 ERROR |

## 4. 登记面清单（registry / env / 双写面 / 冲突面 / schema）

| 登记面 | 本 lane 内容/位置 | 状态/理由 |
|---|---|---|
| registry | 无 | 纯核验/报告，不注册资源、不改 registry |
| env | 无 | 不新增/修改环境变量或部署配置；仅测试进程使用会话级 `TMPDIR`/`PYTHONPYCACHEPREFIX` |
| 双写面（dual-write） | 无 | 无代码改动，不新增双写路径/开关 |
| 冲突面 | beta 可能在并发批次中推进；本 lane 冻结 `e212dde`、只新增独立报告、只推独立 fix 支；无共享 checkout、无本地写冲突；8165 等并发 lane 内部态不可见 → **UNKNOWN** | 无代码/工作区冲突面；不冒充已核对并发 lane |
| schema | 无 | 不改数据结构、迁移或协议 |
| 推送/受保护分支 | 只推 `fix/colab-beta-e212-train-20261223` | 不推 `main`/`beta`，不删分支 |

## 5. 冒烟（模块 / 确切命令 / 结果原文脱敏 / rc）

会话目录：`TMPDIR=/tmp/colab-train-e212-60872835`。以下均为真实启动/真实落盘，不是只调纯函数。

| 模块 | 确切命令 | 结果原文（脱敏摘要） | rc |
|---|---|---|---|
| `rotation.py` + `rotation_controller.py`（水位补台/失败退避） | `cd /work/colab-train-e212-60872835 && TMPDIR=/tmp/colab-train-e212-60872835 python tests/smoke_lease_supply_refill_closure_20261223.py` | `SMOKE_OK`；`failure_backoff.bringup_backoff={"a":{"failures":1,"until":4000060.0}}`；`water_level_refill.create=[["c","colab-g","pool"]]`；`pool_state.gap=1/min_serving=2/serviceable=1/unreachable=1` | **0** |
| `rotation.py` + `rotation_controller.py`（限流错峰） | `TMPDIR=/tmp/colab-train-e212-60872835 python tests/smoke_relay_supply_thinning_r2_20261223.py` | `SMOKE_OK`；`actions=["Alert"]`；`alerts=["create_rate_limited"]`；`creates=[]`；`creates_last_hour=8/max_creates_per_hour=8`；`top_up_blocked="rate_limited"`；无 `stagger_bypass` 残留 | **0** |
| `supply_watermark.py` + controller | `TMPDIR=/tmp/colab-train-e212-60872835 python tests/smoke_supply_watermark_alert_20261223.py` | `SMOKE_OK`；薄行场景 `alerts=[supply_watermark/pool_agents_low:colab]`、`creates=[{"account":"cozzy1141","role":"warm"}]`；缺 `agents` 场景按未知不按 0：`errors=["group[0] 缺 agents：未知，不按 0 计"]`、`creates=[]` | **0** |
| `routing_shadow.py`（真绑 127.0.0.1:8101 + HTTP + 落盘） | `TMPDIR=/tmp/colab-train-e212-60872835 python tests/smoke_routing_shadow_20261223.py` | `ROUTE-SHADOW rank=1 candidate=unicom-relay-8101 ... selected=true`；`ROUTING-SHADOW-DONE selected=unicom-relay-8101 applied=false`；`SMOKE rows=2 selected=unicom-relay-8101 applied=False relay_health=online`；`SMOKE-ROUTING-SHADOW-PASS` | **0** |
| `env_report.py`（只读 CLI） | `cd /work/colab-train-e212-60872835 && TMPDIR=/tmp/colab-train-e212-60872835 PYTHONPYCACHEPREFIX=/tmp/colab-train-e212-60872835/pycache python harness/env_report.py --out /tmp/colab-train-e212-60872835/env-report.json --skip-net` | `host c9dd51f89371 (x86_64, 2 cpu, 12975 MiB ram)`；`python 3.13.18 torch=2.14.1+cpu`；`gpu (none) cuda=None`；`-> .../env-report.json usable=False` | **3** |

`env_report` 的 rc=3 是“无 GPU → usable=False”的环境判定，不是崩溃；CLI 真实走完采集并写出 JSON。该宿主无 GPU 属环境事实，不冒充 PASS。

## 6. 新问题与观察

- **新问题：无。** 本 lane 未发现需要 `lane_notify blocked` 的新故障；4 条 fail-first 合同门与 25 条环境基线红均为既有/预期，1 条 executor_lease tearDown 为已 know 的偶发。
- 观察：`beta` 在并发合批下可能继续推进；本清单只对 `e212dde` 有效，推进后需按新头重算领先构成与红集。
- 观察：部署 known-good / canary / 现网验收在本执行端不可见，保持 **UNKNOWN**。

## 7. 结算

- 本 lane 只新增本报告，提交在 `fix/colab-beta-e212-train-20261223`。
- 已推本 fix 支，未推 `main`/`beta`，未删分支。
- Marker：`COLAB-BETA-E212-TRAIN-DONE`。
- **合并后才算完成；本结算只是“已结算待合”。**
