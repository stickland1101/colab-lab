# Kaggle shaping 冲突修复 · colab-lab · 2026-12-22

- Lane / 分支：`fix/colab-kaggle-shaping-conflict-20261222`
- Marker：**`COLAB-KAGGLE-SHAPING-DONE`**
- Repo：`colab-lab`
- 隔离 worktree：`/work/colab-lab-kaggle-shaping-conflict-20261222`
- 基线：`main@b5533208f8d407ac266155ce8aafab73e4428897`
- 实现提交：`a312e73`（unlimited starts + 短线熔断）、`6eac252`（真实冒烟脚本）、`8e3d0ea`（同时间戳整批死亡按一次事故记账）；本报告随后提交。只推本支；不合 `main`、不部署。
- 性质：修复 Kaggle shaping 4h 硬底 / `min online>=3` 冲突与 `lead_reserved` 饿死第 5 槽面，默认改为 `0=不限制`，由复用现有 `supply_policy`/`rotation` 的短线熔断器兜底；不改 schema。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| hostname 非控制面 `hcss-ecs-47d5` | 当前 `33ee565762f4`；本 lane 各次迁移节点 `680cc6b40cab` / `9e9df5eaa5ca` / `6dfac419b1f4` / `16cd0cfef580` / `9ab6c235d2ed` / `976713a28241` / `33ee565762f4`，均非 `hcss-ecs-47d5`（12-hex 不单独证明沙箱） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work` 存在；`/work/colab-lab` 为 git 仓；隔离 worktree 可建 | PASS |
| remote 经 `insteadOf` 指向 broker | `origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；`url.*.insteadOf` 4 条重写 GitHub HTTPS/SSH、CNB HTTPS/SSH；无匿名直连 github.com | PASS |
| 磁盘 | `df -h /` → overlay `108G 7.2G 101G 7%`；`df -h /dev/shm` → `shm 5.7G 0% used` | PASS |
| 凭据 | 全程 capability broker（credential helper）；日志/报告/提交未记录任何凭据值 | PASS |

## 1. 失败夹具先行与修复口径

- 新增 `tests/test_kaggle_unlimited_circuit_20261222.py`（7 个契约用例）：
  1. 默认账号 `max_starts_per_day=0` 不设有限帽，连续启动不被日预算阻断；
  2. 短线死亡触发熔断，状态落盘 `supply-state.json`，熔断窗口内拒绝创建，窗口后恢复；
  3. 同时间戳整批死亡不得放大成连续多次失败（防误熔断）；
  4. 显式有限上限（`10`）连续 3 次短线死亡才熔断；
  5. `rotation.Budget(max_starts_24h=0)` 按 `0=不限` 返回 `None`；
  6. `SETTINGS` 登记 `COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY` / `COLAB_LAB_SUPPLY_STATE_FILE` / `COLAB_LAB_SUPPLY_SHADOW_FILE`；
  7. 环境变量访问器默认值与解析行为。
- **修改前**：`tests/test_kaggle_unlimited_circuit_20261222.py` → `FFFFFFF`（`assert 10 == 0`）。
- **修改后**：`7 passed in 22.25s`，`RC=0`（热缓存复跑 `7 passed in 1.51s`）。
- 修复要点：
  - `harness/kaggle-accounts.json`：顶层与两账号 `max_starts_per_day` 值 `10 → 0`；**仅值变更，无 key/schema 变更**。
  - `harness/kaggle_lease.py`：`DEFAULT_MAX_STARTS_PER_DAY=0`；`StartBudget` 对无限额返回 `UNLIMITED_STARTS_REMAINING=1_000_000_000` 且不耗尽；控制器新增 `supply_state`/`supply_state_path`、`_default_supply_state_path()`、`_starts_limit()`、`_circuit_block_reason()`、`_record_circuit_death()`；在 `_start_lease`/`_pick_account`/`_start_lead_successors`/`_log_round_decisions`/`_publish_provider_status` 统一熔断/无限额口径；同 tick 整批死亡豁免；同一时间戳死亡按一次事故记账（`last_death_at >= now` 早退），修复 `test_kaggle_push_silence_20261220.py` 全 lost 首台恢复被误熔断的问题。
  - `harness/rotation.py`：`budget_exhausted_reason`/`_eligibility` 仅在 `starts_cap > 0` 时触发耗尽判定。
  - `harness/supply_policy.py`：状态/shadow 路径通过 `config` 登记访问器读取，兼容旧 `COLAB_SUPPLY_*` 环境变量。
  - `harness/config.py`：新增 3 条 `SETTINGS` 行与命名访问器，默认值/类型/用途登记完整。
  - `tests/test_kaggle_lease.py`：账号默认上限断言由 `10` 更新为 `0` 并注明熔断器兜底。
- 保留的 shaping 硬底：生产 4h 提交硬底未被绕过；验收仍为滚动 4h ≤1、同 tick 替换 ≤1、空窗 0、`min online>=3`；冒烟日志可见 `phase_pace interval_s=12240` 仍生效。

## 2. 验收/回归测试（确切命令 + rc 原文）

所有 pytest 统一设置 `HOME=/root TMPDIR=/dev/shm`（默认 `HOME=/tmp` 会让 `test_config.py::NamedAccessorsTest::test_defaults_with_clean_env` 的 `Path.home()` 断言成为环境假失败）。

```text
$ PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_unlimited_circuit_20261222.py
7 passed in 22.25s
RC=0
```

```text
$ PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_push_silence_20261220.py tests/test_kaggle_unlimited_circuit_20261222.py
11 passed in 16.20s
RC=0
```

```text
$ PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_successor_link.py
15 passed in 153.46s (0:02:33)
RC=0
```

```text
$ PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_shaping_conflict_20261218.py
2 passed in 7.52s
RC=0
$ PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest -q -p no:cacheprovider \
    tests/test_kaggle_stagger_plan_20261218.py
4 passed in 16.30s
RC=0
```

- 既有 5 文件批量回归（含 `test_config.py`）：`61 passed in 67.44s (0:01:07)`，`RC=0`。
- 定向回归 `-k "accounts_file or budget_caps_at_ten or budget_resets or pick_account or disabled_account or batch_retire_without_successor or single_death_below_cap"`：`8 passed, 105 deselected`，`RC=0`。
- 静态检查：`py_compile` 与 `git diff --check` 干净。

## 3. 整树门（诚实记录，不洗成 PASS）

- 采集：`PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest tests/ --collect-only -q -p no:cacheprovider` → `2503 tests collected in 100.37s`，`RC=0`（共 138 个测试文件；无 pytest-xdist，按贪心负载拆 2 组：`[1252, 1251]`）。
- **分片 G1 已完成（于最终实现头 `8e3d0ea`）**：
  - 命令：`PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm python3 -m pytest $(cat /tmp/lane-group1.txt) -q -p no:cacheprovider`
  - 原文：**`27 failed, 1224 passed, 1 skipped in 1190.14s (0:19:50)`**，`rc=1`（宿主 load average ~15，耗时显著长于常态）。
  - 失败节点（27 条，均为凭证/broker/CPU 载噪/文档路径类，无 Kaggle shaping 失败；其中 `test_kaggle_push_silence F1` 已在 `8e3d0ea` 修复并回归通过，不再在列）：
    - `tests/test_cred_existing_lease_refresh_20261215.py::CredExistingLeaseRefreshTest::test_expired_capability_renew_failure_does_not_affect_fresh_lease`
    - `...::test_expired_capability_renew_failure_fails_closed_clear_reason`
    - `...::test_expired_capability_renews_during_create_precheck`
    - `...::test_expired_capability_renews_injects_then_refreshes`
    - `tests/test_cpu_runner.py::CpuRunnerTest::test_abort_event_terminates_quickly`
    - `tests/test_cpu_runner.py::CpuRunnerTest::test_timeout_kills_whole_process_group`
    - `tests/test_account_prep.py::AccountPrepDryRunTest::test_proxy_coverage_gap_reported`
    - `tests/test_admin_lease_routes.py::AdminLeaseRoutesTest::test_refresh_bridge_sha_updates_required_version`
    - `tests/test_cred_refresh_resign_20261217.py::ExpiredCapabilityReproTest::test_bootstrap_failure_reports_clear_redacted_reason`
    - `...::test_expired_renews_then_refresh_code_doctor_rc0_dual_home`
    - `...::test_near_expiry_renews_before_expired`
    - `...::test_refresh_script_expired_fixture_reproduces_doctor_failure`
    - `...::test_renew_failure_clear_reason_redaction_and_backoff`
    - `...::test_renew_failure_falls_back_to_bootstrap_new_seven_values`
    - `...::test_renew_response_may_update_token_and_id_if_bridge_provides_them`
    - `tests/test_env_report.py::CollectHostTest::test_keys_present`
    - `tests/test_env_report.py::CollectHostTest::test_runtime_quirks_keys`
    - `tests/test_okx_sweep_lifecycle_20261211.py::test_lane_instructions_and_docs_force_clone_lane`
    - `tests/test_gitcred_renew_socket_provision_20261218.py::LiveShapeRenewTest::test_explicit_env_socket_precedes_default_candidates`
    - `...::test_live_shape_no_env_uses_default_socket_spec_and_opt_bin`
    - `...::ProvisionCapabilityTest::test_expired_env_refreshes_via_default_socket_and_opt_bin_for_clone`
    - `tests/test_cred_refresh_broker_url_20261217.py::test_refresh_code_fake_869c5f0_dual_home_url_and_success`
    - `tests/test_cred_refresh_broker_url_20261217.py::test_refresh_code_doctor_failure_returns_redacted_truncated_output`
    - `tests/test_login_start.py::PkceTest::test_charset_and_length`
    - `...::PkceTest::test_pair_consistent`
    - `...::PkceTest::test_random_each_time`
    - `...::PkceTest::test_redirect_uri`
- **分片 G2 未跑完（UNKNOWN）**：执行到第 1092/1251 个用例时，耗时约 24 分钟且宿主被其他 lane 占满（load ~15），随后会话迁移杀掉后台进程；日志清点前 1092 个已完成结果有 14 个失败（`test_modelscope_lease` 2、`test_remote_runner` 2、`test_colab_auth` 7、`test_executor_go_toolchain` 3），均非 Kaggle shaping 面。剩余 159 个（`test_snt2_hazard_estimator.py` 后段及 28 个文件）标为 **UNKNOWN**；重跑剩余文件再次因同一慢用例/负载超时（`rc=124`）。本报告不把 G2 剩余部分洗成 PASS。
- **基线对照**：未完成全量 `main@b553320` 失败节点重跑（会话多次迁移丢失 worktree/临时日志，剩余时间不足），因此不宣称“基线 diff 为空”。既有提交先例记录同环境存在约 25 条 credential/broker 基线失败；本次 G1 的 27 条与之同桶，另 2 条 `test_cpu_runner` 为高负载计时敏感失败。**基线等价归因 = UNKNOWN，不按 PASS 计。**
- 判定：**整树门部分完成：G1 已实证（非全绿），G2 剩余及基线全量对照 UNKNOWN；核心 Kaggle 契约文件已全部单独跑绿。** 裸 `pytest` 整树并非全绿，这一点不洗成 PASS。

## 4. 修改模块真实冒烟

- 模块：`harness/kaggle_lease.py`（真实启动 `KaggleLeaseController` 并调用真实 `reconcile(now=NOW)` 关键路径，经 Fake/离线 kernel 接口完成 push/start/状态落盘；非仅 unit/build）。
- 确切命令：

```text
$ cd /work/colab-lab-kaggle-shaping-conflict-20261222 && \
  PYTHONPATH=.:harness HOME=/root TMPDIR=/dev/shm \
  python3 tests/smoke_kaggle_shaping_unlimited_20261222.py
```

- 关键日志（原文节选）：

```text
[kaggle-lease 09:01:06] started account=balsercamps backend=kaggle-balsercamps name_mode=slot slot=0 ref=balsercamps/bridge-kaggle-balsercamps-1-20270115T080000
[kaggle-lease 09:01:06] stagger_wait kind=ensure_pool account=balsercamps slot=1 reason=phase_pace next_allowed_at=1800014400 interval_s=12240
[kaggle-lease 09:01:07] kaggle_decision account=balsercamps action=push result=ok reason=pushed next_at=0 live=1/5 budget_left=1000000000 refs=balsercamps/bridge-kaggle-balsercamps-1-20270115T080000
SMOKE_OK
{"budget_remaining": 1000000000, "budget_used": 1, "lease_refs": ["balsercamps/bridge-kaggle-balsercamps-1-20270115T080000"], "max_starts_per_day": 0, "module": "harness/kaggle_lease.py", "pushed": 1, "started": 1, "state_file": "/dev/shm/tmphhtfjydr/kaggle-lease.json"}
SMOKE_RC=0
```

- 判定：真实启动/关键路径/接口调用通过；`0=不限` 表现为 `budget_left=1000000000` 且 `max_starts_per_day=0`；4h 整形相位仍生效（`interval_s=12240`）。

## 5. 登记面清单与核验

| 项 | 结果 |
|---|---|
| env/config 键登记 | `harness/config.py` `SETTINGS` 新增 `COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY`（int，默认 `"0"`，`kaggle_lease`）、`COLAB_LAB_SUPPLY_STATE_FILE`（path，空=状态目录）、`COLAB_LAB_SUPPLY_SHADOW_FILE`（path，空=状态目录）；访问器 `kaggle_max_starts_per_day()` / `supply_state_file()` / `supply_shadow_file()` 被 `test_config.py` 命名/默认值约束与新增夹具共同覆盖 |
| 配置接线 | `harness/kaggle_lease.py:690/857` 读取环境上限并覆盖模型默认；`supply_policy` 经 `_registered_path` 读取注册路径，保持旧 `COLAB_SUPPLY_*` 兼容 |
| 账号文件 schema | `harness/kaggle-accounts.json` 仅值 `10 → 0`；键、层数、字段名无变化；`version:1` 不变 |
| 7821/7822 broker 403 审计面 | `ss -ltnp \| grep -E ':7821\|:7822'` → 本机无监听（`no listeners on 7821/7822`）；`rg -n '7821\|7822'` 仅命中夹具数字；broker 403 本 lane 未触发（既往报告 `reports/provision-degraded-3repo-20261218.md` 记非绑定仓 broker 403，不属本次改动面）；**未做运行中 broker 403 在码验证 = UNKNOWN** |
| 双写 | 无：`SupplyState.load/save` 单实现于 `supply_policy.py`，tmp + `os.replace` 原子写；租约/熔断共享 `supply-state.json` 单文件，每次死亡最多一次保存；`config.py` 仅新增路径访问器；`drive_scheduler.default_state_path` 的重复路径源列为欠账（见 PLAN） |
| schema | 无新增/修改 schema；熔断复用 `supply_policy.SupplyState` 既有字段（`failures`/`circuit_until`/`last_death_at`/`last_lifetime_s`/`short_lived`） |
| 只推本支 | 仅 push `fix/colab-kaggle-shaping-conflict-20261222`；未合 `main`、未部署、未改 peer worktree |

## 6. 全流程节（资源 / 缺失回退 / 欠账）

### 6.1 触碰资源与缺失回退

| 资源 | 用法 | 缺失/异常时 |
|---|---|---|
| `/work/colab-lab` + 隔离 worktree | Git 仓与 lane 分支 | checkout 缺失先查 `insteadOf`/broker，必要时补 rewrite 后隔离 clone；仍失败则 blocked 零写停（本 lane Gate0 已通过） |
| `harness/config.py` | SETTINGS/访问器登记 | 缺失会由 `test_config` 立即暴露；路径变量为空时回退状态目录默认值 |
| `harness/kaggle-accounts.json` | 默认无有限帽 | 文件缺失走模型默认 `DEFAULT_MAX_STARTS_PER_DAY=0`，不阻断加载 |
| `harness/supply_policy.py` + `supply-state.json` | 熔断持久化 | 状态文件不存在/损坏：`SupplyState.load` 捕获 `OSError/ValueError/TypeError` 回退空状态并记 `supply_state_load_failed`，不拖垮控制器 |
| `harness/rotation.py` | 退避档位 120→600→1800→7200 | 复用现成 `short_lived_backoff`；不复制新表 |
| `reports/` + `docs/PLAN-2026-12-22-kaggle-shaping.md` | 结算与欠账 | 新建文档；原仓库无 Kaggle shaping PLAN §3 文档（`find` 仅有 `docs/PLAN-2026-11-21-upload-scheduling.md` / `docs/TESTPLAN.md`），欠账写入新建 PLAN 文档并在本报告记录 |
| `/tmp` 日志/分片文件 | 整树门分片 | 会话迁移会清 `/tmp` 与 worktree；已把实现/报告先提交推送，失败清单在报告中保留 |

### 6.2 欠账（已写入 `docs/PLAN-2026-12-22-kaggle-shaping.md`）

1. `harness/drive_scheduler.py:871 default_state_path()` 与 `config.supply_state_file()` / `supply_policy.default_state_path()` 并存，需收口为单一真相源（本 lane 未改 drive_scheduler，避免扩大面）。
2. 仓库不存在原任务所称 Kaggle shaping `PLAN §3` 独立文档；本 lane 新建 `docs/PLAN-2026-12-22-kaggle-shaping.md` 承接欠账，原引用仅见于 `harness/kaggle_lease.py` 与测试注释。
3. 整树门 G2 剩余 159 用例与 `main@b553320` 全量基线重跑未完成（环境负载/会话迁移），需在稳定宿主补跑并做失败节点 diff。
4. `7821/7822` broker 403 本机无监听，需在有 broker 实例的环境补运行中审计。
5. `tests/test_kaggle_shaping_conflict_20261218.py` 的冲突验收仍是既有离线仿真；生产 4h 硬底是否需按实测动态调参未在本 lane 改动，留待后续实测数据评估。
6. `test_kaggle_successor_link.py::test_full_day_incident_stock_does_not_double_pipeline` 在低负载需 ~72s、高负载显著更慢，建议后续加显式 sleep 注入避免真实等待（本 lane 未改测试语义）。

## 7. 新问题

- 会话多次网关错误迁移，快照机制清掉隔离 worktree 与 `/tmp` 分片日志；靠远端已推分支 `8e3d0ea` 重建，未丢实现提交；代价是 G2 整树分片与基线对照未跑完（已在 §3/§6 如实标 UNKNOWN）。
- 新沙箱首次运行 pytest 因 stdlib/三方 `.pyc` 冷编译极慢（`import anyio._backends._asyncio` 触发 `asyncio.subprocess` 编译，单文件秒级；整树 collect 一度 100s）；通过预热/等待解决，最终 collect `RC=0`。
- 宿主多 lane 共享，load average 长时间 ~15，导致 `test_cpu_runner` 计时用例假失败与整树耗时放大到 20 分钟；非本改动引入。
- `ps -p $(cat pid1) $(cat pid2)` 在本沙箱语法报错；改用 `ps -ef --forest` 观察分片父子进程。
- 初始默认 `HOME=/tmp` 导致 `test_config` 对 `Path.home()` 的环境假失败；统一 `HOME=/root TMPDIR=/dev/shm` 后 61/61 通过。
- `tests/test_kaggle_push_silence_20261220.py` 全 lost 首台恢复用例最初在 `6eac252` 失败（5 条同时间戳死亡放大成 5 次连续失败，触发 2h 熔断）；`8e3d0ea` 改为同一时间戳死亡按一次事故记账（复用 `last_death_at >= now` 早退），复测 `11 passed in 16.20s RC=0`，同时保留单次短线死亡熔断与显式有限帽 3 次熔断。
- 原 `reports` 先例有 25 条环境基线失败；本次 G1 27 条同桶 + 2 条计时敏感，未完成全量基线 diff，按 UNKNOWN 记录。
