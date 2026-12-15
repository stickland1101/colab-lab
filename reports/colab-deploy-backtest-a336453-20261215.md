# colab-lab 部署回测报告：a336453（2026-12-15）

- 分支：`investigate/colab-deploy-backtest-a336453-20261215`
- 回测对象：已提升到 `main` 的 `a3364534b5b8f5c06f7e7b36f5fe81d494129206`
- 背景：lane 5096 已提升 `beta -> main = a336453`，控制面 `colab-colab-lab-1` 已部署 `a336453` 且 12:09 `docker ps` 核实 healthy（Up 26 分钟，来自任务简报；本 lane 未部署、未重启）。
- 结论：**PASS**
- 完成标记：`COLAB-DEPLOY-BACKTEST-1206-DONE`

## Gate0

全部正面通过后才写入本报告：

| 检查 | 实测 | 结果 |
|---|---|---|
| 租约主机 | `hostname=55a79afdfda1`（非控制面 `hcss-ecs-47d5`）；`/work` 存在可写 | PASS |
| staged 凭据可读远端 | `git ls-remote https://github.com/stickland1101/colab-lab.git refs/heads/main refs/heads/beta` rc=0；`main=a3364534b5b8f5c06f7e7b36f5fe81d494129206`，`beta=dab7ddf2e41fa9badc2f254b84d1fbbeea49c52a` | PASS |
| 隔离目录 | `/work/colab-deploy-backtest-1206/repo` 可建，独立 clone（`--depth=120`，显式 refspec fetch，无 `--no-filter`/`--unshallow`、无懒取回全量比对） | PASS |
| 临时文件 | 仅写 `/tmp/lane-colab-deploy-backtest-1206/` | PASS |
| 磁盘余量 | `/work` 可用 97G（>=20G） | PASS |

安全边界：未合 main/beta、未部署、未重启、未删分支、未读取/回显任何凭据值。

## a336453 包含的提交清单

相对提升前 `main = 6149093f7b9ab1b3e71b3ca816da01947d2520a9`，`6149093..a336453` 共 16 个提交（8 个 merge + 8 个修复 commit）：

```text
a336453 Merge fix/lease-pong-timeout-retire-20261215@1236ae0 into beta
1236ae0 fix(lease): record successor request on probe/pong retirement
73d53c6 Merge fix/kaggle-cred-staging-20261215@adae0e7 into beta
adae0e7 fix(kaggle): add git credential staging to bootstrap
d29ca34 Merge branch 'fix/lease-staging-okx-hygiene-20261215' into beta (COLAB-BATCH-MERGE-1026)
287fece fix(bootstrap): stage okx_hygiene and gate bootstrap on __BRIDGE_STAGING__ self-check
0a52cc9 Merge branch 'fix/workspace-sync-newapi-source-20261215' into beta (COLAB-BATCH-MERGE-1026)
98ae60a fix(lease): classify workspace source missing per repo and skip broken repos
3dd48ff Merge branch 'fix/lease-heartbeat-404-retire-20261215' into beta (COLAB-BATCH-MERGE-1026)
7a4bfc5 fix(lease): retire heartbeat/sweep leases on consecutive kernel 404
45a8fcc Merge branch 'fix/kaggle-successor-lead-stagger-20261215' into beta (COLAB-BATCH-MERGE-1026)
25099a7 fix(kaggle): anchor successor lead on drain_at and enforce 30min pushed stagger
a0a6f54 Merge branch 'fix/cred-capability-alert-20261215' into beta (COLAB-BATCH-MERGE-1026)
e219fd1 executor: alert on gitcred capability bootstrap failures
7837290 Merge remote-tracking branch 'origin/fix/workspace-sync-suppression-persist-20261215' into beta
a8caa21 fix(lease): persist workspace sync suppression state
```

说明：当前远端 `beta=dab7ddf` 比已提升的 `main=a336453` 多 1 个后续 merge（`703a323 executor: emit units evidence line with source/profile and persist sibling`），**不在本次部署的 a336453 内**，本报告不将其计入。

## 测试结果（在 a336453 隔离检出上执行）

所有测试以 `TMPDIR=/tmp/lane-colab-deploy-backtest-1206` 运行，离线、不触网、不读写真实凭据。

### 核心目标套件

```bash
python3 -m pytest -q \
  tests/test_executor_lease.py \
  tests/test_rotation_executor_events.py \
  tests/test_kaggle_gitcred_staging.py \
  tests/test_gitcred_capability.py \
  tests/test_lease_staging_bundle_20261215.py \
  tests/test_rotation.py \
  tests/test_rotation_controller.py
```

结果：**588 passed, 31 subtests passed in 31.80s**（收集 588 项）

| 套件 | 用例数 |
|---|---:|
| `tests/test_executor_lease.py` | 188 |
| `tests/test_rotation_executor_events.py` | 27 |
| `tests/test_kaggle_gitcred_staging.py` | 6 |
| `tests/test_gitcred_capability.py` | 35 |
| `tests/test_lease_staging_bundle_20261215.py` | 10 |
| `tests/test_rotation.py` | 110 |
| `tests/test_rotation_controller.py` | 212 |

### 相关扩展套件

```bash
python3 -m pytest -q \
  tests/test_bootstrap_credstage.py \
  tests/test_colab_cred_helper_install_20261215.py \
  tests/test_okx_disk_gate_layer_20261211.py \
  tests/test_plug_provider_bootstrap.py \
  tests/test_bootstrap_sha_hardfail.py \
  tests/test_okx_sweep_lifecycle_20261211.py \
  tests/test_codex_bootstrap_install_20261209.py \
  tests/test_lease_bridge_refresh_20261215.py \
  tests/test_scheduler.py \
  tests/test_admin_lease_routes.py \
  tests/test_cred_existing_lease_refresh_20261215.py \
  tests/test_kaggle_lease.py \
  tests/test_kaggle_lead_stagger_20261215.py
```

结果：**238 passed in 185.39s**（收集 238 项）

| 套件 | 用例数 |
|---|---:|
| `tests/test_bootstrap_credstage.py` | 12 |
| `tests/test_colab_cred_helper_install_20261215.py` | 10 |
| `tests/test_okx_disk_gate_layer_20261211.py` | 4 |
| `tests/test_plug_provider_bootstrap.py` | 14 |
| `tests/test_bootstrap_sha_hardfail.py` | 6 |
| `tests/test_okx_sweep_lifecycle_20261211.py` | 8 |
| `tests/test_codex_bootstrap_install_20261209.py` | 7 |
| `tests/test_lease_bridge_refresh_20261215.py` | 11 |
| `tests/test_scheduler.py` | 21 |
| `tests/test_admin_lease_routes.py` | 15 |
| `tests/test_cred_existing_lease_refresh_20261215.py` | 16 |
| `tests/test_kaggle_lease.py` | 103 |
| `tests/test_kaggle_lead_stagger_20261215.py` | 11 |

**合计：826 passed, 31 subtests passed，0 failed。**

## 修复验收字段 / 日志判据在 a336453 代码中核对

### 1. lease pong timeout retire（`1236ae0`）

代码位置：`harness/executor_lease.py`（`note_abnormal_disconnect` 约 3089-3141，`_recover` 约 6437-6470；`harness/rotation_controller.py::_consume_executor_events` / `_death_event_is_abnormal`）。

已齐备：

- relay 异常断开事件使 `probe_failures` 抬到 `probe_fail_limit - 1`、`last_probe_at=0`，记录 `death_event_at` / `death_event_reason` / `death_event_uptime_s`，不直接判 lost。
- 下一次 probe 失败（默认 `probe_failed_4x`）触发 `_recover` 终态更新，显式写入：`status=lost`、`lost_reason`、`reclaimed_at`、`reclaim_reason`、`successor_needed=true`、`successor_since=now`、`draining=false`。
- 成功更新时输出 WARNING：`lease_lost lease_id=%s account=%s reason=%s successor_needed=1`。
- 计划内 reason 仍被过滤；pong timeout 事件被识别为 abnormal，且不新建 runtime 做同 kernel 重试。
- 回归测试在：`tests/test_rotation_executor_events.py::DeathEventToOneProbeLostTest::test_pong_timeout_death_event_retires_with_successor`、`test_one_probe_after_death_event_marks_lost`、`EventParsingTest::test_abnormal_1006_is_not_planned`；`tests/test_executor_lease.py::LeaseManagerTest::test_probe_failures_recover_then_mark_lost`。

### 2. heartbeat / OKX sweep 连续 404 retire（`7a4bfc5`）

代码位置：`harness/config.py::kernel_dead_retire_after`（env `COLAB_LEASE_KERNEL_DEAD_RETIRE_AFTER`，默认取 `probe_degraded_at()`，下限 `min=2`）；`harness/executor_lease.py::_note_kernel_dead_failure` / `_retire_kernel_dead` / `_note_kernel_alive`（约 5215-5375）。

已齐备：

- 仅明确的 kernel-missing 证据（404 / kernel not found / Kernel is dead / runtime released 分类）计数；瞬时超时、连接关闭、普通异常不计数、不退休。
- 心跳与 sweep 共享 `kernel_dead_streak`；成功执行清零并记录 `last_kernel_alive_at`。
- 达到阈值退休时写入：`status=lost`、`lost_reason=kernel_dead_${evidence}`（无 evidence 时为 `kernel_dead`）、`reclaimed_at`、`reclaim_reason`、`retired_at`、`retire_reason`、`retired_by`、`kernel_dead_streak`、`kernel_dead_last_at`、`kernel_dead_reason`、`kernel_dead_source`、`successor_needed=true`、`successor_since=now`、`draining=false`、`error=kernel_dead_retired:${source}:${evidence}:streak=...`。
- 日志判据：`lease_kernel_dead_pending lease_id=... source=... evidence=... streak=N/LIMIT (retire_at_threshold=1)`；`lease_retired_kernel_dead lease_id=... account=... source=... evidence=... streak=N/LIMIT reason=... successor_needed=1`；`lease_kernel_dead_streak_reset lease_id=... source=...`。
- 退休后释放账号槽位、从 `_live` 摘除并停止旧 keepalive；不立即 unassign runtime；已 lost 租约不再重试心跳/sweep。
- 回归测试在：`tests/test_executor_lease.py::KernelDeadRetireTest`（`test_single_404_does_not_retire`、`test_consecutive_404_retires_releases_slot_and_requests_successor`、`test_retired_lease_is_not_retried`、`test_transient_and_generic_errors_never_retire`、`test_success_resets_kernel_dead_streak`、`test_okx_sweep_consecutive_404_retires`、`test_heartbeat_and_sweep_share_threshold`、`test_kernel_missing_marker_retires`、`test_kernel_missing_classifier_conservative`、`test_threshold_env_override_floor_is_two`）。

### 3. Kaggle cred staging（`adae0e7`）

代码位置：`kaggle/bootstrap.py`（约 840-978，`main()` 约 1583-1590）。

已齐备：

- 与 Colab `_GIT_CRED_STAGE_TEMPLATE` 同源常量/helper：`GIT_CRED_REMOTE=https://github.com/stickland1101/colab-lab.git`，staging 根 `/work/credstage`、`/work/gitcred-stage`，候选文件 `.git-credentials` / `.config/git/credentials` / `credentials`；落位 `~/.config/git/credentials` 并 chmod `0600`；`ls-remote` 显式远端只记录 rc；`ensure_git_default_credential` 把 `/root`、`/tmp` 全局 helper 指向 `store --file=/work/gitcred-stage/.git-credentials`。
- `stage_git_credentials()` 缺失/异常不中止 bootstrap，显式返回 `state=degraded`、`degraded=true`、`reason=staging_missing|staging_error|ls_remote_failed`；成功返回 `state=staged`、`degraded=false`、`src`、`dst`、`mode`、`bytes`、`ls_remote_rc`、`default_helper`。
- 证据行：`__KAGGLE_GITCRED__` 与 `__BRIDGE_GITCRED__` 输出同一 JSON（只元数据）；降级时额外输出 `__KAGGLE_GITCRED_DEGRADED__ reason=... state=degraded` 及日志 `git cred staging degraded: reason=... (continuing; no-credential/read-only lanes only)`。
- 不在返回值/日志/emit 中出现凭据值；测试使用合成哨兵。
- 回归测试在：`tests/test_kaggle_gitcred_staging.py`（6 项全过，含成功 0600/不回显、缺失显式降级、直接 helper 抛错一致、ls-remote rc=128 降级、与 Colab 常量/结果结构一致、`main()` 调用顺序与降级继续）。

### 4. cred capability alert（`e219fd1`）

代码位置：`harness/executor_lease.py::GitCredCapabilityFailureWindow`（约 801-891）、`_note_gitcred_capability_bootstrap_failure`（约 3801-3834）、`_publish`（约 2820-2828）；`harness/lease_health.py`（约 29-84）；`harness/scheduler.py`（约 203、328-340）。

已齐备：

- 公开 state 顶层 `gitcred_capability` 块字段：`window_s`（默认 3600）、`failures_1h`、`last_failure_at`（int 秒）、`last_failure_reason`（redact 且最长 400 字符）、`alert`（窗口内 `failures_1h >= 1`）。即使 `leases` 为空也发布。
- 内部持久化 `state.json.gitcred_capability_failures` 含 `window_s`、`events`、`last_failure_at`、`last_failure_reason`，admin 重启可恢复近 1h 计数。
- 计数口径：create 预检失败与 `_bootstrap` 外层 capability 失败各计一次，同次失败不重复；窗口 `now - failure_at >= 3600` 出窗；周期 refresh/workspace sync 失败不进入该计数器。
- 日志判据：`gitcred_capability_bootstrap_failed phase=%s failures_1h=%d last_failure_at=%d reason=%s`；记录失败时另有 `gitcred_capability_alert_record_failed phase=%s error=%s`（不吞原异常）。
- `harness/lease_health.py` 原样带出 `gitcred_capability` 块，无租约输出 `{"status":"none", ...}`；读取旧 state 无该字段时保持旧输出；超窗旧 state 自动把 `failures_1h` 归零并令 `alert=false`。
- 回归测试在：`tests/test_gitcred_capability.py`（35 项全过，含 `test_create_precheck_failure_counts_and_exposes_alert`、`test_bootstrap_injection_failure_counts_once_and_marks_failed`、`test_capability_failure_window_expires_after_one_hour`、`test_health_without_capability_block_keeps_legacy_shape`、`test_health_expires_stale_state_window`）。

### 5. okx_hygiene / staging bundle（`287fece`）

代码位置：`harness/staging_bundle.py`；`harness/colab_templates.py::stage_harness_modules` / `staging_self_check`（约 434-581）及 bootstrap 段（约 1737-1784）；`harness/provider_bootstrap.py`（约 1052-1070）；`harness/executor_lease.py::_executor_render_values`（约 2118-2119）；`harness/okx_hygiene.py`（约 536-564）。

已齐备：

- 租约 staging 清单 `STAGE_DIR=/work/.colab-lab/harness`、`STAGED_HARNESS_MODULES=("okx_hygiene.py",)`；源码 base64 注入，bootstrap 原子写入（0644），证据记录 `name/path/bytes/sha256`。
- `staging_self_check` 统一校验：
  - harness 模块：`/work/.colab-lab/harness/okx_hygiene.py` 存在且非空；
  - gitcred staged 模式：无 error + `src` 非空 + `ls_remote_rc == 0`；
  - gitcred capability 模式：无 error + 7 个 key + `helper_found`；
  - 返回 `ready`、`missing`（`harness_modules`/`gitcred`）、`harness{dir,modules,missing,errors}`、`gitcred{mode,ready,...}`。
- 证据行：`__BRIDGE_STAGING__ <json>`；未 ready 时打印 `STAGING-INCOMPLETE <json>`（含 `missing` / `harness_missing` / `gitcred_ready`），随后 `fail("staging incomplete: ...")` / provider `SystemExit(1)`，且不打印 `__BRIDGE_BOOTSTRAP__ ok`。
- Colab kernel-blocking 和通用 provider bootstrap 都拼接同一 staging 模板；`gitcred_configured=False` 的 generic 路径输出 `gitcred.mode=disabled, ready=true` 保持兼容。
- `okx_hygiene.lane_instructions()` 在未显式指定且独占 clone 不存在时优先使用 staged `/work/.colab-lab/harness/okx_hygiene.py`。
- 回归测试在：`tests/test_lease_staging_bundle_20261215.py`（10 项全过，覆盖完整 staged/capability、缺失模块/凭据/key/helper、写盘失败、generic disabled、base64 解码、两类 bootstrap 渲染可编译、lane_instructions 优先 staged 路径）。

## 部署后线上观察清单

部署版本按 `a336453` 观察；建议至少覆盖一个完整租约轮换/心跳/sweep 周期。

### A. 进程与版本

| 观察项 | 字段 / 日志 / 命令 | 通过判据 |
|---|---|---|
| 控制面容器 | `docker ps` 中 `colab-colab-lab-1`，镜像/commit 对应 `a336453` | healthy，无重启循环；部署后启动日志无 traceback |
| 租约进程版本 | `__BRIDGE_BOOTSTRAP__ ok`、`__BRIDGE_UNITS__`（如已启用）、`__BRIDGE_PID__` | 新租约仅打 ready/ok 才视为可派发 |
| 事件消费 | control 日志 `_consume_executor_events` 相关 abnormal 事件被消费（无未处理文件读取报错） | 事件消费计数递增，无 JSON 解析异常刷屏 |

### B. lease pong timeout / 异常断开退休

| 字段名 / 日志行 | 通过判据 |
|---|---|
| 日志 `executor abnormal disconnect backend=... reason=... uptime_s=... probe_failures=N->M (lost on next failure)` | 收到 abnormal:pong timeout/1006 后 `probe_failures` 被抬到 `probe_fail_limit-1`，`last_probe_at=0` 触发立即 probe；计划内 stop/rotation/drain 不出现该行 |
| 日志 `lease_lost lease_id=... account=... reason=probe_failed_4x successor_needed=1` | 下一次 probe 失败后出现；同一租约不继续被 probe/heartbeat 重试 |
| lease state：`status=lost`、`lost_reason=probe_failed_4x`、`reclaimed_at>0`、`reclaim_reason=lost_reason`、`successor_needed=true`、`successor_since>0`、`draining=false`、`death_event_at` / `death_event_reason` 有值 | 终态字段齐全；`reclaim_reason == lost_reason`；旧 keepalive 停止、`_live` 已摘除 |
| rotation controller 下一 tick 产生接班计划（warm/pool 接管或 emergency bring-up） | 在 `successor_needed=true` 后及时补位；不因退休路径再创建同 kernel 新 runtime |

### C. heartbeat / OKX sweep 连续 404 退休

| 字段名 / 日志行 | 通过判据 |
|---|---|
| state：`kernel_dead_streak`、`kernel_dead_last_at`、`kernel_dead_reason`、`kernel_dead_source`（heartbeat/sweep） | 单次 404 只增 streak=1、状态仍 active、`reclaimed_at` 为空；瞬时超时/连接关闭/普通异常不增加该 streak |
| 日志 `lease_kernel_dead_pending lease_id=... source=... evidence=... streak=N/LIMIT (retire_at_threshold=1)` | N < LIMIT（默认阈值 >=2）时出现；`evidence` 为 404/kernel_missing/runtime_released 等明确分类 |
| 日志 `lease_retired_kernel_dead lease_id=... account=... source=... evidence=... streak=N/LIMIT reason=... successor_needed=1` | 达到阈值（默认 LIMIT=2）后出现；槽位释放（`holding_slugs()` 不再含该账号），`_live` 摘除 |
| state：`status=lost`、`lost_reason=kernel_dead[_404|_kernel_missing|_runtime_released]`、`reclaimed_at>0`、`reclaim_reason==lost_reason`、`retired_at>0`、`retire_reason==lost_reason`、`retired_by=heartbeat|sweep`、`successor_needed=true`、`successor_since>0`、`draining=false`、`error=kernel_dead_retired:{source}:{evidence}:streak=N` | 全部字段齐备；不立即 unassign runtime（该 runtime 可被接班复用） |
| 日志 `lease_kernel_dead_streak_reset lease_id=... source=...`；state `kernel_dead_streak=0`、`last_kernel_alive_at>0` | 成功后 streak 归零，旧 404 不累计 |
| env 覆盖 `COLAB_LEASE_KERNEL_DEAD_RETIRE_AFTER` | 低于 2 被钳到 2；单次 404 永不退休 |

### D. Kaggle bootstrap git credential staging

| 字段名 / 日志行 | 通过判据 |
|---|---|
| kernel 日志 `__KAGGLE_GITCRED__ {...}` / `__BRIDGE_GITCRED__ {...}` | 成功：JSON 含 `state="staged"`、`degraded=false`、`src`、`dst`、`mode="0o600"`、`bytes>0`、`ls_remote_rc=0`、`default_helper{helper,configs,skipped=false}`；无凭据明文 |
| 降级：同 JSON `state="degraded"`、`degraded=true`、`reason=staging_missing|staging_error|ls_remote_failed`，并有 `__KAGGLE_GITCRED_DEGRADED__ reason=... state=degraded` 及日志 `git cred staging degraded: reason=...` | 显式留证且 bootstrap 继续；此类 lane 只能按只读/无凭据使用，不得承担写回任务 |
| 租约侧复核：`stat -c '%a' ~/.config/git/credentials`；`HOME=/tmp GIT_TERMINAL_PROMPT=0 git ls-remote https://github.com/stickland1101/colab-lab.git refs/heads/beta` | mode `600`，ls-remote rc=0 且返回 beta 头；检查日志/输出不含凭据值 |

### E. git-credential capability 失败告警

| 字段名 / 日志行 | 通过判据 |
|---|---|
| 公开 state（`--lease-state-file`，默认 `~/.config/bridge/colab-lease.json`）顶层 `.gitcred_capability`：`window_s`、`failures_1h`、`last_failure_at`、`last_failure_reason`、`alert` | `window_s=3600`；发布的时间戳为 int 秒；`failures_1h>=1` 时 `alert=true`；`leases=[]` 时该块仍存在 |
| health：`python3 harness/lease_health.py <state> \| jq -e '.gitcred_capability.alert == true'` | bootstrap capability 失败后返回 rc=0（或 `.failures_1h >= 1`）；无租约时同时有 `status="none"` 和告警块 |
| 持久化 `state.json.gitcred_capability_failures` | 含 `window_s`、`events`、`last_failure_at`、`last_failure_reason`；重启 admin 后近 1h 计数恢复 |
| 日志 `gitcred_capability_bootstrap_failed phase=create_precheck|bootstrap failures_1h=N last_failure_at=... reason=...` | 每次失败尝试只计一次；`reason` 仅错误码/键名/路径，无凭据值；无 `gitcred_capability_alert_record_failed` 异常刷屏 |
| 时间窗 | 失败超过 3600s 后 `failures_1h=0`、`alert=false`；`last_failure_at`/`last_failure_reason` 仍保留最近一次供排障；旧 state 无该字段时 health 输出保持旧形状且不误报 |

### F. OKX hygiene / staging 完整性

| 字段名 / 日志行 | 通过判据 |
|---|---|
| 新租约 bootstrap 日志 `__BRIDGE_STAGING__ {...}` | `ready=true`、`missing=[]`、`harness.dir="/work/.colab-lab/harness"`、`harness.modules[]` 含 `okx_hygiene.py` 且带 `path/bytes/sha256`、`harness.missing=[]`；`gitcred.ready=true`（staged：`ls_remote_rc==0` 且 `staged=true`；capability：`keys==7` 且 `helper_found=true`） |
| 租约文件 `/work/.colab-lab/harness/okx_hygiene.py` | 存在、非空、mode `0644`；无需先 clone colab-lab 即可 `lane_instructions`/CLI 使用 |
| 失败日志 `STAGING-INCOMPLETE {...}` + `__BRIDGE_ERROR__ staging incomplete: ...` | `ready=false`、`missing` 明确为 `harness_modules` 和/或 `gitcred`，且**不得**出现 `__BRIDGE_BOOTSTRAP__ ok`；provider kernel-blocking 路径以非零退出 |
| 日志 `__BRIDGE_GITCRED__ failed error=...` | gitcred 异常时同时打 staging 证据（ready=false）后失败，不误报 ready |
| generic provider 无 staging 配置 | `__BRIDGE_GITCRED__ skipped (no stage roots configured)` 且 staging 输出 `gitcred.mode="disabled"`、`ready=true`，不因未配置 staging 误报 |
| 新租约 `lane-instructions` | 未显式指定 `--harness-dir` 且任务独占 clone 不存在时，指向 `/work/.colab-lab/harness/okx_hygiene.py` |

## 边界与残余风险

- 本 lane 仅只读回测并推送本报告与分支，未改 `main`/`beta`、未部署、未重启、未删分支。
- 未读取/打印/提交任何真实凭据值；staged 凭据仅用于 `git ls-remote` / fetch。
- Kaggle 已推送旧 kernel 的 `script.py` 不会热更新，需后续重建/重推 kernel 才能获得 staging 逻辑（沿用 `reports/kaggle-cred-staging-20261215.md` 的残余风险说明）。
- 本次目标套件与扩展相关套件均全绿；未做全仓全量测试（任务范围为 targeted 回测）。

COLAB-DEPLOY-BACKTEST-1206-DONE
