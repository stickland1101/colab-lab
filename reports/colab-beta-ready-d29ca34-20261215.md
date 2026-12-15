# colab-lab beta d29ca34 提升就绪核查（COLAB-BETA-READY-DONE）

- lane: `colab-beta-ready-1046`
- 分支: `investigate/colab-beta-ready-d29ca34-20261215`（从 `beta=d29ca34` 开出，只写本报告）
- 标记: `COLAB-BETA-READY-DONE`
- 结论: **READY（d29ca34 可由 supervisor 提升 main + 部署；未等待 5087/5090）**
- 边界: 未合 beta/main、未部署、未重启容器、未读写任何凭据值；只推报告分支。

## 0. Gate0 证据

| 条件 | 实测 |
|---|---|
| 租约主机（非 `hcss-ecs-47d5`）且 `/work` 存在 | `hostname=55a79afdfda1`；`/work` 存在且可写 |
| staged 凭据可读 colab-lab beta/main | `git ls-remote` 成功（未打印凭据值）：`beta=d29ca344eb00bcf023efdf08a5b62ee7e9a8a375`、`main=6149093f7b9ab1b3e71b3ca816da01947d2520a9` |
| 隔离目录可建 | `/work/colab-beta-ready-1046`（clone beta 并开报告分支） |
| 临时文件仅写 `/tmp/lane-colab-beta-ready-1046/` | 是（测试日志、TMPDIR、差异临时检出均在此） |
| `df` 余量 >= 20G | `/`（overlay，承载 `/work`）可用 **102G** |

## 1. 结论

**READY**。`d29ca34` 相对 `main=6149093` 包含 5083 五支批合及 workspace-sync 抑制状态持久化，
目标定向测试复跑 **862 passed, 31 subtests passed, EXIT=0**，五个部署后回测点均有可判字段/日志/自检输出。
建议 **先提升 d29ca34**，不等待在飞的 5087/5090（二者均以 d29ca34 为基线、尚未合入 beta/main，见第 5 节）。

### 调查期间远端 beta 前进提示

开始调查时 `origin/beta=d29ca34`；调查期间另一 lane 合入 `73d53c6 Merge fix/kaggle-cred-staging-20261215@adae0e7 into beta`
（`d29ca34..73d53c6` 仅 `kaggle/bootstrap.py`、`reports/kaggle-cred-staging-20261215.md`、`tests/test_kaggle_gitcred_staging.py`，+484 行，与 d29ca34 改动面不重叠）。
已确认 `d29ca34` 是 `73d53c6` 的祖先；对该增量单独跑 `tests/test_kaggle_gitcred_staging.py` 为 **6 passed**。
因此：若 supervisor 按本次核查目标提升 **d29ca34** 可直接执行；若改为提升当前 beta HEAD `73d53c6`，
它只比已验证的 d29ca34 多上述 3 文件增量，但仍应在部署记录中明确版本为 `73d53c6` 而非 `d29ca34`。

## 2. beta 相对 main 提交清单（`git log --oneline main..beta`）

```text
d29ca34 Merge branch 'fix/lease-staging-okx-hygiene-20261215' into beta (COLAB-BATCH-MERGE-1026)
0a52cc9 Merge branch 'fix/workspace-sync-newapi-source-20261215' into beta (COLAB-BATCH-MERGE-1026)
3dd48ff Merge branch 'fix/lease-heartbeat-404-retire-20261215' into beta (COLAB-BATCH-MERGE-1026)
45a8fcc Merge branch 'fix/kaggle-successor-lead-stagger-20261215' into beta (COLAB-BATCH-MERGE-1026)
a0a6f54 Merge branch 'fix/cred-capability-alert-20261215' into beta (COLAB-BATCH-MERGE-1026)
287fece fix(bootstrap): stage okx_hygiene and gate bootstrap on __BRIDGE_STAGING__ self-check
7a4bfc5 fix(lease): retire heartbeat/sweep leases on consecutive kernel 404
98ae60a fix(lease): classify workspace source missing per repo and skip broken repos
e219fd1 executor: alert on gitcred capability bootstrap failures
25099a7 fix(kaggle): anchor successor lead on drain_at and enforce 30min pushed stagger
7837290 Merge remote-tracking branch 'origin/fix/workspace-sync-suppression-persist-20261215' into beta
a8caa21 fix(lease): persist workspace sync suppression state
```

`git diff --stat main..beta`：**27 files changed, 3593 insertions(+), 166 deletions(-)**。

五支批合改动面：

| 合并 | 主题 | 主要文件 |
|---|---|---|
| `a0a6f54` | gitcred capability bootstrap 失败告警 state | `executor_lease.py`、`lease_health.py`、`scheduler.py`、`test_gitcred_capability.py`、docs |
| `45a8fcc` | Kaggle successor lead 锚 `drain_at` + 30min pushed stagger | `kaggle_lease.py`、`kaggle-accounts.json`、`kaggle_stagger_sim.py`、`test_kaggle_lead_stagger_20261215.py`、`test_kaggle_lease.py` |
| `3dd48ff` | 连续 kernel 404 退休心跳/sweep 租约 | `config.py`、`executor_lease.py`、`test_executor_lease.py` |
| `0a52cc9` | workspace_sync 缺源分类与按 repo 跳过 | `executor_lease.py`、`test_executor_lease.py`、report |
| `d29ca34` | okx_hygiene staging + staging 自检门 | `staging_bundle.py`（新）、`colab_templates.py`、`provider_bootstrap.py`、`okx_hygiene.py`、`test_lease_staging_bundle_20261215.py`、docs |

## 3. targeted 测试复跑（d29ca34，离线）

命令（忽略缓存/字节码，TMPDIR 在 `/tmp/lane-colab-beta-ready-1046/tmp`）：

```bash
python3 -m pytest -q -p no:cacheprovider \
  tests/test_gitcred_capability.py \
  tests/test_kaggle_lead_stagger_20261215.py tests/test_kaggle_lease.py \
  tests/test_kaggle_stagger.py tests/test_kaggle_stagger_sim.py \
  tests/test_kaggle_successor_link.py tests/test_lease_no_reclaim_record_times_20261215.py \
  tests/test_lease_params.py tests/test_executor_lease.py \
  tests/test_lease_staging_bundle_20261215.py tests/test_bootstrap_credstage.py \
  tests/test_colab_cred_helper_install_20261215.py tests/test_okx_disk_gate_layer_20261211.py \
  tests/test_plug_provider_bootstrap.py tests/test_bootstrap_sha_hardfail.py \
  tests/test_okx_sweep_lifecycle_20261211.py tests/test_codex_bootstrap_install_20261209.py \
  tests/test_lease_bridge_refresh_20261215.py tests/test_scheduler.py \
  tests/test_admin_lease_routes.py tests/test_rotation.py tests/test_rotation_controller.py
```

结果：**862 passed, 31 subtests passed in 419.82s (0:06:59), EXIT=0**（0 failed / 0 skipped）。
注：题述批合汇报的 `407 passed + 23 subtests` 是五支合并时子集；本次复跑覆盖五支新增与相关 lease/bootstrap/kaggle/rotation 套件，范围更大且全绿。

## 4. 部署后回测清单（按五支）

> 以下为部署后应在运行中的控制面/新租约上核对的字段与判据；本次未执行部署、未改控制面。

### 4.1 capability 失败告警 state（`a0a6f54`）

- state 顶层始终发布 `gitcred_capability`（即使 `leases=[]`）：
  `window_s=3600`、`failures_1h`、`last_failure_at`、`last_failure_reason`（redact/截断 400）、`alert`（`failures_1h >= 1`）。
- 控制面 state 持久化 `state.json.gitcred_capability_failures`，admin 重启可恢复窗口计数。
- 回测命令/判据：

```bash
python3 harness/lease_health.py <lease-state.json> | jq -e '.gitcred_capability'
# 正常部署后：.gitcred_capability.alert == false 且 failures_1h == 0（或旧 state 无该字段时保持兼容输出）
# 人工触发一次 capability bootstrap 失败后：state 与 health 均出现 failures_1h >= 1、alert == true；
# 超过 3600s 后 health 将计数归零、alert == false。
```

- 验证点：无租约（create 预检失败）时 `status=none` 仍带告警块；旧 state 无字段不误报；
  existing-lease refresh/workspace sync 的 capability 失败不计入本窗口（专门对应“新租约建不起来”）。

### 4.2 heartbeat 404 退休（`3dd48ff`）

- 配置：`COLAB_LEASE_KERNEL_DEAD_RETIRE_AFTER`（默认同 `probe_degraded_at()=2`，下限 2）。
- 单次 404/瞬时或泛化错误绝不退休；心跳与 OKX sweep 共享连续失败计数 `kernel_dead_streak`。
- 连续达到阈值后租约转 `LOST`，字段：`status=lost`、`lost_reason/retire_reason`（`kernel_dead_<evidence>` 或 `kernel_dead`）、
  `retired_by=<heartbeat|okx_sweep>`、`kernel_dead_streak/reason/last_at/source`、`successor_needed=true`、`successor_since`、`reclaimed_at/reclaim_reason`；
  日志 `lease_retired_kernel_dead ... successor_needed=1`，并释放账号槽位、停止旧 keepalive。
- 回测清单：
  - 注入 1 次 404 → 日志 `lease_kernel_dead_pending ... streak=1/2`，lease 仍 active、`successor_needed` 不置位；
  - 连续第 2 次 404（或 OKX sweep 同样 404）→ `status=lost`、`kernel_dead_streak>=2`、`successor_needed=true`，下一 tick 有接班；
  - 一次成功探活/心跳后 streak 归零；401/5xx/网络错误不得进入退休。

### 4.3 okx_hygiene staging 自检（`d29ca34`）

- 新租约 bootstrap 在 gitcred 之后将 `okx_hygiene.py` 原子落到 `/work/.colab-lab/harness/okx_hygiene.py`（0644，记录 path/bytes/sha256），
  再输出统一证据行：`__BRIDGE_STAGING__ {"ready": true, "missing": [], "harness": {...okx_hygiene.py...}, "gitcred": {...}}`。
- 缺失判据：缺 harness 模块或 gitcred 未 ready → `__BRIDGE_STAGING__` 中 `ready=false`、`missing` 含 `harness_modules`/`gitcred`，
  同时打印 `STAGING-INCOMPLETE {missing,harness_missing,gitcred_ready}`，随后 `fail("staging incomplete: ...")`，不出现 `__BRIDGE_BOOTSTRAP__ ok`；
  gitcred 自身失败仍保留 `__BRIDGE_GITCRED__ failed ...` 与 `__BRIDGE_ERROR__`。
- `okx_hygiene.lane_instructions()` 未显式指定 harness_dir 且 `/work/colab-lab/harness` 不存在时，优先使用 staged 目录 `/work/.colab-lab/harness`。
- 回测清单：
  - 新建租约 bootstrap 日志 grep `__BRIDGE_STAGING__` 为 `ready=true`，且租约内 `/work/.colab-lab/harness/okx_hygiene.py` 存在、非空、sha256 与输出一致；
  - 负向：移除 staging 模块或禁用 gitcred staging 后 bootstrap 输出 `STAGING-INCOMPLETE` 且 `ready=false`，不报 ready；
  - OKX lane 任务书取码命令指向 staged `okx_hygiene.py`（不再因轮换租约缺模块整轮 Gate0-2 失败）。

### 4.4 workspace_sync newapi 源判定（`0a52cc9`，含 `a8caa21` 持久化）

- `classify_workspace_source(root, paths)` 按 repo 返回 `reason`：
  `ok` / `repo_absent`（repo 目录不在挂载）/ `repo_empty`（目录在但清单路径全缺）/ `git_missing`（缺 `.git`）/ `paths_missing`（个别路径缺）；
  另探测 `git.origin=present|missing|unverified`（只判断存在性，不记录 URL 原文、不阻断同步）。
- 部分缺源：只跳过缺源 repo，健康 repo 照常打包；日志 `workspace_sync_source_skip repos=<r> reason=<r=reason> missing=<paths> action=partial`，
  同步阶段 `workspace_sync_partial lease_id=... skipped=... missing=...`，租约 `last_error` 留 `workspace_sync_failed:source_skipped:<r=reason>`。
- 全部缺源：fetch 阶段不打包上传，日志 `workspace_sync_failed lease_id=... stage=fetch error=...` 带 `reason=`/`missing=`，
  租约 `last_error` 后缀 `workspace_sync_failed:source_missing:<repo>:<repo=reason>`，按配置性错误长退避并落盘 `workspace-sync-backoff.json`。
- 回测清单：
  - 部署后检查控制面挂载源（只读）：`/home/collin/newapi` 当前在控制面侧只有 `.restore-placeholder` + `.secrets/`，按分类器应为 `newapi=repo_empty`
    （这是外部控制面工作区状态，本批不恢复它）；预期日志出现 `reason=newapi=repo_empty`，健康 repo 仍同步，租约不因 newapi 缺失整体同步失败；
  - 确认日志 `missing=` 列出相对路径而不含任何凭据值；控制面恢复 checkout 后 next attempt 自动转 `ok` 并清零退避；
  - 检查 admin 重启后 backoff/suppress 状态从 `<state-dir>/workspace-sync-backoff.json` 恢复且损坏文件被隔离回退。

### 4.5 Kaggle successor lead（`45a8fcc`）

- 配置（`harness/kaggle-accounts.json` `lease` 节已改）：`successor_lead_s=14400`、`successor_lead_min_s=14400`、
  `successor_lead_adaptive=true`、`successor_lead_margin_s=3600`、`successor_lead_alert_horizon_s=14400`、
  `successor_lead_handover=true`、`stagger_min_push_gap_s=1800`；env 可覆盖（`KAGGLE_SUCCESSOR_LEAD_S`/`KAGGLE_STAGGER_MIN_PUSH_GAP_S` 等），
  `successor_lead_s` 下限夹回 4h，`proactive_reclaim` 默认 False 语义未改。
- snapshot/state 可判字段：每租约 `drain_at/drain_in_s/in_lead_window/has_live_successor/lead_short/successor_alert_reason/lead_successor_at/lead_handover_at`；
  `successor_lead.anchor="drain_at"`、`trigger="drain_at - (queue_p95 + margin)"`、`effective_s`；`stagger.min_push_gap_s=1800`。
- 日志/告警：`ALERT successor_lead_short ... reason=drain_horizon_no_successor`（`drain_at-now<4h` 且同槽无 starting/live successor，按小时/槽抑制）；
  `min_push_gap` 等 30min 硬闸（连 `expiry_override` 也破不了）；满票交接仅在显式开启回收且该槽实测会话数为 0、间隔≥30min 时发生并记 `lead_handover_at`。
- 回测清单：
  - 部署后首轮 snapshot 检查 `successor_lead.anchor == "drain_at"`、`stagger.min_push_gap_s == 1800`；
  - 观察下一次 5 槽 drain 前 4h（13:17–15:17 形态）应逐槽每 ≥30min 推送，5 个 `started/expires` 各不相同，无同 tick 整批；
  - 若出现 `drain_at-now<4h` 且无在途 successor，应见 `ALERT successor_lead_short` 且租约 `lead_short=true`、`successor_alert_reason="drain_horizon_no_successor"`；
  - 检查 `proactive_reclaim=False` 下健康租约不被回收（只告警），交接日志仅在会话数=0 时出现。

## 5. 与在飞 5087 / 5090 的先后关系

调查时（含远端复核）：

| lane | 分支/状态 | 基线 | 是否已合 beta/main |
|---|---|---|---|
| 5087 `executor-units-line` | `/work/colab-executor-units-line-1046` `fix/executor-units-line-20261215` 仍指 `d29ca34`，worktree 干净、无新提交；未推送该 fix 分支 | `d29ca34` | 否 |
| 5090 `lease-pong` | `/work/colab-lease-pong-1046` `fix/lease-pong-timeout-retire-20261215` 提交 `1236ae0`（并已推远端同名分支）：`executor_lease.py` +28/-6、2 测试文件、报告，共 +172/-6 | `d29ca34` | 否 |

- 二者都是 **在 d29ca34 之上**的增量后续（5090 明确依赖 d29ca34 已有的心跳/404 退休契约，补齐 pong-timeout 异常断连路径的
  `successor_needed/successor_since` 与 `lease_lost` 日志；自身基线测试为 `536 passed`，修复后 `537 passed`）。
- **推荐：先提升 d29ca34（不等待 5087/5090）。** 理由：等待会造成循环依赖且让已全绿验证的 d29ca34 目标持续漂移；
  5087/5090 后续按正常 merge lane 合入 main/beta 后再走各自提升；若先等其合入，则部署版本不再是本次验证的 d29ca34，
  需重新做合并后全量验证。当前二者均未合入，故不阻塞本次提升。
- 若 supervisor 计划一次提升多个 lane：也应在提升记录中固定所部署 exact SHA，并在 5090/5087 合入后另跑
  `tests/test_lease_pong...`/`test_rotation_executor_events.py`/`test_executor_lease.py` 等回归后再部署。

## 6. 验收

- 报告分支已推并 `git ls-remote` 核实头：见推送后记录。
- 结论：**READY**（证据见 Gate0、提交清单、862 passed/31 subtests、五支回测判据、在飞先后关系）。
- 未记已部署；未改 beta/main；未碰凭据值。

COLAB-BETA-READY-DONE
