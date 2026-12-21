# COLAB-7496 部署前置检查清单与 canary（未部署）

- Marker：`COLAB-7496-DEPLOY-PREP2-DONE`
- Lane / 分支：`fix/colab-7496-deploy-prep2-20261221`
- 仓库：`stickland1101/colab-lab`
- Isolation / temp：`/tmp/lane-7496b-1933/colab-lab`（独立 clone）、`/tmp/lane-7496b-1933/`（日志与临时 fixture）
- 性质：**纯部署前置准备（pure prep）**；未合并 `beta`/`main`、未部署、未重启服务、未改生产配置/状态
- 验收口径：`active>=4` **且** `relay>=4`，连续保持 **30 分钟**（`window=1800s`）

## 结论

1. **7496 修复已在 colab `beta`（`1a6b887`），但尚未部署**；`main`（`9af8612`）是 `beta` 的祖先，`main...beta = 0 4`，无冲突，可快进（本次不执行合并/部署）。
2. 差异 5 files / +731 −8 中，只有 `harness/rotation.py`、`tests/test_rotation.py`、`tests/smoke_replenish_stagger_minserving_20261221.py` 与 7496 运行/验证面相关；2 份 `reports/*.md` 为文档。
3. 在隔离 clone 新增可执行部署 canary：`harness/replenish_canary.py`（入口 `python3 -m harness replenish-canary`），独立测量 provider `active` 与 relay `relay_agents`，按连续 30 分钟窗口返回三态 `0 PASS / 1 FAIL / 3 UNKNOWN`。
4. Canary smoke 已真实执行（全离线 fixture + 真 CLI 子进程）：**`SMOKE_RC=0`，`SMOKE_OK`**；beta 7496 原 smoke 真跑 `SMOKE_RC=0`，`tests/test_rotation.py` `113 passed, 8 subtests passed`。
5. **当前生产验收仍是 `UNKNOWN`**：本 lane 无实时 `relay-status.json` / `provider-status/colab.json` / 运行中的 rotation controller，canary 默认路径 dry-run 诚实返回 `UNKNOWN`（rc=3），**未把 UNKNOWN 当 PASS**。

## Gate0（继续前正向检查，全部通过）

| 检查项 | 实测证据 | 结果 |
|---|---|---|
| 非控制面宿主 | `hostname` = `e1a1f574e39e`（≠ `hcss-ecs-47d5`） | PASS |
| `/work` 与仓库存在 | `/work/colab-lab` 存在且为 git 仓；另有 `/work/bridge` 等只读参考 | PASS |
| Git 私仓改写 | `/tmp/.gitconfig`：`url.https://code.stickland.top/v1/cred/v1/git/git/github/.insteadof` 覆盖 `https://github.com/` 与 `git@github.com:`；CNB 同理；`origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git` | PASS |
| 磁盘 | `df -h /work /tmp`：overlay 108G，`Avail 105G (3%)` | PASS |
| 隔离证据 | 独立 clone `/tmp/lane-7496b-1933/colab-lab` + 独立 beta worktree `/tmp/lane-7496b-1933/beta-verify`；未改共享 `/work/colab-lab` | PASS |

## 1. `main` vs `beta` 差异核验（只读）

远端真实 ref（`git ls-remote`）：

```text
1a6b887d2c50af8bf39800a87bc9176b0a876fae	refs/heads/beta
4627051e718a7a5c0e40f1498a97f64c3fd4226d	refs/heads/fix/colab-7496-deploy-prep2-20261221
9af86124c9705bd07076aa38851394d3dedfccd3	refs/heads/main
```

- `git merge-base origin/main origin/beta` = `9af86124c9705bd07076aa38851394d3dedfccd3`（= main）
- `git rev-list --left-right --count origin/main...origin/beta` = **`0 4`**（main 无独有提交，beta 领先 4；无合并冲突，快进即可）
- `git diff --numstat origin/main origin/beta`：

```text
18	5	harness/rotation.py
295	0	reports/dedup-inventory-20261221.md
160	0	reports/replenish-stagger-minserving-20261221.md
146	0	tests/smoke_replenish_stagger_minserving_20261221.py
112	3	tests/test_rotation.py
```

beta 独有 4 commits：

```text
1a6b887 Merge branch 'fix/colab-replenish-stagger-minserving-20261221' into beta
c8dfd4b fix(rotation): 低于 min_serving 时错峰不挡补位
aa5e176 docs: finalize dedup inventory (DONE marker, verified counts)
c7191b9 docs: dedup inventory checkpoint (hypotheses + family quantification)
```

运行面影响分析：

- `harness/rotation.py`（+18 −5）是唯一运行时改动：`_capacity_actions` 原先在 `_warm_stagger_remaining > 0` 时直接 `return []`，即使 `serving < min_serving` 也挡住补位；现在低于 `min_serving` 时写入 `pool_state["stagger_bypass"]="below_min_serving"` 并放行 warm 创建，`_finalize_pool_reason` 追加「错峰放行（低于 min_serving 先补缺口）」；达到 `min_serving` 后仍按 30min `stagger_s` 错峰。
- `tests/test_rotation.py`、`tests/smoke_replenish_stagger_minserving_20261221.py` 是 7496 的行为锁定与可执行 smoke；报告 2 份不进入运行时。
- 结论：**部署目标 = `beta@1a6b887`（或其后包含该提交的合并提交）**；若部署 keeper 推进时 `beta` 已变化，必须以新 head 重跑本报告差异与测试，不得默认为同一部署物。

## 2. 部署前置检查清单（给部署 keeper；本 lane 不执行）

> 以下步骤全部在控制面/宿主机执行；本 lane 只产出清单与脚本，**未部署**。

### 2.1 上线前（只读门禁）

- [ ] 确认发布 ref 包含 `1a6b887`（或其 `c8dfd4b` 行为）：`git merge-base --is-ancestor 1a6b887d2c50af8bf39800a87bc9176b0a876fae <release-ref>`；记录 release ref 与随后镜像 digest。
- [ ] 若走 `main` 发布：确认 `main` 已快进/包含 beta 并复核 `git rev-list --left-right --count main...beta`；本次 lane **未**做此合并。
- [ ] 把本分支的 canary 能力带入发布物（合入本分支或从本分支 checkout 运行）：`harness/replenish_canary.py`、`harness/__main__.py` 的 `replenish-canary` 注册项、`tests/test_replenish_canary_20261221.py`、`tests/smoke_replenish_canary_20261221.py`。未合入前本分支文件仍在 `fix/colab-7496-deploy-prep2-20261221`。
- [ ] 在发布 checkout 复跑离线验证（期望全 rc=0）：
  - `python3 tests/smoke_replenish_stagger_minserving_20261221.py`
  - `python3 -m pytest tests/test_rotation.py -q`
  - `python3 tests/smoke_replenish_canary_20261221.py`
  - `python3 -m pytest tests/test_replenish_canary_20261221.py -q`
- [ ] 记录当前线上镜像 digest / 启动命令，作为回滚目标；保留现有宿主机状态与配置，不要从仓库模板覆盖。

### 2.2 部署与挂载核对（控制面/容器）

- [ ] 用包含 `beta@1a6b887`（及 canary）的源码重建 admin 镜像，或按既有流水线发布；记录新镜像 digest。
- [ ] 核对容器挂载至少包含（见 `Dockerfile` 与 `docs/LEASE-ROTATION.md §3.1.3`）：
  - `~/.config/colab-lab` → `/home/colab/.config/colab-lab`
  - `~/.local/state/colab-lab` → `/home/colab/.local/state/colab-lab`
  - `~/.config/bridge` → `/home/colab/.config/bridge`（含 token/lease 文件，勿打印内容）
  - `~/.local/state/bridge` → `/home/colab/.local/state/bridge:ro`（**必须**：`relay-status.json` 与 `executor-events.jsonl` 来源）
- [ ] 若使用非默认路径，设置并核对容器内环境变量：`BRIDGE_RELAY_STATUS`（覆盖 relay-status 路径）、`COLAB_LAB_PROVIDER_STATUS_DIR`（provider-status 目录）；确保 canary 与控制器看到同一路径。
- [ ] 保留线上 `~/.config/bridge/colab-lease.json`、`~/.config/bridge/colab.token`、`~/.config/bridge/executor/*`、`~/.config/colab-lab/rotation.json` 等既有文件，不用仓库模板覆盖。
- [ ] 确认只有一个 rotation controller 实例（无重复 systemd/supervisor/手工进程同时写状态）；若有旧实例先停再从唯一入口启动。
- [ ] 启动后确认 admin 容器健康检查/日志正常，且 rotation controller tick 在推进（state `last_plan` 更新，provider-status 发布时间不超过 120s，relay-status 更新时间不超过 180s）。

### 2.3 上线后验收（硬门槛）

- [ ] 先做只读即时探测，确认 canary 能读到两份状态文件（`--dry-run`，不等待、不会判 PASS）：
  - 控制面容器/宿主：`python3 -m harness replenish-canary --dry-run --json`
  - 期望：有实时文件时返回 `active` / `relay` 数值；若任一路径缺失/过期则 rc=3 `UNKNOWN`，先修挂载/路径，**不得当作通过**。
- [ ] 真跑 30 分钟验收（默认 `window=1800s`, `interval=15s`, `max_gap=180s`；需在能读取实时文件的控制面环境运行）：
  - `python3 -m harness replenish-canary --json --evidence-out /tmp/colab-replenish-canary-<ts>.jsonl`
  - **PASS 条件：rc=0，且窗口内每个样本 `active>=4` 且 `relay>=4` 连续 >=1800s（样本间隔不超过 180s）**。
  - rc=1 `FAIL`：新鲜观测明确出现 `active<4` 或 `relay<4`，按回滚/修复流程处理。
  - rc=3 `UNKNOWN`：文件缺失/过期/窗口不足，保持观察并诊断，**不算验收通过**。
- [ ] 若需要复用已有样本：`python3 -m harness replenish-canary --replay <evidence.jsonl> --json`（仍按同一 30min 阈值判定）。
- [ ] 观察 7496 行为：当 `serviceable < min_serving` 且 `stagger_wait_s>0` 时，`rotation-state` 的 `last_plan.pool_state.stagger_bypass == "below_min_serving"` 且出现 warm 创建动作；达到 `min_serving` 后 `top_up_blocked == "stagger"` 保留相位错峰。
- [ ] 验收记录附 canary 命令、rc、最后样本 JSON 与证据文件路径；`active=4` 单独不能证明 `relay>=4`。

### 2.4 回滚

- 恢复上一版镜像 digest/启动命令，保留全部宿主机状态、租约与配置卷；不要删 `~/.config/colab-lab`、`~/.config/bridge`、`~/.local/state/bridge`。回滚后重跑 canary dry-run 确认观测路径仍可读。

## 3. Canary 脚本与真跑证据

### 3.1 脚本位置与接口（本分支新增）

- 模块：`harness/replenish_canary.py`（注册入口 `harness/__main__.py` → `replenish-canary`）
- 入口命令：`python3 -m harness replenish-canary`（也支持 `python3 harness/replenish_canary.py`）
- 三态：`0=PASS` / `1=FAIL` / `3=UNKNOWN`；`--dry-run` 单次只读探测（不睡、不判 PASS）；`--replay JSONL` 重放已有样本；`--evidence-out` 仅在显式指定时追加样本 JSONL，默认不写。
- 口径：
  - `active`：`provider-status/colab.json`（`provider_status.normalize_status_doc` + `mark_stale` 120s 新鲜度）中 `state == "active"` 的后端数；非 active（如 `starting`/`warm`）不计。
  - `relay`：`relay-status.json`（复用 `rotation_controller.read_relay_backend_states` 的 180s 新鲜度/结构校验）中 `groups[].agents/members/backends` 归属到 colab 池的注册数；逐行对齐 bridge `internal/bridgedb/supply_watermark.go::relayAgentsByPool`（members 排序截断，剩余按 backends 池权重分配，无名回退 resident）。**不通过 active 推算 relay**，直接覆盖 `active=4 relay=1` 的假通过风险。
  - 判定：窗口内任一真观测低阈值 = `FAIL`（确定失败优先于未知）；否则需最新连续 PASS 样本跨度 >=1800s 且相邻间隔 <=180s；文件缺失/过期/窗口不足 = `UNKNOWN`。
- 已知边界：relay 归类采用名称启发式（与 bridge `SupplyPoolFor` 名称分支一致；当前 colab 后端名为 `colab-*`）；若线上后端名不含 `colab`/`kaggle`/`modelscope` 且依赖 bridge DB 元数据分类，canary 可能把 colab 归到 resident 而报 FAIL，此时应以 bridge `pool_watermark` 口径人工复核后再判定，不得直接忽略。

### 3.2 真跑 dry-run（本 lane 生产路径，诚实 UNKNOWN）

命令：

```bash
cd /tmp/lane-7496b-1933/colab-lab
python3 -m harness replenish-canary --dry-run
```

原始输出（rc=3）：

```text
[replenish-canary] 2026-12-21T11:52:11Z active=None relay=None state=UNKNOWN provider-status 文件缺失：/tmp/.local/state/colab-lab/provider-status/colab.json；relay-status 缺失/非法/过期（>180s）：/tmp/.local/state/bridge/relay-status.json
{"active_threshold": 4, "latest": {"active": null, "active_state": "unknown", "observed_at": 1797853931.619, "observed_at_iso": "2026-12-21T11:52:11Z", "reason": "provider-status 文件缺失：/tmp/.local/state/colab-lab/provider-status/colab.json；relay-status 缺失/非法/过期（>180s）：/tmp/.local/state/bridge/relay-status.json", "relay": null, "relay_state": "unknown", "state": "UNKNOWN"}, "max_gap_s": 180.0, "mode": "dry-run", "pass_streak_s": 0.0, "provider_status": "/tmp/.local/state/colab-lab/provider-status/colab.json", "reason": "最新样本不可确认：provider-status 文件缺失：/tmp/.local/state/colab-lab/provider-status/colab.json；relay-status 缺失/非法/过期（>180s）：/tmp/.local/state/bridge/relay-status.json", "relay_status": "/tmp/.local/state/bridge/relay-status.json", "relay_threshold": 4, "samples": 1, "verdict": "UNKNOWN", "window_s": 1800.0}
DRY_RC=3
```

### 3.3 Canary smoke 真跑（离线 fixture + 真 CLI 子进程）

命令：

```bash
TMPDIR=/tmp/lane-7496b-1933 python3 tests/smoke_replenish_canary_20261221.py
```

原始输出（rc=0，`SMOKE_OK`）：

```text
## dry-run missing sources -> UNKNOWN
CMD: /usr/bin/python3 -m harness replenish-canary --dry-run --provider-status /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-provider.json --relay-status /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-relay.json --json
STDOUT: {"active_threshold": 4, "latest": {"active": null, "active_state": "unknown", "observed_at": 1797854001.343, "observed_at_iso": "2026-12-21T11:53:21Z", "reason": "provider-status 文件缺失：/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-provider.json；relay-status 缺失/非法/过期（>180s）：/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-relay.json", "relay": null, "relay_state": "unknown", "state": "UNKNOWN"}, "max_gap_s": 180.0, "mode": "dry-run", "pass_streak_s": 0.0, "provider_status": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-provider.json", "reason": "最新样本不可确认：provider-status 文件缺失：/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-provider.json；relay-status 缺失/非法/过期（>180s）：/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-relay.json", "relay_status": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/missing-relay.json", "relay_threshold": 4, "samples": 1, "verdict": "UNKNOWN", "window_s": 1800.0}
RC=3 EXPECT=3
## live short-window real files -> PASS
CMD: /usr/bin/python3 -m harness replenish-canary --provider-status /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/provider-status/colab.json --relay-status /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/relay-status.json --interval 0.05 --window 0.2 --duration 0.25 --max-gap 0.2 --json
STDOUT: {"active_threshold": 4, "duration_s": 0.25, "evidence_out": "", "interval_s": 0.05, "latest": {"active": 4, "active_state": "ok", "observed_at": 1797854002.813, "observed_at_iso": "2026-12-21T11:53:22Z", "reason": "", "relay": 4, "relay_state": "ok", "state": "PASS"}, "max_gap_s": 0.2, "mode": "live", "pass_streak_s": 0.25, "provider_status": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/provider-status/colab.json", "reason": "连续 0.2s 全部 active>=4 且 relay>=4（window=0.2s）", "relay_status": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/relay-status.json", "relay_threshold": 4, "samples": 6, "verdict": "PASS", "window_s": 0.2}
RC=0 EXPECT=0
## replay 30min all >=4 -> PASS
CMD: /usr/bin/python3 -m harness replenish-canary --replay /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/pass-30min.jsonl --json
STDOUT: {"active_threshold": 4, "max_gap_s": 180.0, "mode": "replay", "pass_streak_s": 1800.0, "reason": "连续 1800.0s 全部 active>=4 且 relay>=4（window=1800.0s）", "relay_threshold": 4, "replay": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/pass-30min.jsonl", "samples": 31, "verdict": "PASS", "window_s": 1800.0}
RC=0 EXPECT=0
## replay latest relay=3 -> FAIL
CMD: /usr/bin/python3 -m harness replenish-canary --replay /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/fail-30min.jsonl --json
STDOUT: {"active_threshold": 4, "max_gap_s": 180.0, "mode": "replay", "pass_streak_s": 0.0, "reason": "存在 1 个低于阈值样本；首个 1790001800.0：active=4 relay=3（relay=3 < 4）", "relay_threshold": 4, "replay": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/fail-30min.jsonl", "samples": 31, "verdict": "FAIL", "window_s": 1800.0}
RC=1 EXPECT=1
## replay latest unknown -> UNKNOWN
CMD: /usr/bin/python3 -m harness replenish-canary --replay /tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/unknown-30min.jsonl --json
STDOUT: {"active_threshold": 4, "max_gap_s": 180.0, "mode": "replay", "pass_streak_s": 0.0, "reason": "最新样本不可确认：active 缺失/非整数", "relay_threshold": 4, "replay": "/tmp/lane-7496b-1933/replenish-canary-smoke-xqxqt_u9/unknown-30min.jsonl", "samples": 31, "verdict": "UNKNOWN", "window_s": 1800.0}
RC=3 EXPECT=3
SMOKE_OK
```

单测原始结果：

```text
$ TMPDIR=/tmp/lane-7496b-1933 python3 -m pytest tests/test_replenish_canary_20261221.py -q
13 passed in 0.83s
```

### 3.4 beta 7496 原 smoke / 回归真跑（deploy target 验证）

在独立 beta worktree `/tmp/lane-7496b-1933/beta-verify`（`1a6b887`）执行：

```text
$ python3 tests/smoke_replenish_stagger_minserving_20261221.py
SMOKE_RC=0
SMOKE_OK
{"2of4_pool_state": {"gap": 2, "max_serving": 8, "min_serving": 4, "serviceable": 2, "stagger_bypass": "below_min_serving", "stagger_bypass_detail": "serviceable 2 < min_serving 4（缺口 2），错峰等待 438s 不挡补位", "stagger_wait_s": 438.0, "top_up": "warm", "top_up_blocked": null, "top_up_blocked_detail": null, "warm_present": false, "warm_valid": false}, "2of4_reason": "healthy, remaining=20000s + min_serving unmet 2/4（缺口 2）, warm 创建中，错峰放行（低于 min_serving 先补缺口）", "4of4_pool_state": {"gap": 0, "max_serving": 8, "min_serving": 4, "serviceable": 4, "stagger_wait_s": 438.0, "top_up": "warm", "top_up_blocked": "stagger", "top_up_blocked_detail": "warm 错峰等待 438s（避免与 active 同生同死）", "warm_present": false, "warm_valid": false}, "4of4_reason": "healthy, remaining=20000s + warm absent, 未补位原因: 错峰等待（warm 错峰等待 438s（避免与 active 同生同死））", "cooling_pool_state": {"gap": 3, "max_serving": 8, "min_serving": 4, "serviceable": 1, "stagger_bypass": "below_min_serving", "stagger_bypass_detail": "serviceable 1 < min_serving 4（缺口 3），错峰等待 438s 不挡补位", "stagger_wait_s": 438.0, "top_up": "warm", "top_up_blocked": "backoff", "top_up_blocked_detail": "近期失败/冷却中", "warm_present": false, "warm_valid": false}, "cooling_reason": "healthy, remaining=20000s + min_serving unmet 1/4（缺口 3）, 未补位原因: backoff（近期失败/冷却中）"}

$ TMPDIR=/tmp/lane-7496b-1933 python3 -m pytest tests/test_rotation.py -q
........................................................................ [ 63%]
.........................................                        [100%]
113 passed, 8 subtests passed in 1.28s
```

## 4. 新问题（new problems）

1. **生产当前验收状态 = UNKNOWN（未部署，无法在本 lane 测实时）**：本 lane 无 `relay-status.json`、无 `provider-status/colab.json`、无运行中的 rotation controller；canary dry-run 原始返回 rc=3 `UNKNOWN`。部署后必须在控制面容器/宿主真跑 30 分钟，rc=0 才算通过；之前任何报告都不能把本 lane 当作已完成验收。
2. **`active>=4` 单独不等于 `relay>=4`**：bridge `lease-watermark-verify2-20261221.md` 实测出现过 `provider active=4` 但 `relay_agents=1`（`starting` 租约被 relay 接受但不计入 provider active）。7496 原报告只定义了联合验收，原 smoke 未测 relay；本分支 canary 分别独立测量并联合判定，部署验收必须使用该口径或等价证据。
3. **relay-status 挂载/路径是硬前提**：relay 状态在宿主 `~/.local/state/bridge/relay-status.json`，容器必须只读挂载 `~/.local/state/bridge`，否则 canary 和控制器都读不到（`read_relay_backend_states` 返回 None，告警/验收应为 UNKNOWN；若 override `BRIDGE_RELAY_STATUS` 指到未挂载路径同理）。上线时需核对实际启动命令包含该挂载。
4. **部署触发链仍未推进**：`beta` 已含 7496 而 `main` 仍在 `9af8612`；`docs/EXECUTOR.md` 记录镜像流水线仅 push `main`/`v*` 构建。因此需要部署 keeper 明确把 beta 推进到可发布 ref（或另行选 release ref）并重建镜像；本 lane 按约束未合并/未部署。
5. **Canary 跨分支待带入发布物**：canary 代码只在本 lane 分支，尚未在 beta/main；部署验收前需合入或直接从本分支运行，否则发布物里没有 `python3 -m harness replenish-canary`。
6. **Canary relay 归类的边界**：当前按 bridge `SupplyPoolFor` 的名称启发式归属（`colab-*` 等）；若未来线上 backend 名改为无语义名并依赖 bridge DB `kind/provider` 元数据，本脚本可能把 colab 误归 resident 导致 FAIL。当前仓库与 bridge fixture 中 colab 后端均带 `colab` 名；若出现该情况需先人工用 `pool_watermark` 复核，不能把脚本 FAIL 当作唯一真相。
7. **已确认非阻塞**：7496 smoke 的 cooling 场景 `stagger_bypass=below_min_serving` 同时 `top_up_blocked=backoff`（退避优先阻止创建），属于既有退避逻辑，不是回归。

## 5. 全流程节（资源 / 若不存在时的处理 / 债务入 PLAN）

### 5.1 触及资源

| 资源 | 动作 | 若不存在/失败时的处理 |
|---|---|---|
| 共享 `/work/colab-lab` | 只读 Gate0/差异证据；未修改 | 不存在则 Gate0 BLOCKED（本 lane 存在） |
| 共享 `/work/bridge` | 只读参考 `supply_watermark.go` / `relayctl.go` / 既有报告；未修改未推送 | 不存在则 relay 合同核验退回本仓 `rotation_controller` 文档与既有 bridge 报告，不能猜口径；本 lane 存在 |
| 独立 clone `/tmp/lane-7496b-1933/colab-lab` | 创建/切分支/提交/推送本 lane 分支 | 不存在则按 Gate0 重克隆；clone/fetch 失败先查 insteadOf broker 凭据，仍失败则 blocked 零写停止 |
| 独立 beta worktree `/tmp/lane-7496b-1933/beta-verify` | detached `origin/beta`，只读跑 smoke/pytest | 不存在则 `git worktree add`；失败则改用独立 clone 校验 beta，不动共享 checkout |
| 临时目录/日志 `/tmp/lane-7496b-1933/*.log` | 保存 beta/canary 原始命令输出、fixture（`tempfile.TemporaryDirectory` 建在 `TMPDIR` 下） | 不存在则回退 `$BRIDGE_SESSION_TMP` 或 `mktemp -d`；测试 fixture 不落生产路径 |
| 本分支仓库文件 | 新增 `reports/colab-7496-deploy-prep2-20261221.md`、`harness/replenish_canary.py`、`tests/test_replenish_canary_20261221.py`、`tests/smoke_replenish_canary_20261221.py`；改 `harness/__main__.py` 注册项 | 文件缺失则重新生成；不写凭据、不改 beta/main |
| 远端 broker | 仅 push `fix/colab-7496-deploy-prep2-20261221` | push 失败查 credential helper/insteadOf，仍失败 blocked；禁止推其他分支/合并 beta/main |
| 生产状态/容器/服务 | **零写入、零重启** | 本 lane 不触碰；部署动作由 keeper 按清单执行 |

### 5.2 债务（交回总控 PLAN；本仓无通用 PLAN 文件，未改无关的 `docs/PLAN-2026-11-21-upload-scheduling.md`）

- [ ] **D1 部署**：由部署 keeper 将包含 `beta@1a6b887` 的发布 ref 推入发布链路，重建并重启唯一 admin/rotation 容器；记录镜像 digest/回滚目标。
- [ ] **D2 Canary 合入/运行位置**：把本分支 canary 合入发布物（或明确从本分支运行），并确认发布物内 `python3 -m harness replenish-canary` 可用。
- [ ] **D3 生产 30 分钟验收**：部署后在控制面实跑 canary（`window=1800s`），留存 rc、样本 JSONL 与最后样本，必须 `active>=4` 且 `relay>=4` 连续 30min（rc=0）才关闭 7496 部署项；当前状态 **UNKNOWN**。
- [ ] **D4 挂载/路径巡检**：确认线上容器实际挂载 `~/.local/state/bridge:ro` 且 `BRIDGE_RELAY_STATUS`/`COLAB_LAB_PROVIDER_STATUS_DIR` 与 canary 默认/显式路径一致。
- [ ] **D5 口径边界**：若未来 colab backend 名不带 `colab`，评估让 canary 读取 bridge `pool_watermark` 或补充显式池映射，避免名称启发式误归类。
- [ ] **D6 旧文档对齐**：7496 原报告/部署清单可按需指向本 canary 命令，避免后续 lane 只验证 `active>=4` 而漏 `relay>=4`。

## 6. 凭据与未部署声明

- 全程未读取/输出任何凭据值；凭据只通过既有 capability broker（`insteadOf` + `cred-git-helper`）用于 git clone/fetch/push，报告、日志、提交中无 token/密码。
- **本 lane 未部署、未重启服务、未改生产配置或状态、未合并 beta/main**；本分支只包含部署前置清单、canary 源码/测试与报告。
