# Colab beta b703 提升清单切面 · colab-lab · 2026-12-23

- 分支：`fix/colab-beta-b703-train-20261223`（基于 `beta@b703e639`）
- Marker：`COLAB-BETA-B703-TRAIN-DONE`
- 仓库：`colab-lab`；隔离目录：`/work/colab-b703train`
- 会话临时目录：`/tmp/.pi-b703train`
- 范围：只备提升清单一个切面（祖先 / 独有 / 冒烟 / 回滚点），供主会话整提。
  不重做已结算的 `8178 merge-colab-next`；不直推 `main`/`beta`。
- 状态：**已结算待合**（只推 `fix/colab-beta-b703-train-20261223`；合并后才算完成）。

## 0. Gate0（正面核验）

| 项 | 证据 | 结论 |
|---|---|---|
| 落租约宿主 | `BRIDGE_CRED_LEASE=lease-cred-colab-lab-20261216`；`/work` 已挂载；hostname `e15f6b24aef5`（12-hex 仅作标识，不单独作为沙箱证明） | PASS |
| 隔离 checkout | `/work/colab-b703train` 为独立 clone，不是共享 `/work/colab-lab` | PASS |
| git 仓 | `/work/colab-lab` 与隔离目录均为 git 仓 | PASS |
| remote / broker | `origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；`url.…insteadOf` 覆盖 `https://github.com/` 与 `git@github.com:` | PASS |
| 磁盘 | `df -h /work`：108G，可用约 106G（canary Gate0 复测 `free=105.76GiB`） | PASS（>=20G） |
| 凭据 | 只走 capability broker / 既有 `cred-git-helper`；本报告不含 token 值 | PASS |

## 1. 基线（只读 `ls-remote`）

```text
b703e6391bbaa5759378027f5ddda700b002e33b  refs/heads/beta
7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a  refs/heads/main
```

提升对象按 SHA 固定为 **`b703e6391bbaa5759378027f5ddda700b002e33b`**；`main` 基线为
**`7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a`**。`beta` 可能继续移动，整提时请重新核对 SHA。

## 2. 祖先 / 独有（隔离 clone 中计算）

```text
$ git merge-base origin/main origin/beta
7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a

$ git rev-list --left-right --count origin/main...origin/beta
0	41

$ git diff --numstat origin/main origin/beta | awk …
files=41 added=9254 deleted=3
```

结论：

- **`main` 是 `beta` 的祖先**：`merge-base == main@7fd7cee`。
- `main` 独有提交 **0**；`beta` 独有提交 **41**（其中 merge commit 13）。
- 因此本次提升是 **fast-forward 可整提**，与 `main` 无合并冲突面。
- 若提升前 `main` 已移动，则上述“祖先”结论需重算，不能硬套。

### 2.1 41 个独有提交

```text
b703e63 docs(reports): merge-colab-next-0703 (8157 unicom-canary-verify-r3, 8168 kaggle-supply-check) [MERGE-COLAB-NEXT-0703-DONE]
2d34041 Merge fix/kaggle-supply-check-20261223 into beta (no-ff; merge-colab-next-0703; 8168)
4adb53b Merge fix/unicom-canary-verify-r3-20261223 into beta (no-ff; merge-colab-next-0703; 8157)
930657e fix(kaggle-autostart): treat zombie child as dead; report supply stale-threshold risk
e212dde docs(reports): merge batch 0603 reconcile concurrent beta (MERGE-COLAB-BATCH-0603-DONE)
fdef0d3 Merge origin/beta (547fb08) into merge-colab-batch-20261223-0603 (reconcile concurrent batch 0518/0633)
b42aa24 checkpoint: kaggle supply autostart/backoff/alert facet (Gate0 + baseline)
f7a82a4 docs(reports): merge batch 0603 (MERGE-COLAB-BATCH-0603-DONE)
547fb08 docs(reports): merge batch 0633 (MERGE-COLAB-BATCH-0633-DONE)
b644a17 Merge fix/relay-supply-r4-20261223 into beta (no-ff; merge-colab-batch-20261223-0633; 8156)
4695eb4 Merge fix/colab-beta-promote-check-20261223 into beta (no-ff; merge-colab-batch-20261223-0633; 8146)
7e3e382 docs(reports): unicom canary verify r3 - slice verdict UNKNOWN, preflight alias gap [UNICOM-CANARY-VERIFY-R3]
59e72fb docs(reports): unicom canary verify r3 checkpoint [UNICOM-CANARY-VERIFY-R3-WIP]
8b87399 docs(reports): merge batch 0518 (MERGE-COLAB-BATCH-0518-DONE)
8e22621 docs(supply): point r4 settlement at lane_notify head self-check
65fcbe7 docs(supply): settle relay supply r4 bringup backoff facet
229fef4 fix(rotation): active serving lease wins over stale failed lease in bringup backoff
1d7cd6c docs(reports): colab beta promote check 20261223 (COLAB-BETA-PROMOTE-CHECK-DONE)
c183262 docs(reports): colab beta promote check 20261223 checkpoint
cac687b Merge fix/unicom-routing-shadow-20261223 into beta (no-ff; merge-colab-batch-20261223-0518; 8127)
de80fb7 Merge fix/supply-watermark-alert-20261223 into beta (no-ff; merge-colab-batch-20261223-0518; 8095)
f4cfdf9 Merge fix/instabox-executor-canary-prep-20261223 into beta (no-ff; merge-colab-batch-20261223-0518; 8120)
814cd34 feat(routing): measured-input shadow scoring + real 8101 smoke (UNICOM-ROUTING-SHADOW-DONE)
372384d docs(reports): merge batch 0418 (MERGE-COLAB-BATCH-0418-DONE)
79f57aa feat(routing): measured-input shadow candidate scoring (checkpoint)
6899ca7 feat(canary): executor fail-first acceptance + live witness report (INSTABOX-EXECUTOR-CANARY-PREP-DONE)
df30ed3 feat(canary): executor real-lane fail-first acceptance (checkpoint)
d9e66f0 Merge fix/instabox-provider-verify-successor-20261223 into beta (no-ff; merge-colab-batch-20261223-0418; 8104)
b90b6eb Merge fix/lease-supply-refill-closure-20261223 into beta (no-ff; merge-colab-batch-20261223-0418; 8103)
98ec8fe Merge fix/cred-traffic-s2-mirror-gate-20261223 into beta (no-ff; merge-colab-batch-20261223-0418; 8097)
c55f119 docs(supply): settle watermark alert lane
80051ac fix(rotation): sample supply watermark from real relay agent rows
076c607 unicom: read-only win acceptance + alignment gap list (UNICOM-TRUE-CANARY-SUCCESSOR-DONE)
b4ada1c docs(reports): merge batch 0303 (MERGE-COLAB-BATCH-0303-DONE)
23cfe2a fix(rotation): sample relay agents in water level and back off failed creates (LEASE-SUPPLY-REFILL-CLOSURE-DONE)
ecdad53 docs(reports): instabox provider verify successor (pure report; head/marker and canary gaps)
2ffee60 test(cred): add S2 mirror fail-first gates and minimal wiring spec
acbd321 Merge fix/colab-beta-promote-prep-20261223 into beta (no-ff; merge-colab-batch-20261223-0303; 8081 report)
ad577ef Merge fix/relay-supply-thinning-r2-20261223 into beta (no-ff; merge-colab-batch-20261223-0303; 8071)
f0b214d docs(reports): colab beta promote prep check 20261223 (COLAB-BETA-PROMOTE-PREP-DONE)
9f076a6 fix(rotation): clear stale stagger bypass when rate limit drops floor top-up (RELAY-SUPPLY-THINNING-R2-DONE)
```

## 3. 冒烟（隔离 checkout，真实执行，非仅 unit/build）

### 3.1 本次新增/修改测试

```text
$ python3 -m pytest -q tests/test_bringup_backoff_counted_20261220.py \
    tests/test_cred_traffic_s2_mirror_gate_20261223.py \
    tests/test_executor_canary_20261223.py tests/test_kaggle_autostart.py \
    tests/test_lease_supply_refill_closure_20261223.py \
    tests/test_relay_supply_thinning_r2_20261223.py \
    tests/test_routing_shadow_20261223.py \
    tests/test_supply_watermark_alert_20261223.py \
    tests/test_unicom_accept_20261223.py
4 failed, 100 passed, 2 subtests passed in 7.35s
rc=1
```

4 条红灯全部来自 `tests/test_cred_traffic_s2_mirror_gate_20261223.py`，失败原文定位为
`S2 contract missing: harness/cred_mirror.py is not wired yet (ModuleNotFoundError: No module named 'cred_mirror')`。
这是该 lane 报告已登记的 **fail-first 预期红灯**（`reports/cred-traffic-s2-mirror-gate-20261223.md` §2），
不是本次提升引入的新缺陷；无 token 值。

### 3.2 既有相关回归

```text
$ python3 -m pytest -q tests/test_rotation*.py tests/test_colab_supply_thin2_20261221.py \
    tests/test_supply_policy.py tests/test_kaggle_autostart*.py \
    tests/test_executor_telemetry_rotation_20261220.py tests/test_admin_ensure_rotation_gate.py
629 passed, 8 subtests passed in 27.96s
rc=0
```

### 3.3 修改模块真实 smoke（8/8 rc=0）

```text
$ python3 tests/smoke_lease_supply_refill_closure_20261223.py   # SMOKE_OK rc=0
$ python3 tests/smoke_relay_supply_thinning_r2_20261223.py      # SMOKE_OK rc=0
$ python3 tests/smoke_supply_watermark_alert_20261223.py        # SMOKE_OK rc=0
$ python3 tests/smoke_routing_shadow_20261223.py                # SMOKE-ROUTING-SHADOW-PASS rc=0（真绑 127.0.0.1:8101 + 真 HTTP）
$ python3 tests/smoke_bringup_backoff_counted_20261220.py       # SMOKE_OK rc=0
$ python3 tests/smoke_colab_supply_thin2_20261221.py            # SMOKE_OK rc=0
$ python3 tests/smoke_colab_supply_thinning_check_20261222.py   # SMOKE_OK rc=0
$ python3 tests/smoke_replenish_stagger_minserving_20261221.py  # SMOKE_OK rc=0
```

以上均真跑 `RotationController.tick`（临时部署目录、真实落盘）或真实 CLI/HTTP 路径，不是只跑纯函数。

### 3.4 只读 CLI 真跑

| CLI | 确切命令（要点） | 结果原文（脱敏） | rc |
|---|---|---|---|
| supply watermark | `python3 harness/supply_watermark.py --relay-status $T/relay-status.json --now 4000000 --json` | `observed_pools={"colab":1}`；`relay_fresh=true`；`errors=[]` | 0 |
| unicom accept | `python3 harness/unicom_accept.py`（无生产路径，只读） | `UNICOM-ACCEPTANCE-UNKNOWN checks=backends.file,…,canary.evidence real_canary=UNKNOWN` | 3（未伪造 PASS） |
| kaggle autostart（统一入口） | `python3 -m harness kaggle-autostart --dry-run --json --state-dir $T/state2 --lease-file $T/state2/kaggle-lease.json --root /work/colab-b703train --now 4000000` | `"action": "would_launch"`；`ALERT controller_missing,lease_stale … threshold_s=900` | 0 |
| executor canary self-test | `python3 harness/executor_canary.py --self-test` | `SELFTEST=PASS cases=20` | 0 |
| executor canary live（只读） | `python3 harness/executor_canary.py --repo /work/colab-b703train --min-free-gb 20 --observe-s 1` | Gate0 全 PASS；`SUMMARY pass=2 fail=0 unknown=3 overall=UNKNOWN rc=2` | 2（无 ledger/terminal lease，不伪造 PASS） |

## 4. 回滚点

- **回滚点：`7fd7cee4e69fa1fe91daad43ffea5e8d73258c6a`（本次核对时的 `main` 头）。**
- 提升前：整提为 fast-forward，不产生 merge commit。
- 提升后若需回滚：
  - 允许改写 `main` 时：`git reset --hard 7fd7cee`（再按仓库策略推送）；
  - 不允许改写时：按提交区间回退（含 merge 需 `-m 1`）或请求管理员回退，目标树仍是 `7fd7cee`。
- `beta` 不动；本 lane 只推 `fix/colab-beta-b703-train-20261223`。

## 5. 登记面清单（必填五项）

| 面 | 结论 | 证据 / 理由 |
|---|---|---|
| registry | **无新增注册** | `harness/__main__.py` 的 `TOOLS` 未改；`Dockerfile`、`executor.yaml`、executor manifest 均未改。新增的 `routing_shadow` / `supply_watermark` / `unicom_accept` / `executor_canary` 是脚本式 CLI（与仓内既有独立工具一致），`supply_watermark` 由 `rotation_controller` import 使用，不是新服务/daemon。 |
| env | **无新增必填 env** | 无部署配置变更。新增的只是可选读取，均有空默认：`BRIDGE_CONTROL_HOST`、`DEPLOY_CANARY_SPAWN_CMD`、`BRIDGE_DISPATCH_LEDGER`、`BRIDGE_LANE_ID`/`LANE_ID`、`BRIDGE_TRACE_ID`；沿用既有 `BRIDGE_RELAY_STATUS`、`RELAY_STATUS_MAX_AGE_S`、`COLAB_LAB_STATE`、`KAGGLE_*`。未改凭据注入格式。 |
| 双写面 | **无新增生产双写** | `routing_shadow` 只写 shadow-only 两份产物（`route.decision` JSONL + `route.shadow.cutover` v1，`applied=false`），不写 live 路由；`rotation.json` 仍是单写者。`kaggle_autostart` 的容器 loop / cron 两个既有入口共写同一 state/log，由既有 flock 串行化；本支只改 `waitpid` 僵尸判定，不新增写文件。 |
| 冲突面 | **无** | `main` 是 `beta` 祖先（0/41），fast-forward 无冲突；code/config 中无冲突标记。并发风险仅是 `beta` 可能继续移动，故整提必须固定 `b703e639` 并在提升前复核。 |
| schema | **有登记、无迁移** | `rotation.json` 新增 `supply_watermark:{version:1,samples:[],open_alerts:{}}`，`last_plan.pool_state` 增加瞬态 `supply_watermark`；旧状态缺失按空、坏条目忽略、样本有界，无需迁移。另有 shadow-only `route.decision` JSONL / `route.shadow.cutover` v1。无 DB/SQLite/表迁移，不改 bridge `backends.json`/`sched.json`/custom-agent schema。 |

## 6. 新问题

- **无新增问题。** 已知红灯（非本 lane 新发现）：`8097` 的 S2 fail-first 四门在 `harness/cred_mirror.py` 接线前保持预期红，已在 `reports/cred-traffic-s2-mirror-gate-20261223.md` 登记。
- 观察（非新问题）：共享 `/work/colab-lab` 是 shallow/grafted checkout，只有 `main@7fd7cee`；提升拓扑必须在本隔离 clone 计算，不能依赖该共享 checkout 的 merge-base。

## 7. 结算

- 交付：一个提升清单切面（祖先 / 41 独有提交 / 真实冒烟 / 回滚点 / 登记面 / 新问题）。
- 分支已推：`fix/colab-beta-b703-train-20261223`；不推 `main`/`beta`。
- Marker：`COLAB-BETA-B703-TRAIN-DONE`
