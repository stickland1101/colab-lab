# 台数口径冲突核查：leases / provider-status / relay agents（2026-12-21）

- 任务：`fix/lease-relay-supply-20261221`，marker `LEASE-RELAY-SUPPLY-DONE`，repo `colab-lab`
- 隔离目录：`/work/colab-relaysupply-1148`（唯一后缀 1148）
- 分支/基线：`fix/lease-relay-supply-20261221`，从 `beta` `ea42bfb2` 起（不是 `main` `d1fe1e0`）
- 现场（任务给的 11:33 数字）：`bridge.db` colab active=8 / kaggle=1；`7437 dash-collect` 尾证
  `relay_agents=4 by_pool colab=2/kaggle=2 stale=121s`

## 0. 结算

**结论：生产上的“8 还是 4”本次判不了，如实记 UNKNOWN。**

- 8 条 active 租约是不是真供给、relay 的 colab=2 是不是已经变薄成 P0，需要生产宿主的
  `bridge.db` + `/v1/agents` + 逐 backend `/v1/health` 三份同时在场；本次沙箱三份都拿不到。
- 从静态代码可以确定的是：**active 租约数 ≠ 执行端数**。租约是台账，relay agents 是隧道注册，
  provider-status 是控制器发布的槽位状态；三者语义不同，差 4 台本身不证明任何一方是 stale。
- 未改任何生产运行时配置，未回收任何租约，未 stop 任何东西。
- 已交付两个只读工具（probe / acceptance）和一个合成状态冒烟；冒烟 `SMOKE_RESULT=PASS checks=20 failed=0`。
- 没有硬造“最小修”：在拿不到生产证据时改补位/回收逻辑，可能会多拉台或动到健康租约，
  违反硬约束。候选机制列在第 4/7 节，等部署后验收数据再定。

## 1. Gate0 与输入

| 检查 | 结果 |
| --- | --- |
| `/work` 存在、`df -h /work` | overlay 108G，约 100G+ avail（≥20G） |
| `insteadOf` | `https://github.com/` / `git@github.com:` / `cnb.cool` → `https://code.stickland.top/...` |
| 目标仓 | `stickland1101/colab-lab.git`，隔离 clone 成功 |
| `ls-remote` | 远端只有 `main=d1fe1e0`、`beta=ea42bfb2`；**任务支并不存在** |
| 分支处理 | 不造远端支：本地从 `beta` 建 `fix/lease-relay-supply-20261221`，只在最后推自己的分支 |
| 生产状态文件 | 沙箱内**没有** `bridge.db` / `relay-status.json` / `provider-status`（只有锁、`sessions.jsonl`、dispatch 日志等） |
| `/work/bridge` checkout | 是 `main`，不是任务说的线上 sha `f3d9634`；不能拿它冒充现网 |

因为生产三件套不在沙箱里，本报告里凡涉及“现网此刻是多少”的都只能引用任务给的数字，
并标 **UNVERIFIED / UNKNOWN**；不把引用写成复核。

## 2. 三口径到底各是什么

| 口径 | 典型路径 | 一行代表什么 | 新鲜度/字段 | 不能代表什么 |
| --- | --- | --- | --- | --- |
| leases | `~/.local/state/bridge/bridge.db` 的 `leases` 表 | 一条租约记录：`state ∈ requested/starting/active/draining/lost/stopped`，`role ∈ active/warm/pool` | 行上有 `updated_at` / `heartbeat_at` / `expires_at`（UnixMilli） | 执行端是否还挂在 relay 上；active 也可能端口无执行端 |
| provider-status | `provider-status/<provider>.json`（控制器 state 目录） | 控制器对每个槽位发布的状态：`state`、`health_ok`、`instance_id`、`lease.role` 等 | 文件 `updated_at`（Unix 秒）；`harness/provider_status.STALE_S=120`，超过由**读侧**标 `stale/degraded`，不回写后端原始 state | 不是租约台账；不是 relay 隧道表 |
| relay agents | relay 的 `/v1/agents`（以及 `relay-status.json` 的汇总） | 真正注册在 relay 上的执行端隧道，按 `name` 区分 | relay 每 5s 刷 `relay-status`；dash 尾证 >120s 判 stale；`rotation_controller` 读文件用 `RELAY_STATUS_MAX_AGE_S=180` | 不是租约；同名重注册会顶替，agents 数可能小于租约数 |

关于 `stale=121s`：它刚好卡在两条阈值的缝里。

- dash / provider-status 的 120s：**已 stale**；
- `rotation_controller.read_relay_backend_states()` 的 180s：**仍算 fresh**。

所以同一个 121s，不同读侧会得到不同结论；比较两个数字时必须先问“这是哪条阈值的 stale”。

另有一个容易误读的形态：`relay-status.json` 里 `groups[].agents` 是**整数**（当前隧道总数），
不是带名字的列表；`by_pool colab/kaggle` 只能来自 `/v1/agents` 的 `agents[].name`。
`read_relay_target_evidence()` 里那段按 `group["agents"]` 列表遍历的代码，对当前文件形态
是空转（不会报错，但也拿不到逐 backend 的 agent 归属）。这不是本任务的台数根因，但排障时
不要把 relay-status 的整数当成 per-pool 名单。

## 3. 假设表

| # | 假设 | 机制 | 可观测预测 | 若为真意味着 | 本次状态 |
| --- | --- | --- | --- | --- | --- |
| A | active8 是真供给，relay4 是快照少计 | 121s 旧快照 / dash 缓存 / 同名注册只显示一个 / `/v1/agents` 采样时机 | 8 个 backend 端口 `/v1/health` 均为 200；新拉 `/v1/agents` ≥8 | relay2 不是 P0，先修采集新鲜度 | **UNKNOWN**（需生产探活） |
| B | active8 里含“僵尸租约”，真供给约 4 | 租约 active 但执行端已死/端口无注册；控制器把不可达算成可服务 | lease-only backend 的 `/v1/health` 为 503/拒连；有 4 台以上 | colab 真供给可能 <4，relay2 是 P0 | **UNKNOWN**（工具可判，生产未跑） |
| C | 注册落点/同名顶替导致 agents < leases | kaggle 多槽若用裸名 `kaggle` 会 REGISTER-REPLACED，agents 恒 1；colab 模板只有 a..f，超出名字无上游 | 健康 200 的 backend 不在 agents 名单；`relay_only`/`lease_only` 同时出现 | 是命名/映射问题，不是台数真少 | **UNKNOWN**；代码里 main 已有逐槽唯一名逻辑，beta 另有动态端口提交 |
| D | starting 卡点 / bringup_backoff / successor 拖延补台 | `starting` 不计 serviceable；退避或后继验证失败会推迟新台 | `by_kind_state` 里 starting 长期不降；`short_claim_backoff` / `bootstrap_failure_counts` 增长 | 是补台速度问题，不是 active 计数问题 | **UNKNOWN**；没有生产状态文件可看这些计数 |

三个口径同时给出时，可以用下面的判别式（probe 工具已实现）：

- 端口探活全 200 → A；
- lease-only 且 503/拒连 → B（如果 colab 真供给 <4，则 P0 成立）；
- 健康 200 但不在 agents 名单 → C；
- active 不变但 starting/backoff 增长 → D。

## 4. 代码路径核对（静态，已读原文）

> bridge 侧读的是 `/work/bridge` 的 `main` checkout，**不是**线上 sha `f3d9634`；
> 这里只用它核对字段/接口形态，不把它当作线上二进制的行为证据。colab 侧读的是本分支
> （base `beta` `ea42bfb2`）。

- `leases`：`internal/bridgedb/schema.go` / `store.go`。`active` 只是台账状态；`role` 另有
  active/warm/pool。`expires_at` 过期也不自动改 state，需要控制器/管理员动作。
- provider-status：`docs/PROVIDER-STATUS-HEALTH.md`、`harness/provider_status.py`。
  `mark_stale()` 只给读侧打 `stale/degraded`，不把后端 `state` 改写成 stopped。
- relay-status：`internal/relayctl/relayctl.go` 的 `GroupStatus`（`agents int`、`backend_states`、
  `members`、`backends`）；`internal/relay/relay.go` 的 `/v1/agents` 返回 `AgentView{name,...}`。
- 控制器读文件：`harness/rotation_controller.py`
  - `RELAY_STATUS_MAX_AGE_S=180`、`PROXY_STATUS_MAX_AGE_S=120`、`EXECUTOR_EVENTS_MAX_AGE_S=600`；
  - 文件缺失/损坏/过期 → `read_relay_backend_states()` 返回 `None`，即“不可确认”，不是空集；
  - `read_relay_target_evidence()` / `_load_target_evidence()` / `proxy_upstreams()`。
- 可服务口径：`harness/rotation.py::serviceable_leases()` 只算 `status==ACTIVE`、
  `role ∈ SERVING_ROLES`、且不在 `unreachable` 集合里的租约。`starting` 天然不算。
- 补台触发：`rotation_controller.unreachable_backends()` 的判据是
  1) 健康/负载快照显式 `unreachable` 或 `source=="proxy"`；
  2) 对 `proxy_upstreams()` 里的地址探活为 `False`。
  **两个 fail-open 点**：`upstream is None` 直接 `continue`（未映射的后端被当成可服务）；
  探活返回 `None`（超时/未知）也不算不可达。两者都可能让 `serviceable` 偏高、补台不发生。
  这是候选机制，不是已证实的生产根因；在没有生产数据前不改，以免多拉台。
- 注册落点：`harness/kaggle_lease.py::_register_name_for()` + `per_slot_register_names`：
  `max_concurrent>1` 时逐槽唯一名，否则裸 `kaggle`（多槽会同名顶替）。`harness/relay-backends/`
  模板里 colab 是 `colab-a..f`（relay 18881），kaggle 是 `kaggle-balsercamps` / `-2..-5`
  （relay 18882）。这解释了“注册名”与“租约 backend 名”可能对不上的一类差异。
- bringup_backoff / successor：`docs/LEASE-ROTATION.md` 与 beta 的 Kaggle verify6/7 系列
  （successor push backoff、0→1 bring-up、动态槽端口）。它们影响补台速度，不改变
  “active 租约数”这个台账数字。

## 5. 交付的工具

| 文件 | 作用 |
| --- | --- |
| `scripts/probe_relay_supply_20261221.py` | 只读对账：bridge.db leases / provider-status / relay-status / `/v1/agents`；缺失源显式 `no_data`；可选 `--probe-health` 对 backend 端口做只读 `/v1/health`，输出 `LEASES_STALE` / `RELAY_UNDERCOUNT` / `UNKNOWN` |
| `scripts/accept_relay_supply_20261221.py` | 部署后验收：`relay colab < 4` 是否**持续** 30min；`FAIL rc1` / `PASS rc0` / `UNKNOWN rc3`；断档不判 PASS |
| `scripts/smoke_relay_supply_20261221.py` | 合成状态冒烟：临时 bridge.db + relay-status + agents + provider-status + 本地 health 小服务，跑 probe/acceptance/控制器 dry-run |

生产只读用法：

```bash
python3 scripts/probe_relay_supply_20261221.py \
  --bridge-db ~/.local/state/bridge/bridge.db \
  --relay-status ~/.local/state/bridge/relay-status.json \
  --provider-status-dir <controller-state>/provider-status \
  --agents-url http://127.0.0.1:18881/v1/agents \
  --probe-health --json
```

沙箱冒烟命令与 rc 原文：

```text
$ python3 scripts/smoke_relay_supply_20261221.py
...
SMOKE_RESULT=PASS checks=20 failed=0
rc=0
```

关键断言原文（同一份日志）：

```text
reconcile active_lease_backends=9 relay_agents=4 confirmed=3 lease_only_zombie=0 lease_only_unverified=6 relay_only=1
determination UNKNOWN reason=relay evidence age=121.0s > 120.0s; cannot judge
reconcile active_lease_backends=9 relay_agents=4 confirmed=3 lease_only_zombie=6 lease_only_unverified=0 relay_only=1
determination LEASES_STALE reason=6 active lease backend(s) have no live executor real_supply_lower_bound=2 colab_supply_lower_bound=2 colab_p0=True
```

（第二段是合成状态里 6 个端口返回 503、2 个返回 200 时的判定，**不是生产结论**；
它只证明工具能把“租约数”和“真供给”分开。）

控制器一轮 dry-run 冒烟（真实 `RotationController.tick`，合成快照）：

```text
$ python3 tests/smoke_bringup_backoff_counted_20261220.py
SMOKE_OK
{"backoff_counted_in": 216, "backoff_counted_out": 200, "cozzy1147_failures_after_two_ticks": 5495, "cozzy1147_until_delta_from_now": 900.0, "create_accounts": ["cozzy1148"], "leases": 200, "plan_actions": ["UnassignLease", "UnassignLease", "Alert", "CreateLease"], "plan_reason": "warm ready, active healthy + min_serving top-up", "pool_state": {"gap": 2, "max_serving": 8, "min_serving": 4, "serviceable": 2, "top_up": "pool", "top_up_blocked": null, "top_up_blocked_detail": null, "warm_present": true, "warm_valid": true}}
rc=0
```

## 6. 部署后验收（先失败条件）

判据：`relay colab agents < 4` **连续 30 分钟** → FAIL。少于 30min 的低谷不算，采样断档记
UNKNOWN，绝不记 PASS。

```bash
# 部署后在 relay 宿主上跑满 30min（只读 /v1/agents）
python3 scripts/accept_relay_supply_20261221.py \
  --agents-url http://127.0.0.1:18881/v1/agents
echo rc=$?
```

离线先证明“会失败”（同一个脚本，喂 colab=2 的 30min 样本）：

```text
RELAY_SUPPLY_ACCEPT mode=samples:.../colab2.jsonl samples=31 span_s=1800.0 min_colab=4 duration_s=1800 longest_below_s=1800.0 verdict=FAIL rc=1
RELAY_SUPPLY_ACCEPT mode=samples:.../colab4.jsonl samples=31 span_s=1800.0 min_colab=4 duration_s=1800 longest_below_s=0.0 verdict=PASS rc=0
RELAY_SUPPLY_ACCEPT mode=samples:.../gap.jsonl samples=4 span_s=1800.0 min_colab=4 duration_s=1800 longest_below_s=120.0 verdict=UNKNOWN rc=3
RELAY_SUPPLY_ACCEPT mode=samples:.../one.jsonl samples=1 span_s=0.0 min_colab=4 duration_s=1800 longest_below_s=0.0 verdict=UNKNOWN rc=3
```

## 7. 未决 / 新问题

1. **生产台数 UNKNOWN**：没有 `bridge.db`、`relay-status.json`、`/v1/agents`、provider-status，
   无法复核 8/1 与 4(2/2) 哪个是当下真供给；也无法确认 `relay2` 是否已是 P0。
2. **`unreachable_backends()` 的 fail-open**：未映射 upstream 直接跳过；探活未知（超时）
   不算不可达。二者都会抬高 `serviceable`、抑制补台。是否要在拿到生产证据后收紧，待定。
3. **relay-status 的 `group.agents` 是 int**，但控制器代码按 list 解析；逐 backend agent 归属
   实际拿不到。要判 by_pool 必须读 `/v1/agents`。
4. **同名注册顶替**：多槽若共用裸名会 REGISTER-REPLACED，agents 恒 1；排障时先看
   `kaggle_lease._register_name_for()` 与 `relay-backends/` 模板。
5. **starting/backoff/successor 计数**没有生产文件可看，无法区分是“慢补台”还是“僵尸台账”。

## 8. 交付

- 分支：`fix/lease-relay-supply-20261221`（base `beta` `ea42bfb2`）
- 新增：`scripts/probe_relay_supply_20261221.py`、`scripts/accept_relay_supply_20261221.py`、
  `scripts/smoke_relay_supply_20261221.py`、本报告
- 未改生产配置；未回收/停止任何租约；没有改 `harness/` 运行时逻辑
- 标记：`LEASE-RELAY-SUPPLY-DONE`（推支后用 `ls-remote` 自核）
