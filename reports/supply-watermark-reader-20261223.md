# 供给水位 reader 核对与补齐（20261223）

- 分支：`fix/supply-watermark-reader-20261223`
- 基线：`origin/fix/supply-watermark-alert-20261223` @ `c55f119`（alert 已结算待合；本支叠在它上面）
- 代码 checkpoint：`044cc3d`（已推）
- Marker：`SUPPLY-WATERMARK-READER-DONE`

## 结论

writer → reader → 对账链路本身是齐全的，缺的是 **colab-lab 侧对统一台账的只读 reader**。
本次在 colab-lab 补上同一口径的窄 reader，并把三池台数、真实 agent 行对账暴露给
keeper/dash 的只读快照与 CLI；不参与租约调度决策，不写台账。

## 链路核对

| 环节 | 位置 | 事实 |
| --- | --- | --- |
| writer | bridge `internal/bridgedb/supply_watermark.go`，schema v9 | 每轮每池写一行 `pool_watermark`：`relay_agents` 是主口径，`relay_observed` 区分“未观测”与真实 0；`provider_active`/`active_minus_agents` 只做差值诊断；`supply_alerts` 保留开/关历史。 |
| reader | bridge `internal/supplyread` 的 `Read` / `ReadRelayAgents` | `mode=ro&immutable=1` 被动打开，不建 `-wal/-shm`；只读最新 epoch；DB/表/行缺失是 `no_data`，stale 省略数值，绝不折成 0；真实 0 保留。 |
| dash | `internal/dash/dash.go`（采集）、`internal/dash/overview.go`（三池展示） | 只读消费 `pool_watermark` 与 `relay_agents`；把 overview 池映射到 ledger 池（colab/kaggle/resident），逐池显示 `relay_agents`、provider active、差值、age/status。 |
| keeper | `internal/keepersnap/keepersnap.go` | 独立只读消费同一台账；必需池缺失为 `no_data`，stale 为 `stale`，不拿旧值当当前值。 |
| colab-lab 缺口 | `harness/supply_watermark.py` | 原来只从 `relay-status.json` 采样，没有读统一 DB 台账的路径。本次补 `read_supply_ledger`、`read_relay_agents`、`reconcile_supply_agents`、`supply_ledger_snapshot`，并接进 `RotationController.snapshot()` 的只读 `supply_ledger` 与 `python -m harness supply-watermark`。 |

三池口径固定为 `colab`/`kaggle`/`resident`（`modelscope` 仍可读，但不是必需三池）。
缺失池返回 `status=no_data` 且数值为 `None`；stale 返回 `status=stale` 且数值为 `None`；
真实 0 返回 `status=ok, relay_agents=0`。

## 冒烟节

- 模块：`harness/supply_watermark.py`（统一台账只读 reader + 三池对账 CLI）
- 确切命令：

```bash
cd /work/colab-supplyreader-c839b287
TMPDIR=/tmp/.pi/agent/sessions/tmp/supplyreader-c839b287 \
  python3 tests/smoke_supply_watermark_reader_20261223.py
```

- 结果原文（脱敏路径；rc=0）：

```text
SMOKE_OK
{"counts": {"colab": 2, "kaggle": 1, "resident": 0}, "db_path": "<tmp>/bridge.db", "mismatched": ["kaggle"], "open_alerts": [{"dedupe_key": "pool_agents_low:colab", "last_seen_at_ms": 1790000000000, "object": "colab", "opened_at_ms": 1789999999000, "rule": "pool_agents_low", "summary": "colab low"}], "pools": [{"active_minus_agents": 1, "age_s": 0, "cooldown_until_max": 0, "observed_at_ms": 1790000000000, "pool": "colab", "provider_active": 3, "provider_observed": true, "relay_agents": 2, "relay_observed": true, "status": "ok"}, {"active_minus_agents": 0, "age_s": 0, "cooldown_until_max": 0, "observed_at_ms": 1790000000000, "pool": "kaggle", "provider_active": 1, "provider_observed": true, "relay_agents": 1, "relay_observed": true, "status": "ok"}, {"age_s": 0, "observed_at_ms": 1790000000000, "pool": "resident", "relay_agents": 0, "relay_observed": true, "status": "ok"}], "reconcile": {"counts": {"colab": 2, "kaggle": 1, "resident": 0}, "mismatched": ["kaggle"], "pools": [{"delta": 0, "pool": "colab", "relay_agents": 2, "status": "ok", "watermark_agents": 2}, {"delta": 1, "pool": "kaggle", "relay_agents": 2, "status": "mismatch", "watermark_agents": 1}, {"pool": "resident", "status": "partial", "watermark_agents": 0}], "status": "mismatch", "unknown": ["resident"]}, "relay_agents": {"age_s": 0, "by_pool": {"colab": 2, "kaggle": 2}, "observed_at_ms": 1790000000000, "pools": {"colab": {"age_s": 0, "count": 2, "observed_at_ms": 1790000000000, "status": "ok"}, "kaggle": {"age_s": 0, "count": 2, "observed_at_ms": 1790000000000, "status": "ok"}}, "status": "ok", "total": 4}, "status": "mismatch", "supply_status": "ok", "unknown": ["resident"]}
```

冒烟里 `supply_status=ok` 是“三池台账行都新鲜”，`status=mismatch` 是
“台账 vs relay_agents 真实行不一致”；两个聚合是不同问题，不能互相覆盖。
`resident` 的台账是真实 0，但 relay_agents 表没有该池行，因此对账显式
`partial`/`unknown`，没有把缺失当 0。

## 测试

```bash
cd /work/colab-supplyreader-c839b287
TMPDIR=/tmp/.pi/agent/sessions/tmp/supplyreader-c839b287 \
  python3 -m pytest -q tests/test_supply_watermark_reader_20261223.py \
  tests/test_supply_watermark_alert_20261223.py
# 29 passed in 3.95s

TMPDIR=/tmp/.pi/agent/sessions/tmp/supplyreader-c839b287 \
  python3 -m pytest -q tests/test_rotation_controller.py
# 221 passed in 12.85s

TMPDIR=/tmp/.pi/agent/sessions/tmp/supplyreader-c839b287 \
  python3 -m pytest -q tests/test_admin_app.py
# 49 passed, 1 skipped in 64.58s
```

## 登记面清单

| 面 | 结果 |
| --- | --- |
| registry | **有**：`harness/__main__.py` 的 `TOOLS` 新增 `supply-watermark` → `supply_watermark`。没有新增 provider/account/port/pool/zone 注册。 |
| env | **无新增**：复用 bridge 既有的 `BRIDGE_DB` 约定解析默认台账路径；未新增环境变量，未读凭据。 |
| 双写面 | **无**：reader 只读，`mode=ro&immutable=1` + `PRAGMA query_only=ON`；不写 `bridge.db`，不写 `rotation.json`，不写 `relay-status.json`。控制器快照里的 `supply_ledger` 是读出来的派生视图，不是第二写点。 |
| 冲突面 | **无新增写冲突**。只读 DB 与 relay-status；不改 account map / proxy control / 租约。分支叠在 `fix/supply-watermark-alert-20261223` 上，合并时应先合 alert 再合本支（或按同一 PR 顺序处理）。 |
| schema | **无迁移/DDL**。只读 schema v9 的 `pool_watermark`、`supply_alerts`、`relay_agents`；不建表、不改表、不 checkpoint WAL。 |

## 新问题

1. **会话迁移导致隔离目录被替换**：上一轮 `/work/colab-supplyreader` 在网关
   会话迁移后不存在，控制面周期快照里也没有它。已按本会话工具记录把同一
   diff 重放到新的唯一隔离目录 `/work/colab-supplyreader-c839b287`，没有写共享
   checkout。影响是 checkpoint 前多一次重建；不是代码缺陷。证据：迁移提示与
   `ls /work` 无旧目录；重建后测试/冒烟均通过。
2. **合并顺序依赖**：本支基于 alert 分支，包含 `80051ac`/`c55f119`。合并时必须
   先合 alert（或把两段一起合），否则本支的 diff 会显得大于 reader 本身。

## 结算

- 只推了 `fix/supply-watermark-reader-20261223`；未推 main/beta，未删任何分支。
- checkpoint `044cc3d` 已推；本报告 commit 后再做 `ls-remote` 自核。
- Marker：`SUPPLY-WATERMARK-READER-DONE`
- **已结算待合**：合并后才算完成。
