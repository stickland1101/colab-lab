# Kaggle shaping / unlimited starts PLAN（2026-12-22）

> 原任务所称 `PLAN §3` 在仓库中不存在独立文档（旧引用仅见 `harness/kaggle_lease.py` 与测试注释）；本文承接本 lane 的全流程欠账。

## 1. 已完成口径

- `max_starts_per_day=0` = 不限制（默认），由复用 `supply_policy.SupplyState` + `rotation.short_lived_backoff`（120→600→1800→7200；连续 3 次 ≥7200s）的短线熔断器保护。
- 同一时间戳的整批死亡按一次事故记账；同 tick 整批死亡允许补齐，下一 tick 起受熔断约束。
- 4h 提交整形硬底保留；`min online>=3`、空窗 0、同 tick 替换 ≤1 的验收口径不变。
- schema 无变化：账号 JSON 仅值 `10→0`；熔断状态复用既有 `supply-state.json` 字段。

## 2. 接线与登记

- `harness/config.py` SETTINGS：`COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY`、`COLAB_LAB_SUPPLY_STATE_FILE`、`COLAB_LAB_SUPPLY_SHADOW_FILE`。
- 访问器：`kaggle_max_starts_per_day()`、`supply_state_file()`、`supply_shadow_file()`。
- 真实冒烟：`tests/smoke_kaggle_shaping_unlimited_20261222.py`；模块 `harness/kaggle_lease.py`。

## 3. 欠账

1. **状态路径 SSOT**：`harness/drive_scheduler.py::default_state_path()` 仍自行拼 `supply-state.json`，与 `config.supply_state_file()` / `supply_policy.default_state_path()` 并存；后续统一走 `config` 访问器，避免两处默认路径漂移。
2. **原 PLAN §3 文档缺失**：后续如恢复 Kaggle shaping 专项 PLAN，应把本文件 §1/§2 合入并删本临时文档或保留链接。
3. **整树门收口**：G2 剩余 159 用例（`test_snt2_hazard_estimator.py` 后段 + 28 文件）与 `main@b553320` 全量失败节点 diff 尚未完成（会话迁移与宿主高负载）；需在稳定宿主补跑并更新 `reports/kaggle-shaping-unlimited-20261222.md` §3。
4. **broker 403 审计面**：`7821/7822` 本机无监听，运行中 broker 403 审计留待有 broker 实例环境补做。
5. **整形参数实测校准**：4h 硬底与 `phase_pace` 目前按既有契约保留；生产实测数据够量后再评估是否需要动态调参（不得绕过 `_min_push_gap_detail` 验收口径）。
6. **慢仿真测试**：`test_kaggle_successor_link.py::test_full_day_incident_stock_does_not_double_pipeline` 真实等待偏慢（常态 ~72s，高负载分钟级），建议注入 sleep 端口缩短。
7. **基线失败桶**：既有环境基线约有 credential/broker/CPU 载噪失败；后续整树门应固化基线节点清单并在报告中附空 diff。
