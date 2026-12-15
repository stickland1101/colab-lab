# colab-lab beta dab7ddf 提升就绪核查（COLAB-BETA-READY-1206-DONE）

- lane: `colab-beta-ready-1206`
- 分支: `investigate/colab-beta-ready-dab7ddf-20261215`（自 `beta=dab7ddf` 开出，只写本报告）
- 标记: `COLAB-BETA-READY-1206-DONE`
- 核查对象: `beta=dab7ddf2e41fa9badc2f254b84d1fbbeea49c52a`、`main=a3364534b5b8f5c06f7e7b36f5fe81d494129206`
- 结论: **READY**（`main` 是 `beta` 祖先；`main..beta` 仅 2 个提交、4 个文件；executor targeted 与 colab-lab 子集测试全绿；建议 supervisor 按该 exact SHA 提升）
- 边界: 未合 `main`/`beta`、未部署、未重启、未删分支、未读取/回显任何凭据值；只推本报告分支。

## 0. Gate0 证据

| 条件 | 实测 |
|---|---|
| 租约主机（非 `hcss-ecs-47d5`）且 `/work` 存在 | `hostname=55a79afdfda1`（非 `hcss-ecs-47d5`）；`workspace_info` 显示 `control_host=hcss-ecs-47d5`、`remote_root=/work/colab-lab`，当前为执行端；`/work` 存在且可写（未仅凭 12 位 hex 主机名判定） |
| staged 凭据可读 colab-lab beta/main | `GIT_TERMINAL_PROMPT=0 git ls-remote https://github.com/stickland1101/colab-lab.git refs/heads/beta refs/heads/main`：`rc=0`、stderr 0 字节；`beta=dab7ddf2e41fa9badc2f254b84d1fbbeea49c52a`、`main=a3364534b5b8f5c06f7e7b36f5fe81d494129206`（使用已有 credential helper，未打印凭据值） |
| 隔离目录可建 | `/work/colab-beta-ready-1206`（独立 `git init`，仅显式 fetch beta/main 两个 refspec） |
| 临时文件仅写 `/tmp/lane-colab-beta-ready-1206/` | 是（fetch/log/test 输出与 `TMPDIR` 均在此） |
| `df` 余量 >= 20G | `/work` 所在 overlay 可用 **97G** |

取仓方式：`git fetch --filter=tree:0 origin +refs/heads/beta:refs/remotes/origin/beta +refs/heads/main:refs/remotes/origin/main`；未使用 `--no-filter`/`--unshallow`，未拉取其它分支或全量历史。

### 核查窗口内的远端头

- 核查开始（Gate0）：`beta=dab7ddf2e41fa9badc2f254b84d1fbbeea49c52a`、`main=a3364534b5b8f5c06f7e7b36f5fe81d494129206`
- 报告写入前复核（`ls-remote`）：`beta=dab7ddf2e41fa9badc2f254b84d1fbbeea49c52a`、`main=a3364534b5b8f5c06f7e7b36f5fe81d494129206`
- 窗口内 `beta`/`main` 均未前进；本报告实际核查头即上述 `dab7ddf` / `a336453`。

## 1. 祖先判定

```text
git merge-base origin/main origin/beta  -> a3364534b5b8f5c06f7e7b36f5fe81d494129206
git merge-base --is-ancestor origin/main origin/beta -> rc=0
```

**`main=a336453` 是 `beta=dab7ddf` 的祖先**；`main..beta` 无分叉。

## 2. `main..beta` 提交清单与改动面

`git log --oneline origin/main..origin/beta`：

```text
dab7ddf Merge fix/executor-units-line-20261215@703a323 into beta
703a323 executor: emit units evidence line with source/profile and persist sibling
```

- 合并提交 `dab7ddf` 第一父为 `main=a336453`，第二父为 `703a323`；`703a323` 的父为 `d29ca34`（已在 `main` 历史内，故合并后差异仅本支改动）。
- `git rev-list --count origin/main..origin/beta` = **2**。
- `git diff --stat origin/main..origin/beta`：**4 files changed, 353 insertions(+), 5 deletions(-)**。

| 文件 | 变化 |
|---|---|
| `harness/executor_loader.py` | +66 / -3：`__EXECUTOR_UNITS__=<json>` 证据行带 `source`/`source_kind`/`config_source` 与 `profile`，回退标 `fallback`；同源 payload 写入 `evidence.json`，原始行旁路落盘 `evidence.line`；`state.json` 记录 `evidence_line_path/evidence_line_ok` |
| `tests/test_executor_units_line_20261215.py` | +174：默认 image、runtime config-dir(claude)、非法配置 fallback 三情形离线回归 |
| `docs/EXECUTOR.md` | +4 / -2：证据行格式与 `evidence.line` 文档 |
| `reports/executor-units-line-20261215.md` | +109：实现/测试证据报告 |

`git diff --check origin/main..origin/beta`：rc=0（无空白错误）。

## 3. 测试结果

所有测试在核查头 `dab7ddf` 离线执行，`PYTHONDONTWRITEBYTECODE=1`、`-p no:cacheprovider`、`TMPDIR=/tmp/lane-colab-beta-ready-1206/tmp`。

### 3.1 executor targeted（units line / evidence / runtime config）

```bash
python3 -m pytest -q -p no:cacheprovider \
  tests/test_executor_runtime_config_20261214.py \
  tests/test_executor_evidence_persist_20261214.py \
  tests/test_executor_yaml_packaging_20261212.py \
  tests/test_executor_units_line_20261215.py
```

结果：**45 passed in 1.11s, EXIT=0**（0 failed / 0 skipped）— 日志 `/tmp/lane-colab-beta-ready-1206/executor-targeted.log`。

### 3.2 executor 扩展子集

```bash
python3 -m pytest -q -p no:cacheprovider \
  tests/test_executor_loader_phase1_20261212.py \
  tests/test_executor_units_phase5_20261212.py \
  tests/test_foresight_mcp_executor_20261214.py \
  tests/test_codex_bootstrap_install_20261209.py
```

结果：**43 passed in 3.83s, EXIT=0**（0 failed / 0 skipped）— 日志 `/tmp/lane-colab-beta-ready-1206/executor-extended.log`。

### 3.3 colab-lab 相关子集（沿用上一 readiness lane 22 文件口径）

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

结果：**862 passed, 31 subtests passed in 323.22s (0:05:23), EXIT=0**（0 failed / 0 skipped）— 日志 `/tmp/lane-colab-beta-ready-1206/colab-subset.log`。

### 3.4 计数汇总

| 套件 | passed | subtests | failed/skipped | EXIT |
|---|---|---|---|---|
| executor targeted（4 文件） | 45 | 0 | 0 | 0 |
| executor 扩展（4 文件） | 43 | 0 | 0 | 0 |
| colab-lab 子集（22 文件） | 862 | 31 | 0 | 0 |
| **分项合计（未去重）** | **950** | **31** | **0** | **0** |

注：`tests/test_codex_bootstrap_install_20261209.py` 同时属于扩展子集与 22 文件子集，因此“合计”仅作分项加总，未宣称唯一用例数；三组命令分别均全绿。

## 4. 验收与结论

- **READY**：`beta=dab7ddf2e41fa9badc2f254b84d1fbbeea49c52a` 可由 supervisor 提升到 `main`；`main=a3364534b5b8f5c06f7e7b36f5fe81d494129206` 是其祖先，差异仅 4 文件、2 提交，executor targeted 45 passed、扩展 43 passed、colab-lab 子集 862 passed/31 subtests，全部 `EXIT=0`。
- 本次仅只读核查与报告推送：未合 `main`/`beta`、未部署、未重启、未删分支、未触碰凭据值。
- 报告分支推送后以 `ls-remote` 复核分支头（见推送后记录）。

COLAB-BETA-READY-1206-DONE
