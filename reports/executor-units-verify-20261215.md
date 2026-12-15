# 执行端安装控制证据链只读核查（新租约 bootstrap / 配置优先级 / 非法回退）

- lane: `executor-verify-1026`（只读 + 报告分支）
- branch: `investigate/executor-units-verify-20261215`（从 `beta` `7837290f980095141fd59f12d5363f91471fe8ab` 建）
- 核查租约主机: `55a79afdfda1`（非控制面 `hcss-ecs-47d5`）
- 核查时间（UTC）: `2026-12-15T02:39Z` 起
- 临时目录: 仅 `/tmp/lane-executor-verify-1026/`
- 隔离工作区: `/work/colab-executor-verify-1026`（唯一写入仓库的变更是本报告文件）
- 未部署、未合 `beta`/`main`、未改生产配置、未读取/输出任何凭据值

## 结论摘要

| 项目 | 结论 | 证据 |
|---|---|---|
| Gate0（主机/目录/凭据/磁盘） | **PASS** | 见 §1 |
| 本租约 `__EXECUTOR_UNITS__` 原始 bootstrap stdout 证据行 | **未验** | 租约侧无原始 stdout 日志；全租约查找范围见 §2。仅落盘 `evidence.json` 可核 |
| 本租约落盘执行端证据（`evidence.json` / `state.json`） | **PASS** | `profile=default`、`units=[pi@1.8.0 ok, pi-acp-pkg@1 ok]`、`config_source=image`、`config_path=/app/executor.yaml`，且 `config_sha256` 与仓库 `executor.yaml` 逐字节一致，见 §2 |
| 本租约是否为部署后新租约 | **未验（证据不足）** | 本租约 bootstrap 落盘时间 `2026-12-15T00:46:42Z`（= 08:46 CST），早于任务所述 10:26 CST（= 02:26Z）控制面部署核实时点；见 §2.3 |
| `executor.yaml` 读取优先级（env > 专用目录 > 镜像） | **PASS** | 代码 `harness/executor_lease.py:153-170`、`harness/config.py:299-301`；单测覆盖三级优先级与缺失 env 回退，见 §3 |
| 非法运行时配置回退路径与测试覆盖 | **PASS** | 代码 `harness/executor_lease.py:1687-1728`；解析失败/profile 不存在/凭据字段/坏 overlay 回退镜像+关 overlay 均有单测；定向 42 tests PASS，见 §4。少量边缘未单测项见 §4.4 |
| skill/mcp URL 导入实跑当前证据 | **未验** | 本租约仅 `pi` + `pi-acp-pkg`，无 skills/mcp 单元；租约侧无控制面/UI 访问，且非部署后新租约，见 §5 |

未发现需要判 **FAIL** 的项；主要缺口是**部署后新租约的原始 `__EXECUTOR_UNITS__` stdout 行**与**skill/mcp URL 导入实跑**的现场证据。

---

## 1. Gate0（全部满足，正面通过）

| 条件 | 实测 | 结果 |
|---|---|---|
| hostname 为租约主机（非 `hcss-ecs-47d5`） | `hostname` = `55a79afdfda1` | PASS |
| `/work` 存在 | `/work` 存在 | PASS |
| staged 凭据可读 `colab-lab` beta | 用 `git -c credential.helper='store --file=/work/gitcred-stage/.git-credentials' ls-remote https://github.com/stickland1101/colab-lab.git refs/heads/beta refs/heads/main`（仅使用 helper，不打印凭据值）：`beta = 7837290f980095141fd59f12d5363f91471fe8ab`、`main = 6149093f7b9ab1b3e71b3ca816da01947d2520a9`，与 10:26 核实的 `7837290` 一致（现场为准） | PASS |
| 隔离目录 `/work/colab-executor-verify-1026` 可建 | 已创建并作为 beta 浅克隆工作区 | PASS |
| 临时文件只写 `/tmp/lane-executor-verify-1026/` | clone 日志、定向测试日志、pytest basetemp 全在该目录 | PASS |
| `df` 余量 >= 20G | `/work`：`108G` 总量，`94G` 可用（`14%` used） | PASS |

> 未写入凭据值；`git ls-remote` 只返回 ref hash。

## 2. 本租约 bootstrap 证据核查

### 2.1 原始 `__EXECUTOR_UNITS__` 证据行：**未验（租约侧缺失）**

- 查找范围（只读）：
  - `/work/.executor/`（state.json / evidence.json / snapshot / units / cache 日志）
  - `/tmp/.local/state/colab-lab/`、`/root/.local/state/bridge/`、`/var/log/`、`/tmp/*.log`（含 `/tmp/bridge-serve.log`）
  - `/tmp`、`/root`、`/home`、`/etc`、`/opt` 下文本文件（排除仓库源码/docs 与本次测试产物）
- 结果：未找到任何 bootstrap stdout 日志中的 `__EXECUTOR_UNITS__ {...}` 原始行；仅在源码/文档/`evidence.json` 的 `marker` 字段出现该字符串。
- 原因判定：loader 把 `__EXECUTOR_UNITS__` 打到 stdout（`harness/executor_loader.py:1154-1156`），同时把同 payload 落盘 `evidence.json`（`harness/executor_loader.py:1121-1132`，`_evidence_doc` 见 `1181-1239`）。租约侧未保存 bootstrap cell 的 stdout 日志；原始 stdout 行需控制面 bootstrap 日志或 cell 输出历史才能复核。

### 2.2 落盘证据 `evidence.json` / `state.json`：**PASS**

`/work/.executor/evidence.json`（本租约，只读）：

- `marker = "__EXECUTOR_UNITS__"`（文档标记字段，非原始 stdout 行）
- `profile = "default"`、`default_profile = "default"`、`default_model = "pi/1.8.0"`
- `units`：
  - `pi`（section `agents`, status `ok`, version `1.8.0`, detail `installed:1.8.0`）
  - `pi-acp-pkg`（section `artifacts`, status `ok`, version `1`, detail `downloaded`）
- `config_path = "/app/executor.yaml"`、`config_source = "image"`、`config_origin = {"path": "/app/executor.yaml", "source": "image"}`
- `config_sha256 = "ba535f2da24659e99277cc1a456e2555f1218b6890f2a31ed79c154e0a2aa7c0"`，与 beta 仓库 `executor.yaml` 实测 `sha256sum` 完全一致
- `manifests` 均为 `via=embedded`（`agents/pi.json`、`artifacts/pi-acp-pkg.json`），无本地文件读取
- `config_snapshot = /work/.executor/executor.snapshot.json` 且 `config_snapshot_is_read_source = false`；state 目录无旧的 `executor.yaml` 误导副本
- `unit_count = 2`、`ts = 1797295602`、`ts_iso = 2026-12-15T00:46:42Z`

`/work/.executor/state.json` 与 evidence 同源一致：`config_source=image`、`config_path=/app/executor.yaml`、`profile=default`、`fatal=[]`、`evidence_ok=true`、`evidence_path=/work/.executor/evidence.json`、units 列表一致。

> 说明：租约容器内当前无 `/app` 目录是预期现象；`config_path=/app/executor.yaml` 是控制面构建 bootstrap 时读取并嵌入下发的来源（`resolve_executor_config_path` 在控制面执行），不是要求租约本地存在 `/app`。
> 当前租约可见配置目录只读核对：`/tmp/.config/colab-lab/executor`、`/root/.config/colab-lab/executor`、`/home/colab/.config/colab-lab/executor`、`/home/bridge/.config/colab-lab/executor` 均不存在；`COLAB_LEASE_EXECUTOR_CONFIG` 未设，`HOME=/tmp`。与 evidence 的 `config_source=image`（镜像默认、专用目录为空）一致。控制面宿主目录本身不在租约容器可见范围。

### 2.3 时点问题：本租约不是部署后新租约（**未验**）

- 本租约进程：`/sbin/docker-init -- /datalab/run.sh` 启动于 `2026-12-15 00:26:08Z`；bridge serve 与 bootstrap 落盘 `evidence.json` 为 `2026-12-15T00:46:42Z`（= 08:46 CST）。
- 任务所述“10:26 控制面核实”按本批 lane 的 CST 语境为 `02:26Z`；本租约 bootstrap 早于该时点约 1h40m。
- 因此即使落盘证据显示 `config_source=image`，也不能作为“部署后新租约”的当前证据；需要在 10:26 部署后新建租约再核 `evidence.json` 与控制面 bootstrap 日志中的 `__EXECUTOR_UNITS__` 行。

## 3. `executor.yaml` 读取优先级（**PASS**）

优先级链（高 → 低）：

1. 显式 `COLAB_LEASE_EXECUTOR_CONFIG` → `LeaseConfig.executor_config`（`harness/config.py:143-148,299-301`；`harness/admin_app.py:459-461` 注入；字段定义 `harness/executor_lease.py:988`）
2. 专用配置目录 `$COLAB_LAB_CONFIG/executor/executor.yaml`，默认 `~/.config/colab-lab/executor/executor.yaml`（`harness/executor_lease.py:130-150`；配置根 `harness/config.py:151,213-215`）；旧布局 `~/.config/colab-lab/executor.yaml` 被忽略
3. 镜像默认 `default_executor_config()` = 仓库根/镜像 `/app/executor.yaml`（`harness/executor_lease.py:120-122`）

关键实现：`resolve_executor_config_path()`（`harness/executor_lease.py:153-170`）

- 显式路径存在 → `(path, "env")`
- 显式路径不存在 → `logger.warning("executor_config_missing ...")` 后继续向下回退（不因错字打挂租约池）
- 专用目录文件存在 → `(runtime, "config-dir")`
- 否则 → `(default_executor_config(), "image")`

生效时机与 overlay：

- `_executor_bundle()` 每次 `build_bootstrap()` 重新读盘，无进程级缓存（`harness/executor_lease.py:1660-1686`）；文档 §11.3（`docs/EXECUTOR.md:517-523`）一致。
- overlay 根固定 `$COLAB_LAB_CONFIG/executor/manifests/`（`harness/executor_lease.py:145-150`）；同相对路径覆盖镜像 manifest，新增路径即新增单元（`tests/test_executor_runtime_config_20261214.py:200-273`）。

测试覆盖（`tests/test_executor_runtime_config_20261214.py`）：

- 三级优先级：`test_priority_image_when_nothing_runtime`、`test_priority_config_dir_over_image`、`test_priority_env_over_config_dir`（`:152-182`）
- 显式路径缺失回退：`test_missing_env_path_falls_back_without_breaking_lease`（`:185-194`）
- 旧布局忽略：`test_legacy_root_layout_is_ignored`（`:124-146`）
- 无运行时文件零回归：`test_no_runtime_file_matches_image_bundle`（`:366-381`）
- 每次 bootstrap 重新读盘：`test_edit_takes_effect_on_next_bootstrap_without_restart`（`:384-406`）

## 4. 非法配置回退路径与测试覆盖（**PASS**）

### 4.1 代码路径

`_executor_bundle()`（`harness/executor_lease.py:1679-1728`）：

- `config_path, source = resolve_executor_config_path(cfg)`；overlay 存在则启用
- `try: _read_executor_bundle(config_path, manifest_root, overlay)`
- `except (OSError, ValueError)`：
  - 若 `source == "image"` 则 `raise`（镜像默认无更低层可回退）
  - 否则记录 `ERROR executor_config_invalid path=... source=... reason=...; 回退镜像配置 ...（overlay 关闭）`
  - 用 `default_executor_config()` + `default_executor_manifest_root()` 重新读，传 `overlay=None`（关闭坏 overlay）
  - 写入 `bundle["fallback"] = {path, source, reason}`
  - 正常路径记录 `INFO executor_config_resolved ...`
- 实际来源写入 `origin`：回退后 `source = "image-fallback"`、`path = 镜像默认`，并带 `fallback{...}`（`:1718-1726`），随后只进 state/evidence。
- loader 侧 `load_config()` / `assert_no_credentials()` 拒绝凭据字段与 URL 内联密码（`harness/executor_loader.py:209-242` 等）。

### 4.2 定向测试实跑

在隔离 clone 内离线执行（只写 `/tmp/lane-executor-verify-1026/`，禁用 pytest cache 与字节码）：

```
TMPDIR=/tmp/lane-executor-verify-1026/tmp python3 -m pytest -q -p no:cacheprovider \
  --basetemp=/tmp/lane-executor-verify-1026/pytest \
  tests/test_executor_runtime_config_20261214.py \
  tests/test_executor_evidence_persist_20261214.py \
  tests/test_executor_yaml_packaging_20261212.py
```

结果：**42 passed in 1.27s**（`RC=0`，日志 `/tmp/lane-executor-verify-1026/targeted-tests.log`）。

### 4.3 已覆盖的回退/证据场景

- 解析失败回退：`test_unparsable_runtime_config_falls_back`（`tests/test_executor_runtime_config_20261214.py:295-305`）→ 断言镜像配置、fallback path/source、`executor_config_invalid` 与“回退镜像配置”日志
- profile 引用不存在回退：`test_missing_profile_reference_falls_back`（`:308-316`）
- 配置含凭据字段拒绝并回退：`test_secret_field_in_runtime_config_rejected_and_falls_back`（`:319-332`），且断言凭据哨兵未进入 bundle
- overlay 清单含凭据字段拒绝、回退镜像并关闭 overlay：`test_secret_field_in_overlay_manifest_rejected_and_overlay_disabled`（`:335-354`）
- loader 本体仍拒绝凭据：`test_loader_still_rejects_secret_in_runtime_config_text`（`:357-360`）
- 证据落盘与 stdout 同源：`test_evidence_line_matches_stdout_payload`、`test_bootstrap_simulated_load_persists_matching_evidence`（`tests/test_executor_evidence_persist_20261214.py:213-224,300-322`）
- 回退 origin 写入证据：`test_evidence_includes_fallback_and_overlay_origin`（同文件 `:126-142`）
- 镜像打包 `/app/executor.yaml` 布局：`tests/test_executor_yaml_packaging_20261212.py:152-206`

### 4.4 测试覆盖边缘（不改变 PASS 结论）

- 未单独断言 `source="env"` 指向的**已存在但内容非法**文件回退到镜像的 case；该路径与 config-dir 非法共用同一 `except` 分支（`source != "image"` 即回退镜像），代码上成立但无独立用例。
- 文档 §11.4 提到 `warmup.profiles` 引用不存在 profile 也会回退；专项测试目前覆盖的是 `default_profile` 缺失（`:308-316`），未见 `warmup.profiles` 专项用例。
- `source == "image"` 时异常直接抛出的分支未见专项测试。

结论：核心非法配置回退路径与测试覆盖 **PASS**；上述为可补强的边缘覆盖，不是阻断项。

## 5. skill/mcp URL 导入实跑证据（**未验**）

- 本租约 `evidence.json` 的 `units` 只有 `pi` 与 `pi-acp-pkg`；`manifests` 只有 `agents/pi.json`、`artifacts/pi-acp-pkg.json`，无任何 skill/mcp 单元。
- 本租约侧只读查找未发现导入实跑记录；租约容器内无控制面/bridge UI 访问，`/work/bridge` 仅 `.pi/mcp.json`。
- 仓库内 `reports/executor-prod-verify-20261215.md` 记录的 UI 勾选 + skill/mcp URL 导入新租约验收也仍标注为需主会话（无控制面/UI 访问）。本核查不采信为本次实跑证据。
- 另如 §2.3，本租约早于 10:26 部署时点，不是部署后新租约。
- 因此该项记 **未验**，需主会话在部署后用 bridge-dash「执行端安装」页导入 skill/mcp URL 并起新租约，核对 `evidence.json` 的 `units` 与控制面 bootstrap 日志 `__EXECUTOR_UNITS__` 行。

## 6. 产物与边界

- 仅新增报告文件：`reports/executor-units-verify-20261215.md`
- 分支：`investigate/executor-units-verify-20261215`（基于 beta `7837290f980095141fd59f12d5363f91471fe8ab`），只推该报告分支
- 未修改生产配置/代码，未部署，未合 `beta`/`main`，未接触凭据值
- 临时文件均在 `/tmp/lane-executor-verify-1026/`

EXECUTOR-UNITS-VERIFY-DONE
