# 执行端安装控制回测闭环 · `__EXECUTOR_UNITS__` 原始行（2026-12-15）

- lane：`executor-units-backtest-20261215`
- 分支：`fix/executor-units-backtest-20261215`（基于现场 `ls-remote` 核实的 beta 基线；只推 `fix/*`，未直推 beta/main）
- marker：`EXECUTOR-UNITS-BACKTEST-1928-DONE`
- 边界：不改生产配置、不部署、不动运行时 `executor.yaml` 真实文件、不碰真实 `/work/.executor`（只读核查）；离线样本只写 `/tmp/lane-executor1928/`。凭据走既有 capability/broker helper，未在配置/报告中写入任何凭据值。

## Gate0

| 检查 | 结果 |
| --- | --- |
| `hostname` | `d832c9a4d0c3`（非 `hcss-ecs-47d5`） |
| `/work` | 存在且可写 |
| `df` | `/` overlay 可用 107G（≥20G） |
| 隔离目录 | `/tmp/lane-executor1928/repo`（会话专属，clone 自 beta） |
| 结论 | PASS，非控制面，继续 |

## 1. beta 基线现场核实（ls-remote）

```text
21f5519d9b7a1f794b799894e0009cf115808e73  refs/heads/beta
a3364534b5b8f5c06f7e7b36f5fe81d494129206  refs/heads/main
703a323c2f0827d81a89811ff10de1796b46930a  refs/heads/fix/executor-units-line-20261215
ab7e55a543049b355ea0908c284416257d3341cf  refs/heads/fix/executor-go-toolchain-20261215
（fix/executor-units-backtest-20261215 在本 lane 推送前不存在，符合预期）
```

**5111 合 beta 待核项已结**：`git merge-base --is-ancestor 703a323 beta` 为真；
beta 历史含 `dab7ddf Merge fix/executor-units-line-20261215@703a323 into beta`。
即 5087 补行（703a323）的实现与三用例测试**已经在 beta**。本 lane 不改生产代码，
只补回测缺口测试 + 本报告（生产代码无缺失，见 §2/§4）。

## 2. `__EXECUTOR_UNITS__` 产出代码路径（beta@21f5519 逐行核实）

```text
控制面（colab-lab 侧 harness/executor_lease.py）
  resolve_executor_config_path()      env(C COLAB_LEASE_EXECUTOR_CONFIG/LeaseConfig.executor_config)
                                      > config-dir ~/.config/colab-lab/executor/executor.yaml
                                      > image /app/executor.yaml
  _executor_bundle()                  非法运行时配置 → 记 ERROR(executor_config_invalid) →
                                      回退镜像配置+关 overlay，origin.source="image-fallback"
                                      并带 fallback{path,source,reason}（租约池不受影响）
  _executor_render_values()           EXECUTOR_CONFIG_ORIGIN=bundle.origin,
                                      EXECUTOR_STATE_DIR=cfg.executor_state_dir or "/work/.executor"
        │ build_bootstrap 渲染 @@EXECUTOR_CONFIG_ORIGIN@@（测试断言无 @@ 残留）
        ▼
租约侧 bootstrap（harness/colab_templates.py）
  _executor_loader()                  ExecutorLoader(..., origin=EXECUTOR_CONFIG_ORIGIN)   :1615
  run_executor_units(node_version)    loader.install/warmup 并 emit 证据行                  :1625
  executor_state = run_executor_units(node_version)                                        :1790
        ▼
harness/executor_loader.py
  EVIDENCE_MARKER="__EXECUTOR_UNITS__"          :53
  EVIDENCE_LINE_FILE_NAME="evidence.line"       :47
  units_evidence_payload(profile,units,origin)  :780
      profile + source/source_kind/config_source/config_path + units/unit_count/unit_names
      source_kind: fallback 对象在场→"fallback"｜source=="image"→"image"｜其它非空→"runtime"
      origin 为纯字符串/None/{} → source/source_kind=""（历史兼容，不崩）
  ExecutorLoader.install()                      :1172-1214
      evidence_line = MARKER + "=" + json.dumps(payload, sort_keys=True)   ← 恰一条原始行
      _persist_evidence_line(evidence.line)   原子写旁路；失败→False 不冒泡 :817
      _evidence_doc(): evidence.json["evidence_line"/"evidence_line_path"] :1291
      state.json / 返回值: evidence_line_path + evidence_line_ok
      emit(evidence_line)                      ← stdout 原始行（新 `=` 格式）
```

`executor_dir` 仍空走镜像默认（recap 项）核实：colab-lab 仓内无 `executor_dir`
字段/键（全仓 grep 为空）；对应契约是 `LeaseConfig.executor_config=""` →
`resolve_executor_config_path` 走 image 默认 `/app/executor.yaml`，state 目录空值走
`/work/.executor`（`executor_lease.py:2113`、`LeaseConfig.executor_state_dir` 默认同值）。
控制面 Go 侧同名字段不在本仓范围，本 lane 未核（见「新问题」）。

## 3. 本租约实查（bootstrap 证据 + 工具链）

| 项 | 本租约现场结果 |
| --- | --- |
| `/work/.executor/evidence.json` | 存在：`marker=__EXECUTOR_UNITS__`、`profile=default`、`config_source=image`、`config_path=/app/executor.yaml`、`config_sha256=ba535f2d…a7c0`（与仓内 `executor.yaml` 逐字节一致）、units=`pi 1.8.0 ok + pi-acp-pkg ok`、ts `2026-12-15T11:06:26Z` |
| 原始行落盘（新格式） | **缺失**：`evidence.json`/`state.json` 均无 `evidence_line`/`evidence_line_path` 键，无 `evidence.line` 文件 → 本租约镜像**预于** 703a323 合入 beta（dab7ddf）之前的 loader。本租约无法核原始行，须 keeper 合 beta 部署后以新租约回测（见 §6） |
| 运行时真实配置 | `HOME=/tmp`（pi 会话），`~/.config/colab-lab/executor/` 不存在；未创建、未修改任何运行时 `executor.yaml` |
| `which go` / `go version` | **均 NOT FOUND**（`/usr/local/go/bin`、`/opt/go/bin`、`/usr/lib/go*/bin` 均不存在；`find /usr /opt -name go -type f` 无） |
| 其它工具 | python 3.13.18、pytest 9.2.0、node v22.23.5、pi 1.8.0（已装 `/usr/local/bin/pi`，与 evidence 一致） |

## 4. 测试：既有覆盖 + 本 lane 补测

既有（beta 已含，基线在本 lane 复跑通过）：

```text
tests/test_executor_units_line_20261215.py        3 cases（image/runtime claude/image-fallback）
tests/test_executor_evidence_persist_20261214.py  evidence.json 落盘/原子写/失败不阻断/bootstrap 模拟
tests/test_executor_runtime_config_20261214.py    运行时配置解析与原子写+备份回退
tests/test_executor_loader_phase1_20261212.py / test_executor_units_phase5_20261212.py
tests/test_codex_bootstrap_install_20261209.py    bootstrap 含 __EXECUTOR_UNITS__/run_executor_units
```

本 lane 新增 `tests/test_executor_units_backtest_20261215.py`（6 cases，补三处缺口）：

1. `units_evidence_payload` 纯函数边界：image/runtime(config-dir|env)/fallback 三态映射、
   fallback 优先级、overlay 透传；origin 为字符串/None/{}/"" 时空来源不崩、缺 name 占位；
2. 序列化单行不变量：detail 含换行/引号/中文时原始行仍是一行且 JSON 无损 round-trip；
3. `evidence.line` 写失败不阻断：`evidence_line_ok=False`（返回值+state.json 同源）、
   `fatal=[]`、stdout 原始行与 `evidence.json["evidence_line"]` 仍同源（直调用+install 级两测）；
4. bootstrap 端到端：真实 `build_bootstrap` → 执行嵌入段 → `run_executor_units` 恰发一条
   `__EXECUTOR_UNITS__={...}`，行内 source/source_kind/config_path 与渲染的
   `EXECUTOR_CONFIG_ORIGIN` 一致，且与 evidence.json/evidence.line/state.json 逐字同源。

结果：

```text
新增:      6 passed
定向回归:  94 passed（units_line+backtest+evidence_persist+runtime_config+yaml_packaging
           +loader_phase1+units_phase5+foresight+codex_bootstrap）
test_executor_lease.py: 188 passed, 23 subtests passed
基线对照:  补测前同组定向 70 passed（无生产代码改动，新增文件不影响既有面）
```

离线实样（本 lane 在 `/tmp/lane-executor1928/samples` 用真实 bootstrap 生成，桩 installer；
`fatal=[]`、`evidence_line_ok=True`、`evidence.json["evidence_line"] == evidence.line`）：

```text
__EXECUTOR_UNITS__={"config_path": "/tmp/lane-executor1928/repo/executor.yaml", "config_source": "image", "profile": "default", "source": "image", "source_kind": "image", "unit_count": 2, "unit_names": ["pi", "pi-acp-pkg"], "units": [{"cache": "miss", "detail": "installed:1.8.0", "installer": "npm", "kind": "agent", "marker_hit": false, "name": "pi", "required": true, "section": "agents", "sha256": "acc6226a22498b533b9d12c1bca2b4f6d91cd47b1c8e27f17e2d393870bad04a", "status": "ok", "version": "1.8.0"}, {"cache": "miss", "detail": "downloaded", "installer": "artifact", "kind": "artifact", "marker_hit": false, "name": "pi-acp-pkg", "required": true, "section": "artifacts", "sha256": "a353fd72d9fcefa7d20c3bfbe757c68c43015e2ae22b8c49bfbd80dffde959e8", "status": "ok", "version": "1"}]}
```

## 5. 新问题

1. **[阻塞回测收尾，非阻塞本 lane] 本租约镜像未含 703a323**：现象 `/work/.executor`
   无 `evidence.line`、`evidence.json`/`state.json` 无 `evidence_line*` 键；证据配置指纹
   与现行 beta 一致、单元均为 ok，排除配置问题，指向镜像构建早于 dab7ddf 合入。
   影响：本租约无法核 bootstrap 原始行（5087/5111 的「原始行核实」在部署面仍未闭环；
   代码面已由 §4 端到端测试闭环）。建议：keeper 合 beta 并重建/部署镜像后起新租约，
   按 §6 清单回测原始行；新租约若仍无 `evidence.line` 则镜像构建源不是新 beta。
2. **[不阻塞] 本租约无 Go 工具链**：现象 `which go`/`go version` 均 NOT FOUND；
   影响：租约内无法跑任何 Go 构建/检查（本 lane 任务不需 Go，未越界安装）；
   建议：结合在途 `fix/executor-go-toolchain-20261215`（ab7e55a）确认镜像是否应内置
   go、还是控制面构建侧问题，本 lane 仅记录现场事实。
3. **[不阻塞] `evidence.line` 写失败无 stdout 告警**：现象 `_persist_evidence_line`
   失败仅返回 False（state/返回值记 `evidence_line_ok=False`），不像 `evidence.json`
   失败会发 `__EXECUTOR_EVIDENCE__` 告警行；影响：只看 bootstrap 日志的人看不到旁路
   缺失，只能事后查 state.json（本 lane 测试已锁定该降级语义）。建议：后续如需，先在
   install 里对 `evidence_line_ok=False` 补一条同款告警行（勿改失败不阻断语义）。
4. **[不阻塞] 历史文档旧格式样本**：`docs/foresight-mcp-executor-20261214.md:42` 仍是
   合并前空格格式 ``__EXECUTOR_UNITS__ {...}``（2026-12-14 历史证据样本，不改史）；
   现行权威文档 `docs/EXECUTOR.md` 已是 `__EXECUTOR_UNITS__={...}`。任何解析方应以
   `=` 格式为准（仓内 manual probe 以 marker 前缀匹配，两种都兼容）。
5. **[范围外待核]** recap 的 `executor_dir` 空值字段在控制面 Go 仓（bridge），不在
   colab-lab；本仓对应路径见 §2。若 bridge 侧空值不走镜像默认，需另 lane 在 bridge 仓核。

## 6. keeper 部署后回测清单（新租约）

```bash
cat /work/.executor/evidence.line
# 期望恰一行 __EXECUTOR_UNITS__={...}，profile/source/source_kind 与预期配置来源一致
python3 - <<'PY'
import json, pathlib
d = pathlib.Path("/work/.executor")
doc = json.loads((d/"evidence.json").read_text())
line = (d/"evidence.line").read_text().rstrip("\n")
assert doc["evidence_line"] == line
p = json.loads(line.split("=",1)[1])
assert p["units"] == doc["units"] and p["profile"] == doc["profile"]
assert p["source"] == p["config_source"] == doc["config_source"]
st = json.loads((d/"state.json").read_text())
assert st["evidence_line_ok"] is True
print("OK", p["source_kind"], p["unit_names"])
PY
which go; go version   # 附带确认 §5.2 是否已随镜像修复
```

验收对照：证据行代码路径 §2｜单测 PASS §4｜本租约实查 §3｜ls-remote 分支 head 见推送后回填。

EXECUTOR-UNITS-BACKTEST-1928-DONE
