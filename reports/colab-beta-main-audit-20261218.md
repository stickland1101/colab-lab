# COLAB-BETA-MAIN-AUDIT-20261218

Marker: `COLAB-BETA-MAIN-AUDIT-DONE`

- 仓库：`stickland1101/colab-lab`
- 报告分支：`fix/colab-beta-main-audit-20261218`
- 性质：只读审计报告；未改生产代码，未合入 beta/main。
- 隔离目录：`/work/colab-beta-audit-1048`；会话目录：`/tmp/lane-colab-audit-1048/`

## 0. 审计头与落点（Gate0）

> 头会移动，以远端 `ls-remote` 为准。本次审计期间 beta 由派发时的
> `859647e` 前进到 `b52773c`，本报告全部以新头为准；main 未变。

| 引用 | 审计时远端头 |
| --- | --- |
| `origin/beta` | `b52773cf5e86707a4e2089c4d21a9a2a0a4fb254` |
| `origin/main` | `d61da98f3642e8a68e3d2792d5f79684a6e7a601` |
| 派发时 beta（历史） | `859647eb82acf523e242c8ea791a1a0a3a0c104c` |

落点与预检：

- `/work` 存在，目标仓 checkout 有效（`/work/colab-lab` 与隔离 clone 均为有效 git 仓）。
- 主机名 `d0aeed2e73b1` 为 12 位 hex，按纪律**不单独作为沙箱证据**；正面证据是
  `/work` 存在且为 overlay 挂载、目标仓可读写。
- `df -h /work`：108G 总量，约 107G 可用（>= 20G，通过）。
- git 配置已注入 `url.https://code.stickland.top/.../github/.insteadOf=https://github.com/`
  与 `credential.helper`；隔离 clone 经 broker rewrite 完成，未匿名克隆、未直连，
  全程未输出凭据值。

## 1. 结论摘要

1. **main 是 beta 的祖先**：`merge-base = d61da98`（即当前 main tip）。
   beta 无任何 main 之外的分叉基线，**main-only 提交为 0**。
2. beta 领先 main **11 个提交**（6 个内容提交 + 5 个 merge），净差异
   **13 files, +1479 / -24**。
3. 因此 beta 提升 main 是**纯 fast-forward**：`merge-tree` 双向 `rc=0`，
   结果 tree 与 beta tree 完全相同（`99d3cb3`），**无冲突**。
4. 11 个 beta-only 提交中：`801d508` 已与 main 的 `6f1da6e` **patch 等价**，
   merge `b52773c` 是**空 merge**（tree 未变）；其余 5 个内容提交仍需提升。
5. 无阻断性新问题。

## 2. 祖先关系（实测）

```text
$ git merge-base origin/beta origin/main
d61da98f3642e8a68e3d2792d5f79684a6e7a601

$ git merge-base --is-ancestor origin/main origin/beta ; echo rc=$?
rc=0

$ git merge-base --is-ancestor origin/beta origin/main ; echo rc=$?
rc=1

$ git rev-list --left-right --count origin/main...origin/beta
0	11
```

即：`main` ⊂ `beta`，beta 单向领先。`git rev-list --count origin/beta..origin/main = 0`。

## 3. beta-only 提交清单（逐条判定）

判定口径：

- **已在 main 等价**：对全部 main 历史（952 个非空 patch-id）做 stable patch-id 比对命中。
- **待提升**：main 无等价 patch，且内容在 beta tip 仍存活。
- **过时**：被后续 beta 提交撤销/替代。本次未发现。
- **结构性**：merge 提交且 combined diff 为空（无 evil merge），无独立内容。

按时间从旧到新：

| # | 提交 | 类型 | 标题 | 判定与证据 |
| --- | --- | --- | --- | --- |
| 1 | `801d508` | fix | fix(lease): stop re-hitting dead kernel on heartbeat/okx sweep | **已在 main 等价**：patch-id `9fd9f5e` = main 的 `6f1da6e`。`merge-tree main<-801d508` 结果 tree 仍为 main tree（无净变化）。不需提升。 |
| 2 | `2b5f17a` | fix | fix(executor-telemetry): keep missing colab session telemetry no_data | **待提升**：main 无等价 patch-id（`c84829b`）。关键行在 beta tip 仍存在（`admin_pools.py` 的 `active is None`/`missing_snapshot`，`provider_status.py` 的 `real_session: bool | None`）。 |
| 3 | `a1fbc8e` | fix | fix(harness): make python -m harness cred import config via harness path | **待提升**：main 无等价（`3bb5813`）。main 上 `python3 -m harness cred --help` -> `rc=1`，`ModuleNotFoundError: No module named 'config'`；beta 上 `rc=0`。真实回归修复。 |
| 4 | `e0dcb76` | merge | Merge .../fix/colab-harness-cred-module-20261218 into beta | **结构性**：combined diff 为空。相对第一父带入 `a1fbc8e`；第一父 `48e6c30` 已在 main。无独立内容。 |
| 5 | `859647e` | merge | Merge fix/cred-resign-refresh-main-20261218 (1f8e49c) into beta | **结构性**：combined diff 为空。相对 `e0dcb76` 的大 diff 主要是把 main `d61da98` 线补进 beta（经 `1f8e49c` 的父提交）+ 文档，并非新造 9 个文件。 |
| 6 | `1f8e49c` | docs | docs(cred): record resign/refresh main integration verification and bridge gaps | **待提升（文档）**：main 无该文件、无等价 patch-id（`0ffce9c`）。87 行报告，记录 resign 已在 main 及 bridge 侧既有缺口。可选但低风险。 |
| 7 | `a2534d2` | merge | Merge .../executor-telemetry-colab-producer-20261218 into ...telemetry... | **结构性**：combined diff 为空。 |
| 8 | `7486ead` | feat/fix | executor-telemetry: colab overflow/lease lifecycle/alive producer + JSONL store | **待提升**：main 无等价（`d675c34`）。6 files, +1085/-12，含 `tests/test_executor_telemetry_colab_producer_20261218.py`。 |
| 9 | `36efb81` | docs | docs(executor-telemetry): colab producer report + EXECUTOR-TELEMETRY-COLAB-DONE | **待提升（文档）**：main 无等价（`f14e8b5`）。123 行报告。 |
| 10 | `835172f` | merge | Merge fix/executor-telemetry-colab-20261218 (36efb81) into beta | **结构性**：combined diff 为空。 |
| 11 | `b52773c` | merge | Merge fix/okx-sweep-dead-lease-20261217 (801d508) into beta | **结构性且空 merge**：tree 与第一父 `835172f` 完全相同（`99d3cb3`）；因 `801d508` 已等价于 main。 |

补充：5 个 merge（`e0dcb76`/`859647e`/`a2534d2`/`835172f`/`b52773c`）用
`git show --cc` 均为空，未发现 evil merge。

## 4. main-only 摘要

**无**（0 commits）。`origin/main = d61da98`，完全包含于 beta。
不存在“main 有而 beta 缺”的补丁，因此提升方向只有 beta -> main。

## 5. 冲突预判（merge-tree，只读）

git 2.43.0。`--write-tree` 输出即合并结果 tree，`rc=0` 且无冲突消息。

| 合并方向 | rc | 结果 tree | 判定 |
| --- | --- | --- | --- |
| main <- beta (`b52773c`) | 0 | `99d3cb3cae82320aabdf3359a120bc7d413ba0ed` | 等于 beta tree，fast-forward，零冲突 |
| beta <- main (`d61da98`) | 0 | `99d3cb3...` | 同上，无操作 |
| main <- `36efb81` | 0 | `99d3cb3...` | 该分支已携带 a1fbc8e/1f8e49c/2b5f17a/7486ead/36efb81，合并后即 beta tree |
| main <- `2b5f17a` | 0 | `289b92e...` | 无冲突 |
| main <- `1f8e49c` | 0 | `c9a0332...` | 等于目标 tree（仅文档，FF） |
| main <- `801d508` | 0 | `bddeb98...` | 等于 main tree，无净变化（已等价） |

结论：当前任何提升粒度都不产生冲突；整批与单批均安全。

## 6. 分批提升建议

**首选：单批 fast-forward 提升整个 beta。**

- 因为 main 是 beta 祖先，PR 合并 beta -> main 即为 FF，无 merge commit、无冲突、
  无 cherry-pick 重复提交。
- 本 lane 按规定不直推 main；由主会话走 PR/合并流程。

若必须分批（例如先代码后文档）：

1. **批 1（代码，优先）**：`a1fbc8e` + `2b5f17a` + `7486ead`（带各自测试）。
2. **批 2（文档）**：`1f8e49c` + `36efb81`。
3. **跳过**：`801d508`（已等价于 main `6f1da6e`）及 5 个 merge 提交。
4. 分批只能用 cherry-pick/等价分支，会产生重复 commit；除非有发布节奏要求，
   否则不如单批 FF。

提升前置条件：

- 提升前立即重新 `ls-remote` 核对头；本次审计期间 beta 已从 `859647e` 前进到
  `b52773c`，不要用过期头。
- 重新跑一次 `git merge-tree --write-tree origin/main origin/beta`（应 rc=0 且
  结果 tree = beta tree）。
- 通知：远端目前还有 14 个未合入 beta 的分支，beta 可能继续前进；本报告只对
  `b52773c`/`d61da98` 这组头负责。

## 7. 回测清单

在本隔离 clone 的 beta `b52773c` 上实跑：

| 命令 | 结果 |
| --- | --- |
| `python3 -m pytest -q tests/test_harness_main.py tests/test_executor_lease.py tests/test_executor_telemetry_colab_20261218.py tests/test_executor_telemetry_colab_producer_20261218.py tests/test_colab_provider_status_20261216.py` | `238 passed, 23 subtests passed in 30.54s`，rc=0 |
| `python3 -m harness cred --help`（beta） | rc=0，正常输出 usage |
| `python3 -m harness cred --help`（main） | rc=1，`ModuleNotFoundError: No module named 'config'`（`a1fbc8e` 修复前复现） |
| `python3 -m pytest --collect-only -q` | 2444 tests collected，rc=0 |
| 全量 `python3 -m pytest -q` | 300s 内未跑完（未作为通过/失败判据；本环境全量套件偏慢） |

建议：

- 提升后在 main 上重跑上面的定向套件，并复核：
  `git merge-base --is-ancestor origin/beta origin/main`、`git rev-parse origin/main^{tree}`，
  以及 `python3 -m harness cred --help` rc=0。
- `1f8e49c` 文档声称的 133 passed 回归集（resign/refresh、gitcred capability/dead-lease/
  renew-socket、provisioning per-repo/stage/4repo）本次未重跑；该文档内容基于 main，
  提升时按需复跑即可。
- 全量套件如要作为门禁，建议先定位慢用例或提高超时，不要用 300s 截断定性。

## 8. 新问题

- **无阻断性新问题**，未触发 blocked 通知。
- 观察 1：审计期间 beta 头移动（`859647e` -> `b52773c`），属正常合并推进；
  再次证明必须以远端头为准。
- 观察 2：`b52773c` 是空 merge（`801d508` 与 main `6f1da6e` 等价），
  清理分支时可忽略该重复来源。
- 观察 3：全量 pytest（2444 用例）在本环境 300s 未完成；不是代码失败证据，
  但全量套件不适合作为短超时门禁。

## 9. 复现命令（只读）

```bash
git ls-remote https://github.com/stickland1101/colab-lab.git refs/heads/beta refs/heads/main
git merge-base origin/beta origin/main
git merge-base --is-ancestor origin/main origin/beta
git rev-list --left-right --count origin/main...origin/beta
git log --oneline --no-decorate origin/main..origin/beta
git diff --stat origin/main origin/beta
git cherry -v origin/main origin/beta
git merge-tree --write-tree origin/main origin/beta
git show --cc --format= <merge-commit>   # evil merge 检查
```

patch 等价检查：对 main 全历史逐提交 `git show <c> | git patch-id --stable`，
与本报告列出的 beta-only 提交 patch-id 比对（`801d508` 命中 `6f1da6e`）。
