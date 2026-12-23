# colab-lab beta next 1003（2026-12-23）

- Lane: `fix/colab-beta-next-1003-20261223`
- Marker: `COLAB-BETA-NEXT-1003-DONE`
- Repo: `colab-lab`
- 基线: beta `0d24115`（任务给定；本次 ls-remote 复核一致）
- 性质: **纯核查/材料准备**。只备材料，不合 main、不部署、不自行合 beta。
- Gate0: hostname `ac275dd42660`（执行面容器，非控制面 `hcss-ecs-47d5`），`/work` 存在 → PASS；`df -h /work` 可用 105G ≥ 20G → PASS。
- 隔离目录: `/tmp/lane-1003-923004bc/repo`（`--filter=tree:0`，非 shallow；单分支显式 refspec 取 main）。

## 1. 头、领先/落后、祖先关系

| 项 | 值 | 来源 |
|---|---|---|
| live beta | `0d2411550e838d966d232def6fac7e5651026601` | 本次 `git ls-remote` |
| live main | `0f0ff76476a23a1c5c912e9fe37801953314c798` | 本次 `git ls-remote` |
| merge-base | `6561fa48487cc8fd69a5d30bfa545a30786ce76f` | `git merge-base` |
| main..beta（beta 独有） | **2** | `git rev-list --count` |
| beta..main（beta 落后） | **1** | `git rev-list --count` |
| left-right | `2  1` | `git rev-list --left-right --count` |
| main 是 beta 祖先? | 否，rc=1 | `git merge-base --is-ancestor` |
| beta 是 main 祖先? | 否，rc=1 | `git merge-base --is-ancestor` |

结构：`6561fa4` 是共同基线；main `0f0ff76` 是 PR #20（from beta）的 merge commit（父 `7fd7cee` + `6561fa4`）；beta `0d24115` 是 `0ddd00c` 合入 `6561fa4` 的 merge commit。

## 2. beta 独有提交与最老未提年龄

beta 独有（`git log --reverse origin/main..origin/beta`，2 条）：

| # | SHA | 作者时间 (UTC) | 提交 |
|---|---|---|---|
| 1 | `0ddd00c` | 2026-12-23T01:34:30 | docs(reports): colab beta promote 0918 audit (heads/ancestry/payload/smoke/rollback) [COLAB-BETA-PROMOTE-0918-DONE] |
| 2 | `0d24115` | 2026-12-23T01:35:00 | Merge fix/colab-beta-promote-0918-20261223 into beta (no-ff; promote audit report) [COLAB-BETA-PROMOTE-0918-DONE] |

- 最老未提提交：`0ddd00c`。
- 年龄：取数时刻 `2026-12-23T02:14:55Z` 时 **40m25s**（2425s）。
- beta 独有不为零，因此本任务不触发“已合未删支清单”核对；附注：`fix/colab-beta-promote-0918-20261223` 仍存在（`0ddd00c`），其提交已并入 beta。

## 3. 载荷清单

| 范围 | 命令 | 结果 |
|---|---|---|
| `0ddd00c` vs 父 | `git diff-tree --no-commit-id --name-status -r 0ddd00c` | `A reports/colab-beta-promote-0918-20261223.md` |
| `0d24115` vs 第一父 | `git diff-tree --no-commit-id --name-status -r -m --first-parent 0d24115` | `A reports/colab-beta-promote-0918-20261223.md` |
| main..beta 整树 | `git diff --name-status origin/main origin/beta` | `A reports/colab-beta-promote-0918-20261223.md` |
| 6561fa4..main | `git diff --name-status 6561fa4 origin/main` | 空 |
| 6561fa4..beta | `git diff --name-status 6561fa4 origin/beta` | `A reports/colab-beta-promote-0918-20261223.md` |

结论：beta 独有载荷只有 **1 个新增 Markdown 报告**，无代码、配置、脚本、镜像或数据变更。

## 4. 整树门状态

```
$ git rev-parse origin/main^{tree} 6561fa4^{tree} origin/beta^{tree}
6ef65cfd1399ec4eb5314ea37cc1d08fec932f91
6ef65cfd1399ec4eb5314ea37cc1d08fec932f91
2328d9d2b409c2241140e992b7c7611a9ec17342
rc=0
```

- **main 树 == 6561fa4 树**（`6ef65cf...`）：PR #20 合并没有引入树变化。
- beta 树仅比 main 多 `reports/colab-beta-promote-0918-20261223.md`（第 3 节逐路径 diff）。
- 因此**代码面整树与 main 完全相同**。
- 本 lane 未重跑整树 build/测试：本 lane 无代码变更，且完整检出 beta 树需要取回全部 blob，违反本任务 `tree:0`/禁全量取回约束。门状态记为 **N/A（无代码增量，继承 main）**，不新增 PASS 声明；若 keeper 要求新门，需另行授权全检出。

## 5. 发车判定材料（三选一）

**判定：整提（推荐）。**

- **整提**：把 beta `0d24115` 合入 main `0f0ff76`。因 main 树 == `6561fa4`，beta 只新增一个 main 不存在的报告文件，merge 无冲突、纯 docs、零代码；合后 beta 成为 main 祖先（ahead=0）。
- **cherry-pick**：`0ddd00c` 到 main。内容等价，但 beta 的 merge commit `0d24115` 仍在 main 之外，beta 不会收敛，后续审计仍会看到 2 条独有；不推荐。
- **作废**：仅当 keeper 明确不让该审计报告进 main 时成立；beta 将长期领先 2 条 docs 提交。报告本身已写明“代码整提作废”，若按该结论作废代码车，本材料无异议；但为收敛 beta 尾差，整提更干净。

- **冻结 SHA 建议**：发车源冻结 `0d24115`；目标 main 冻结 `0f0ff76`。若走 cherry-pick，则载荷冻结 `0ddd00c`。
- **回滚点**：main → `0f0ff76`；beta → `0d24115`（若需撤销该报告则回到 `6561fa4`）。
- **PR 建议**：docs-only PR（beta → main），不带代码；不要直推 main。

## 6. 冒烟（纯核查）

本节为取数/核验命令，不是 build/unit 门；本 lane 无代码。整树 build 未跑，原因见第 4 节。

```
$ git ls-remote origin refs/heads/beta refs/heads/main
0d2411550e838d966d232def6fac7e5651026601	refs/heads/beta
0f0ff76476a23a1c5c912e9fe37801953314c798	refs/heads/main
rc=0

$ git rev-list --left-right --count origin/beta...origin/main
2	1
rc=0

$ git diff --name-status origin/main origin/beta
A	reports/colab-beta-promote-0918-20261223.md
rc=0

$ git diff --name-status 6561fa4 origin/main
rc=0        # 空输出

$ git merge-base --is-ancestor origin/main origin/beta; echo rc=$?
rc=1
$ git merge-base --is-ancestor origin/beta origin/main; echo rc=$?
rc=1
```

## 7. 登记面清单

| 面 | 结论 | 理由 |
|---|---|---|
| registry | 无 | 载荷仅 `reports/*.md`，无注册表/路由/清单变更 |
| env | 无 | 无 `.env`、`executor.yaml`、Docker/CI/部署配置变更 |
| 双写面 | 无 | 无数据、存储、镜像或双写路径变更 |
| 冲突面 | 无 | main 不含该报告文件；merge/cherry-pick 均为新增文件，无冲突。0918 支虽仍存在，但其提交已在 beta，不构成本载荷冲突 |
| schema | 无 | 无数据库/schema/迁移变更 |

## 8. 新问题

无阻塞问题。注记：`0ddd00c` 报告是“其自身合入 beta 之前”的快照（写的是 beta=`6561fa4`、ahead=0）；当前 beta 已因该报告及其 merge 变为 ahead=2。阅读时需按报告内审计时刻理解，不代表当前头。

## 9. 结算

`COLAB-BETA-NEXT-1003-DONE`
