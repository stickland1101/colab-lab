# colab-promote-next-1118：整提下一跳核验（8239 merge-colab 结算支 → beta）

- Lane：`promote-next-1118`（任务分支 `fix/colab-promote-next-1118-20261223`）
- Marker：`COLAB-PROMOTE-NEXT-1118-DONE`
- 任务：核验 `fix/merge-colab-next-1048-20261223@27fe4e3` 的整提下一跳；只核验供清单，**不直推 `beta`/`main`**
- 仓：`colab-lab`（`stickland1101/colab-lab`）
- 状态：**核验完成，待主会话整提**；本 lane 未改远端 `beta`/`main`，未删任何分支

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| 非控制面主机 | `hostname` = `b7387fa86e1a`；`workspace_info.control_host` = `hcss-ecs-47d5`（不同主机）；`/work` 存在 | PASS |
| `/work` 目标仓 | `/work/colab-lab` 存在且为 git 仓（`git rev-parse --show-toplevel`） | PASS |
| 磁盘 | `df -h /work`：overlay 108G，可用 **105G** ≥ 20G | PASS |
| remote / 凭据 | 全局 `insteadOf`：`https://github.com/` → `https://code.stickland.top/v1/cred/v1/git/git/github/`；`credential.helper=!cred-git-helper`；`origin` 指向 broker | PASS |
| 隔离 | `/tmp/lane-1118-<随机后缀>` 独立空仓 + `git fetch --filter=blob:none`（未用 `--no-filter/--unshallow/--find-object`，未直连 github 匿名克隆） | PASS |

注：会话曾因网关错误迁移、由控制面快照恢复；恢复后 `/tmp` 隔离仓不存在，已按同一配方重建并重新核验，`/work/colab-lab` 以磁盘现状为准。

## 1. 三头基线（`ls-remote` 为准）

| ref | 任务基线 | 本次实测（2026-12-23T03:31Z） | 判定 |
|---|---|---|---|
| `refs/heads/beta` | `0d24115` | `0d2411550e838d966d232def6fac7e5651026601` | 未变 |
| `refs/heads/main` | `0f0ff76` | `0f0ff76476a23a1c5c912e9fe37801953314c798` | 未变 |
| `refs/heads/fix/merge-colab-next-1048-20261223` | `27fe4e3` | `27fe4e3ea5719dccc8dd9f967ee1825a0adcaaf3` | 未变 |

`git ls-remote` rc=0。三个头均与任务基线逐字节一致。

## 2. 拓扑 / 祖先关系 / FF 路径

真跑（本地 remote-tracking 头，来源同一 `ls-remote` 快照）：

```
## beta...main left-right count
2	1
## beta ancestor of 27fe4e3
git merge-base --is-ancestor origin/beta 27fe4e3   -> rc=0
## 27fe4e3..beta count (0 => FF 0d24115->27fe4e3)
git rev-list --count 27fe4e3..origin/beta          -> 0   (rc=0)
## beta..27fe4e3 count
git rev-list --count origin/beta..27fe4e3          -> 3
```

`beta..27fe4e3` 独有提交（3 个，全部为报告/合并提交）：

```
27fe4e3 docs(reports): merge-colab-next-1048 (8233 colab-beta-next-1003 merged into beta) [MERGE-COLAB-NEXT-1048-DONE]
9676576 Merge fix/colab-beta-next-1003-20261223 into beta (no-ff; merge-colab-next-1048; 8233) [MERGE-COLAB-NEXT-1048-DONE]
3fd7095 docs(reports): colab beta next 1003 audit (heads/ancestry/payload/tree-gate/rollback) [COLAB-BETA-NEXT-1003-DONE]
```

合并提交 `9676576`（`git cat-file -p`）：

```
tree 7c736f265bf30f9f71f6a72fff05f75de3f66ae5
parent 0d2411550e838d966d232def6fac7e5651026601
parent 3fd70951456d02d590748a5ac8398997ee0985ad
```

- `3fd7095`（8233）是 `9676576` 的祖先：`git merge-base --is-ancestor 3fd7095 9676576` → rc=0；也是 `27fe4e3` 的祖先（rc=0）。
- **FF 路径 `0d24115 → 27fe4e3` 成立**：beta 是 27fe4e3 的祖先且反向计数为 0。
- `main` **不是** `27fe4e3` 的祖先（`git merge-base --is-ancestor origin/main 27fe4e3` → rc=1）；`main...27fe4e3` = `1	5`。
- `main` 与 `beta` 已分叉（互不为祖先，merge-base `6561fa48487cc8fd69a5d30bfa545a30786ce76f`）：`main` 独有 `0f0ff76`（`Merge pull request #20 from stickland1101/beta`，父 `7fd7cee`+`6561fa4`）；`beta` 独有 `0ddd00c`、`0d24115` 两个提交。

## 3. 整树门

树哈希（同一 SHA 口径）：

```
beta   0d24115  2328d9d2b409c2241140e992b7c7611a9ec17342
merge  9676576  7c736f265bf30f9f71f6a72fff05f75de3f66ae5
head   27fe4e3  8e9c1c7534a71c42a8bbd62acc8300340353e2a3
```

树级差异（`git diff-tree -r --no-commit-id --name-status`，只比树、不取大文件内容）：

```
origin/beta  -> 27fe4e3:
A	reports/colab-beta-next-1003-20261223.md
A	reports/merge-colab-next-1048-20261223.md

0d24115 -> 9676576:
A	reports/colab-beta-next-1003-20261223.md

9676576 -> 27fe4e3:
A	reports/merge-colab-next-1048-20261223.md
```

判定：**PASS**。相对 `beta` 的整树增量只有 2 个新增 Markdown 报告，无代码/配置/依赖/资源文件变化；`27fe4e3` 的树 = 已跑门的 `9676576` 树 + 1 个新增 Markdown。`9676576` 的整树门由 8239 lane 真跑（`compileall` rc=0；`pytest` 29 failed / 2556 passed / 9 skipped，29 个失败集与 `beta` 基线完全一致，新增失败 0，详见 `reports/merge-colab-next-1048-20261223.md` §2），该结论对 `27fe4e3` 继续成立。本 lane 未重复跑 13.5 分钟全量 pytest（纯核验 lane，避免重复既有证据）。

## 4. 冒烟（纯核验：真跑复现命令）

**性质：纯核验，非 unit/build。** 均为对冻结 SHA 的真实 git 命令，rc 与关键输出原文如下（完整日志 `/tmp/lane-1118-evidence.log`，随 /tmp 生命周期）：

| # | 命令（隔离仓内） | rc | 关键输出原文 |
|---|---|---|---|
| 1 | `git ls-remote origin refs/heads/main refs/heads/beta refs/heads/fix/merge-colab-next-1048-20261223` | 0 | `0d24115... beta` / `27fe4e3... fix/merge-colab-next-1048-20261223` / `0f0ff76... main`（全 SHA 见 §1） |
| 2 | `git rev-list --left-right --count origin/beta...origin/main` | 0 | `2	1` |
| 3 | `git merge-base --is-ancestor origin/beta 27fe4e3` | 0 | （无输出，祖先成立） |
| 4 | `git rev-list --count 27fe4e3..origin/beta` | 0 | `0` |
| 5 | `git rev-list --count origin/beta..27fe4e3` | 0 | `3` |
| 6 | `git merge-base --is-ancestor 3fd7095 9676576` | 0 | （无输出，8233 含于 merge） |
| 7 | `git merge-base --is-ancestor origin/main 27fe4e3` | 1 | （无输出，main 非祖先） |
| 8 | `git diff-tree -r --no-commit-id --name-status origin/beta 27fe4e3` | 0 | 仅 `A	reports/colab-beta-next-1003-20261223.md`、`A	reports/merge-colab-next-1048-20261223.md` |

冒烟判定：**PASS**（三头未变、beta 祖先成立、FF 成立、merge 含 8233、整树增量仅报告文件）。

## 5. 登记面清单（逐项）

| 登记面 | 本 lane 内容/位置 | 状态/理由 |
|---|---|---|
| registry | 无 | 纯核验 + 报告，不改 registry、不注册资源 |
| env | 无 | 不新增/修改环境变量或部署配置 |
| 双写面（dual-write） | 无 | 无代码改动，不新增双写路径/开关 |
| 冲突面 | 只读冻结头 + 只推本支 `fix/colab-promote-next-1118-20261223`；不碰共享 checkout | 无工作区冲突；若他 lane 在整提前推进 `beta`/`main`，冻结 SHA 失效需重核（UNKNOWN，本执行端看不到其他 lane 内部态） |
| schema | 无 | 不改数据结构/迁移/协议 |
| shadow | 无 | 无 shadow 代码改动，既有 shadow 出口未动 |
| 推送/受保护分支 | 只推本 fix 支 | 不推 `main`/`beta`，不删分支 |

## 6. 全流程节（适用项）

| 资源/路径 | 用途 | 本次 |
|---|---|---|
| `/work/colab-lab` | Gate0 目标 git 仓 | 存在，PASS |
| broker remote + 全局 `insteadOf` / `credential.helper` | fetch / 推送本支 | 存在且生效 |
| `/tmp/lane-1118-<随机>` | 隔离核验仓（filtered fetch） | 已建；恢复后重建 |
| `reports/` | 本报告落点 | 已建目录，新增 1 文件 |

不存在怎么办：隔离仓不存在 → 用同一配方重建（`git init` + broker remote + `git fetch --filter=blob:none` 指定三个 ref）；`/work` 或 broker 凭据不存在 → Gate0 BLOCKED，零写并 `lane_notify`；`reports/` 不存在 → 先建目录。本 lane 不创建/部署任何运行资源，资源清单之外无适用项。整树门见 §3。

## 7. 给主会话的整提清单

- **冻结 SHA**：`27fe4e3ea5719dccc8dd9f967ee1825a0adcaaf3`（`fix/merge-colab-next-1048-20261223` 头）；观测时 `beta=0d2411550e838d966d232def6fac7e5651026601`、`main=0f0ff76476a23a1c5c912e9fe37801953314c798`。
- **下一跳（beta）**：FF 成立，`0d24115 → 27fe4e3`；执行即 `git push origin 27fe4e3ea5719dccc8dd9f967ee1825a0adcaaf3:refs/heads/beta`（无需 force）。
- **再下一跳（main）**：**不是 FF**。`main` 独有 `0f0ff76`（PR #20 merge，父含 `6561fa4`），与 `beta` 分叉 `2/1`；只能 merge（或开 PR），不得宣称 FF。回滚点为 `0f0ff76476a23a1c5c912e9fe37801953314c798`。
- **回滚点（beta）**：`0d2411550e838d966d232def6fac7e5651026601`；因它是 `27fe4e3` 的祖先，回退属非 FF，需 `--force-with-lease`（权限未知，UNKNOWN）。
- **执行前复核**：再跑一次 `ls-remote` 确认三头仍如 §1；任何移动则重新冻结。
- **冒烟证据指针**：冻结支内 `reports/merge-colab-next-1048-20261223.md` §2（整树门）/§3（冒烟）、`reports/colab-beta-next-1003-20261223.md`（源 lane），以及本报告 §4（本次纯核验复跑）。

## 8. 新问题

- 新问题：**无**功能性问题。
- 观察（非新问题，供主会话决策）：`main` 因 PR #20 合并提交与 `beta` 分叉，整提第二步不能 FF；`beta → main` 需 merge 口径。
- 观察：分支删除权限未知（本 lane 未尝试删除，不冒充 403）；`beta` 回退需 force，权限同样 UNKNOWN。

## 9. 结算

`COLAB-PROMOTE-NEXT-1118-DONE`

- Checkpoint 1：`181a39c771ccf3119e200f3dd5d1bb57c796823a`（本报告首推，push rc=0）。
- 支头自核（checkpoint 1）：`git ls-remote origin refs/heads/fix/colab-promote-next-1118-20261223` → `181a39c771ccf3119e200f3dd5d1bb57c796823a`，rc=0，与推送输出一致。
- 结算时三头复核：`beta=0d2411550e838d966d232def6fac7e5651026601`、`main=0f0ff76476a23a1c5c912e9fe37801953314c798`、`fix/merge-colab-next-1048-20261223=27fe4e3ea5719dccc8dd9f967ee1825a0adcaaf3`，均未变。
- 本 lane 只推本 fix 支；`beta`/`main` 保持 §1 三头值未动。
