# Colab merge batch 1203 · colab-lab · 2026-12-23

- 分支：`fix/merge-colab-next-1203-20261223`
- Marker：`MERGE-COLAB-NEXT-1203-DONE`
- 仓库：`colab-lab`；隔离 worktree：`/work/colab-lab-merge-colab-next-1203-050420-25319`（唯一后缀，未用共享 checkout）
- 会话临时目录：`/tmp/merge-colab-next-1203-050420-25319`
- 基线：`origin/beta` = `0d24115`（`origin/main` = `0f0ff76`）
- 合并头（本报告提交前）：`f2238cf`
- 性质：merge lane。只推 `beta` 一次；另推本 lane 的 `fix` 支。不推 `main`、不 FF `main`、不删源支。
- FF 候选 `27fe4e3`：本批未触碰（本端 `cat-file -t 27fe4e3` 不可见，UNKNOWN），留给主会话整提。
- 状态：已合并（报告随 beta 推送）。

## 0. Gate0（正面条件）

| 条件 | 证据 | 结论 |
| --- | --- | --- |
| 落租约宿主 | `hostname` → `e50278078b24`；不是控制面主机 `hcss-ecs-47d5`（12-hex 主机名只作一项，不单独当沙箱证明） | PASS |
| `/work` | 存在；`df -h /work` → overlay 108G，可用 106G（≥20G） | PASS |
| repo/remote | `/work/colab-lab` 是 git 仓；`origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git` | PASS |
| broker/insteadOf | `git config` 4 条 rewrite（GitHub HTTPS/SSH、CNB HTTPS/SSH → `code.stickland.top`）；未匿名直连 github 私仓 | PASS |
| credential helper | `credential.helper=!cred-git-helper`；本报告与日志不含 token 值 | PASS |
| 隔离 | 独立 worktree `/work/colab-lab-merge-colab-next-1203-050420-25319`；`TMPDIR=/tmp/merge-colab-next-1203-050420-25319` | PASS |
| shallow/禁项 | 普通 fetch + `--deepen=200`（补 merge-base）；未用 `--no-filter`/`--unshallow`/`--find-object`/批量 blob 比对 | PASS |

## 1. 批次与逐支核头（merge 前）

fresh `git ls-remote origin`：

```text
0d2411550e838d966d232def6fac7e5651026601  refs/heads/beta
6310107dab8674d6980e5d69a4f44f906d9c67e5  refs/heads/fix/instabox-next-1103-20261223
4e59868dcdce2516dc0f32f2423917890ba5577c  refs/heads/fix/unicom-next-1103-20261223
0f0ff76476a23a1c5c912e9fe37801953314c798  refs/heads/main
```

| 项 | 分支 | 远端头 | 头≠beta | 独有 commit（`beta..branch`） | marker/冒烟登记面 | 冲突预判 | 结论 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8242 | `fix/instabox-next-1103-20261223` | `6310107`（与任务一致） | 是 | 2（`0cc9930`、`6310107`） | 报告有 `INSTABOX-NEXT-1103-DONE` 与 §3 冒烟节；注册面 `harness/providers.py` | `merge-tree` rc=0，无冲突 | 合入 |
| 8243 | `fix/unicom-next-1103-20261223` | `4e59868`（与任务一致） | 是 | 3（`517c1ac`、`4e59868`、`0f0ff76`） | 报告有 `UNICOM-NEXT-1103-DONE` 与冒烟/审计节 | `merge-tree` rc=0，无冲突 | 合入 |

说明：8243 基于 `origin/main 0f0ff76`，故 `beta..branch` 含 main 头；`git diff 6561fa4 0f0ff76` 为空（main 树与 merge-base 树相同），实际内容变化只有 unicom 的 3 个文件。两支均无缺支/跳过。

## 2. 合并结果

在隔离 worktree 从 `origin/beta` 建 `fix/merge-colab-next-1203-20261223`，逐支 `--no-ff`：

| 顺序 | 源支 | merge commit | 冲突 |
| --- | --- | --- | --- |
| 1 | `fix/instabox-next-1103-20261223` | `b903693` | 无（ort） |
| 2 | `fix/unicom-next-1103-20261223` | `f2238cf` | 无（ort） |

合并内容：`harness/instabox_provider.py`、`harness/providers.py`、`harness/unicom_accept.py`、相关 tests、2 份 lane 报告。无冲突跳过项。

## 3. 整树门（build/test）

### 3.1 build

```text
$ python3 -m compileall -q harness tests
rc=0
```

### 3.2 整树测试：FAIL（既有红，无新增红）

```text
$ python3 -m pytest -q
30 failed, 2578 passed, 9 skipped, 4 warnings, 70 subtests passed in 793.70s (0:13:13)
rc=1
```

基线对照：同一组 30 个 failed node id 在 `origin/beta 0d24115` 的独立 worktree 重跑：

```text
$ python3 -m pytest -q $(cat failed-ids.txt)
29 failed, 1 passed in 2.92s
rc=1
```

唯一差异 `tests/test_rotation_executor_events.py::DeathEventToOneProbeLostTest::test_monitor_wake_shortens_death_confirmation` 是时序 flaky：合并树复跑 10 次 0 失败，基线复跑 10 次 3 失败。结论：30 红全部继承自基线，本批**未引入新红**；整树门仍如实判 **FAIL**，未洗成 PASS。

## 4. 修改模块冒烟节（模块 / 确切命令 / rc 原文）

| 模块 | 确切命令 | 结果原文 | 判定 |
| --- | --- | --- | --- |
| instabox 单测 | `python3 -m pytest -q tests/test_instabox_provider_20261223.py tests/test_provider_lifecycle.py` | `31 passed in 1.30s`；rc=0 | PASS |
| instabox 生命周期冒烟 | `python3 tests/smoke_instabox_provider_lifecycle_20261223.py` | `CLI_START rc=2 started=None`；`CLI_START_ERROR instabox start refused: no Kaggle lease controller injected (fail-closed)`；`PAYLOAD_8075=UNREACHABLE ... fail-closed`；`LIFECYCLE_DRY {... "cred_ref": "cred://cloud/instabox", "credential_resolved": false ...}`；`PROVIDER_START started=True payload={'probed': False, 'reason': 'dry-run'}`；`SMOKE=OK`；rc=0 | PASS（真进程/真状态机；真实 provider 仍 UNKNOWN） |
| unicom 单测 | `python3 -m pytest -q tests/test_unicom_accept_20261223.py` | `23 passed in 2.46s`；rc=0 | PASS |
| unicom CLI | `python3 harness/unicom_accept.py --help` | usage 输出；rc=0 | PASS |

冒烟判定：**PASS**（非仅 unit/build）。真实 InstaBox 8075 载荷不可达、真实 `unicom-win` 不可达：均保持 **UNKNOWN ≠ PASS**。

## 5. 登记面清单

| 面 | 本批情况 | 说明 |
| --- | --- | --- |
| registry/env 登记 | instabox：`harness/providers.py` `register_builtins()` 注册 `InstaBoxProvider()`（leased adapter，`cred://cloud/instabox` 引用，不解析凭据）；unicom：无注册 | 无 env/config/凭据文件改动；未写生产 state；未建 relay-backends json（8075 端口/载荷未定，避免假注册） |
| 双写面 | 无 | 合入内容是新文件 + 只读 checker + 小型注册表改动，不涉及统一 DB / legacy 双写 |
| 冲突面（在飞/已结算未合支） | 与 `fix/instabox-next2-1218-20261223`、`fix/unicom-canary-r2-1148-20261223` 有文件重叠；但二者均**包含**本批源头（`merge-base --is-ancestor` rc=0，祖先关系），后续合并是其超集，不是分叉冲突。其余在飞 instabox/unicom 支无重叠 | beta 推送前再用 `ls-remote` 复核 beta 未动 |
| schema/表登记 | 无 | 合入内容无 DB schema / migration / 表 / 配置 schema 变更 |

## 6. 全流程节（资源清单 + 生命周期）

| 资源 | 用途 | 生命周期 |
| --- | --- | --- |
| broker 凭据租约（`BRIDGE_CRED_*`） | fetch/push | 只读环境注入 → 本任务使用 → 不续租、不落盘、不回显；租约到期失效 |
| worktree `/work/colab-lab-merge-colab-next-1203-050420-25319` + 本地支 `fix/merge-colab-next-1203-20261223` | 合并/测试/推送 | 创建 → 合并 → 测试 → 推送 → 保留供审计（结算后可由环境清理） |
| 基线 worktree `/work/colab-lab-baseline-1203-050420` | 整树门对照 | 创建 → 只跑 30 个 node id → 保留待结算后清理 |
| 会话临时目录 `/tmp/merge-colab-next-1203-050420-25319` | pytest 日志、failed id、基线日志 | 创建 → 写入 → 会话结束由运行环境清理 |
| 远端 refs | `beta`（一次推送）、本 lane `fix` 支（checkpoint+最终）、源支（不删） | 见 §7 |
| 部署/服务/DB/relay 后端 | 不适用 | 本批是 git 合并 + 只读模块冒烟，无部署、无服务启动、无数据库、无 relay 注册；故无此类资源 |

## 7. 源支删除与偏差

- 尝试（dry-run，不实际删除）：`git push --dry-run origin --delete <branch>`
  - `fix/instabox-next-1103-20261223` → `- [deleted]`，rc=0
  - `fix/unicom-next-1103-20261223` → `- [deleted]`，rc=0
- 结果：broker **未返回预期 403**，dry-run 显示可删。按“不删源支”规则**未实际删除**，两支保留。若确需删除，需有人明确授权；本 lane 不做。
- 偏差：会话迁移曾丢失未推送的隔离 worktree 与 git 对象（`/work/colab-lab/.git` 回到初始状态）；核对远端头未变后重做合并与测试，迁移前后均未推送 beta，无重复推送。迁移恢复目录 `.bridge-preserve/` 未纳入本批提交。

## 8. 新问题

1. **源支删除 dry-run 未出现 403（低危）**：显示 `[deleted]` rc=0。影响：误执行真删会丢源支；建议保持禁删规则或加受保护 ref。本 lane 未实际删除。
2. **整树既有 30 红 + 1 个时序 flaky（中危，继承）**：`test_monitor_wake_shortens_death_confirmation` 在基线也 3/10 失败。影响：整树门长期 FAIL，容易掩盖新红；建议修红并治 flaky。本批无新增红。
3. **真实 provider/lane 仍 UNKNOWN（低危，非本批引入）**：InstaBox 8075 载荷不可达、`unicom-win` 不可达；本批只接线/只读检查，不冒充 PASS。

## 9. 结算

- `beta` 推送：本报告提交后**只推一次**（`git push origin HEAD:refs/heads/beta`，FF），推送前 `ls-remote` 复核 `beta` 仍为 `0d24115`。
- `main`：不推、不 FF（`27fe4e3` 留给主会话整提）。
- 自核：推送后 `git ls-remote origin refs/heads/beta` 应等于本 lane 头。
- Marker：`MERGE-COLAB-NEXT-1203-DONE`。
