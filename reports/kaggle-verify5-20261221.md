# KAGGLE-VERIFY5-20261221：Kaggle 供给现状复验（首台 push 仍 0 台的三类可复现原因）

- 任务支线：`fix/kaggle-verify5-20261221`
- 标记：`KAGGLE-VERIFY5-DONE`
- 仓库：`stickland1101/colab-lab`
- 基线：`origin/beta` @ `bbf718915bde25ce2277a671b785761b18acaea1`
- 对照：`origin/main` @ `d1fe1e090bff83540d22a0e8b74f3a7de00e20c5`
- 参照（本路**未重做、未合并**）：`fix/kaggle-successor-push-backoff-20261221` @ `8960bbc7f803f5228fbf970009c5106af6d38553`
  （7345 已结算，真控制器冒烟 PASS，待合 beta）
- 性质：只读 probe + 真控制器轮次冒烟 + 先失败验收；**未改 harness 代码**、未部署、未重启生产、未向 kaggle.com 真 push、未烧真实 starts 预算。

结论摘要：

1. `autostart` / `successor` / `shaping` 的**代码在 beta 与 main 完全一致**（beta 只多报告文件）；7345 的 successor 退避修复只在待合分支 `8960bbc`，本路按要求没有重跑/重做。
2. 0→1 的整形让位（`no_live_cold_start`）在 beta 已生效：冷启动与全 lost 且到期时，一轮真控制器都推出 **1 台**。
3. 首台 push 仍为 0 的场景可复现为三类：**successor 退避预检**（逻辑缺口，新）、**starts 预算耗尽**（预期语义）、**push 失败**（token/路径等环境原因，失败也扣预算）。生产命中哪一类需看 `kaggle_decision` 行，本租约没有生产日志，不冒充结论。
4. 先失败验收：`reports/kaggle-verify5-20261221.py` 在 beta 上 `RC=1`，其中 C（successor 退避挡住 0→1）与 F（autostart 未把自定义 lease 路径传给控制器）为红，A/B/D/E 为绿。

## 0. Gate0 与隔离

```
$ hostname
fcb60708248d
$ git -C /work/colab-lab rev-parse --show-toplevel
/work/colab-lab
$ git -C /work/colab-lab rev-parse --abbrev-ref HEAD
main
$ df -h /work | tail -1
overlay         108G  3.8G  104G   4% /
```

- 主机名不是 `hcss-ecs-47d5`；12-hex 主机名本身不作放行依据，另正面核了 `/work` 存在且目标仓 checkout 为 `/work/colab-lab`（git 仓，branch=main）。
- `workspace_info`：`control_host=hcss-ecs-47d5`，`local_root=/home/collin/colab-lab`，`remote_root=/work/colab-lab`，`remote_home=/tmp`。
- 结论：Gate0 **PASS**（`/work` 分支），未 BLOCKED；磁盘可用 104G > 20G。
- 隔离目录：`/work/colab-lab-fix-kaggle-verify5-20261221`（本分支唯一后缀，未在共享 checkout 里改）。
- 会话临时目录：`/tmp/kaggle-verify5-20261221`（冒烟 `TMPDIR` 指向此处）。
- 克隆配方：从租约已 provision 的 `/work/colab-lab` 本地 clone 到隔离目录；`url.*.insteadOf`（github/cnb → `code.stickland.top` broker）与 `credential.helper=!cred-git-helper` 已存在；随后经 broker `git fetch origin beta main fix/kaggle-successor-push-backoff-20261221`。未匿名克隆私仓，未直连 github 认证重试。
- 备注：本 clone 继承上游 shallow 边界（`.git/shallow` 含 `d1fe1e0`），因此 main/beta 的**祖先关系**不能在此 shallow 仓里可靠判定；本文用 `git diff` 直接比较两 ref 的树。

## 1. beta 与 main 的差异（autostart / successor / shaping）

基线头：

```
main  d1fe1e090bff83540d22a0e8b74f3a7de00e20c5
beta  bbf718915bde25ce2277a671b785761b18acaea1
7345  8960bbc7f803f5228fbf970009c5106af6d38553  (fix/kaggle-successor-push-backoff-20261221, 待合 beta)
```

逐文件 `git diff --quiet origin/main origin/beta -- <file>`：

| 文件 | main vs beta |
|---|---|
| `harness/kaggle_autostart.py` | SAME |
| `harness/kaggle_lease.py`（successor/shaping 主体） | SAME |
| `harness/kaggle-accounts.json` | SAME |
| `harness/keepalive.sh` | SAME |
| `harness/supply_policy.py` | SAME |
| `harness/rotation_controller.py` | SAME |
| `docker/entrypoint.sh` | SAME |
| `Dockerfile` | SAME |
| `tests/test_kaggle_autostart.py` | SAME |
| `tests/test_kaggle_lease.py` | SAME |
| `tests/test_kaggle_push_silence_20261220.py` | SAME |
| `tests/test_kaggle_successor_link.py` | SAME |

`origin/main..origin/beta` 的全部差异只有 5 个报告文件：

```
reports/kaggle-autostart-verify4-20261221.md
reports/kaggle-autostart-verify4-20261221.py
reports/merge-colab-batch-cf-20261220.md
reports/merge-colab-batch-cj-20261220.md
reports/merge-colab-batch-ck-20261221.md
```

7345 分支相对 beta 只改 4 个文件（本路未重做）：

```
M harness/kaggle_lease.py
M tests/test_kaggle_lease.py
A reports/kaggle-successor-push-backoff-20261221.md
A reports/kaggle-successor-push-backoff-20261221.py
```

## 2. autostart / successor / shaping 现状

### 2.1 autostart

- 仓内唯一自启链：`cron -> harness/keepalive.sh -> harness/kaggle_autostart.py`；容器路径另有 `docker/entrypoint.sh` 的 `kaggle-autostart --loop`。beta/main 代码相同。
- `harness/keepalive.sh:211-217` 把 `KAGGLE_LEASE_FILE` 传给 autostart：
  `--lease-file "$KAGGLE_LEASE_FILE"`。
- 但 `harness/kaggle_autostart.py:164-177` 的 `controller_command()` **只拼**
  `python3 -u -m harness kaggle-lease [--config ...] run --interval N`，不带
  `--lease-file` / `--state-dir`。控制器 CLI 的这两个参数默认空
  （`harness/kaggle_lease.py:4478-4479`），最终回落到
  `DEFAULT_LEASE_FILE=~/.config/bridge/kaggle-lease.json` 与 `COLAB_LAB_STATE`。
- 默认部署两者恰好同路径，所以默认无害；一旦部署按 docs/DEPLOY 设了非默认
  `KAGGLE_LEASE_FILE`，就会“看门狗盯 A、控制器写 B”。见 §6.2 与验收 F。

### 2.2 successor

- beta 当前没有 7345 的 push 失败退避修复；`_start_successors` 的 `new is None`
  分支不累计 attempts/不退避（`harness/kaggle_lease.py:3782` 起）。
- 7345 分支 `8960bbc` 已补该分支并冒烟 PASS，待合 beta。本路**未重跑、未合并**。

### 2.3 shaping

- 4h 提交硬底在生产配置生效：`harness/kaggle-accounts.json` 的
  `stagger_min_push_gap_s=14400`；`_stagger_gate` 用
  `max(相位 interval, 4h)`（`harness/kaggle_lease.py:2847-2852`）。
- 0→1 让位已在 beta：`_stagger_gate` 在 `live` 为空时直接
  `allowed=True, reason=no_live_cold_start`（`harness/kaggle_lease.py:2875-2881`）。

## 3. 只读 probe（本租约）

- 控制器进程：`ps aux | rg kaggle` 无 `kaggle-lease run`。
- 全盘 `find / -xdev` 搜 `kaggle-lease*.json`、`kaggle-autostart.json`、
  `kaggle-controller.log`、`*kaggle*budget*.json`：**无命中**。
- `~/.config/kaggle`、`/root/.config/kaggle`、`/tmp/.config/bridge`、
  `/root/.config/bridge`：均不存在。
- 相关环境变量：`KAGGLE_*` / `COLAB_LAB_STATE` 未设置（只有 bridge 凭据句柄变量）。
- 真实 Kaggle CLI：

```
$ kaggle --version
Kaggle CLI 2.0.2
$ HOME=<empty-dir> kaggle kernels list --user nobody
You must authenticate before you can call the Kaggle API.
Follow the instructions to authenticate at: https://github.com/Kaggle/kaggle-cli/blob/main/docs/README.md#authentication
RC=1
```

- 真控制器配置 `status`（隔离状态目录，不 push、不扣预算）：

```
$ python3 harness/kaggle_lease.py --config harness/kaggle-accounts.json \
    --state-dir /tmp/kaggle-verify5-20261221/status \
    --lease-file /tmp/kaggle-verify5-20261221/status/kaggle-lease.json status
RC=0
min_push_gap_s=14400  effective_interval_s=14400  slot_phase_s=[0,14400,28800,43200,57600]
gate_reason=cold_start  push_allowed=true  successor_lead.effective_s=18720
budget: day=2026-12-20 accounts={}  leases=[]  started=0
```

判定：本容器没有生产控制器、租约、预算或日志，也没有 Kaggle 凭据，因此
**无法证明生产线上究竟命中哪一类 0 台原因**；下文用真控制器 + 桩 CLI 复现
代码路径。

## 4. 真控制器轮次冒烟（修改模块：`harness/kaggle_lease.py`、`harness/kaggle_autostart.py`）

- 冒烟脚本：`reports/kaggle-verify5-20261221.py`
- 边界：`KaggleLeaseController.reconcile`、`CliKaggleApi`、`KernelBuilder`、
  `kaggle_autostart.run_once` 全部为真；仅最外层 `kaggle` 可执行文件为校验桩。
  账号配置读生产 `harness/kaggle-accounts.json`（token_file 被临时文件覆盖），
  预算/租约/存活日志都在临时目录。**没有真实 starts 消耗。**
- 精确命令：

```
cd /work/colab-lab-fix-kaggle-verify5-20261221
TMPDIR=/tmp/kaggle-verify5-20261221 \
  python3 reports/kaggle-verify5-20261221.py
```

- 结果原文（脱敏；仅临时路径与假账号名，无凭据值）：

```
A cold_start_prod_accounts: PASS started=1 pushes=1 second_gate=phase_pace | kaggle_decision account=balsercamps action=push result=ok reason=pushed next_at=0 live=1/5 budget_left=9 refs=balsercamps/bridge-kaggle-balsercamps-1-20270115T080000
B all_lost_successor_due: PASS started=1 pushes=1 | kaggle_decision account=balsercamps action=push result=ok reason=pushed next_at=0 live=1/5 budget_left=9 refs=balsercamps/bridge-kaggle-balsercamps-1-20270115T080000
C all_lost_successor_backoff: FAIL started=0 pushes=0 expected>=1 gate_allowed=True gate_reason=no_live_cold_start | kaggle_decision account=balsercamps action=wait result=blocked reason=successor_backoff next_at=1800014400 live=0/5 budget_left=10
D budget_exhausted: PASS started=0 pushes=0 | kaggle_decision account=balsercamps action=wait result=blocked reason=budget_exhausted next_at=1800057600 live=0/5 budget_left=0
E push_failure_missing_token: PASS started=0 pushes=0 budget_left=9 | kaggle_decision account=balsercamps action=push result=failed reason=push_failed next_at=0 live=0/5 budget_left=9 last_error=push_failed:FileNotFoundError path=/tmp/kaggle-verify5-20261221/verify5-c21vuo86/token-smoke
F autostart_lease_file_propagation: FAIL action=launched lease_arg_present=False cmd=/usr/bin/python3 -u -m harness kaggle-lease run --interval 60
SUMMARY pass=4/6 SMOKE_RC=1
```

各场景含义：

| 场景 | 观察 | 解释 |
|---|---|---|
| A 冷启动（生产账号配置） | `pushes=1`，第二槽 `phase_pace` | 0→1 已放行，2→N 仍整形 |
| B 全 lost 且 `successor_next_at` 已到期 | `pushes=1` | 首台恢复 |
| C 全 lost、`successor_next_at` 在未来、预算 10 | `pushes=0`；同一时刻 `_stagger_gate` 本身返回 `no_live_cold_start` | 门放行，但门之前的退避预检把整轮跳过了 |
| D 预算耗尽 | `pushes=0`，`reason=budget_exhausted next_at=<下一 UTC 零点>` | 预期语义，不是新 bug |
| E token 文件缺失 | `pushes=0`，`budget_left=9`，`result=failed` | push 失败仍扣一次 starts（既有语义；7345 分支另修退避） |
| F autostart 自定义 lease 文件 | spawn 的命令不含该路径 | 看门狗与控制器可能盯不同文件 |

## 5. 首台 push 为何仍是 0 台

0→1 的整形门本身已经不是原因（A/B 均推出 1 台；C 里门也明确
`no_live_cold_start`）。可复现的 0 台原因只有三类：

1. **successor 退避预检早于整形门**（新发现，逻辑缺口）：
   - `_start_successors` 在取门之前就 `if now < successor_next_at: continue`
     （`harness/kaggle_lease.py:3723`）。
   - 这个 `successor_next_at` 会在 live>0 时被门挡后写回
     （`harness/kaggle_lease.py:3768-3772`）。
   - 同时 `_ensure_pool` 只要账号有任一 `successor_needed` 就整账号让路
     （`harness/kaggle_lease.py:3813-3815`）。
   - `_retire` 不清 `successor_next_at`（`harness/kaggle_lease.py:2253` 起）。
   - 结果：live=0、预算充足，仍可能整整一段退避窗口 0 台；决策行显示
     `reason=successor_backoff`。
2. **starts 预算耗尽**：`_pick_account` 预算 0 直接跳过
   （`harness/kaggle_lease.py:2560`），`_start_lease` 也在 build/push 前扣预算
   （`harness/kaggle_lease.py:2041`）。生产配置 10 starts/日、5 并发、12h 生命：
   仅维持 5 台就需要约 10 次/日，任何 successor 提前推或失败都会让预算成为
   约束。决策行显示 `reason=budget_exhausted`。
3. **push 失败**（token 路径、bootstrap 路径、CLI 认证等）：失败也扣预算，
   且 beta 上普通 successor 路径不累计 attempts/不退避（7345 已修，待合）。
   决策行显示 `result=failed reason=push_failed`。

现场判别只需 grep 一行：

```
kaggle_decision account=<slug> action=wait result=blocked reason=successor_backoff ...
kaggle_decision account=<slug> action=wait result=blocked reason=budget_exhausted ...
kaggle_decision account=<slug> action=push result=failed reason=push_failed ...
```

## 6. 新问题

### 6.1 [OPEN][P2] successor 退避预检挡住 0→1 首台

- 位置：`harness/kaggle_lease.py:3723`（预检）、`:3768-3772`（门挡后写回）、
  `:3813-3815`（`_ensure_pool` 让路）、`:2253`（`_retire` 不清 next_at）。
- 证据：C 场景 `pushes=0`，同刻 `_stagger_gate` 为 `allowed=True
  reason=no_live_cold_start`，决策行 `reason=successor_backoff next_at=1800014400
  live=0/5 budget_left=10`。
- 影响：全 lost 后可能多等一个退避/相位窗口才恢复首台；期间无 push。
- 本路未修（属 successor 语义，且 7345 刚改过同一区域，避免冲突/重做）。
  修复时需区分“整形等待”与“失败退避”，别把 7345 的失败退避重新打开。

### 6.2 [OPEN][P3] autostart 拉起控制器时不传 lease/state 路径

- 位置：`harness/kaggle_autostart.py:164-177` 对照
  `harness/keepalive.sh:211-217`、`docker/entrypoint.sh:16,31`、
  `harness/kaggle_lease.py:4478-4479`。
- 证据：F 场景 `action=launched lease_arg_present=False
  cmd=/usr/bin/python3 -u -m harness kaggle-lease run --interval 60`。
- 影响：仅当部署使用非默认 `KAGGLE_LEASE_FILE`/state 目录时，看门狗盯的文件与
  控制器写的文件不一致，可能反复回收控制器或下游读不到租约。默认路径无害。

### 6.3 [NOTE] 预算与并发是结构性约束

10 starts/日对 5 并发 × 12h 生命周期几乎没有余量；这不是代码 bug，但会放大上面
第 2 类 0 台。任何“多推一台/失败一次”都会挤占后续恢复预算。

## 7. 先失败验收

- 脚本：`reports/kaggle-verify5-20261221.py`
- 命令：`TMPDIR=/tmp/kaggle-verify5-20261221 python3 reports/kaggle-verify5-20261221.py`
- 当前结果：`SUMMARY pass=4/6 SMOKE_RC=1`，进程 `RC=1`。
- 失败项：
  - C：期望首台 push ≥1，实际 0（门本身已放行）。
  - F：期望 spawn 命令含自定义 lease 路径，实际不含。
- 通过项：A、B、D、E。修复 C/F 后同一脚本应转为 `SMOKE_RC=0`，可作为回归验收。

## 8. 回归测试

```
$ python3 -m pytest -q tests/test_kaggle_push_silence_20261220.py tests/test_kaggle_autostart.py tests/test_kaggle_successor_link.py
36 passed in 76.12s
$ python3 -m pytest -q tests/test_kaggle_lease.py
103 passed in 22.14s
```

## 9. 冒烟节与结算

- 修改模块：无 harness 代码修改；新增报告 + 冒烟脚本。
- 冒烟：
  - `harness/kaggle_lease.py`：真 `KaggleLeaseController.reconcile` + 真 CLI 子进程链（kaggle 桩），命令见 §4，`RC=1`（先失败验收，C 红）。
  - `harness/kaggle_autostart.py`：真 `run_once` + spawn 捕获（未真起进程），命令见 §4，F 红。
  - 未烧真实 starts：预算与状态均在临时目录，未调用真实 Kaggle API。
- 证据脱敏：输出只含临时路径、假账号 `balsercamps`、桩 kernel ref；无 token/secret 值。
- 推送边界：只推 `fix/kaggle-verify5-20261221`，不合 main/beta，不删任何分支。
- 远端头与 marker 在 push 后用 `git ls-remote` 复核（见 `lane_notify done` 的 commit 字段）。

`KAGGLE-VERIFY5-DONE`
