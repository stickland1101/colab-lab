# Kaggle verify7（2026-12-21）

- 分支：`fix/kaggle-verify7-20261221`；marker：`KAGGLE-VERIFY7-DONE`；repo=colab-lab。
- 基线：`origin/beta = 40e5d3953a4981cabcc53e96cd9b5e014f0909f8`（verify6 已合入）。
- 隔离目录：`/work/colab-kaggle7-0933`；会话临时目录：`/tmp/lane-0933-kaggle7`。
- 范围：复核 verify6 的三项结论（0→1 不被挡、push 失败退避、autostart 传 lease/state）；Kaggle 台数与 relay agents 对账；只读、只推本分支。

## 0. Gate0 与隔离

| 条件 | 实际值 | 结论 |
| --- | --- | --- |
| 落租约宿主 | `hostname` = `bc0f764fe060`（12 位 hex） | 不单独当证据 |
| `/work/colab-lab` 是 git 仓 | `pwd=/work/colab-lab`，git 仓 | 通过 |
| remote 经 insteadOf 指向 broker | origin=`https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；insteadOf 覆盖 `https://github.com/`、`git@github.com:`、`cnb.cool` | 通过 |
| df >= 20G | `df -h /work` → overlay 108G，101G+ avail | 通过 |

`https://github.com/` 私仓没有匿名直连：用 broker URL 隔离 clone。凭据未写入日志/报告。

> 本会话两次因网关错误迁移，`/work/colab-kaggle7-0933` 两次丢失后重建；下面的证据全部在最终重建的目录上重跑，最终文件树为准。

## 1. 复核 verify6（beta 40e5d39）

- `git log`：`40e5d39` docs verify6 → `b8ff14e` fix successor push backoff → `65cfcf5` fix lease/state paths + 0→1。三项修复都在 beta。
- 复跑 verify6 冒烟（隔离 TMPDIR）：
  `KAGGLE_VERIFY6 cold_start_started=1 push_fail_attempts=1 backoff_s=30 same_tick_pushes=1 window_pushes=0 autostart_action=launched lease_arg_passed=True`
  `SMOKE RC=0`

| verify6 结论 | 代码位置 | 本次复核 |
| --- | --- | --- |
| A. `successor_next_at` 不挡 0→1 | `harness/kaggle_lease.py:3837-3855`（`push_backoff_accounts` 只收 `attempts>0` 且未过期） | 通过（`cold_start_started=1`） |
| B. push 失败退避不被 0→1 例外吃掉 | `harness/kaggle_lease.py:3786-3790`（写回 attempts/next_at/backoff） | 通过（`push_fail_attempts=1 backoff_s=30 same_tick_pushes=1 window_pushes=0`） |
| C. autostart 传 `--lease-file`/`--state-dir` | `harness/kaggle_autostart.py:164-184` | 通过（见 §2，真子进程 `/proc/<pid>/cmdline`） |

## 2. verify7 冒烟（真 CLI 入口）

- 模块：`harness/kaggle_lease.py`（`python3 -m harness kaggle-lease … tick`）+ `harness/kaggle_autostart.py`（`python3 -m harness kaggle-autostart …`）。
- 只桩最外层 `kaggle` 可执行文件；claim 用 CLI 自带的 `LocalClaimIssuer`（不触网）。
- 脚本：`reports/kaggle-verify7-20261221.py`。
- 确切命令：

```
cd /work/colab-kaggle7-0933 && TMPDIR=/tmp/lane-0933-kaggle7 timeout 400 python3 reports/kaggle-verify7-20261221.py
```

- 结果原文（已脱敏；临时路径/假 token 不打印）：

```
KAGGLE_VERIFY7 cli_round_rc=0 cold_start_started=1 push_fail_attempts=1 backoff_s=30 same_tick_pushes=1 window_pushes=0 autostart_action=launched lease_arg_passed=True state_arg_passed=True child_reaped=True
SMOKE RC=0
```

`RC=0`（shell）。A/B 走真 CLI tick 并读状态文件与 starts 预算文件；C 走真 autostart CLI，拉起控制器子进程后从 `/proc/<pid>/cmdline` 核对两个参数，再回收整个进程组（`child_reaped=True`）。

## 3. 回归与修改

```
cd /work/colab-kaggle7-0933 && TMPDIR=/tmp/lane-0933-kaggle7 timeout 400 python3 -m pytest -q \
  tests/test_kaggle_lease.py tests/test_kaggle_autostart.py tests/test_kaggle_successor_link.py
139 passed in 141.99s (0:02:21)
```

- `harness/kaggle_slot_backends.py:181` `dynamic_ports()`：多账号时共享已分配端口集合。原实现每个 slug 都从 19024 重新起算，两个账号的 slot>=5 会撞端口。当前只有一个 Kaggle 账号启用、并发 5，不可达；按“小缺口直接修”修掉。
- `tests/test_kaggle_lease.py`：新增 `test_kaggle_slot_count_reconciles_with_relay_templates`（账号槽位 ↔ 模板 ↔ 合并端口表 ↔ agents 名单）、`test_dynamic_slot_ports_do_not_collide_across_accounts`。
- `reports/kaggle-verify7-20261221.py`：本报告冒烟脚本。

## 4. Kaggle 台数与 relay agents 对账

静态对账（仓库内可确定的部分）：

| 项 | 值 | 来源 |
| --- | --- | --- |
| 启用账号 / 并发槽位 | `balsercamps`，`max_concurrent=5` | `harness/kaggle-accounts.json` |
| Kaggle relay 模板 | 5 份：`kaggle-balsercamps`、`-2`…`-5` | `harness/relay-backends/kaggle-*.json` |
| backend 端口 | 19018、19020、19021、19022、19023 | 同上 `listen.backend` |
| relay 组 | 单一 `18882` | 同上 `listen.relay` |
| agents 名单 | 每份 `["pi"]` | 同上 `agents` |
| sessions 容量 | 每份 `max=2` | 同上 `sessions.max` |
| 理论上限 | 5 个 agent 名 / 10 个 session | 5×1 / 5×2 |

对账结论：5 个台位 ↔ 5 份模板，名字/端口一一对应且互不重复，同属一个 relay 组。relay agents 的**上限**是 5（每个 live 槽位一个唯一注册名）；Kaggle 侧仍 QUEUED 的 kernel 不会注册，因此现网 agents 只会 ≤ 5，不能拿 5 当“当前在线数”。每个 agent 允许 2 个 session，10 是会话容量，不是台数。

现网 agents 实数：**UNKNOWN**（本沙箱拿不到）。证据：

- `relay-status.json` 在 `/tmp` 与 `/root` 的 `.local/state/bridge`、`.config/bridge` 均缺失；本机无 relay 进程。
- `127.0.0.1:{18882,18881,19018}/v1/agents` → HTTP `000`（连接拒绝）。
- `https://code.stickland.top/v1/agents` → `404`（nginx/1.30.8）。另一 lane 的 canonical 配置里该路径应 `proxy_pass 127.0.0.1:18880`，说明现网路由与 canonical 不一致，但这不是本分支能改的。
- `https://colab.uglycat.cc/v1/agents` → `401 {"error": "未登录", "error_code": "unauthenticated"}`。

影响：静态口径已对平；现网 agents 数需要一台持有 `relay-status.json`（或能访问 relay）的宿主做一次只读实捞。建议拆后续 lane，不在本分支猜数。

## 5. 新问题

- 无新增代码缺陷。
- [ENV][拆分] relay agents 现网实捞不可达（现象/证据/影响见 §4）。建议后续 lane：在 relay 宿主只读 `relay-status.json` 与 `/v1/agents`，按 backend 名对账，不写生产状态。
- [FIXED] 多账号动态端口重复分配（潜在、当前不可达）：本分支已修并加单测。

## 6. 结算

- verify6 三项在 beta `40e5d39` 上仍成立；verify7 用真 CLI 入口重跑通过（§2）。
- 静态台数/agent 对账完成；现网 agents 实数不可得，按大缺口拆分（§4）。
- 本分支只含上述小修、测试、冒烟与报告；未改生产配置，未推 main/beta。
- 结论：**已结算待合**（合并后才算完成）。
