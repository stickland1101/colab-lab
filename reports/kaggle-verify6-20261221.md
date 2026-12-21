# Kaggle verify6：0→1、autostart lease 路径、successor push 退避（2026-12-21）

- 任务支线：`fix/kaggle-verify6-20261221`
- 基线：`origin/beta` = `bbf7189`（verify4 已合 beta）
- 代码 head（本报告提交前）：`b8ff14e`
- 标记：`KAGGLE-VERIFY6-DONE`
- 合并目标：仅 `beta`；本 lane 未合并，也未动 `main`。
- 结论：三项均已接线并有回归/冒烟证据；发现并修复一个组合缺口（0→1 例外会把刚写回的 push 失败退避吃掉，同 tick 二次 push）。

## 0. Gate0 与隔离

```
$ hostname
b3ea2f69ff8f
$ test -d /work && echo "/work present"
/work present
$ df -h /work | tail -1
overlay         108G  1.7G  107G   2% /
```

- 主机名不是 `hcss-ecs-47d5`，但 `/work` 存在且可写，按 Gate0 的 `/work` 分支通过；没有只凭 12-hex 主机名放行。
- `workspace_info`：`control_host=hcss-ecs-47d5`，`remote_root=/work/colab-lab`，`path_map={"/home/collin":"/work","/data":"/work/data/"}`。
- 隔离目录：`/work/colab-lab-kaggle-verify6-010240-25571`（唯一后缀）；会话临时目录：`/tmp/lane-KAGGLE-VERIFY6-DONE`。
- 隔离克隆走 broker：`insteadOf` 已把 `https://github.com/` 改写到 `https://code.stickland.top/v1/cred/v1/git/git/github/`，并有 `credential.helper=!cred-git-helper`；未匿名克隆私仓。
- 中途会话迁移丢过工作区；从已推送 checkpoint `65cfcf5` 重新克隆继续，未重做已验证内容。

## 1. 验证项与证据

| 项 | 代码证据 | 回归/冒烟 |
| --- | --- | --- |
| `successor_next_at` 不挡 0→1 | `_ensure_pool`：live=0 时不再因 pending successor 整账号让路 | `test_ensure_pool_starts_first_lease_despite_pending_successor_backoff` PASS；冒烟 A `cold_start_started=1` |
| autostart 传 lease/state 路径 | `controller_command` 显式拼 `--lease-file`/`--state-dir`；`run_once` 传入 `lease_path`/`state_dir_path` | `test_missing_controller_with_stale_lease_alerts_and_launches` PASS；冒烟 C `lease_arg_passed=True` |
| successor push 退避已接线 | `_start_successors` 的 `new is None` 分支累加 `successor_attempts`、写 `successor_next_at`/`successor_backoff_s` | `test_successor_push_failure_counts_attempt_and_sets_backoff` PASS；冒烟 B `push_fail_attempts=1 backoff_s=30 window_pushes=0` |

### 1.1 组合缺口（本 lane 修复）

verify5-fix2 的 0→1 例外与 successor push 退避组合后：`_start_successors` 刚 push 失败并写回
`successor_next_at`，同一 tick 的 `_ensure_pool` 又因 live=0 再 push 一次，退避失效并重复扣
starts 预算。修复前回归实测 `assert 4 == 3`（预算被多扣）。现在 `_ensure_pool` 仅在
`successor_attempts>0 且 now<successor_next_at` 时尊重退避；`attempts=0` 的相位门等待仍不挡
0→1。修复后同 tick 只 push 一次，窗口内不 push、不扣预算。

## 2. 冒烟（真控制器 + 真 CLI 子进程；仅 kaggle 可执行为桩）

- 修改模块：`harness/kaggle_lease.py`、`harness/kaggle_autostart.py`
- 模块脚本：`reports/kaggle-verify6-20261221.py`
- 精确命令：

```
cd /work/colab-lab-kaggle-verify6-010240-25571
TMPDIR=/tmp/lane-KAGGLE-VERIFY6-DONE python3 reports/kaggle-verify6-20261221.py
```

- 结果原文：

```
KAGGLE_VERIFY6 cold_start_started=1 push_fail_attempts=1 backoff_s=30 same_tick_pushes=1 window_pushes=0 autostart_action=launched lease_arg_passed=True
SMOKE RC=0
```

`RC=0`。A/B 走真 `KaggleLeaseController.reconcile` + 真 `CliKaggleApi` 子进程；C 走真
`kaggle_autostart.run_once` → `controller_command` → spawn 捕获（仅 spawn 桩）。

补充：`reports/kaggle-successor-push-backoff-20261221.py` 同命令方式运行，`RC=0`：

```
SUCCESSOR_PUSH_BACKOFF attempts=1 backoff_s=30 next_in_s=30 pushes_after_fail=2 window_pushes=0 retry_started=1 successor_live=1
SMOKE RC=0
```

## 3. 回归

```
$ cd /work/colab-lab-kaggle-verify6-010240-25571
$ TMPDIR=/tmp/lane-KAGGLE-VERIFY6-DONE python3 -m pytest -q \
    tests/test_kaggle_lease.py tests/test_kaggle_autostart.py tests/test_kaggle_successor_link.py
137 passed in 75.26s
```

## 4. relay kaggle agent count

**UNKNOWN**（不猜）。可达性证据：

- `~/.local/state/bridge/relay-status.json` 不存在（无可读的 relay 快照）。
- `ss -ltn` 没有 relay 端口监听（无 18881/8780/19001）。
- `curl http://127.0.0.1:{18881,8780,19001}/v1/agents` 与 `/v1/health` 均为连接拒绝。
- `127.0.0.1:8080` 的 `/v1/agents`、`/v1/health` 返回空响应，不是 relay 口径，不能据此计数。

## 5. 新问题

无。

## 6. 结算

- 分支：`fix/kaggle-verify6-20261221`；代码 head `b8ff14e`（本报告随后提交）。
- 合并目标：`beta` only；未自行合并，未触碰 `main`。
- 标记：`KAGGLE-VERIFY6-DONE`
