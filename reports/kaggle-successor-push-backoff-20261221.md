# Kaggle 普通 successor push 失败退避修复（2026-12-21）

- 任务支线：`fix/kaggle-successor-push-backoff-20261221`
- 基线：`origin/beta` = `bbf7189`（verify4 已合 beta）
- 标记：`KAGGLE-SUCCESSOR-PUSH-BACKOFF-DONE`
- 结论：普通 successor 的 `_start_lease` 返回 None（push 失败/预算竞态）时，现在与 lead successor、无号可接路径同口径累计 `successor_attempts` 并设置指数退避；退避窗口内不再每个 tick 烧一次 starts 预算。

## 0. Gate0 与隔离

```
$ hostname
27695ebde1f6
$ test -d /work && echo "/work present"
/work present
$ df -h /work | tail -1
overlay         108G  2.6G  106G   3% /
```

- 主机名不是 `hcss-ecs-47d5`，但 `/work` 存在且可写，按 Gate0 的 `/work` 分支通过；没有只凭 12-hex 主机名放行。
- `workspace_info`：`control_host=hcss-ecs-47d5`，`local_root=/home/collin/colab-lab`，`remote_root=/work/colab-lab`。
- 隔离目录：`/work/colab-lab-fix-kaggle-successor-push-backoff-20261221`（本分支唯一后缀，未用共享 checkout）。
- 会话临时目录：`/tmp/kaggle-successor-push-backoff-20261221`（冒烟/测试 `TMPDIR` 指向此处）。
- 复制配方：从租约已 provision 的 `/work/colab-lab` 复制；`insteadOf` github/cnb 改写与 `credential.helper=!cred-git-helper` 已存在；`git fetch origin beta` 成功，未匿名克隆私仓，未直连 github 认证重试。

## 1. 失败测试复现（修复前）

新增回归：`tests/test_kaggle_lease.py::test_successor_push_failure_counts_attempt_and_sets_backoff`。

```
$ python3 -m pytest -q tests/test_kaggle_lease.py::test_successor_push_failure_counts_attempt_and_sets_backoff
F
...
>       assert dead["successor_attempts"] == 1
E       assert 0 == 1

[kaggle-lease ...] push_failed account=balsercamps err=RuntimeError
[kaggle-lease ...] kaggle_decision account=balsercamps action=push result=failed reason=push_failed next_at=0 live=0/1 budget_left=8 last_error=push_failed:RuntimeError
1 failed in 0.96s
```

即：push 失败已扣 starts 预算（9→8），但 `successor_attempts=0`、`successor_next_at=0`，下一轮会立刻重试。

## 2. 最小修复

`harness/kaggle_lease.py` `_start_successors`：`new is None` 分支写回
`successor_attempts += 1`、`successor_next_at = now + _successor_delay(attempts)`、
`successor_backoff_s`，并记录 `successor_push_failed` 日志；成功分支语义不变。

## 3. 冒烟（修改模块：harness/kaggle_lease.py）

- 模块：`reports/kaggle-successor-push-backoff-20261221.py`
- 方式：真跑 `KaggleLeaseController.reconcile` + 真 `CliKaggleApi` 子进程调用链；仅最外层 `kaggle` 可执行文件为桩（`SMOKE_CLI_MODE=fail` 时拒绝 push）。
- 精确命令：

```
cd /work/colab-lab-fix-kaggle-successor-push-backoff-20261221
TMPDIR=/tmp/kaggle-successor-push-backoff-20261221 \
  python3 reports/kaggle-successor-push-backoff-20261221.py
```

- 结果原文（脱敏，无凭据值）：

```
[kaggle-lease 22:50:02] retired id=smoke-user/bridge-kaggle-balsercamps-1-20270115T080000 reason=queue_timeout lost=True
SUCCESSOR_PUSH_BACKOFF attempts=1 backoff_s=30 next_in_s=30 pushes_after_fail=2 window_pushes=0 retry_started=1 successor_live=1
SMOKE RC=0
```

`RC=0`。

## 4. 回归

```
$ python3 -m pytest -q tests/test_kaggle_lease.py tests/test_kaggle_successor_link.py
119 passed in 60.32s
```

## 5. 新问题

无。

## 6. 结算

- 修复：普通 successor push 失败累计 attempts + 指数退避，退避窗口内不重复烧预算。
- 冒烟：真控制器 + 真 CLI 子进程链（kaggle 桩）通过，`RC=0`。
- 标记：`KAGGLE-SUCCESSOR-PUSH-BACKOFF-DONE`
