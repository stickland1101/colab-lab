# Colab beta promote check · colab-lab · 2026-12-21

- Lane / 分支：`fix/colab-beta-promote-check-20261221`
- Marker：`COLAB-BETA-PROMOTE-CHECK-DONE`（仅最终结算提交写入；本文件当前为 CHECKPOINT）
- 性质：只读整提核；只推本支，不合 `beta`/`main`，不部署。

## 0. Gate0（正面核验）

| 检查 | 实测 | 结果 |
|---|---|---|
| hostname 非 `hcss-ecs-47d5` | `30c7d39f4e5e`（12-hex 不单独作为沙箱证明） | PASS |
| `/work` 存在且目标仓为 git 仓 | `/work/colab-lab` 存在；`git rev-parse --is-inside-work-tree` → `true` | PASS |
| remote 经 `insteadOf` 指向 broker | 4 条 rewrite：GitHub HTTPS/SSH、CNB HTTPS/SSH；`origin=https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git`；无匿名直连 github.com | PASS |
| 磁盘 | `df -h /work` → overlay 108G，可用 107G（2% used） | PASS |
| 凭据 | 全程 capability broker；日志/报告/提交不含任何凭据值 | PASS |

## 1. 基线（`ls-remote`，只读）

```text
$ git ls-remote origin refs/heads/beta refs/heads/main
f113a73fb19724f220e15481cc0b4558617a429e  refs/heads/beta
9af86124c9705bd07076aa38851394d3dedfccd3  refs/heads/main
```

- 待核 beta 头：`f113a73`
- 对照 main 头：`9af8612`
- 本地以 `git fetch --depth=100 origin beta` 取到 beta 历史（未使用 `--unshallow`/`--no-filter`/`--find-object`）。

## 2. beta 超前 / 独有清单（初步）

```text
$ git merge-base --is-ancestor 9af8612 origin/beta   # rc=0
$ git rev-list --count 9af8612..origin/beta          # 8
$ git rev-list --count origin/beta..9af8612          # 0
```

beta = main + 8 个提交，0 落后（无分叉）：

```text
f113a73 docs(reports): merge-colab-batch2-20261221 (MERGE-COLAB-BATCH2-DONE)
6187205 Merge fix/colab-supply-thin2-20261221 into beta (no-ff; merge-colab-batch2)
0fbc52d fix(rotation): unblock supply thin top-up and register relay policy before create
25ea8f3 chore(checkpoint): start colab supply thin2 lane
1a6b887 Merge branch 'fix/colab-replenish-stagger-minserving-20261221' into beta
c8dfd4b fix(rotation): 低于 min_serving 时错峰不挡补位
aa5e176 docs: finalize dedup inventory (DONE marker, verified counts)
c7191b9 docs: dedup inventory checkpoint (hypotheses + family quantification)
```

净 diff（`9af8612..f113a73`）：10 文件，+1625/−8；代码面仅 `harness/rotation.py`、`harness/rotation_controller.py`、`tests/test_rotation.py`，其余为新增测试/冒烟/报告。

## 3. 独立验收（已完成的实测）

在 `/tmp/verify-beta`（`git archive origin/beta` 解出，不写共享仓）执行：

```text
$ python3 -m pytest -q -p no:cacheprovider tests/test_rotation.py tests/test_rotation_controller.py tests/test_colab_supply_thin2_20261221.py
337 passed, 8 subtests passed in 5.52s
TARGET_RC=0
```

真实 key-path 冒烟（非 mock：真跑 `RotationController.tick()`、真 `mgr.create`、真写策略/状态、真调用 `supply_policy.evaluate_supply`）：

```text
$ PYTHONPATH=harness python3 tests/smoke_colab_supply_thin2_20261221.py
SMOKE_OK
SMOKE_RC=0
```

冒烟关键输出：`actions=["CreateLease"]`、`policy_seen_at_create={"colab-c": true}`、`pool_state.serviceable=2/min_serving=4/gap=2/stagger_bypass="below_min_serving"`、`primary_cooldown_until=0.0`、`shadow_outlet={"mode":"shadow","consumed":false,...}`。

### 3.1 shadow 出口（代码级）

`harness/supply_policy.py::evaluate_supply`：`enabled=False` 只写 shadow JSONL 并返回 `{"mode":"shadow","consumed":False}`，不调用 `BudgetGate.admit`/不扣预算、不建租约；`enabled=True` 才走 `admit(consume=True)` 返回 `consumed=True`。出口即 `enabled` 开关 + JSONL 可回放对比（`replay_compare`）。测试 `test_shadow_*` / `test_live_mode_consumes_global_budget` 覆盖。

### 3.2 部署形态 / entrypoint 真起

- `Dockerfile`：`ENTRYPOINT ["/usr/local/bin/entrypoint"]`，`CMD ["admin", "--host", "0.0.0.0", "--port", "8790"]`，`HEALTHCHECK` 打 `/api/session`；entrypoint 在 git 中为 `100755`。
- `docker/entrypoint.sh`：`bash -n` rc=0；`cd /app` 后 `exec python3 -m harness "$@"`，默认参数与 CMD 一致。
- 真起验证：临时把 `/app` 指向解出的 beta 树，设置隔离 `HOME`/state 与一次性本地口令后，执行 `docker/entrypoint.sh admin --host 127.0.0.1 --port 18790`；`curl -fsS http://127.0.0.1:18790/api/session` 返回 `{"authenticated": false, "configured": true}`（rc=0），随后主动 kill（退出 143），并已删除 `/app` 链接。
- 未构建镜像（本沙箱无 docker）：镜像层只能按 Dockerfile 静态核对，标注为限制而非 PASS。

### 3.3 回滚点

- `9af8612`（main 头，beta 的祖先）：`9af8612..beta` = 8 个提交。
- `1a6b887`（本批合入前的 beta 头，beta 的祖先）：`1a6b887..beta` = 4 个提交。
- `6187205`（本批 no-ff 合并提交，beta 的祖先）。
- 三个点均可达；部署回滚可用前一镜像 tag 或回退到 `9af8612`/`1a6b887`，状态文件（vault/租约）不随代码回滚删除。

## 4. 待续项

- [ ] 整树门：beta 全量 pytest 仍在跑（15:49 启动；慢测在约 92% 处长时间 CPU/IO，未死锁；最终失败清单与 main 基线对比后落定）
- [ ] 最终 GO/HOLD 判定 + keeper 催部署清单

状态：**CHECKPOINT / IN-PROGRESS**（尚未 DONE）。
