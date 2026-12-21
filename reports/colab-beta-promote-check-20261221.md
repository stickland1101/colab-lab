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

## 3. 待续项（本 checkpoint 之后完成）

- [ ] 整树门：beta 树上全量 pytest，并与 main 基线失败集合对比
- [ ] 部署形态：Dockerfile ENTRYPOINT/CMD、`docker/entrypoint.sh` 真起、admin 健康出口
- [ ] shadow 出口：`supply_policy.evaluate_supply` shadow 模式 `consumed=false` 不消费
- [ ] 回滚点：候选 `9af8612`（main）/ `1a6b887`（前一 beta），核对可达与差异
- [ ] 最终 GO/HOLD 判定 + keeper 催部署清单

状态：**CHECKPOINT / IN-PROGRESS**（尚未 DONE）。
