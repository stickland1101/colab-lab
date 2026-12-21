# COLAB-7496 部署前置复核与 canary（checkpoint）

- Lane：`fix/colab-7496-deploy-prep2-20261221`
- Marker：`COLAB-7496-DEPLOY-PREP2-DONE`
- 仓库：`stickland1101/colab-lab`
- 隔离 clone：`/tmp/lane-7496b-1933/colab-lab`（仅推本分支；未部署）
- 基线：`main=9af86124c9705bd07076aa38851394d3dedfccd3`、`beta=1a6b887d2c50af8bf39800a87bc9176b0a876fae`

## Gate0（已通过，继续）

- hostname `e1a1f574e39e`（≠ 控制面 `hcss-ecs-47d5`）
- `/work/colab-lab` 存在且为 git 仓
- GitHub HTTPS/SSH insteadOf 重写至 `code.stickland.top` broker
- `df -h /work /tmp`：107G avail

## 初步差异（待完善）

- `merge-base(main,beta)=main`，`rev-list --left-right --count main...beta = 0 4`（main 是 beta 祖先，快进无冲突）。
- beta 独有 4 commits（7496 修复 `c8dfd4b`、merge `1a6b887`、dedup 文档 2 条）；`main..beta` 5 files。
- 仅 `harness/rotation.py`、`tests/test_rotation.py`、`tests/smoke_replenish_stagger_minserving_20261221.py` 为运行/验证面；其余 2 个为报告。

checkpoint：先推分支保活，后续补完整清单、canary 脚本与真跑 dry 证据。
