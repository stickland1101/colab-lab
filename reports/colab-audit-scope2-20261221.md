# COLAB-AUDIT-SCOPE2: capability scope / 他仓 ls-remote 403 定性 + 7496 replenish 部署前置核

- Marker：`COLAB-AUDIT-SCOPE2-DONE`
- Lane / 分支：`fix/colab-audit-scope2-20261221`
- 仓库：`stickland1101/colab-lab`
- Isolation：`/tmp/lane-scope2-2133/colab-lab`（独立 shallow clone）
- 性质：**纯审计报告 + 可复跑夹具/冒烟脚本**；未改运行时模块、未合并 `beta`/`main`、**未部署**、未重启服务、未改生产配置/状态
- 凭据：全程只经既有 capability broker（`insteadOf` + `cred-git-helper`）；报告/日志/测试只含键名、路径、`lane/lease/expires` 元数据与 token sha256 前 12 位指纹，**不含任何凭据值**

## 0. Gate0（全部通过）

| 检查项 | 实测证据 | 结果 |
|---|---|---|
| 非控制面宿主 | `hostname` = `37bf194d76df`（≠ 控制面 `hcss-ecs-47d5`） | PASS |
| `/work` 与目标仓 | `/work/colab-lab` 存在且为 git 仓；`/work/bridge`、`/work/newapi`、`/work/okx`、`/work/one-agent` 存在 | PASS |
| remote 改写 | `/tmp/.gitconfig` / `/root/.gitconfig`：`https://github.com/` 与 `git@github.com:` → `https://code.stickland.top/v1/cred/v1/git/git/github/`；`credential.helper=!cred-git-helper`；CNB 同理。`origin` 实为 broker URL | PASS |
| 磁盘 | `df -h /work /tmp`：overlay 108G，`Avail 105G`（4% used） | PASS |
| 隔离 clone | `/tmp/lane-scope2-2133/colab-lab` 从 `origin/main` shallow clone 后切出本分支；无 `--unshallow` / `--no-filter` / `--find-object` / 批量 blob 取回 | PASS |

继续前远端支头核验（`git ls-remote origin`，rc=0）：

```text
9af86124c9705bd07076aa38851394d3dedfccd3	refs/heads/main
1a6b887d2c50af8bf39800a87bc9176b0a876fae	refs/heads/beta
1f5604f099b79abc54317b5dbbc8ed1936c96b65	refs/heads/fix/colab-7496-deploy-prep2-20261221
```

- 目标分支 `refs/heads/fix/colab-audit-scope*` 不存在（无前序同支提交可续；从 `main=9af8612` 起本支）。
- 未找到本地 `7606` DS 记录文件；按任务描述与远端现状恢复。隔离 clone 分支基线 `main=9af8612`，未动共享 `/work/colab-lab`。

## 1. 发现 A：capability scope 与“他仓 ls-remote 403”定性

### 1.1 结论

**403 是 broker 侧 exact-repo 能力边界拒绝，不是缺凭据、不是 GitHub 匿名拒绝、也不是网络故障。**

- 每个七值 capability（`lane.env` / `lane-<repo>.env` / process env）只绑定**单一仓库**；对绑定仓 `git ls-remote` 走 broker 改写 + helper 返回 **rc=0**，对其余四仓返回 **rc=128**，stderr 精确为：
  `fatal: unable to access 'https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/<repo>.git/': The requested URL returned error: 403`
- 本站当前 cred-broker 文件覆盖：`lane-colab-lab.env` / `lane-newapi.env` / `lane-okx.env` / `lane-one-agent.env` 各自只授权本仓；generic `lane.env`（`lane-cred-prod` / `lease-cred-prod-20261214`）只授权 `bridge`。
- 现网目录**缺少 `lane-bridge.env`**；`bridge` 由 generic `lane.env` 兜底（该文件确实只放行 bridge，rc=0）。
- 探测中 `lane.env` 访问 bridge 曾出现一次瞬时 HTTP **522**（Cloudflare origin timeout），重试三次均 rc=0，不影响上述 exact-repo 定性；HTTP 403 判定均稳定复现。

### 1.2 凭据上下文与授权矩阵（真实 broker `git ls-remote`）

每个上下文用独立最小 env（仅 `PATH/HOME/GIT_CONFIG_GLOBAL/GIT_TERMINAL_PROMPT/LANG` + 该上下文七值）执行 `git ls-remote https://github.com/stickland1101/<repo>.git HEAD`：

| 上下文 | 指纹 | 授权仓（rc=0） | 其余四仓 |
|---|---|---|---|
| process env (`lease-cred-colab-lab-20261216`) | `15bb77bd3105` | `colab-lab` (`9af8612`) | 全部 rc=128 / HTTP 403 |
| `lane-colab-lab.env` | `7ffaeb70215e` | `colab-lab` (`9af8612`) | 全部 rc=128 / HTTP 403 |
| `lane-newapi.env` | `2037d504286c` | `newapi` (`c0b357a`) | 全部 rc=128 / HTTP 403 |
| `lane-okx.env` | `798821257379` | `okx` (`8a00167`) | 全部 rc=128 / HTTP 403 |
| `lane-one-agent.env` | `3471d11c0eb5` | `one-agent` (`3a8c244`) | 全部 rc=128 / HTTP 403 |
| `lane.env` | `8f6f36e0f5ea` | `bridge` (`53f7c50`) | 全部 rc=128 / HTTP 403 |

### 1.3 新发现：环境发现缺口会让 provisioning 的 bridge 仓 403

当前 lane shell 中：

- `/tmp/.colab-lab/cred-broker/` 下 5 个 `*.env` 存在且 0600；
- 但 **process env 没有 `BRIDGE_CRED_LEASE_ENV_FILE`**，容器内默认候选路径 `/home/colab/.local/state/...`、`/home/collin/.local/state/...` 也不存在（`/home/collin` 只有 `bridge -> /work/bridge`）；
- 因此 `workspace_provision._select_repo_capability_pairs()` 的真实调用结果对五仓全部回落 `source=process_env`（`fp=15bb77bd3105`，即 colab-lab-bound），而不是读取 per-repo 文件；
- 实跑真实 bridge 浅克隆：

```bash
cd /tmp/lane-scope2-2133/colab-lab
HOME=/tmp GIT_TERMINAL_PROMPT=0 timeout 90 python3 harness/workspace_provision.py \
  --work-root /tmp/lane-scope2-2133/real-scope \
  --state-path /tmp/lane-scope2-2133/real-scope/state.json \
  --repo bridge=https://github.com/stickland1101/bridge.git --timeout 60
```

进程 rc 原文 `REAL_BRIDGE_RC=0`（该 CLI 以证据字典返回 0，不因单仓失败改进程码），证据原文摘录：

```text
complete=false degraded=true status=failed reason=auth_or_403
error=...bridge.git/': The requested URL returned error: 403
capability.source=process_env action=none state=fresh
```

进一步显式设置 `BRIDGE_CRED_LEASE_ENV_FILE=/tmp/.colab-lab/cred-broker/lane.env` 后，`colab-lab/newapi/one-agent/okx` 正确选到各自 `repo_env`，但 `bridge` 因缺少 `lane-bridge.env` 仍回落 `_select_capability_pairs`；在本容器 process env（colab-lab-bound，`EXPIRES=14:43:30Z`）比 generic `lane.env`（bridge-bound，`EXPIRES=14:34:49Z`）更新，所以 bridge 仍选 `process_env`（指纹 `15bb77bd3105`）而非 bridge-bound 的 `lane.env`（`8f6f36e0f5ea`），仍会 403。

> 生产代码注释假设 process env / generic `lane.env` 都是 bridge-bound；本容器的 process env 是 colab-lab-bound，暴露了“缺 `lane-bridge.env` 时 generic 兜底会被更新仅过的他仓 process env 遮蔽”的边界。该问题属真实发现，纯审计 lane 不改运行时；列入债务 D1。

### 1.4 失败夹具与真跑冒烟（先夹具，后真冒烟）

1）失败/转绿夹具：`tests/test_colab_audit_scope2_20261221.py`

```bash
cd /tmp/lane-scope2-2133/colab-lab
python3 -m pytest tests/test_colab_audit_scope2_20261221.py -q
```

原文输出（`PYTEST_AUDIT_SCOPE2_RC=0`）：

```text
..                                                                       [100%]
2 passed in 0.16s
```

覆盖：
- `test_failure_fixture_single_exact_repo_403_degrades_not_green`：仅一份 colab-lab exact-repo capability 时，bridge/newapi/one-agent/okx 全部降级，`complete=false`、`degraded=true`、`reason=auth_or_403`、错误脱敏 ≤300 且无 token、无 `.git` 假绿；
- `test_five_repos_use_own_per_repo_env_including_okx`：五仓（含 okx）各写 `lane-<repo>.env`，即使 process env 的 `EXPIRES` 更晚，也必须按仓选 `repo_env`，五仓全部 `provisioned` 且 token 指纹逐仓匹配。

2）真实 broker 冒烟脚本：`tests/smoke_colab_audit_scope2_20261221.py`

```bash
cd /tmp/lane-scope2-2133/colab-lab
python3 tests/smoke_colab_audit_scope2_20261221.py \
  --cred-dir /tmp/.colab-lab/cred-broker
```

原文 rc 与摘要（完整矩阵见脚本输出；无 token 值）：

```text
REAL_SMOKE_SCRIPT_RC=0
MISSING_PER_REPO_ENV=['bridge']
== selection under current process env ==
SELECT repo=bridge source=process_env env_file=- fp=15bb77bd3105
SELECT repo=colab-lab source=process_env env_file=- fp=15bb77bd3105
SELECT repo=newapi source=process_env env_file=- fp=15bb77bd3105
SELECT repo=one-agent source=process_env env_file=- fp=15bb77bd3105
SELECT repo=okx source=process_env env_file=- fp=15bb77bd3105
== real git ls-remote matrix (broker rewrite) ==
CTX name=process_env ... expected_repo=colab-lab
  repo=colab-lab rc=0 class=OK ...; 其余四仓 rc=128 class=DENIED403
CTX name=lane-colab-lab.env ... expected_repo=colab-lab
  repo=colab-lab rc=0; 其余四仓 rc=128 / 403
CTX name=lane-newapi.env ... expected_repo=newapi
  repo=newapi rc=0; 其余四仓 rc=128 / 403
CTX name=lane-okx.env ... expected_repo=okx
  repo=okx rc=0; 其余四仓 rc=128 / 403
CTX name=lane-one-agent.env ... expected_repo=one-agent
  repo=one-agent rc=0; 其余四仓 rc=128 / 403
CTX name=lane.env ... expected_repo=bridge
  repo=bridge rc=0; 其余四仓 rc=128 / 403
REAL_SMOKE_OK
```

> 冒烟脚本对 5xx（如瞬时 522）最多重试 3 次，对 401/403 不重试不掩盖；所有 30 次探测均符合 exact-repo 契约。

## 2. 发现 B：7496 replenish 部署前置核验

### 2.1 代码/分支前置（独立复核，不信任前序报告）

- 远端 `beta=1a6b887d2c50af8bf39800a87bc9176b0a876fae`；`fix/colab-7496-deploy-prep2-20261221=1f5604f099b79abc54317b5dbbc8ed1936c96b65`（前序 canary/prep 分支仍存在，未合 beta/main）。
- `git merge-base --is-ancestor c8dfd4b11b9823bb6c591beb2b363fd9891fa249 refs/remotes/origin/beta` → rc=0，**7496 修复提交已在 beta**。
- `git merge-base origin/main origin/beta` = `9af86124c9705bd07076aa38851394d3dedfccd3`；`git rev-list --left-right --count main...beta` = **`0 4`**，main 是 beta 祖先，无冲突可快进。
- `git diff --numstat main beta`：`harness/rotation.py 18/5`、`reports/dedup-inventory-20261221.md 295/0`、`reports/replenish-stagger-minserving-20261221.md 160/0`、`tests/smoke_replenish_stagger_minserving_20261221.py 146/0`、`tests/test_rotation.py 112/3`；运行时改动仅 `harness/rotation.py`。
- 部署触发链缺口确认：`docs/EXECUTOR.md` 明载 `.github/workflows/docker.yml` **仅 push `main` / `v*` 构建**；beta 尚未进 main，因此当前不会自动产生包含 7496 的发布镜像（需 keeper 推进/合并发布 ref，本 lane 不做）。

### 2.2 beta 7496 真跑（隔离 beta worktree `1a6b887`）

```bash
cd /tmp/lane-scope2-2133/beta-verify   # HEAD=1a6b887d2c50af8bf39800a87bc9176b0a876fae
python3 tests/smoke_replenish_stagger_minserving_20261221.py
echo "SMOKE_7496_BETA_RC=$?"
python3 -m pytest tests/test_rotation.py -q
echo "PYTEST_ROTATION_RC=$?"
```

原文：

```text
SMOKE_OK
{"2of4_pool_state": {"gap": 2, "max_serving": 8, "min_serving": 4, "serviceable": 2, "stagger_bypass": "below_min_serving", "stagger_bypass_detail": "serviceable 2 < min_serving 4（缺口 2），错峰等待 438s 不挡补位", "stagger_wait_s": 438.0, "top_up": "warm", "top_up_blocked": null, ...}, "2of4_reason": "healthy, remaining=20000s + min_serving unmet 2/4（缺口 2）, warm 创建中，错峰放行（低于 min_serving 先补缺口）", ...}
SMOKE_7496_BETA_RC=0
........................................................................ [ 63%]
.........................................                        [100%]
113 passed, 8 subtests passed in 0.70s
PYTEST_ROTATION_RC=0
```

### 2.3 7496 canary / 部署验收前置真跑（隔离 worktree `1f5604f`）

```bash
cd /tmp/lane-scope2-2133/colab-7496   # HEAD=1f5604f099b79abc54317b5dbbc8ed1936c96b65
TMPDIR=/tmp/lane-scope2-2133 python3 tests/smoke_replenish_canary_20261221.py
echo "CANARY_SMOKE_RC=$?"
TMPDIR=/tmp/lane-scope2-2133 python3 -m pytest tests/test_replenish_canary_20261221.py -q
echo "CANARY_PYTEST_RC=$?"
python3 -m harness replenish-canary --dry-run --json
echo "CANARY_DRY_RUN_RC=$?"
```

原文要点：

```text
## dry-run missing sources -> UNKNOWN ... RC=3 EXPECT=3
## live short-window real files -> PASS ... RC=0 EXPECT=0
## replay 30min all >=4 -> PASS ... RC=0 EXPECT=0
## replay latest relay=3 -> FAIL ... RC=1 EXPECT=1
## replay latest unknown -> UNKNOWN ... RC=3 EXPECT=3
SMOKE_OK
CANARY_SMOKE_RC=0
.............                                                            [100%]
13 passed in 0.52s
CANARY_PYTEST_RC=0
{"active_threshold": 4, "latest": {"active": null, ... "reason": "provider-status 文件缺失：/tmp/.local/state/colab-lab/provider-status/colab.json；relay-status 缺失/非法/过期（>180s）：/tmp/.local/state/bridge/relay-status.json", ... "relay": null, ... "verdict": "UNKNOWN", ...}}
CANARY_DRY_RUN_RC=3
```

生产观测路径本机实测全部 `MISSING`：

```text
MISSING /home/colab/.local/state/colab-lab/provider-status/colab.json
MISSING /home/colab/.local/state/bridge/relay-status.json
MISSING /home/collin/.local/state/colab-lab/provider-status/colab.json
MISSING /home/collin/.local/state/bridge/relay-status.json
MISSING /work/.local/state/bridge/relay-status.json
```

### 2.4 7496 部署前置结论

| 前置项 | 状态 | 证据 |
|---|---|---|
| 7496 修复在 beta | **PASS** | `beta=1a6b887` 含 `c8dfd4b`，祖先检查 rc=0 |
| 无冲突可快进 | **PASS** | `main...beta = 0 4`，merge-base=main |
| 7496 smoke/回归真跑 | **PASS** | smoke `SMOKE_7496_BETA_RC=0`；rotation `113 passed, 8 subtests passed` |
| canary 存在且真跑 | **PASS（仅分支）** | `1f5604f` smoke rc=0、pytest 13 passed；**未合入 beta/main** |
| 生产 30min 验收 | **UNKNOWN（非 PASS）** | 缺实时两份状态文件，canary dry-run rc=3；`active>=4 && relay>=4` 连续 1800s 未测到 |
| 发布触发 | **未满足** | fix 在 beta，但 CI 仅 push `main`/`v*` 构建；需 keeper 推进发布 ref |
| 容器挂载/单控制器/实际路径 | **UNKNOWN** | 本 lane 非控制面宿主机，未见运行中容器/挂载；须部署 keeper 上线前核对 |

## 3. 新发现（new findings）

1. **403 精确归类**：broker 对 exact-repo capability 的非授权仓返回 HTTP 403（git rc=128），与凭据缺失、GitHub 权限、网络故障无关；矩阵 6 上下文 × 5 仓全部符合单一授权仓契约。
2. **`lane-bridge.env` 缺失 + `BRIDGE_CRED_LEASE_ENV_FILE` 未注入本 lane shell**：本容器中默认候选路径不存在，`workspace_provision` 对五仓全部回落 colab-lab-bound process env；真实 bridge 浅克隆返回 `status=failed reason=auth_or_403`（HTTP 403）。即使显式设置 `BRIDGE_CRED_LEASE_ENV_FILE`，bridge 仍因缺 `lane-bridge.env` 且 process env 更新而选到 colab-lab 令牌，继续 403。需要 mint `lane-bridge.env` 和/或修正 fallback 优先级并确保 bootstrap 注入环境变量。
3. **7496 部署前置仍有三项未闭环**：`beta` 未进 `main`（CI 不构建）、canary 只在 `fix/colab-7496-deploy-prep2-20261221` 未进发布物、生产 30min canary 验收 `UNKNOWN`（缺实时状态文件，dry-run rc=3）。因此 7496 不能因 beta smoke 通过就宣称已部署/已验收。

## 4. 全流程节（触及资源 / 缺失处理 / 债务入 PLAN）

### 4.1 触及资源

| 资源 | 动作 | 若不存在/失败时的处理 |
|---|---|---|
| 共享 `/work/colab-lab`、`/work/bridge` 等 | 只读 Gate0/脏树对照，未修改、未推送 | 缺失则 Gate0 BLOCKED，零写停止；本 lane 存在 |
| 隔离 clone `/tmp/lane-scope2-2133/colab-lab` | 从 `origin/main` shallow clone、切本分支、写测试/脚本/报告、仅推本分支 | 缺失则重建隔离 clone；clone/fetch 失败先查 `insteadOf` + 凭据；若仍失败则 blocked 零写 |
| 独立 worktree `beta-verify` / `colab-7496` | detached 对应远端 ref，只读跑真 smoke/pytest | 缺失则 `git worktree add`；不可写则另做隔离 clone，不动共享 `/work/colab-lab` |
| `/tmp/.colab-lab/cred-broker/*.env` | 只读解析键名/元数据/指纹；不复制值、不写日志/提交 | 文件缺失/不可读则记录 `MISSING_PER_REPO_ENV`，不回退 PAT、不匿名直连 github；403 保持诚实失败 |
| `/tmp/lane-scope2-2133/real-scope*`、`/tmp/lane-scope2-2133/*.out` | 保存真实 bridge 探针/冒烟原始输出（已脱敏） | 目录不存在则 `mktemp -d` 或回退 `$BRIDGE_SESSION_TMP` |
| 本分支仓库文件 | 仅新增 `tests/test_colab_audit_scope2_20261221.py`、`tests/smoke_colab_audit_scope2_20261221.py`、`reports/colab-audit-scope2-20261221.md`；未改 runtime 模块 | 文件缺失可重生成；不改无关 docs/PLAN、不动 beta/main |
| 远端 broker | 仅 push `fix/colab-audit-scope2-20261221`；push 后 `ls-remote` 自检 head≠基线且独有提交>0 | push 失败查 helper/insteadOf/瞬时 5xx 重试；仍失败 blocked；禁止推其他分支或合并 |
| 生产状态/容器/服务/镜像 | **零写入、零重启、零部署** | 本 lane 不触碰；由部署 keeper 按 7496 清单执行 |

### 4.2 债务（交回总控 PLAN；本仓无通用 PLAN 文件，未改无关 `docs/PLAN-2026-11-21-upload-scheduling.md`）

- [ ] **D1 capability 覆盖缺口**：为 bridge mint/落盘 `lane-bridge.env`（或保证 bootstrap 必然注入 `BRIDGE_CRED_LEASE_ENV_FILE`），并评估缺 per-repo env 时 generic `lane.env` 与 process env 的优先级，补红先回归（process env 为 colab-lab-bound 且比 `lane.env` 新时 bridge 不得 403）。当前真实 bridge provisioning 探针失败 `auth_or_403`。
- [ ] **D2 7496 发布推进**：由 keeper 将含 `beta@1a6b887`/`c8dfd4b` 的 ref 推入发布链路（合 main 或指定 release ref），重建并滚动重启唯一 admin/rotation 容器，记录镜像 digest/回滚目标。
- [ ] **D3 canary 合入发布物**：把 `1f5604f` 的 `harness/replenish_canary.py`（及 `harness/__main__.py` 注册）带入发布 ref；否则发布物内无 `python3 -m harness replenish-canary`。
- [ ] **D4 生产 30min 验收**：部署后在控制面真跑 canary（`window=1800s`），留存 rc、样本 JSONL；必须 `active>=4` 且 `relay>=4` 连续 30min 且 rc=0 才关闭 7496；当前 **UNKNOWN**。
- [ ] **D5 挂载/路径/单实例核对**：上线前确认 `~/.local/state/bridge:ro`、`~/.config/bridge`、`~/.local/state/colab-lab` 挂载，`BRIDGE_RELAY_STATUS`/`COLAB_LAB_PROVIDER_STATUS_DIR` 与实际一致，且仅一个 rotation controller。
- [ ] **D6 文档边界对齐**：`docs/PROVISIONING-4REPO-20261217.md` 仍写“capability 仅覆盖 colab-lab”；实测当前已有 colab-lab/newapi/okx/one-agent 四份 per-repo env + generic bridge-bound `lane.env`，后续应更新能力边界与 `lane-bridge.env` 缺口说明。

## 5. 未部署/凭据声明

- 全程未读取/输出/复制任何凭据值；仅使用既有 broker rewrite + `cred-git-helper`，日志/报告/提交仅含键名、路径、时间戳、仓名、rc 与 12 位 sha256 指纹。
- **本 lane 未合并 `beta`/`main`、未部署、未重启服务、未改生产配置/状态、未删分支**；只推本分支。
