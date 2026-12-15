# gitcred capability 读取 lane.env 续租值（2026-12-14）

标记：`COLAB-GITCRED-ENVFILE-DONE`
lane 分支：`fix/colab-gitcred-envfile-20261214`
基线：`beta/main` = `259b5110568aa817f4b0261dec88ea927597b499`

## 1. 问题

`harness/gitcred_capability.collect()` 原先只读 colab-lab 进程的
`os.environ` 七值。生产上七值由控制面 `cred-lease watch` 续期写入 0600
`lane.env`；进程 env 是启动时静态注入，续期后不会更新，导致 capability
过期后 fail-closed。`harness/acp_env.py` 重渲染 `acp-remote.env` 时又会覆盖
手写的静态 dispatch 开关。

## 2. 改动

### 2.1 `collect()`：缺值时 fresh 读 lane.env

- 进程 env 七值齐全：行为逐字节不变，不读任何文件。
- 缺任一七值：每次调用都重新读取文件，不用缓存；合并时**进程 env 非空值优先**。
- 路径顺序：
  1. `BRIDGE_CRED_LEASE_ENV_FILE`（显式路径，优先）；
  2. `/home/colab/.local/state/bridge/cred-broker/lane.env`；
  3. `/home/collin/.local/state/bridge/cred-broker/lane.env`。
- 只解析七键：`BRIDGE_CRED_URL`、`BRIDGE_CRED_TOKEN`、`BRIDGE_CRED_EXPIRES`、
  `BRIDGE_CRED_MAX_EXPIRES`、`BRIDGE_CRED_ID`、`BRIDGE_CRED_LANE`、
  `BRIDGE_CRED_LEASE`。支持 cred-lease 的裸 `KEY=VALUE`，忽略注释/未知键。
- 文件不存在、不可读或读后仍缺键：抛 `CapabilityUnavailable`
  （`git_credentials_capability_missing`），错误只含键名、路径与异常类型，
  **绝不回退 PAT，错误/日志不含任何值**。

### 2.2 `acp_env.py`：透传静态 dispatch 开关

渲染时从源环境透传（源环境有值才写）：

`BRIDGE_CRED_DISPATCH`、`BRIDGE_CRED_DISPATCH_MODE`、
`BRIDGE_CRED_CAPABILITY_ONLY`、`BRIDGE_CRED_ADMIN_SOCKET`、
`BRIDGE_CRED_URL`、`BRIDGE_CRED_DECLARATION_FILE`、
`BRIDGE_CRED_LEASE_TOKEN_FILE`、`BRIDGE_CRED_LEASE_END`。

`BRIDGE_CRED_TOKEN` 无论来自源环境还是凭证 payload 都**不渲染**；租约 token
仍由 `cred-lease` 写独立的 0600 `lease.token`。原有凭证 payload 键渲染不变。

bridge 自更新与版本钉住（2026-12-15 补充）同样属于静态非秘密开关，一并透传：

- `BRIDGE_CRED_BRIDGE_URL`（必须是 http/https 且不含内嵌凭据）
- `BRIDGE_CRED_BRIDGE_SHA256`
- `BRIDGE_CRED_LANE_VERSION`（canonical；`BRIDGE_CRED_REQUIRED_VERSION` 兼容旧名）

源环境里显式存在的空值会渲染为 `export KEY=''` 以清掉进程环境里的旧残留；
`render --clear-bridge-updater` 可显式写入这四个键的空值。lane bootstrap 会把
期望版本同时注入 serve 环境（`BRIDGE_CRED_LANE_VERSION` /
`BRIDGE_CRED_REQUIRED_VERSION`）并追加到 `BRIDGE_ENV_PASSTHROUGH`，启动前用
`bridge --version` 校验；不匹配立即报 `bridge_version_mismatch`，不落到
dispatch 阶段静默 exit 20。

## 3. 启用方式（无新开关）

继续用现有 capability 开关开启该路径：

```bash
export COLAB_LEASE_GITCRED_CAPABILITY=1
# 可选：显式指定 watch 写出的 0600 文件；否则自动尝试两个租约宿主默认路径
export BRIDGE_CRED_LEASE_ENV_FILE=/home/collin/.local/state/bridge/cred-broker/lane.env
```

程序化构造等价于 `LeaseConfig(gitcred_capability=True)`。capability 关闭时
仍走原 staged PAT 路径，`collect()` 不会被调用。

acp-remote.env 重渲染：

```bash
# 静态 dispatch 开关放在源环境（例如由部署环境/既有 env 提供）
export BRIDGE_CRED_DISPATCH=on
export BRIDGE_CRED_DISPATCH_MODE=lease
export BRIDGE_CRED_CAPABILITY_ONLY=on
export BRIDGE_CRED_ADMIN_SOCKET=/home/collin/.local/state/bridge/cred-broker/admin.sock
export BRIDGE_CRED_URL=https://code.stickland.top/v1/cred
export BRIDGE_CRED_DECLARATION_FILE=/home/collin/.config/bridge/lease-dispatch.json
export BRIDGE_CRED_LEASE_TOKEN_FILE=/home/collin/.local/state/bridge/cred-broker/lease.token
export BRIDGE_CRED_LEASE_END=on
python3 harness/acp_env.py render --entry bridge/acp-remote
```

输出仍是 0600；`grep BRIDGE_CRED_TOKEN ~/.config/bridge/acp-remote.env` 应为空。

## 4. 回测

隔离克隆 `/work/colab-gitcred-envfile-20261214`（基线 `259b511`）。

| 套件 | 结果 |
|---|---|
| `tests/test_gitcred_capability.py`（+8 新增 env 文件用例） | 30 passed |
| `tests/test_acp_env.py`（+3 新增透传/无 token 用例） | 8 passed |
| 相关套件（gitcred、acp_env、executor_lease、bootstrap_credstage、bootstrap_sha_hardfail、plug_provider_bootstrap、rotation_controller） | **449 passed, 23 subtests passed** |
| 新增失败 | **0** |

新增用例覆盖：显式 lane.env 补齐七值；续租重写文件后下一次 `collect()` 立即
读到新 token；进程 env 齐全时不读文件且优先；部分进程 env 覆盖文件；默认两个
宿主路径依次尝试；文件缺失/不可读 fail-closed；只解析七键；acp_env 八个静态
开关透传、源环境优先、源/payload 的 token 都不渲染。
