# Lane report: unicom canary next 1103 (2026-12-23)

- Lane: `fix/unicom-next-1103-20261223`
- Marker: `UNICOM-NEXT-1103-DONE`
- Repo: `colab-lab` (only this `fix/` branch pushed; never `main`/`beta`)
- Isolated checkout: `/tmp/lane-1103-08EQ4x/repo` (unique suffix, cloned through the
  credential broker; an earlier `/tmp/lane-1103-edsoQo` clone was lost in a
  session migration and rebuilt from the already-pushed checkpoint)
- Base: `origin/main` `0f0ff76`
- Checkpoint: `517c1ac` (`feat(unicom): read-only installed_version/isolation/pin
  checks`), pushed and `ls-remote` verified
- Real target `unicom-win`: **UNKNOWN / not reachable from this lease**. No PASS
  is claimed. The `-backend colab` pin was **not** flipped, and no production
  `backends.json` / `sched.json` / custom-agent spec / token was read or written.

**`UNKNOWN != PASS`.** This lane lands a read-only prerequisite checker plus this
report; it does not prove a real unicom machine works.

## Gate0 (positive checks, before any write)

```text
$ hostname
16256fe39410
$ ls -ld /work
drwxr-xr-x 11 root root 4096 Dec 23 02:58 /work
$ git -C /work/colab-lab rev-parse --show-toplevel
/work/colab-lab
$ git -C /work/colab-lab remote -v
origin  https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git (fetch)
origin  https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git (push)
$ git config --global --get-regexp 'url\..*\.insteadof'
url.https://code.stickland.top/v1/cred/v1/git/git/github/.insteadof https://github.com/
url.https://code.stickland.top/v1/cred/v1/git/git/github/.insteadof git@github.com:
url.https://code.stickland.top/v1/cred/v1/git/git/cnb/.insteadof https://cnb.cool/
url.https://code.stickland.top/v1/cred/v1/git/git/cnb/.insteadof git@cnb.cool:
$ df -h /work | tail -1
overlay  108G  1.7G  107G   2% /
```

Host is not the control plane `hcss-ecs-47d5`; `/work` is mounted, the broker
rewrite and `credential.helper` are present, and free disk is 107 GiB
(>= 20 GiB). **GATE0-OK.** The 12-hex hostname is a hint only, never sandbox
proof; the positive checks above are the evidence.

## Predecessor audit: 8232 `unicom-canary-next-1003`

The predecessor lane settled but its remote branch is missing. Reproduced
read-only (no branch created or deleted):

```text
$ git ls-remote origin refs/heads/beta refs/heads/main 'refs/heads/fix/unicom*'
0d2411550e838d966d232def6fac7e5651026601  refs/heads/beta
7e3e38205f5e976784cb7c8fa9a61e03bdbb0275  refs/heads/fix/unicom-canary-verify-r3-20261223
157fd992f45de42729b48d5c8a44ad65c5801faf  refs/heads/fix/unicom-lane-canary-r2-20261223
076c607bfb3928d826aba8bca174941f02aa991b  refs/heads/fix/unicom-true-canary-successor-20261223
0f0ff76476a23a1c5c912e9fe37801953314c798  refs/heads/main
$ git ls-remote origin 'refs/heads/fix/*next-1003*'
3fd70951456d02d590748a5ac8398997ee0985ad  refs/heads/fix/colab-beta-next-1003-20261223
```

- There is no `fix/unicom-canary-next-1003*` branch. The only `*next-1003*`
  branch is `fix/colab-beta-next-1003-20261223` (colab beta promote, not
  unicom).
- `beta` is `0d24115` (the keeper reference); `main` is `0f0ff76`.
  `beta..main` = 1 commit, `main..beta` = 2 commits (the 0918 promote report).
- Searched the surviving unicom branches (`beta`, r2, r3,
  true-canary-successor) for `unicom-canary-next`, `UNICOM-CANARY-NEXT` and
  `next-1003` in every unicom-named file: **no match**. `beta`'s unicom tree
  contains only the r3 files.

Conclusion: the 8232 payload is not recoverable from this lease. Per the task's
"verifiable payload **or** report branch" option, this branch carries the report
plus a checker extension; no payload is claimed to be recovered.

## Prerequisite audit: alignment / canary preconditions

| # | Prerequisite | What can be checked read-only | Result in this lease |
| --- | --- | --- | --- |
| 1 | `installed_version` | codeg `/api/acp_list_agents` returns `installed_version` (server memory, `internal/sched/customagents.go`); bridge `agent-status.json` records the remote adapter `exists/version` | **UNKNOWN** - no codeg binary/token/API, no `agent-status.json`, no production bridge state. Checker now marks null as UNKNOWN, mismatch as BLOCKED, aligned as PASS |
| 2 | `backends.json` isolation | exactly one unicom alias entry; top-level `allowed_roots` keyed by canonical `unicom`; entry-level roots rejected; unicom url/token/allowed_roots must be unique vs every other backend; no `unicom-win`/`agent` roots key; `sched.routing.order` must not contain a unicom alias | **UNKNOWN** - no production file. Fixture: clean config PASS; shared token with `colab` BLOCKED |
| 3 | `-backend colab` pin | `pi-remote` spec must have exactly one `-backend colab`, no `-fallback`; probe spec must have exactly one unicom alias, no `-fallback` | **UNKNOWN** - no production spec files. No unpin was attempted; the checker only detects drift |

Checker semantics were added to `harness/unicom_accept.py` (read-only, writes
nothing):

- `--codeg-agents` (JSON export of `acp_list_agents`):
  `pi-unicom-probe` / `pi-remote` must exist; `installed_version=null` is
  UNKNOWN with the UI-preflight/bypass note; a value mismatch against
  `--expect-installed-version` is BLOCKED; an aligned value is PASS.
- `--agent-status` (`~/.local/state/bridge/agent-status.json`): the unicom
  remote row must exist, `exists=true` and carry a version; probe failure is
  UNKNOWN, a missing adapter is BLOCKED.
- `backends.isolation`: shared `url`, shared `token_file`, alias roots key or
  shared `allowed_roots` are BLOCKED, never silently resolved.

## What the real lane canary still lacks

1. A reachable `unicom-win` host and relay `/v1/health` returning
   `200 + os=windows + ok != false`.
2. Production `backends.json`, `sched.json`, `unicom.token`, probe/remote
   custom-agent specs on the control plane (none exist in this lease).
3. A read-only codeg API path/token to read `installed_version` (or the nginx
   bypass verified in the browser); null stays UNKNOWN.
4. A real dispatch producing transcript and `serve.log` growth, with no
   forbidden pattern (fallback, colab backend mention, token leak).
5. The exe update path (`update-exe.mjs`) against the real `bridge.exe`:
   sha256 gate, stop/backup/replace/start, version readback, rollback.
6. A real `TRUE-CANARY-PASS` evidence file (fixture/check-only markers are
   rejected) and the bounded 30-minute observation.
7. Final `ls-remote` head self-check and a `lane_notify done` carrying
   branch+commit+marker - the step the missing 1003 branch failed to preserve.
8. Only after 1-7: unpin `-backend colab`. Until then the pin must stay.

## Smoke section

The modified module is `harness/unicom_accept.py`. It was really invoked as a
CLI against a fixture tree and a real loopback HTTP relay
(`ThreadingHTTPServer` on `127.0.0.1:19024`, started as a separate process and
killed afterwards). The relay is a loopback stub, **not** a Windows unicom host.

| # | Exact command | Raw rc | Key raw output |
| --- | --- | --- | --- |
| 1 | `python3 -m py_compile harness/unicom_accept.py tests/test_unicom_accept_20261223.py` | 0 | syntax OK |
| 2 | `python3 -m pytest -q tests/test_unicom_accept_20261223.py` | 0 | `23 passed` (supporting only, not the smoke) |
| 3 | `python3 harness/unicom_accept.py --backends .../backends.json --token-file .../unicom.token --sched .../sched.json --probe-spec .../probe.json --remote-spec .../remote.json --codeg-agents .../codeg-agents.json --agent-status .../agent-status.json --expect-installed-version 0.1.0 --nginx-site .../site.conf --relay-health-url http://127.0.0.1:19024/v1/health` | **3** | all config checks `PASS` (incl. `backends.isolation backend=unicom unique url/token/roots`, `spec.remote-pin backend=colab pin-intact`, `installed.codeg-* installed_version=0.1.0`, `installed.remote-adapter version=0.1.0 backend=unicom-win`, `relay.health http-200 os=windows ok!=false`); `UNICOM-ACCEPT UNKNOWN canary.evidence not-provided`; `UNICOM-ACCEPTANCE-UNKNOWN checks=canary.evidence real_canary=UNKNOWN` |
| 4 | same CLI with `--backends .../backends-shared-token.json` | **2** | `UNICOM-ACCEPT BLOCKED backends.isolation token-shared-with=colab`; `UNICOM-ACCEPTANCE-BLOCKED reasons=backends.isolation` |
| 5 | same CLI with `--codeg-agents .../codeg-agents-null.json` | **3** | `UNICOM-ACCEPT UNKNOWN installed.codeg-pi-unicom-probe installed_version=null (codeg server memory; UI preflight blocks; bypass=nginx/API)`; verdict `... real_canary=UNKNOWN` |
| 6 | `git ls-remote origin refs/heads/beta refs/heads/main 'refs/heads/fix/unicom*'` | 0 | five refs listed above; no unicom next-1003 |

No real unicom execution was possible; the smoke proves the checker's real CLI
path and verdicts, not a real-machine canary.

## Registration surface list

| Surface | Change | Reason |
| --- | --- | --- |
| registry | **none** | No backend/agent identity is added or changed; the checker only reads existing names |
| env | **none** | No environment variable or credential added; only optional CLI flags |
| dual-write surface | **none** | The checker writes nothing; smoke writes only `/tmp` fixtures |
| conflict surface | **none** | Conflicts (shared url/token/roots, alias entries) are reported BLOCKED, never resolved or renamed |
| schema | **none owned here** | Consumes the existing bridge `backends.json` / `sched.json` / spec / agent-status shapes without changing them |

## Full process

### Resources touched

- Created: `/tmp/lane-1103-08EQ4x/repo` (isolated broker clone), branch
  `fix/unicom-next-1103-20261223`, `harness/unicom_accept.py`,
  `tests/test_unicom_accept_20261223.py`, this report.
- Temp: `/tmp/lane-1103-08EQ4x/smoke` (fixture configs, loopback relay, logs);
  the relay process was killed after the run.
- Read-only: `/work/colab-lab` (Gate0), `/work/bridge` (canary/docs source
  reference), remote refs via `ls-remote`. No production unicom file, token,
  `backends.json`, `sched.json`, spec, or branch was modified or deleted.
- Git: only this `fix/` branch was pushed. No `main`/`beta` push, no branch
  deletion attempted.
- The session migrated once mid-lane; the `/tmp` clone was lost and rebuilt
  from the pushed checkpoint `517c1ac`. Nothing was re-pushed by force.

### What if missing / blocked

- Forbidden host `hcss-ecs-47d5` or missing `/work`: Gate0 blocks with zero
  writes and a blocked notify (not hit: `/work` present, broker remote verified).
- Missing `insteadOf`: add the GitHub->broker rewrite first, then clone in
  isolation (not hit: rewrite already injected).
- Direct `github.com` origin: refuse the clone (not hit).
- Missing real unicom state (host/config/token/evidence): report UNKNOWN, never
  PASS (hit: this lease has none).
- Disk below 20 GiB: refuse (not hit: 107 GiB free).

### Whole-tree gate

`timeout 600 python3 -m pytest -q tests` -> **rc=124** (timeout) at ~42% with
`F` marks; it is **not green and not claimed as PASS**. A first-failure probe,
`timeout 180 python3 -m pytest -q tests -x`, gives
`FAILED tests/test_colab_auth.py::GetCredentialsTest::test_expired_creds_refresh_and_store`
with `ModuleNotFoundError: No module named 'mcp_server_colab_exec'` (rc=1,
`1 failed, 316 passed, 1 skipped`) - a missing runtime dependency in this lease,
not this lane's diff. The applicable related tree gate is green:
`python3 -m pytest -q tests/test_unicom_accept_20261223.py tests/test_routing_shadow_20261223.py`
-> rc=0, `42 passed`.

## New issues

1. **8232 `unicom-canary-next-1003` payload is gone from the remote.** No
   `fix/unicom*next-1003*` branch, and no `UNICOM-CANARY-NEXT`/`next-1003`
   marker in beta or the surviving unicom branches. Impact: the predecessor's
   evidence cannot be audited or backfilled from this lease. Suggestion: keep
   settled lane branches (or a report artifact) until the successor verifies
   them; never delete the only copy.
2. **`installed_version` remains UNKNOWN without a codeg API read.** The value
   lives in codeg server memory; no codeg client/token exists in this lease.
   The checker can only consume a read-only export. Suggestion: run
   `acp_list_agents` on the control plane and pass the JSON to
   `harness/unicom_accept.py --codeg-agents`.
3. **Whole-tree gate is not green in this lease** (timeout rc=124; first
   failure is a missing `mcp_server_colab_exec` module). This is environmental
   and unrelated to the unicom checker, but it means the repository-wide gate
   is UNKNOWN here, not PASS.

UNICOM-NEXT-1103-DONE
