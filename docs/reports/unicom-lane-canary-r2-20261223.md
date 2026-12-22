# unicom lane canary r2: candidate set, aligned version, minimal gate (2026-12-23)

- Lane: `fix/unicom-lane-canary-r2-20261223`
- Marker: `UNICOM-LANE-CANARY-R2-DONE`
- Repo: `stickland1101/colab-lab`
- Isolated clone: `/work/colab-unicomr2-20261223-5f25`
  (unique suffix; session tmp `/tmp/lane-unicomr2-20261223-5f25`)
- Base: `origin/fix/unicom-true-canary-successor-20261223` `076c607`
  (itself based on `origin/main` `7fd7cee`)
- Code/checkpoint head: `3dbfa20` (`feat(unicom): candidate-set + version-alignment
  lane gate with fail-first evidence`)
- Status: code and tests pushed; this report is a follow-up commit. Only the fix
  branch is pushed. No production `backends.json` / `sched.json` / custom-agent
  spec was read or written, and the `-backend colab` pin was **not** flipped.

**Real-machine status: `UNKNOWN`.** This lease has no reachable unicom relay, no
`unicom-win` host, no production `~/.config/bridge` and no codeg binary. The
version-alignment smoke uses real loopback HTTP servers, not a Windows unicom
executor. `UNKNOWN != PASS`.

## Gate0

| Gate | Evidence | Verdict |
| --- | --- | --- |
| Lease host | `BRIDGE_CRED_LEASE=lease-cred-colab-lab-20261216`; `hostname` -> `6f82c4b397a9`; `workspace_info.control_host=hcss-ecs-47d5`, `remote_root=/work/colab-lab`, `remote_home=/tmp` | PASS |
| `/work/colab-lab` git repo | `git rev-parse --show-toplevel` -> `/work/colab-lab` | PASS |
| Remote via broker | `origin` -> `https://code.stickland.top/v1/cred/v1/git/git/github/stickland1101/colab-lab.git` | PASS |
| `insteadOf` rewrites | four entries: `https://github.com/`, `git@github.com:`, `https://cnb.cool/`, `git@cnb.cool:` -> broker | PASS |
| Disk | `df -h /work`: overlay 108G, 105G available (>= 20G) | PASS |
| Control-plane bridge | `bridge version` -> `bridge 4c29f40` | recorded; unicom executor version UNKNOWN |
| Isolation | own clone `/work/colab-unicomr2-20261223-5f25`; shared `/work/colab-lab` checkout not used for edits | PASS |
| Credentials | clone/push through the capability broker; no key/token read, echoed or committed | PASS |
| Shallow | clone is `--depth 1`; no `--unshallow`, `--no-filter` or `--find-object` full compare | recorded |

The hostname is a 12-hex container name. It is recorded, but **not** used as
sandbox proof by itself; the lease env, workspace mapping and broker remote are
the evidence.

## Candidate set and version alignment

`harness/unicom_lane_gate.py` builds the candidate set from the production
`backends.json` entries (list or map shape), then probes every candidate URL
with a real HTTP GET (64KiB cap, URL userinfo stripped):

- candidate names must be unique;
- exactly one unicom alias is allowed; a second alias is a hard FAIL;
- a read-only alias (`unicom-win` / `agent`) is reported UNKNOWN, never renamed;
- every reachable candidate must report a non-empty `bridge_version`;
- all reachable candidates must report the **same** `bridge_version`; a
  mismatch is FAIL, not a warning;
- `--expect-bridge-version` pins the aligned value explicitly; without it a
  single-candidate set is UNKNOWN because there is nothing to align against;
- the unicom relay must report `os=windows`, a unicom alias name, and, when
  reported, Windows absolute `child_home` / `pi_agent_dir`; POSIX paths are FAIL;
- an unreachable candidate is UNKNOWN, never treated as aligned.

This is the gap the predecessor `unicom_accept.py` leaves open: it judges
`/v1/health` as `200 + os=windows + ok != false`, but does not compare
`bridge_version`. The fail-first test proves exactly that: the old check returns
PASS while the new alignment returns FAIL for two relays reporting different
versions.

## Minimal gate

`--phase pre` (default) is the minimal gate before dispatching one canary lane.
GO requires all required checks to PASS:

- unambiguous unicom candidate set and unique names;
- aligned non-empty `bridge_version` across candidates;
- Windows unicom identity (`os`, alias name, Windows paths when reported);
- top-level `allowed_roots` exactly `C:\work` + `C:\Windows\Temp` and the
  resident/priority/session/exec/max-concurrent fields;
- token file `lstat` only (regular, `0600`, 1..8192 bytes; contents never read);
- no unicom alias in `routing.order`;
- probe spec: exactly one `-backend` unicom alias, no `-fallback`;
- pi-remote spec: still exactly one `-backend colab` (the gate does not
  authorize a pin flip);
- unicom `/v1/health` reachable, `200`, `os=windows`, `ok != false`.

`--phase post` adds the evidence check: a real `TRUE-CANARY-PASS` marker is
required and `fixture=1` / `--check-only` / `preflight-only` text is rejected.
Thus preflight can be GO while the real lane is still UNKNOWN.

Exit contract: `0` positive (`GO` in pre, `PASS` in post), `2` hard FAIL
(`NO-GO`), `3` UNKNOWN. FAIL beats UNKNOWN.

## What landed

Delta over the base (two new files):

- `harness/unicom_lane_gate.py`: read-only candidate-set/version gate, pre and
  post phases, tri-state verdict, JSON output, no token read, no production
  writes.
- `tests/test_unicom_lane_gate_20261223.py`: 19 unittest cases with real
  loopback `ThreadingHTTPServer`s, including the fail-first predecessor/version
  comparison, duplicate alias/name rejection, missing-version UNKNOWN, Linux
  and POSIX-path FAIL, pre-GO vs post-UNKNOWN separation, fixture-evidence
  rejection, URL redaction, and real CLI subprocess runs.

The base branch already carries the predecessor's `unicom_accept.py` and its
tests (751 lines). This lane is a chain branch: our own delta is the two code/test files above
plus this report; the predecessor is not re-claimed as this lane's work.

## Smoke

| Module | Exact command | Desensitized raw result |
| --- | --- | --- |
| `unicom_lane_gate` + `unicom_accept` | `python3 -m pytest -q tests/test_unicom_accept_20261223.py tests/test_unicom_lane_gate_20261223.py` | raw `rc=0`; `34 passed in 15.10s` |
| syntax | `python3 -m py_compile harness/unicom_lane_gate.py tests/test_unicom_lane_gate_20261223.py` | raw `rc=0` |
| fail-first | `python3 -m pytest -q tests/test_unicom_lane_gate_20261223.py -k predecessor_health_passes_but_version_gate_fails` | raw `rc=0`; `1 passed, 18 deselected` |
| real CLI + real loopback HTTP | `python3 -m pytest -q tests/test_unicom_lane_gate_20261223.py -k cli_go_with_real_http` | raw `rc=0`; `1 passed, 18 deselected`; subprocess CLI `rc=0`, JSON verdict `UNICOM-LANE-GATE-GO` |
| version mismatch | `python3 -m pytest -q tests/test_unicom_lane_gate_20261223.py -k version_mismatch_no_go` | raw `rc=0`; `1 passed, 18 deselected`; gate verdict `NO-GO` |
| CLI, no config | `python3 harness/unicom_lane_gate.py` | raw `rc=3`; `UNICOM-LANE-GATE-UNKNOWN phase=pre verdict=UNKNOWN ...` |
| CLI, real 8101 probe | `python3 harness/unicom_lane_gate.py --relay-health-url http://127.0.0.1:8101/v1/health --timeout-s 2` | raw `rc=3`; `relay.health UNKNOWN unreachable: URLError` |
| CLI, real 19024 probe | `python3 harness/unicom_lane_gate.py --relay-health-url http://127.0.0.1:19024/v1/health --timeout-s 2` | raw `rc=3`; `relay.health UNKNOWN unreachable: URLError` |
| listener check | `ss -ltn` filtered for 8101/19024/8068/8127 | `no-listeners-8101-19024-8068-8127` |

The loopback servers are real HTTP servers, but their `os=windows` /
`bridge_version` payloads are test inputs. They are **not** evidence of a real
Windows unicom executor, and the marker test only proves the evidence parser,
not a real canary.

## Registration face

| Face | This lane |
| --- | --- |
| registry | **none** - no backend, agent, provider or daemon is registered or changed. |
| env | **none** - no new env var; every knob is a CLI flag. `BRIDGE_TRACE_ID` is only read if already present. |
| dual-write | **none** - production paths are zero-write; only test temp dirs and the optional JSON stdout are written. |
| conflict | **none** - no lock, DB or shared state; duplicate aliases/names are reported FAIL, never resolved or renamed. |
| schema | **none owned here** - it consumes the existing bridge `backends.json` / `sched.json` / custom-agent spec shapes; the CLI JSON output is diagnostic only. |

Reason: this is a read-only acceptance gate plus tests, not a runtime data
plane.

## New issues

1. **No reachable unicom relay in this lease.** `ss -ltn` shows no listener on
   8101/19024/8068/8127, and both real probes return `URLError`. Impact: the
   real lane cannot start here; only the gate logic is provable. Suggestion:
   run this gate on the control plane with the real relay URL and
   `backends.json`.
2. **Version alignment is only as good as the relay's `bridge_version`.**
   Old executors omit the field, so the gate stays UNKNOWN forever. Impact:
   an old Windows executor is indistinguishable from a misaligned one.
   Suggestion: require the field, or read the executor receipt/DB row.
3. **Per-member identity is not exposed by a single `/v1/health`.** If several
   relay members (colab4/kaggle3/unicom1) share one relay URL, one health
   document may not show each member's version. Impact: cross-member
   misalignment can hide behind an aggregate health response. Suggestion:
   consume a relay-status/agents endpoint or probe each member URL separately.
4. **Exact-string version comparison is conservative.** A `v` prefix or build
   metadata difference is a FAIL, not a normalized match. Impact: possible
   false FAIL. Suggestion: share a version parser with bridge before treating
   versions as equal.

## Verdicts

| Item | Verdict |
| --- | --- |
| Gate0 (lease, repo, broker remote, `insteadOf`, disk, isolation) | **PASS** |
| Candidate-set logic (offline/loopback) | **PASS** |
| Version-alignment logic (offline/loopback) | **PASS** |
| Fail-first evidence (old health PASS vs new alignment FAIL) | **PASS** |
| Preflight CLI with real loopback HTTP | **PASS** (`GO`) |
| Postflight parser without evidence | **UNKNOWN** (correct: no real canary) |
| Real unicom relay reachable | **UNKNOWN** |
| Real unicom lane dispatch / transcript growth | **UNKNOWN** |
| Real-machine canary PASS | **UNKNOWN** |
| Overall | **UNKNOWN** (`UNKNOWN != PASS`) |

## Settlement

- Only `fix/unicom-lane-canary-r2-20261223` is pushed; `main`/`beta` untouched,
  no branch deleted, no anonymous GitHub access.
- The final head is pushed and self-checked with `git ls-remote origin
  refs/heads/fix/unicom-lane-canary-r2-20261223`; branch/commit/marker go into
  the `done` notification.
- Merge is required before this counts as complete; this is settled pending
  merge, not merged.
- Plan debts: real relay/backends on the control plane; per-member version
  source; shared version parser; merge of the chain branch.

`UNICOM-LANE-CANARY-R2-DONE`
