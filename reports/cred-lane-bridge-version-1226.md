# cred lane bridge version / updater env fix (2026-12-15)

Lane: `fix/cred-lane-bridge-version-20261215`  
Marker: `CRED-LANE-BRIDGE-VERSION-1226-DONE`  
Base: colab-lab `beta` @ `21f5519d9b7a1f794b799894e0009cf115808e73`  
Code commit: `dc209f48cc74b729bd3c20029e17be5ca321dfa6`

## Scope / boundaries honored

- Fixed only the **owning repo** (colab-lab); bridge repo was inspected read-only and not changed.
- No production capability switch was turned on; `BRIDGE_CRED_DISPATCH`,
  `BRIDGE_CRED_CAPABILITY_ONLY`, `COLAB_LEASE_GITCRED_CAPABILITY` stay untouched/default-off.
- No credential values were read, printed, or modified; no deploy, restart, merge, or branch
  deletion was performed. Canary v10/v11 was not re-run here (owned by 5157).
- Work only under `/work/cred-lane-bridge-version-1226/`; temp files only under
  `/tmp/lane-cred-lane-bridge-version-1226/`; shallow explicit-refspec fetches only.

## Gate0 (PASS, positive checks)

- Host `b2563c1df2d6` (lease executor host, not `hcss-ecs-47d5`); `/work` exists; `df` avail
  ~106.6 GiB (>= 20G); isolated dir and temp dir created.
- Credentials available through the installed capability helper
  (`credential.helper=!cred-git-helper`); no credential value inspected.
- Live `git ls-remote` before work:
  - bridge `beta` = `6e3c366013fb35ae85cf3a8b534da1e691c54e2f`
  - bridge `fix/cred-derive-live-debug-20261215` = `bb78d9a78ec9c584add3a79127673635ccfa1544`
  - colab-lab `beta` = `21f5519d9b7a1f794b799894e0009cf115808e73`
  All agree with the briefing and 5113 diagnosis report.

## Owning-repo determination: **colab-lab**

Lease bootstrap, bridge binary acquisition, lane env rendering/injection, and lane-side
credential refresh orchestration live in colab-lab:

- `harness/colab_templates.py`: bootstrap template owns `ensure_bridge()` (download/cached binary
  + sha256 check + `ensure_bridge_cred_shims()`), `start_bridge()` env construction, and
  `BRIDGE_URL`/`BRIDGE_SHA` injection into the lane.
- `harness/executor_lease.py`: `LeaseConfig` carries `bridge_url` / `bridge_sha256` /
  `bridge_install_path` / `bridge_version`, renders bootstrap, owns
  `_prime_gitcred_capability_for_refresh`, refresh drift detection, and post-refresh health
  verification.
- `harness/acp_env.py`: renders control-plane `acp-remote.env` static non-secret dispatch/updater
  keys (with `BRIDGE_CRED_TOKEN` forbidden).
- `harness/admin_app.py`: detects expected lease bridge version for leases.
- `harness/gitcred_capability.py`: emits lane refresh/repair script and capability health report.

Read-only bridge cross-check confirmed bridge is the **consumer** side:

- `cmd/acp-remote/cred_refresh.go:127-155` spawns `refreshScript`, probes
  `"$bp" cred refresh-lane -h`, fails `bridge_subcommand_missing` (exit 20) when stale binary lacks
  the subcommand and no updater URL is present; dispatch returns before derive
  (`cmd/acp-remote/main.go:2653-2666`).
- Bridge cannot supply its own updater URL/sha/expected version; it needs them injected by the
  owning bootstrap/refresh plane.
- Read-only observation: bridge env map emits `BRIDGE_CRED_LANE_VERSION`
  (`cmd/acp-remote/cred_dispatch.go:59`, `cred_refresh.go:189-195`) while `refreshScript` reads
  `BRIDGE_CRED_REQUIRED_VERSION` (`cred_refresh.go:132`). The colab-lab fix therefore emits and
  passes through both the canonical name and the legacy/compat alias; no bridge repo change is made.

## Root-cause chain

1. With `BRIDGE_CRED_DISPATCH` / `BRIDGE_CRED_CAPABILITY_ONLY=on`, `acp-remote` refreshes at
   dispatch time (`bridge cmd/acp-remote/cred_refresh.go:73`) before derive.
2. The lane's `/usr/local/bin/bridge` was stale `3ea885d`, predating `4f78908` (`cred
   refresh-lane`), and `BRIDGE_CRED_BRIDGE_URL` was unset.
3. `refreshScript` probe failed → `fail bridge_subcommand_missing` exit 20
   (`cred_refresh.go:139-140`); `main.go:2656-2662` returned 1 before
   `issueDispatchCredential` (`main.go:2674`), so the broker never saw a derive event and canary
   v10 was BLOCKED (5113 report).
4. Owning-repo gap: colab-lab never emitted `BRIDGE_CRED_BRIDGE_URL` /
   `BRIDGE_CRED_BRIDGE_SHA256` / `BRIDGE_CRED_LANE_VERSION`, and `acp_env.py`
   `STATIC_DISPATCH_KEYS` omitted them so re-renders dropped them. Lane bootstrap also had no
   expected-version stamp/check, so a stale binary produced only the late exit 20.

## Fix implemented (colab-lab)

Changed files (7 files, 534 insertions(+), 24 deletions(-) including the new test file):

- `harness/acp_env.py`
  - Added `BRIDGE_UPDATER_KEYS` (`BRIDGE_CRED_BRIDGE_URL`, `BRIDGE_CRED_BRIDGE_SHA256`,
    `BRIDGE_CRED_LANE_VERSION`, `BRIDGE_CRED_REQUIRED_VERSION`) to `STATIC_DISPATCH_KEYS`.
  - Explicitly-present empty values render as `export KEY=''` (clears stale process env);
    canonical `BRIDGE_CRED_LANE_VERSION` falls back to legacy `BRIDGE_CRED_REQUIRED_VERSION`.
  - `_check_env_value` rejects `BRIDGE_CRED_BRIDGE_URL` unless it is http/https with a hostname and
    no embedded username/password.
  - `render --clear-bridge-updater` explicitly writes all four keys empty.
  - `FORBIDDEN_RENDER_KEYS` still excludes `BRIDGE_CRED_TOKEN` from rendered files.
- `harness/colab_templates.py`
  - Added static `BRIDGE_VERSION = ""` template literal (default render bytes unchanged when no
    expected version is configured) and `bridge_version()` probe (`bridge --version`, safe output).
  - `ensure_bridge()` now fails immediately with
    `__BRIDGE_VERSION_MISMATCH__ bridge_version_mismatch expected=... actual=... path=...`
    when an expected version is set and the binary differs, before cred shims / dispatch.
  - `start_bridge()` injects/clears the four updater keys and merges
    `BRIDGE_CRED_LANE_VERSION` + `BRIDGE_CRED_REQUIRED_VERSION` into `BRIDGE_ENV_PASSTHROUGH`
    (required because bridge `buildEnvHome` only forwards `extra` or passthrough names to serve
    children); removes host-inherited residue when version is unset.
- `harness/executor_lease.py`
  - Added single-source `_expected_bridge_version(cfg)` precedence:
    `BRIDGE_CRED_LANE_VERSION` → `BRIDGE_CRED_REQUIRED_VERSION` → `cfg.bridge_version`.
  - `build_bootstrap` patches the static `BRIDGE_VERSION = ""` line to the expected version only
    when non-empty (keeps default bootstrap render byte-compatible).
  - `_capability_health_drift(doc, expected_version)` now detects lane bridge version drift
    (`version_mismatch:<actual>-><expected>`) and feeds both drift and post-refresh
    `health_not_capable_after_refresh:` fail-closed paths.
- `harness/gitcred_capability.py`
  - Refresh report now computes `bridge_version` after `ensure_bridge()` and fails closed with
    `bridge_update_failed` or `bridge_version_mismatch:<actual>-><expected>` **before** installing
    shims / `cred install`, instead of proceeding with a mismatched binary.
- `harness/admin_app.py`
  - `_detect_required_bridge_version` now delegates to `lease._expected_bridge_version(None)` so
    admin and lease share canonical→legacy→binary precedence.
- `docs/gitcred-envfile-20261214.md`
  - Documented updater/version keys, URL validation, explicit-empty clearing and
    `--clear-bridge-updater`, bootstrap version injection/passthrough, and fail-fast
    `bridge_version_mismatch`.
- `tests/test_cred_lane_bridge_version_20261215.py` (new, 12 tests)
  - Covers updater key render + `BRIDGE_CRED_TOKEN` exclusion, empty clearing and legacy alias,
    `file://`/credentialed/non-URL rejection, CLI clear flag, bootstrap version rendering and env
    override, expected-version precedence/admin detection, health drift marker, bootstrap stale
    binary rejection before shims (and pass path), start_bridge updater env/passthrough
    inject/clear, and refresh script mismatch rejection before `cred install`.

## Targeted tests

- New file only: `tests/test_cred_lane_bridge_version_20261215.py` → **12 passed**.
- Targeted regression suite after final edits:

```text
python3 -m pytest -q \
  tests/test_cred_lane_bridge_version_20261215.py \
  tests/test_acp_env.py \
  tests/test_cred_existing_lease_refresh_20261215.py \
  tests/test_lease_bridge_refresh_20261215.py \
  tests/test_colab_cred_helper_install_20261215.py \
  tests/test_bootstrap_credstage.py \
  tests/test_bootstrap_sha_hardfail.py \
  tests/test_gitcred_capability.py \
  tests/test_executor_lease.py \
  tests/test_admin_lease_routes.py
```

Result: **313 passed, 23 subtests passed** (49.10s), 0 failed.
Also re-ran `tests/test_cred_lane_bridge_version_20261215.py tests/test_acp_env.py` after the final
URL-parser hardening: **20 passed**.

## Branch-head ls-remote verification

Code commit pushed to `refs/heads/fix/cred-lane-bridge-version-20261215`:

```text
$ git ls-remote origin refs/heads/fix/cred-lane-bridge-version-20261215
dc209f48cc74b729bd3c20029e17be5ca321dfa6	refs/heads/fix/cred-lane-bridge-version-20261215
```

The report-only commit is layered on top of this verified code commit; final branch head is
re-checked by live `git ls-remote` after pushing the report.

## Canary re-run prerequisite checklist (for 5157; not run here)

- [ ] Control-plane env source provides `BRIDGE_CRED_BRIDGE_URL` (http/https, no embedded creds)
      and `BRIDGE_CRED_BRIDGE_SHA256` pointing at the intended bridge build, plus
      `BRIDGE_CRED_LANE_VERSION` = `6e3c366` (or legacy alias); if intentionally unused, render
      explicit empty values (`acp_env.py render --clear-bridge-updater`) so stale values are cleared.
- [ ] Re-render `acp-remote.env` with updated `acp_env.py` and confirm the four updater/version keys
      are present (empty or non-empty) and `BRIDGE_CRED_TOKEN` is absent.
- [ ] Fresh/regenerated lane bootstrap has `BRIDGE_VERSION = '6e3c366'` and serve env includes both
      version keys + `BRIDGE_ENV_PASSTHROUGH`; existing lanes must be re-bootstrapped/restarted by
      the normal deployment process (this lane did not restart anything).
- [ ] Lane `/usr/local/bin/bridge --version` equals `6e3c366`; stale binary now produces explicit
      `bridge_version_mismatch` / `__BRIDGE_VERSION_MISMATCH__` instead of silent dispatch exit 20.
- [ ] Capability switches remain default-off; any temporary canary enablement is performed only by
      the canary owner per its approved procedure, with credential values never read/echoed.
- [ ] Re-run canary v10/v11 (owned by 5157): verify `cred-refresh` audit `code=0`, then broker derive
      event, then dispatch credential acceptance.
