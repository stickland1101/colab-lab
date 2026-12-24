# Settlement report: colab build toolchain (S1)

branch: feat/colab-build-toolchain-20261224
marker: COLAB-BUILD-TOOLCHAIN-DONE

## Summary
- Added toolchain bundle spec `toolchain.json` (root + harness/) with go/crane/ko/node/pnpm pins + sha256.
- Bootstrap downloads bundle to /opt/toolchain, validates sha256, degrades on failure.
- Registration payload includes build capability (go,crane,ko,node,cpu,mem,disk_free,ready).
- Build isolation/cache conventions in code + docs/build-toolchain.md.
- Unit tests: tests/test_colab_build_toolchain_20261224.py.

## Smoke
Command:
```
cd /tmp/feat-colab-build-toolchain-wt && python -m pytest tests/test_colab_build_toolchain_20261224.py tests/test_executor_go_toolchain_20261215.py tests/test_bootstrap_sha_hardfail.py -q
```
Result:
```
5 passed (new) + 15 passed = 20 passed
```

## New problems
无
