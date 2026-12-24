# Build toolchain bundle (S1)

## Bundle spec
`harness/toolchain.json` (and `toolchain.json`) pins go/crane/ko/node/pnpm versions
and the bundle sha256 (amd64/arm64). Bootstrap downloads the bundle directly from
the public release URL into `/opt/toolchain` and adds `/opt/toolchain/bin` to PATH.

## Degradation
- sha256 mismatch: bundle is rejected (not extracted); `BUILD_READY=false`,
  lease still registers with `build.ready=false`.
- download/extract failure: degraded, same as above.

## Build capability declaration
Registration payload includes `build={go,crane,ko,node,cpu,mem,disk_free,ready}`.
Old bridges ignore unknown fields (tolerant parsing).

## Isolation convention
- workspace: `/tmp/build-<sha>`
- env: `nice -n 10`, `GOMAXPROCS = cores-1`
- disk watermark check: `check_disk_watermark(path, min_free_bytes)`

## Cache
- `GOCACHE=/work/.cache/go-build`
- `GOMODCACHE=/work/.cache/go-mod`
- cross-lease cache: interface only (`CrossLeaseCache`), upload not implemented.
