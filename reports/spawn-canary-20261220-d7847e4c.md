# Spawn canary 20261220-d7847e4c

- hostname: 7510cb211245
- workdir: /work/colab-lab-canary-12201352-62179
- df /work: overlay 108G, used 1.6G, avail 107G (2%)
- remote (redacted): https://code.stickland.top/<redacted>/stickland1101/colab-lab.git
- HEAD at clone: d1fe1e090bff83540d22a0e8b74f3a7de00e20c5

## Gate0

- /work present; /work/colab-lab is a git work tree
- insteadOf routes github.com/git@github.com to code.stickland.top (broker)
- hostname is not hcss-ecs-47d5 -> continue

## Smoke (real clone + push + ls-remote)

- `git clone --depth 1 <broker-url> <dir>` -> rc=0
- push and ls-remote rc recorded in the lane settlement; branch `fix/spawn-canary-20261220-d7847e4c`

Marker: SPAWN-CANARY-d7847e4c-DONE
