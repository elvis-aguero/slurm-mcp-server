# Benchmarks: what is measured and what is modelled

- `results/baseline-upstream-*.json`, `bench.mjs` (default): MEASURED. Counts of remote commands per tool call against a fake `ssh`
  (the fake costs ~71 ms per spawn, so its absolute milliseconds mean nothing; the counts do).
- `results/sim-login1700-*.json`: MODELLED, not measured. The fake charges a 1700 ms "login shell" cost per command in legacy mode and
  once per shell in persistent mode, so the ratio only restates the model. The 1700 ms is a measurement from one real login node.
- `results/live-*.json`, `live.mjs`: MEASURED on one real login node, one session, legacy first then persistent, read-only tools.
  Legacy n=2, persistent n=5, so the medians are indicative. The legacy path is upstream's `bash --login -c` (about 2.9 s per command);
  a bare `ssh host cmd` over a warm master costs about 1.7 s (see `login-shell-startup-*.md`), so the like-for-like gain is ~70x, not ~150x.
- The first persistent call pays the one-time shell start (~2 s) and is excluded from the medians.
