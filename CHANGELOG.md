# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## Unreleased

### Added
- `ssh_exec` runs in the persistent shell by default (it used to take the login-shell path, which joined newlines and printed the login profile); `login: true` selects the login shell for a command that needs `module` or profile functions.
- `ssh_exec` takes `cwd` (absolute): the command starts there. In the default persistent shell it takes quotes, heredocs and several lines (only the length cap applies; `HPC_EXEC_MAX`, default 500, up to 100000, sets it); the pattern guard applies to `HPC_SHELL=legacy` only.
- `ssh_read_file` takes `offset` and `limit` (lines). New `ssh_edit_file`: replace one exact string, refused when the file was not read first, changed since, or `old_string` is missing or not unique; atomic replace.
- Agent mode keeps `session_start`, `session_exec`, `session_list` and `session_stop` (capped and tagged start, `cwd` confined to the agent root).
- `slurm_submit_file` under `HPC_LIMITS` reads the script's `#SBATCH` header and checks it against the caps instead of refusing; a header it cannot check is refused with the reason.
- `session_stop` says "cancel sent" (the scheduler may list the job as COMPLETING for a minute or two) and takes `wait=true` to poll until the job has left the queue.
- `slurm_submit` takes `modules` (list, loaded with `module load`) and `conda_env` (name or path, `conda activate`). They run after the site preamble and before the script. A failed module stops the job with exit 97, a failed env with exit 98, each with a clear log line.
- `session_start`, `session_exec`, `session_list`, `session_stop`: a shell-like session on one held compute node. `session_exec` runs a command with `srun --overlap` on that node (a hostname check runs first), keeps the working directory between commands, returns the exit code, and applies the session's `modules` / `conda_env` from an environment captured once at start (about 0.3 s per command on Oscar, measured live; a login shell per command took 5 s). The holder job ends at its time limit; at most 2 sessions (`HPC_MAX_SESSIONS`). Not registered in agent mode.
- `cluster_probe` (checked read-only on Oscar): read-only lookups with no shell (`modules`, `conda_envs`, `gpu_types`, `disk_quota`, `which`), so an agent can check the setup a job needs before it spends a job on it.

### Changed
- An unknown argument gets a short reply: the bad names, a "did you mean" (`time_limit` to `time`, `gpu` to `gpus`), and the list of valid parameters. Nothing runs.

### Fixed (live test on Oscar, 2026-12-11)
- The job log in the verdict was cut after the scheduler banner. The result parser treated any log line that starts with `###` (the banner ends with one) as the start of a new section. Only the tool's own four markers start a section now. (A first guess, file-system lag, was wrong; the re-read of a short log stays as a guard.)
- The "finished too fast to have done real work" flag is not shown while the log is incomplete.

### Fixed (beta-tester report)
- An unknown argument is now an error. Before, the SDK dropped it and the job ran with the defaults (`time_limit`, `memory`, `gpu` were ignored; `template` in the lean list was ignored).
- Reusing a `request_id` for a different request returns `isError: true`.
- Exit 137 counts as a remote timeout only when the command ran close to its limit (137 is also an OOM kill or `scancel -9`).
- Docs: tool count 29 everywhere; `ssh_exec` is not a login shell; `resource_check` is optional; the no-history message no longer says "run a benchmark".

### Changed (fork: agent-first)
- `nodes` defaults to 1 and `#SBATCH --nodes` is always written: `mem`, `gpus` and CPUs mean "per job" unless more nodes are asked for. `ntasks` without `nodes` is no longer counted as one node per task.
- `slurm_submit` takes `wait_s`: submit and wait in one call (an earlier `job_run` tool copied the submit schema and dropped parameters, `force_new` and the different-request warning; one code path has none of that).
- The default tool list is lean (19): the tmux login tools, `template_*`, `resource_report` and `slurm_watches` are listed only with `HPC_TOOLS=full`.
- Every tool declares MCP hints (`readOnlyHint`, `destructiveHint`, `idempotentHint`); a test requires them for each listed tool.

### Fixed (fork: first real submit on Oscar)
- A finished job's verdict could show only the scheduler prolog of its log (the file system had not delivered the rest). `job_result` and `job_wait` now re-read a short log that lacks the tool's own first line, up to twice (`HPC_LOG_RETRY_MS`), and say so if it stays partial. See `bench/results/live-submit-oscar-2026-12-11.md`.

### Fixed (fork: review round 5, design and bugs)
- `job_wait` on one array task removed the watch of the whole array: only a whole job or array ends its watch now.
- `job_wait` reported "unknown job" for a job this tool had submitted when accounting lagged: a ledgered job is never declared unknown. A `timeout_s` outside 1-600 is refused (it used to be clamped without a word).
- The array verdict lists the failed task numbers with their state. Cancel and `job_result` name the cluster when several are configured.
- A failed `sbatch` shows what sbatch said first (the rendered script used to come before the cause).
- Docs: `GUIDE.md` and the README said `gpus` defaults to 1 (it is 0) and pointed at hidden tools (`slurm_watches`, `template_*`); the workflow now names `cluster_snapshot`, `wait_s`, `job_wait` and `job_result`. The `template` parameter is listed only with `HPC_TOOLS=full`.

### Fixed (fork: adversarial review round 4, on a verified copy)
- CPU caps ignored `nodes` without `ntasks` (`nodes=8` with 8 CPUs each passed a 16-CPU cap): Slurm starts one task per node, so it counts as 64. The active-usage count of GPUs now multiplies a running job's per-node gres by its node count and sums every entry of a mixed gres.
- The default account allow-list held the accounts of every configured cluster: it is now only the active cluster's `SLURM_ACCOUNT`.
- `slurm_submit_file` bypassed `HPC_LIMITS`: it is refused while caps are set.
- `job_wait`: pinned to the cluster it started on (a `cluster_switch` used to send later polls, and the verdict, to the other cluster); falls back to the queue on sites without `sacct` and for jobs accounting has not reported yet; tolerates 6 failed queries; sleeps no longer than the time left and reports the real elapsed time; default timeout 45 s; uses `sacct -X`; removes the job's watch on return.

### Added (fork)
- `job_wait`: blocks until a job (or every task of an array) has finished, then returns the `job_result` verdict or the array tally. A timeout returns the state and leaves the job running.
- `slurm_submit` options: `account` (per job), `qos`, `nodes`, `ntasks`, `constraint`, `gpu_type`. Caps follow them: `--mem` and GPUs count per node x nodes, CPUs count `ntasks` x `cpus_per_task`, new keys `max_nodes`, `accounts`, `qos`. Under caps or agent mode, a per-call account or QOS outside the operator's lists is refused (it decides who pays).

### Fixed (fork: adversarial review round 3, on a verified copy)
- Active-usage caps (`max_active_*`) were advisory under parallel tool calls: submits on a host are now serialized by a lock shared across processes (`lib/lock.mjs`);
  the same lock stops two sessions with one request id from both reaching sbatch.
- `ssh_write_file from_file` refuses a binary file (it used to corrupt it silently); an `output_dir` that is a symlink out of the agent root is refused; `job_result` and
  `slurm_status <id>` are ownership-gated in agent mode; remote paths that do not exist yet are resolved through their longest existing ancestor; one resolved root per host.
- A failed `squeue` shows "Running: unknown" (and `cluster_snapshot` is an error), never "Running: 0"; agent mode without `HPC_LIMITS` says so; the no-`timeout` watchdog no longer
  leaves sleepers or flag files; state files are mode 0600; an unreadable ledger names itself.
- Defaults: no GPU unless asked for (was one); `mem: "none"` omits `--mem`; an array throttle of `%0` is refused; `slurm_status` points to `job_result` when the job left the queue;
  `job_result` puts the job's own exit record in the headline when it disagrees with the state.

### Fixed (fork: adversarial review round 2)
- A NUL (or any control character) in an agent-supplied path escaped the root check on the persistent shell, because `$(...)` drops NUL: refused in the policy and at the shell boundary.
- A missing exit record is no longer flagged for jobs that COMPLETED, and the message names `exec` and EXIT-trap resets; unreadable ledger lines are reported on the next submit.
- `ssh_write_file` goes through the persistent shell (no new ssh per write) and no longer leaks the local ControlPath in errors; template names that are `Object.prototype` keys are refused.
- Ergonomics: in agent mode the work area defaults to `HPC_AGENT_ROOT` (the first submit works); the snapshot explains every pending reason and prints the configured caps; the lost-answer message says what to do; empty parameter descriptions filled in; `resource_check` no longer says "MUST"; `slurm_watches` says what it is for.

### Fixed (fork: adversarial review round 1)
- Persistent shell: a remote whose `base64 -d` fails now fails loudly at startup (was: empty "success"); a timed-out command no longer fails the next queued one;
  stderr is bounded like stdout; without GNU `timeout` a pure-bash watchdog still kills a timed-out command on the remote; a remote kill is reported as a timeout.
- Retry safety: parallel submits with one request_id reach sbatch once; an unresolved earlier attempt (answer lost) is refused, not retried blindly;
  a reused request_id with a different request says so.
- Caps: `--time=0` / `--mem=0` (Slurm: unlimited / all memory) are refused; a host with no limits entry stops the server at start; `max_active_gpus` added.
- Agent mode: `slurm_logs` needs ownership and a confined resolved path; remote symlinks are resolved before read/write/sync/workdir_set; `template_save` is denied.
- `sacct` missing (not just disabled) is reported as unavailable; `HPC_SHELL_LOGIN=1`; one squeue call shared by the retry guard and the caps; a ledger hit costs no remote call;
  log reads are bounded; agent-facing messages are in English.

### Added (fork: guards against silent failures)
- Retry safety: `request_id` / `force_new` on `slurm_submit`; every script gets `#SBATCH --comment=slurm-mcp:<tag>:<id>`; a retry after a lost answer finds the job
  (ledger, then the cluster) instead of submitting twice; if the check cannot run, nothing is submitted (`lib/ledger.mjs`, `lib/wrapper.mjs`).
- Wrapper in every rendered script: an EXIT/TERM trap that writes `slurm-mcp-<id>.exit.json` (exit code, elapsed, node) and one environment line in the log.
- `job_result` tool and a pointer in every completion notice: one verdict (exit code, reason, runtime, memory peak vs request, exit record, log tail) with warnings for
  jobs that "completed" but probably did nothing (`lib/verdict.mjs`).
- `HPC_LIMITS` hard caps before every sbatch, failing closed; `#SBATCH` lines inside a script are refused when caps or agent mode are on (they would not apply).
- `HPC_AGENT_MODE=1`: arbitrary-exec tools are not registered; remote and local paths confined to fixed roots (symlinks resolved); cancel only for jobs this tool submitted
  (`lib/policy.mjs`). `cluster_snapshot` is reused for 15 s, and the pool-wide query runs only for QoS that have a pool limit.

### Added (fork: state snapshot)
- `cluster_snapshot` tool, and the same snapshot appended to every successful `slurm_submit` (`lib/snapshot.mjs`, one remote call):
  own running/pending jobs with time left, CPUs, memory, QoS and node or pending reason; QoS pool usage against its limit and own usage
  against the per-user cap; the new job's state with Slurm's pending reason in plain words and the estimated start; `⚠` warnings for a
  nearly full pool, a job that will never start by itself, a job that already left the queue, and any failed query (never shown as an
  empty list). `HPC_SNAPSHOT_HOOKS` adds operator site commands (e.g. a quota report) to the same call. A failing snapshot never fails
  the submit and is reported as unavailable.

### Changed (fork: persistent remote shell)
- Remote commands now run in one long-lived `bash -s` per host behind one ssh channel (`lib/remote-shell.mjs`), instead of one
  `ssh host bash --login -c` per command. On a login node every `ssh host cmd` starts the user's login shell, and a conda init in
  `~/.bashrc` made that cost ~1.7 s (2.9 s with `--login`) per command; the network itself was 18 ms. Measured on a real login node,
  read-only tools, legacy -> persistent: `slurm_status` 3.7 s -> 24 ms, `resource_check` 3.7 s -> 0.25 s, `cluster_info` 22.3 s -> 0.35 s.
  The first call pays the one-time shell start (~2 s). `bench/results/` has the numbers and the method.
- Calls are async (`sshExec` returns a Promise). A slow remote command no longer blocks the event loop: a local-only tool answers in
  ~2 ms while a 1 s remote call is in flight (was the full wait).
- Framing is base64 over stdin, so quoting, heredocs and marker-looking output cannot break it. Each command runs in its own
  `bash --noprofile --norc -c` with stdin `/dev/null` (no `cd`/variable leaks, a command that reads stdin cannot eat the next frame).
  Where the cluster has `timeout`, a command is also killed on the remote side at its deadline. The shell closes after 10 min idle
  (`HPC_SHELL_IDLE_MS`). The "dead master fails fast, never reconnect" rule is unchanged and runs before every (re)spawn. With no
  ControlMaster configured, the one persistent connection replaces one new connection per command.
- `HPC_SHELL=legacy` restores the old path. `ssh_exec` keeps the login-shell path on purpose (functions like `module`, `conda activate`).
- Fixed: `package.json` `files` now ships `lib/`; the packaging test caught that an `npx` install would have crashed without it.

### Removed
- Dead code with no callers since the batched poller / ControlMaster probe: `parseTimeToSeconds`, `checkJobState`, `checkJobStateAsync`, `masterAlive`, `exec` (46 lines; every reviewer flagged them, owner approved).

### Fixed (live experiment)
- `slurm_logs` finds the logs of finished jobs submitted with a custom `output_dir`. `slurm_submit` and `slurm_submit_file` (when the script has `#SBATCH --output`/`-o`) remember the `--output` pattern in `~/.claude/slurm-outputs.json` (atomic write + lock, last 500 jobs; also stored on the watch as `outputPattern`). Lookup order is now: explicit `path` → remembered pattern (`%j`, `%A`/`%a` for array tasks) → sacct `StdOut` → `scontrol` → workdir log dirs. Before, a completed job on a site whose sacct stores no `StdOut` returned "No log file found". New `path` parameter reads a known log file directly.
- Array progress in `slurm_watches` no longer over-counts while tasks are being split out of the pending record: a snapshot with both `123_[5-9]|PENDING` and `123_5|RUNNING` counted task 5 twice (a 9-task array showed "0/14"). Range rows now only count task ids without their own row; the completion tally uses the same count.
- `slurm_status` on a job that left the queue shows only the squeue stderr line ("slurm_load_jobs error: Invalid job id specified — job left the queue; sacct below") instead of the whole ssh command line with its ControlPath.

### Fixed (convergence check)
- `sync_files`: `remote_path` now uses a strict allowlist (letters and digits of any script incl. combining marks, `. / _ - + @ : , =` and a leading `~`). Without protect-args (openrsync has no `-s`) the remote shell expands quotes and globs, so `/data/""` became `/data/` and `--delete` could prune the wrong directory.
- Accounting-less detection only triggers on "accounting storage is disabled" / `accounting_storage/none`; transient slurmdbd connection errors no longer suppress watch registration for an hour, and a successful resource-history query clears the mark.

### Added
- Offline release gate: `npm test` (Node built-in `node:test`, no new
  dependencies) runs unit tests for the pure helpers, MCP stdio protocol tests
  against a fake `ssh`/`rsync` (`test/fake-bin/`, scenarios `normal`, `array`,
  `cancelled_by`, `master_dead`, `sbatch_fail`) and an `npm pack` check.
- GitHub Actions CI on Node 18 / 20 / 22 (`npm ci && npm test`).
- `scripts/live-smoke.mjs` (`npm run test:live`): manual end-to-end smoke test
  against a real cluster. It submits a real array job and deletes its self-test
  directory; never run in CI.
- `SLURM_MCP_NO_START=1` imports `index.mjs` without starting the poller, the
  stdin lifecycle hooks or the stdio transport; pure helpers are exported.
- `SLURM_MCP_POLL_MS` overrides the watch poll interval (default unchanged: 30s).
- `SLURM_DEFAULT_PARTITION` (default `batch`) and `SLURM_DEFAULT_GPUS`
  (default `1`; `0` writes no `--gres` line) set the `slurm_submit` defaults.
  Sites without GPUs: set `SLURM_DEFAULT_GPUS=0`.
- README "Known limitations" section.
- Two documented SSH modes: ControlMaster (MFA clusters) or, when
  `ssh -O check` reports "No ControlPath specified", direct
  `ssh -o BatchMode=yes` connections (key-based login without MFA).
  `ssh_status` says "ControlMaster not configured — direct BatchMode
  connections". `HPC_REQUIRE_MASTER=1` treats a missing ControlPath as a dead
  master. Offline tests: fake-ssh scenario `master_unconfigured`, per-host
  scenarios (`FAKE_SCENARIO_BY_HOST`), a fake `tmux`.

### Changed
- `package-lock.json` is now committed (required by `npm ci`).
- Startup validates the environment and exits with an error on invalid
  values (no entry may start with `-`): `HPC_HOST` `[\w.-]+` with an optional
  `user@` prefix, `HPC_USER` `[\w.@\\-]+` (AD/LDAP/Kerberos names; always
  single-quoted in remote commands), `SLURM_ACCOUNT` `[\w.-]+`,
  `SLURM_DEFAULT_PARTITION` `[\w.-]+` (same whitelist as the `partition`
  parameter, e.g. `gpu.a100`), `HPC_RESOURCE_LOG` a safe path,
  `SLURM_DEFAULT_GPUS` a non-negative integer.
- `SLURM_ACCOUNT` is optional: unset/empty writes no `#SBATCH --account` line
  (site default account); an empty list entry means "none" for that cluster.
  Only `HPC_HOST` and `HPC_USER` are required (smithery.yaml too).
- Watch expiry: a watch expires only after successful sacct queries of its
  cluster have not reported the job for max(48h, 4 × time limit)
  (`unseenSince`, set on the first such query and cleared when the job shows
  up). A dead master or failing sacct no longer counts toward expiry.
  `lastSeenAt` is no longer written or used.
- Poll backoff is per cluster: a failing host is skipped (no ssh, not even
  `ssh -O check`) until its own next attempt; the loop keeps the base interval
  for healthy clusters. Only crashing poll cycles back off the whole loop.
- `withFileLock`: the holder writes `owner.json` (pid, host, time, token). A
  lock is reclaimed only when its owner pid is gone (or, for owner-less legacy
  locks, when older than 10s); a live owner is never preempted — waiters fail
  open at the 2s deadline. Reclaim runs under a `.reclaim` guard, re-checks
  staleness, and deletes the stale dir (never puts it back). Release only
  removes the caller's own lock.
- `parseMemToMB`: a suffix-less sacct value is read as KB (was bytes): sacct
  normally prints a unit suffix, and KB never under-states the peak 1024×.
- `terminal_send` / `terminal_exec` / `ssh_interactive` send text with
  `tmux send-keys -l --` (literal, never parsed as an option); `Enter` and
  other key names are sent as keys, `Ctrl-C` is accepted as `C-c`.
- `sync_files` passes `--` before the rsync paths.
- `@modelcontextprotocol/sdk` lower bound raised to `^1.29.0`, the version the
  test suite runs against (package-lock).

- `ssh_exec` `timeout` must be an integer 1000–600000 ms (0 meant "no
  timeout" for a synchronous call and could block the server forever).
- `resource_check` matches the pattern against recent COMPLETED jobs (still a
  case-insensitive substring) and then reads every row of those jobs,
  including `.batch`/`.extern` steps.

### Fixed
- Env validation rejected valid values: `HPC_HOST=user@host`,
  `HPC_USER=u@ad.example.edu`, `SLURM_DEFAULT_PARTITION=gpu.a100` (and the
  `partition` parameter `gpu.a100`). `ssh_interactive` keeps the `@` of
  `user@host`.
- Without a ControlPath, `ssh -O check` always fails ("No ControlPath
  specified"), so every tool reported a dead master; see the two SSH modes
  above.
- Stale lock reclaim could put a moved lock back over a lock that a third
  process had just created (see `withFileLock` above).
- A master outage longer than the watch TTL expired the watches of that
  cluster (see watch expiry above).
- Server shutdown deleted the heartbeat file even when a newer server in the
  same tty had already replaced it; it now removes the file only if its pid is
  its own.
- A dead master on one cluster delayed notifications of every other cluster
  (see per-cluster backoff above).
- `slurm_logs` on an array base id: `scontrol show job` prints one `StdOut=`
  per task; the multi-line value was rejected as "Suspicious log path". The
  first path is used. (`%j` of an array task is deliberately not expanded from
  `12345_1`: in SLURM it is the task's own job id; `%A_%a` is expanded.)
- Watch file entries: `host` is checked with the `HPC_HOST` whitelist before it
  reaches `ssh -O check`; a numeric `jobId` is converted to a string instead
  of dropping the watch.
- `resource_check` / `resource_report` computed the sacct start date with GNU
  `date -d` on the cluster; it is now computed locally (`-S YYYY-MM-DD`). The
  history filter accepts heterogeneous job ids (`12345+0`).
- `slurm_submit` / `slurm_submit_file`: when sbatch's stderr mentions
  gres/GPU, the error adds "this site may not offer GPUs: set
  SLURM_DEFAULT_GPUS=0 or pass gpus:0" (the default stays 1).
- Removed a no-op ternary (`X.length > 1 ? X[0] : X[0]`) for the user/account
  defaults.
- Relative `output_dir` with a workdir: `mkdir` and `#SBATCH --output` now use
  the same absolute directory (logs used to land relative to `$HOME`).
- `ssh_exec` output filter: compound commands (`&&`, `;`, `|`) starting with
  `cd`/`mkdir`/`source`/`ls`… are no longer cut to one line / 30 lines.
- Command Guard: 3-line commands are blocked (">2 lines" needed 4 before),
  `<<-EOF` heredocs are blocked (also in `terminal_send`), and `python3.11 -c`,
  `python -u -c`, `python -uc` are caught.
- Malformed entries in `slurm-watches.json` (e.g. `null`) are skipped instead
  of throwing; watch registration runs in its own try/catch, so a successful
  sbatch is never reported as "Submit failed" (`slurm_submit` and
  `slurm_submit_file` say the job IS queued and warn instead).
- Heterogeneous job ids (`12345+0`, `12345+1.batch`) are parsed; the watch
  completes when every component is terminal.
- `time` is trimmed before validation; the validated string is the one written
  to `#SBATCH --time`.
- Resource history counts distinct jobs, not `.batch`/`.extern` step rows.
- `dependency`: `after*` types require at least one job id, `singleton` takes
  none. `array` accepts range steps (`1-10:2`).
- Stale lock reclaim in `withFileLock` can no longer delete a fresh lock when
  two waiters act on the same stale observation (owner-based reclaim, see
  Changed).
- `ssh -O check` (poller liveness probe and `ssh_status`) is spawned with an
  argv array instead of a shell string (the host comes from the shared watch
  file).
- Watches are keyed by host + job id: the same job id on two clusters no
  longer removes the other cluster's watch (poll write-back and
  `slurm_cancel`, which only removes the active cluster's watch).
- The poller heartbeat is written by its own 30s timer from startup, not by the
  poll loop: poll backoff (up to 10 min) used to make live servers look dead,
  and their watches were adopted by other windows.
- A poll cycle that throws no longer stops polling forever (or crashes the
  process): the error is recorded in `lastPollError` and counted toward backoff.
- A completion notification that cannot be written to disk keeps the watch
  and is retried next cycle instead of being lost.
- Watch expiry no longer counts from submission, so jobs that queue for days
  keep their watch (see `unseenSince` under Changed).
- `resource_check` / `slurm_submit` memory history: MaxRSS is read from the
  step rows (the allocation row has none), so peak memory is no longer always
  missing. MaxRSS parsing handles decimals and `T`/`P` units
  (`parseMemToMB`); `resource_report` takes each job's peak over its steps.
- ssh or sacct failures in the resource history are reported as
  "resource history unavailable: <reason>" (also for `HPC_RESOURCE_LOG`
  errors); only a real absence of data suggests running a benchmark.
- `sshExec` only rewrites an error as "SSH connection failed mid-command" when
  ssh itself failed (exit 255), not when the remote command's stderr happens to
  contain "Connection refused".
- `slurm_logs`: a sacct `StdOut` with unexpanded `%j`/`%A`/`%a` is not used
  as-is; scontrol is asked, then the placeholders are expanded from the job id
  when possible, then the workdir log dirs (incl. `slurm_<A>_<a>.out`) are
  searched.
- `slurm_status`: squeue failing (job already left the queue) no longer hides
  the sacct history; only both failing is an error.
- `cluster_info` / partition hints: a failing `sacctmgr` keeps the partition
  MaxTime and prints "QoS limits unavailable".
- The server declares `capabilities.logging`, so job-completion
  `notifications/message` are actually sent (the SDK dropped them silently),
  and `instructions` are passed as a server option (they were ignored). "MCP
  logging notification sent" is logged only after the send resolved.
- Removed unused locals (`gpuH`) and an extra tmux `capture-pane` call in
  `ssh_interactive`. `atomicWriteJson` removes its tmp file when the rename fails.

### Fixed (round-4 review)
- ControlMaster mode: every ssh call (tools, poller) and `rsync -e` also pass
  `-o ProxyCommand=false`. If the master dies between the local `ssh -O check`
  and the call, ssh fails locally instead of opening a new connection (a
  publickey attempt against the bastion, fail2ban risk). The effective
  ControlPath from the local `ssh -G <host>` is pinned with
  `-o ControlPath=...`: a `%C` socket name hashes the ProxyJump value, so
  overriding the proxy alone made ssh miss the live master (found in the live
  smoke test). If the path cannot be resolved (none, or containing `%` or
  whitespace), `ProxyCommand=false` is left out. Direct mode (no ControlPath)
  is unchanged: `BatchMode=yes` only.
- Long synchronous ssh/rsync calls starved the heartbeat timer; after 150s
  other windows adopted the busy server's watches and drained its
  notifications. Each blocking call now writes `busyUntil` (now + timeout +
  5s) into the heartbeat, `pollerAlive` honors it, and the heartbeat is
  refreshed when the call ends.
- `slurm-notifications.json` entries that are not objects (e.g. `null`) are
  ignored; draining notifications runs in its own try/catch, so it can no
  longer turn a successful tool result (a queued sbatch) into an error.
- Poll write-back merges into the entry on disk and only copies the fields the
  poll owns (`state`, `progress`, `lastSeenAt`, `unseenSince`); a watch that
  another window adopted meanwhile (different `tty`) is not written.
- The generated job script uses `cd -- '<dir>' || exit 1`: the job never runs
  in the wrong directory.
- The workdir is stored per window and cluster (`byHost`): after
  `cluster_switch`, `workdir_get` / `slurm_submit` no longer use the other
  cluster's directory. Old files without a host belong to the first cluster.
- Resource baseline: when no job reports MaxRSS, it says "memory: no
  measurement available" instead of "0.0G" and gives no `--mem` advice
  (elapsed-time advice unchanged).
- `slurm_logs` reads StdOut from `scontrol show job -o` up to the next
  ` Key=`, so paths containing `=` or spaces are no longer truncated.
- `slurm_submit` rejects an `output_dir` containing `%` (sbatch expands it in
  `--output`, but `mkdir -p` would create the literal directory).
- `sync_files` expands a leading `~/` in `local_path` locally (rsync runs
  without a shell; `~/x` used to be a literal `~` directory).
- `cluster_info`: the section is titled "Per-user limits (partition QoS only;
  association/job QoS not queried)" and a missing MaxJobsPU shows `n/a`
  instead of `none`.
- `slurm_status` / `slurm_cancel` / `slurm_logs` accept heterogeneous job
  component ids (`12345+1`), like the poller.
- Notification drain decides ownership once per entry (single pass).
- Refactoring without behavior change: one shared watch-line formatter;
  duplicate array-task log candidates in `slurm_logs` removed.
- Offline tests: fake ssh answers `ssh -G` (`FAKE_CONTROLPATH`), supports
  `FAKE_DELAY_MS` (blocking-call tests) and prints `scontrol show job -o`
  shaped output.

### Fixed (final review)
- ControlMaster alive but its ControlPath cannot be resolved safely (`ssh -G`
  fails, or the path holds `%`, quotes, backslashes, tabs or leading/trailing
  whitespace): every ssh/rsync call and the poller now refuse locally
  ("ControlMaster detected but its ControlPath could not be resolved safely
  (...); refusing to open a new connection") instead of falling back to plain
  BatchMode, which would open a new connection if the master died.
  `HPC_ALLOW_UNSAFE_REUSE=1` restores the fallback; never under
  `HPC_REQUIRE_MASTER=1`. A ControlPath with plain spaces is now usable: it is
  passed as `ControlPath="<path>"` to ssh and single-quoted inside `rsync -e`.
- Watch expiry is decided only by the poller, never when the watch file is
  loaded, and only when the cluster's sacct succeeded and the job is absent
  again in a continuous series of successful queries (`lastQueriedAt`, gap
  ≤ 20 min). The first successful query after an outage restarts the absence
  clock instead of expiring the watch.
- The heartbeat is written atomically (tmp + rename).
- `slurm_submit` rejects a final log directory (stored workdir + `output_dir`)
  containing `%`; `workdir_set` rejects `%`.
- `sync_files` passes `-s` (protect-args) when the local rsync supports it
  (probed once with `rsync -s --version`; macOS openrsync has no `-s`) and
  rejects whitespace in `remote_path`.
- Sites without Slurm accounting: a sacct error mentioning "accounting
  storage" / "slurmdbd" marks the cluster for 1h; `slurm_submit` /
  `slurm_submit_file` then register no watch and say "sacct unavailable on
  this cluster — job watches cannot complete; use slurm_status", and
  `slurm_watches` shows the reason.
- Invalid `submittedAt` / `lastSeenAt` / `unseenSince` / `lastQueriedAt`
  values in the watch file are treated as "now" (logged) and persisted by the
  poller, so adoption and expiry can trigger again.
- Watches whose host is not in `HPC_HOST` are neither polled, probed nor
  adopted (no direct connections to unknown hosts); `slurm_watches` marks them
  "not configured".
- A watch `tty` must match `[\w.-]+` (it becomes a heartbeat file name).
- `slurm_logs` treats `(null)`, `(none)`, `/dev/null` and `-` as "no log path"
  and continues with the fallbacks.
- `ssh_write_file` accepts `content: ""` (writes an empty file).
- `withFileLock` no longer deletes an owner-less lock directory on release
  (another process between its mkdir and its owner write).
- The poller's batched sacct and the resource-history `sacct -j` use a 32 MB
  output buffer (big arrays); an overflow is reported as "output exceeded 32 MB
  (...)" instead of a bare Node error.
- `SLURM_DEFAULT_PARTITION` and `SLURM_DEFAULT_GPUS` accept comma-separated
  per-cluster lists in `HPC_HOST` order (a single value applies to all).
- Partition QoS is read case-insensitively (`QOS=` on some Slurm versions).
- A successful `ssh_exec` or an alive `ssh_status` ends the poller's backoff
  for that cluster.
- The unused helper `checkJobStateAsync` no longer connects when the master is
  dead (same fail-fast rule as every other ssh path).
- Offline tests: fake ssh scenario `sacct_disabled` and knobs
  `FAKE_SSH_G_FAIL`, `FAKE_DEAD_FILE`, `FAKE_RUNNING_UNTIL`,
  `FAKE_SACCT_PAD_MB`, `FAKE_STDOUT=null`; fake rsync answers the `-s` probe
  (`FAKE_RSYNC_NO_S=1` mimics openrsync). New protocol test: a legacy
  `{tty, workdir}` workdir file yields `cd -- '<dir>'` in the job script.

## 2.2.0 - 2026-09-27

### Added
- Array-aware job watches: sacct ids (`.batch`/`.extern` steps, `_N`, `_[..]`
  ranges) are normalized to the base id and every task state is collected. The
  watch notifies only once all tasks are terminal, with an "N ok / M failed"
  tally; partial arrays stay RUNNING/PENDING with progress shown in
  `slurm_watches`.
- `slurm_submit` `dependency` parameter (`#SBATCH --dependency=`); array logs
  use `slurm_%A_%a.out`.
- Partition limit awareness: partition MaxTime plus QoS MaxJobsPU /
  MaxSubmitPU / MaxTRESPU / MaxWall, cached per host and partition.
  `slurm_submit` appends non-blocking warnings for serialized arrays or extra
  jobs on partitions capped at 2 jobs or fewer, and for gpus/mem/time above the
  caps. `cluster_info` gains a "Per-user limits" section.
- `guide` appends the file at `HPC_GUIDE_EXTRA` under "Site-specific guide".

### Changed
- Terminal states match on the first word (`CANCELLED by <uid>`) and include
  PREEMPTED, BOOT_FAIL, DEADLINE and REVOKED.
- State files (watches, notifications, templates, workdir) are written
  atomically (tmp file + rename) and every read-modify-write runs under a
  mkdir-based `withFileLock` (~2s, fail-open). Unparsable state files are moved
  aside as `.corrupt-<ts>` instead of being overwritten with `[]`.
- `slurm_submit` parameter whitelist: partition, mem, time (new
  `parseSlurmTime`: M, M:S, H:M:S, D-H, D-H:M, D-H:M:S), array, gpus/cpus,
  output_dir and the stored workdir. Random `SLURM_EOF_<hex>` heredoc
  delimiter; mkdir/cd targets are single-quoted.
- `BatchMode=yes` on every ssh spawn: `sshExec`, the poller, `ssh_write_file`
  (now with a dead-master fail-fast) and `rsync -e`.
- Template string `preamble` is injected after `HPC_PREAMBLE` and before `cd`;
  unknown template names are an error instead of silently using defaults.
- `validateJobId` accepts `12345_3` and `12345_[1-5]`; ids are single-quoted in
  remote commands since `[..]` is a bash glob.
- Tool descriptions updated (array, dependency, auto-watch, cap hints, array id
  forms); README/TOOLS/GUIDE docs aligned (26 tools, env vars, "not a security
  boundary" note).

### Fixed
- Desktop notifications use `execFileSync` (`osascript -e` / `notify-send`)
  without a local shell; `job_name` is validated as `^[\w.-]{1,64}$` and
  `slurm_submit_file` sanitizes the derived watch label the same way.
- `cluster_switch` referenced an undefined `WATCH_FILE`; it now counts this
  window's watches on the previous host.

Verified with a stdio JSON-RPC smoke test against a production SLURM cluster:
26 tools, cap hints, validation errors, and a 2-task array job notified
"2 ok / 0 failed" with both per-task log files present.
