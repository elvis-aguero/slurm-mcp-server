# Tool Reference

## SSH Tools

### ssh_status
Check if SSH connection to HPC is active. Reports one of: the live ControlMaster; "ControlMaster not configured — direct BatchMode connections" (no `ControlPath` for the host; tools connect directly, see README → SSH Setup); or "SSH not connected" (dead master, or no ControlPath with `HPC_REQUIRE_MASTER=1`).

**Parameters:** None

---

### ssh_exec
Execute a command on HPC via SSH.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| command | string | ✅ | — | Shell command (max 500 chars; `HPC_EXEC_MAX` raises it, up to 100000). Quotes, heredocs and several lines are fine in the default persistent shell. |
| cwd | string | ❌ | — | Absolute directory the command starts in (nothing carries over between calls) |
| login | boolean | ❌ | false | Run in a login shell (profile scripts, `module`, conda functions) through a separate ssh, with the legacy rules (no quotes, heredoc, python -c, more than 2 lines). Default: the persistent shell, which keeps newlines and quotes intact and loads no profile (`module`/conda need `login: true`, `HPC_PREAMBLE` or `HPC_SHELL_LOGIN=1`) |
| timeout | number | ❌ | 30000 | Timeout in milliseconds, integer 1000–600000 (0 = "no timeout" is rejected: the call is synchronous) |
| verbose | boolean | ❌ | false | Force full output (bypass noise filter) |

**Command Guard:** In the default persistent shell (`HPC_SHELL=persistent`) only the length cap applies: every command is framed in base64, so quotes, heredocs and newlines cannot break it. With `HPC_SHELL=legacy` (the command is wrapped in `bash --login -c '...'`) these patterns are blocked:
- Heredocs (`<<EOF`, `<<-EOF`)
- `python -c` inline code (any version / flags: `python3.11 -c`, `python -u -c`)
- Multi-line commands (3 or more lines)
- Double quotes, single quotes
- `grep`, `awk`, `sed` commands
- Commands over the length cap (500 characters by default)

**Output filter:** simple commands like `cd`/`mkdir`/`source` are reduced to their first line and `ls`-style listings to 30 lines; compound commands (`&&`, `;`, `|`) are always returned in full. Use `verbose: true` to bypass.

**Recommended workflow:** Write scripts locally → `sync_files` upload → `ssh_exec bash script.sh`

---

### ssh_read_file
Read a file from HPC.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| path | string | ✅ | — | Absolute file path on HPC |
| tail | number | ❌ | — | Only read last N lines |
| head | number | ❌ | — | Only read first N lines |
| offset | integer | ❌ | — | First line to read (1-based); with `limit`, a window of lines |
| limit | integer | ❌ | — | Number of lines to read, from `offset` (default from line 1) |

`offset`/`limit` cannot be combined with `head` or `tail`. Every read records the file's `mtime:size` so that `ssh_edit_file` can tell whether the file changed since.

---

### ssh_edit_file
Replace ONE exact string in a text file on HPC, like an Edit tool. Needs the persistent shell (the default).

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| path | string | ✅ | — | Absolute file path on HPC |
| old_string | string | ✅ | — | Exact text to replace; must occur exactly once |
| new_string | string | ✅ | — | Replacement text |

Refused (nothing is changed) when the file was not read with `ssh_read_file` first, when it changed since that read, when `old_string` is not found or occurs more than once, or when the file is over 5 MB or binary. The file is replaced atomically (a temp file in the same directory, then a rename; the mode is kept; a symlink is edited through).

---

### ssh_write_file
Write content to a file on HPC.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| path | string | ✅ | — | Absolute file path on HPC |
| content | string | ❌ | — | File content (omit if using from_file) |
| from_file | string | ❌ | — | Local file to read content from |
| append | boolean | ❌ | false | Append instead of overwrite |

---

### ssh_interactive
Start an interactive SSH session to HPC inside a local tmux session (for 2FA, confirmation prompts, long monitoring). Use `terminal_read` / `terminal_send` to interact.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| command | string | ❌ | — | Command to run after connecting |
| session | string | ❌ | hpc-interactive | tmux session name |

---

## SLURM Tools

### slurm_status
Check SLURM job status.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| job_id | string | ❌ | — | `12345`, array task `12345_3`, or task range `12345_[1-5]` (omit for all your jobs) |

---

### slurm_submit
Submit a SLURM batch job with automatic resource checking.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| script | string | ✅ | — | Main command(s) to run |
| job_name | string | ❌ | slurm-job | Job name, `[A-Za-z0-9_.-]{1,64}` |
| partition | string | ❌ | `SLURM_DEFAULT_PARTITION` (per-cluster list allowed) or batch | SLURM partition (`[A-Za-z0-9_.-]+`, e.g. `gpu.a100`, no leading `-`). See `cluster_info` for per-user caps |
| gpus | number | ❌ | `SLURM_DEFAULT_GPUS` (per-cluster list allowed) or 0 (no GPU: an unrequested GPU is a silent fair-share cost) | Number of GPUs (non-negative integer; 0 = no `--gres` line; some sites reject 0). If sbatch rejects the GPU request, the error suggests `SLURM_DEFAULT_GPUS=0` / `gpus: 0` |
| mem | string | ❌ | 4G | Memory, `^\d+[KMGT]?$`, or `none` to write no `--mem` line (sites that allocate whole nodes or reject `--mem`); `none` is refused while `HPC_LIMITS` sets `max_mem`, because it cannot be checked |
| time | string | ❌ | 00:15:00 | Time limit: `M`, `M:S`, `H:M:S`, `D-H`, `D-H:M`, `D-H:M:S` (surrounding whitespace is trimmed) |
| cpus_per_task | number | ❌ | — | CPUs per task (non-negative integer) |
| output_dir | string | ❌ | results/logs | Log output directory. Relative paths are made absolute under the workdir (if set) for both `mkdir` and `#SBATCH --output` |
| array | string | ❌ | — | Array spec: `1-10`, `1,3,5-7`, `1-10:2`, `1-100%5` (`%N` = max concurrent tasks) |
| dependency | string | ❌ | — | e.g. `afterok:12345`, `afterany:12345_2`, `singleton` (comma-separated list allowed; `after*` types need at least one job id) |
| template | string | ❌ | — | Saved template to use as defaults (unknown name → error) |
| wait_s | number | ❌ | — | Wait for the job in the same call, 1 to 600 seconds, then return the `job_wait` result: the verdict and last log lines of a finished job, or `STILL NOT FINISHED` with the state (the job is unaffected: call `job_wait <id>`). Checked before anything is submitted. A repeated `request_id` waits on the existing job (`Already submitted (same request_id)`); a `request_id` that names a different request returns the refusal and does not wait |
| preamble | boolean | ❌ | true | Inject `HPC_PREAMBLE` (primary cluster only). A template's string `preamble` is injected regardless, after `HPC_PREAMBLE` and before `cd` |
| account | string | ❌ | `SLURM_ACCOUNT` | Account to charge for this job (`--account`). For clusters with several allocations (ACCESS). Under `HPC_LIMITS` or agent mode it must be in the `accounts` list, or equal to the `SLURM_ACCOUNT` of the active cluster |
| qos | string | ❌ | — | `--qos`. Under `HPC_LIMITS` or agent mode it must be in the `qos` list; with no list, it is refused |
| nodes | number | ❌ | 1 | `--nodes`, always written. The whole job runs on one node unless you ask for more, so `mem`, `gpus` and CPUs mean "per job" by default. With `nodes` > 1, `--mem` and the GPUs are per node, and the caps multiply by it |
| ntasks | number | ❌ | — | `--ntasks` (MPI-style), on one node unless `nodes` is set. CPUs for the caps = max(`ntasks`, `nodes`, 1) x `cpus_per_task` (Slurm starts at least one task per node) |
| constraint | string | ❌ | — | `--constraint`, e.g. `a100` or `skylake\|cascade`. Allowed characters: letters, digits, `_ . - : & \| ( ) [ ] *` |
| gpu_type | string | ❌ | — | GPU model: `gpus: 2, gpu_type: "a100"` writes `--gres=gpu:a100:2`. Needs `gpus` >= 1. Names are site-specific (`sinfo -o %G`) |

**Features:**
- Every parameter is validated against a whitelist; invalid input returns an error instead of a broken script
- `#SBATCH --account` is written when the `account` parameter or `SLURM_ACCOUNT` (for the active cluster) is set
- Auto-checks resource history before submitting
- Workdir guard prevents wrong-directory submissions
- Logs go to `slurm_%j.out`, or `slurm_%A_%a.out` for arrays
- Registers the job for automatic watch polling — the completion notification (with an `N ok / M failed` tally for arrays) is prepended to your next tool result. Do not poll with ssh loops.
- Once sbatch succeeded the result is never an error: if the watch cannot be registered, the text says the job IS queued plus a warning
- Non-blocking ⚠️ hints when the partition's per-user cap will serialize array tasks / extra jobs, or when gpus/mem/time exceed the cap (DenyOnLimit would reject)

---

### slurm_submit_file
Submit an existing `.slurm`/`.sh` script already on the cluster, and register a watch for it.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| path | string | ✅ | — | Absolute path to the script on HPC |

With `HPC_LIMITS` set, the script's `#SBATCH` header (the lines before the first command) is read first and checked against the caps: partition, time, memory, CPUs, GPUs, array size, account, qos and the active-usage caps. A header the tool cannot check is refused with the reason (an unknown directive; no `--time` when `max_time` is set; no `--mem` or `--mem-per-cpu` when `max_mem` is set), and nothing is submitted. Not available in agent mode.

---

### slurm_cancel
Cancel a SLURM job.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| job_id | string | ✅ | — | `12345` (whole job/array), `12345_3` (one task) or `12345_[1-5]` (task range) |

Only a whole-job cancel removes the watch; cancelling some array tasks keeps watching the rest.

---

### slurm_logs
Read a job's output log (explicit `path` → remembered `--output` pattern → sacct `StdOut` → `scontrol` → workdir log dirs fallback). `slurm_submit` / `slurm_submit_file` remember the `--output` pattern of every job they submit (`~/.claude/slurm-outputs.json`, last 500 jobs), so logs of finished jobs in a custom `output_dir` are found even where sacct stores no `StdOut`. A sacct path with unexpanded `%j`/`%A`/`%a` placeholders is not used as-is: `scontrol` is asked first, then the placeholders are expanded from the job id when possible, then `<workdir>/{results/logs,logs,.}/slurm_<id>.out` (arrays: `slurm_<A>_<a>.out`) are searched.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| job_id | string | ✅ | — | Job ID; for arrays pass one task, e.g. `12345_3` |
| lines | number | ❌ | 50 | Lines to read from the end (0 = all) |
| path | string | ❌ | — | Log file path on the cluster; skips the lookup (e.g. a job submitted outside this server) |

---

### slurm_watches
List active SLURM job watches and pending notifications.

**Parameters:** None

Shows: active watches (this window), other windows' watch count, polling diagnostics, pending notifications.

---

### resource_check
Check actual resource usage of past jobs. **Call before submitting jobs.**

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| job_name | string | ✅ | — | Job name pattern (case-insensitive substring of recent COMPLETED job names, last 7 days, up to 5 jobs) |

Returns: sacct rows including `.batch`/`.extern` steps (MaxRSS is only recorded on steps), peak memory/time per job, recommended resource allocations. If ssh or sacct fails, the output says `resource history unavailable: <reason>` instead of suggesting a benchmark.

---

### resource_report
Summarize your usage over a period: job counts, compute hours, GPU jobs, peak memory (max `MaxRSS` over each job's steps).

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| days | number | ❌ | 7 | Days to look back |
| format | enum | ❌ | text | `text` or `csv` |

---

`slurm_submit` also takes `modules` (for example `["miniforge3", "cuda/12.9.0-cinr"]`) and `conda_env` (name or path). The script then starts as it would after `module load` and `conda activate` on a login node. Get the names from `cluster_probe` (`modules`, `conda_envs`).

### cluster_probe

Read-only lookups that an agent would do first on a login node, with no free-form command. `what` is one of `modules` (optional `name` filter), `conda_envs`, `gpu_types` (partition, GPU type names, node counts: use the name as `gpu_type`), `disk_quota` (`checkquota` or `myquota` where one exists, plus `df` of home) or `which` (`name` required). `name` is limited to `[\w.+/-]{1,64}`. It uses a login shell, so `module` and `conda` work. An unknown parameter name on any tool is refused with the valid names and a "did you mean".

### session_start, session_exec, session_list, session_stop
A session gives you a compute node to work on interactively: start it once, run many commands, stop it. `session_start` submits a holder job (it only sleeps until its time limit, default 30 minutes, so a forgotten session ends by itself) and waits up to `wait_s` seconds (default 60) for the node. It takes the resource parameters of `slurm_submit` (`time`, `partition`, `gpus`, `gpu_type`, `mem`, `cpus_per_task`, `account`, `qos`) plus `modules` and `conda_env`, which are applied before every command. At most `HPC_MAX_SESSIONS` (default 2) sessions are open at once; starting an open name returns that session.

`session_exec` runs one command with `srun --jobid=<holder> --overlap`, so it runs on the allocated node and never on the login node. The first statement of every step compares `hostname` with the node the queue reports and stops with "REFUSED" on a mismatch, before your command runs. `session_start` prepares the environment once on the node (a login shell, then your `modules` and `conda_env`) and saves it to a node-local file; each command only sources that file, so a command costs about 0.3 s on Oscar (measured: 5 s when each command ran its own login shell, `module load` and `conda activate`). `module` and `conda` still work inside a command. Each call is a fresh `bash`: variables and background processes do not carry over, the working directory does (or pass `cwd`). If the environment cannot be prepared, `session_start` says so and commands run in a plain login shell (slow). `timeout_s` (1 to 600, default 120) kills a command that runs too long (exit 124). The reply starts with the exit code, the node and the time; a non-zero exit is an error. Output is cut to 20000 characters (start and end kept). `session_list` shows your open sessions; `session_stop` cancels the holder, and only holders this tool started (by `--comment`) are touched. The session tools run arbitrary commands, so agent mode does not register them. Sessions are not a replacement for `slurm_submit`: use a batch job for anything long or that must survive a disconnect.

**Parameters:** `session_exec`: `session` (name or job id), `command`, `timeout_s`, `cwd`. `session_stop`: `session`.

---

### cluster_snapshot
One-call state of your work: your running and pending jobs (time left, CPUs, memory, QoS, node or pending reason), your usage against the QoS pool and your per-user cap, and `⚠` warnings. Read-only; one remote command. `slurm_submit` appends the same snapshot, plus the new job's state and Slurm's pending reason in plain words with the estimated start.

The warnings are the point: a pool at 90% or more of its CPU limit (new jobs will wait), you at 80% or more of your per-user cap (more jobs queue behind your own), a job whose pending reason means it will never start on its own (`PartitionTimeLimit`, `DependencyNeverSatisfied`, `InvalidAccount`, ...), a job that already left the queue, and any query that failed (a failed query is reported, never shown as an empty list). If the whole snapshot fails, `cluster_snapshot` returns an error and `slurm_submit` says the snapshot is unavailable; the submit itself still succeeds.

Site commands: set `HPC_SNAPSHOT_HOOKS` (separator `;;`, e.g. `myquota;;myaccount`) to run extra commands inside the same remote call. Their output is shown verbatim. Each runs in its own `bash -c`, so a malformed hook breaks only its own output. They come from the operator's environment, never from the agent.

**Parameters:** None

---

### job_wait
Block until a job has finished, then return the same verdict as `job_result`. One call replaces a polling loop. For an array it waits for every task and returns the `ok / failed` tally. If the job is still running after `timeout_s` it returns the current state and the job is unaffected: call it again. Polling uses one `sacct -X` call every 3 s, slowing to 30 s (`HPC_WAIT_POLL_MS` sets the first interval). A job that accounting does not report yet is looked up in the queue (`squeue`), so the lag right after `sbatch` does not end the wait. On a site with no accounting the queue is the only source: the job ending is the job leaving the queue, and the verdict then comes from `job_result`. Six failed queries in a row end the wait with an error that says the job may still be running. A job that neither accounting nor the queue knows after 20 s (`HPC_WAIT_ABSENT_MS`) ends the wait with "neither Slurm accounting nor the queue knows job N". Every poll goes to the cluster the call started on: a `cluster_switch` during the wait ends it with a message. A finished job also removes its completion watch, so the verdict is not repeated as a notice. Read-only; ownership-gated in agent mode.

**Parameters:** `job_id` (`12345`, a whole array, or one task `12345_3`), `timeout_s` (1 to 600, default 45; a value outside the range is refused: many clients cancel a tool call after about 60 s; call again if the answer is "STILL NOT FINISHED")

---

### job_result
Verdict for a finished job in one call: exit code and reason (`TIMEOUT`, `OUT_OF_MEMORY`, killed by a signal, node failure, cancelled by whom), runtime, memory peak against the request, the exit record the job wrote (`slurm-mcp-<id>.exit.json`, written by the wrapper in every script `slurm_submit` renders) and the last 20 log lines. `⚠` flags for the cases that look fine in a state column: a job that `COMPLETED` in a few seconds, with an empty log, with a traceback or `Killed` in the log tail, a job that `FAILED` within seconds (usually a setup error), memory far over-requested (it counts against your fair share), and a missing exit record. Read-only. Completion notices point here.

**Parameters:** `job_id` (`12345` or one array task `12345_3`)

---

### slurm_submit: retry safety and guards
`request_id` (optional, `[A-Za-z0-9_.-]{1,64}`): the idempotency key. Submitting again with the same id returns the existing job (`NOT SUBMITTED AGAIN ...`), also when the first answer was lost: an active job on the cluster whose `--comment` carries the id is found too. Without one, an id is derived from the whole request, and an identical job that is still active is not submitted a second time. `force_new: true` overrides. If the duplicate check cannot run, nothing is submitted. Every rendered script has `#SBATCH --comment=slurm-mcp:<HPC_TAG>:<request id>`, an EXIT trap that writes the exit record, and one log line with node, python and loaded modules.

---

### cluster_info
Get cluster partitions (`sinfo -s`), your jobs, a queue estimate, and a `Per-user limits` section (MaxTime / MaxJobsPU / MaxTRESPU per partition, from `scontrol show partition` + `sacctmgr show qos`). If `sacctmgr` fails, partition MaxTime is still shown and the section says "QoS limits unavailable". Association-level limits are not shown.

**Parameters:** None

---

### cluster_switch
Switch the active cluster (multi-cluster `HPC_HOST`). Omit `host` to list clusters. Existing watches keep polling their own cluster.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| host | string | ❌ | — | Cluster host to switch to |

---

## File Tools

### sync_files
Sync files between local and HPC via rsync (`rsync -avz --partial -e "ssh -o BatchMode=yes" -- <src> <dst>`; `--` stops option parsing, so a path can never become an rsync option).

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| direction | enum | ✅ | — | "upload" or "download" |
| local_path | string | ✅ | — | Local absolute path |
| remote_path | string | ✅ | — | Remote path on HPC |
| delete | boolean | ❌ | false | Delete extraneous files on destination |

---

## Workdir Tools

### workdir_set
Set HPC working directory for this terminal window.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| path | string | ✅ | — | Absolute path on HPC |

---

### workdir_get
Get HPC working directory for this terminal window.

**Parameters:** None

---

## Template Tools

### template_save
Save a reusable job template (stored in `~/.claude/slurm-templates.json`).

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| name | string | ✅ | — | Template name |
| partition | string | ❌ | — | Partition |
| gpus | number | ❌ | — | GPUs |
| mem | string | ❌ | — | Memory |
| time | string | ❌ | — | Time limit |
| cpus_per_task | number | ❌ | — | CPUs per task |
| preamble | string | ❌ | — | Extra shell lines injected after `HPC_PREAMBLE` and before `cd` |

---

### template_list
List saved templates.

**Parameters:** None

---

## Terminal (tmux) Tools

### terminal_start
Start a tmux session on the local machine.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| session | string | ❌ | hpc | Session name |
| command | string | ❌ | — | Initial command |

---

### terminal_read
Read tmux terminal content (last 100 lines).

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| session | string | ❌ | hpc | Session name |

---

### terminal_send
Send keys to tmux session.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| session | string | ❌ | hpc | Session name |
| keys | string | ✅ | — | Text, typed literally (`send-keys -l --`, so a leading `-` or the word "Enter" inside it is just text), or exactly one special key: `Enter`, `Tab`, `Escape`, `C-c` (alias `Ctrl-C`), `Up`, … Max 500 chars. |

---

### terminal_exec
Run an interactive command in tmux and return output.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| session | string | ❌ | hpc | Session name |
| command | string | ✅ | — | Command to run |
| wait | number | ❌ | 1000 | Ms to wait for output |

---

### terminal_stop
Kill a tmux session.

**Parameters:**
| Name | Type | Required | Default | Description |
|------|------|:---:|---------|-------------|
| session | string | ❌ | hpc | Session name |

---

## Reference

### guide
Read the built-in HPC usage guide, plus the file at `HPC_GUIDE_EXTRA` (appended under "Site-specific guide") when set, plus current watch status.

**Parameters:** None
