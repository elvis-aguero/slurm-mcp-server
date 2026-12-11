# Live session test on Oscar, 2026-12-11

One held node (batch partition, 1 CPU, 2 GB, 8 minutes), commands run with `srun --overlap`. Node name and account removed.

| Step | Result |
|---|---|
| session_start (queue + environment capture) | RUNNING in 6.6 s (first run), 27.8 s (second run, includes the capture) |
| hostname, `$CONDA_DEFAULT_ENV`, python | node host, env `testyaml`, Python 3.12.10 |
| `module` inside a command | a shell function; `module list` shows the loaded module |
| `cd /tmp` then `pwd` in the next call | `/tmp` (the working directory carries over) |
| `exit 7` | exit 7 reported, `isError` |
| `sleep 20` with `timeout_s: 3` | killed, "TIMED OUT after 3 s" (exit 124) |
| session_stop, then session_list | cancelled; no open sessions |

Cost per command, measured on the node (mean of 5, inside one ssh call):

| Variant | Seconds |
|---|---|
| `srun true` | 0.26 |
| `srun bash -c true` | 0.26 |
| `srun bash -l -c true` (Oscar login profile) | 2.10 |
| login shell + `module load` + `conda activate` each time | 4.64 |
| source a saved environment file, no profile | 0.26 |

The first version ran a login shell per command: 5 s per command. The saved environment brings it to 0.3 s per command (measured through the tool: 0.28 to 0.40 s).
