# First real submit on Oscar (2026-12-11), supervised

One tiny job through the real server in agent mode, with caps (`partitions: [batch]`, 10 min, 2G, 2 CPUs, no GPU, one node, active-usage caps with large headroom, `accounts: [default]`). One attempt, not iterated. The user granted a one-off exception for this single job.

Job: partition `batch`, account `default` (the personal association, not a lab condo), `--time=00:05:00 --mem=1G --cpus-per-task=1 --nodes=1`, a script that aborts if the node name starts with `login`, prints node and job id, sleeps 20 s. Output under a new directory in the user's scratch. The script was rendered against the fake `ssh` first, checked with `bash -n`, and its target path was confirmed not to exist.

| What | Observed on Oscar |
|---|---|
| `slurm_submit ... wait_s=150` | One call, 25.05 s for a 20 s job: submitted, waited through PENDING/RUNNING, returned the verdict |
| Where it ran | A compute node (`nodeNNNN`), not a login node |
| Accounting (`sacct`, read independently) | `COMPLETED 0:0`, elapsed 20 s, account `default`, partition `batch`, QOS `priority`, 1 CPU, 1G requested |
| `--comment` tag | `slurm-mcp:livetest:livetest-20261211-a` stored on the job |
| Exit record | `{"exit":0,"elapsed_s":20,"node":"nodeNNNN",...}` written by the wrapper trap |
| Environment line in the log | Present: node, `python3` path, modules, cwd |
| `squeue -o '%i\|%T\|%C\|%b\|%D\|%k'` (used by the caps) | Parses: 43 of 43 rows have 6 fields; a job without a comment shows `(null)` |
| Left in the queue afterwards | Nothing |

**Bug found only by the real file system.** The verdict's "Log (last lines)" showed only the scheduler prolog (9 lines), although the job had finished and the complete log (669 bytes, with the tool's environment line and the script's own output) was on disk. The log's last write and the job's end happened within the same second as the read: the network file system had not delivered the rest yet. Fixed: for a finished job this tool submitted, a short log without the first line the wrapper writes is read again (up to two more times, 2 s apart, `HPC_LOG_RETRY_MS`); if it is still short, the verdict says "the log may be incomplete ... call job_result again". The fake-`ssh` test (`FAKE_RESULT_LOG_LAG`) covers the retry; the fix was not re-run live, to avoid a second submit.

Not exercised live: the retry guard (the ledger lived in a throwaway HOME), cancel, arrays, GPUs, a job that fails.
