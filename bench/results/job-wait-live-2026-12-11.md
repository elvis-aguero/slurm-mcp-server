# job_wait on real Oscar, read-only (2026-12-11)

One login node, one session, `oscar-campus`, key-only login. Only `sacct` and `squeue` ran. The jobs belong to another agent's runs; none was submitted, cancelled or changed.

| Call | Result | Time |
|---|---|---|
| `job_wait` on a finished job | Same verdict text as `job_result` (COMPLETED, memory peak, over-request flag) | 2.70 s (first call: opens the persistent shell) |
| `job_result` on the same job, next call | Identical text | 0.03 s |
| `job_wait` on a COMPLETING-then-done job | Verdict returned at once | 0.06 s |
| `job_wait` on a RUNNING job, timeout 4 s | `STILL NOT FINISHED after 4 s ... RUNNING` | 4.02 s |
| `job_wait` on a PENDING job, timeout 4 s | `STILL NOT FINISHED after 4 s ... PENDING` | 4.02 s |
| `job_wait` on an id that does not exist, `HPC_WAIT_ABSENT_MS=3000` | `neither Slurm accounting nor the queue knows job ...` | 14.4 s |
| `job_wait` on running jobs, timeouts 50, 90 and 100 s | Each ended at its timeout with `RUNNING`, real elapsed time reported | 50.03, 90.03, 100.03 s |

Not observed live: a job that changes from RUNNING to finished during a wait (every job I waited on stayed running). That path is covered by the fake-`ssh` tests only.
