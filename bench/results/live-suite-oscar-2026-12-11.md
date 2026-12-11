# Live test on Oscar, 2026-12-11 (five small jobs, one batch)

All jobs ran on compute nodes (the script refuses to run on a login node). Caps: 1 GB, 3 minutes, partition `batch` (the GPU job used `gpu`).

| Job | What | Result |
|---|---|---|
| A | `modules: [miniforge3]`, `conda_env: testyaml` | COMPLETED, exit 0; the log shows Python 3.12.10 from the env |
| B | `modules: [nosuchmod99]` | FAILED, exit 97, as designed |
| C | `exit 1` | FAILED, exit 1, verdict says so |
| D | array 1-3, task 2 fails | "2 ok / 1 failed of 3 tasks", names task 2 |
| E | 1 GPU, `nvidia-smi -L` | COMPLETED on a GPU node (44 s in the queue) |

Finding: the verdict log stopped after the scheduler banner for all jobs, because the parser treated the banner's closing `####...` line as a section marker. Fixed; job A re-run shows the full log.

Not tested live: cancel, multi-node jobs, `sync_files`, ACCESS / Bridges-2.
