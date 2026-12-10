# Remote-command cost on a Slurm login node, measured 2026-12-10

Method: one ssh master socket (own `ControlPath`, `ControlPersist`), then N sequential `ssh -o ControlPath=… <host> <cmd>`;
wall time per call from a laptop on the campus network. Key-only login. Read-only commands. 10–12 runs each, one login node per
run (load balancer), so absolute values vary with time of day. Medians.

## Where the time goes

| Remote command (warm master) | median | min–max |
|---|---|---|
| channel open + first byte from the login node's sshd (`ssh -W`, no user shell) | 18 ms | 16–20 |
| `true` | 1775 ms | 1672–2023 |
| `bash --login -c true` | 2910 ms | 2707–4034 |
| `squeue --version` | 1713 ms | 1615–2058 |
| `bash --login -c 'squeue --version'` | 3033 ms | 2803–3670 |
| sftp subsystem, `pwd` | 1864 ms | 1618–2097 |

Cluster-side timings (bash `time`, no network):

| Step | time |
|---|---|
| `source ~/.bashrc` (3 runs) | 1.05, 1.16, 1.08 s |
| `conda shell.bash hook` alone | 0.94 s |
| `source /etc/bashrc` | 0.08 s |
| `bash --login -c true` | 1.03 s |

Reading: the network is not the cost (18 ms). `sshd` starts the user's login shell for every command (and for the sftp
subsystem), bash reads `~/.bashrc`, and about 0.94 s of that is a `conda init` block with no interactive guard.
`bash --login -c` reads `~/.bash_profile` → `~/.bashrc` a second time, so the hook runs twice per call. About 0.6 s of the
1.7 s floor is not decomposed (session setup on the login node).

## Do not "just guard the rc file"

In a clean environment (`env -i`), the shell without the conda block resolves `python` to `/usr/bin/python`, has no `conda`
command and no `CONDA_*` variables. With the block, `python` is the conda base python and `conda` is a function. Non-interactive
commands and submitted jobs inherit that environment, so an interactive-only guard silently changes which python they run.
(A first diff that did not use `env -i` showed no difference, because the outer shell had already exported the variables.)

## Persistent remote shell (prototype measurement, not yet in the tool)

`ssh <host> 'bash --noprofile --norc -s'` kept open, commands framed with an end marker:

| | time |
|---|---|
| start (once) | 1932 ms |
| `squeue --version` | 10 ms (min 9, max 11) |
| `squeue` + `sacct` in one call | 38 ms |

The shell inherits the environment the outer login shell built: same `python`, same `CONDA_PREFIX` as a plain `ssh host cmd`
today. Functions are not inherited (`conda` is a file, not a function), which does not matter for `squeue`/`sbatch`.

Consequence for the tool: per-call cost is dominated by shell startup, so one long-lived remote shell per cluster beats both
batching alone and any rc-file change. File transfer cannot use the sftp subsystem to avoid the cost.
