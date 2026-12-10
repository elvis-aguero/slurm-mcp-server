// What the tool puts into every script it renders, so a job can be recognised and judged later:
//   - a --comment tag (slurm-mcp:<tag>:<request id>): ownership for cancel, and recovery of a submit whose answer was lost;
//   - an EXIT trap that writes <outdir>/slurm-mcp-<jobid>.exit.json (exit code, elapsed, node): "exited 0 after 3 s" and
//     "killed by the time limit" are visible without reading a log;
//   - one environment line in the job log (node, python, loaded modules): login-node vs compute-node drift shows up there.
import { createHash } from 'node:crypto';

export const COMMENT_PREFIX = 'slurm-mcp:';
export const RE_TAG = /^[A-Za-z0-9_.-]{1,32}$/;
export const RE_REQUEST_ID = /^[A-Za-z0-9_.-]{1,64}$/;

export const commentFor = (tag, requestId) => `${COMMENT_PREFIX}${tag}:${requestId}`;
export function parseComment(c) {
  const m = /^slurm-mcp:([A-Za-z0-9_.-]{1,32}):([A-Za-z0-9_.-]{1,64})$/.exec(String(c || '').trim());
  return m ? { tag: m[1], requestId: m[2] } : null;
}
// jobId is "123" or, for an array task, "123_4" (the record is named after the array job and task)
export const exitRecordPath = (outputDir, jobId) => `${String(outputDir).replace(/\/+$/, '')}/slurm-mcp-${jobId}.exit.json`;

/** Same spec -> same id: a retry of an identical submit can be recognised. */
export function fingerprint(spec) {
  const h = createHash('sha256');
  h.update(JSON.stringify(Object.keys(spec).sort().map((k) => [k, spec[k] ?? null])));
  return `auto-${h.digest('hex').slice(0, 16)}`;
}

/** Lines placed right after the #SBATCH header (before the preamble), so a failing preamble still leaves a record. */
export function wrapperLines(outputDir) {
  const dir = String(outputDir).replace(/'/g, `'"'"'`);
  return [
    `__slm_t0=$(date +%s); __slm_out=$(cd '${dir}' 2>/dev/null && pwd || printf %s '${dir}')`,
    `__slm_rec() { __slm_rc=$?; trap - EXIT TERM; printf '{"job":"%s","exit":%d,"elapsed_s":%d,"node":"%s","finished":"%s"}\\n' "\${SLURM_JOB_ID:-}" "$__slm_rc" "$(( $(date +%s) - __slm_t0 ))" "$(hostname -s 2>/dev/null)" "$(date -u +%FT%TZ)" > "$__slm_out/slurm-mcp-\${SLURM_ARRAY_JOB_ID:-\${SLURM_JOB_ID:-x}}\${SLURM_ARRAY_TASK_ID:+_\$SLURM_ARRAY_TASK_ID}.exit.json" 2>/dev/null; exit $__slm_rc; }`,
    `trap __slm_rec EXIT; trap 'exit 143' TERM`,
  ];
}

/** One line in the job log, after the preamble and the cd: where it really runs and with what. */
export const envLine = () =>
  `echo "slurm-mcp: job=\${SLURM_JOB_ID:-} node=$(hostname -s 2>/dev/null) python=$(command -v python3 2>/dev/null || echo none) modules=\${LOADEDMODULES:-none} cwd=$PWD"`;
