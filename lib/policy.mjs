// Policy: hard caps on what the tool submits, and agent mode (what an agent may touch). Pure functions; index.mjs enforces.
//
// Limits come from HPC_LIMITS: a JSON object keyed by ssh host (or "*"), or "@/path/to/limits.json". Example:
//   {"*": {"partitions": ["batch"], "max_time": "24:00:00", "max_mem": "64G", "max_cpus": 16, "max_gpus": 1,
//          "max_array_tasks": 100, "max_active_jobs": 30, "max_active_cpus": 96}}
// A cap that is configured but cannot be checked (live usage unavailable) REFUSES the submit: fail closed.
import { posix, resolve, dirname, sep } from 'node:path';
import { realpathSync, existsSync } from 'node:fs';

const KEYS = ['partitions', 'max_time', 'max_mem', 'max_cpus', 'max_gpus', 'max_array_tasks', 'max_active_jobs', 'max_active_cpus', 'max_active_gpus', 'max_nodes', 'accounts', 'qos'];

/** @returns {{ok: true, limits: object|null} | {ok: false, error: string}} */
export function loadLimits(raw, { readFile }) {
  if (raw == null || String(raw).trim() === '') return { ok: true, limits: null };
  let text = String(raw).trim();
  try {
    if (text.startsWith('@')) text = readFile(text.slice(1));
    const obj = JSON.parse(text);
    if (obj === null || typeof obj !== 'object' || Array.isArray(obj)) return { ok: false, error: 'HPC_LIMITS must be a JSON object keyed by host (or "*")' };
    for (const [host, lim] of Object.entries(obj)) {
      if (lim === null || typeof lim !== 'object') return { ok: false, error: `HPC_LIMITS["${host}"] must be an object` };
      const bad = Object.keys(lim).filter((k) => !KEYS.includes(k));
      if (bad.length) return { ok: false, error: `HPC_LIMITS["${host}"]: unknown key ${bad.map((b) => JSON.stringify(b)).join(', ')} (allowed: ${KEYS.join(', ')}); a mistyped cap would silently not apply` };
    }
    return { ok: true, limits: obj };
  } catch (e) {
    return { ok: false, error: `HPC_LIMITS unreadable: ${e.message}` };
  }
}

export const limitsForHost = (limits, host) => (limits ? (limits[host] ?? limits['*'] ?? null) : null);

/** Count of tasks in an --array spec ("1-10", "1,3,5-7", "0-99:2", "1-100%5"); null when it cannot be read. */
export function arrayTaskCount(spec) {
  if (spec == null) return 1;
  const s = String(spec).replace(/%\d+$/, '');
  let n = 0;
  for (const part of s.split(',')) {
    const m = /^(\d+)(?:-(\d+)(?::(\d+))?)?$/.exec(part.trim());
    if (!m) return null;
    const a = Number(m[1]);
    if (m[2] == null) { n += 1; continue; }
    const b = Number(m[2]); const step = m[3] ? Number(m[3]) : 1;
    if (b < a || step < 1) return null;
    n += Math.floor((b - a) / step) + 1;
  }
  return n;
}

/**
 * @param lim     normalized limits for the host ({max_time: seconds, max_mem: MB, ...}) from normalizeLimits()
 * @param req     {partition, timeSec, memMB, cpus, gpus, arrayTasks}
 * @param active  {jobs, cpus} of the user right now, or null when it could not be read
 * @returns {string[]} violations (empty = allowed)
 */
export function checkRequest(lim, req, active) {
  if (!lim) return [];
  const v = [];
  if (lim.partitions && !lim.partitions.includes(req.partition)) v.push(`partition "${req.partition}" is not allowed (allowed: ${lim.partitions.join(', ')})`);
  if (lim.max_time != null && req.timeSec > lim.max_time) v.push(`time ${fmtSec(req.timeSec)} is over the cap ${fmtSec(lim.max_time)}`);
  // --mem and --gres are PER NODE. With ntasks but no nodes the node count is unknown: assume the worst (one node per task).
  const nodes = req.nodes ?? req.ntasks ?? 1;
  const totalMemMB = req.memMB * nodes;
  if (lim.max_mem != null && totalMemMB > lim.max_mem) v.push(`memory ${Math.round(req.memMB)} MB${nodes > 1 ? ` x ${nodes} node(s)${req.nodes == null ? ', nodes not given: counted as one per task; pass nodes' : ''}` : ''} is over the cap ${Math.round(lim.max_mem)} MB`);
  if (lim.max_nodes != null && nodes > lim.max_nodes) v.push(`${nodes} node(s) is over the cap ${lim.max_nodes}${req.nodes == null ? ' (nodes not given: counted as one per task)' : ''}`);
  const gpusPerJob = (req.gpus || 0) * nodes;
  if (lim.max_gpus != null && gpusPerJob > lim.max_gpus) v.push(nodes > 1 ? `${gpusPerJob} GPU(s) per job (${req.gpus || 0} per node x ${nodes} node(s)${req.nodes == null ? ', nodes not given: counted as one per task; pass nodes' : ''}) is over the cap ${lim.max_gpus}` : `${gpusPerJob} GPU(s) is over the cap ${lim.max_gpus}`);
  if (lim.accounts && req.account != null && !lim.accounts.includes(req.account)) v.push(`account "${req.account}" is not allowed (allowed: ${lim.accounts.join(', ')})`);
  if (lim.qos && req.qos != null && !lim.qos.includes(req.qos)) v.push(`qos "${req.qos}" is not allowed (allowed: ${lim.qos.join(', ')})`);
  const tasks = req.arrayTasks == null ? 1 : req.arrayTasks;
  if (req.arrayTasks === null && (lim.max_array_tasks != null || lim.max_active_jobs != null || lim.max_active_cpus != null || lim.max_active_gpus != null)) v.push('the array spec could not be read, so its size cannot be checked');
  if (lim.max_array_tasks != null && tasks > lim.max_array_tasks) v.push(`array of ${tasks} tasks is over the cap ${lim.max_array_tasks}`);
  // Slurm starts at least one task per node, and --cpus-per-task is per task: --nodes=8 alone is already 8 tasks.
  const taskCount = Math.max(req.ntasks || 0, req.nodes || 0, 1);
  const cpusPerTask = (req.cpus || 1) * taskCount;
  if (lim.max_cpus != null && cpusPerTask > lim.max_cpus) v.push(`${cpusPerTask} CPUs per task is over the cap ${lim.max_cpus}${taskCount > 1 ? ` (${taskCount} tasks x ${req.cpus || 1})` : ''}`);
  const totalGpus = gpusPerJob * tasks;
  if (lim.max_active_jobs != null || lim.max_active_cpus != null || lim.max_active_gpus != null) {
    if (!active) v.push('your current job count could not be read, and an active-jobs/CPUs/GPUs cap is configured: refusing instead of guessing');
    else {
      if (lim.max_active_jobs != null && active.jobs + tasks > lim.max_active_jobs) v.push(`${active.jobs} active job(s) + ${tasks} new is over the cap ${lim.max_active_jobs}`);
      if (lim.max_active_cpus != null && active.cpus + tasks * cpusPerTask > lim.max_active_cpus) v.push(`${active.cpus} active CPU(s) + ${tasks * cpusPerTask} new is over the cap ${lim.max_active_cpus}`);
      if (lim.max_active_gpus != null && (active.gpus || 0) + totalGpus > lim.max_active_gpus) v.push(`${active.gpus || 0} active GPU(s) + ${totalGpus} new (${gpusPerJob} per ${nodes > 1 ? 'job' : 'task'} x ${tasks}) is over the cap ${lim.max_active_gpus}`);
    }
  }
  return v;
}

export function normalizeLimits(lim, { parseTime, parseMem }) {
  if (!lim) return null;
  const o = { ...lim };
  if (o.max_time != null) { const s = parseTime(String(o.max_time)); if (s == null || !(s > 0)) throw new Error(`HPC_LIMITS max_time "${o.max_time}" is not a Slurm time`); o.max_time = s; }
  if (o.max_mem != null) { const m = parseMem(String(o.max_mem)); if (m == null || !(m > 0)) throw new Error(`HPC_LIMITS max_mem "${o.max_mem}" is not a memory size`); o.max_mem = m; }
  for (const k of ['max_cpus', 'max_gpus', 'max_nodes', 'max_array_tasks', 'max_active_jobs', 'max_active_cpus', 'max_active_gpus']) {
    if (o[k] != null && !(Number.isInteger(o[k]) && o[k] >= 0)) throw new Error(`HPC_LIMITS ${k} must be a non-negative integer`);
  }
  if (o.partitions != null && !(Array.isArray(o.partitions) && o.partitions.every((p) => typeof p === 'string'))) throw new Error('HPC_LIMITS partitions must be an array of strings');
  for (const k of ['accounts', 'qos']) if (o[k] != null && !(Array.isArray(o[k]) && o[k].every((p) => typeof p === 'string'))) throw new Error(`HPC_LIMITS ${k} must be an array of strings`);
  return o;
}

const fmtSec = (s) => { const d = Math.floor(s / 86400); const h = Math.floor((s % 86400) / 3600); const m = Math.floor((s % 3600) / 60); const x = s % 60; const p = (n) => String(n).padStart(2, '0'); return `${d ? `${d}-` : ''}${p(h)}:${p(m)}:${p(x)}`; };

// ---- agent mode -------------------------------------------------------------------------------------------------------
// An agent gets fixed verbs only. Tools that run arbitrary commands on the login node, or submit scripts whose resources the tool did not
// render, are not registered at all (not "registered but refusing"), so they are not even listed.
export const AGENT_DENIED_TOOLS = new Set([
  'ssh_exec', 'ssh_interactive', 'terminal_start', 'terminal_read', 'terminal_send', 'terminal_exec', 'terminal_stop',
  'slurm_submit_file', 'template_save',
]);
// session_* are NOT denied: a session holds a compute node, session_start goes through the same capped, tagged submit as slurm_submit,
// session_stop and session_list see only the sessions this tool started, and session_exec runs on the held node, never the login node
// (its location check refuses a step that landed elsewhere). session_exec is still an arbitrary command on that node: agent mode is a guardrail.

/** Is `p` (remote path) inside `workdir`? Absolute paths only: `~`, relative paths and `..` escapes are refused. */
export function confinedPath(workdir, p) {
  if (!workdir) return { ok: false, reason: 'agent mode: HPC_AGENT_ROOT is not set' };
  const s = String(p ?? '');
  // A NUL (or any control character) can be dropped or reinterpreted by a later layer, so the path the check saw would not be the path used.
  if (/[\u0000-\u001f\u007f]/.test(s)) return { ok: false, reason: 'agent mode: the path contains a control character' };
  if (!s.startsWith('/')) return { ok: false, reason: `agent mode: "${s}" must be an absolute path inside ${workdir} ("~" and relative paths are not allowed; run workdir_set first)` };
  const n = posix.normalize(s).replace(/\/+$/, '') || '/';
  const w = posix.normalize(workdir).replace(/\/+$/, '') || '/';
  if (n === w || n.startsWith(w + '/')) return { ok: true };
  return { ok: false, reason: `agent mode: "${s}" is outside ${workdir}` };
}

/** `#SBATCH` lines inside the user's script would be read by sbatch and could override the capped resources. */
export const hasSbatchDirective = (script) => /^\s*#\s*SBATCH\b/im.test(String(script));

/**
 * Is the LOCAL path `p` inside `root`? Resolved through symlinks: the longest existing prefix is realpath'ed, so a symlink
 * inside the root that points outside it does not pass. `p` may not exist yet (a download target).
 */
export function confinedLocal(root, p) {
  if (!root) return { ok: false, reason: 'agent mode: HPC_AGENT_LOCAL_ROOT is not set' };
  const s = String(p ?? '');
  if (/[\u0000-\u001f\u007f]/.test(s)) return { ok: false, reason: 'agent mode: the path contains a control character' };
  if (!s.startsWith('/')) return { ok: false, reason: `agent mode: local path "${s}" must be absolute` };
  const real = (x) => {
    let cur = resolve(x); const tail = [];
    while (!existsSync(cur)) { tail.unshift(cur.slice(dirname(cur).length + (dirname(cur) === '/' ? 0 : 1))); const up = dirname(cur); if (up === cur) break; cur = up; }
    let base; try { base = realpathSync(cur); } catch { return null; }
    return tail.length ? resolve(base, ...tail) : base;
  };
  const r = real(root); const x = real(s);
  if (!r || !x) return { ok: false, reason: `agent mode: cannot resolve "${s}"` };
  if (x === r || x.startsWith(r.endsWith(sep) ? r : r + sep)) return { ok: true, path: x };
  return { ok: false, reason: `agent mode: local path "${s}" is outside ${root}` };
}

/** GPUs in a squeue %b (gres) value: "gres/gpu:2", "gpu:a100:4", "gres/gpu=1", "gpu"; 0 for none/N/A. */
export function gresGpuCount(s) {
  let n = 0;
  for (const item of String(s || '').split(',')) {
    if (!/gpu/i.test(item)) continue;
    const m = /gpu(?::[A-Za-z0-9_.-]+)?[:=](\d+)/i.exec(item);
    n += m ? Number(m[1]) : 1;
  }
  return n;
}

/** One line for the snapshot: the caps configured for this host, as the operator wrote them. */
export function describeLimits(lim) {
  if (!lim) return null;
  const names = { partitions: 'partitions', max_time: 'time <=', max_mem: 'mem <=', max_cpus: 'CPUs per task <=', max_gpus: 'GPUs per task <=', max_array_tasks: 'array tasks <=', max_active_jobs: 'active jobs <=', max_active_cpus: 'active CPUs <=', max_active_gpus: 'active GPUs <=', max_nodes: 'nodes <=', accounts: 'accounts', qos: 'qos' };
  const parts = Object.entries(lim).filter(([k]) => names[k]).map(([k, v]) => (Array.isArray(v) ? `${k} ${v.join('/')}` : `${names[k]} ${v}`));
  return parts.length ? parts.join(', ') : null;
}
