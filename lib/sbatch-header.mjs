// The #SBATCH header of an existing script, read for the caps (HPC_LIMITS) that slurm_submit_file checks before it submits.
// Fail closed: a directive that is not recognised, or whose value cannot be read, is a problem that names it; the caller refuses.
// Only the header counts: sbatch ignores #SBATCH lines after the first command.

const VALUE_OPTS = new Map([
  ['-p', 'partition'], ['--partition', 'partition'], ['-t', 'time'], ['--time', 'time'], ['--mem', 'mem'], ['--mem-per-cpu', 'memPerCpu'],
  ['-c', 'cpus'], ['--cpus-per-task', 'cpus'], ['-n', 'ntasks'], ['--ntasks', 'ntasks'], ['-N', 'nodes'], ['--nodes', 'nodes'],
  ['--gres', 'gres'], ['-G', 'gpus'], ['--gpus', 'gpus'], ['--gpus-per-node', 'gpusPerNode'], ['--gpus-per-task', 'gpusPerTask'],
  ['-a', 'array'], ['--array', 'array'], ['-A', 'account'], ['--account', 'account'], ['-q', 'qos'], ['--qos', 'qos'],
]);
// Options with a value that do not change what the caps measure.
const IGNORED_VALUE_OPTS = new Set([
  '-J', '--job-name', '-o', '--output', '-e', '--error', '-D', '--chdir', '-d', '--dependency', '--mail-type', '--mail-user', '--export',
  '--comment', '-C', '--constraint', '--signal', '--nice', '--begin', '--ntasks-per-node', '--open-mode', '--mem-bind', '-x', '--exclude',
  '-w', '--nodelist', '--licenses', '-L', '--get-user-env', '--export-file', '--cpu-freq', '--hint', '--threads-per-core', '--time-min',
]);
const IGNORED_FLAGS = new Set(['--requeue', '--no-requeue', '--parsable', '-Q', '--quiet', '--no-kill', '-k', '--verbose', '-v']);

function tokens(rest) {
  const out = [];
  const re = /"([^"]*)"|'([^']*)'|(\S+)/g;
  for (let m; (m = re.exec(rest));) out.push(m[1] ?? m[2] ?? m[3]);
  return out;
}

/** The directives of the header: [{ flag, value, line }] and the problems found while reading them. */
export function readHeader(text) {
  const directives = []; const problems = [];
  for (const raw of String(text || '').split('\n')) {
    const line = raw.trim();
    if (!line || (line.startsWith('#') && !/^#SBATCH\b/.test(line))) continue;   // blank, shebang and comments
    if (!/^#SBATCH\b/.test(line)) break;                                        // the first command ends the header
    const toks = tokens(line.replace(/^#SBATCH\s*/, '').replace(/\s+#.*$/, ''));
    for (let i = 0; i < toks.length; i++) {
      const t = toks[i];
      let flag = t; let value = null;
      const eq = /^(--[\w-]+)=(.*)$/.exec(t);
      if (eq) { flag = eq[1]; value = eq[2]; }
      else if (/^-[A-Za-z]./.test(t) && !t.startsWith('--')) { flag = t.slice(0, 2); value = t.slice(2); }
      else if (VALUE_OPTS.has(t) || IGNORED_VALUE_OPTS.has(t)) { value = toks[++i] ?? null; }
      directives.push({ flag, value, line });
    }
  }
  return { directives, problems };
}

/**
 * The request a script's header makes, in the shape checkRequest takes, plus what is missing and what cannot be checked.
 * `parseTime(str)` returns seconds or null; `parseMem(str)` returns MB or null; `gresGpuCount(str)` counts GPUs of a gres string.
 */
export function requestFromHeader(text, { parseTime, parseMem, gresGpuCount, arrayTaskCount, defaultPartition = null }) {
  const { directives } = readHeader(text);
  const problems = []; const v = {};
  for (const d of directives) {
    if (VALUE_OPTS.has(d.flag)) {
      if (d.value == null || d.value === '') { problems.push(`"${d.line}": ${d.flag} has no value`); continue; }
      v[VALUE_OPTS.get(d.flag)] = d.value;                                          // a repeated option: the last one wins, as in sbatch
    } else if (IGNORED_VALUE_OPTS.has(d.flag) || IGNORED_FLAGS.has(d.flag)) {
      continue;
    } else {
      problems.push(`directive ${d.flag}${d.value != null ? `=${d.value}` : ''} is not recognised, so its effect on the caps cannot be checked`);
    }
  }
  const num = (s, what) => { const n = Number(s); if (!Number.isInteger(n) || n < 0) { problems.push(`${what} "${s}" is not a whole number`); return null; } return n; };
  const partitions = v.partition ? v.partition.split(',').map((x) => x.trim()).filter(Boolean) : (defaultPartition ? [defaultPartition] : [null]);
  const timeSec = v.time != null ? parseTime(v.time) : null;
  if (v.time != null && !(timeSec > 0)) problems.push(`time "${v.time}" cannot be read (0 means no limit to Slurm)`);
  const cpus = v.cpus != null ? num(v.cpus, 'cpus-per-task') : 1;
  const ntasks = v.ntasks != null ? num(v.ntasks, 'ntasks') : 1;
  const nodes = v.nodes != null ? (/^\d+$/.test(v.nodes) ? Number(v.nodes) : (problems.push(`nodes "${v.nodes}" is not a whole number`), null)) : 1;
  let memMB = null;
  if (v.mem != null) { memMB = parseMem(v.mem); if (!(memMB > 0)) problems.push(`mem "${v.mem}" cannot be read (0 means all the memory of the node)`); }
  else if (v.memPerCpu != null) { const per = parseMem(v.memPerCpu); if (!(per > 0)) problems.push(`mem-per-cpu "${v.memPerCpu}" cannot be read`); else memMB = per * (cpus ?? 1) * (ntasks ?? 1); }
  let gpus = 0;
  if (v.gres != null) gpus += gresGpuCount(v.gres);
  if (v.gpusPerNode != null) gpus += gresGpuCount(`gpu:${v.gpusPerNode}`.replace(/^gpu:gpu:/, 'gpu:'));
  if (v.gpusPerTask != null) gpus += gresGpuCount(`gpu:${v.gpusPerTask}`) * (ntasks ?? 1);
  if (v.gpus != null) gpus += gresGpuCount(`gpu:${v.gpus}`);
  const arrayTasks = v.array != null ? arrayTaskCount(v.array) : 1;
  if (v.array != null && arrayTasks == null) problems.push(`array "${v.array}" cannot be read`);
  return {
    problems, partitions,
    missingTime: v.time == null, missingMem: v.mem == null && v.memPerCpu == null,
    request: { timeSec, memMB, cpus, gpus, arrayTasks, account: v.account ?? null, qos: v.qos ?? null, nodes, ntasks },
  };
}
