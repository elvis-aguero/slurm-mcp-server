// State snapshot: what an agent needs to know right after (or before) it submits work, in ONE remote call.
//
// Silent failures this is meant to prevent:
//   - a job is accepted but never starts (QoS cap, full shared pool, impossible request): shows state + Slurm's pending reason in
//     plain words + estimated start, and says so when the reason means "will not start by itself";
//   - a shared pool (a condo) is full: shows pool-wide usage against its limit, not just the user's own jobs;
//   - the agent exceeds its fair share without noticing: shows own usage against the per-user cap;
//   - a query fails and the report looks like "no jobs": every error line is shown as an error, never as an empty section.
// Pure functions only (command builder, parser, formatter): the caller runs the command through the remote shell.

const q = (s) => `'${String(s).replace(/'/g, `'\"'\"'`)}'`;

/** One shell script (bash) whose output parseSnapshot() reads. `hooks` come from the operator, never from the agent. */
export function buildSnapshotCommand({ userQ, jobId = null, hooks = [] }) {
  if (jobId != null && !/^\d+$/.test(String(jobId))) throw new Error(`bad job id for snapshot: ${jobId}`);
  const L = [
    `echo '###mine'`,
    `squeue -u ${userQ} -h -o '%i|%j|%T|%M|%l|%L|%C|%m|%q|%R|%S' 2>&1`,
  ];
  if (jobId != null) L.push(`echo '###job'`, `squeue -j ${jobId} -h -o '%i|%T|%R|%S' 2>&1`);
  L.push(
    `for q in $(squeue -u ${userQ} -h -o '%q' 2>/dev/null | sort -u); do`,
    `  lim=$(sacctmgr -n -P show qos where name="$q" format=GrpTRES,MaxTRESPU,MaxJobsPU 2>&1 | head -3)`,
    `  echo "###qos $q"; echo "$lim"`,
    // Pool-wide usage only when the QoS has a pool limit: listing every running job of a big QoS is a heavy squeue that
    // sites ask users not to run, and without a pool limit there is nothing to compare it with.
    `  case "\${lim%%|*}" in ''|*error*|*rror:*) ;; *) echo '###qosrun'; squeue -q "$q" -h -t R -o '%C|%m' 2>&1 ;; esac`,
    `done`,
  );
  // Each hook runs in its own `bash -c '<quoted>'`: a malformed hook (unbalanced quote) breaks only its own output, never the script.
  for (const h of hooks) L.push(`echo '###hook'`, `echo ${q(h)}`, `bash -c ${q(h)} 2>&1 | head -30`);
  return L.join('\n');
}

export function memMB(s, cpus = 1) {
  const m = /^([\d.]+)\s*([KMGT]?)(?:B)?([nc]?)$/i.exec(String(s || '').trim());
  if (!m) return null;
  let v = parseFloat(m[1]);
  const u = (m[2] || 'M').toUpperCase();
  v *= { K: 1 / 1024, M: 1, G: 1024, T: 1024 * 1024 }[u];
  if (m[3].toLowerCase() === 'c') v *= cpus; // per-CPU request
  return v;
}

export function parseTresMap(s) {
  const o = {};
  for (const kv of String(s || '').split(',')) {
    const [k, v] = kv.split('=');
    if (k && v) o[k.trim()] = v.trim();
  }
  return o;
}

const ROW = 11;
export function parseSnapshot(text) {
  const sections = [];
  let cur = null;
  for (const line of String(text).split('\n')) {
    if (line.startsWith('###')) { cur = { head: line.slice(3).trim(), lines: [] }; sections.push(cur); } else if (cur && line.trim()) cur.lines.push(line);
  }
  const snap = { mine: [], job: null, qos: [], hooks: [], errors: [] };
  let lastQos = null;
  for (const s of sections) {
    if (s.head === 'mine') {
      for (const l of s.lines) {
        const f = l.split('|');
        if (f.length === ROW) snap.mine.push({ id: f[0], name: f[1], state: f[2], elapsed: f[3], limit: f[4], left: f[5], cpus: Number(f[6]) || 0, mem: f[7], qos: f[8], reason: f[9], start: f[10] });
        else { snap.errors.push(`squeue (own jobs): ${l.trim()}`); snap.mineFailed = true; }
      }
    } else if (s.head === 'job') {
      for (const l of s.lines) {
        const f = l.split('|');
        if (f.length === 4) snap.job = { id: f[0], state: f[1], reason: f[2], start: f[3] };
        else snap.errors.push(`squeue (new job): ${l.trim()}`);
      }
    } else if (s.head.startsWith('qos ')) {
      lastQos = { name: s.head.slice(4).trim(), grp: {}, perUser: {}, maxJobsPU: null, running: [], limitsError: null, poolQueried: false };
      const l = s.lines[0] || '';
      const f = l.split('|');
      if (f.length === 3) { lastQos.grp = parseTresMap(f[0]); lastQos.perUser = parseTresMap(f[1]); lastQos.maxJobsPU = f[2] ? Number(f[2]) || null : null; }
      else if (l) lastQos.limitsError = l.trim();
      snap.qos.push(lastQos);
    } else if (s.head === 'qosrun' && lastQos) {
      lastQos.poolQueried = true;
      for (const l of s.lines) {
        const f = l.split('|');
        if (f.length === 2 && /^\d+$/.test(f[0])) lastQos.running.push({ cpus: Number(f[0]), mem: f[1] });
        else snap.errors.push(`squeue (QoS ${lastQos.name}): ${l.trim()}`);
      }
    } else if (s.head === 'hook') {
      snap.hooks.push({ cmd: s.lines[0] || '', out: s.lines.slice(1) });
    }
  }
  return snap;
}

const WHY = {
  Priority: 'other jobs rank higher; it starts when resources free up',
  Resources: 'waiting for free resources',
  None: 'just submitted, not scheduled yet',
  QOSMaxCpuPerUserLimit: 'you are at your per-user CPU cap in this QoS; it starts when one of your jobs ends',
  QOSMaxJobsPerUserLimit: 'you are at your per-user job-count cap in this QoS; it starts when one of your jobs ends',
  QOSMaxMemoryPerUser: 'you are at your per-user memory cap in this QoS; it starts when one of your jobs ends',
  QOSGrpCpuLimit: 'the whole QoS (shared by all its users) is out of CPUs; it starts when anyone in it finishes a job',
  QOSGrpMemLimit: 'the whole QoS (shared by all its users) is out of memory',
  AssocGrpCpuLimit: 'your account is out of CPUs', AssocGrpMemLimit: 'your account is out of memory', AssocMaxJobsLimit: 'your account is at its job-count cap',
  Dependency: 'waiting for the job it depends on',
  ReqNodeNotAvail: 'a requested node is down, drained or reserved',
  JobHeldUser: 'held by the user (release it with scontrol release)', JobHeldAdmin: 'held by an administrator',
  BeginTime: 'waiting for its requested begin time',
};
// Reasons that mean the job will not start on its own: say so loudly.
const NEVER = {
  DependencyNeverSatisfied: 'its dependency failed or was cancelled, so it will never start: cancel it',
  PartitionTimeLimit: 'the requested time is over the partition limit, so it will never start: cancel and resubmit with less time',
  PartitionNodeLimit: 'the request is over the partition node limit, so it will never start',
  BadConstraints: 'the constraints cannot be met, so it will never start',
  InvalidAccount: 'the account is invalid for this user/partition, so it will never start',
  InvalidQOS: 'the QoS is invalid for this user, so it will never start',
  PartitionConfig: 'the request does not fit the partition configuration, so it will never start',
};
export const explainReason = (r) => {
  const k = String(r || '').replace(/[()]/g, '').split(/[,:]/)[0];
  if (NEVER[k]) return { text: NEVER[k], never: true };
  if (WHY[k]) return { text: WHY[k], never: false };
  return { text: k && k !== 'None' ? `Slurm reason: ${k}` : '', never: false };
};

// Slurm wraps some reasons in parentheses, e.g. (Dependency), (Priority): show them bare.
const bare = (r) => String(r || '').replace(/^\(|\)$/g, '');
const gb = (mb) => (mb >= 1024 * 1024 ? `${(mb / 1048576).toFixed(1)}T` : mb >= 1024 ? `${(mb / 1024).toFixed(mb >= 10240 ? 0 : 1)}G` : `${Math.round(mb)}M`);
const pct = (a, b) => (b > 0 ? Math.round((100 * a) / b) : null);

/** Human report + machine facts. `warnings` are the preemptive part: read them first. */
export function formatSnapshot(snap, { host = '', user = '', jobId = null, caps = null } = {}) {
  const warnings = [];
  const run = snap.mine.filter((j) => j.state === 'RUNNING');
  const pend = snap.mine.filter((j) => j.state === 'PENDING');
  const myCpu = run.reduce((a, j) => a + j.cpus, 0);
  const myMem = run.reduce((a, j) => a + (memMB(j.mem, j.cpus) || 0), 0);
  const reasons = {};
  for (const j of pend) reasons[bare(j.reason)] = (reasons[bare(j.reason)] || 0) + 1;
  const lines = [`=== state snapshot${user || host ? ` (${[user, host].filter(Boolean).join('@')})` : ''} ===`];
  if (snap.mineFailed) lines.push('Running: unknown | Pending: unknown (the squeue query for your jobs failed, see the warning below)');
  else lines.push(`Running: ${run.length} job(s), ${myCpu} CPU, ${gb(myMem)} mem | Pending: ${pend.length}${pend.length ? ` (${Object.entries(reasons).map(([r, n]) => `${r} x${n}`).join(', ')})` : ''}`);

  if (snap.mine.length) {
    const cols = ['JOB', 'NAME', 'STATE', 'ELAPSED', 'LIMIT', 'LEFT', 'CPU', 'MEM', 'QOS', 'NODE/REASON'];
    const rows = snap.mine.map((j) => [j.id, j.name.length > 28 ? j.name.slice(0, 27) + '…' : j.name, j.state, j.elapsed, j.limit, j.left, String(j.cpus), j.mem, j.qos, j.state === 'PENDING' ? `${bare(j.reason)}${j.start && j.start !== 'N/A' ? ` (est. ${j.start})` : ''}` : j.reason]);
    const w = cols.map((c, i) => Math.max(c.length, ...rows.map((r) => String(r[i]).length)));
    const fmt = (r) => r.map((c, i) => String(c).padEnd(w[i])).join('  ').trimEnd();
    lines.push(fmt(cols), ...rows.map(fmt));
    // What each distinct pending reason means, once, right under the table.
    for (const r of [...new Set(pend.map((j) => bare(j.reason)))]) { const ex = explainReason(r); if (ex.text) lines.push(`  ${r}: ${ex.text}`); }
  }

  for (const qs of snap.qos) {
    const allCpu = qs.running.reduce((a, r) => a + r.cpus, 0);
    const allMem = qs.running.reduce((a, r) => a + (memMB(r.mem, r.cpus) || 0), 0);
    const bits = [];
    const grpCpu = Number(qs.grp.cpu) || null;
    const grpMem = qs.grp.mem ? memMB(qs.grp.mem) : null;
    if (qs.poolQueried) {
      if (grpCpu) bits.push(`all users ${allCpu}/${grpCpu} CPU (${pct(allCpu, grpCpu)}%)`); else bits.push(`all users ${allCpu} CPU (no pool CPU limit)`);
      if (grpMem) bits.push(`${gb(allMem)}/${gb(grpMem)} mem (${pct(allMem, grpMem)}%)`);
    } else if (!qs.limitsError) bits.push('no pool limit (pool usage not queried)');
    const perCpu = Number(qs.perUser.cpu) || null;
    const mineHere = snap.mine.filter((j) => j.state === 'RUNNING' && j.qos === qs.name).reduce((a, j) => a + j.cpus, 0);
    bits.push(perCpu ? `you ${mineHere}/${perCpu} CPU per-user cap (${pct(mineHere, perCpu)}%)` : `you ${mineHere} CPU (no per-user CPU cap)`);
    if (qs.limitsError) bits.push(`limits unavailable: ${qs.limitsError.slice(0, 80)}`);
    lines.push(`QoS ${qs.name}: ${bits.join(' | ')}`);
    if (grpCpu && pct(allCpu, grpCpu) >= 90) warnings.push(`QoS ${qs.name} is ${pct(allCpu, grpCpu)}% full (${allCpu}/${grpCpu} CPU): new jobs will likely wait`);
    if (perCpu && pct(mineHere, perCpu) >= 80) warnings.push(`you are at ${pct(mineHere, perCpu)}% of your per-user CPU cap in ${qs.name}: more jobs will queue behind your own`);
  }

  if (caps) lines.push(`Configured caps (HPC_LIMITS): ${caps}`);
  if (jobId != null) {
    if (!snap.job) {
      warnings.push(`job ${jobId} is not in the queue right now: it already finished, failed or was cancelled. Check it with slurm_status ${jobId} before assuming success`);
      lines.push(`This job: ${jobId} left the queue already`);
    } else {
      const ex = explainReason(snap.job.reason);
      lines.push(`This job: ${snap.job.id} ${snap.job.state}${snap.job.state === 'PENDING' ? `, reason ${bare(snap.job.reason)}${snap.job.start && snap.job.start !== 'N/A' ? `, est. start ${snap.job.start}` : ''}` : snap.job.reason ? ` on ${snap.job.reason}` : ''}${ex.text && snap.job.state === 'PENDING' ? ` (${ex.text})` : ''}`);
      if (ex.never && snap.job.state === 'PENDING') warnings.push(`job ${snap.job.id} WILL NOT START by itself: ${ex.text}`);
    }
  }
  for (const j of pend) { const ex = explainReason(j.reason); if (ex.never && j.id !== snap.job?.id) warnings.push(`job ${j.id} WILL NOT START by itself: ${ex.text}`); }

  for (const h of snap.hooks) lines.push(`[${h.cmd}]`, ...h.out.map((l) => `  ${l}`));
  for (const e of snap.errors) warnings.push(`partial snapshot, a query failed: ${e.slice(0, 160)}`);
  if (warnings.length) lines.push('', ...warnings.map((w) => `⚠ ${w}`));
  return { text: lines.join('\n'), warnings, facts: { runningJobs: run.length, runningCpu: myCpu, pendingJobs: pend.length, job: snap.job } };
}
