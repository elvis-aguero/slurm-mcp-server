// job_result: one remote call, one verdict. The silent failures it is for: a job that "completed" in 3 s, one that exited 0 with an
// empty log, one killed by the memory or time limit (state text alone is easy to skim past), one that Slurm ended for reasons
// that are not the code's fault, and a log whose tail shows an error the script swallowed.
import { memMB } from './snapshot.mjs';

const q = (s) => `'${String(s).replace(/'/g, `'"'"'`)}'`;

export function buildResultCommand({ jobId, logPath = null, exitPath = null }) {
  if (!/^\d+(?:_\d+)?$/.test(String(jobId))) throw new Error(`bad job id: ${jobId}`);
  const L = [
    `echo '###sacct'`,
    `sacct -j ${jobId} -n -P -o JobID,State,ExitCode,Elapsed,Timelimit,ReqMem,MaxRSS,NodeList,AllocCPUS 2>&1`,
    `echo '###scontrol'`,
    `scontrol show job -o ${jobId} 2>&1 | head -c 1500`,
  ];
  if (exitPath) L.push(`echo '###exit'`, `cat ${q(exitPath)} 2>&1 | head -c 1500`);
    if (logPath) L.push(`echo '###log'`, `tail -n 20 ${q(logPath)} 2>&1 | cut -c1-300`);
  return L.join('\n');
}

export function secs(t) {
  const m = /^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)(?:\.\d+)?$/.exec(String(t || '').trim());
  if (!m) return null;
  const d = Number(m[1] || 0), h = Number(m[2] || 0);
  return d * 86400 + h * 3600 + Number(m[3]) * 60 + Number(m[4]);
}

export function parseResult(text) {
  const sec = {}; let cur = null;
  for (const line of String(text).split('\n')) {
    // Only our own four markers start a section. A job log can hold lines that start with ### (Oscar's prolog banner ends with a line of #),
    // and those must stay log text: live, such a line cut every log short after the banner.
    const mk = /^###(sacct|scontrol|exit|log)\s*$/.exec(line);
    if (mk) { cur = mk[1]; sec[cur] = []; } else if (cur) sec[cur].push(line);
  }
  const r = { alloc: null, maxRssMB: null, sacctError: null, scontrol: null, exitRecord: null, exitError: null, log: null, logError: null };
  let maxRss = null;
  for (const l of (sec.sacct || []).filter((x) => x.trim())) {
    const f = l.split('|');
    if (f.length !== 9) { r.sacctError = l.trim(); continue; }
    const row = { id: f[0], state: f[1], exit: f[2], elapsed: f[3], limit: f[4], reqMem: f[5], maxRss: f[6], node: f[7], cpus: Number(f[8]) || 1 };
    if (!row.id.includes('.')) { if (!r.alloc) r.alloc = row; } else if (row.maxRss) { const m = memMB(row.maxRss); if (m != null && (maxRss == null || m > maxRss)) maxRss = m; }
  }
  r.maxRssMB = maxRss;
  const sc = (sec.scontrol || []).join(' ').trim();
  if (sc.includes('JobState=')) r.scontrol = Object.fromEntries([...sc.matchAll(/(\w+)=(\S*)/g)].map((m) => [m[1], m[2]]));
  else if (sc) r.scontrolMsg = sc.slice(0, 200);
  if (sec.exit) {
    const t = sec.exit.join('\n').trim();
    try { r.exitRecord = JSON.parse(t); } catch { r.exitError = t.slice(0, 160) || 'empty'; }
  }
  if (sec.log) {
    const lines = sec.log.filter((x, i, a) => !(i === a.length - 1 && x === ''));
    if (lines.length && /^tail: cannot open|No such file|Permission denied/.test(lines[0])) r.logError = lines[0].trim(); else r.log = lines;
  }
  return r;
}

const LOG_PATTERNS = [
  [/Traceback \(most recent call last\)/, 'a Python traceback'], [/\bKilled\b/, '"Killed" (usually the memory limit)'], [/Segmentation fault/i, 'a segmentation fault'],
  [/out of memory|OutOfMemory|CUDA error|std::bad_alloc/i, 'an out-of-memory error'], [/slurmstepd: error/, 'a slurmstepd error'], [/command not found/, '"command not found"'],
  [/No such file or directory/, '"No such file or directory"'], [/ModuleNotFoundError|ImportError/, 'a failed import'],
];

const ACTIVE_STATES = ['PENDING', 'RUNNING', 'CONFIGURING', 'COMPLETING', 'SUSPENDED', 'REQUEUED'];

/**
 * A finished job of ours whose log is short and lacks the first line the wrapper writes ("slurm-mcp: job=..."). Seen on real Oscar:
 * the job state is COMPLETED, but the log read right after still held only the scheduler's prolog (the network file system had not
 * delivered the rest yet). It is also what a job that stopped before that line looks like, so callers re-read, then say both.
 */
export function logLooksIncomplete(p, ours) {
  if (!ours || !p?.alloc || !p.log) return false;
  const state = String(p.alloc.state || '').split(/\s+/)[0].toUpperCase();
  if (!state || ACTIVE_STATES.includes(state)) return false;
  return p.log.length < 20 && !p.log.some((l) => l.startsWith('slurm-mcp: job='));
}

export function diagnose(p, { jobId, minSeconds = 10, logExpected = false, exitExpected = false, logIncomplete = false } = {}) {
  const flags = []; let headline;
  const a = p.alloc;
  const sc = p.scontrol;
  const state = (a?.state || sc?.JobState || '').split(/\s+/)[0].toUpperCase();
  const exitStr = a?.exit || sc?.ExitCode || '';
  const [code, sig] = exitStr.split(':').map((x) => Number(x));
  const elapsed = a?.elapsed || sc?.RunTime || '';
  const es = secs(elapsed);
  const reqMB = a?.reqMem ? memMB(a.reqMem, a.cpus) : null;
  const peak = p.maxRssMB;
  const mem = peak != null && reqMB ? ` | memory peak ${fmtMB(peak)} of ${fmtMB(reqMB)} requested` : '';
  if (!state) {
    headline = `UNKNOWN: no accounting record${p.sacctError ? ` (${p.sacctError.slice(0, 100)})` : ''} and Slurm no longer lists the job`;
    flags.push('cannot tell whether job ' + jobId + ' ran: check slurm_status and the log by hand');
  } else if (['PENDING', 'RUNNING', 'CONFIGURING', 'COMPLETING', 'SUSPENDED', 'REQUEUED'].includes(state)) {
    headline = `NOT FINISHED: ${state}${elapsed ? ` (running ${elapsed})` : ''}`;
  } else if (state === 'COMPLETED') {
    headline = `COMPLETED${es != null ? ` in ${elapsed}` : ''}, exit ${Number.isFinite(code) ? code : '?'}`;
    if (es != null && es < minSeconds && !logIncomplete) flags.push(`finished in ${es} s: too fast to have done real work; read the log before trusting it`);
    if (Number.isFinite(code) && code !== 0) flags.push(`state is COMPLETED but the exit code is ${code}`);
    if (p.exitRecord && Number(p.exitRecord.exit) !== 0) headline += `, BUT the job's own exit record says exit ${p.exitRecord.exit}`;
  } else if (state === 'TIMEOUT') {
    headline = `TIMED OUT at the ${a?.limit || sc?.TimeLimit || 'time limit'}`;
    flags.push('killed by the time limit: raise the time, or make the job checkpoint');
  } else if (state === 'OUT_OF_MEMORY') {
    headline = `OUT OF MEMORY${reqMB ? ` (requested ${fmtMB(reqMB)})` : ''}`;
    flags.push('killed for using more memory than requested: raise the memory request');
  } else if (state === 'FAILED') {
    headline = `FAILED: exit code ${Number.isFinite(code) ? code : '?'}${sig ? `, killed by signal ${sig}` : ''}${es != null ? ` after ${elapsed}` : ''}`;
    if (peak != null && reqMB && peak >= 0.95 * reqMB) flags.push(`peak memory ${fmtMB(peak)} reached ${Math.round((100 * peak) / reqMB)}% of the request: probably the memory limit`);
    if (es != null && es < minSeconds && !(peak != null && reqMB && peak >= 0.95 * reqMB)) flags.push(`failed after ${es} s: almost always a setup error (bad path, missing module or file, failed import): read the first lines of the log`);
  } else if (state === 'CANCELLED') {
    headline = `CANCELLED${(a?.state || '').replace(/^CANCELLED/, '')}${es != null ? ` after ${elapsed}` : ''}`;
  } else if (['NODE_FAIL', 'BOOT_FAIL', 'DEADLINE', 'PREEMPTED'].includes(state)) {
    headline = `${state}: ended by the cluster, not by the code`;
    flags.push('the job code did not fail: resubmit (same request_id will return the old job: use a new one)');
  } else {
    headline = `${state}${es != null ? ` after ${elapsed}` : ''}`;
  }
  const done = state && !['PENDING', 'RUNNING', 'CONFIGURING', 'COMPLETING', 'SUSPENDED', 'REQUEUED'].includes(state);
  if (done) {
    if (p.exitRecord && state === 'COMPLETED' && Number(p.exitRecord.exit) !== 0) flags.push(`the exit record says exit ${p.exitRecord.exit}`);
    if (!p.exitRecord && exitExpected && state !== 'COMPLETED') flags.push(`no exit record${p.exitError ? ` (${p.exitError})` : ''}: the job was killed hard (memory, node loss), or its script replaced the shell with exec or reset the EXIT trap`);
    if (p.log && p.log.length === 0 && state === 'COMPLETED') flags.push('the log is empty: the job produced no output at all');
    if (p.logError && logExpected) flags.push(`log not readable: ${p.logError}`);
    if (logIncomplete) flags.push('the log may be incomplete: the first line this tool writes ("slurm-mcp: job=") is missing. Either the job stopped before reaching it (read the lines above), or the file system has not delivered the whole log yet: call job_result again in a few seconds');
    if (p.log && p.log.length) {
      const text = p.log.join('\n');
      const hits = LOG_PATTERNS.filter(([re]) => re.test(text)).map(([, d]) => d);
      if (hits.length) flags.push(`the last log lines contain ${hits.join(', ')}`);
    }
    if (state === 'COMPLETED' && peak != null && reqMB && reqMB >= 8192 && peak < 0.1 * reqMB) flags.push(`memory over-requested: peak ${fmtMB(peak)} of ${fmtMB(reqMB)} (this counts against your fair share)`);
  }
  const lines = [`=== job ${jobId} result ===`, `Verdict: ${headline}`];
  const facts = [];
  if (a) facts.push(`state ${a.state}`, `elapsed ${a.elapsed} of ${a.limit}`, a.node && a.node !== '' ? `node ${a.node}` : null);
  const f = facts.filter(Boolean).join(' | ');
  if (f || mem) lines.push(`${f}${mem}`);
  if (p.exitRecord) lines.push(`Exit record: exit ${p.exitRecord.exit} after ${p.exitRecord.elapsed_s} s on ${p.exitRecord.node}`);
  if (p.log && p.log.length) lines.push('Log (last lines):', ...p.log.map((l) => `  ${l}`));
  if (flags.length) lines.push('', ...flags.map((x) => `⚠ ${x}`));
  const bad = !['COMPLETED', 'NOT FINISHED'].some((k) => headline.startsWith(k)) || flags.length > 0;
  return { text: lines.join('\n'), headline, flags, ok: !bad };
}

const fmtMB = (mb) => (mb >= 1048576 ? `${(mb / 1048576).toFixed(1)}T` : mb >= 1024 ? `${(mb / 1024).toFixed(mb >= 10240 ? 0 : 1)}G` : `${Math.round(mb)}M`);
