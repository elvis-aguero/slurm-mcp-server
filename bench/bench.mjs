// Offline benchmark for the MCP server. No network: the fake `ssh` in test/fake-bin answers.
// What it measures (all with background pollers silenced, so numbers are per tool call):
//   roundtrips  how many local ssh processes one tool call starts (remote commands vs local probes)
//   fixed       median wall time of a tool call when the remote answers at once (pure server overhead)
//   concurrent  wall time of N tool calls sent together while each remote command takes DELAY ms
//   blocking    latency of a cheap local tool while a slow remote call is in flight
// Usage: node bench/bench.mjs [--out bench/results/<name>.json] [--delay 200] [--n 8] [--reps 30]
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname, delimiter } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const FAKE_BIN = join(ROOT, 'test', 'fake-bin');
const arg = (k, d) => { const i = process.argv.indexOf(k); return i > 0 ? process.argv[i + 1] : d; };
const DELAY = Number(arg('--delay', 200));
const N = Number(arg('--n', 8));
const REPS = Number(arg('--reps', 30));
const OUT = arg('--out', null);
const SHELL = arg('--shell', 'legacy');            // legacy | persistent  (HPC_SHELL)
const LOGIN_MS = Number(arg('--login-ms', 0));      // simulated login-shell startup: per command (legacy) / once per shell (persistent)

async function start({ delay = 0 } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'slurm-bench-'));
  const home = join(dir, 'home'); mkdirSync(home, { recursive: true });
  const log = join(dir, 'fake.log');
  const env = {
    ...process.env, PATH: `${FAKE_BIN}${delimiter}${process.env.PATH}`, HOME: home,
    HPC_HOST: 'fake', HPC_USER: 'u', SLURM_ACCOUNT: 'acct', HPC_PREAMBLE: 'module load x',
    FAKE_SCENARIO: 'normal', FAKE_LOG: log, FAKE_DELAY_MS: String(delay), FAKE_LOGIN_MS: String(LOGIN_MS), HPC_SHELL: SHELL,
    SLURM_MCP_POLL_MS: '3600000', // silence the background poller
  };
  for (const k of ['NOTIFY_WEBHOOK', 'HPC_RESOURCE_LOG', 'SLURM_MCP_NO_START', 'SLURM_DEFAULT_PARTITION', 'SLURM_DEFAULT_GPUS']) delete env[k];
  const child = spawn(process.execPath, [join(ROOT, 'index.mjs')], { env, stdio: ['pipe', 'pipe', 'pipe'] });
  let buf = ''; const pending = new Map(); let nextId = 1; let stderr = '';
  child.stderr.on('data', d => { stderr += d; });
  child.stdout.on('data', d => {
    buf += d; let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, i); buf = buf.slice(i + 1);
      if (!line.trim()) continue;
      const m = JSON.parse(line);
      if (m.id != null && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
    }
  });
  const rpc = (method, params) => new Promise((res, rej) => {
    const id = nextId++;
    const t = setTimeout(() => { pending.delete(id); rej(new Error(`timeout ${method}\n${stderr.slice(-400)}`)); }, 60_000);
    pending.set(id, m => { clearTimeout(t); res(m); });
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
  });
  const call = async (name, args = {}) => {
    const r = await rpc('tools/call', { name, arguments: args });
    if (r.error) throw new Error(`${name}: ${JSON.stringify(r.error)}`);
    return { text: (r.result.content || []).map(c => c.text).join('\n'), isError: !!r.result.isError };
  };
  await rpc('initialize', { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'bench', version: '1' } });
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
  const entries = () => (existsSync(log) ? readFileSync(log, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse) : []);
  const stop = () => new Promise(res => { child.once('exit', res); child.stdin.end(); setTimeout(() => child.kill('SIGKILL'), 3000); });
  return { call, entries, stop };
}

const kind = e => (e.argv.includes('-O') || e.argv.includes('-G') ? 'probe' : e.argv[0] === undefined ? 'other' : /rsync/.test(e.argv.join(' ')) ? 'rsync' : 'remote');
const median = a => { const s = [...a].sort((x, y) => x - y); return s[Math.floor(s.length / 2)]; };
const p95 = a => { const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.ceil(s.length * 0.95) - 1)]; };
const ms = x => Math.round(x * 10) / 10;

const result = { date: new Date().toISOString(), node: process.version, shell: SHELL, login_ms: LOGIN_MS, delay_ms: DELAY, n_concurrent: N, reps: REPS };

// 1. round trips per tool call
{
  const s = await start();
  const tools = [
    ['slurm_submit', { script: 'echo hi', job_name: 'bench', partition: 'batch' }],
    ['slurm_status', { job_id: '541806' }],
    ['slurm_logs', { job_id: '541806', lines: 5 }],
    ['cluster_info', {}],
    ['slurm_cancel', { job_id: '541806' }],
    ['resource_check', { job_name: 'bench' }],
  ];
  result.roundtrips = {};
  { const w0 = performance.now(); await s.call('slurm_status', { job_id: '541806' }); result.first_call_ms = ms(performance.now() - w0); await new Promise(r => setTimeout(r, 150)); }
  for (const [name, args] of tools) {
    const before = s.entries().length;
    let ok = true; const t0 = performance.now(); try { await s.call(name, args); } catch { ok = false; }
    const call_ms = ms(performance.now() - t0);
    await new Promise(r => setTimeout(r, 150));
    const e = s.entries().slice(before);
    const c = { remote: 0, probe: 0, rsync: 0, other: 0 };
    const cmds = [];
    for (const x of e) { c[kind(x)]++; if (kind(x) === 'remote') cmds.push(String(x.argv[x.argv.length - 1]).replace(/^bash --login -c /, '').slice(0, 110)); }
    result.roundtrips[name] = { ...c, total: e.length, ok, call_ms, remote_commands: cmds };
  }
  await s.stop();
}

// 2. fixed overhead (remote answers at once)
{
  const s = await start({ delay: 0 });
  await s.call('slurm_status', { job_id: '541806' }); // warm
  const t = [];
  for (let i = 0; i < REPS; i++) { const a = performance.now(); await s.call('slurm_status', { job_id: '541806' }); t.push(performance.now() - a); }
  result.fixed = { tool: 'slurm_status', median_ms: ms(median(t)), p95_ms: ms(p95(t)) };
  await s.stop();
}

// 3. concurrency: N status calls sent together, each remote command takes DELAY ms
{
  const s = await start({ delay: DELAY });
  await s.call('slurm_status', { job_id: '541806' }); // warm
  const a = performance.now();
  await Promise.all(Array.from({ length: N }, () => s.call('slurm_status', { job_id: '541806' })));
  const wall = performance.now() - a;
  const one = await (async () => { const b = performance.now(); await s.call('slurm_status', { job_id: '541806' }); return performance.now() - b; })();
  result.concurrent = { tool: 'slurm_status', n: N, wall_ms: ms(wall), single_ms: ms(one), serial_estimate_ms: ms(one * N), speedup_vs_serial: ms((one * N) / wall) };
  await s.stop();
}

// 4. blocking: latency of a local-only tool while a slow remote call is in flight
{
  const s = await start({ delay: 1000 });
  const slow = s.call('slurm_status', { job_id: '541806' });
  await new Promise(r => setTimeout(r, 150));
  const a = performance.now(); await s.call('workdir_get'); const lat = performance.now() - a;
  await slow;
  result.blocking = { remote_delay_ms: 1000, local_tool: 'workdir_get', latency_ms: ms(lat), blocked: lat > 500 };
  await s.stop();
}

console.log(JSON.stringify(result, null, 2));
if (OUT) { mkdirSync(dirname(OUT), { recursive: true }); writeFileSync(OUT, JSON.stringify(result, null, 2) + '\n'); }
