// Live A/B against a real cluster, READ-ONLY tools only (no job is submitted, nothing is written on the cluster).
// Usage: HPC_HOST=<ssh alias> HPC_USER=<user> node bench/live.mjs --shell legacy|persistent [--reps 5] [--out file.json]
// Tools: cluster_info (7 queries), slurm_status without a job id (squeue -u), resource_check (sacct history).
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const arg = (k, d) => { const i = process.argv.indexOf(k); return i > 0 ? process.argv[i + 1] : d; };
const SHELL = arg('--shell', 'legacy'); const REPS = Number(arg('--reps', 5)); const OUT = arg('--out', null);
if (!process.env.HPC_HOST || !process.env.HPC_USER) { console.error('set HPC_HOST and HPC_USER'); process.exit(2); }

const home = mkdtempSync(join(tmpdir(), 'slurm-live-')); mkdirSync(home, { recursive: true }); // throwaway state dir
const env = { ...process.env, HOME: home, HPC_SHELL: SHELL, SLURM_MCP_POLL_MS: '3600000' };
for (const k of ['NOTIFY_WEBHOOK', 'HPC_RESOURCE_LOG', 'SLURM_MCP_NO_START']) delete env[k];
const child = spawn(process.execPath, [join(ROOT, 'index.mjs')], { env, stdio: ['pipe', 'pipe', 'pipe'] });
let buf = '', nextId = 1, stderr = ''; const pending = new Map();
child.stderr.on('data', d => { stderr += d; });
child.stdout.on('data', d => { buf += d; let i; while ((i = buf.indexOf('\n')) >= 0) { const l = buf.slice(0, i); buf = buf.slice(i + 1); if (!l.trim()) continue; const m = JSON.parse(l); if (m.id != null && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); } } });
const rpc = (method, params, ms = 180_000) => new Promise((res, rej) => { const id = nextId++; const t = setTimeout(() => rej(new Error(`timeout ${method}\n${stderr.slice(-300)}`)), ms); pending.set(id, m => { clearTimeout(t); res(m); }); child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n'); });
const call = async (name, args = {}) => { const r = await rpc('tools/call', { name, arguments: args }); return { text: (r.result?.content || []).map(c => c.text).join('\n'), isError: !!r.result?.isError }; };
await rpc('initialize', { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'live', version: '1' } });
child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');

const median = a => [...a].sort((x, y) => x - y)[Math.floor(a.length / 2)];
const tools = [['cluster_info', {}], ['slurm_status', {}], ['resource_check', { job_name: 'bench-probe' }]];
const res = { date: new Date().toISOString(), shell: SHELL, host_alias: '(redacted)', reps: REPS, tools: {} };
let t0 = performance.now(); const first = await call('slurm_status'); res.first_call_ms = Math.round(performance.now() - t0); res.first_call_error = first.isError ? first.text.slice(0, 200) : null;
for (const [name, args] of tools) {
  const ts = []; let err = null;
  for (let i = 0; i < REPS; i++) { const a = performance.now(); const r = await call(name, args); ts.push(Math.round(performance.now() - a)); if (r.isError) err = r.text.slice(0, 200); }
  res.tools[name] = { median_ms: median(ts), min_ms: Math.min(...ts), max_ms: Math.max(...ts), runs_ms: ts, error: err };
}
child.stdin.end();
console.log(JSON.stringify(res, null, 2));
if (OUT) { mkdirSync(dirname(OUT), { recursive: true }); writeFileSync(OUT, JSON.stringify(res, null, 2) + '\n'); }
