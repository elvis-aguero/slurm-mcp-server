// End-to-end MCP stdio tests: spawns `node index.mjs` with test/fake-bin first
// on PATH (fake ssh/rsync answer with real SLURM output, desktop notifiers are
// no-ops), a throwaway HOME, and drives it over JSON-RPC. No network.
// Tests tagged BUG-<n> / B<n> are regression tests for the round-2 fixes
// (see CHANGELOG, Unreleased → Fixed).
import { test, describe, after } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, existsSync, mkdirSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname, delimiter } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const FAKE_BIN = join(ROOT, 'test', 'fake-bin');
// By default this suite runs against the persistent remote shell; HPC_SHELL=legacy runs it against the per-command ssh path (lib/remote-shell.mjs): the ssh argument shape
// differs (`-T host bash --noprofile --norc -s`, one spawn, commands framed on stdin) but every behaviour must be the same.
const PERSISTENT = process.env.HPC_SHELL !== 'legacy';
const hostArgs = (h = 'fake') => (PERSISTENT ? ['-T', h] : [h]);
const children = new Set();
const killAll = () => { for (const c of children) { try { c.kill('SIGKILL'); } catch { /* gone */ } } };
process.on('exit', killAll);
after(killAll);

async function startServer({ scenario = 'normal', env = {}, home } = {}) {
  const dir = mkdtempSync(join(tmpdir(), `slurm-mcp-proto-${scenario}-`));
  home ??= join(dir, 'home');
  mkdirSync(home, { recursive: true });
  const log = join(dir, 'fake.log');
  const guideExtra = join(dir, 'site-guide.md');
  writeFileSync(guideExtra, '## Partitions\nshort allows 1 job per user.\n');
  const childEnv = {
    ...process.env,
    PATH: `${FAKE_BIN}${delimiter}${process.env.PATH}`,
    HOME: home, HPC_HOST: 'fake', HPC_USER: 'u', SLURM_ACCOUNT: 'acct',
    HPC_PREAMBLE: 'module load x', HPC_GUIDE_EXTRA: guideExtra, HPC_TOOLS: 'full',
    FAKE_SCENARIO: scenario, FAKE_LOG: log, SLURM_MCP_POLL_MS: '250',
  };
  for (const k of ['NOTIFY_WEBHOOK', 'HPC_RESOURCE_LOG', 'SLURM_MCP_NO_START', 'SLURM_DEFAULT_PARTITION', 'SLURM_DEFAULT_GPUS']) delete childEnv[k];
  Object.assign(childEnv, env); // explicit per-test env wins
  const child = spawn(process.execPath, [join(ROOT, 'index.mjs')], { env: childEnv, stdio: ['pipe', 'pipe', 'pipe'] });
  children.add(child);
  child.on('exit', () => children.delete(child));
  let stderr = '';
  child.stderr.on('data', d => { stderr += d; });
  let buf = '';
  const pending = new Map();
  const notifications = []; // server → client notifications (no id)
  let nextId = 1;
  child.stdout.on('data', d => {
    buf += d;
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, i); buf = buf.slice(i + 1);
      if (!line.trim()) continue;
      const msg = JSON.parse(line);
      if (msg.id != null && pending.has(msg.id)) { pending.get(msg.id)(msg); pending.delete(msg.id); }
      else if (msg.id == null && msg.method) notifications.push(msg);
    }
  });
  const rpc = (method, params) => new Promise((res, rej) => {
    const id = nextId++;
    const timer = setTimeout(() => { pending.delete(id); rej(new Error(`timeout ${method}\n${stderr}`)); }, 20_000);
    pending.set(id, (m) => { clearTimeout(timer); res(m); });
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
  });
  const call = async (name, args = {}) => {
    const r = await rpc('tools/call', { name, arguments: args });
    if (r.error) throw new Error(`${name}: ${JSON.stringify(r.error)}`);
    return { text: (r.result.content || []).map(c => c.text).join('\n'), isError: !!r.result.isError };
  };
  const logEntries = () => (existsSync(log) ? readFileSync(log, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse) : []);
  const stop = () => new Promise(res => {
    if (child.exitCode != null || child.signalCode != null) return res();
    const t = setTimeout(() => { try { child.kill('SIGKILL'); } catch { /* gone */ } }, 3000);
    child.once('exit', () => { clearTimeout(t); res(); });
    child.stdin.end(); // server's lifecycle hook exits on stdin close
  });
  const init = await rpc('initialize', { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'test', version: '1' } });
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
  const tty = async () => (await call('slurm_watches')).text.match(/tty=([^)]+)\)/)[1];
  const watchesFile = join(home, '.claude', 'slurm-watches.json');
  const readWatches = () => JSON.parse(readFileSync(watchesFile, 'utf8'));
  return { child, dir, home, log, rpc, call, logEntries, stop, init, stderr: () => stderr, notifications, tty, watchesFile, readWatches };
}

// Spawns the server with a broken env and returns { code, stderr } once it exits.
function runExpectingExit(env) {
  return new Promise((res) => {
    const childEnv = { ...process.env, PATH: `${FAKE_BIN}${delimiter}${process.env.PATH}`,
      HOME: mkdtempSync(join(tmpdir(), 'slurm-mcp-env-')), HPC_HOST: 'fake', HPC_USER: 'u', SLURM_ACCOUNT: 'acct', ...env };
    delete childEnv.SLURM_MCP_NO_START;
    const c = spawn(process.execPath, [join(ROOT, 'index.mjs')], { env: childEnv, stdio: ['pipe', 'pipe', 'pipe'] });
    children.add(c);
    let stderr = '';
    c.stderr.on('data', d => { stderr += d; });
    const t = setTimeout(() => { try { c.kill('SIGKILL'); } catch { /* gone */ } }, 10_000);
    c.on('exit', (code) => { clearTimeout(t); children.delete(c); res({ code, stderr }); });
  });
}

const seedWatch = (over) => ({
  jobId: '541806', host: 'fake', jobName: 'seeded', submittedAt: new Date().toISOString(),
  estimatedSeconds: 900, partition: 'batch', state: 'PENDING', ...over,
});

async function waitFor(fn, { timeout = 10_000, every = 100 } = {}) {
  const t0 = Date.now();
  let last;
  while (Date.now() - t0 < timeout) {
    last = await fn();
    if (last.ok) return last;
    await new Promise(r => setTimeout(r, every));
  }
  return last;
}

const execs = (s) => s.logEntries().filter(e => e.kind === 'exec');
// ssh options in ControlMaster mode ('alive'): the ControlPath that `ssh -G`
// reports is pinned next to ProxyCommand=false; direct mode has BatchMode only (C1).
const cmOpts = (host = 'fake') => ['-o', 'BatchMode=yes', '-o', `ControlPath=/tmp/fake-cm/${host}`, '-o', 'ProxyCommand=false'];
const submitCmd = (s) => execs(s).map(e => e.cmd).find(c => /\| sbatch/.test(c));

describe('normal scenario', async () => {
  // Poller effectively off here so watch/notification state is only changed
  // by the calls under test; the poll path has its own suites below.
  const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
  after(() => s.stop());

  test('initialize reports server info', () => {
    assert.equal(s.init.result.serverInfo.name, 'slurm-mcp-server');
  });
  test('initialize declares the logging capability and instructions (B15)', () => {
    assert.deepEqual(s.init.result.capabilities.logging, {});
    assert.match(s.init.result.instructions, /SLURM HPC tools via SSH/);
    assert.doesNotMatch(s.init.result.instructions, /\d+ tools/, 'no tool count in the banner: it would differ from the list the client sees');
    assert.equal(s.init.result.serverInfo.instructions, undefined, 'instructions are not stuffed into serverInfo');
  });
  test('heartbeat is written at startup, independent of the poll loop (B2)', async () => {
    // Poller is effectively off here (600s interval): no poll has run.
    const tty = await s.tty();
    const hb = JSON.parse(readFileSync(join(s.home, '.claude', 'hpc-pollers', `${tty}.json`), 'utf8'));
    assert.equal(hb.pid, s.child.pid);
    assert.ok(Date.now() - hb.at < 60_000);
    assert.match((await s.call('slurm_watches')).text, /Last poll: \(not yet polled\)/);
  });
  test('ssh_exec timeout outside 1000..600000 is rejected before any ssh (B6)', async () => {
    const before = s.logEntries().length;
    for (const timeout of [0, 999, 600001, 1500.5]) {
      const r = await s.rpc('tools/call', { name: 'ssh_exec', arguments: { command: 'ls', timeout } });
      const rejected = !!r.error || !!r.result?.isError;
      assert.ok(rejected, `timeout=${timeout}: ${JSON.stringify(r)}`);
    }
    assert.equal(s.logEntries().length, before, 'no master check or exec happened');
    const ok = await s.call('ssh_exec', { command: 'ls', timeout: 1000 });
    assert.equal(ok.isError, false, ok.text);
  });
  test('ssh_exec keeps the full output of compound commands (BUG-2)', async () => {
    const r = await s.call('ssh_exec', { command: 'cd /home/u && ls' });
    assert.equal(r.text, 'a.txt\nb.txt');
  });
  test('ssh_exec blocks 3-line commands and <<-EOF on the legacy transport only (BUG-3, BUG-4)', async () => {
    for (const command of ['a\nb\nc', 'cat <<-X > f', 'python3.11 -c x']) {
      const r = await s.call('ssh_exec', { command });
      if (PERSISTENT) assert.ok(!/^BLOCKED:/.test(r.text), `${command}: ${r.text}`);
      else { assert.equal(r.isError, true, command); assert.match(r.text, /^BLOCKED:/); }
    }
  });
  test('ssh_exec runs in the cwd it is given, and refuses a relative one', async () => {
    const r = await s.call('ssh_exec', { command: 'ls', cwd: '/home/u' });
    assert.equal(r.isError, false, r.text);
    const cmd = execs(s).map((e) => e.cmd).filter((c) => /cd -- /.test(c)).at(-1);
    assert.equal(cmd, PERSISTENT ? "cd -- '/home/u' || exit 1\nls" : 'cd -- /home/u || exit 1; ls');
    const bad = await s.call('ssh_exec', { command: 'ls', cwd: 'relative/dir' });
    assert.equal(bad.isError, true); assert.match(bad.text, /cwd must be an absolute path/);
  });
  test('tools/list returns 29 tools (HPC_TOOLS=full)', async () => {
    const r = await s.rpc('tools/list', {});
    assert.equal(r.result.tools.length, 35);
    for (const n of ['slurm_submit', 'slurm_watches', 'ssh_exec', 'ssh_write_file', 'cluster_info', 'cluster_snapshot', 'job_result', 'job_wait', 'guide']) {
      assert.ok(r.result.tools.some(t => t.name === n), n);
    }
  });
  test('guide appends HPC_GUIDE_EXTRA as Site-specific guide', async () => {
    const r = await s.call('guide');
    assert.equal(r.isError, false);
    assert.match(r.text, /# Site-specific guide\n## Partitions\nshort allows 1 job per user\./);
  });
  test('ssh_status reports the live master', async () => {
    assert.match((await s.call('ssh_status')).text, /SSH active: Master running/);
  });
  test('cluster_info shows sinfo and Per-user limits from scontrol + sacctmgr', async () => {
    const r = await s.call('cluster_info');
    assert.equal(r.isError, false, r.text);
    assert.match(r.text, /batch\*\s+up 2-00:00:00/);
    assert.match(r.text, /=== Per-user limits \(partition QoS only; association\/job QoS not queried\) ===/);
    assert.match(r.text, /^batch: MaxTime=2-00:00:00 MaxJobsPU=n\/a MaxTRESPU=none$/m);
    assert.match(r.text, /^short: MaxTime=04:00:00 MaxJobsPU=1 MaxTRESPU=cpu=32,gres\/gpu=2,mem=256G \(QoS shortqos\)$/m);
  });
  test('every remote exec goes through BatchMode + ProxyCommand=false + bash --login -c (C1)', () => {
    const e = execs(s);
    assert.ok(e.length > 0);
    for (const x of e) {
      // Legacy: every command is its own `ssh host bash --login -c`. Persistent: commands run in one `-T host bash --noprofile
      // --norc -s` shell; ssh_exec too, unless it is called with login: true (module, conda activate).
      const ha = x.wrapped ? ['fake'] : ['-T', 'fake'];
      assert.deepEqual(x.argv.slice(0, cmOpts().length + ha.length), [...cmOpts(), ...ha]);
      assert.equal(x.wrapped || x.argv.at(-1) === 'bash --noprofile --norc -s', true, x.argv.at(-1));
      if (!PERSISTENT) assert.equal(x.wrapped, true, x.argv.at(-1));
    }
  });
  test('slurm_submit rejects invalid parameters without touching ssh', async () => {
    const before = execs(s).length;
    for (const args of [{ job_name: "bad'name" }, { array: '1-3;rm' }, { mem: '4GB' }, { time: '1h' }, { dependency: 'afterok:1;x' }, { output_dir: '/a b' }]) {
      const r = await s.call('slurm_submit', { script: 'echo hi', ...args });
      assert.equal(r.isError, true, JSON.stringify(args));
      assert.match(r.text, /Submit rejected \(invalid parameters\)/);
    }
    assert.equal(execs(s).length, before);
  });
  test('slurm_submit unknown template is an error', async () => {
    const r = await s.call('slurm_submit', { script: 'echo hi', template: 'nope' });
    assert.equal(r.isError, true); assert.match(r.text, /Unknown template "nope"/);
  });
  test('workdir_set rejects quotes / relative paths', async () => {
    assert.equal((await s.call('workdir_set', { path: "/home/u/it's" })).isError, true);
    assert.equal((await s.call('workdir_set', { path: 'rel/dir' })).isError, true);
  });
  test('slurm_submit (plain) builds the expected script and registers a watch', async () => {
    assert.equal((await s.call('workdir_set', { path: '/home/u/proj' })).isError, false);
    const r = await s.call('slurm_submit', { script: "echo 'hi there'", job_name: 'train', partition: 'batch', dependency: 'afterok:541000', gpus: 1 });
    assert.equal(r.isError, false, r.text);
    assert.match(r.text, /Submitted batch job 541806/);
    assert.match(r.text, /Watch registered: job 541806/);
    const cmd = submitCmd(s);
    assert.ok(cmd, 'sbatch command logged');
    const eof = cmd.match(/cat <<'(SLURM_EOF_[0-9a-f]{12})' \| sbatch\n/);
    assert.ok(eof, 'random quoted heredoc delimiter');
    assert.ok(cmd.trimEnd().endsWith(`\n${eof[1]}`), 'script closed by the same delimiter');
    assert.match(cmd, /^mkdir -p '\/home\/u\/proj\/results\/logs' && /);
    for (const line of ['#!/bin/bash', '#SBATCH --account=acct', '#SBATCH --partition=batch', '#SBATCH --job-name=train',
      '#SBATCH --time=00:15:00', '#SBATCH --mem=4G', '#SBATCH --output=/home/u/proj/results/logs/slurm_%j.out',
      '#SBATCH --gres=gpu:1', '#SBATCH --dependency=afterok:541000', 'module load x', "cd -- '/home/u/proj' || exit 1", "echo 'hi there'"]) {
      assert.ok(cmd.split('\n').includes(line), `missing line: ${line}`);
    }
    assert.ok(!/--array/.test(cmd));
    // The user's single quotes survive the ssh-level quoting.
    if (!PERSISTENT) {
      const raw = execs(s).find(e => e.cmd === cmd).argv.at(-1);
      assert.ok(raw.includes(`echo '"'"'hi there'"'"'`), 'single quotes escaped as \'"\'"\'');
    }
    const w = await s.call('slurm_watches');
    assert.match(w.text, /541806 \(train\)/);
  });
  test('slurm_submit array: --array, slurm_%A_%a.out, cap hint on short', async () => {
    const r = await s.call('slurm_submit', { script: 'echo $SLURM_ARRAY_TASK_ID', job_name: 'arr', partition: 'short', array: '1-2', preamble: false, time: '00:03:00' });
    assert.equal(r.isError, false, r.text);
    assert.match(r.text, /array 1-2: notifies once ALL tasks finish/);
    assert.match(r.text, /Partition short allows 1 concurrent job\(s\) per user/);
    const cmd = execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1);
    assert.ok(cmd.includes('\n#SBATCH --array=1-2\n'));
    assert.ok(cmd.includes('\n#SBATCH --output=/home/u/proj/results/logs/slurm_%A_%a.out\n'));
    assert.ok(!cmd.includes('module load x'), 'preamble:false honoured');
  });
  test('slurm_submit cap hints for gpus/mem/time over the short QoS', async () => {
    const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'big', partition: 'short', gpus: 4, mem: '512G', time: '05:00:00' });
    assert.match(r.text, /gpus=4 exceeds per-user cap gres\/gpu=2/);
    assert.match(r.text, /mem=512G exceeds per-user cap mem=256G/);
    assert.match(r.text, /time=05:00:00 exceeds short MaxTime=04:00:00/);
  });
  test('slurm_submit workdir conflict is blocked', async () => {
    const r = await s.call('slurm_submit', { script: 'cd /elsewhere && python x.py' });
    assert.equal(r.isError, true); assert.match(r.text, /Working-directory conflict/);
  });
  test('relative output_dir with a workdir: mkdir target and #SBATCH --output are the same absolute dir (BUG-1)', async () => {
    const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'rel', output_dir: 'logs' });
    assert.equal(r.isError, false, r.text);
    const cmd = execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1);
    assert.match(cmd, /^mkdir -p '\/home\/u\/proj\/logs' && /);
    assert.ok(cmd.includes('\n#SBATCH --output=/home/u/proj/logs/slurm_%j.out\n'), cmd.split('\n').find(l => l.includes('--output')));
  });
  test('time is trimmed before validation and written trimmed (BUG-7)', async () => {
    const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'trim', time: ' 00:05:00\n' });
    assert.equal(r.isError, false, r.text);
    const cmd = execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1);
    assert.ok(cmd.includes('\n#SBATCH --time=00:05:00\n'), cmd);
  });
  test('slurm_submit accepts array steps and rejects id-less after* dependencies (BUG-9, BUG-10)', async () => {
    const bad = await s.call('slurm_submit', { script: 'echo hi', dependency: 'afterok' });
    assert.equal(bad.isError, true); assert.match(bad.text, /dependency "afterok"/);
    const ok = await s.call('slurm_submit', { script: 'echo hi', job_name: 'step', array: '1-9:2%2' });
    assert.equal(ok.isError, false, ok.text);
    assert.ok(execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1).includes('\n#SBATCH --array=1-9:2%2\n'));
  });
  test('resource_check with no history suggests a benchmark (B9)', async () => {
    const r = await s.call('resource_check', { job_name: 'train' });
    assert.match(r.text, /No resource data for "train"\. Submit the job once and let it finish/);
  });
  test('slurm_submit_file registers a watch', async () => {
    const r = await s.call('slurm_submit_file', { path: '/home/u/proj/run.slurm' });
    assert.equal(r.isError, false, r.text);
    assert.match(r.text, /Watch registered: job 541806/);
    assert.ok(s.readWatches().some(w => w.jobName === 'run.slurm'));
  });
  test('slurm_cancel / slurm_status quote array ids; invalid ids rejected', async () => {
    assert.match((await s.call('slurm_cancel', { job_id: '541822_[1-2]' })).text, /Job 541822_\[1-2\] cancelled/);
    assert.ok(execs(s).some(e => e.cmd.startsWith("scancel '541822_[1-2]'")));
    assert.equal((await s.call('slurm_cancel', { job_id: '1;rm -rf ~' })).isError, true);
    const st = await s.call('slurm_status', { job_id: '541806_3' });
    assert.match(st.text, /=== sacct ===/);
    assert.ok(execs(s).some(e => e.cmd === "squeue -j '541806_3'"));
  });
  test('slurm_logs reads the sacct StdOut path', async () => {
    const r = await s.call('slurm_logs', { job_id: '541806', lines: 5 });
    assert.match(r.text, /epoch 2 loss 0\.5/);
    assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/home/u/proj/results/logs/slurm_541806.out'"));
  });
  test('ssh_read_file offset/limit: a window of lines, no stamp line in the reply; head with offset is refused', async () => {
    const r = await s.call('ssh_read_file', { path: '/home/u/proj/log.txt', offset: 5, limit: 2 });
    assert.equal(r.isError, false, r.text);
    assert.equal(r.text, 'epoch 1 loss 0.9\nepoch 2 loss 0.5');
    assert.ok(execs(s).some(e => /tail -n \+5 -- '\/home\/u\/proj\/log\.txt' \| head -n 2$/.test(e.cmd)), JSON.stringify(execs(s).slice(-2)));
    const bad = await s.call('ssh_read_file', { path: '/home/u/proj/log.txt', offset: 5, head: 3 });
    assert.equal(bad.isError, true); assert.match(bad.text, /not both/);
  });
  test('ssh_edit_file is refused until the file has been read, and says so before any remote call', async () => {
    const before = s.logEntries().length;
    const r = await s.call('ssh_edit_file', { path: '/home/u/proj/never-read.txt', old_string: 'a', new_string: 'b' });
    assert.equal(r.isError, true); assert.match(r.text, PERSISTENT ? /read the file with ssh_read_file first/ : /needs the persistent shell/);
    assert.equal(s.logEntries().length, before === s.logEntries().length ? before : before, 'no write');
  });
  test('ssh_exec goes through the persistent shell by default: a multi-line command with quotes arrives intact; login:true takes the login-shell ssh', async () => {
    const multi = `git commit -m "fix: a\n\nbody 'quoted'" && echo done`;
    const r = await s.call('ssh_exec', { command: multi });
    if (PERSISTENT) {
      assert.equal(r.isError, false, r.text);
      assert.equal(execs(s).map((e) => e.cmd).at(-1), multi, 'the command reached the remote shell byte for byte');
      assert.ok(execs(s).at(-1).wrapped !== true, 'not the bash --login -c wrapper');
      const lg = await s.call('ssh_exec', { command: 'ls', login: true });
      assert.equal(lg.isError, false, lg.text);
      assert.equal(execs(s).at(-1).wrapped, true, 'login:true is the legacy login-shell path');
      const bad = await s.call('ssh_exec', { command: 'echo "x"', login: true });
      assert.equal(bad.isError, true); assert.match(bad.text, /^BLOCKED:/);
    } else assert.match(r.text, /^BLOCKED:/);
  });
  test('ssh_exec runs allowed commands', async () => {
    const r = await s.call('ssh_exec', { command: 'ls /home/u/proj' });
    assert.equal(r.text, 'a.txt\nb.txt');
  });
  test('ssh_exec guard blocks heredoc, python -c, quotes, >500 chars — before any ssh', async () => {
    const before = s.logEntries().length;
    // the persistent shell frames commands in base64: only the length cap applies; the legacy transport blocks every pattern
    for (const command of (PERSISTENT ? [`ls ${'a'.repeat(501)}`] : ['cat <<EOF > f', 'python3 -c import\\ os', 'echo "x"', "echo 'x'", `ls ${'a'.repeat(501)}`])) {
      const r = await s.call('ssh_exec', { command });
      assert.equal(r.isError, true, command);
      assert.match(r.text, /^BLOCKED:/);
    }
    assert.equal(s.logEntries().length, before, 'guard rejects without a master check or exec');
  });
  test('ssh_write_file pipes content via stdin with BatchMode and a quoted path', async () => {
    const r = await s.call('ssh_write_file', { path: "/home/u/proj/it's here.txt", content: 'hello\n' });
    assert.equal(r.isError, false, r.text);
    assert.match(r.text, /Written 6 bytes/);
    const w = s.logEntries().filter(e => e.kind === 'write').at(-1);
    assert.deepEqual(w.argv.slice(0, cmOpts().length + hostArgs().length), [...cmOpts(), ...hostArgs()]);
    assert.equal(w.path, "/home/u/proj/it's here.txt");
    assert.equal(w.bytes, 6);
  });
  test('sync_files uses rsync -e "ssh -o BatchMode=yes -o ProxyCommand=false" and validates paths (C1)', async () => {
    const r = await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' });
    assert.equal(r.isError, false, r.text);
    const rs = s.logEntries().filter(e => e.kind === 'rsync').at(-1);
    assert.deepEqual(rs.argv, ['-avz', '--partial', '-s', '-e', 'ssh -o BatchMode=yes -o ControlPath=/tmp/fake-cm/fake -o ProxyCommand=false', '--', '/tmp/x', 'fake:~/x']);
    await s.call('sync_files', { direction: 'download', local_path: '/tmp/y', remote_path: '-evil' });
    assert.deepEqual(s.logEntries().filter(e => e.kind === 'rsync').at(-1).argv.slice(-3), ['--', 'fake:-evil', '/tmp/y'], 'paths after "--" (R12)');
    assert.equal((await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x;rm', remote_path: '~' })).isError, true);
  });
  test('template_save + template_list round trip', async () => {
    await s.call('template_save', { name: 'gpu', partition: 'short', gpus: 2 });
    assert.match((await s.call('template_list')).text, /gpu: \{"partition":"short","gpus":2\}/);
  });
});

describe('normal scenario: watch poller', async () => {
  const s = await startServer();
  after(() => s.stop());
  test('completes the plain job, notification drained exactly once', async () => {
    const r0 = await s.call('slurm_submit', { script: 'echo hi', job_name: 'train' });
    assert.match(r0.text, /Submitted batch job 541806/);
    const r = await waitFor(async () => {
      const w = await s.call('slurm_watches'); // does not drain
      return { ok: /SLURM job 541806 \(train\) COMPLETED/.test(w.text), text: w.text };
    });
    assert.ok(r.ok, r.text);
    assert.match(r.text, /\(no watches for this window\)/);
    // Next ordinary tool call drains the notification (piggyback) exactly once.
    const a = await s.call('workdir_get');
    assert.match(a.text, /--- SLURM Notifications ---\n✅ SLURM job 541806 \(train\) COMPLETED/);
    const b = await s.call('workdir_get');
    assert.doesNotMatch(b.text, /SLURM Notifications/);
  });
  test('completion is pushed as an MCP notifications/message, logged only after it was sent (B15)', async () => {
    const n = await waitFor(async () => {
      const m = s.notifications.find(x => x.method === 'notifications/message');
      return { ok: !!m, m };
    });
    assert.ok(n.ok, 'no notifications/message received');
    assert.equal(n.m.params.level, 'warning');
    assert.equal(n.m.params.logger, 'slurm-watch');
    assert.match(n.m.params.data, /✅ SLURM job 541806 \(train\) COMPLETED/);
    const sent = await waitFor(async () => ({ ok: /MCP logging notification sent: ✅ SLURM job 541806/.test(s.stderr()) }));
    assert.ok(sent.ok, s.stderr());
  });
});

describe('multi-cluster watches (B1)', async () => {
  test('same job id on two clusters: completion on one keeps the other watch', async () => {
    // "other"'s master is dead, so only fake's 541806 can complete.
    const s = await startServer({ env: { HPC_HOST: 'fake,other', FAKE_DEAD_HOSTS: 'other' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([
        seedWatch({ tty, host: 'fake', jobName: 'on-fake' }),
        seedWatch({ tty, host: 'other', jobName: 'on-other' }),
      ]));
      const done = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /SLURM job 541806 \(on-fake\) COMPLETED/.test(w.text), text: w.text };
      });
      assert.ok(done.ok, done.text);
      await new Promise(r => setTimeout(r, 600)); // a few more cycles
      const left = s.readWatches();
      assert.deepEqual(left.map(w => `${w.host}|${w.jobId}|${w.jobName}`), ['other|541806|on-other']);
    } finally { await s.stop(); }
  });
  test('slurm_cancel removes only the active cluster\'s watch', async () => {
    const s = await startServer({ env: { HPC_HOST: 'fake,other', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([
        seedWatch({ tty, host: 'fake', jobName: 'on-fake' }),
        seedWatch({ tty, host: 'other', jobName: 'on-other' }),
        seedWatch({ tty, host: undefined, jobId: '541807', jobName: 'legacy-no-host' }),
      ]));
      const r = await s.call('slurm_cancel', { job_id: '541806' });
      assert.equal(r.isError, false, r.text);
      assert.deepEqual(s.readWatches().map(w => w.jobName), ['on-other', 'legacy-no-host']);
      // A host-less (pre-multi-cluster) watch belongs to the first cluster.
      await s.call('slurm_cancel', { job_id: '541807' });
      assert.deepEqual(s.readWatches().map(w => w.jobName), ['on-other']);
    } finally { await s.stop(); }
  });
});

describe('poller robustness', async () => {
  test('watch host from the shared file is whitelisted before any ssh (BUG-13, R8)', async () => {
    const s = await startServer();
    try {
      const tty = await s.tty();
      const marker = join(s.dir, 'pwned');
      const evilHost = `fake;touch ${marker}`;
      writeFileSync(s.watchesFile, JSON.stringify([
        seedWatch({ tty, host: evilHost, jobName: 'evil' }),
        seedWatch({ tty, host: '-oProxyCommand=touch', jobName: 'opt' }),
        seedWatch({ tty, jobId: 541806, jobName: 'numeric-id' }), // hand-edited: number, not string
      ]));
      const done = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /SLURM job 541806 \(numeric-id\) COMPLETED/.test(w.text), text: w.text };
      });
      assert.ok(done.ok, `numeric jobId watch is polled, not dropped: ${done.text}`);
      const hosts = s.logEntries().filter(e => e.kind === 'control').map(e => e.argv.at(-1));
      assert.ok(hosts.length > 0 && hosts.every(h => h === 'fake'), JSON.stringify(hosts));
      assert.equal(existsSync(marker), false, 'no shell interpreted the host');
    } finally { await s.stop(); }
  });
  test('ssh_status passes the host as argv (BUG-13)', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      assert.match((await s.call('ssh_status')).text, /^SSH active: Master running/);
      const c = s.logEntries().filter(e => e.kind === 'control').at(-1);
      assert.deepEqual(c.argv, ['-O', 'check', 'fake']);
    } finally { await s.stop(); }
  });
  test('notification write failure keeps the watch and retries (B4)', async () => {
    const home = mkdtempSync(join(tmpdir(), 'slurm-mcp-home-'));
    // A non-empty directory where the notifications file should be: every
    // save (tmp + rename) fails.
    const notifPath = join(home, '.claude', 'slurm-notifications.json');
    mkdirSync(join(notifPath, 'blocker'), { recursive: true });
    const s = await startServer({ home });
    try {
      const r0 = await s.call('slurm_submit', { script: 'echo hi', job_name: 'keep' });
      assert.match(r0.text, /Submitted batch job 541806/);
      await waitFor(async () => ({ ok: /Notification for job 541806 not persisted/.test(s.stderr()) }));
      await new Promise(r => setTimeout(r, 800)); // several failing cycles
      assert.match(s.stderr(), /Notification for job 541806 not persisted; keeping the watch/);
      assert.match((await s.call('slurm_watches')).text, /541806 \(keep\)/, 'watch kept while the notification cannot be stored');
      rmSync(notifPath, { recursive: true, force: true }); // disk "recovers"
      const done = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /✅ SLURM job 541806 \(keep\) COMPLETED/.test(w.text), text: w.text };
      });
      assert.ok(done.ok, done.text);
      assert.match(done.text, /\(no watches for this window\)/);
    } finally { await s.stop(); }
  });
});

describe('env validation at startup (B14)', () => {
  const bad = [
    [{ HPC_HOST: 'fake;rm' }, /HPC_HOST contains an invalid entry "fake;rm"/],
    [{ HPC_HOST: 'fake, bad host' }, /HPC_HOST contains an invalid entry "bad host"/],
    [{ HPC_USER: 'u$(id)' }, /HPC_USER contains an invalid entry/],
    [{ SLURM_ACCOUNT: "acct'x" }, /SLURM_ACCOUNT contains an invalid entry/],
    [{ HPC_RESOURCE_LOG: '/data/$(id).tsv' }, /HPC_RESOURCE_LOG contains unsafe characters/],
    [{ HPC_RESOURCE_LOG: '/data/a b.tsv' }, /HPC_RESOURCE_LOG contains quotes or whitespace/],
    [{ SLURM_DEFAULT_GPUS: '-1' }, /SLURM_DEFAULT_GPUS "-1" must be a non-negative integer/],
    [{ SLURM_DEFAULT_PARTITION: 'a;b' }, /SLURM_DEFAULT_PARTITION "a;b" must match/],
  ];
  for (const [env, re] of bad) {
    test(`exits 1 on ${JSON.stringify(env)}`, async () => {
      const { code, stderr } = await runExpectingExit(env);
      assert.equal(code, 1);
      assert.match(stderr, re);
    });
  }
});

describe('site defaults (B13)', () => {
  test('SLURM_DEFAULT_PARTITION / SLURM_DEFAULT_GPUS=0: no --gres line', async () => {
    const s = await startServer({ env: { SLURM_DEFAULT_PARTITION: 'cpu-only', SLURM_DEFAULT_GPUS: '0', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const tools = (await s.rpc('tools/list', {})).result.tools;
      const props = tools.find(t => t.name === 'slurm_submit').inputSchema.properties;
      assert.match(props.partition.description, /default: cpu-only/);
      assert.match(props.gpus.description, /default: 0/);
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'cpu' });
      assert.equal(r.isError, false, r.text);
      const cmd = submitCmd(s);
      assert.ok(cmd.includes('\n#SBATCH --partition=cpu-only\n'), cmd);
      assert.ok(!/--gres/.test(cmd), 'no --gres with SLURM_DEFAULT_GPUS=0');
    } finally { await s.stop(); }
  });
  test('SLURM_DEFAULT_GPUS=2 → --gres=gpu:2; explicit gpus still wins', async () => {
    const s = await startServer({ env: { SLURM_DEFAULT_GPUS: '2', SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'g2' });
      assert.ok(submitCmd(s).includes('\n#SBATCH --gres=gpu:2\n'));
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'g1', gpus: 1 });
      assert.ok(execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1).includes('\n#SBATCH --gres=gpu:1\n'));
    } finally { await s.stop(); }
  });
});

describe('resource history (B7, B8, B9)', () => {
  test('two-step sacct: MaxRSS from step rows, distinct job count, pattern match', async () => {
    const s = await startServer({ env: { FAKE_RESOURCE_HISTORY: 'rows', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('resource_check', { job_name: 'train' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /=== SLURM sacct \(last 7 days\) ===/);
      assert.match(r.text, /541806\.batch\|batch\|00:10:00\|1\.50G/);
      assert.match(r.text, /Resource baseline \(4 recent jobs\)/);
      assert.match(r.text, /Actual peak: 3\.0G mem, 60m0s time/);
      const cmds = execs(s).map(e => e.cmd);
      // hetjob component ids ("541810+0") pass the step-1 filter (R10)
      assert.ok(cmds.includes('sacct -j 541806,541807,541809_1,541810+0 -o JobID%-20,JobName%-20,Elapsed,MaxRSS,ReqMem,State -P -n'), cmds.join('\n'));
      // start date computed locally, no GNU `date -d` on the cluster (R10)
      const step1 = cmds.find(c => c.startsWith('sacct -u '));
      assert.match(step1, /^sacct -u 'u' -X -S \d{4}-\d{2}-\d{2} -o /);
      assert.doesNotMatch(cmds.join('\n'), /date -d/);
      const sub = await s.call('slurm_submit', { script: 'echo hi', job_name: 'train', mem: '200G' });
      assert.match(sub.text, /Resource baseline \(4 recent jobs\)/);
      assert.match(sub.text, /Memory 200G is 67x actual usage \(3\.0G\)/);
    } finally { await s.stop(); }
  });
  test('sacct failure is reported as unavailable, not as "run a benchmark"', async () => {
    const s = await startServer({ env: { FAKE_RESOURCE_HISTORY: 'fail', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('resource_check', { job_name: 'train' });
      assert.match(r.text, /resource history unavailable: .*Problem talking to the database/);
      assert.doesNotMatch(r.text, /benchmark/);
      const sub = await s.call('slurm_submit', { script: 'echo hi', job_name: 'train' });
      assert.equal(sub.isError, false, sub.text);
      assert.match(sub.text, /⚠️ resource history unavailable: .*Problem talking to the database/);
    } finally { await s.stop(); }
  });
  test('HPC_RESOURCE_LOG: match shown; missing file reported as unavailable', async () => {
    const s = await startServer({ env: { HPC_RESOURCE_LOG: '/data/runs.tsv', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('resource_check', { job_name: 'train' });
      assert.match(r.text, /=== External resource log ===\ntrain\t2\.1G/);
    } finally { await s.stop(); }
    const m = await startServer({ env: { HPC_RESOURCE_LOG: '/data/missing.tsv', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await m.call('resource_check', { job_name: 'train' });
      assert.match(r.text, /resource log unavailable: grep: \/data\/missing\.tsv: No such file or directory/);
      assert.doesNotMatch(r.text, /benchmark/);
    } finally { await m.stop(); }
  });
});

describe('slurm_logs fallbacks (B10)', () => {
  test('sacct StdOut with an unexpanded %j falls back to scontrol', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'placeholder', FAKE_SCONTROL_STDOUT: '/scratch/u/from-scontrol_541806.out', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_logs', { job_id: '541806', lines: 5 });
      assert.match(r.text, /epoch 2 loss 0\.5/);
      assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/scratch/u/from-scontrol_541806.out'"));
      assert.ok(!execs(s).some(e => /%j/.test(e.cmd) && /^(tail|cat) /.test(e.cmd)), 'never reads the literal %j path');
    } finally { await s.stop(); }
  });
  test('no scontrol: the %j pattern is expanded for a plain job id', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'placeholder', FAKE_LS_EXISTS: '/home/u/proj/results/logs/slurm_541806.out', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_logs', { job_id: '541806', lines: 5 });
      assert.match(r.text, /epoch 2 loss 0\.5/, r.text);
      assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/home/u/proj/results/logs/slurm_541806.out'"));
    } finally { await s.stop(); }
  });
  test('array task "541822_4": workdir fallback finds slurm_<A>_<a>.out', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'empty', FAKE_LS_EXISTS: '/home/u/proj/results/logs/slurm_541822_4.out', SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('workdir_set', { path: '/home/u/proj' });
      const r = await s.call('slurm_logs', { job_id: '541822_4', lines: 5 });
      assert.match(r.text, /epoch 2 loss 0\.5/, r.text);
      assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/home/u/proj/results/logs/slurm_541822_4.out'"));
    } finally { await s.stop(); }
  });
});

describe('partial failures (B11, B12)', () => {
  test('slurm_status: squeue failing (job left the queue) still shows sacct history', async () => {
    const s = await startServer({ env: { FAKE_SQUEUE_FAIL: '1', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_status', { job_id: '541806' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /=== squeue ===\n\(squeue: slurm_load_jobs error: Invalid job id specified — job left the queue; sacct below\)\n/);
      // D3: only the remote stderr line, never the local ssh command line.
      assert.doesNotMatch(r.text, /ControlPath=|Command failed|bash --login/);
      assert.match(r.text, /=== sacct ===\n[\s\S]*541806\s+train\s+batch/);
    } finally { await s.stop(); }
  });
  test('cluster_info: sacctmgr failure keeps partition MaxTime, marks QoS unavailable', async () => {
    const s = await startServer({ env: { FAKE_SACCTMGR_FAIL: '1', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('cluster_info');
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /^short: MaxTime=04:00:00 \(QoS limits unavailable\)$/m);
      assert.match(r.text, /^batch: MaxTime=2-00:00:00 \(QoS limits unavailable\)$/m);
      assert.match(r.text, /QoS limits unavailable \(sacctmgr query failed\)/);
      // Time cap hint still works from the partition MaxTime alone.
      const sub = await s.call('slurm_submit', { script: 'echo hi', job_name: 't', partition: 'short', time: '05:00:00' });
      assert.match(sub.text, /time=05:00:00 exceeds short MaxTime=04:00:00/);
    } finally { await s.stop(); }
  });
});

describe('array scenario', async () => {
  const s0 = mkdtempSync(join(tmpdir(), 'slurm-mcp-gate-'));
  const gate = join(s0, 'release');
  const s = await startServer({ scenario: 'array', env: { FAKE_ARRAY_GATE: gate } });
  after(() => s.stop());

  test('partial completion stays RUNNING, full completion notifies "2 ok / 0 failed"', async () => {
    const r = await s.call('slurm_submit', { script: 'echo $SLURM_ARRAY_TASK_ID', job_name: 'arr', array: '1-2' });
    assert.match(r.text, /Submitted batch job 541822/);
    const partial = await waitFor(async () => {
      const w = await s.call('slurm_watches');
      return { ok: /541822 \(arr\) \[RUNNING tasks done 1\/2\]/.test(w.text), text: w.text };
    });
    assert.ok(partial.ok, partial.text);
    // sacct sees the job → no expiry clock (R4)
    const seen = s.readWatches().find(w => w.jobId === '541822');
    assert.equal(seen.unseenSince, undefined, JSON.stringify(seen));
    // Several more polls while task 2 is still running: must not complete.
    await new Promise(res => setTimeout(res, 1000));
    const still = await s.call('slurm_watches');
    assert.match(still.text, /\[RUNNING tasks done 1\/2\]/);
    assert.doesNotMatch(still.text, /finished/);
    writeFileSync(gate, '');
    const done = await waitFor(async () => {
      const w = await s.call('slurm_watches');
      return { ok: /✅ SLURM array job 541822 \(arr\) finished: 2 ok \/ 0 failed/.test(w.text), text: w.text };
    });
    assert.ok(done.ok, done.text);
    assert.match(done.text, /\(no watches for this window\)/);
  });
});

describe('cancelled_by scenario', async () => {
  const s = await startServer({ scenario: 'cancelled_by' });
  after(() => s.stop());
  test('"CANCELLED by <uid>" is terminal and notifies', async () => {
    const r = await s.call('slurm_submit', { script: 'sleep 100', job_name: 'cx' });
    assert.match(r.text, /Submitted batch job 541900/);
    const done = await waitFor(async () => {
      const w = await s.call('slurm_watches');
      return { ok: /❌ SLURM job 541900 \(cx\) CANCELLED by 12345/.test(w.text), text: w.text };
    });
    assert.ok(done.ok, done.text);
    assert.match(done.text, /\(no watches for this window\)/);
  });
});

describe('master_dead scenario', async () => {
  const s = await startServer({ scenario: 'master_dead' });
  after(() => s.stop());
  test('ssh_exec / ssh_write_file / sync_files fail fast without any remote call', async () => {
    const e = await s.call('ssh_exec', { command: 'ls' });
    assert.equal(e.isError, true); assert.match(e.text, /SSH master connection to fake is dead/);
    const w = await s.call('ssh_write_file', { path: '/home/u/x', content: 'x' });
    assert.equal(w.isError, true); assert.match(w.text, /Write failed: SSH master connection to fake is dead/);
    const y = await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' });
    assert.equal(y.isError, true);
    const kinds = s.logEntries().map(x => x.kind);
    assert.ok(kinds.length > 0 && kinds.every(k => k === 'control'), JSON.stringify(kinds));
  });
  test('poller pauses the watch and reports the dead master', async () => {
    const home = s.home;
    writeFileSync(join(home, '.claude', 'slurm-watches.json'), '[]');
    // Seed a watch for this window via slurm_watches' tty label.
    const tty = (await s.call('slurm_watches')).text.match(/tty=([^)]+)\)/)[1];
    writeFileSync(join(home, '.claude', 'slurm-watches.json'), JSON.stringify([{
      jobId: '541806', tty, host: 'fake', jobName: 'dead', submittedAt: new Date().toISOString(), estimatedSeconds: 900, partition: 'batch', state: 'PENDING',
    }]));
    const r = await waitFor(async () => {
      const w = await s.call('slurm_watches');
      return { ok: /Last poll error: SSH master to fake is dead/.test(w.text), text: w.text };
    });
    assert.ok(r.ok, r.text);
    assert.match(r.text, /541806 \(dead\) \[PENDING\]/);
    assert.ok(s.logEntries().every(x => x.kind === 'control'));
  });
});

describe('sbatch_fail scenario', async () => {
  const s = await startServer({ scenario: 'sbatch_fail' });
  after(() => s.stop());
  test('submit failure is an error and registers no watch', async () => {
    const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'f' });
    assert.equal(r.isError, true);
    assert.match(r.text, /Submit failed: [\s\S]*Invalid account or account\/partition combination/);
    assert.match((await s.call('slurm_watches')).text, /\(no watches for this window\)/);
  });
});

describe('corrupt / malformed state files', async () => {
  test('corrupt slurm-watches.json is quarantined, submit still works', async () => {
    const home = mkdtempSync(join(tmpdir(), 'slurm-mcp-home-'));
    mkdirSync(join(home, '.claude'), { recursive: true });
    writeFileSync(join(home, '.claude', 'slurm-watches.json'), '[{"jobId":');
    const s = await startServer({ home });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'q' });
      assert.equal(r.isError, false, r.text);
      assert.ok(readFileSync(join(home, '.claude', 'slurm-watches.json'), 'utf8').includes('541806'));
    } finally { await s.stop(); }
  });
  test('malformed entries in slurm-watches.json are skipped; submit, watches and guide work (BUG-5)', async () => {
    const home = mkdtempSync(join(tmpdir(), 'slurm-mcp-home-'));
    mkdirSync(join(home, '.claude'), { recursive: true });
    writeFileSync(join(home, '.claude', 'slurm-watches.json'), '[null, 7, {"jobId": 5}, {"jobName": "no-id"}]');
    const s = await startServer({ home });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'n' });
      assert.ok(submitCmd(s), 'sbatch did run');
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Watch registered: job 541806/);
      assert.equal((await s.call('slurm_watches')).isError, false);
      assert.equal((await s.call('guide')).isError, false);
      const f = await s.call('slurm_submit_file', { path: '/home/u/run.sh' });
      assert.equal(f.isError, false, f.text);
    } finally { await s.stop(); }
  });
  test('watch registration failure after a successful sbatch is a warning, never isError (BUG-5)', async () => {
    const home = mkdtempSync(join(tmpdir(), 'slurm-mcp-home-'));
    // A non-empty directory where the watch file should be: every save fails.
    mkdirSync(join(home, '.claude', 'slurm-watches.json', 'blocker'), { recursive: true });
    const s = await startServer({ home, env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'w' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Submitted batch job 541806\n⚠️ The job IS queued \(do not resubmit\), but watch registration failed: /);
      const f = await s.call('slurm_submit_file', { path: '/home/u/run.sh' });
      assert.equal(f.isError, false, f.text);
      assert.match(f.text, /The job IS queued \(do not resubmit\), but watch registration failed/);
    } finally { await s.stop(); }
  });
});

describe('lifecycle', () => {
  test('server exits when stdin closes (no leftover process)', async () => {
    const s = await startServer();
    await s.stop();
    assert.ok(s.child.exitCode === 0 || s.child.signalCode != null, `exit ${s.child.exitCode}/${s.child.signalCode}`);
    assert.equal(s.child.exitCode, 0, 'clean exit via stdin close, not SIGKILL');
  });
});

// ---- Round-3 review fixes (R1-R13) ----

describe('env whitelists accept real-world values (R1)', () => {
  test('HPC_HOST=user@host, HPC_USER with @, SLURM_DEFAULT_PARTITION=gpu.a100', async () => {
    const s = await startServer({ env: { HPC_HOST: 'u@fake', HPC_USER: 'u@ad.example.edu', SLURM_DEFAULT_PARTITION: 'gpu.a100', SLURM_MCP_POLL_MS: '600000' } });
    try {
      assert.match((await s.call('ssh_status')).text, /SSH active/);
      assert.deepEqual(s.logEntries().filter(e => e.kind === 'control').at(-1).argv, ['-O', 'check', 'u@fake']);
      assert.equal((await s.call('slurm_status')).isError, false);
      assert.ok(execs(s).some(e => e.cmd === "squeue -u 'u@ad.example.edu'"), 'user single-quoted');
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'p' });
      assert.equal(r.isError, false, r.text);
      assert.ok(submitCmd(s).includes('\n#SBATCH --partition=gpu.a100\n'));
      assert.deepEqual(execs(s).at(-1).argv.slice(0, cmOpts('u@fake').length + hostArgs('u@fake').length), [...cmOpts('u@fake'), ...hostArgs('u@fake')]);
    } finally { await s.stop(); }
  });
  test('HPC_USER with a backslash (DOMAIN\\user) survives the ssh quoting', async () => {
    const s = await startServer({ env: { HPC_USER: 'DOMAIN\\u', SLURM_MCP_POLL_MS: '600000' } });
    try {
      assert.equal((await s.call('slurm_status')).isError, false);
      assert.ok(execs(s).some(e => e.cmd === "squeue -u 'DOMAIN\\u'"), JSON.stringify(execs(s).map(e => e.cmd)));
    } finally { await s.stop(); }
  });
  const bad = [
    [{ HPC_HOST: '-oProxyCommand=x' }, /HPC_HOST contains an invalid entry "-oProxyCommand=x"/],
    [{ HPC_HOST: '-oProxyCommand' }, /HPC_HOST contains an invalid entry/],
    [{ HPC_HOST: 'u@-oX' }, /HPC_HOST contains an invalid entry/],
    [{ HPC_USER: '-oProxyCommand=x' }, /HPC_USER contains an invalid entry/],
    [{ HPC_USER: "u'x" }, /HPC_USER contains an invalid entry/],
    [{ SLURM_DEFAULT_PARTITION: '-p' }, /SLURM_DEFAULT_PARTITION "-p" must match/],
    [{ SLURM_ACCOUNT: '-A' }, /SLURM_ACCOUNT contains an invalid entry/],
  ];
  for (const [env, re] of bad) {
    test(`exits 1 on ${JSON.stringify(env)}`, async () => {
      const { code, stderr } = await runExpectingExit(env);
      assert.equal(code, 1);
      assert.match(stderr, re);
    });
  }
});

describe('master_unconfigured scenario (R2)', async () => {
  const s = await startServer({ scenario: 'master_unconfigured' });
  after(() => s.stop());
  test('ssh_status explains the direct BatchMode mode', async () => {
    const r = await s.call('ssh_status');
    assert.equal(r.isError, false);
    assert.match(r.text, /ControlMaster not configured — direct BatchMode connections.*configure ControlMaster \(see README\)/);
  });
  test('tools connect directly with BatchMode instead of reporting a dead master', async () => {
    const r = await s.call('ssh_exec', { command: 'ls /home/u' });
    assert.equal(r.isError, false, r.text);
    assert.equal(r.text, 'a.txt\nb.txt');
    assert.deepEqual(execs(s).at(-1).argv.slice(0, 2 + hostArgs().length), ['-o', 'BatchMode=yes', ...hostArgs()]);
  });
  test('the poller completes watches without a ControlMaster', async () => {
    const r0 = await s.call('slurm_submit', { script: 'echo hi', job_name: 'nocm' });
    assert.match(r0.text, /Submitted batch job 541806/);
    const done = await waitFor(async () => {
      const w = await s.call('slurm_watches');
      return { ok: /SLURM job 541806 \(nocm\) COMPLETED/.test(w.text), text: w.text };
    });
    assert.ok(done.ok, done.text);
  });
});

describe('HPC_REQUIRE_MASTER=1 (R2)', async () => {
  const s = await startServer({ scenario: 'master_unconfigured', env: { HPC_REQUIRE_MASTER: '1', SLURM_MCP_POLL_MS: '600000' } });
  after(() => s.stop());
  test('unconfigured is treated as dead: fail fast, no remote traffic', async () => {
    const e = await s.call('ssh_exec', { command: 'ls' });
    assert.equal(e.isError, true);
    assert.match(e.text, /SSH master connection to fake is dead/);
    assert.match((await s.call('ssh_status')).text, /SSH not connected \(HPC_REQUIRE_MASTER=1 and no ControlPath/);
    assert.ok(s.logEntries().every(x => x.kind === 'control'));
  });
});

describe('watch expiry only counts successful polls (R4)', () => {
  test('master dead: a watch older than the TTL is kept (not expired)', async () => {
    const s = await startServer({ scenario: 'master_dead' });
    try {
      const tty = await s.tty();
      const old = new Date(Date.now() - 30 * 24 * 3600_000).toISOString();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'outage', submittedAt: old, lastSeenAt: old })]));
      const r = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /Last poll error: SSH master to fake is dead/.test(w.text), text: w.text };
      });
      assert.ok(r.ok, r.text);
      assert.match(r.text, /541806 \(outage\) \[PENDING\]/, 'watch still listed');
      assert.equal(s.readWatches()[0].unseenSince, undefined, 'a failed poll never starts the expiry clock');
    } finally { await s.stop(); }
  });
  test('sacct answers without the job: unseenSince is set once; seen again → cleared', async () => {
    const s0 = mkdtempSync(join(tmpdir(), 'slurm-mcp-miss-'));
    const s = await startServer({ env: { FAKE_SACCT_MISSING: '541806' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'missing' })]));
      const r = await waitFor(async () => ({ ok: !!s.readWatches()[0]?.unseenSince }));
      assert.ok(r.ok, JSON.stringify(s.readWatches()));
      const first = s.readWatches()[0].unseenSince;
      await new Promise(res => setTimeout(res, 700));
      assert.equal(s.readWatches()[0].unseenSince, first, 'not reset by later polls');
      // An entry whose unseenSince is older than the TTL is expired by the
      // next continuous successful poll that still misses the job (F2).
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'gone', unseenSince: new Date(Date.now() - 49 * 3600_000).toISOString(), lastQueriedAt: new Date().toISOString() })]));
      const gone = await waitFor(async () => ({ ok: s.readWatches().length === 0 }));
      assert.ok(gone.ok, JSON.stringify(s.readWatches()));
    } finally { await s.stop(); rmSync(s0, { recursive: true, force: true }); }
  });
});

describe('per-host backoff (R6)', () => {
  test('a dead cluster does not delay notifications of a healthy one', async () => {
    const s = await startServer({ env: { HPC_HOST: 'hostA,hostB', FAKE_SCENARIO_BY_HOST: 'hostA:master_dead,hostB:normal' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, host: 'hostA', jobId: '541807', jobName: 'on-dead' })]));
      // Let hostA fail repeatedly until its backoff reaches 4s (250ms base).
      const backed = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /hostA is dead.*backoff [4-9]s/.test(w.text), text: w.text };
      }, { timeout: 15_000 });
      assert.ok(backed.ok, backed.text);
      const watches = s.readWatches();
      watches.push(seedWatch({ tty, host: 'hostB', jobName: 'on-healthy' }));
      writeFileSync(s.watchesFile, JSON.stringify(watches));
      const t0 = Date.now();
      const done = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /SLURM job 541806 \(on-healthy\) COMPLETED/.test(w.text), text: w.text };
      }, { timeout: 15_000, every: 50 });
      const latency = Date.now() - t0;
      assert.ok(done.ok, done.text);
      assert.ok(latency < 2000, `healthy host notified after ${latency}ms`);
      assert.match(done.text, /541807 \(on-dead\)/, 'dead host watch kept');
      // hostA is skipped while backing off: far fewer probes than cycles.
      const probesA = s.logEntries().filter(e => e.kind === 'control' && e.argv.at(-1) === 'hostA').length;
      assert.ok(probesA <= 6, `hostA probed ${probesA} times`);
    } finally { await s.stop(); }
  });
});

describe('slurm_logs array ids (R7)', () => {
  test('multi-line scontrol StdOut (array base id) uses the first path, not "Suspicious"', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'empty', FAKE_SCONTROL_STDOUT: '/w/logs/slurm_541822_1.out\n/w/logs/slurm_541822_2.out', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_logs', { job_id: '541822', lines: 5 });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /epoch 2 loss 0\.5/);
      assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/w/logs/slurm_541822_1.out'"));
    } finally { await s.stop(); }
  });
});

describe('SLURM_ACCOUNT optional (R9)', () => {
  test('unset: server starts, no #SBATCH --account line', async () => {
    const s = await startServer({ env: { SLURM_ACCOUNT: '', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'noacct' });
      assert.equal(r.isError, false, r.text);
      assert.ok(!/--account/.test(submitCmd(s)), submitCmd(s));
    } finally { await s.stop(); }
  });
  test('per-cluster list with an empty entry: no --account on that cluster', async () => {
    const s = await startServer({ env: { HPC_HOST: 'fake,other', SLURM_ACCOUNT: 'acct,', SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'a1' });
      assert.ok(submitCmd(s).includes('\n#SBATCH --account=acct\n'));
      await s.call('cluster_switch', { host: 'other' });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'a2' });
      const last = execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1);
      assert.ok(!/--account/.test(last), last);
    } finally { await s.stop(); }
  });
});

describe('resource_report portability (R10)', () => {
  test('-S date computed locally, user quoted', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('resource_report', { days: 3 });
      const cmd = execs(s).map(e => e.cmd).find(c => c.startsWith('sacct -u '));
      assert.match(cmd, /^sacct -u 'u' --format=\S+ -P -S \d{4}-\d{2}-\d{2} -n$/);
    } finally { await s.stop(); }
  });
});

describe('tmux tools (R12)', async () => {
  const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
  after(() => s.stop());
  const tmuxCalls = () => s.logEntries().filter(e => e.kind === 'tmux').map(e => e.argv);
  test('terminal_send: text is literal after "--", special keys are keys', async () => {
    await s.call('terminal_send', { session: 't1', keys: '-n hi' });
    assert.deepEqual(tmuxCalls().find(a => a[0] === 'send-keys'), ['send-keys', '-t', 't1', '-l', '--', '-n hi']);
    await s.call('terminal_send', { session: 't1', keys: 'Ctrl-C' });
    assert.deepEqual(tmuxCalls().filter(a => a[0] === 'send-keys').at(-1), ['send-keys', '-t', 't1', '--', 'C-c']);
  });
  test('terminal_exec: command literal, then Enter as a key', async () => {
    await s.call('terminal_exec', { session: 't1', command: '-rf echo Enter', wait: 10 });
    const sk = tmuxCalls().filter(a => a[0] === 'send-keys').slice(-2);
    assert.deepEqual(sk, [['send-keys', '-t', 't1', '-l', '--', '-rf echo Enter'], ['send-keys', '-t', 't1', '--', 'Enter']]);
  });
});

describe('sbatch GPU rejection hint (R13)', () => {
  test('gres error → hint to set SLURM_DEFAULT_GPUS=0 / gpus:0', async () => {
    const s = await startServer({ scenario: 'sbatch_fail', env: { FAKE_SBATCH_ERR: 'gres', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g' });
      assert.equal(r.isError, true);
      assert.match(r.text, /Invalid generic resource/);
      assert.match(r.text, /this site may not offer GPUs: set SLURM_DEFAULT_GPUS=0 or pass gpus:0/i);
    } finally { await s.stop(); }
  });
  test('an unrelated sbatch error (script contains --gres) gets no GPU hint', async () => {
    const s = await startServer({ scenario: 'sbatch_fail', env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'a' });
      assert.match(r.text, /Invalid account/);
      assert.doesNotMatch(r.text, /may not offer GPUs/);
    } finally { await s.stop(); }
  });
});

// ---- Round-4 review fixes (C1-C14) ----

describe('ProxyCommand=false only in ControlMaster mode (C1)', () => {
  const sshCalls = (s) => s.logEntries().filter(e => e.kind === 'exec' || e.kind === 'write');
  const rsyncE = (s) => s.logEntries().filter(e => e.kind === 'rsync').map(e => e.argv[e.argv.indexOf('-e') + 1]);
  test('alive master: every ssh call (tools + poller) and rsync -e carry ProxyCommand=false', async () => {
    const s = await startServer();
    try {
      await s.call('ssh_exec', { command: 'ls /home/u' });
      await s.call('ssh_write_file', { path: '/home/u/f', content: 'x' });
      await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'pc' });
      const done = await waitFor(async () => ({ ok: execs(s).some(e => /^sacct -j [\d,]+ --format=JobID/.test(e.cmd)) }));
      assert.ok(done.ok, 'poller ran a batched sacct');
      const calls = sshCalls(s);
      assert.ok(calls.length >= 4);
      for (const c of calls) assert.deepEqual(c.argv.slice(0, 6), cmOpts(), JSON.stringify(c.argv));
      assert.deepEqual(rsyncE(s), ['ssh -o BatchMode=yes -o ControlPath=/tmp/fake-cm/fake -o ProxyCommand=false']);
      // The ControlPath comes from the local `ssh -G`, never from a remote call.
      assert.ok(s.logEntries().some(e => e.kind === 'config' && e.argv[1] === 'fake'));
    } finally { await s.stop(); }
  });
  test('unresolvable ControlPath with HPC_ALLOW_UNSAFE_REUSE=1: plain BatchMode, never ProxyCommand=false without a pinned path', async () => {
    const s = await startServer({ env: { FAKE_CONTROLPATH: 'none', HPC_ALLOW_UNSAFE_REUSE: '1', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('ssh_exec', { command: 'ls /home/u' });
      assert.equal(r.text, 'a.txt\nb.txt');
      assert.deepEqual(execs(s).at(-1).argv.slice(0, 2 + hostArgs().length), ['-o', 'BatchMode=yes', ...hostArgs()]);
      assert.match(s.stderr(), /ControlPath for fake not resolvable via ssh -G/);
    } finally { await s.stop(); }
  });
  test('unconfigured (direct mode): no ProxyCommand=false anywhere', async () => {
    const s = await startServer({ scenario: 'master_unconfigured' });
    try {
      await s.call('ssh_exec', { command: 'ls /home/u' });
      await s.call('ssh_write_file', { path: '/home/u/f', content: 'x' });
      await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'pc' });
      const done = await waitFor(async () => ({ ok: execs(s).some(e => /^sacct -j [\d,]+ --format=JobID/.test(e.cmd)) }));
      assert.ok(done.ok, 'poller ran a batched sacct');
      const calls = sshCalls(s);
      assert.ok(calls.length >= 4);
      for (const c of calls) {
        const ha = /^bash --login -c /.test(c.argv.at(-1) || '') || (c.kind === 'write' && !c.persistent) ? ['fake'] : hostArgs();
        assert.deepEqual(c.argv.slice(0, 2 + ha.length), ['-o', 'BatchMode=yes', ...ha], JSON.stringify(c.argv));
        assert.ok(!c.argv.includes('ProxyCommand=false'));
      }
      assert.deepEqual(rsyncE(s), ['ssh -o BatchMode=yes']);
    } finally { await s.stop(); }
  });
});

describe('busy heartbeat during blocking ssh calls (C2)', () => {
  test('a long ssh_exec announces busyUntil = now + timeout + 5s; the end of the call clears it', async () => {
    const s = await startServer({ env: { FAKE_DELAY_MS: '1500', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const tty = await s.tty();
      const hbFile = join(s.home, '.claude', 'hpc-pollers', `${tty}.json`);
      const t0 = Date.now();
      const pending = s.call('ssh_exec', { command: 'ls /home/u', timeout: 60000, login: true }); // the blocking (legacy login-shell) path; the persistent shell is async and needs no busy heartbeat
      const busy = await waitFor(async () => {
        let hb = null;
        try { hb = JSON.parse(readFileSync(hbFile, 'utf8')); } catch { /* mid-write */ }
        return { ok: hb?.busyUntil != null, hb };
      }, { timeout: 5000, every: 20 });
      assert.ok(busy.ok, `no busyUntil during the call: ${JSON.stringify(busy.hb)}`);
      assert.ok(busy.hb.busyUntil >= t0 + 60000 + 5000 - 50, `busyUntil ${busy.hb.busyUntil - t0}ms after start`);
      const r = await pending;
      assert.equal(r.text, 'a.txt\nb.txt');
      const after = JSON.parse(readFileSync(hbFile, 'utf8'));
      assert.equal(after.busyUntil, undefined, 'heartbeat refreshed without busyUntil after the call');
      assert.ok(after.at >= busy.hb.at);
    } finally { await s.stop(); }
  });
});

describe('notification file hygiene (C3)', () => {
  test('[null] in slurm-notifications.json: slurm_submit still reports Submitted', async () => {
    const home = mkdtempSync(join(tmpdir(), 'slurm-mcp-home-'));
    mkdirSync(join(home, '.claude'), { recursive: true });
    writeFileSync(join(home, '.claude', 'slurm-notifications.json'), '[null, 7, "x"]');
    const s = await startServer({ home, env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'nn' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Submitted batch job 541806/);
      assert.equal((await s.call('workdir_get')).isError, false);
    } finally { await s.stop(); }
  });
});

describe('workdir per cluster (C6)', () => {
  test('cluster_switch: workdir_get no longer returns the other cluster\'s dir', async () => {
    const s = await startServer({ env: { HPC_HOST: 'fake,other', SLURM_MCP_POLL_MS: '600000' } });
    try {
      assert.equal((await s.call('workdir_set', { path: '/home/u/on-fake' })).isError, false);
      assert.match((await s.call('workdir_get')).text, /working directory: \/home\/u\/on-fake/);
      await s.call('cluster_switch', { host: 'other' });
      const g = await s.call('workdir_get');
      assert.doesNotMatch(g.text, /on-fake/);
      assert.match(g.text, /has no working directory set/);
      await s.call('workdir_set', { path: '/home/u/on-other' });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'o' });
      assert.ok(submitCmd(s).includes("\ncd -- '/home/u/on-other' || exit 1\n"), submitCmd(s));
      await s.call('cluster_switch', { host: 'fake' });
      assert.match((await s.call('workdir_get')).text, /working directory: \/home\/u\/on-fake/);
    } finally { await s.stop(); }
  });
  test('legacy workdir file without host belongs to the first cluster', async () => {
    const s = await startServer({ env: { HPC_HOST: 'fake,other', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const tty = await s.tty();
      mkdirSync(join(s.home, '.claude', 'hpc-workdirs'), { recursive: true });
      writeFileSync(join(s.home, '.claude', 'hpc-workdirs', `${tty}.json`), JSON.stringify({ tty, workdir: '/home/u/legacy', setAt: 'x' }));
      assert.match((await s.call('workdir_get')).text, /working directory: \/home\/u\/legacy/);
      await s.call('cluster_switch', { host: 'other' });
      assert.doesNotMatch((await s.call('workdir_get')).text, /legacy/);
      await s.call('workdir_set', { path: '/home/u/o2' }); // keeps the legacy entry of "fake"
      await s.call('cluster_switch', { host: 'fake' });
      assert.match((await s.call('workdir_get')).text, /working directory: \/home\/u\/legacy/);
    } finally { await s.stop(); }
  });
});

describe('small portability fixes (C8, C9, C10, C12)', async () => {
  const s = await startServer({ env: { FAKE_STDOUT: 'empty', FAKE_SCONTROL_STDOUT: '/scratch/a=b/my log.out', SLURM_MCP_POLL_MS: '600000' } });
  after(() => s.stop());
  test('slurm_logs: scontrol StdOut with "=" and a space is read whole (C8)', async () => {
    const r = await s.call('slurm_logs', { job_id: '541806', lines: 5 });
    assert.equal(r.isError, false, r.text);
    assert.ok(execs(s).some(e => e.cmd === "scontrol show job -o '541806' 2>/dev/null"));
    assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/scratch/a=b/my log.out'"), JSON.stringify(execs(s).map(e => e.cmd)));
  });
  test('slurm_submit rejects output_dir with "%" (C9)', async () => {
    const r = await s.call('slurm_submit', { script: 'echo hi', output_dir: 'logs/%j' });
    assert.equal(r.isError, true);
    assert.match(r.text, /output_dir "logs\/%j" must not contain "%"/);
  });
  test('sync_files expands a leading ~/ of local_path (C10)', async () => {
    const r = await s.call('sync_files', { direction: 'download', local_path: '~/data/', remote_path: '~/x' });
    assert.equal(r.isError, false, r.text);
    assert.deepEqual(s.logEntries().filter(e => e.kind === 'rsync').at(-1).argv.slice(-3), ['--', 'fake:~/x', `${s.home}/data/`]);
    const bad = await s.call('sync_files', { direction: 'upload', local_path: '~other/x', remote_path: '~/x' });
    assert.equal(bad.isError, true);
    assert.match(bad.text, /must be an absolute path/);
  });
  test('slurm_status / slurm_cancel accept a hetjob component id (C12)', async () => {
    const st = await s.call('slurm_status', { job_id: '541806+1' });
    assert.equal(st.isError, false, st.text);
    assert.ok(execs(s).some(e => e.cmd === "squeue -j '541806+1'"));
    const c = await s.call('slurm_cancel', { job_id: '541806+1' });
    assert.equal(c.isError, false, c.text);
    assert.ok(execs(s).some(e => e.cmd.startsWith("scancel '541806+1'")));
  });
});

// ---- Final review fixes (F1-F10) ----

describe('ControlPath unresolvable → fail-local (F1)', () => {
  const remote = (s) => s.logEntries().filter(e => ['exec', 'write', 'rsync'].includes(e.kind));
  const cases = [
    ['ssh -G reports a %C path', { FAKE_CONTROLPATH: '/tmp/fake-cm/%C' }, /unexpanded "%" token/],
    ['ssh -G reports a path with a quote', { FAKE_CONTROLPATH: '/tmp/fake"cm/x' }, /quotes, backslashes, tabs/],
    ['ssh -G fails', { FAKE_SSH_G_FAIL: '1' }, /ssh -G fake failed: ssh: .*Bad configuration option/],
  ];
  for (const [name, env, why] of cases) {
    test(`${name}: every tool and the poller refuse, zero remote exec`, async () => {
      const s = await startServer({ env });
      try {
        const tty = await s.tty();
        writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'cp' })]));
        for (const [tool, args] of [['ssh_exec', { command: 'ls' }], ['ssh_write_file', { path: '/home/u/f', content: 'x' }],
          ['sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' }], ['slurm_submit', { script: 'echo hi', job_name: 'cp' }]]) {
          const r = await s.call(tool, args);
          assert.equal(r.isError, true, `${tool}: ${r.text}`);
          assert.match(r.text, /ControlMaster detected but its ControlPath could not be resolved safely \(.*\); refusing to open a new connection\. Set HPC_ALLOW_UNSAFE_REUSE=1 to override/, tool);
          assert.match(r.text, why, tool);
        }
        const polled = await waitFor(async () => {
          const w = await s.call('slurm_watches');
          return { ok: /Last poll error: .*refusing to open a new connection/.test(w.text), text: w.text };
        });
        assert.ok(polled.ok, polled.text);
        assert.deepEqual(remote(s), [], 'no remote exec / write / rsync');
        assert.ok(s.logEntries().some(e => e.kind === 'config'), 'the ControlPath was looked up locally');
      } finally { await s.stop(); }
    });
  }
  test('a ControlPath with a space is usable: quoted for ssh -o and for rsync -e', async () => {
    const s = await startServer({ env: { FAKE_CONTROLPATH: '/tmp/fake cm/x', SLURM_MCP_POLL_MS: '600000' } });
    try {
      assert.equal((await s.call('ssh_exec', { command: 'ls' })).text, 'a.txt\nb.txt');
      assert.deepEqual(execs(s).at(-1).argv.slice(0, 6 + hostArgs().length), ['-o', 'BatchMode=yes', '-o', 'ControlPath="/tmp/fake cm/x"', '-o', 'ProxyCommand=false', ...hostArgs()]);
      await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' });
      const rs = s.logEntries().filter(e => e.kind === 'rsync').at(-1);
      assert.equal(rs.argv[rs.argv.indexOf('-e') + 1], `ssh -o BatchMode=yes -o 'ControlPath="/tmp/fake cm/x"' -o ProxyCommand=false`);
    } finally { await s.stop(); }
  });
  test('HPC_ALLOW_UNSAFE_REUSE=1 lets the call through with plain BatchMode', async () => {
    const s = await startServer({ env: { FAKE_CONTROLPATH: '/tmp/fake-cm/%C', HPC_ALLOW_UNSAFE_REUSE: '1', SLURM_MCP_POLL_MS: '600000' } });
    try {
      assert.equal((await s.call('ssh_exec', { command: 'ls' })).text, 'a.txt\nb.txt');
      assert.deepEqual(execs(s).at(-1).argv.slice(0, 2 + hostArgs().length), ['-o', 'BatchMode=yes', ...hostArgs()]);
    } finally { await s.stop(); }
  });
  test('HPC_REQUIRE_MASTER=1 ignores the override', async () => {
    const s = await startServer({ env: { FAKE_SSH_G_FAIL: '1', HPC_ALLOW_UNSAFE_REUSE: '1', HPC_REQUIRE_MASTER: '1', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('ssh_exec', { command: 'ls' });
      assert.equal(r.isError, true);
      assert.match(r.text, /refusing to open a new connection.*not honored while HPC_REQUIRE_MASTER=1/);
      assert.deepEqual(remote(s), []);
    } finally { await s.stop(); }
  });
});

describe('watch expiry is decided at poll time only (F2)', () => {
  const old = () => new Date(Date.now() - 3 * 24 * 3600_000).toISOString();
  test('absent once → 3 days → master dead → reconnect: job RUNNING again, watch kept and finally notifies', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'slurm-mcp-f2-'));
    const dead = join(dir, 'dead'); const gate = join(dir, 'done');
    writeFileSync(dead, '');
    const s = await startServer({ env: { FAKE_DEAD_FILE: dead, FAKE_RUNNING_UNTIL: gate } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'outage', submittedAt: old(), unseenSince: old(), lastQueriedAt: old() })]));
      const deadRounds = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /Last poll error: SSH master to fake is dead/.test(w.text), text: w.text };
      });
      assert.ok(deadRounds.ok, deadRounds.text);
      assert.match(deadRounds.text, /541806 \(outage\) \[PENDING\]/, 'not expired while the master is dead');
      assert.equal(s.readWatches().length, 1);
      rmSync(dead);
      const running = await waitFor(async () => {
        const w = s.readWatches()[0];
        return { ok: w?.state === 'RUNNING' && w.unseenSince === undefined, w };
      }, { timeout: 15_000 });
      assert.ok(running.ok, JSON.stringify(running.w));
      writeFileSync(gate, '');
      const done = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /SLURM job 541806 \(outage\) COMPLETED/.test(w.text), text: w.text };
      });
      assert.ok(done.ok, done.text);
    } finally { await s.stop(); rmSync(dir, { recursive: true, force: true }); }
  });
  test('long outage, still absent after reconnect: first poll only restarts the clock', async () => {
    const s = await startServer({ env: { FAKE_SACCT_MISSING: '541806' } });
    try {
      const tty = await s.tty();
      const unseen = old();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'gap', submittedAt: old(), unseenSince: unseen, lastQueriedAt: old() })]));
      const r = await waitFor(async () => {
        const w = s.readWatches()[0];
        return { ok: w && w.unseenSince !== unseen, w };
      });
      assert.ok(r.ok, JSON.stringify(r.w));
      assert.ok(Date.now() - Date.parse(r.w.unseenSince) < 60_000, 'unseenSince restarted');
      await new Promise(res => setTimeout(res, 800)); // several more polls
      assert.equal(s.readWatches().length, 1, 'kept: absence clock restarted');
    } finally { await s.stop(); }
  });
  test('master dead with a TTL-old unseenSince: kept; reconnect and still absent → deleted', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'slurm-mcp-f2b-'));
    const dead = join(dir, 'dead');
    writeFileSync(dead, '');
    const s = await startServer({ env: { FAKE_DEAD_FILE: dead, FAKE_SACCT_MISSING: '541806' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'vanished', submittedAt: old(), unseenSince: old(), lastQueriedAt: new Date().toISOString() })]));
      const deadRounds = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /Last poll error: SSH master to fake is dead/.test(w.text), text: w.text };
      });
      assert.ok(deadRounds.ok, deadRounds.text);
      assert.match(deadRounds.text, /541806 \(vanished\)/, 'loading never expires');
      assert.equal(s.readWatches().length, 1);
      rmSync(dead);
      const gone = await waitFor(async () => ({ ok: s.readWatches().length === 0 }), { timeout: 15_000 });
      assert.ok(gone.ok, JSON.stringify(s.readWatches()));
      assert.match(s.stderr(), /Watch 541806 on fake expired: not reported by sacct since/);
    } finally { await s.stop(); rmSync(dir, { recursive: true, force: true }); }
  });
});

describe('"%" in the final log directory (F4)', () => {
  test('workdir_set rejects "%"; a stored legacy workdir with "%" blocks submit before sbatch', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const w = await s.call('workdir_set', { path: '/home/u/run_%j' });
      assert.equal(w.isError, true);
      assert.match(w.text, /must not contain "%"/);
      const tty = await s.tty();
      mkdirSync(join(s.home, '.claude', 'hpc-workdirs'), { recursive: true });
      writeFileSync(join(s.home, '.claude', 'hpc-workdirs', `${tty}.json`), JSON.stringify({ tty, workdir: '/home/u/run_%A', setAt: 'x' }));
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'pct' });
      assert.equal(r.isError, true, r.text);
      assert.match(r.text, /Submit rejected: log directory "\/home\/u\/run_%A\/results\/logs" contains "%"/);
      assert.equal(submitCmd(s), undefined, 'no sbatch');
    } finally { await s.stop(); }
  });
});

describe('rsync protect-args and remote_path whitespace (F5)', () => {
  test('-s when the local rsync supports it; remote_path with whitespace rejected before rsync', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('sync_files', { direction: 'download', local_path: '/tmp/y', remote_path: '~/data/' });
      const rs = s.logEntries().filter(e => e.kind === 'rsync');
      assert.equal(rs.length, 1);
      assert.deepEqual(rs[0].argv.slice(0, 3), ['-avz', '--partial', '-s']);
      for (const remote_path of ['~/my data', '~/a\tb', ' ~/x']) {
        const r = await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path });
        assert.equal(r.isError, true, remote_path);
        assert.match(r.text, /remote_path contains (whitespace|unsafe characters)/);
      }
      // quotes / globs would be expanded by the remote shell when -s is missing:
      // `/data/""` → /data/ and --delete would prune the wrong directory.
      for (const remote_path of ['/data/""', '/data/*', '~/x/{a,b}']) {
        const r = await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path, delete: true });
        assert.equal(r.isError, true, remote_path);
        assert.match(r.text, /remote_path may only contain/);
      }
      assert.equal(s.logEntries().filter(e => e.kind === 'rsync').length, 1, 'no rsync for rejected paths');
    } finally { await s.stop(); }
  });
  test('openrsync without -s: argv has no -s, sync still works', async () => {
    const s = await startServer({ env: { FAKE_RSYNC_NO_S: '1', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('sync_files', { direction: 'upload', local_path: '/tmp/x', remote_path: '~/x' });
      assert.equal(r.isError, false, r.text);
      const rs = s.logEntries().filter(e => e.kind === 'rsync').at(-1);
      assert.deepEqual(rs.argv.slice(0, 3), ['-avz', '--partial', '-e']);
    } finally { await s.stop(); }
  });
});

describe('sites without Slurm accounting (F6)', () => {
  test('submit warns and registers no watch; slurm_watches shows the reason', async () => {
    const s = await startServer({ scenario: 'sacct_disabled' });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'noacct' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Submitted batch job 541806/);
      assert.match(r.text, /⚠️ sacct unavailable on this cluster — job watches cannot complete; use slurm_status 541806/);
      assert.doesNotMatch(r.text, /Watch registered/);
      assert.ok(!existsSync(s.watchesFile) || s.readWatches().length === 0, 'no watch');
      const w = await s.call('slurm_watches');
      assert.match(w.text, /sacct unavailable on this cluster.*\(fake: sacct: error: Slurm accounting storage is disabled\)/);
    } finally { await s.stop(); }
  });
  test('the poller detects it from a watch registered before (e.g. by another window)', async () => {
    const s = await startServer({ scenario: 'sacct_disabled' });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'before' })]));
      const r = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /sacct unavailable on this cluster — job watches cannot complete; use slurm_status \(fake: /.test(w.text), text: w.text };
      });
      assert.ok(r.ok, r.text);
      const f = await s.call('slurm_submit_file', { path: '/home/u/job.sh' });
      assert.match(f.text, /sacct unavailable on this cluster/);
      assert.equal(s.readWatches().length, 1, 'only the old watch');
    } finally { await s.stop(); }
  });
});

describe('invalid time fields are repaired and persisted (F7)', () => {
  test('garbage submittedAt: persisted as a real date, so the orphan grace can elapse', async () => {
    const s = await startServer();
    try {
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty: 'ttys-gone', jobName: 'badtime', submittedAt: 'yesterday-ish', unseenSince: 'nope' })]));
      const r = await waitFor(async () => {
        const w = s.readWatches()[0];
        return { ok: w && Number.isFinite(Date.parse(w.submittedAt)) && Number.isFinite(Date.parse(w.unseenSince)), w };
      });
      assert.ok(r.ok, JSON.stringify(r.w));
      assert.match(s.stderr(), /invalid submittedAt "yesterday-ish", treated as now/);
    } finally { await s.stop(); }
  });
});

describe('watches of unconfigured hosts (F8)', () => {
  test('never polled, probed or adopted; slurm_watches says "not configured"', async () => {
    const s = await startServer({ env: { FAKE_SCENARIO_BY_HOST: 'stranger:normal' } });
    try {
      const tty = await s.tty();
      const old = new Date(Date.now() - 3600_000).toISOString();
      writeFileSync(s.watchesFile, JSON.stringify([
        seedWatch({ tty, host: 'stranger', jobName: 'mine-stranger' }),
        seedWatch({ tty: 'ttys-gone', host: 'stranger', jobId: '541807', jobName: 'orphan-stranger', submittedAt: old }),
      ]));
      const polls = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        const n = Number(w.text.match(/#(\d+)\)/)?.[1] || 0);
        return { ok: n >= 5, text: w.text };
      });
      assert.ok(polls.ok, polls.text);
      assert.match(polls.text, /541806 \(mine-stranger\) .*host stranger not configured \(not in HPC_HOST\), not polled/);
      assert.deepEqual(s.logEntries().filter(e => e.argv.includes('stranger')), [], 'zero ssh toward the unknown host');
      assert.equal(s.readWatches().find(w => w.jobId === '541807').tty, 'ttys-gone', 'not adopted');
    } finally { await s.stop(); }
  });
});

describe('tty whitelist in the watch file (F9)', () => {
  test('a "../" tty is dropped before it can reach a heartbeat path', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty: '../../evil', jobName: 'evil' })]));
      const w = await s.call('slurm_watches');
      assert.doesNotMatch(w.text, /Other windows/);
      assert.match(s.stderr(), /Ignoring malformed watch entry/);
    } finally { await s.stop(); }
  });
});

describe('legacy workdir file (F10)', () => {
  test('{tty, workdir} without host: submit writes cd -- \'<dir>\'', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const tty = await s.tty();
      mkdirSync(join(s.home, '.claude', 'hpc-workdirs'), { recursive: true });
      writeFileSync(join(s.home, '.claude', 'hpc-workdirs', `${tty}.json`), JSON.stringify({ tty, workdir: '/home/u/legacy-proj' }));
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'leg' });
      assert.equal(r.isError, false, r.text);
      const cmd = submitCmd(s);
      assert.ok(cmd.includes("\ncd -- '/home/u/legacy-proj' || exit 1\n"), cmd);
      assert.ok(cmd.includes('#SBATCH --output=/home/u/legacy-proj/results/logs/slurm_%j.out'), cmd);
    } finally { await s.stop(); }
  });
});

// ---- Final review, Gemini items (G1-G7) ----

describe('slurm_logs: "(null)" StdOut falls through to scontrol (G1)', () => {
  test('sacct "(null)" is not read as a path', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'null', FAKE_SCONTROL_STDOUT: '/w/logs/slurm_541806.out', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_logs', { job_id: '541806', lines: 5 });
      assert.equal(r.isError, false, r.text);
      assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/w/logs/slurm_541806.out'"), JSON.stringify(execs(s).map(e => e.cmd)));
      assert.ok(!execs(s).some(e => /\(null\)/.test(e.cmd) && /^(tail|cat) /.test(e.cmd)));
    } finally { await s.stop(); }
  });
});

describe('ssh_write_file with empty content (G2)', () => {
  test('content "" writes an empty file', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('ssh_write_file', { path: '/home/u/empty', content: '' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Written 0 bytes → \/home\/u\/empty/);
      const w = s.logEntries().filter(e => e.kind === 'write').at(-1);
      assert.equal(w.path, '/home/u/empty');
      assert.equal(w.bytes, 0);
      const none = await s.call('ssh_write_file', { path: '/home/u/x' });
      assert.equal(none.isError, true);
      assert.match(none.text, /provide either content or from_file/);
    } finally { await s.stop(); }
  });
});

describe('large sacct output in the poller (G4)', () => {
  test('6 MB of sacct rows: the watch still completes', async () => {
    const s = await startServer({ env: { FAKE_SACCT_PAD_MB: '6' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'big' })]));
      const done = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /SLURM job 541806 \(big\) COMPLETED/.test(w.text), text: w.text };
      }, { timeout: 15_000 });
      assert.ok(done.ok, done.text);
    } finally { await s.stop(); }
  });
  test('over 32 MB: readable lastPollError, watch kept, server alive', async () => {
    const s = await startServer({ env: { FAKE_SACCT_PAD_MB: '40' } });
    try {
      const tty = await s.tty();
      writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobName: 'huge' })]));
      const r = await waitFor(async () => {
        const w = await s.call('slurm_watches');
        return { ok: /Last poll error: batch sacct \(fake\): output exceeded 32 MB \(1 watched job\(s\) in one sacct query\)/.test(w.text), text: w.text };
      }, { timeout: 20_000 });
      assert.ok(r.ok, r.text);
      assert.match(r.text, /541806 \(huge\)/);
    } finally { await s.stop(); }
  });
});

describe('per-cluster submit defaults (G5)', () => {
  test('SLURM_DEFAULT_PARTITION / SLURM_DEFAULT_GPUS lists follow HPC_HOST order', async () => {
    const s = await startServer({ env: { HPC_HOST: 'fake,other', SLURM_DEFAULT_PARTITION: 'batch,standard-s', SLURM_DEFAULT_GPUS: '1,0', SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'p1' });
      let cmd = submitCmd(s);
      assert.ok(cmd.includes('\n#SBATCH --partition=batch\n') && cmd.includes('\n#SBATCH --gres=gpu:1\n'), cmd);
      await s.call('cluster_switch', { host: 'other' });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'p2' });
      cmd = execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1);
      assert.ok(cmd.includes('\n#SBATCH --partition=standard-s\n'), cmd);
      assert.ok(!/--gres/.test(cmd), cmd);
    } finally { await s.stop(); }
  });
  test('a single value applies to every cluster', async () => {
    const s = await startServer({ env: { HPC_HOST: 'fake,other', SLURM_DEFAULT_PARTITION: 'gpu.a100', SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('cluster_switch', { host: 'other' });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'p3' });
      assert.ok(submitCmd(s).includes('\n#SBATCH --partition=gpu.a100\n'));
    } finally { await s.stop(); }
  });
});

describe('manual ssh success ends the poller backoff (G7)', () => {
  // Waits until the host's backoff has just grown to 8s, so without the fix
  // the next poll attempt would be ~8s away.
  async function backOff(s, dead) {
    writeFileSync(dead, '');
    const r = await waitFor(async () => {
      const w = await s.call('slurm_watches');
      return { ok: /SSH master to fake is dead.*backoff (8|16|32)s/.test(w.text), text: w.text };
    }, { timeout: 20_000, every: 50 });
    assert.ok(r.ok, r.text);
    rmSync(dead);
  }
  test('ssh_status (alive) and ssh_exec clear the host backoff', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'slurm-mcp-g7-'));
    const dead = join(dir, 'dead');
    const s = await startServer({ env: { FAKE_DEAD_FILE: dead } });
    try {
      const tty = await s.tty();
      for (const [tool, args, jobId] of [['ssh_status', {}, '541806'], ['ssh_exec', { command: 'ls' }, '541807']]) {
        writeFileSync(s.watchesFile, JSON.stringify([seedWatch({ tty, jobId, jobName: `via-${tool}` })]));
        await backOff(s, dead);
        const t0 = Date.now();
        const r = await s.call(tool, args);
        assert.equal(r.isError, false, r.text);
        const done = await waitFor(async () => {
          const w = await s.call('slurm_watches');
          return { ok: new RegExp(`SLURM job ${jobId} \\(via-${tool}\\) COMPLETED`).test(w.text), text: w.text };
        }, { timeout: 15_000, every: 50 });
        assert.ok(done.ok, done.text);
        assert.ok(Date.now() - t0 < 3000, `${tool}: watch resumed after ${Date.now() - t0}ms`);
      }
    } finally { await s.stop(); rmSync(dir, { recursive: true, force: true }); }
  });
});

// ---- Live experiment fixes (D1, D3) ----

describe('slurm_logs remembers --output patterns (D1)', () => {
  const LOGDIR = '/users/u/finding/results/config_compare/logs';
  test('custom absolute output_dir: found after sacct/scontrol forgot the job', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'empty', FAKE_LS_EXISTS: `${LOGDIR}/slurm_541806.out`, SLURM_MCP_POLL_MS: '600000' } });
    try {
      const sub = await s.call('slurm_submit', { script: 'echo hi', output_dir: LOGDIR });
      assert.equal(sub.isError, false, sub.text);
      const map = JSON.parse(readFileSync(join(s.home, '.claude', 'slurm-outputs.json'), 'utf8'));
      assert.equal(map['fake|541806'].pattern, `${LOGDIR}/slurm_%j.out`);
      assert.equal(s.readWatches().find(w => w.jobId === '541806').outputPattern, `${LOGDIR}/slurm_%j.out`);
      const r = await s.call('slurm_logs', { job_id: '541806', lines: 0 });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /epoch 2 loss 0\.5/);
      assert.ok(execs(s).some(e => e.cmd === `tail -c 1048576 '${LOGDIR}/slurm_541806.out'`), JSON.stringify(execs(s).map(e => e.cmd)));
    } finally { await s.stop(); }
  });
  test('array task "541822_5": %A_%a expanded from the remembered pattern', async () => {
    const s = await startServer({ scenario: 'array', env: { FAKE_STDOUT: 'empty', FAKE_LS_EXISTS: `${LOGDIR}/slurm_541822_5.out`, SLURM_MCP_POLL_MS: '600000' } });
    try {
      const sub = await s.call('slurm_submit', { script: 'echo $SLURM_ARRAY_TASK_ID', output_dir: LOGDIR, array: '1-9' });
      assert.equal(sub.isError, false, sub.text);
      const r = await s.call('slurm_logs', { job_id: '541822_5', lines: 5 });
      assert.equal(r.isError, false, r.text);
      assert.ok(execs(s).some(e => e.cmd === `tail -n 5 '${LOGDIR}/slurm_541822_5.out'`), JSON.stringify(execs(s).map(e => e.cmd)));
    } finally { await s.stop(); }
  });
  test('log not there yet: the message names the expected file and the `path` parameter', async () => {
    const s = await startServer({ env: { FAKE_STDOUT: 'empty', SLURM_MCP_POLL_MS: '600000' } });
    try {
      await s.call('slurm_submit', { script: 'echo hi', output_dir: LOGDIR });
      const r = await s.call('slurm_logs', { job_id: '541806' });
      assert.match(r.text, new RegExp(`Expected ${LOGDIR}/slurm_541806\\.out`));
      assert.match(r.text, /pass `path`/);
    } finally { await s.stop(); }
  });
  test('slurm_submit_file: #SBATCH --output of the script is remembered (%x filled in)', async () => {
    const header = '#!/bin/bash\n#SBATCH --job-name=cmp\n#SBATCH --output=/scratch/u/%x_%j.log\nsrun python x.py';
    const s = await startServer({ env: { FAKE_STDOUT: 'empty', FAKE_SCRIPT_HEADER: header, FAKE_LS_EXISTS: '/scratch/u/cmp_541806.log', SLURM_MCP_POLL_MS: '600000' } });
    try {
      const sub = await s.call('slurm_submit_file', { path: '/home/u/job.slurm' });
      assert.equal(sub.isError, false, sub.text);
      assert.ok(execs(s).some(e => e.cmd === "head -n 500 '/home/u/job.slurm'"));
      const r = await s.call('slurm_logs', { job_id: '541806', lines: 5 });
      assert.ok(execs(s).some(e => e.cmd === "tail -n 5 '/scratch/u/cmp_541806.log'"), r.text);
    } finally { await s.stop(); }
  });
  test('explicit `path` is read directly; unsafe paths are rejected', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_logs', { job_id: '541806', path: '/users/u/other/run.log', lines: 0 });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /epoch 2 loss 0\.5/);
      assert.ok(execs(s).some(e => e.cmd === "tail -c 1048576 '/users/u/other/run.log'"));
      assert.ok(!execs(s).some(e => /^sacct -j '541806' --format=StdOut/.test(e.cmd)), 'no lookup when path is given');
      for (const bad of ['/w/../etc/passwd', '/w/$(id).log', '']) {
        const b = await s.call('slurm_logs', { job_id: '541806', path: bad });
        assert.equal(b.isError, true, bad);
      }
    } finally { await s.stop(); }
  });
});

describe('state snapshot (lib/snapshot.mjs)', () => {
  const snapCalls = (s) => execs(s).filter(e => /^echo '###mine'/.test(e.cmd));
  test('slurm_submit appends the snapshot: new job state with the reason in words, own usage, one remote call', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'snap' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Submitted batch job 541806/);
      assert.match(r.text, /=== state snapshot \(u@fake\) ===/);
      assert.match(r.text, /Running: 1 job\(s\), 1 CPU, 4\.0G mem \| Pending: 0/);
      assert.match(r.text, /This job: 541806 PENDING, reason Priority, est\. start 2026-12-11T01:00:00 \(other jobs rank higher/);
      assert.match(r.text, /QoS shortqos: all users 9\/32 CPU \(28%\)/);
      assert.equal(snapCalls(s).length, 1, 'the whole snapshot is one remote call');
      assert.match(snapCalls(s)[0].cmd, /squeue -j 541806 /);
    } finally { await s.stop(); }
  });
  test('a failing snapshot never fails the submit, and the report says the snapshot is missing', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000', FAKE_SNAPSHOT_FAIL: '1' } });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'snap2' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /Submitted batch job 541806/);
      assert.match(r.text, /state snapshot unavailable \(.*slurm_load_jobs error/);
      assert.match(r.text, /Watch registered: job 541806/);
    } finally { await s.stop(); }
  });
  test('cluster_snapshot is read-only, takes no arguments and submits nothing', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000' } });
    try {
      const r = await s.call('cluster_snapshot');
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /=== state snapshot/);
      assert.ok(!/This job:/.test(r.text), 'no job id: no "This job" line');
      assert.equal(execs(s).some(e => /\bsbatch\b/.test(e.cmd) && !/^echo '###mine'/.test(e.cmd)), false);
      const bad = await startServer({ env: { SLURM_MCP_POLL_MS: '600000', FAKE_SNAPSHOT_FAIL: '1' } });
      try { assert.equal((await bad.call('cluster_snapshot')).isError, true, 'an unavailable snapshot is an error, not an empty report'); } finally { await bad.stop(); }
    } finally { await s.stop(); }
  });
  test('HPC_SNAPSHOT_HOOKS (operator site commands) run in the same single call, each in its own bash -c', async () => {
    const s = await startServer({ env: { SLURM_MCP_POLL_MS: '600000', HPC_SNAPSHOT_HOOKS: 'myquota;; condo my-condo ' } });
    try {
      await s.call('cluster_snapshot');
      assert.equal(snapCalls(s).length, 1);
      const cmd = snapCalls(s)[0].cmd;
      assert.ok(cmd.includes("bash -c 'myquota'") && cmd.includes("bash -c 'condo my-condo'"), cmd);
    } finally { await s.stop(); }
  });
});

describe('guards: retry safety, hard caps, agent mode, job verdict', () => {
  const ROOT_R = '/home/u/proj';
  const sbatchExecs = (s) => execs(s).filter(e => /\| sbatch\b/.test(e.cmd));
  const mkEnv = (extra = {}) => ({ SLURM_MCP_POLL_MS: '600000', ...extra });
  const agentEnv = (extra = {}) => {
    const local = mkdtempSync(join(tmpdir(), 'agent-local-'));
    return { local, env: mkEnv({ HPC_AGENT_MODE: '1', HPC_AGENT_ROOT: ROOT_R, HPC_AGENT_LOCAL_ROOT: local, ...extra }) };
  };

  test('every rendered script carries the comment tag, the wrapper and the environment line; the request id is ledgered', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g1' });
      assert.equal(r.isError, false, r.text);
      const lines = submitCmd(s).split('\n');
      const at = (re) => lines.findIndex(l => re.test(l));
      assert.ok(at(/^#SBATCH --comment=slurm-mcp:agent:auto-[0-9a-f]{16}$/) > 0, 'comment tag');
      assert.ok(at(/^trap __slm_rec EXIT/) > at(/^#SBATCH --output=/), 'wrapper after the #SBATCH header');
      assert.ok(at(/^trap __slm_rec EXIT/) < at(/^echo hi$/), 'wrapper before the user script');
      assert.ok(at(/^echo "slurm-mcp: job=/) > at(/^module load x$/), 'environment line after the preamble');
      assert.match(r.text, /Request id: auto-[0-9a-f]{16} \(submitting again with it returns this job\)/);
      const led = readFileSync(join(s.home, '.claude', 'slurm-mcp-ledger.jsonl'), 'utf8').trim().split('\n').map(JSON.parse);
      assert.deepEqual(led.map(r => r.status), ['submitting', 'submitted'], 'an intent is written before sbatch, resolved after it');
      assert.equal(led[1].jobId, '541806'); assert.equal(led[1].tag, 'agent'); assert.equal(led[0].requestId, led[1].requestId);
    } finally { await s.stop(); }
  });

  test('the same request_id twice: one sbatch; the second returns the existing job', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      assert.equal((await s.call('slurm_submit', { script: 'echo hi', job_name: 'g2', request_id: 'r1' })).isError, false);
      const again = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g2', request_id: 'r1' });
      assert.equal(again.isError, false);
      assert.match(again.text, /NOT SUBMITTED AGAIN: request r1 is already job 541806 \(found in the local ledger\)\. Same request_id = same job/);
      assert.equal(sbatchExecs(s).length, 1);
    } finally { await s.stop(); }
  });

  test('a lost answer: an active job with this request id on the cluster is found and nothing is submitted', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_ACTIVE_JOBS: '541806|RUNNING|slurm-mcp:agent:r9' }) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g3', request_id: 'r9' });
      assert.match(r.text, /NOT SUBMITTED AGAIN: request r9 is already job 541806 \(RUNNING\) \(found on the cluster by its --comment\)/);
      assert.equal(sbatchExecs(s).length, 0);
      const forced = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g3', request_id: 'r9', force_new: true });
      assert.match(forced.text, /Submitted batch job/);
      assert.equal(sbatchExecs(s).length, 1, 'force_new submits anyway');
    } finally { await s.stop(); }
  });

  test('FAIL CLOSED: if the duplicate check cannot run, nothing is submitted', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_DUPCHECK_FAIL: '1' }) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g4', request_id: 'r4' });
      assert.equal(r.isError, true);
      assert.match(r.text, /could not check whether this request is already queued.*Not submitting, to avoid a duplicate/);
      assert.equal(sbatchExecs(s).length, 0);
    } finally { await s.stop(); }
  });

  test('HPC_LIMITS refuses over-cap requests before any sbatch, naming each cap; an in-cap request goes through', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: JSON.stringify({ '*': { max_time: '00:30:00', max_mem: '8G', max_gpus: 0, max_array_tasks: 5 } }) }) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g5', time: '01:00:00', mem: '16G', gpus: 1, array: '1-10' });
      assert.equal(r.isError, true);
      for (const re of [/time 01:00:00 is over the cap 00:30:00/, /memory 16384 MB is over the cap 8192 MB/, /1 GPU\(s\) is over the cap 0/, /array of 10 tasks is over the cap 5/, /Nothing was submitted/]) assert.match(r.text, re);
      assert.equal(sbatchExecs(s).length, 0);
      const ok = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g5b', time: '00:20:00', mem: '4G', gpus: 0 });
      assert.match(ok.text, /Submitted batch job/);
    } finally { await s.stop(); }
  });

  test('active-usage caps count live jobs; unreadable usage REFUSES (fail closed)', async () => {
    const limits = JSON.stringify({ '*': { max_active_jobs: 3, max_active_cpus: 100 } });
    const full = await startServer({ env: mkEnv({ HPC_LIMITS: limits, FAKE_ACTIVE_CPUS: '1,1,1' }) });
    try {
      const r = await full.call('slurm_submit', { script: 'echo hi', job_name: 'g6' });
      assert.equal(r.isError, true); assert.match(r.text, /3 active job\(s\) \+ 1 new is over the cap 3/);
      assert.equal(sbatchExecs(full).length, 0);
    } finally { await full.stop(); }
    const blind = await startServer({ env: mkEnv({ HPC_LIMITS: limits, FAKE_ACTIVE_FAIL: '1' }) });
    try {
      const r = await blind.call('slurm_submit', { script: 'echo hi', job_name: 'g6b' });
      assert.equal(r.isError, true); assert.match(r.text, /could not check whether this request is already queued/);
      const forced = await blind.call('slurm_submit', { script: 'echo hi', job_name: 'g6c', force_new: true });
      assert.equal(forced.isError, true); assert.match(forced.text, /could not be read.*refusing instead of guessing/, 'with the retry guard skipped, the cap itself still fails closed');
      assert.equal(sbatchExecs(blind).length, 0);
    } finally { await blind.stop(); }
  });

  test('#SBATCH lines in the script are refused when caps or agent mode are on (they would not apply), accepted otherwise', async () => {
    const script = '#SBATCH --mem=2T\necho hi';
    const capped = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_cpus":4}}' }) });
    try {
      const r = await capped.call('slurm_submit', { script, job_name: 'g7' });
      assert.equal(r.isError, true); assert.match(r.text, /contains #SBATCH lines.*Pass resources.*as parameters/);
    } finally { await capped.stop(); }
    const plain = await startServer({ env: mkEnv() });
    try { assert.match((await plain.call('slurm_submit', { script, job_name: 'g7b' })).text, /Submitted batch job/); } finally { await plain.stop(); }
  });

  test('a bad or mistyped HPC_LIMITS stops the server at start instead of silently not applying', async () => {
    for (const [bad, re] of [['{oops', /HPC_LIMITS unreadable/], ['{"*":{"max_cpu":4}}', /unknown key "max_cpu"/], ['{"*":{"max_time":"soon"}}', /not a Slurm time/], ['@/no/such.json', /HPC_LIMITS unreadable/]]) {
      const r = await runExpectingExit({ HPC_LIMITS: bad });
      assert.equal(r.code, 1, bad); assert.match(r.stderr, re);
    }
  });

  test('agent mode: arbitrary-exec tools are not even listed; the rest is', async () => {
    const { env } = agentEnv();
    const s = await startServer({ env });
    try {
      const names = (await s.rpc('tools/list', {})).result.tools.map(t => t.name);
      for (const n of ['ssh_exec', 'ssh_interactive', 'terminal_start', 'terminal_read', 'terminal_send', 'terminal_exec', 'terminal_stop', 'slurm_submit_file', 'template_save']) assert.ok(!names.includes(n), `${n} must not be listed`);
      for (const n of ['slurm_submit', 'slurm_status', 'slurm_cancel', 'cluster_snapshot', 'job_result', 'sync_files', 'ssh_read_file']) assert.ok(names.includes(n), n);
    } finally { await s.stop(); }
  });

  test('agent mode needs fixed roots, or the server does not start', async () => {
    const a = await runExpectingExit({ HPC_AGENT_MODE: '1' });
    assert.equal(a.code, 1); assert.match(a.stderr, /needs HPC_AGENT_ROOT/);
    const b = await runExpectingExit({ HPC_AGENT_MODE: '1', HPC_AGENT_ROOT: ROOT_R });
    assert.equal(b.code, 1); assert.match(b.stderr, /needs HPC_AGENT_LOCAL_ROOT/);
  });

  test('agent mode: remote paths are confined to the root (read, write, logs, workdir_set, output_dir)', async () => {
    const { env } = agentEnv();
    const s = await startServer({ env });
    try {
      for (const p of ['/home/u/.bashrc', '/home/u/proj/../.ssh/authorized_keys', '~/x', 'rel/x', '/home/u/project2/x']) {
        assert.equal((await s.call('ssh_read_file', { path: p })).isError, true, `read ${p}`);
        assert.equal((await s.call('ssh_write_file', { path: p, content: 'x' })).isError, true, `write ${p}`);
        assert.equal((await s.call('workdir_set', { path: p })).isError, true, `workdir_set ${p}`);
      }
      assert.match((await s.call('ssh_read_file', { path: '/etc/passwd' })).text, /outside \/home\/u\/proj/);
      assert.equal((await s.call('ssh_read_file', { path: `${ROOT_R}/a.txt` })).isError, false);
      assert.equal((await s.call('ssh_write_file', { path: `${ROOT_R}/a.txt`, content: 'x' })).isError, false);
      assert.equal((await s.call('slurm_logs', { job_id: '541806', path: '/etc/shadow' })).isError, true);
      assert.equal((await s.call('workdir_set', { path: `${ROOT_R}/run1` })).isError, false);
      const dots = await s.call('slurm_submit', { script: 'echo hi', job_name: 'ag1', output_dir: '../../escape' });
      assert.equal(dots.isError, true); assert.match(dots.text, /path traversal not allowed/);
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'ag1', output_dir: '/home/u/elsewhere' });
      assert.equal(r.isError, true); assert.match(r.text, /outside \/home\/u\/proj/);
      assert.equal(sbatchExecs(s).length, 0);
      assert.equal((await s.call('slurm_submit', { script: 'echo hi', job_name: 'ag2' })).isError, false, 'default output_dir under the workdir is fine');
    } finally { await s.stop(); }
  });

  test('agent mode: local paths are confined too (upload source, download target, from_file), and delete is refused', async () => {
    const { env, local } = agentEnv();
    mkdirSync(join(local, 'in'), { recursive: true }); writeFileSync(join(local, 'in', 'f.txt'), 'x');
    const s = await startServer({ env });
    try {
      const sync = (o) => s.call('sync_files', { direction: 'upload', local_path: join(local, 'in', 'f.txt'), remote_path: `${ROOT_R}/f.txt`, ...o });
      assert.equal((await sync({})).isError, false);
      assert.equal((await sync({ local_path: '/etc/hosts' })).isError, true, 'upload of an outside file');
      assert.equal((await sync({ direction: 'download', local_path: join(process.env.HOME || '/tmp', '.ssh', 'authorized_keys') })).isError, true, 'download onto an outside file');
      assert.equal((await sync({ local_path: `${local}/../escape` })).isError, true, '.. out of the local root');
      assert.match((await sync({ delete: true })).text, /delete is not allowed/);
      assert.equal((await s.call('ssh_write_file', { path: `${ROOT_R}/g.txt`, from_file: '/etc/hosts' })).isError, true, 'from_file outside the local root');
    } finally { await s.stop(); }
  });

  test('agent mode: a symlink inside the local root that points outside it is refused', async () => {
    const { env, local } = agentEnv();
    const outside = mkdtempSync(join(tmpdir(), 'agent-outside-')); writeFileSync(join(outside, 'secret.txt'), 's');
    symlinkSync(outside, join(local, 'link'));
    const s = await startServer({ env });
    try {
      const r = await s.call('sync_files', { direction: 'upload', local_path: join(local, 'link', 'secret.txt'), remote_path: `${ROOT_R}/s.txt` });
      assert.equal(r.isError, true); assert.match(r.text, /outside/);
    } finally { await s.stop(); }
  });

  test('agent mode: cancel works on jobs this tool submitted, and on nothing else', async () => {
    const { env } = agentEnv({ FAKE_ACTIVE_JOBS: '777|RUNNING|;888|RUNNING|slurm-mcp:other-agent:rx;999|RUNNING|slurm-mcp:agent:rz' });
    const s = await startServer({ env });
    try {
      assert.equal((await s.call('workdir_set', { path: ROOT_R })).isError, false);
      assert.equal((await s.call('slurm_submit', { script: 'echo hi', job_name: 'mine' })).isError, false);
      const cancelCmds = () => execs(s).filter(e => /^scancel /.test(e.cmd));
      assert.match((await s.call('slurm_cancel', { job_id: '541806' })).text, /cancelled/, 'in the ledger');
      assert.match((await s.call('slurm_cancel', { job_id: '999' })).text, /cancelled/, 'tag on the cluster, no ledger record');
      assert.equal(cancelCmds().length, 2);
      for (const id of ['777', '888']) { const r = await s.call('slurm_cancel', { job_id: id }); assert.equal(r.isError, true, id); assert.match(r.text, /not submitted through this tool under the tag "agent"/); }
      assert.equal(cancelCmds().length, 2, 'the others were never cancelled');
    } finally { await s.stop(); }
    const blind = await startServer({ env: agentEnv({ FAKE_OWNER_FAIL: '1' }).env });
    try { const r = await blind.call('slurm_cancel', { job_id: '123' }); assert.equal(r.isError, true); assert.match(r.text, /could not check that job 123 is yours/); } finally { await blind.stop(); }
  });

  test('without agent mode cancel is unchanged (no ownership check)', async () => {
    const s = await startServer({ env: mkEnv() });
    try { assert.match((await s.call('slurm_cancel', { job_id: '4242' })).text, /Job 4242 cancelled/); } finally { await s.stop(); }
  });

  test('job_result: a clean job is ok; the exit record path comes from the ledger; failures say what happened', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'jr' });
      const r = await s.call('job_result', { job_id: '541806' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /=== job 541806 result ===\nVerdict: COMPLETED in 00:10:00, exit 0/);
      assert.match(r.text, /Exit record: exit 0 after 600 s on n1/);
      assert.ok(execs(s).some(e => e.cmd.includes(`cat '${ROOT_R}/results/logs/slurm-mcp-541806.exit.json'`)), 'exit record path');
      assert.ok(execs(s).some(e => e.cmd.includes(`tail -n 20 '${ROOT_R}/results/logs/slurm_541806.out'`)), 'log path from the remembered pattern');
      assert.equal((await s.call('job_result', { job_id: '12;rm' })).isError, true);
      assert.equal((await s.call('job_result', { job_id: '12_[1-3]' })).isError, true, 'one task at a time');
    } finally { await s.stop(); }
    const t = await startServer({ env: mkEnv({ FAKE_RESULT: '###sacct\\n541806|TIMEOUT|0:0|01:00:00|01:00:00|4G||n9|1\\n###scontrol\\nx\\n' }) });
    try { assert.match((await t.call('job_result', { job_id: '541806' })).text, /Verdict: TIMED OUT at the 01:00:00[\s\S]*⚠ killed by the time limit/); } finally { await t.stop(); }
    const f = await startServer({ env: mkEnv({ FAKE_RESULT: '###sacct\\n541806|COMPLETED|0:0|00:00:02|01:00:00|4G||n9|1\\n###scontrol\\nx\\n' }) });
    try { assert.match((await f.call('job_result', { job_id: '541806' })).text, /⚠ finished in 2 s: too fast/); } finally { await f.stop(); }
  });

  test('submit options render as #SBATCH lines; bad values are refused before any sbatch', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      const ok = await s.call('slurm_submit', { script: 'echo hi', job_name: 'opts', account: 'other-acct', qos: 'high', nodes: 2, ntasks: 8, constraint: 'a100|v100', gpus: 2, gpu_type: 'a100', cpus_per_task: 4 });
      assert.equal(ok.isError, false, ok.text);
      const c = submitCmd(s);
      for (const l of ['#SBATCH --account=other-acct', '#SBATCH --qos=high', '#SBATCH --gres=gpu:a100:2', '#SBATCH --nodes=2', '#SBATCH --ntasks=8', '#SBATCH --constraint=a100|v100']) assert.ok(c.includes(`\n${l}\n`), l);
      assert.ok(!c.includes('--account=acct'), 'the per-call account replaces the default');
      const before = execs(s).filter(e => /\| sbatch/.test(e.cmd)).length;
      for (const bad of [{ constraint: 'a100; rm -rf x' }, { constraint: 'a b' }, { account: '-x' }, { qos: 'a b' }, { nodes: 0 }, { ntasks: 1.5 }, { gpu_type: 'a100' }, { gpus: 1, gpu_type: 'a;b' }]) {
        const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'bad', gpus: 0, ...bad });
        assert.equal(r.isError, true, JSON.stringify(bad));
      }
      assert.equal(execs(s).filter(e => /\| sbatch/.test(e.cmd)).length, before, 'nothing reached sbatch');
    } finally { await s.stop(); }
  });

  test('a per-call account or qos is refused under limits or agent mode unless the operator listed it', async () => {
    const lim = (extra) => JSON.stringify({ '*': { partitions: ['batch'], max_time: '24:00:00', max_mem: '64G', max_cpus: 16, max_gpus: 1, ...extra } });
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: lim({ accounts: ['proj-a'], qos: ['normal'] }) }) });
    try {
      const base = { script: 'echo hi', partition: 'batch', gpus: 0 };
      assert.match((await s.call('slurm_submit', { ...base, account: 'proj-b' })).text, /account "proj-b" is not allowed/);
      assert.match((await s.call('slurm_submit', { ...base, qos: 'high' })).text, /qos "high" is not allowed/);
      assert.equal((await s.call('slurm_submit', { ...base, account: 'proj-a', qos: 'normal', job_name: 'okacc' })).isError, false);
      assert.match(submitCmd(s), /#SBATCH --account=proj-a\n#SBATCH --qos=normal/);
    } finally { await s.stop(); }
    const a = agentEnv();
    const t = await startServer({ env: { ...a.env, HPC_LIMITS: lim({}) } });
    try {
      await t.call('workdir_set', { path: ROOT_R });
      const base = { script: 'echo hi', partition: 'batch', gpus: 0 };
      assert.match((await t.call('slurm_submit', { ...base, account: 'proj-b' })).text, /account "proj-b" is not allowed/);
      assert.match((await t.call('slurm_submit', { ...base, qos: 'high' })).text, /qos "high" is not allowed/);
      assert.equal((await t.call('slurm_submit', { ...base, account: 'acct', job_name: 'defacc' })).isError, false, 'the configured SLURM_ACCOUNT stays allowed');
    } finally { await t.stop(); }
  });

  test('caps count nodes and ntasks: --mem and GPUs are per node, CPUs are ntasks x cpus', async () => {
    const lim = JSON.stringify({ '*': { partitions: ['batch'], max_time: '24:00:00', max_mem: '64G', max_cpus: 16, max_gpus: 2, max_nodes: 2 } });
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: lim }) });
    try {
      const base = { script: 'echo hi', partition: 'batch', gpus: 0 };
      assert.match((await s.call('slurm_submit', { ...base, nodes: 3 })).text, /3 node\(s\) is over the cap 2/);
      assert.match((await s.call('slurm_submit', { ...base, mem: '40G', nodes: 2 })).text, /memory 40960 MB x 2 node\(s\) is over the cap 65536 MB/);
      assert.match((await s.call('slurm_submit', { ...base, gpus: 2, nodes: 2 })).text, /4 GPU\(s\) per job \(2 per node x 2 node\(s\)\) is over the cap 2/);
      assert.match((await s.call('slurm_submit', { ...base, ntasks: 8, cpus_per_task: 4 })).text, /32 CPUs per task is over the cap 16 \(8 tasks x 4\)/);
      assert.equal((await s.call('slurm_submit', { ...base, ntasks: 3, job_name: 'one-node' })).isError, false, 'ntasks alone is one node: 3 CPUs on 1 node is within every cap');
      assert.equal((await s.call('slurm_submit', { ...base, ntasks: 8, nodes: 1, mem: '8G', job_name: 'okmpi' })).isError, false);
    } finally { await s.stop(); }
  });

  test('modules and conda_env render as module load / conda activate after the preamble and before the script; bad names are refused', async () => {
    const s = await startServer({ env: mkEnv({ HPC_PREAMBLE: 'echo preamble' }) });
    try {
      const ok = await s.call('slurm_submit', { script: 'python train.py', modules: ['miniforge3', 'cuda/12.9.0-cinr'], conda_env: 'ml', job_name: 'envjob' });
      assert.equal(ok.isError, false, ok.text);
      const cmd = sbatchExecs(s).map(e => JSON.stringify(e)).join('\n');
      const iP = cmd.indexOf('echo preamble'), iM = cmd.indexOf('module load miniforge3 cuda/12.9.0-cinr'), iC = cmd.indexOf('conda activate'), iS = cmd.indexOf('python train.py');
      assert.ok(iP > 0 && iM > iP && iC > iM && iS > iC, 'order: preamble, module load, conda activate, script');
      assert.match(cmd, /exit 97/); assert.match(cmd, /exit 98/);
      for (const bad of [{ modules: ['x; rm -rf ~'] }, { modules: ['-x'] }, { conda_env: "a'b" }, { conda_env: '-n' }, { modules: Array(13).fill('a') }]) {
        const r = await s.call('slurm_submit', { script: 'echo hi', ...bad });
        assert.equal(r.isError, true, JSON.stringify(bad));
      }
    } finally { await s.stop(); }
  });

  test('unknown argument: the reply names the valid parameters and the likely match', async () => {
    const s = await startServer({ env: mkEnv({}) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', time_limit: '10:00:00', gpu: 2, frobnicate: 1 });
      assert.equal(r.isError, true);
      assert.match(r.text, /time_limit: did you mean "time"\?/);
      assert.match(r.text, /gpu: did you mean "gpus"\?/);
      assert.match(r.text, /frobnicate: no such parameter/);
      assert.match(r.text, /Valid parameters: script, job_name,/);
      assert.match(r.text, /Nothing was done/);
    } finally { await s.stop(); }
  });

  test('cluster_probe: modules (with filter), conda_envs, gpu_types, disk_quota, which; bad names refused', async () => {
    const s = await startServer({ env: mkEnv({}) });
    try {
      assert.match((await s.call('cluster_probe', { what: 'modules' })).text, /gcc\/12\.2[\s\S]*cuda\/12\.1/);
      const f = (await s.call('cluster_probe', { what: 'modules', name: 'CUDA' })).text;
      assert.match(f, /cuda\/12\.1/); assert.doesNotMatch(f, /gcc/);
      assert.match((await s.call('cluster_probe', { what: 'conda_envs' })).text, /ml\s+\/opt\/conda\/envs\/ml/);
      assert.match((await s.call('cluster_probe', { what: 'gpu_types' })).text, /gpu: a100 x 4 per node, 8 node\(s\)[\s\S]*gpu_type/);
      assert.match((await s.call('cluster_probe', { what: 'disk_quota' })).text, /80G of 100G/);
      assert.match((await s.call('cluster_probe', { what: 'which', name: 'python3' })).text, /\/usr\/bin\/python3/);
      assert.match((await s.call('cluster_probe', { what: 'which', name: 'nonesuch' })).text, /not found on PATH: nonesuch/);
      const bad = await s.call('cluster_probe', { what: 'which', name: "x'; rm -rf ~" });
      assert.equal(bad.isError, true);
      assert.equal((await s.call('cluster_probe', { what: 'which' })).isError, true);
      assert.equal((await s.call('cluster_probe', { what: 'shell' })).isError, true);
    } finally { await s.stop(); }
  });

  test('sessions: start, exec on the allocated node with env and cwd, location check, stop; limits and misuse refused', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_DYNAMIC_JOBS: '1', HPC_SESSIONS: join(tmpdir(), `sess-${Date.now()}.json`) }) });
    try {
      const st = await s.call('session_start', { name: 'dev', time: '00:20:00', modules: ['miniforge3'], conda_env: 'ml', request_id: 'x' });
      assert.equal(st.isError, true); // unknown argument
      const a = await s.call('session_start', { name: 'dev', time: '00:20:00', modules: ['miniforge3'], conda_env: 'ml' });
      assert.equal(a.isError, false, a.text);
      assert.match(a.text, /RUNNING on n1/);
      const sub = execs(s).map((e) => e.cmd).find((c) => /sbatch/.test(c));
      assert.match(sub, /--job-name=sess-dev/); assert.match(sub, /--time=00:20:00/); assert.match(sub, /sleep 1200/);
      assert.doesNotMatch(sub, /module load x/); // no site preamble in the holder
      assert.match((await s.call('session_list')).text, /dev\s+job \d+\s+RUNNING on n1/);
      const r = await s.call('session_exec', { session: 'dev', command: 'echo hi && pwd' });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /^exit 0 on n1/); assert.match(r.text, /FAKE-NODE-RAN: echo hi && pwd/); assert.match(r.text, /cwd \/w\/proj/);
      const stepCmd = execs(s).map((e) => e.cmd).filter((c) => /^(TERM=\S+ )?srun --jobid=/.test(c)).pop();
      assert.match(stepCmd, /--overlap/); assert.match(stepCmd, /timeout -k 5 120 /);
      const script = Buffer.from(/printf %s '([^']+)'/.exec(stepCmd)[1], 'base64').toString();
      assert.match(script, /trap 'echo "__SM_CWD__=\$PWD"' EXIT/); assert.doesNotMatch(script, /\n\( /, 'no subshell: a cd must persist'); 
      // the environment is captured ONCE at start (login shell, module, conda) and only sourced per command
      const steps = execs(s).map((e) => e.cmd).filter((c) => /srun --jobid=/.test(c));
      const capture = Buffer.from(/printf %s '([^']+)'/.exec(steps[0])[1], 'base64').toString();
      assert.match(steps[0], /bash -l -c/); assert.match(capture, /module load miniforge3/); assert.match(capture, /conda activate 'ml'/); assert.match(capture, /export -p/);
      assert.match(stepCmd, /bash --noprofile --norc -c/);
      assert.doesNotMatch(script, /module load|conda activate/); assert.match(script, /\. '\/tmp\/slurm-mcp-sess-\d+\.env'/);
      assert.ok(script.indexOf('hostname -s') < script.indexOf(". '/tmp/"), 'the location check comes first');
      // the second command starts where the first ended
      await s.call('session_exec', { session: 'dev', command: 'ls' });
      const second = Buffer.from(/printf %s '([^']+)'/.exec(execs(s).map((e) => e.cmd).filter((c) => /^(TERM=\S+ )?srun --jobid=/.test(c)).pop())[1], 'base64').toString();
      assert.match(second, /cd -- '\/w\/proj'/);
      // same name again returns the open session; a second one fits; a third is refused at the limit
      assert.match((await s.call('session_start', { name: 'dev' })).text, /already open/);
      assert.equal((await s.call('session_start', { name: 'two' })).isError, false);
      const third = await s.call('session_start', { name: 'three' });
      assert.equal(third.isError, true); assert.match(third.text, /limit 2/);
      // misuse
      assert.equal((await s.call('session_exec', { session: 'nope', command: 'ls' })).isError, true);
      assert.match((await s.call('session_exec', { session: 'nope', command: 'ls' })).text, /NOT run/);
      assert.equal((await s.call('session_exec', { session: 'dev', command: 'ls', timeout_s: 9999 })).isError, true);
      assert.equal((await s.call('session_exec', { session: 'dev', command: '   ' })).isError, true);
      assert.equal((await s.call('session_start', { name: 'bad name' })).isError, true);
      assert.equal((await s.call('session_stop', { session: 'ghost' })).isError, true);
      const stop = await s.call('session_stop', { session: 'dev' });
      assert.match(stop.text, /Session dev \(job \d+\): cancel sent\. The scheduler may list the job as COMPLETING/);
      assert.doesNotMatch(stop.text, /the node is free\.$/);
      assert.match((await s.call('session_list')).text, /two/); assert.doesNotMatch((await s.call('session_list')).text, /dev\s+job/);
      const stopTwo = await s.call('session_stop', { session: 'two', wait: true, wait_s: 5 });
      assert.match(stopTwo.text, /cancel sent\. The job left the queue after \d+ s: the node is free\./);
    } finally { await s.stop(); }
  });

  test('session_exec: non-zero exit is an error with the code; a step on the wrong node is refused; a pending session runs nothing', async () => {
    let s = await startServer({ env: mkEnv({ FAKE_DYNAMIC_JOBS: '1', FAKE_SRUN_RC: '3' }) });
    try {
      await s.call('session_start', { name: 'a' });
      const r = await s.call('session_exec', { session: 'a', command: 'false' });
      assert.equal(r.isError, true); assert.match(r.text, /^exit 3 on n1/);
    } finally { await s.stop(); }
    s = await startServer({ env: mkEnv({ FAKE_DYNAMIC_JOBS: '1', FAKE_SRUN_HOST: 'login009' }) });
    try {
      await s.call('session_start', { name: 'a' });
      const r = await s.call('session_exec', { session: 'a', command: 'ls' });
      assert.equal(r.isError, true); assert.match(r.text, /REFUSED[\s\S]*login009[\s\S]*not on the allocated node n1/);
    } finally { await s.stop(); }
    s = await startServer({ env: mkEnv({ FAKE_DYNAMIC_JOBS: '1', FAKE_SESSION_STATE: 'PENDING' }) });
    try {
      const a = await s.call('session_start', { name: 'a', wait_s: 1 });
      assert.match(a.text, /Still PENDING/);
      const r = await s.call('session_exec', { session: 'a', command: 'ls' });
      assert.equal(r.isError, true); assert.match(r.text, /PENDING, not RUNNING[\s\S]*NOT run/);
      assert.equal(execs(s).filter((e) => /srun /.test(e.cmd)).length, 0, 'nothing was run on the cluster');
    } finally { await s.stop(); }
  });

  test('session_start: when the environment cannot be captured, it says so and commands fall back to a login shell with the modules', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_DYNAMIC_JOBS: '1', FAKE_SRUN_RC: '97' }) });
    try {
      const a = await s.call('session_start', { name: 'a', modules: ['nosuch'] });
      assert.match(a.text, /RUNNING on n1[\s\S]*environment could not be prepared/);
      await s.call('session_exec', { session: 'a', command: 'ls' });
      const cmd = execs(s).map((e) => e.cmd).filter((c) => /srun --jobid=/.test(c)).pop();
      assert.match(cmd, /bash -l -c/);
      assert.match(Buffer.from(/printf %s '([^']+)'/.exec(cmd)[1], 'base64').toString(), /module load nosuch/);
    } finally { await s.stop(); }
  });

  test('session tools are registered in agent mode: capped start, confined cwd, stop only its own', async () => {
    const { env } = agentEnv({ FAKE_DYNAMIC_JOBS: '1', HPC_SESSIONS: join(tmpdir(), `sess-agent-${Date.now()}.json`),
      HPC_LIMITS: JSON.stringify({ '*': { max_time: '00:30:00', max_mem: '8G', max_gpus: 0 } }) });
    const s = await startServer({ env });
    try {
      const names = (await s.rpc('tools/list', {})).result.tools.map((t) => t.name);
      for (const n of ['session_start', 'session_exec', 'session_list', 'session_stop']) assert.ok(names.includes(n), n);
      for (const n of ['ssh_exec', 'ssh_interactive', 'slurm_submit_file']) assert.ok(!names.includes(n), n);
      const over = await s.call('session_start', { name: 'big', time: '02:00:00' });
      assert.equal(over.isError, true); assert.match(over.text, /over the cap/);
      assert.ok(!execs(s).some((e) => /sbatch/.test(e.cmd)), 'a refused start submits nothing');
      const ok = await s.call('session_start', { name: 'dev', time: '00:20:00' });
      assert.equal(ok.isError, false, ok.text);
      const sub = execs(s).map((e) => e.cmd).find((c) => /sbatch/.test(c));
      assert.match(sub, /--comment=/, 'the holder carries the tool tag');
      const out = await s.call('session_exec', { session: 'dev', command: 'echo hi', cwd: '/etc' });
      assert.equal(out.isError, true); assert.match(out.text, /session_exec rejected: .*outside/);
      const inside = await s.call('session_exec', { session: 'dev', command: 'echo hi', cwd: `${ROOT_R}/sub` });
      assert.equal(inside.isError, false, inside.text);
      assert.match((await s.call('session_stop', { session: 'dev' })).text, /cancel sent/);
    } finally { await s.stop(); }
  });

  test('an unknown argument is an error and submits nothing (a mistyped name must not run with defaults)', async () => {
    const s = await startServer({ env: mkEnv({}) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', time_limit: '10:00:00', memory: '64G', gpu: 8, request_id: 'typo-1' });
      assert.equal(r.isError, true);
      assert.match(r.text, /time_limit|memory|gpu/);
      assert.doesNotMatch(r.text, /Submitted batch job/);
      const r2 = await s.call('slurm_submit', { script: 'echo hi', template: 'nope' });
      assert.equal(r2.isError, true, 'template is not a parameter of the default list: it is refused, not dropped');
    } finally { await s.stop(); }
  });

  test('job_wait: returns the verdict of a finished job; a running job ends the wait with its state; an array gives the tally', async () => {
    const gate = join(mkdtempSync(join(tmpdir(), 'wait-gate-')), 'go');
    const s = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '100', FAKE_RUNNING_UNTIL: gate }) });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'w1' });
      const t0 = Date.now();
      const run = await s.call('job_wait', { job_id: '541806', timeout_s: 1 });
      assert.match(run.text, /STILL NOT FINISHED after 1 s: job 541806: RUNNING[\s\S]*job_wait 541806 again/);
      assert.ok(Date.now() - t0 < 3000, 'the wait ends at its timeout');
      setTimeout(() => writeFileSync(gate, 'x'), 300);
      const done = await s.call('job_wait', { job_id: '541806', timeout_s: 10 });
      assert.equal(done.isError, false, done.text);
      assert.match(done.text, /=== job 541806 result ===\nVerdict: COMPLETED/);
      assert.equal((await s.call('job_wait', { job_id: '12;rm' })).isError, true);
      assert.equal((await s.call('job_wait', { job_id: '541806', timeout_s: 0 })).isError, true);
    } finally { await s.stop(); }
    const a = await startServer({ scenario: 'array', env: mkEnv({ HPC_WAIT_POLL_MS: '100' }) });
    try {
      const r = await a.call('job_wait', { job_id: '541822', timeout_s: 10 });
      assert.match(r.text, /=== array 541822 finished ===\nVerdict: 2 ok \/ 0 failed of 2 tasks/);
    } finally { await a.stop(); }
    const m = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '50', HPC_WAIT_ABSENT_MS: '200', FAKE_SACCT_MISSING: '999' }) });
    try { assert.match((await m.call('job_wait', { job_id: '999', timeout_s: 10 })).text, /neither Slurm accounting nor the queue knows job 999/); } finally { await m.stop(); }
  });

  test('round 4: nodes alone counts as that many tasks for the CPU caps (nodes=8 x 8 CPUs is 64)', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: JSON.stringify({ '*': { partitions: ['batch'], max_time: '24:00:00', max_mem: '640G', max_cpus: 16, max_active_cpus: 32 } }) }) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', partition: 'batch', gpus: 0, nodes: 8, cpus_per_task: 8 });
      assert.equal(r.isError, true); assert.match(r.text, /64 CPUs per task is over the cap 16 \(8 tasks x 8\)/);
      assert.equal(execs(s).some(e => /\| sbatch/.test(e.cmd)), false);
    } finally { await s.stop(); }
  });

  test('round 4: the default account allow-list is the CURRENT host\'s account, not every cluster\'s', async () => {
    const a = agentEnv();
    const s = await startServer({ env: { ...a.env, HPC_HOST: 'fake,other', SLURM_ACCOUNT: 'acc-fake,acc-other', HPC_LIMITS: JSON.stringify({ '*': { partitions: ['batch'], max_time: '24:00:00' } }) } });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      const base = { script: 'echo hi', partition: 'batch', gpus: 0 };
      assert.match((await s.call('slurm_submit', { ...base, account: 'acc-other' })).text, /account "acc-other" is not allowed on fake/);
      assert.equal((await s.call('slurm_submit', { ...base, account: 'acc-fake', job_name: 'mine' })).isError, false);
    } finally { await s.stop(); }
  });

  test('round 4: job_wait stays on the cluster it started on; a cluster_switch ends the wait with a message', async () => {
    const gate = join(mkdtempSync(join(tmpdir(), 'wait-gate-')), 'go');
    const s = await startServer({ env: mkEnv({ HPC_HOST: 'fake,other', HPC_WAIT_POLL_MS: '100', FAKE_RUNNING_UNTIL: gate }) });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'sw' });
      const wp = s.call('job_wait', { job_id: '541806', timeout_s: 20 });
      await new Promise(r => setTimeout(r, 400));
      await s.call('cluster_switch', { host: 'other' });
      const w = await wp;
      assert.equal(w.isError, true); assert.match(w.text, /the active cluster changed from fake to other[\s\S]*switch back/);
      const hosts = s.logEntries().filter(e => e.kind === 'exec' && /^sacct -j 541806/.test(e.cmd)).map(e => e.argv[e.argv.length - 2]);
      assert.ok(hosts.length >= 1 && hosts.every(h => h === 'fake'), `polls went to ${hosts}`);
    } finally { await s.stop(); }
  });

  test('round 4: job_wait on a site without sacct asks the queue; the end of the job is the job leaving the queue', async () => {
    const gate = join(mkdtempSync(join(tmpdir(), 'wait-gate-')), 'go');
    const s = await startServer({ scenario: 'sacct_disabled', env: mkEnv({ HPC_WAIT_POLL_MS: '100', FAKE_SQUEUE_JOBS: '541806=RUNNING' }) });
    try {
      const r = await s.call('job_wait', { job_id: '541806', timeout_s: 1 });
      assert.match(r.text, /STILL NOT FINISHED after [01] s: job 541806: RUNNING \(from the queue: this site has no accounting\)/);
      const f = await s.call('job_wait', { job_id: '7777', timeout_s: 5 }); // not in the queue: it ended
      assert.match(f.text, /=== job 7777 result ===/);
    } finally { await s.stop(); }
  });

  test('round 4: a job the queue lists but accounting does not yet report is waited for, not declared missing', async () => {
    const s = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '50', HPC_WAIT_ABSENT_MS: '100', FAKE_SACCT_MISSING: '541806', FAKE_SQUEUE_JOBS: '541806=PENDING' }) });
    try {
      const r = await s.call('job_wait', { job_id: '541806', timeout_s: 1 });
      assert.match(r.text, /STILL NOT FINISHED after [01] s: job 541806: not yet reported|STILL NOT FINISHED after [01] s: job 541806: PENDING/);
      assert.notEqual(r.isError, true);
    } finally { await s.stop(); }
  });

  test('round 4: job_wait ends at its deadline and reports the real elapsed time; a finished job consumes its watch', async () => {
    const gate = join(mkdtempSync(join(tmpdir(), 'wait-gate-')), 'go');
    const s = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '700', FAKE_RUNNING_UNTIL: gate }) });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'el' });
      assert.match((await s.call('slurm_watches', {})).text, /541806/, 'a watch exists after submit');
      const t0 = Date.now();
      const r = await s.call('job_wait', { job_id: '541806', timeout_s: 3 });
      const el = (Date.now() - t0) / 1000;
      assert.ok(el >= 2.8 && el < 4.5, `elapsed ${el}`);
      assert.match(r.text, /STILL NOT FINISHED after 3 s/);
      writeFileSync(gate, 'x');
      assert.match((await s.call('job_wait', { job_id: '541806', timeout_s: 10 })).text, /Verdict: COMPLETED/);
      assert.match((await s.call('slurm_watches', {})).text, /\(no watches for this window\)/, 'the watch was consumed');
    } finally { await s.stop(); }
  });

  test('round 4: active GPUs count per node x nodes and every typed entry of a mixed gres; slurm_submit_file checks the header against the caps', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_SCRIPT_HEADER: '#!/bin/bash\n#SBATCH --gres=gpu:3\n#SBATCH --time=01:00:00\n#SBATCH --mem=1G\nsrun x', HPC_LIMITS: '{"*":{"max_gpus":2,"max_active_gpus":10}}', FAKE_ACTIVE_JOBS: '700|RUNNING||4|gres/gpu:2|4;701|RUNNING||2|gpu:a100:1,gpu:v100:2|1' }) });
    try {
      // 8 (4 nodes x 2) + 3 (mixed) = 11 active: even one new GPU is over 10
      const r = await s.call('slurm_submit', { script: 'echo hi', partition: 'batch', gpus: 1, time: '01:00:00' });
      assert.match(r.text, /11 active GPU\(s\) \+ 1 new/);
      const f = await s.call('slurm_submit_file', { path: '/home/u/big.sh' });
      assert.equal(f.isError, true); assert.match(f.text, /from the #SBATCH header of \/home\/u\/big\.sh/); assert.match(f.text, /3 GPU\(s\)/);
      assert.equal(execs(s).some(e => /^sbatch '/.test(e.cmd)), false);
    } finally { await s.stop(); }
  });

  test('slurm_submit_file under HPC_LIMITS: an in-cap header submits; an unknown directive, a missing --time and an over-cap time are refused, naming the cause', async () => {
    const run = async (header, limits = { '*': { max_time: '01:00:00', max_mem: '8G', max_gpus: 0, max_cpus: 4 } }) => {
      const s = await startServer({ env: mkEnv({ FAKE_SCRIPT_HEADER: header, HPC_LIMITS: JSON.stringify(limits) }) });
      try { const r = await s.call('slurm_submit_file', { path: '/home/u/job.sh' }); return { r, sbatch: execs(s).some((e) => /^sbatch '/.test(e.cmd)) }; } finally { await s.stop(); }
    };
    const ok = await run('#!/bin/bash\n#SBATCH -t 00:30:00\n#SBATCH --mem=2G\n#SBATCH -c 2\nsrun x');
    assert.equal(ok.r.isError, false, ok.r.text); assert.equal(ok.sbatch, true);
    const unknown = await run('#!/bin/bash\n#SBATCH --time=00:30:00\n#SBATCH --mem=2G\n#SBATCH --exclusive\nsrun x');
    assert.equal(unknown.r.isError, true); assert.match(unknown.r.text, /directive --exclusive is not recognised/); assert.equal(unknown.sbatch, false);
    const noTime = await run('#!/bin/bash\n#SBATCH --mem=2G\nsrun x');
    assert.match(noTime.r.text, /no --time/); assert.equal(noTime.sbatch, false);
    const over = await run('#!/bin/bash\n#SBATCH --time=03:00:00\n#SBATCH --mem=2G\nsrun x');
    assert.match(over.r.text, /time 03:00:00 is over the cap 01:00:00/); assert.equal(over.sbatch, false);
    const late = await run('#!/bin/bash\nsrun x\n#SBATCH --time=99:00:00');                  // after the first command: sbatch ignores it, and so does the check
    assert.match(late.r.text, /no --time/);
  });

  test('agent-first: nodes defaults to 1 and is written into the script', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'n1' });
      assert.ok(submitCmd(s).includes('\n#SBATCH --nodes=1\n'));
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'n3', nodes: 3 });
      assert.ok(execs(s).map(e => e.cmd).filter(c => /\| sbatch/.test(c)).at(-1).includes('\n#SBATCH --nodes=3\n'));
    } finally { await s.stop(); }
  });

  test('agent-first: the default tool list is lean, HPC_TOOLS=full lists all; every listed tool carries read-only/destructive hints', async () => {
    const lean = await startServer({ env: mkEnv({ HPC_TOOLS: '' }) });
    try {
      const r = await lean.rpc('tools/list', {});
      const names = r.result.tools.map(t => t.name);
      for (const hidden of ['terminal_start', 'terminal_exec', 'ssh_interactive', 'template_save', 'template_list', 'resource_report', 'slurm_watches']) assert.ok(!names.includes(hidden), `${hidden} should be hidden`);
      for (const kept of ['slurm_submit', 'job_wait', 'job_result', 'slurm_cancel', 'cluster_snapshot', 'sync_files', 'guide']) assert.ok(names.includes(kept), `${kept} should be listed`);
      assert.equal(names.length, 25);
      for (const t of r.result.tools) assert.equal(typeof t.annotations?.readOnlyHint, 'boolean', `${t.name} has no readOnlyHint`);
      const hint = (n) => r.result.tools.find(t => t.name === n).annotations;
      assert.equal(hint('job_result').readOnlyHint, true); assert.equal(hint('job_wait').readOnlyHint, true);
      assert.equal(hint('slurm_cancel').destructiveHint, true); assert.equal(hint('ssh_exec').destructiveHint, true); assert.equal(hint('sync_files').destructiveHint, true);
      assert.equal(hint('slurm_submit').readOnlyHint, false); assert.equal(hint('slurm_submit').destructiveHint, false);
    } finally { await lean.stop(); }
    const full = await startServer({ env: mkEnv() });
    try {
      const r = await full.rpc('tools/list', {});
      for (const t of r.result.tools) assert.equal(typeof t.annotations?.readOnlyHint, 'boolean', `${t.name} has no readOnlyHint`);
    } finally { await full.stop(); }
  });

  test('slurm_submit wait_s: submit and wait in one call; same request_id waits on the same job; every submit option still works', async () => {
    const s = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '100' }) });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'jr1', request_id: 'jr-1', wait_s: 10 });
      assert.equal(r.isError, false, r.text);
      assert.match(r.text, /^Submitted: job 541806\.\n=== job 541806 result ===\nVerdict: COMPLETED/);
      assert.equal(execs(s).filter(e => /\| sbatch/.test(e.cmd)).length, 1);
      const again = await s.call('slurm_submit', { script: 'echo hi', job_name: 'jr1', request_id: 'jr-1', wait_s: 10 });
      assert.match(again.text, /^Already submitted \(same request_id\): job 541806\./);
      assert.equal(execs(s).filter(e => /\| sbatch/.test(e.cmd)).length, 1, 'no second sbatch');
      // a request_id that names a DIFFERENT request: the refusal comes back whole, and nothing is waited on
      const diff = await s.call('slurm_submit', { script: 'echo different', job_name: 'jr1', request_id: 'jr-1', wait_s: 10 });
      assert.match(diff.text, /NOT SUBMITTED AGAIN[\s\S]*DIFFERENT request/); assert.doesNotMatch(diff.text, /=== job .* result ===/);
      // options that a copy of the schema would have dropped
      const full = await s.call('slurm_submit', { script: 'echo hi', job_name: 'jr3', array: '1-5', dependency: 'afterok:1', qos: 'high', nodes: 2, force_new: true, wait_s: 10 });
      assert.equal(full.isError, false, full.text);
      const c = execs(s).map(e => e.cmd).filter(x => /\| sbatch/.test(x)).at(-1);
      for (const l of ['#SBATCH --array=1-5', '#SBATCH --dependency=afterok:1', '#SBATCH --qos=high', '#SBATCH --nodes=2']) assert.ok(c.includes(`\n${l}\n`), l);
      // a bad wait is refused BEFORE anything is submitted
      const before = execs(s).filter(e => /\| sbatch/.test(e.cmd)).length;
      for (const w of [0, 601, -1]) { const b = await s.call('slurm_submit', { script: 'echo hi', job_name: 'jr4', wait_s: w }); assert.equal(b.isError, true, `wait_s ${w}`); assert.match(b.text, /wait_s must be a number from 1 to 600\. Nothing was submitted/); }
      assert.equal(execs(s).filter(e => /\| sbatch/.test(e.cmd)).length, before);
      const bad = await s.call('slurm_submit', { script: 'echo hi', job_name: 'bad name!', wait_s: 5 });
      assert.equal(bad.isError, true); assert.match(bad.text, /Submit rejected/);
    } finally { await s.stop(); }
    const gate = join(mkdtempSync(join(tmpdir(), 'run-gate-')), 'go');
    const t = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '100', FAKE_RUNNING_UNTIL: gate }) });
    try {
      await t.call('workdir_set', { path: ROOT_R });
      const r = await t.call('slurm_submit', { script: 'sleep 99', job_name: 'jr2', wait_s: 1 });
      assert.match(r.text, /^Submitted: job 541806\.\nSTILL NOT FINISHED after 1 s: job 541806: RUNNING[\s\S]*job_wait 541806 again/);
    } finally { await t.stop(); }
  });

  test('round 5: lean mode lists the template parameter only with HPC_TOOLS=full; no listed tool points at a hidden one', async () => {
    const lean = await startServer({ env: mkEnv({ HPC_TOOLS: '' }) });
    try {
      const r = await lean.rpc('tools/list', {});
      const sub = r.result.tools.find(t => t.name === 'slurm_submit');
      assert.ok(!('template' in sub.inputSchema.properties), 'template param hidden in lean mode');
      assert.ok('wait_s' in sub.inputSchema.properties);
      const hidden = ['slurm_watches', 'template_list', 'template_save', 'terminal_start', 'resource_report'];
      for (const t of r.result.tools) for (const h of hidden) assert.ok(!JSON.stringify(t).includes(h), `${t.name} mentions the hidden tool ${h}`);
    } finally { await lean.stop(); }
  });

  test('round 5: the array verdict names the failed tasks; waiting on one task keeps the array watch; cancel and results name the cluster when there are several', async () => {
    const a = await startServer({ scenario: 'array', env: mkEnv({ HPC_WAIT_POLL_MS: '100', FAKE_ARRAY_FAIL: '1', HPC_HOST: 'fake,other' }) });
    try {
      await a.call('workdir_set', { path: ROOT_R });
      await a.call('slurm_submit', { script: 'echo hi', job_name: 'arr', array: '1-2' });
      const one = await a.call('job_wait', { job_id: '541822_1', timeout_s: 10 });
      assert.match(one.text, /^=== job 541822_1 finished ===\nVerdict: 1 ok \/ 0 failed of 1 tasks$/, one.text);
      assert.match((await a.call('slurm_watches', {})).text, /541822/, 'the array watch survives a wait on one of its tasks');
      const r = await a.call('job_wait', { job_id: '541822', timeout_s: 10 });
      assert.equal(r.isError, true);
      assert.match(r.text, /Verdict: 1 ok \/ 1 failed \(FAILED×1\) of 2 tasks\nFailed tasks: 2 FAILED\n⚠[\s\S]*job_result 541822_<task number>/);
      assert.match((await a.call('slurm_cancel', { job_id: '12345' })).text, /Job 12345 cancelled \(on fake\)/);
      assert.match((await a.call('job_result', { job_id: '541806' })).text, /=== job 541806 result \(on fake\) ===/);
    } finally { await a.stop(); }
  });

  test('round 5: a job this tool submitted is never declared unknown while accounting lags', async () => {
    const s = await startServer({ env: mkEnv({ HPC_WAIT_POLL_MS: '50', HPC_WAIT_ABSENT_MS: '100', FAKE_SACCT_MISSING: '541806' }) });
    try {
      await s.call('workdir_set', { path: ROOT_R });
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'lag' });
      const r = await s.call('job_wait', { job_id: '541806', timeout_s: 2 });
      assert.notEqual(r.isError, true, r.text); assert.match(r.text, /STILL NOT FINISHED after [12] s: job 541806: not yet reported/);
    } finally { await s.stop(); }
  });

  test('live finding: a finished job whose log shows only the scheduler prolog is re-read; if it stays partial the verdict says so; a job we did not submit is not re-read', async () => {
    const reads = (s) => execs(s).filter(e => /^echo '###sacct'/.test(e.cmd)).length;
    const a = await startServer({ env: mkEnv({ FAKE_RESULT_LOG_LAG: '1', HPC_LOG_RETRY_MS: '50' }) });
    try {
      await a.call('workdir_set', { path: ROOT_R });
      await a.call('slurm_submit', { script: 'echo hi', job_name: 'lag1' });
      const r = await a.call('job_result', { job_id: '541806' });
      assert.match(r.text, /Log \(last lines\):[\s\S]*step 1/); assert.doesNotMatch(r.text, /log may be incomplete/);
      assert.equal(reads(a), 2, 'one re-read settled it');
    } finally { await a.stop(); }
    const b = await startServer({ env: mkEnv({ FAKE_RESULT_LOG_LAG: '99', HPC_LOG_RETRY_MS: '50' }) });
    try {
      await b.call('workdir_set', { path: ROOT_R });
      await b.call('slurm_submit', { script: 'echo hi', job_name: 'lag2' });
      const r = await b.call('job_result', { job_id: '541806' });
      assert.match(r.text, /⚠ the log may be incomplete: the first line this tool writes \("slurm-mcp: job="\) is missing/);
      assert.equal(reads(b), 3, 'two re-reads at most');
    } finally { await b.stop(); }
    const c = await startServer({ env: mkEnv({ FAKE_RESULT_LOG_LAG: '99', HPC_LOG_RETRY_MS: '50' }) });
    try {
      await c.call('job_result', { job_id: '541806' }); // no ledger record: not ours, its log has no such line to expect
      assert.equal(reads(c), 1);
      assert.doesNotMatch((await c.call('job_result', { job_id: '541806' })).text, /log may be incomplete/);
    } finally { await c.stop(); }
  });

  test('round 5: a failed sbatch shows what sbatch said before anything else', async () => {
    const s = await startServer({ scenario: 'sbatch_fail', env: mkEnv() });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi\necho second line', job_name: 'sf' });
      assert.equal(r.isError, true);
      assert.match(r.text, /^Submit failed: sbatch: error: /, r.text.slice(0, 200));
      assert.ok(!r.text.slice(0, 300).includes('#SBATCH'), 'the script is not echoed before the cause');
    } finally { await s.stop(); }
  });

  test('job_wait in agent mode refuses a job this tool did not submit', async () => {
    const a = agentEnv();
    const s = await startServer({ env: { ...a.env, FAKE_ACTIVE_JOBS: '777|RUNNING|' } });
    try {
      const r = await s.call('job_wait', { job_id: '777', timeout_s: 1 });
      assert.equal(r.isError, true); assert.match(r.text, /job_wait refused: job 777 was not submitted through this tool/);
      assert.equal(execs(s).some(e => /^sacct -j 777\b/.test(e.cmd)), false, 'the foreign job was not even polled');
    } finally { await s.stop(); }
  });

  test('cluster_snapshot is reused for a short TTL (one scheduler query), and HPC_SNAPSHOT_TTL_MS=0 turns the cache off', async () => {
    const calls = (s) => execs(s).filter(e => /^echo '###mine'/.test(e.cmd)).length;
    const s = await startServer({ env: mkEnv() });
    try {
      const a = await s.call('cluster_snapshot'); const b = await s.call('cluster_snapshot');
      assert.ok(!/cached/.test(a.text)); assert.match(b.text, /\(cached \d+ s ago; reused for 15 s to spare the scheduler\)/);
      assert.equal(calls(s), 1);
    } finally { await s.stop(); }
    const z = await startServer({ env: mkEnv({ HPC_SNAPSHOT_TTL_MS: '0' }) });
    try { await z.call('cluster_snapshot'); await z.call('cluster_snapshot'); assert.equal(calls(z), 2); } finally { await z.stop(); }
  });
});

describe('review findings (adversarial review of the guards)', () => {
  const ROOT_R = '/home/u/proj';
  const mkEnv = (extra = {}) => ({ SLURM_MCP_POLL_MS: '600000', ...extra });
  const sbatchExecs = (s) => execs(s).filter(e => /\| sbatch\b/.test(e.cmd));
  const agentEnv = (extra = {}) => ({ env: mkEnv({ HPC_AGENT_MODE: '1', HPC_AGENT_ROOT: ROOT_R, HPC_AGENT_LOCAL_ROOT: mkdtempSync(join(tmpdir(), 'agent-local-')), ...extra }) });

  test('F2: parallel submits with one request_id reach sbatch exactly once', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      const rs = await Promise.all([1, 2, 3, 4].map(() => s.call('slurm_submit', { script: 'echo hi', job_name: 'race', request_id: 'race1' })));
      assert.equal(sbatchExecs(s).length, 1, 'one sbatch');
      assert.equal(rs.filter(r => /Submitted batch job/.test(r.text)).length, 1);
      assert.equal(rs.filter(r => /NOT SUBMITTED AGAIN: request race1 is already job 541806/.test(r.text)).length, 3);
    } finally { await s.stop(); }
  });

  test('F2: a LOST answer is not retried blindly: the retry is refused, and a definitive sbatch error stays retryable', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_SBATCH_LOSE: '1' }) });
    try {
      const first = await s.call('slurm_submit', { script: 'echo hi', job_name: 'lost', request_id: 'lost1' });
      assert.equal(first.isError, true); assert.match(first.text, /Outcome unknown.*identical arguments \(request_id lost1\)/);
      assert.equal(sbatchExecs(s).length, 1);
      const retry = await s.call('slurm_submit', { script: 'echo hi', job_name: 'lost', request_id: 'lost1' });
      assert.equal(retry.isError, true); assert.match(retry.text, /its answer never arrived, and no active job carries that id/);
      assert.equal(sbatchExecs(s).length, 1, 'no second sbatch');
      const forced = await s.call('slurm_submit', { script: 'echo hi', job_name: 'lost', request_id: 'lost1', force_new: true });
      assert.equal(sbatchExecs(s).length, 2, 'force_new overrides');
      assert.equal(forced.isError, true);
    } finally { await s.stop(); }
    const f = await startServer({ scenario: 'sbatch_fail', env: mkEnv() });
    try {
      assert.equal((await f.call('slurm_submit', { script: 'echo hi', job_name: 'bad', request_id: 'bad1' })).isError, true);
      const again = await f.call('slurm_submit', { script: 'echo hi', job_name: 'bad', request_id: 'bad1' });
      assert.equal(sbatchExecs(f).length, 2, 'sbatch said no: that request created nothing, so a retry is allowed');
      assert.doesNotMatch(again.text, /never arrived/);
    } finally { await f.stop(); }
  });

  test('F2: reusing a request_id for a DIFFERENT request says so', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      await s.call('slurm_submit', { script: 'echo one', job_name: 'a', request_id: 'same' });
      const r = await s.call('slurm_submit', { script: 'echo two', job_name: 'a', request_id: 'same', mem: '8G' });
      assert.match(r.text, /used for a DIFFERENT request.*Use a new request_id/);
      assert.equal(r.isError, true, 'a different request under a used id is a refusal, not a success');
      assert.equal(sbatchExecs(s).length, 1);
    } finally { await s.stop(); }
  });

  test('F3: zero time and zero memory are refused (Slurm reads them as "unlimited")', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_time":"01:00:00","max_mem":"8G"}}' }) });
    try {
      for (const [k, v] of [['time', '0'], ['time', '0:0:0'], ['time', '0-0'], ['mem', '0'], ['mem', '0G']]) {
        const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'z', [k]: v });
        assert.equal(r.isError, true, `${k}=${v}`); assert.match(r.text, /must be greater than zero/, `${k}=${v}`);
      }
      assert.equal(sbatchExecs(s).length, 0);
    } finally { await s.stop(); }
  });

  test('F4: HPC_LIMITS with no entry for a configured host (and no "*") stops the server at start', async () => {
    const r = await runExpectingExit({ HPC_HOST: 'a,b', HPC_LIMITS: '{"a":{"max_cpus":4}}' });
    assert.equal(r.code, 1); assert.match(r.stderr, /no entry for "b" and no "\*" default/);
  });

  test('F5: max_active_gpus counts GPUs per task x array tasks plus the GPUs already running', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_gpus":1,"max_active_gpus":4}}', FAKE_ACTIVE_JOBS: '700|RUNNING||2|gres/gpu:2' }) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'g', gpus: 1, array: '1-3' });
      assert.equal(r.isError, true); assert.match(r.text, /2 active GPU\(s\) \+ 3 new \(1 per task x 3\) is over the cap 4/);
      assert.equal(sbatchExecs(s).length, 0);
      assert.match((await s.call('slurm_submit', { script: 'echo hi', job_name: 'g2', gpus: 1, array: '1-2' })).text, /Submitted batch job/);
    } finally { await s.stop(); }
  });

  test('F6: agent mode: slurm_logs refuses another job, and a log whose resolved path is outside the root', async () => {
    const { env } = agentEnv({ FAKE_ACTIVE_JOBS: '777|RUNNING|;999|RUNNING|slurm-mcp:agent:rz', FAKE_STDOUT_PATH: '/home/u/other/secret.out' });
    const s = await startServer({ env });
    try {
      const foreign = await s.call('slurm_logs', { job_id: '777' });
      assert.equal(foreign.isError, true); assert.match(foreign.text, /was not submitted through this tool under the tag "agent"/);
      const owned = await s.call('slurm_logs', { job_id: '999' });
      assert.equal(owned.isError, true); assert.match(owned.text, /Log read refused: the log of job 999 is at \/home\/u\/other\/secret\.out.*outside/);
      assert.equal(execs(s).some(e => /^tail .*secret\.out/.test(e.cmd)), false, 'the outside file was never read');
      for (const bad of [1.5, -1, 1e21]) assert.equal((await s.call('slurm_logs', { job_id: '999', lines: bad })).isError, true, `lines ${bad}`);
    } finally { await s.stop(); }
  });

  test('F7: agent mode: a symlink inside the root that points outside it is refused (read, write, sync, workdir_set)', async () => {
    const { env } = agentEnv({ FAKE_REALPATH_MAP: `${ROOT_R}/link=/etc` });
    const s = await startServer({ env });
    try {
      for (const call of [() => s.call('ssh_read_file', { path: `${ROOT_R}/link/passwd` }), () => s.call('ssh_write_file', { path: `${ROOT_R}/link/x`, content: 'x' }), () => s.call('workdir_set', { path: `${ROOT_R}/link` })]) {
        const r = await call(); assert.equal(r.isError, true); assert.match(r.text, /resolves to \/etc.*a symlink leads out of the root/);
      }
      assert.equal((await s.call('ssh_read_file', { path: `${ROOT_R}/real/ok.txt` })).isError, false);
    } finally { await s.stop(); }
  });

  test('F9: a site WITHOUT a sacct binary is reported as sacct unavailable, not as a working watch', async () => {
    const s = await startServer({ scenario: 'sacct_missing', env: mkEnv() });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'ns' });
      assert.match(r.text, /Submitted batch job 541806/);
      assert.match(r.text, /sacct unavailable on this cluster — job watches cannot complete/);
      assert.doesNotMatch(r.text, /Watch registered/);
    } finally { await s.stop(); }
  });

  test('F13: HPC_SHELL_LOGIN=1 starts the persistent shell from a login shell', async () => {
    if (process.env.HPC_SHELL === 'legacy') return;
    const s = await startServer({ env: mkEnv({ HPC_SHELL_LOGIN: '1' }) });
    try {
      await s.call('slurm_status');
      const start = s.logEntries().find(e => e.kind === 'persistent-start');
      assert.equal(start.argv.at(-1), "bash --login -c 'exec bash --noprofile --norc -s'");
    } finally { await s.stop(); }
  });

  test('F15: the retry guard and the active-usage caps share ONE squeue call, and a ledger hit queries nothing', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_active_jobs":50}}' }) });
    try {
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'one', request_id: 'cnt1' });
      const active = () => execs(s).filter(e => /^squeue -u .* -o '%i\|%T\|%C\|%b\|%D\|%k'$/.test(e.cmd)).length;
      assert.equal(active(), 1);
      const before = execs(s).length;
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'one', request_id: 'cnt1' });
      assert.equal(execs(s).length, before, 'a ledger hit costs no remote command at all');
    } finally { await s.stop(); }
  });

  test('low: a script over the size limit is refused with a usable message; template names are plain; lines are validated', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      const big = await s.call('slurm_submit', { script: 'echo ' + 'x'.repeat(95_000), job_name: 'big' });
      assert.equal(big.isError, true); assert.match(big.text, /rendered script is \d+ bytes \(limit 90000\)\. Put the long part in a file/);
      assert.equal((await s.call('template_save', { name: '../../x', partition: 'batch' })).isError, true);
      assert.equal((await s.call('template_save', { name: 'ok-name', partition: 'batch' })).isError, false);
      assert.equal((await s.call('slurm_logs', { job_id: '541806', lines: 1.5 })).isError, true);
    } finally { await s.stop(); }
  });
});

describe('review round 2 (current code)', () => {
  const ROOT_R = '/home/u/proj';
  const mkEnv = (extra = {}) => ({ SLURM_MCP_POLL_MS: '600000', ...extra });
  const agent = (extra = {}) => mkEnv({ HPC_AGENT_MODE: '1', HPC_AGENT_ROOT: ROOT_R, HPC_AGENT_LOCAL_ROOT: mkdtempSync(join(tmpdir(), 'agent-local-')), ...extra });

  test('a NUL byte cannot walk out of the agent root through ssh_read_file', async () => {
    const s = await startServer({ env: agent() });
    try {
      for (const p of [`${ROOT_R}/\u0000../outside.txt`, `${ROOT_R}/\u0000../\u0000../etc/hosts`]) {
        const r = await s.call('ssh_read_file', { path: p });
        assert.equal(r.isError, true, JSON.stringify(p)); assert.match(r.text, /control character/);
      }
      assert.equal(execs(s).some(e => /outside\.txt|etc\/hosts/.test(e.cmd)), false, 'nothing reached the shell');
    } finally { await s.stop(); }
  });

  test('agent mode: the first submit works without workdir_set (the work area defaults to the agent root)', async () => {
    const s = await startServer({ env: agent() });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'first' });
      assert.equal(r.isError, false, r.text);
      assert.match(submitCmd(s), new RegExp(`--output=${ROOT_R}/results/logs/slurm_%j\\.out`));
      assert.match(submitCmd(s), new RegExp(`cd -- '${ROOT_R}' \\|\\| exit 1`));
    } finally { await s.stop(); }
  });

  test('a corrupt ledger is reported on the next successful submit, not ignored', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      mkdirSync(join(s.home, '.claude'), { recursive: true });
      writeFileSync(join(s.home, '.claude', 'slurm-mcp-ledger.jsonl'), 'garbage{\n');
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'cl', request_id: 'c1' });
      assert.match(r.text, /Submitted batch job/);
      assert.match(r.text, /1 unreadable line\(s\) in the ledger .*may not be recognised/);
    } finally { await s.stop(); }
  });

  test('ssh_write_file goes through the persistent shell and an error does not leak the local ControlPath', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      const r = await s.call('ssh_write_file', { path: '/home/u/f.txt', content: 'héllo' });
      assert.equal(r.isError, false, r.text); assert.match(r.text, /Written 6 bytes/);
      const w = s.logEntries().find(e => e.kind === 'write');
      assert.equal(w.path, '/home/u/f.txt'); assert.equal(w.bytes, 6);
      if (process.env.HPC_SHELL !== 'legacy') assert.equal(w.persistent, true, 'written through the persistent shell, not a new ssh per write');
    } finally { await s.stop(); }
  });

  test('a template name that is an Object.prototype key is not a template', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      for (const name of ['constructor', 'toString', '__proto__']) {
        const r = await s.call('slurm_submit', { script: 'echo hi', template: name });
        assert.equal(r.isError, true, name); assert.match(r.text, /Unknown template/);
      }
      assert.equal((await s.call('template_save', { name: '__proto__', partition: 'x' })).isError, true);
    } finally { await s.stop(); }
  });

  test('tool descriptions: no stale "MUST", every sync_files parameter described, the watch tool says what it is for', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      const tools = (await s.rpc('tools/list', {})).result.tools;
      const by = (n) => tools.find(t => t.name === n);
      assert.doesNotMatch(by('resource_check').description, /MUST/);
      assert.match(by('slurm_watches').description, /use this to read them without making another call/);
      for (const n of ['sync_files', 'template_save', 'resource_report', 'slurm_submit']) for (const [k, v] of Object.entries(by(n).inputSchema.properties)) assert.ok(v.description, `${n}.${k} has no description`);
      assert.match(by('slurm_submit').description, /Pass request_id so a retry is safe/);
    } finally { await s.stop(); }
  });

  test('cluster_snapshot shows the configured caps, so an agent does not have to learn them by being refused', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_time":"24:00:00","max_mem":"64G","max_active_gpus":4}}' }) });
    try { assert.match((await s.call('cluster_snapshot')).text, /Configured caps \(HPC_LIMITS\): time <= 24:00:00, mem <= 64G, active GPUs <= 4/); } finally { await s.stop(); }
  });
});

describe('review round 3 (verified copy)', () => {
  const ROOT_R = '/home/u/proj';
  const mkEnv = (extra = {}) => ({ SLURM_MCP_POLL_MS: '600000', ...extra });
  const sbatchExecs = (s) => execs(s).filter(e => /\| sbatch\b/.test(e.cmd));
  const agent = (extra = {}) => mkEnv({ HPC_AGENT_MODE: '1', HPC_AGENT_ROOT: ROOT_R, HPC_AGENT_LOCAL_ROOT: mkdtempSync(join(tmpdir(), 'agent-local-')), ...extra });

  test('HIGH-1: parallel submits with DIFFERENT request ids cannot exceed max_active_jobs', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_active_jobs":2}}', FAKE_DYNAMIC_JOBS: '1', FAKE_DELAY_MS: '40' }) });
    try {
      const rs = await Promise.all([1, 2, 3, 4, 5, 6].map((i) => s.call('slurm_submit', { script: 'echo hi', job_name: `p${i}`, request_id: `par-${i}` })));
      assert.equal(rs.filter(r => /Submitted batch job/.test(r.text)).length, 2, rs.map(r => r.text.slice(0, 60)).join(' | '));
      assert.equal(rs.filter(r => /is over the cap 2/.test(r.text)).length, 4);
      assert.equal(sbatchExecs(s).length, 2);
    } finally { await s.stop(); }
  });

  test('MEDIUM-6: two server processes with one HOME cannot both pass the same cap check', async () => {
    const home = mkdtempSync(join(tmpdir(), 'shared-home-'));
    const env = mkEnv({ HPC_LIMITS: '{"*":{"max_active_jobs":1}}', FAKE_DYNAMIC_JOBS: '1', FAKE_DELAY_MS: '40' });
    const a = await startServer({ env, home }); const b = await startServer({ env: { ...env }, home });
    try {
      // separate fake clusters per process (separate logs), but the lock is shared through the HOME
      const rs = await Promise.all([a.call('slurm_submit', { script: 'echo a', job_name: 'a', request_id: 'x-1' }), b.call('slurm_submit', { script: 'echo a', job_name: 'a', request_id: 'x-1' })]);
      assert.equal(rs.filter(r => /Submitted batch job/.test(r.text)).length + rs.filter(r => /NOT SUBMITTED AGAIN/.test(r.text)).length, 2, 'one submits, the other is told it is the same request');
      assert.equal(rs.filter(r => /Submitted batch job/.test(r.text)).length, 1, 'the same request_id from two processes reaches sbatch once');
    } finally { await a.stop(); await b.stop(); }
  });

  test('HIGH-2: ssh_write_file from_file refuses a binary file instead of corrupting it', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bin-')); const f = join(dir, 'x.bin'); writeFileSync(f, Buffer.from([0xff, 0xfe, 0x00, 0x80, 0xc3, 0x28, 0x41]));
    const s = await startServer({ env: mkEnv() });
    try {
      const r = await s.call('ssh_write_file', { path: '/home/u/x.bin', from_file: f });
      assert.equal(r.isError, true); assert.match(r.text, /not valid UTF-8.*sync_files/);
      assert.equal(s.logEntries().some(e => e.kind === 'write'), false);
      const ok = join(dir, 'ok.txt'); writeFileSync(ok, 'héllo');
      assert.match((await s.call('ssh_write_file', { path: '/home/u/ok.txt', from_file: ok })).text, /Written 6 bytes/);
    } finally { await s.stop(); }
  });

  test('MEDIUM-1: agent mode: an output_dir that is a symlink out of the root is refused at submit', async () => {
    const s = await startServer({ env: agent({ FAKE_REALPATH_MAP: `${ROOT_R}/link=/etc` }) });
    try {
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'sl', output_dir: `${ROOT_R}/link/out` });
      assert.equal(r.isError, true); assert.match(r.text, /resolves to \/etc.*symlink leads out of the root/);
      assert.equal(sbatchExecs(s).length, 0);
      assert.equal((await s.call('slurm_submit', { script: 'echo hi', job_name: 'fine' })).isError, false, 'the default results/logs (not yet created) still works');
    } finally { await s.stop(); }
  });

  test('MEDIUM-2: agent mode: job_result and slurm_status of a foreign job are refused', async () => {
    const s = await startServer({ env: agent({ FAKE_ACTIVE_JOBS: '777|RUNNING|' }) });
    try {
      for (const [tool, args] of [['job_result', { job_id: '777' }], ['slurm_status', { job_id: '777' }]]) {
        const r = await s.call(tool, args); assert.equal(r.isError, true, tool); assert.match(r.text, /was not submitted through this tool under the tag "agent"/, tool);
      }
      assert.equal(execs(s).some(e => /^echo '###sacct'/.test(e.cmd)), false, 'nothing about the foreign job was queried');
    } finally { await s.stop(); }
  });

  test('MEDIUM-3: agent mode without HPC_LIMITS says so, in the snapshot and on stderr', async () => {
    const s = await startServer({ env: agent() });
    try {
      assert.match((await s.call('cluster_snapshot')).text, /Configured caps \(HPC_LIMITS\): NONE: agent mode is running uncapped/);
      assert.match(s.stderr(), /WARNING: agent mode without HPC_LIMITS/);
    } finally { await s.stop(); }
  });

  test('MEDIUM-5: a failed squeue is "unknown", never "Running: 0", and cluster_snapshot is an error', async () => {
    const s = await startServer({ env: mkEnv({ FAKE_SNAPSHOT_FAIL: '1' }) });
    try { const r = await s.call('cluster_snapshot'); assert.equal(r.isError, true); assert.doesNotMatch(r.text, /Running: 0/); } finally { await s.stop(); }
    const u = await startServer({ env: mkEnv({ FAKE_SNAPSHOT_PARTIAL: '1' }) });
    try { const r = await u.call('cluster_snapshot'); assert.match(r.text, /Running: unknown/); assert.equal(r.isError, true); } finally { await u.stop(); }
  });

  test('portability: the default is no GPU; mem "none" omits --mem (and cannot be used under a mem cap)', async () => {
    const s = await startServer({ env: mkEnv() });
    try {
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'cpu' });
      assert.ok(!/--gres/.test(submitCmd(s)), 'no GPU unless asked for');
      await s.call('slurm_submit', { script: 'echo hi', job_name: 'nomem', mem: 'none' });
      assert.ok(!/--mem=/.test(sbatchExecs(s).at(-1).cmd), 'no --mem line');
      assert.equal(sbatchExecs(s).length, 2);
    } finally { await s.stop(); }
    const c = await startServer({ env: mkEnv({ HPC_LIMITS: '{"*":{"max_mem":"8G"}}' }) });
    try { const r = await c.call('slurm_submit', { script: 'echo hi', job_name: 'x', mem: 'none' }); assert.equal(r.isError, true); assert.match(r.text, /mem "none" cannot be checked against max_mem/); } finally { await c.stop(); }
  });

  test('small: array %0 refused; an unreadable ledger names itself; slurm_status points to job_result', async () => {
    const s = await startServer({ env: mkEnv({ HPC_LEDGER: mkdtempSync(join(tmpdir(), 'dir-as-ledger-')) }) });
    try {
      assert.match((await s.call('slurm_submit', { script: 'echo hi', job_name: 'a', array: '1-5%0' })).text, /throttle/);
      const r = await s.call('slurm_submit', { script: 'echo hi', job_name: 'b', request_id: 'l1' });
      assert.equal(r.isError, true); assert.match(r.text, /cannot read the ledger .*HPC_LEDGER/);
    } finally { await s.stop(); }
  });
});
