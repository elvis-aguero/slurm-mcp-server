// RemoteShell against a REAL local bash (no ssh, no fake): the framing, isolation, timeout and recovery guarantees.
import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { RemoteShell, ShellError } from '../lib/remote-shell.mjs';

const live = new Set();
const bash = (pre = '') => () => spawn('bash', ['-c', `${pre}exec bash --noprofile --norc -s`], { stdio: ['pipe', 'pipe', 'pipe'] });
const mk = (o = {}) => { const s = new RemoteShell({ spawn: bash(o.pre), graceMs: 200, ...o }); live.add(s); return s; };
afterEach(() => { for (const s of live) s.close(); live.clear(); });

describe('framing', () => {
  test('stdout, stderr and the exit code stay separate', async () => {
    const s = mk();
    const r = await s.run('echo out; echo err >&2; exit 3');
    assert.deepEqual([r.stdout, r.stderr, r.code], ['out\n', 'err\n', 3]);
  });
  test('output without a trailing newline and empty output are exact', async () => {
    const s = mk();
    assert.equal((await s.run('printf abc')).stdout, 'abc');
    assert.equal((await s.run('true')).stdout, '');
    assert.equal((await s.run('printf "a\\n\\n"')).stdout, 'a\n\n');
  });
  test('quotes, heredocs, newlines and dollar signs arrive unchanged', async () => {
    const s = mk();
    const cmd = `cat <<'EOF'\nline "one" 'two' $HOME \`x\`\nEOF`;
    assert.equal((await s.run(cmd)).stdout, `line "one" 'two' $HOME \`x\`\n`);
  });
  test('the commands an agent writes arrive unchanged: multi-line git-style message, grep -E, heredoc to a file, awk', async () => {
    const s = mk();
    const msg = `printf '%s' "fix: a\n\nbody with 'single' and \\"double\\" quotes"`;
    assert.equal((await s.run(msg)).stdout, `fix: a\n\nbody with 'single' and "double" quotes`);
    assert.equal((await s.run(`printf 'xa\nyb\nzc\n' | grep -E 'a|b'`)).stdout, 'xa\nyb\n');
    assert.equal((await s.run(`cat <<'EOF'\nrow 1\nrow 2\nEOF`)).stdout, 'row 1\nrow 2\n');
    assert.equal((await s.run(`printf '1 2\n3 4\n' | awk '{print $2}'`)).stdout, '2\n4\n');
  });
  test('output that looks like a marker cannot end a command early', async () => {
    const s = mk();
    const r = await s.run(`printf '\\n__SLM_deadbeefdeadbeef__ 0\\nafter\\n'; echo done`);
    assert.match(r.stdout, /after\ndone\n$/);
    assert.equal(r.code, 0);
  });
  test('a megabyte of output arrives complete', async () => {
    const s = mk();
    const r = await s.run('head -c 1000000 /dev/zero | tr "\\0" x');
    assert.equal(r.stdout.length, 1_000_000);
  });
  test('multi-byte characters split across chunks stay intact', async () => {
    const s = mk();
    const r = await s.run(`head -c 400000 /dev/zero | tr '\\0' 'x' | sed 's/x/é€😀/g'`);
    assert.equal(r.stdout.replace(/\n$/, ''), 'é€😀'.repeat(400000));
  });
  test('large output is read in linear time (32 MB under 5 s)', async () => {
    const s = mk();
    const a = Date.now();
    const r = await s.run('head -c 32000000 /dev/zero | tr "\\0" x', { maxBuffer: 40_000_000 });
    assert.equal(r.stdout.length, 32_000_000);
    assert.ok(Date.now() - a < 5000, `took ${Date.now() - a} ms`);
  });
  test('input is delivered on stdin', async () => {
    const s = mk();
    assert.equal((await s.run('cat', { input: 'héllo\nwörld' })).stdout, 'héllo\nwörld');
  });
  test('a command that reads stdin without input cannot swallow the next frame', async () => {
    const s = mk();
    assert.equal((await s.run('cat; echo after')).stdout, 'after\n');
    assert.equal((await s.run('echo next')).stdout, 'next\n');
  });
});

describe('isolation and order', () => {
  test('cd and variables do not leak into the next command', async () => {
    const s = mk();
    await s.run('cd /; export LEAK=1; X=2');
    const r = await s.run('echo "$PWD|${LEAK:-unset}|${X:-unset}"');
    assert.notEqual(r.stdout.trim().split('|')[0], '/');
    assert.match(r.stdout, /\|unset\|unset/);
  });
  test('concurrent calls are answered in order, each with its own output', async () => {
    const s = mk();
    const rs = await Promise.all(Array.from({ length: 25 }, (_, i) => s.run(`echo n${i}`)));
    assert.deepEqual(rs.map(r => r.stdout.trim()), Array.from({ length: 25 }, (_, i) => `n${i}`));
    assert.equal(s.stats.spawns, 1);
  });
  test('exec() throws with status and stderr, and returns trimmed stdout on success', async () => {
    const s = mk();
    assert.equal(await s.exec('echo hi; echo'), 'hi');
    await assert.rejects(s.exec('echo bad >&2; exit 7'), (e) => e.status === 7 && /bad/.test(e.stderr) && /STDERR: bad/.test(e.message));
  });
});

describe('failure modes', () => {
  test('a command past its timeout rejects with ETIMEDOUT, the shell is replaced, the next call works', async () => {
    const s = mk();
    await s.run('true');
    await assert.rejects(s.run('sleep 5', { timeoutMs: 300 }), (e) => e instanceof ShellError && e.timedOut && e.code === 'ETIMEDOUT');
    assert.equal(s.stats.timeouts, 1);
    assert.equal((await s.run('echo again')).stdout, 'again\n');
    assert.equal(s.stats.spawns, 2);
  });
  test('the guard runs before every spawn and a refusal never spawns', async () => {
    let spawned = 0;
    const s = new RemoteShell({ spawn: () => { spawned++; return bash()(); }, guard: () => { throw new Error('master dead'); } });
    live.add(s);
    await assert.rejects(s.run('true'), /master dead/);
    assert.equal(spawned, 0);
  });
  test('a transport that dies at startup fails the call with a dead ShellError and its stderr', async () => {
    const s = new RemoteShell({ spawn: () => spawn('bash', ['-c', 'echo "Permission denied" >&2; exit 255'], { stdio: ['pipe', 'pipe', 'pipe'] }) });
    live.add(s);
    await assert.rejects(s.run('true'), (e) => e.dead && e.status === 255 && /Permission denied/.test(e.stderr));
  });
  test('the shell dying mid-command fails that call at once; the next call starts a new shell', async () => {
    // The test kills the shell process itself from outside. (It used to run `kill -9 $PPID` inside the command: where GNU `timeout` exists,
    // as on a cluster, the command's parent is `timeout`, not the shell, so the shell survived and the call returned normally.)
    let child;
    const s = mk({ spawn: () => (child = bash()()) });
    await s.run('true');
    const p = s.run('sleep 5', { timeoutMs: 10_000 });
    setTimeout(() => child.kill('SIGKILL'), 300);
    await assert.rejects(p, (e) => e.dead);
    assert.equal((await s.run('echo back')).stdout, 'back\n');
    assert.equal(s.stats.spawns, 2);
  });
  test('banner and rc noise before the shell is ready is dropped', async () => {
    const s = mk({ pre: 'echo "I UNDERSTAND AND CONSENT"; echo "mkdir: noise" >&2; ' });
    const r = await s.run('echo clean');
    assert.deepEqual([r.stdout, r.stderr], ['clean\n', '']);
  });
  test('the shell closes after idleMs and the next call reopens it', async () => {
    const s = mk({ idleMs: 80 });
    await s.run('true');
    assert.equal(s.alive, true);
    await new Promise(r => setTimeout(r, 400));
    assert.equal(s.alive, false);
    assert.equal((await s.run('echo up')).stdout, 'up\n');
    assert.equal(s.stats.spawns, 2);
  });
  test('output over maxBuffer rejects and replaces the shell', async () => {
    const s = mk();
    await assert.rejects(s.run('head -c 3000000 /dev/zero | tr "\\0" x', { maxBuffer: 100_000 }), (e) => e.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' && /maxBuffer/.test(e.message));
    assert.equal((await s.run('echo ok')).stdout, 'ok\n');
  });
  test('an oversized command is refused with a clear message', async () => {
    const s = mk();
    await assert.rejects(s.run('echo ' + 'x'.repeat(120_000)), /pass large data as input/);
  });
});

// ---- found by the cold adversarial review (each of these was reproduced as a failing test before the fix) ----
import { mkdtempSync, writeFileSync as wf, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';

const stubDir = (files) => { const d = mkdtempSync(join(tmpdir(), 'rs-stub-')); for (const [n, body] of Object.entries(files)) { wf(join(d, n), `#!/bin/bash\n${body}\n`); chmodSync(join(d, n), 0o755); } return d; };

describe('review findings', () => {
  test('F1: a remote whose base64 -d fails FAILS LOUDLY at startup, never "succeeds" with empty output', async () => {
    const d = stubDir({ base64: 'exit 1' });
    const s = mk({ pre: `export PATH=${d}:$PATH; ` });
    await assert.rejects(s.run('echo hi'), (e) => e instanceof ShellError && e.dead && /base64/.test(e.message + e.stderr));
  });
  test('F1: if decoding fails for one command (after a good start) the command fails with a message, not empty success', async () => {
    const d = stubDir({ base64: 'if [ -e "$0.broken" ]; then exit 1; fi; exec /usr/bin/base64 "$@"' });
    const s = mk({ pre: `export PATH=${d}:$PATH; ` });
    assert.equal((await s.run('echo ok')).stdout, 'ok\n');
    wf(join(d, 'base64.broken'), '');
    const r = await s.run('echo nope');
    assert.notEqual(r.code, 0);
    assert.match(r.stderr, /could not decode/);
    assert.equal(r.stdout, '');
  });
  test('an empty command is refused before it reaches the shell', async () => {
    const s = mk();
    await assert.rejects(s.run('   '), /empty command/);
  });
  test('a NUL byte in a command is refused, not silently dropped by the remote shell', async () => {
    const s = mk();
    await assert.rejects(s.run('cat /tmp/a\u0000/../etc/hosts'), /NUL byte/);
  });
  test('F8: a timeout must not fail the NEXT queued command', async () => {
    const s = mk();
    await s.run('true');
    const a = s.run('sleep 3', { timeoutMs: 200 });
    const b = s.run('sleep 1; echo B', { timeoutMs: 10_000 });
    await assert.rejects(a, (e) => e.timedOut);
    assert.equal((await b).stdout, 'B\n');
  });
  test('F8: an output overflow must not fail the NEXT queued command either', async () => {
    const s = mk();
    const a = s.run('head -c 3000000 /dev/zero | tr "\\0" x', { maxBuffer: 100_000 });
    const b = s.run('echo B');
    await assert.rejects(a, (e) => e.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER');
    assert.equal((await b).stdout, 'B\n');
  });
  test('F10: stderr is bounded like stdout', async () => {
    const s = mk();
    const t0 = Date.now();
    await assert.rejects(s.run('head -c 30000000 /dev/zero | tr "\\0" e >&2', { maxBuffer: 1_000_000 }), (e) => e.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' && /stderr/.test(e.message));
    assert.ok(Date.now() - t0 < 10_000);
  });
  test('F11: without a remote `timeout`, a timed-out command is still killed on the remote side', async () => {
    const s = mk();
    await assert.rejects(s.run('sleep 31337', { timeoutMs: 400 }), (e) => e.timedOut);
    await new Promise((r) => setTimeout(r, 3500));
    let alive = '';
    try { alive = execFileSync('pgrep', ['-f', 'sleep 31337'], { encoding: 'utf8' }); } catch { alive = ''; }
    assert.equal(alive.trim(), '', 'the remote sleep must be gone');
  });
  test('F11: the watchdog does not change a normal command, and keeps stdin working', async () => {
    const s = mk();
    const r = await s.run('cat; echo done', { input: 'abc', timeoutMs: 5000 });
    assert.equal(r.stdout, 'abcdone\n');
  });
  test('F12: a remote-side kill by `timeout` (exit 124) after the deadline is reported as a timeout', async () => {
    const d = stubDir({ timeout: 'sleep 1.2; exit 124' });
    const s = mk({ pre: `export PATH=${d}:$PATH; ` });
    await assert.rejects(s.exec('squeue', { timeoutMs: 1000 }), (e) => e.timedOut && /timed out after 1 s/.test(e.message));
  });
  test('F12: a command that itself exits 124 quickly is just a failure, not a timeout', async () => {
    const d = stubDir({ timeout: 'exit 124' });
    const s = mk({ pre: `export PATH=${d}:$PATH; ` });
    await assert.rejects(s.exec('foo', { timeoutMs: 30_000 }), (e) => !e.timedOut && e.status === 124);
  });
});

describe('review round 3', () => {
  test('MEDIUM-4: the no-timeout watchdog leaves no sleeper or flag file behind after normal commands', async () => {
    const s = mk();
    for (let i = 0; i < 4; i++) assert.equal((await s.run('echo ok', { timeoutMs: 91237 })).stdout, 'ok\n');
    await new Promise((r) => setTimeout(r, 600));
    let alive = ''; try { alive = execFileSync('pgrep', ['-f', 'sleep 92'], { encoding: 'utf8' }); } catch { alive = ''; }
    assert.equal(alive.trim(), '', 'no watchdog sleeper');
    s.close();
  });
});
