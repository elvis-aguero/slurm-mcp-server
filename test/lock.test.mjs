import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { withFileLock } from '../lib/lock.mjs';

const LIB = join(dirname(fileURLToPath(import.meta.url)), '..', 'lib', 'lock.mjs');

test('four PROCESSES doing read-modify-write under one lock never lose an update', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'lock-')); const counter = join(dir, 'n'); writeFileSync(counter, '0');
  const prog = `import { withFileLock } from ${JSON.stringify(LIB)}; import { readFileSync, writeFileSync } from 'node:fs';
    for (let i = 0; i < 6; i++) await withFileLock(${JSON.stringify(join(dir, 'locks'))}, 'k', async () => { const n = Number(readFileSync(${JSON.stringify(counter)}, 'utf8')); await new Promise(r => setTimeout(r, 15)); writeFileSync(${JSON.stringify(counter)}, String(n + 1)); });`;
  await Promise.all([1, 2, 3, 4].map(() => new Promise((res, rej) => { const p = spawn(process.execPath, ['--input-type=module', '-e', prog], { stdio: 'inherit' }); p.on('exit', (c) => (c === 0 ? res() : rej(new Error(`child ${c}`)))); })));
  assert.equal(Number(readFileSync(counter, 'utf8')), 24);
});

test('the lock of a dead owner is taken over, and a held lock times out with a clear message', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'lock-'));
  let ran = false;
  // fake a lock left by a process that no longer exists
  const { createHash } = await import('node:crypto');
  const name = `${createHash('sha1').update('k').digest('hex').slice(0, 24)}.lock`;
  mkdirSync(join(dir, name)); writeFileSync(join(dir, name, 'owner'), `2147483646 ${Date.now()}`);
  await withFileLock(dir, 'k', async () => { ran = true; }, { timeoutMs: 2000 });
  assert.equal(ran, true);
  const held = withFileLock(dir, 'k2', () => new Promise((r) => setTimeout(r, 600)));
  await new Promise((r) => setTimeout(r, 50));
  await assert.rejects(withFileLock(dir, 'k2', async () => {}, { timeoutMs: 200 }), /could not take the submit lock "k2" within 0 s/);
  await held;
});
