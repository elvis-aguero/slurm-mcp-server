// readCommand / editFile against a REAL local bash (RemoteShell over `bash -s`, no ssh): windows of lines, the stamp, and the exact-once edit.
import { test, describe, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, chmodSync, statSync, symlinkSync, readdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RemoteShell } from '../lib/remote-shell.mjs';
import { readCommand, splitRead, editFile } from '../lib/edit.mjs';

const live = new Set();
const mk = () => { const s = new RemoteShell({ spawn: () => spawn('bash', ['-c', 'exec bash --noprofile --norc -s'], { stdio: ['pipe', 'pipe', 'pipe'] }), graceMs: 200 }); live.add(s); return s; };
afterEach(() => { for (const s of live) s.close(); live.clear(); });
const tmp = (name, text) => { const d = mkdtempSync(join(tmpdir(), 'slm-edit-')); const f = join(d, name); writeFileSync(f, text); return { d, f }; };
const read = async (sh, f, o = {}) => splitRead((await sh.run(readCommand({ path: f, ...o }))).stdout);
const lines = Array.from({ length: 10 }, (_, i) => `line ${i + 1}`).join('\n') + '\n';

describe('readCommand', () => {
  test('a window of lines, from offset, limited', async () => {
    const sh = mk(); const { f } = tmp('a.tex', lines);
    assert.equal((await read(sh, f, { offset: 4, limit: 3 })).text, 'line 4\nline 5\nline 6\n');
    assert.equal((await read(sh, f, { offset: 9 })).text, 'line 9\nline 10\n');
    assert.equal((await read(sh, f, { limit: 2 })).text, 'line 1\nline 2\n');
    assert.equal((await read(sh, f, { head: 2 })).text, 'line 1\nline 2\n');
    assert.equal((await read(sh, f, { tail: 2 })).text, 'line 9\nline 10\n');
    assert.equal((await read(sh, f)).text, lines);
  });
  test('the first line is the stamp mtime:size', async () => {
    const sh = mk(); const { f } = tmp('a.txt', 'hello\n');
    const r = await read(sh, f);
    assert.match(r.stamp, /^\d+:6$/); assert.equal(r.text, 'hello\n');
  });
  test('a path with a quote and a space reads', async () => {
    const sh = mk(); const { f } = tmp("it's here.txt", 'x\n');
    assert.equal((await read(sh, f)).text, 'x\n');
  });
});

describe('editFile', () => {
  const edit = (sh, f, o) => editFile(sh, { path: f, ...o });
  test('replaces one exact string, keeps the rest and the mode, atomically (no temp file left)', async () => {
    const sh = mk(); const { d, f } = tmp('main.tex', 'a\n\\section{Old}\nb\n'); chmodSync(f, 0o640);
    const { stamp } = await read(sh, f);
    const r = await edit(sh, f, { oldString: '\\section{Old}', newString: '\\section{New}\nmore', stamp });
    assert.equal(r.ok, true, r.text);
    assert.equal(readFileSync(f, 'utf8'), 'a\n\\section{New}\nmore\nb\n');
    assert.equal(statSync(f).mode & 0o777, 0o640);
    assert.deepEqual(readdirSync(d), ['main.tex']);
  });
  test('a $ or & in the replacement is literal', async () => {
    const sh = mk(); const { f } = tmp('a.txt', 'x\n'); const { stamp } = await read(sh, f);
    await edit(sh, f, { oldString: 'x', newString: '$& $1 \\1', stamp });
    assert.equal(readFileSync(f, 'utf8'), '$& $1 \\1\n');
  });
  test('refused without a read, when the file changed, when not found, when it occurs twice', async () => {
    const sh = mk(); const { f } = tmp('a.txt', 'one\ntwo\ntwo\n');
    assert.match((await edit(sh, f, { oldString: 'one', newString: '1', stamp: null })).text, /read the file with ssh_read_file first/);
    const { stamp } = await read(sh, f);
    assert.match((await edit(sh, f, { oldString: 'nine', newString: '9', stamp })).text, /old_string was not found/);
    assert.match((await edit(sh, f, { oldString: 'two', newString: '2', stamp })).text, /occurs 2 times/);
    assert.match((await edit(sh, f, { oldString: 'one', newString: 'one', stamp })).text, /are the same/);
    assert.match((await edit(sh, f, { oldString: '', newString: 'z', stamp })).text, /old_string is empty/);
    writeFileSync(f, 'one\ntwo\ntwo\nplus a line\n');                                        // changed after the read
    const r = await edit(sh, f, { oldString: 'one', newString: '1', stamp });
    assert.equal(r.ok, false); assert.match(r.text, /changed since you read it/);
    assert.equal(readFileSync(f, 'utf8'), 'one\ntwo\ntwo\nplus a line\n', 'a refused edit changes nothing');
  });
  test('a second edit works with the stamp the first one returned', async () => {
    const sh = mk(); const { f } = tmp('a.txt', 'a b c\n'); const { stamp } = await read(sh, f);
    const r1 = await edit(sh, f, { oldString: 'a', newString: 'A', stamp });
    assert.match(r1.stamp, /^\d+:\d+$/);
    const r2 = await edit(sh, f, { oldString: 'b', newString: 'B', stamp: r1.stamp });
    assert.equal(r2.ok, true, r2.text); assert.equal(readFileSync(f, 'utf8'), 'A B c\n');
  });
  test('a symlink is edited through, not replaced', async () => {
    const sh = mk(); const { d, f } = tmp('real.txt', 'x\n'); const link = join(d, 'link.txt'); symlinkSync(f, link);
    const { stamp } = await read(sh, link);
    const r = await edit(sh, link, { oldString: 'x', newString: 'y', stamp });
    assert.equal(r.ok, true, r.text);
    assert.equal(readFileSync(f, 'utf8'), 'y\n'); assert.equal(statSync(link, { throwIfNoEntry: false }) != null, true);
    assert.match(readdirSync(d).join(), /link\.txt/);
  });
  test('a file with a NUL byte and a missing file are refused', async () => {
    const sh = mk(); const { f } = tmp('b.bin', 'a\0b'); const { stamp } = await read(sh, f);
    assert.match((await edit(sh, f, { oldString: 'a', newString: 'z', stamp })).text, /NUL/);
    const r = await edit(sh, f + '.missing', { oldString: 'a', newString: 'z', stamp: '1:1' });
    assert.equal(r.ok, false); assert.match(r.text, /Edit failed/);
  });
});
