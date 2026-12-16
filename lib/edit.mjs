// Reading a window of a remote file and replacing one exact string in it, over a RemoteShell (lib/remote-shell.mjs).
// The edit follows the rules of an ordinary Edit tool: the file must have been read first; it must not have changed since that read
// (mtime:size); the old string must occur exactly once; the result replaces the file atomically (temp file in the same directory, then rename).
import { randomBytes } from 'node:crypto';

const MAX_EDIT_BYTES = 5 * 1024 * 1024;
const q = (s) => `'${String(s).replace(/'/g, `'\\''`)}'`;
const STAMP = /^\d+:\d+$/;
// mtime:size. GNU stat (the cluster) first, BSD stat (a Mac running the tests) second.
const statCmd = (p) => `{ stat -c '%Y:%s' -- ${p} 2>/dev/null || stat -f '%m:%z' -- ${p} 2>/dev/null; }`;

/** The shell command that prints the stamp (mtime:size, or "nostat") on its first line, then the requested part of the file. */
export function readCommand({ path, head, tail, offset, limit }) {
  const p = q(path);
  let body = `cat -- ${p}`;
  if (offset != null || limit != null) {
    body = `tail -n +${offset ?? 1} -- ${p}${limit != null ? ` | head -n ${limit}` : ''}`;
  } else if (tail) body = `tail -n ${tail} -- ${p}`;
  else if (head) body = `head -n ${head} -- ${p}`;
  return `${statCmd(p)} || echo nostat; ${body}`;
}

/** Split the output of readCommand into { stamp, text }. The stamp is null when the remote has no GNU stat. */
export function splitRead(out) {
  const i = out.indexOf('\n');
  const first = i < 0 ? out : out.slice(0, i);
  const rest = i < 0 ? '' : out.slice(i + 1);
  return { stamp: STAMP.test(first) ? first : null, text: rest };
}

/** Replace `oldString` by `newString` in `path`. `stamp` is the stamp of the last read. Resolves { ok, text, stamp }. */
export async function editFile(sh, { path, oldString, newString, stamp }) {
  const fail = (text) => ({ ok: false, text });
  if (!oldString) return fail('Edit refused: old_string is empty.');
  if (oldString === newString) return fail('Edit refused: old_string and new_string are the same.');
  if (!stamp) return fail('Edit refused: read the file with ssh_read_file first. The edit checks that it has not changed since that read.');
  const p = q(path);
  const r = await sh.run(`readlink -f -- ${p} && ${statCmd(p)} && cat -- ${p}`, { timeoutMs: 20000, maxBuffer: MAX_EDIT_BYTES + 4096 });
  if (r.code !== 0) return fail(`Edit failed: ${r.stderr.trim() || `exit ${r.code}`}`);
  const a = r.stdout.indexOf('\n'); const b = r.stdout.indexOf('\n', a + 1);
  const real = r.stdout.slice(0, a); const now = r.stdout.slice(a + 1, b); const content = r.stdout.slice(b + 1);
  if (now !== stamp) return fail(`Edit refused: ${path} changed since you read it (${stamp} -> ${now}). Read it again, then edit.`);
  if (Buffer.byteLength(content) > MAX_EDIT_BYTES) return fail(`Edit refused: the file is over ${MAX_EDIT_BYTES / 1024 / 1024} MB. Edit it with a script.`);
  if (content.includes('\0')) return fail('Edit refused: the file contains NUL bytes (binary).');
  let count = 0; let at = -1;
  for (let i = content.indexOf(oldString); i >= 0; i = content.indexOf(oldString, i + oldString.length)) { count++; if (at < 0) at = i; }
  if (count === 0) return fail('Edit refused: old_string was not found. It must match the file exactly, including spaces and line ends.');
  if (count > 1) return fail(`Edit refused: old_string occurs ${count} times. Add surrounding lines so that it occurs once.`);
  const updated = content.slice(0, at) + newString + content.slice(at + oldString.length);
  const tmp = `${real}.slm-edit.${randomBytes(4).toString('hex')}`;
  try {
    await sh.exec(`cat > ${q(tmp)}`, { timeoutMs: 30000, input: updated });
    await sh.exec(`{ chmod --reference=${q(real)} ${q(tmp)} 2>/dev/null || chmod "$(stat -f %Lp ${q(real)} 2>/dev/null)" ${q(tmp)} 2>/dev/null; }; mv -- ${q(tmp)} ${q(real)}`, { timeoutMs: 15000 });
  } catch (e) {
    try { await sh.exec(`rm -f -- ${q(tmp)}`, { timeoutMs: 10000 }); } catch { /* best effort */ }
    return fail(`Edit failed: ${String(e?.message ?? e)}`);
  }
  let fresh = null;
  try { const s = await sh.exec(statCmd(q(real)), { timeoutMs: 10000 }); if (STAMP.test(s)) fresh = s; } catch { /* the next read sets it */ }
  return { ok: true, text: `Edited ${path}: 1 replacement (${Buffer.byteLength(content)} -> ${Buffer.byteLength(updated)} bytes).`, stamp: fresh };
}
