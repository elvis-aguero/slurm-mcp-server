// A lock that works across processes (two agent sessions on one machine) and across await points, for check-then-act sequences
// such as "count my active jobs, then sbatch". mkdir is atomic; the owner pid and time make a dead owner's lock stealable.
import { mkdirSync, rmSync, writeFileSync, readFileSync, statSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { join } from 'node:path';

const alive = (pid) => { try { process.kill(pid, 0); return true; } catch (e) { return e.code === 'EPERM'; } };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function withFileLock(dir, key, fn, { timeoutMs = 120_000, staleMs = 300_000 } = {}) {
  mkdirSync(dir, { recursive: true });
  const lock = join(dir, `${createHash('sha1').update(String(key)).digest('hex').slice(0, 24)}.lock`);
  const t0 = Date.now();
  for (;;) {
    try { mkdirSync(lock); writeFileSync(join(lock, 'owner'), `${process.pid} ${Date.now()}`); break; } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      let stale = false;
      try {
        const [pid, ts] = readFileSync(join(lock, 'owner'), 'utf8').trim().split(' ').map(Number);
        stale = !alive(pid) || Date.now() - ts > staleMs;
      } catch { try { stale = Date.now() - statSync(lock).mtimeMs > 5000; } catch { stale = false; } } // owner file not written yet, or gone
      if (stale) { rmSync(lock, { recursive: true, force: true }); continue; }
      if (Date.now() - t0 > timeoutMs) throw new Error(`could not take the submit lock "${key}" within ${Math.round(timeoutMs / 1000)} s (another submit is still running)`);
      await sleep(30 + Math.floor(Math.random() * 40));
    }
  }
  try { return await fn(); } finally { rmSync(lock, { recursive: true, force: true }); }
}
