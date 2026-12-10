// Ledger of what this tool submitted: one JSON object per line, append-only, local. It makes a retry safe (same request id =
// same job) and lets cancel be limited to jobs this tool created. The remote job --comment (see wrapper.mjs) is the authority
// when the ledger is lost; the ledger is the fast local cache.
import { appendFileSync, readFileSync, mkdirSync, existsSync } from 'node:fs';
import { dirname } from 'node:path';

export const baseJobId = (id) => String(id).split(/[_+[]/)[0];

export class Ledger {
  constructor(file) { this.file = file; this.badLines = 0; }

  add(rec) {
    mkdirSync(dirname(this.file), { recursive: true });
    appendFileSync(this.file, JSON.stringify({ ts: new Date().toISOString(), ...rec }) + '\n', { mode: 0o600 });
  }

  all() {
    this.badLines = 0;
    if (!existsSync(this.file)) return [];
    const out = [];
    let text;
    try { text = readFileSync(this.file, 'utf8'); } catch (e) { throw new Error(`cannot read the ledger ${this.file}: ${e.message} (fix the path or set HPC_LEDGER)`); }
    for (const line of text.split('\n')) {
      if (!line.trim()) continue;
      try { out.push(JSON.parse(line)); } catch { this.badLines++; }
    }
    return out;
  }

  /** Latest record for this request id on this host, or null. */
  findRequest(host, requestId) {
    let found = null;
    for (const r of this.all()) if (r.host === host && r.requestId === requestId && r.jobId) found = r;
    return found;
  }

  /** Latest record of ANY status for this request id (an unresolved "submitting" intent has no jobId). */
  latest(host, requestId) {
    let found = null;
    for (const r of this.all()) if (r.host === host && r.requestId === requestId) found = r;
    return found;
  }

  owns(host, jobId, tag = null) {
    const b = baseJobId(jobId);
    return this.all().some((r) => r.host === host && String(r.jobId) === b && (tag == null || r.tag === tag));
  }
}
