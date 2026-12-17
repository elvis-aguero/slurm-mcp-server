#!/usr/bin/env node
/**
 * SLURM MCP Server — Direct SSH/SLURM/tmux for Claude Code CLI
 * Zero-dependency, single-file, TTY-aware job watching with desktop notifications.
 */
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { z } from 'zod';
import { execSync, execFileSync, spawnSync, spawn as spawnChild, execFile as execFileCb } from 'child_process';
import { RemoteShell } from './lib/remote-shell.mjs';
import { buildSnapshotCommand, parseSnapshot, formatSnapshot } from './lib/snapshot.mjs';
import { TOOL_ANNOTATIONS, LEAN_HIDDEN } from './lib/toolmeta.mjs';
import { readCommand, splitRead, editFile } from './lib/edit.mjs';
import { requestFromHeader } from './lib/sbatch-header.mjs';
import { describeLimits, loadLimits, limitsForHost, normalizeLimits, checkRequest, arrayTaskCount, confinedPath, confinedLocal, hasSbatchDirective, gresGpuCount, AGENT_DENIED_TOOLS } from './lib/policy.mjs';
import { Ledger, baseJobId } from './lib/ledger.mjs';
import { withFileLock as withProcessLock } from './lib/lock.mjs';
import { RE_TAG, RE_REQUEST_ID, commentFor, parseComment, fingerprint, wrapperLines, envLine, exitRecordPath } from './lib/wrapper.mjs';
import { buildResultCommand, parseResult, diagnose, logLooksIncomplete } from './lib/verdict.mjs';
import { readFileSync, writeFileSync, mkdirSync, existsSync, unlinkSync, renameSync, rmdirSync, rmSync, statSync } from 'fs';
import { join, dirname } from 'path';
import { randomBytes } from 'crypto';
import { homedir, hostname } from 'os';
import { promisify } from 'util';
import { fileURLToPath } from 'url';

const __dirname = join(fileURLToPath(import.meta.url), '..');

const execFileAsync = promisify(execFileCb);

// --- Required env var helper ---
function requireEnv(name) {
  const val = process.env[name];
  if (!val) {
    process.stderr.write(`[slurm-mcp-server] ERROR: Missing required env var ${name}\n`);
    process.exit(1);
  }
  return val;
}

// Why: HPC_HOST / HPC_USER / SLURM_ACCOUNT are interpolated into remote
// commands (`sacct -u USER`), #SBATCH headers and local ssh argv. A typo like
// "mp m3" or a stray quote must stop the server at startup with a clear error
// instead of producing broken or injectable commands later.
// A leading "-" is never allowed: every value may end up as an argv element of
// ssh/rsync/tmux, where it would be parsed as an option (-oProxyCommand=...).
// HPC_HOST: ssh alias / hostname, optionally "user@host".
const RE_HOST = /^(?!-)[\w.-]+(@(?!-)[\w.-]+)?$/;
// HPC_USER: AD/LDAP/Kerberos names may contain "@" or "\" (u@ad.example.edu,
// DOMAIN\u). Always single-quoted when interpolated into a remote command.
const RE_USER = /^(?!-)[\w.@\\-]+$/;
// SLURM_ACCOUNT
const RE_ENV_TOKEN = /^(?!-)[\w.-]+$/;
function requireEnvList(name, re, allowed) {
  return parseEnvList(name, requireEnv(name), re, allowed);
}
function parseEnvList(name, raw, re, allowed) {
  const items = raw.split(',').map(s => s.trim());
  const bad = items.filter(s => !re.test(s));
  if (bad.length) {
    process.stderr.write(`[slurm-mcp-server] ERROR: ${name} contains an invalid entry ${JSON.stringify(bad[0])} (allowed: ${allowed}, no leading "-"; comma-separated for multiple clusters)\n`);
    process.exit(1);
  }
  return items;
}

// Single-quote a value for a remote bash command line.
function shq(s) {
  return `'${String(s).replace(/'/g, "'\\''")}'`;
}

// Path validation: block shell metacharacters and traversal
const UNSAFE_PATH = /[;|$()&<>`\n\t\r\\]/;
// remote_path for rsync: strict allowlist (see sync_files); a leading ~ is allowed.
const RE_REMOTE_PATH = /^(?!$)~?[\p{L}\p{M}\p{N}_.\/+@:,=-]*$/u; // non-empty; bare ~ allowed; letters (incl. combining marks), digits, , = : are shell-inert unquoted
function validatePath(p, label) {
  if (UNSAFE_PATH.test(p)) return `${label} contains unsafe characters`;
  if (p.includes('..')) return `${label} contains '..' (path traversal not allowed)`;
  return null;
}

function envError(msg) {
  process.stderr.write(`[slurm-mcp-server] ERROR: ${msg}\n`);
  process.exit(1);
}

// --- Optional env vars ---
const HPC_PREAMBLE = process.env.HPC_PREAMBLE || null;
const NOTIFY_WEBHOOK = process.env.NOTIFY_WEBHOOK || null; // Slack/Discord webhook URL

// Optional: external resource log file on the cluster (e.g. a TSV of past
// runs). It is interpolated into a remote grep command, so validate it here.
const RESOURCE_LOG_PATH = process.env.HPC_RESOURCE_LOG || null;
if (RESOURCE_LOG_PATH) {
  const err = validatePath(RESOURCE_LOG_PATH, 'HPC_RESOURCE_LOG') ||
    (/['"\s]/.test(RESOURCE_LOG_PATH) ? 'HPC_RESOURCE_LOG contains quotes or whitespace' : null);
  if (err) envError(err);
}

// Site defaults for slurm_submit. Not every cluster has a "batch" partition or
// GPUs: SLURM_DEFAULT_GPUS=0 omits --gres entirely. Both accept a
// comma-separated list in HPC_HOST order (like SLURM_ACCOUNT); a single value
// applies to every cluster, a shorter list reuses its last entry, an empty
// entry means the built-in default (batch / 1).
// Same whitelist as the slurm_submit `partition` parameter (e.g. "gpu.a100").
const RE_PARTITION = /^(?!-)[\w.-]+$/;
const DEFAULT_PARTITIONS = String(process.env.SLURM_DEFAULT_PARTITION || '').split(',').map(s => s.trim() || 'batch');
for (const p of DEFAULT_PARTITIONS) {
  if (!RE_PARTITION.test(p)) envError(`SLURM_DEFAULT_PARTITION ${JSON.stringify(p)} must match [A-Za-z0-9_.-]+ (no leading "-"; comma-separated per cluster)`);
}
// HPC_REQUIRE_MASTER=1: treat "no ControlMaster configured" like a dead master
// (MFA clusters, where a direct connection can never authenticate).
const REQUIRE_MASTER = process.env.HPC_REQUIRE_MASTER === '1';
// HPC_ALLOW_UNSAFE_REUSE=1: with a live ControlMaster whose ControlPath cannot
// be resolved safely, fall back to plain BatchMode instead of refusing the
// call (see sshOptsFor). Never honored under HPC_REQUIRE_MASTER=1.
const ALLOW_UNSAFE_REUSE = process.env.HPC_ALLOW_UNSAFE_REUSE === '1';
// Returns the list of per-cluster GPU defaults, or null when an entry is invalid.
function parseDefaultGpus(raw) {
  const list = String(raw ?? '').split(',').map(s => (s.trim() === '' ? 0 : Number(s.trim())));
  return list.every(n => Number.isInteger(n) && n >= 0) ? list : null;
}
const DEFAULT_GPUS_LIST = parseDefaultGpus(process.env.SLURM_DEFAULT_GPUS);
if (!DEFAULT_GPUS_LIST) envError(`SLURM_DEFAULT_GPUS ${JSON.stringify(process.env.SLURM_DEFAULT_GPUS)} must be a non-negative integer or a comma-separated list of them (0 = do not request GPUs)`);
// Value of a per-cluster env list for `host` (HPC_HOST order; the last entry
// covers the remaining clusters, so a single value applies to all).
function pickPerCluster(list, hosts, host) {
  const idx = Math.max(0, hosts.indexOf(host));
  return list[Math.min(idx, list.length - 1)];
}
function defaultPartition(host = SSH_HOST) { return pickPerCluster(DEFAULT_PARTITIONS, HPC_HOSTS, host); }
function defaultGpus(host = SSH_HOST) { return pickPerCluster(DEFAULT_GPUS_LIST, HPC_HOSTS, host); }

// --- TTY detection (per-window identity) ---
let windowTty = 'unknown';
try {
  const ppid = process.ppid;
  const raw = execSync(`ps -p ${ppid} -o tty=`, { encoding: 'utf-8' }).trim();
  windowTty = (!raw || raw === '??' || raw === '?') ? `pid-${ppid}` : raw.replace(/[\/\\]/g, '-');
} catch { windowTty = `pid-${process.ppid}`; }

// --- Workdir storage ---
const WORKDIR_DIR = join(homedir(), '.claude', 'hpc-workdirs');
const WATCHES_FILE = join(homedir(), '.claude', 'slurm-watches.json');

function getWorkdirPath() {
  return join(WORKDIR_DIR, `${windowTty}.json`);
}

// The workdir is keyed by host + tty: a directory on one cluster means nothing
// on another (after cluster_switch the old one was used for cd/--output).
// File: { tty, byHost: { <host>: { workdir, setAt } } }. The legacy format
// { tty, workdir, setAt } (no host) belongs to the first configured cluster.
function readWorkdirFile() {
  let data;
  try { data = JSON.parse(readFileSync(getWorkdirPath(), 'utf-8')); } catch { return {}; }
  if (!data || typeof data !== 'object') return {};
  const byHost = data.byHost && typeof data.byHost === 'object' ? { ...data.byHost } : {};
  if (data.workdir && !byHost[data.host || HPC_HOSTS[0]]) {
    byHost[data.host || HPC_HOSTS[0]] = { workdir: data.workdir, setAt: data.setAt };
  }
  return byHost;
}

function loadWorkdir(host = SSH_HOST) {
  return readWorkdirFile()[host]?.workdir || null;
}

function saveWorkdir(path, host = SSH_HOST) {
  withFileLock(getWorkdirPath(), () => {
    const byHost = readWorkdirFile();
    byHost[host] = { workdir: path, setAt: new Date().toISOString() };
    atomicWriteJson(getWorkdirPath(), { tty: windowTty, byHost });
  });
}

// --- Debug logging (stderr, visible in MCP server logs) ---
function logDebug(msg) {
  process.stderr.write(`[slurm-mcp-server ${new Date().toISOString()}] ${msg}\n`);
}

// --- Shared state-file helpers ---
// Why: every Claude window runs its own server process, and all of them share
// ~/.claude/slurm-*.json. A plain writeFileSync can be observed half-written by
// a concurrent reader; the old loaders then returned [] and the next save
// wiped every watch. tmp file + rename makes each write atomic on POSIX.
function atomicWriteJson(path, data) {
  mkdirSync(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}-${randomBytes(4).toString('hex')}`;
  writeFileSync(tmp, JSON.stringify(data, null, 2), { mode: 0o600 });
  try { renameSync(tmp, path); } catch (err) {
    try { unlinkSync(tmp); } catch { /* best effort */ }
    throw err;
  }
}

function sleepSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

// Why: atomic writes alone still lose updates when two processes do
// read-modify-write concurrently (e.g. poller removes a finished watch while
// another window registers a new one). mkdir is atomic, so a lock directory is
// a portable cross-process mutex. Fail-open after LOCK_WAIT_MS: a stuck lock
// must never block job submission or notifications — worst case is the old
// racy behavior.
//
// The holder writes owner.json ({pid, host, at, token}) into the lock dir.
// A lock is stale only when its owner is provably gone: same machine and the
// pid no longer exists (ESRCH). A live owner is never preempted, however long
// it holds the lock — waiters fail open at the deadline instead. Only an
// owner-less lock (legacy server version, or a crash between mkdir and the
// owner write) falls back to age: mtime older than LOCK_OWNERLESS_STALE_MS,
// the same threshold older versions use, so mixed versions agree.
const LOCK_WAIT_MS = 2000;
const LOCK_OWNERLESS_STALE_MS = 10_000;
const LOCK_OWNER_FILE = 'owner.json';
const LOCAL_HOSTNAME = hostname();

function readLockOwner(lockDir) {
  try {
    const o = JSON.parse(readFileSync(join(lockDir, LOCK_OWNER_FILE), 'utf-8'));
    return o && Number.isInteger(o.pid) && o.pid > 0 ? o : null;
  } catch { return null; }
}

function pidAlive(pid) {
  try { process.kill(pid, 0); return true; } catch (err) { return err.code !== 'ESRCH'; } // EPERM: alive, other user
}

function isLockStale(lockDir, now = Date.now()) {
  const owner = readLockOwner(lockDir);
  if (owner) {
    // A pid from another machine (shared/NFS home) says nothing about
    // liveness here; fall back to the owner's age.
    if (owner.host && owner.host !== LOCAL_HOSTNAME) return now - Number(owner.at) > LOCK_OWNERLESS_STALE_MS;
    return !pidAlive(owner.pid);
  }
  let st;
  try { st = statSync(lockDir); } catch { return false; } // gone: just retry mkdir
  return now - st.mtimeMs > LOCK_OWNERLESS_STALE_MS;
}

// Remove a stale lock. Returns true when it was removed.
// Why a separate `.reclaim` guard: two waiters can judge the same dead owner
// stale; without serialization the slower one could move away the fresh lock
// the faster one had just taken. Under the guard the staleness is re-checked,
// so the second reclaimer sees the new (live) owner and backs off. The stale
// dir is renamed aside and deleted — never put back (putting back could
// overwrite a lock a third process created in the meantime).
function reclaimStaleLock(lockDir) {
  const guard = `${lockDir}.reclaim`;
  try { mkdirSync(guard); } catch (err) {
    if (err.code === 'EEXIST') {
      // A reclaimer that died inside this few-ms section leaves its guard.
      try { if (Date.now() - statSync(guard).mtimeMs > LOCK_OWNERLESS_STALE_MS) rmdirSync(guard); } catch { /* raced */ }
    }
    return false;
  }
  try {
    if (!isLockStale(lockDir)) return false;
    const aside = `${lockDir}.stale-${process.pid}-${randomBytes(4).toString('hex')}`;
    try { renameSync(lockDir, aside); } catch { return false; } // already gone
    try { rmSync(aside, { recursive: true, force: true }); } catch (err) { logDebug(`reclaimStaleLock: cleanup failed: ${err.message}`); }
    return true;
  } finally {
    try { rmdirSync(guard); } catch { /* already gone */ }
  }
}

function withFileLock(path, fn) {
  const lockDir = `${path}.lock`;
  const deadline = Date.now() + LOCK_WAIT_MS;
  const token = randomBytes(6).toString('hex');
  let locked = false;
  let ownerWritten = false;
  try { mkdirSync(dirname(path), { recursive: true }); } catch { /* surfaces below */ }
  for (;;) {
    try {
      mkdirSync(lockDir);
      locked = true;
      try {
        writeFileSync(join(lockDir, LOCK_OWNER_FILE), JSON.stringify({ pid: process.pid, host: LOCAL_HOSTNAME, at: Date.now(), token }));
        ownerWritten = true;
      } catch (err) { logDebug(`withFileLock(${path}): owner write failed: ${err.message}`); }
      break;
    } catch (err) {
      if (err.code !== 'EEXIST') { logDebug(`withFileLock(${path}): ${err.message}`); break; }
      if (isLockStale(lockDir) && reclaimStaleLock(lockDir)) continue;
      if (Date.now() > deadline) break;
      sleepSync(25);
    }
  }
  if (!locked) logDebug(`withFileLock(${path}): lock not acquired within ${LOCK_WAIT_MS}ms, proceeding unlocked (fail-open)`);
  try { return fn(); } finally {
    if (locked) {
      // Only remove our own lock: if it was (wrongly) reclaimed meanwhile, the
      // dir now belongs to someone else. An owner-less dir is NOT ours when
      // our owner.json was written: it is a new holder between its mkdir and
      // its owner write — deleting it would let a third process in. It is
      // left to the owner-less staleness rule. Only when our own owner write
      // failed is an owner-less lock presumed ours.
      const owner = readLockOwner(lockDir);
      if (owner ? owner.token === token : !ownerWritten) {
        try { rmSync(lockDir, { recursive: true, force: true }); } catch { /* already gone */ }
      }
    }
  }
}

// Why: a corrupt state file must not be silently replaced by an empty one on
// the next save (that destroys the evidence and every watch in it). Move it
// aside as .corrupt-<ts> so it can be inspected/recovered, then start fresh.
function readJsonOrQuarantine(path, fallback, validate = () => true) {
  let raw;
  try { raw = readFileSync(path, 'utf-8'); } catch (err) {
    if (err.code !== 'ENOENT') logDebug(`read ${path} failed: ${err.message}`);
    return fallback;
  }
  try {
    const data = JSON.parse(raw);
    if (!validate(data)) throw new Error('unexpected JSON shape');
    return data;
  } catch (err) {
    const aside = `${path}.corrupt-${Date.now()}`;
    try { renameSync(path, aside); logDebug(`${path} unparsable (${err.message}); moved to ${aside}`); }
    catch (e2) { logDebug(`${path} unparsable (${err.message}); quarantine failed: ${e2.message}`); }
    return fallback;
  }
}

// --- SLURM Watch ---

// Polling state (exposed via slurm_watches for diagnostics)
let lastPollTime = null;
let lastPollError = null;
let pollCount = 0;

// Notifications persisted to disk (see NOTIF_FILE), this array removed
const NOTIF_FILE = join(homedir(), '.claude', 'slurm-notifications.json');

// Why the filter: the file is shared and user-editable; a valid JSON array can
// still hold null/garbage entries (same reasoning as isValidWatch). One null
// used to throw inside drainNotifications and turn a successful tool result
// (e.g. a queued sbatch) into an error.
function isValidNotification(n) {
  return !!n && typeof n === 'object' && !Array.isArray(n);
}
function loadNotifications() {
  return readJsonOrQuarantine(NOTIF_FILE, [], Array.isArray).filter(isValidNotification);
}

// Callers doing read-modify-write must hold withFileLock(NOTIF_FILE).
// Returns false when the write failed, so callers can keep the source of the
// notification (the watch) and retry instead of losing it.
function saveNotifications(notifs) {
  try {
    atomicWriteJson(NOTIF_FILE, notifs);
    return true;
  } catch (err) {
    logDebug(`saveNotifications failed: ${err.message}`);
    return false;
  }
}

// A watch is only dropped when the job has been missing from a SUCCESSFUL
// sacct query of its cluster for a long time. `unseenSince` is set on the
// first successful poll that does not return the job and cleared as soon as
// the job shows up again. Why not "time since last seen": while the master is
// dead (or sacct fails) nothing is known about the job, and a long outage
// (weekend without Duo) used to expire every watch of that cluster.
// Old fields (submittedAt, lastSeenAt) no longer affect expiry.
// Expiry is evaluated only by the poller (pollOnce), never when the file is
// loaded: a loader does not know whether the cluster is reachable, and a
// watch dropped at load time is gone before the next successful query could
// report the job again.
const WATCH_MIN_TTL_MS = 48 * 3600 * 1000;
function isWatchExpired(w, now = Date.now()) {
  const unseen = w.unseenSince ? new Date(w.unseenSince).getTime() : NaN;
  if (!Number.isFinite(unseen)) return false;
  const ttlMs = Math.max(WATCH_MIN_TTL_MS, 4 * (Number(w.estimatedSeconds) || 0) * 1000);
  return now - unseen > ttlMs;
}

// Why: the file is shared by every window's server and user-editable; a
// valid JSON array can still hold null/garbage entries. One bad element used
// to throw inside registerWatch (after sbatch had succeeded → "Submit failed"
// → duplicate jobs) and in every poll cycle. A numeric jobId (hand-edited
// file) is accepted and normalized to a string by loadWatches.
function isValidWatch(w) {
  if (!w || typeof w !== 'object' || Array.isArray(w)) return false;
  const idOk = (typeof w.jobId === 'string' && /^\d+$/.test(w.jobId)) ||
    (typeof w.jobId === 'number' && Number.isSafeInteger(w.jobId) && w.jobId >= 0);
  // host reaches `ssh -O check <host>` / ssh argv: same whitelist as HPC_HOST.
  // tty becomes a file name (heartbeat `<tty>.json`): no "/" or other path
  // syntax. A missing tty is allowed (the watch is simply adopted).
  return idOk && (w.host == null || (typeof w.host === 'string' && RE_HOST.test(w.host))) &&
    (w.tty == null || (typeof w.tty === 'string' && RE_TTY.test(w.tty))) &&
    (w.outputPattern == null || typeof w.outputPattern === 'string');
}
const RE_TTY = /^[\w.-]+$/;

// Time fields that drive adoption (submittedAt) and expiry (unseenSince,
// lastSeenAt, lastQueriedAt). A hand-edited or garbage value parsed to NaN,
// and every comparison with NaN is false: the watch was then never adopted
// and never expired. An invalid value is treated as "now" (logged); a missing
// submittedAt counts as invalid, the others are optional.
const WATCH_TIME_FIELDS = ['submittedAt', 'lastSeenAt', 'unseenSince', 'lastQueriedAt'];
function normalizeWatchTimes(w, nowIso = new Date().toISOString()) {
  let changed = false;
  for (const f of WATCH_TIME_FIELDS) {
    const v = w[f];
    if (v == null && f !== 'submittedAt') continue;
    if (typeof v === 'string' && Number.isFinite(Date.parse(v))) continue;
    logDebug(`Watch ${w.jobId}: invalid ${f} ${JSON.stringify(v)?.slice(0, 60)}, treated as now`);
    w[f] = nowIso;
    changed = true;
  }
  return changed;
}

// The returned array carries `normalized` (count of entries whose time fields
// were repaired) so the poller can persist the repair; see pollOnce.
function loadWatches() {
  const data = readJsonOrQuarantine(WATCHES_FILE, [], Array.isArray);
  const nowIso = new Date().toISOString();
  let normalized = 0;
  const out = data.filter(w => {
    if (!isValidWatch(w)) { logDebug(`Ignoring malformed watch entry: ${JSON.stringify(w)?.slice(0, 200)}`); return false; }
    if (typeof w.jobId === 'number') w.jobId = String(w.jobId);
    if (normalizeWatchTimes(w, nowIso)) normalized++;
    return true;
  });
  Object.defineProperty(out, 'normalized', { value: normalized, enumerable: false });
  return out;
}

// Watches are identified by cluster + job id: two clusters can hand out the
// same numeric job id. Entries from before multi-cluster support carry no
// host and belong to the first configured cluster.
function watchHost(w) {
  return w.host || HPC_HOSTS[0];
}
function watchKey(w) {
  return `${watchHost(w)}|${w.jobId}`;
}

// --- Poller heartbeat: lets other servers detect dead sessions and adopt
// their orphaned watches (a watch is only ever polled by its owning tty's
// server — without adoption, jobs outliving their session never notify). ---
const HEARTBEAT_DIR = join(homedir(), '.claude', 'hpc-pollers');

// Written by its own timer (see startHeartbeat), NOT by the poll loop: poll
// backoff can reach 10 min, far beyond the 150s liveness window, and a live
// server's watches were then "adopted" by other windows over and over.
const HEARTBEAT_INTERVAL = 30_000;
const HEARTBEAT_STALE_MS = 150_000; // 5 heartbeat intervals
// `busyUntil` (optional): see withBusyHeartbeat.
function writeHeartbeat(busyUntil = null) {
  try {
    mkdirSync(HEARTBEAT_DIR, { recursive: true });
    const hb = { pid: process.pid, at: Date.now() };
    if (busyUntil != null) hb.busyUntil = busyUntil;
    // Atomic (tmp + rename): pollerAlive in another window must never read a
    // half-written heartbeat — a parse error there means "dead" → adoption.
    atomicWriteJson(join(HEARTBEAT_DIR, `${windowTty}.json`), hb);
  } catch (err) { logDebug(`writeHeartbeat failed: ${err.message}`); }
}

// Why: ssh/rsync calls run synchronously (execFileSync) and block the event
// loop, so the heartbeat timer cannot fire. A long ssh_exec (up to 10 min) or
// sync_files (5 min) used to exceed the 150s liveness window: other windows
// then judged this live server dead, adopted its watches and drained its
// notifications. Before each blocking call the heartbeat announces
// busyUntil = now + timeout + 5s; pollerAlive honors it; the call's end
// refreshes the heartbeat (dropping busyUntil).
const BUSY_GRACE_MS = 5_000;
function withBusyHeartbeat(timeoutMs, fn) {
  writeHeartbeat(Date.now() + timeoutMs + BUSY_GRACE_MS);
  try { return fn(); } finally { writeHeartbeat(); }
}

// Remove this server's heartbeat on shutdown — but only if it is still ours:
// a new server in the same tty (client restart) may already have replaced it,
// and deleting that would get its live watches adopted by other windows.
function removeOwnHeartbeat() {
  const hbPath = join(HEARTBEAT_DIR, `${windowTty}.json`);
  try {
    const hb = JSON.parse(readFileSync(hbPath, 'utf-8'));
    if (hb?.pid !== process.pid) return false;
    unlinkSync(hbPath);
    return true;
  } catch { return false; }
}

function pollerAlive(tty, now = Date.now()) {
  try {
    const hb = JSON.parse(readFileSync(join(HEARTBEAT_DIR, `${tty}.json`), 'utf-8'));
    const fresh = now - hb.at <= HEARTBEAT_STALE_MS;
    const busy = Number(hb.busyUntil) > now; // inside a blocking ssh/rsync call
    if (!fresh && !busy) return false;
    process.kill(hb.pid, 0); // throws if pid is gone
    return true;
  } catch { return false; }
}

// Callers doing read-modify-write must hold withFileLock(WATCHES_FILE).
function saveWatches(watches) {
  atomicWriteJson(WATCHES_FILE, watches);
}

function registerWatch(jobId, jobName, estimatedSeconds, partition, outputPattern = null) {
  withFileLock(WATCHES_FILE, () => {
    const watches = loadWatches();
    watches.push({
      jobId,
      tty: windowTty,
      host: SSH_HOST, // cluster this job belongs to (multi-cluster polling)
      jobName,
      submittedAt: new Date().toISOString(),
      estimatedSeconds,
      partition,
      state: 'PENDING',
      // sbatch --output pattern (slurm_logs fallback, see OUTPUTS_FILE)
      ...(outputPattern ? { outputPattern } : {}),
    });
    saveWatches(watches);
  });
}

function removeWatch(jobId, host = SSH_HOST) {
  const key = `${host}|${jobId}`;
  withFileLock(WATCHES_FILE, () => {
    saveWatches(loadWatches().filter(w => watchKey(w) !== key));
  });
}

// --- Remembered --output patterns ---
// Why: once a job has left slurmctld, sacct is the only source of its log path,
// and many sites (SMU SuperPOD) do not store StdOut in accounting. slurm_logs
// then only guessed workdir-relative names and missed every custom absolute
// output_dir. The pattern is known at submit time, so it is kept here:
// { "<host>|<jobId>": { pattern, at } }, newest last, capped at OUTPUTS_MAX.
const OUTPUTS_FILE = join(homedir(), '.claude', 'slurm-outputs.json');
const OUTPUTS_MAX = 500;
const isPlainObject = (d) => !!d && typeof d === 'object' && !Array.isArray(d);
function loadOutputPatterns() {
  return readJsonOrQuarantine(OUTPUTS_FILE, {}, isPlainObject);
}
// Best effort: runs after sbatch succeeded, so it must never throw.
function rememberOutputPattern(jobId, pattern, host = SSH_HOST) {
  if (!pattern || typeof pattern !== 'string') return false;
  try {
    withFileLock(OUTPUTS_FILE, () => {
      const map = loadOutputPatterns();
      const key = `${host}|${jobId}`;
      delete map[key]; // re-insert → newest last (keys are non-numeric strings: insertion order)
      map[key] = { pattern, at: new Date().toISOString() };
      const keys = Object.keys(map);
      for (const k of keys.slice(0, Math.max(0, keys.length - OUTPUTS_MAX))) delete map[k];
      atomicWriteJson(OUTPUTS_FILE, map);
    });
    return true;
  } catch (err) {
    logDebug(`rememberOutputPattern(${jobId}) failed: ${err.message}`);
    return false;
  }
}
// Pattern for a job id as passed to slurm_logs ("123", "123_4", "123+1"):
// looked up by base id in OUTPUTS_FILE, then in the watch list.
function lookupOutputPattern(jid, host = SSH_HOST) {
  const base = String(jid).match(/^\d+/)?.[0];
  if (!base) return null;
  const e = loadOutputPatterns()[`${host}|${base}`];
  if (isPlainObject(e) && typeof e.pattern === 'string' && e.pattern) return e.pattern;
  const w = loadWatches().find(x => watchKey(x) === `${host}|${base}` && typeof x.outputPattern === 'string');
  return w?.outputPattern || null;
}

// --output / --job-name / --chdir from a batch script's #SBATCH header.
// sbatch stops reading #SBATCH lines at the first command line, so parsing
// stops there too. Returns the pattern with %x (job name) and %u (user)
// already filled in — they are fixed at submit time, unlike %j/%A/%a — or
// null when the script has no --output (or an unusable one).
function outputPatternFromScript(text, { scriptPath = '', user = SSH_USER } = {}) {
  const opts = {};
  for (const raw of String(text || '').split('\n')) {
    const line = raw.trim();
    if (!line || (line.startsWith('#') && !line.startsWith('#SBATCH'))) continue;
    if (!line.startsWith('#SBATCH')) break;
    const m = line.match(/^#SBATCH\s+(?:(--output|--job-name|--chdir)(?:=|\s+)|(-[oJD])\s*)(\S+)/);
    if (!m) continue;
    const key = m[1] || { '-o': '--output', '-J': '--job-name', '-D': '--chdir' }[m[2]];
    let v = m[3];
    if (/^(["']).*\1$/.test(v)) v = v.slice(1, -1);
    opts[key] = v; // a repeated option: the last one wins
  }
  let pattern = opts['--output'];
  if (!pattern || /\s|['"]/.test(pattern) || validatePath(pattern, 'output')) return null;
  const jobName = opts['--job-name'] || String(scriptPath).split('/').pop() || '';
  pattern = pattern.replace(/%%|%x|%u/g, t => (t === '%%' ? '%%' : t === '%x' ? jobName : user));
  const chdir = opts['--chdir'];
  if (!pattern.startsWith('/') && chdir && chdir.startsWith('/') && !/\s|['"]/.test(chdir)) {
    pattern = `${chdir.replace(/\/+$/, '')}/${pattern}`;
  }
  if (validatePath(pattern, 'output') || /['"\s]/.test(pattern)) return null;
  return pattern;
}

// registerWatch runs AFTER sbatch succeeded: it must never turn a queued job
// into a reported failure (the model would resubmit → duplicate jobs).
function tryRegisterWatch(...args) {
  try {
    registerWatch(...args);
    return null;
  } catch (err) {
    const msg = String(err?.message ?? err);
    logDebug(`registerWatch failed: ${msg}`);
    return msg;
  }
}

// Strict parser for every --time format sbatch accepts. Returns seconds, or
// null when the string is not a valid SLURM time (used as an input whitelist,
// so anything unparsable is rejected before it reaches the #SBATCH header).
function parseSlurmTime(str) {
  if (typeof str !== 'string') return null;
  const t = str.trim();
  let m;
  if ((m = t.match(/^(\d+)$/))) return +m[1] * 60;                                   // M
  if ((m = t.match(/^(\d+):(\d+)$/))) return +m[1] * 60 + +m[2];                     // M:S
  if ((m = t.match(/^(\d+):(\d+):(\d+)$/))) return +m[1] * 3600 + +m[2] * 60 + +m[3]; // H:M:S
  if ((m = t.match(/^(\d+)-(\d+)$/))) return +m[1] * 86400 + +m[2] * 3600;            // D-H
  if ((m = t.match(/^(\d+)-(\d+):(\d+)$/))) return +m[1] * 86400 + +m[2] * 3600 + +m[3] * 60; // D-H:M
  if ((m = t.match(/^(\d+)-(\d+):(\d+):(\d+)$/))) return +m[1] * 86400 + +m[2] * 3600 + +m[3] * 60 + +m[4]; // D-H:M:S
  return null;
}

const TERMINAL_STATES = new Set([
  'COMPLETED', 'FAILED', 'CANCELLED', 'TIMEOUT', 'OUT_OF_MEMORY', 'NODE_FAIL',
  // Why: these are also final; missing them left watches stuck until TTL.
  'PREEMPTED', 'BOOT_FAIL', 'DEADLINE', 'REVOKED',
]);

// Why: sacct reports user cancellations as "CANCELLED by <uid>", which never
// matched the set exactly, so cancelled jobs were watched forever.
function baseState(state) {
  return String(state || '').trim().split(' ')[0];
}
function isTerminalState(state) {
  return TERMINAL_STATES.has(baseState(state));
}

// sacct JobID → { baseId, taskKey }. Array jobs have no bare "12345" row, only
// "12345_1", "12345_[2-10]" (+ ".batch"/".extern" steps), so lookups by the
// submitted id found nothing and array jobs were never reported complete.
// Heterogeneous jobs report one row per component, "12345+0", "12345+1"
// (+ steps); they fold into the base id with `het` = component index, so the
// watch completes only when every component is terminal.
function parseSacctJobId(rawId) {
  const noStep = String(rawId).trim().split('.')[0];
  const m = noStep.match(/^(\d+)(?:\+(\d+))?(?:_(\d+|\[[^\]]*\]))?$/);
  if (!m) return null;
  const out = { baseId: m[1], taskKey: m[3] ?? null };
  if (m[2] != null) out.het = m[2];
  return out;
}

// Key of one schedulable unit inside a job: array task ("3", "[2-10]"),
// heterogeneous component ("+1"), or null for a plain job.
function unitKey(parsed) {
  if (parsed.taskKey != null) return parsed.taskKey;
  if (parsed.het != null) return `+${parsed.het}`;
  return null;
}

// Batched poll output ("JobID|State" rows) → Map(baseId → Map(unitKey → state)).
// The allocation row precedes its .batch/.extern steps, so first-seen wins.
function aggregateSacctRows(text) {
  const byJob = new Map();
  for (const line of String(text || '').split('\n')) {
    const [rawId, state] = line.split('|').map(s => s?.trim());
    if (!rawId || !state) continue;
    const parsed = parseSacctJobId(rawId);
    if (!parsed) continue;
    if (!byJob.has(parsed.baseId)) byJob.set(parsed.baseId, new Map());
    const units = byJob.get(parsed.baseId);
    const k = unitKey(parsed);
    if (!units.has(k)) units.set(k, state);
  }
  return byJob;
}

// How many array tasks a pending-range key like "[2-10%2]" or "[1,3,5-7]"
// stands for (used only for the ok/failed tally; unknown shapes count as 1).
function countTasksInKey(taskKey) {
  if (!taskKey || !taskKey.startsWith('[')) return 1;
  const body = taskKey.slice(1, -1).split('%')[0];
  let n = 0;
  for (const part of body.split(',')) {
    const r = part.match(/^(\d+)(?:-(\d+))?(?::(\d+))?$/);
    if (!r) return 1;
    const step = r[3] ? +r[3] : 1;
    n += r[2] ? Math.floor((+r[2] - +r[1]) / step) + 1 : 1;
  }
  return n || 1;
}

// Array task ids a range key like "[5-9]", "[1,3,5-7]" or "[1-9:2%2]" stands
// for, as a list of [start, end, step] parts; null for unknown shapes.
function taskKeyRanges(taskKey) {
  if (!taskKey || !String(taskKey).startsWith('[')) return null;
  const body = String(taskKey).slice(1, -1).split('%')[0];
  const parts = [];
  for (const part of body.split(',')) {
    const r = part.match(/^(\d+)(?:-(\d+))?(?::(\d+))?$/);
    if (!r) return null;
    const step = r[3] ? +r[3] : 1;
    if (step < 1) return null;
    parts.push([+r[1], r[2] ? +r[2] : +r[1], step]);
  }
  return parts;
}

// How many tasks each unit key stands for. Why: while tasks are split out of
// the pending meta record, one sacct snapshot holds BOTH the range row
// "123_[5-9]|PENDING" and the already split-out "123_5|RUNNING"; counting both
// inflated the total (a 9-task array showed "0/14"). A range key only counts
// its task ids that have no explicit row; a range fully covered by explicit
// rows counts 0 (and is ignored for the verdict).
function unitWeights(taskStates) {
  const explicit = new Set();
  for (const k of taskStates.keys()) if (k != null && /^\d+$/.test(String(k))) explicit.add(+k);
  const weights = new Map();
  for (const k of taskStates.keys()) {
    const ranges = taskKeyRanges(k);
    if (!ranges) { weights.set(k, countTasksInKey(k)); continue; }
    let n = 0;
    for (const [a, b, step] of ranges) for (let i = a; i <= b; i += step) if (!explicit.has(i)) n++;
    weights.set(k, n);
  }
  return weights;
}

// Collapse all sacct rows of one job (plain or array) into a single verdict.
// Why: an array job may only be reported done once EVERY task is terminal;
// partial completion must keep the watch alive.
function summarizeJobRows(taskStates) {
  const weights = unitWeights(taskStates);
  // Range rows whose tasks all have their own row add nothing (see unitWeights).
  const units = [...taskStates].filter(([k]) => weights.get(k) > 0);
  const effective = units.length ? units : [...taskStates];
  const states = effective.map(([, st]) => st);
  const keys = [...taskStates.keys()];
  const isArray = keys.some(k => k !== null && !String(k).startsWith('+'));
  const isHet = keys.some(k => k !== null && String(k).startsWith('+'));
  const allDone = states.length > 0 && states.every(isTerminalState);
  let ok = 0, failed = 0, total = 0;
  const failedKinds = new Map();
  for (const [key, st] of effective) {
    const n = weights.get(key);
    total += n;
    if (!isTerminalState(st)) continue;
    if (baseState(st) === 'COMPLETED') ok += n;
    else { failed += n; failedKinds.set(baseState(st), (failedKinds.get(baseState(st)) || 0) + n); }
  }
  const running = states.some(st => baseState(st) === 'RUNNING');
  // Single verdict for non-array jobs: for a hetjob the first non-COMPLETED
  // component decides (a plain job has exactly one state).
  const verdict = states.find(st => baseState(st) !== 'COMPLETED') ?? states[0];
  return { isArray, isHet, allDone, ok, failed, total, failedKinds, running, states, verdict };
}

const MAX_PENDING = 50;

function markCompleted(watch, state, summary = null) {
  const emoji = baseState(state) === 'COMPLETED' ? '✅' : '❌';
  const msg = (summary
    ? `${emoji} SLURM array job ${watch.jobId} (${watch.jobName}) finished: ${summary}`
    : `${emoji} SLURM job ${watch.jobId} (${watch.jobName}) ${state}`) + ` → job_result ${watch.jobId} for the exit code, reason and last log lines`;

  logDebug(`Job ${watch.jobId} (${watch.jobName}) → ${state}`);

  // Persist to disk (survives process restart, no memory-only state).
  // Why return early on failure: the caller then keeps the watch and retries
  // next cycle; removing it would lose the notification for good. The other
  // channels wait too, so a retry does not repeat desktop/webhook alerts.
  const persisted = withFileLock(NOTIF_FILE, () => {
    const notifs = loadNotifications();
    if (notifs.length >= MAX_PENDING) notifs.shift();
    notifs.push({
      jobId: watch.jobId,
      host: watchHost(watch),
      jobName: watch.jobName,
      state,
      message: msg,
      completedAt: new Date().toISOString(),
      tty: watch.tty,
    });
    return saveNotifications(notifs);
  });
  if (!persisted) {
    logDebug(`Notification for job ${watch.jobId} not persisted; keeping the watch to retry next cycle`);
    return false;
  }

  // Update bridge file for cross-session notification (NanoClaw integration)
  try {
    const bridgeDir = join(homedir(), '.claude', 'bridges');
    const bridgeFile = join(bridgeDir, `${watch.tty}.json`);
    if (existsSync(bridgeFile)) {
      const bridge = JSON.parse(readFileSync(bridgeFile, 'utf8'));
      bridge.summary = `[HPC] ${msg}\n\n${bridge.summary || ''}`;
      writeFileSync(bridgeFile, JSON.stringify(bridge, null, 2));
    }
  } catch (err) {
    logDebug(`Bridge update failed for ${watch.tty}: ${String(err?.message ?? err)}`);
  }

  // Cross-platform desktop notification
  try {
    const platform = process.platform;
    // Why execFileSync: msg contains job names/states from remote sacct; going
    // through a local shell made a crafted job name a local command injection.
    // Only the AppleScript string literal needs escaping (backslash and quote).
    if (platform === 'darwin') {
      const asMsg = msg.replace(/[\\"]/g, '\\$&');
      execFileSync('osascript', ['-e', `display notification "${asMsg}" with title "SLURM" sound name "Glass"`],
        { timeout: 5000, stdio: 'ignore' });
    } else if (platform === 'linux') {
      execFileSync('notify-send', ['SLURM', msg], { timeout: 5000, stdio: 'ignore' });
    }
    // Windows/other: skip silently
  } catch (err) {
    logDebug(`Desktop notification failed: ${err.message}`);
  }

  // Webhook notification (Slack, Discord, etc.)
  if (NOTIFY_WEBHOOK) {
    try {
      const payload = JSON.stringify({ text: msg, content: msg }); // text=Slack, content=Discord
      execFileSync('curl', ['-s', '-X', 'POST', '-H', 'Content-Type: application/json', '-d', payload, NOTIFY_WEBHOOK], {
        timeout: 5000, stdio: 'ignore',
      });
    } catch (err) {
      logDebug(`Webhook notification failed: ${err.message}`);
    }
  }

  // MCP logging notification — attempt to push into Claude Code conversation.
  // Requires capabilities.logging (declared on the McpServer); without it the
  // SDK drops the message silently. Only log "sent" once the write resolved.
  try {
    if (server?.server?.sendLoggingMessage) {
      Promise.resolve(server.server.sendLoggingMessage({
        level: 'warning',
        logger: 'slurm-watch',
        data: msg,
      })).then(
        () => logDebug(`MCP logging notification sent: ${msg}`),
        (err) => logDebug(`MCP logging notification failed: ${String(err?.message ?? err)}`),
      );
    } else {
      logDebug('MCP sendLoggingMessage not available');
    }
  } catch (err) {
    logDebug(`MCP logging notification failed: ${err.message}`);
  }
  return true;
}

// One pass, one ownership decision per entry. Why: filtering twice called
// pollerAlive twice per entry; a heartbeat changing between the two calls
// could put an entry in both lists (shown AND kept → shown again) or neither
// (silently dropped).
function partitionNotifications(notifs, claimable) {
  const taken = [], kept = [];
  for (const n of notifs) (claimable(n) ? taken : kept).push(n);
  return { taken, kept };
}

function drainNotifications() {
  // Drain own notifications, plus orphans whose owning session is dead —
  // otherwise a notification for a closed session stays invisible forever.
  const claimable = (n) => n.tty === windowTty || !pollerAlive(n.tty);
  const mine = withFileLock(NOTIF_FILE, () => {
    const { taken, kept } = partitionNotifications(loadNotifications(), claimable);
    if (taken.length) saveNotifications(kept);
    return taken;
  });
  if (!mine.length) return '';
  const msgs = mine.map(n => n.tty === windowTty ? n.message : `${n.message} (from closed session ${n.tty})`).join('\n');
  return `\n--- SLURM Notifications ---\n${msgs}\n---\n\n`;
}

// One watch as a status line (shared by guide and slurm_watches).
function formatWatchLine(w, now = Date.now()) {
  const elapsed = (now - new Date(w.submittedAt).getTime()) / 1000;
  const ratio = w.estimatedSeconds > 0 ? elapsed / w.estimatedSeconds : 0;
  const pct = Math.min(Math.round(ratio * 100), 999);
  const elapsedMin = Math.round(elapsed / 60);
  const estMin = Math.round(w.estimatedSeconds / 60);
  const prog = w.progress ? ` tasks done ${w.progress}` : '';
  const host = watchHost(w);
  const unpolled = hostConfigured(host) ? '' : ` — host ${host} not configured (not in HPC_HOST), not polled`;
  return `  ${w.jobId} (${w.jobName}) [${w.state}${prog}] — ${elapsedMin}min elapsed, est. ${estMin}min, ~${pct}%${unpolled}`;
}

// Why: a watch in the shared file can name a cluster this server was not
// configured for (another window's HPC_HOST, an old config). Probing it
// would open a direct connection to an unknown host every backoff cycle —
// fail2ban food on a bastion we know nothing about. Such watches are neither
// polled nor adopted here; a server that has the host configured handles them.
function hostConfigured(host) {
  return HPC_HOSTS.includes(host);
}

// Sites without Slurm accounting (no slurmdbd / AccountingStorageType=none):
// sacct always fails, so a watch can never complete. Detected from sacct's own
// error text (poller or resource history); slurm_submit then registers no
// watch and says so. Kept for SACCT_UNAVAILABLE_TTL_MS so that a transient
// slurmdbd outage does not disable watches for the rest of the session; any
// successful sacct of the host clears it.
// Why: only a *configured* absence of accounting suppresses watch registration.
// A transient slurmdbd outage ("failed to open persistent connection",
// "Problem talking to the database") must keep registering watches — the
// poller retries with backoff and the job history is still there once the
// daemon is back (final-review finding).
const SACCT_UNAVAILABLE_RE = /accounting storage is disabled|accounting_storage\/none|(^|[^a-z])sacct: (command )?not found|command not found: sacct|sacct: No such file/i;
const SACCT_UNAVAILABLE_TTL_MS = 3600_000;
const sacctUnavailable = new Map(); // host → { at, reason }
function noteSacctError(host, text, now = Date.now()) {
  const t = String(text ?? '');
  if (!SACCT_UNAVAILABLE_RE.test(t)) return false;
  const reason = t.split('\n').map(l => l.trim()).find(l => SACCT_UNAVAILABLE_RE.test(l)) || t.trim();
  sacctUnavailable.set(host, { at: now, reason: reason.slice(0, 200) });
  return true;
}
function sacctUnavailableFor(host, now = Date.now()) {
  const st = sacctUnavailable.get(host);
  if (!st) return null;
  if (now - st.at > SACCT_UNAVAILABLE_TTL_MS) { sacctUnavailable.delete(host); return null; }
  return st;
}
const SACCT_UNAVAILABLE_NOTE = '⚠️ sacct unavailable on this cluster — job watches cannot complete; use slurm_status';

function formatWatchStatus(watches) {
  if (!watches.length) return 'No active SLURM watches.';
  const now = Date.now();
  return `Active SLURM Watches:\n${watches.map(w => formatWatchLine(w, now)).join('\n')}`;
}

// Polling loop — async, non-blocking, per-tty filtering
// SLURM_MCP_POLL_MS: test hook to shorten the cycle (default unchanged: 30s).
const POLL_INTERVAL = Number(process.env.SLURM_MCP_POLL_MS) > 0 ? Number(process.env.SLURM_MCP_POLL_MS) : 30_000;
const POLL_BACKOFF_MAX = 600_000; // 10 min cap under sustained failure
// Expiry continuity (see pollOnce): successful queries of a cluster further
// apart than this mean an outage in between.
const WATCH_QUERY_GAP_MS = 2 * POLL_BACKOFF_MAX;
const WATCH_QUERY_REFRESH_MS = 5 * 60_000;
// Consecutive poll cycles that crashed (not per-host failures, see below).
let consecutivePollFailures = 0;

// Per-host backoff. Why per host: one cluster with a dead master used to
// back off the whole loop (up to 10 min), delaying notifications for jobs on
// every other, healthy cluster. A failing host is skipped — no ssh at all, not
// even `ssh -O check` — until its own nextAt; the others keep the base cycle.
const hostBackoff = new Map(); // host → { failures, nextAt, error }

function hostBackoffDelay(failures) {
  return Math.min(POLL_INTERVAL * 2 ** failures, POLL_BACKOFF_MAX);
}
function noteHostFailure(host, error, now = Date.now()) {
  const st = hostBackoff.get(host) || { failures: 0, nextAt: 0, error: null };
  st.failures++;
  const delay = hostBackoffDelay(st.failures);
  st.nextAt = now + delay;
  st.error = `${error} (backoff ${Math.round(delay / 1000)}s)`;
  hostBackoff.set(host, st);
  return st;
}
function noteHostSuccess(host) {
  hostBackoff.delete(host);
}
function hostPollDue(host, now = Date.now()) {
  const st = hostBackoff.get(host);
  return !st || now >= st.nextAt;
}

// Delay until the next cycle: the smallest delay over all hosts. A healthy
// host — or one that has no backoff state yet, e.g. a watch another window
// just registered — always needs the base interval, so this is POLL_INTERVAL;
// a cycle waking up with every host still backing off costs one local file
// read and no network traffic. Only crashing cycles back the loop itself off.
function currentPollDelay() {
  return Math.min(POLL_INTERVAL * 2 ** consecutivePollFailures, POLL_BACKOFF_MAX);
}

// Local-only probe of the shared ControlMaster socket (no network, no auth
// attempt). Three states:
//   alive        — exit 0
//   unconfigured — "No ControlPath specified": the user runs without
//                  ControlMaster. Direct `ssh -o BatchMode=yes` connections are
//                  allowed (publickey without MFA works; BatchMode guarantees
//                  no hang on an interactive prompt). HPC_REQUIRE_MASTER=1
//                  turns this into `dead`.
//   dead         — anything else (socket missing, "Control socket connect",
//                  timeout). Chained MFA (publickey+Duo) means a background
//                  process can NEVER re-authenticate — pause, tell the human.
function probeMaster(host) {
  // spawnSync with argv, not a shell string: `host` comes from the shared watch file.
  const r = spawnSync('ssh', ['-O', 'check', String(host)], { timeout: 3000, encoding: 'utf8' });
  const output = `${r.stdout || ''}${r.stderr || ''}`.trim();
  if (r.status === 0) return { state: 'alive', output };
  if (/No ControlPath specified/i.test(output)) return { state: REQUIRE_MASTER ? 'dead' : 'unconfigured', output };
  return { state: 'dead', output };
}
async function pollOnce() {
  // Orphan guard: if the parent Claude session died we get re-parented to
  // PID 1 — exit instead of polling forever (2026-07-02: 28 zombies found).
  if (process.ppid === 1) {
    logDebug('Parent process gone (ppid=1), exiting to avoid zombie polling.');
    process.exit(0);
  }

  pollCount++;
  lastPollTime = new Date().toISOString();
  lastPollError = null;

  let watches;
  try {
    watches = loadWatches();
  } catch (err) {
    lastPollError = `loadWatches: ${String(err?.message ?? err)}`;
    logDebug(lastPollError);
    return;
  }

  // Adopt orphaned watches: their owning session is gone, so nobody polls
  // them and their jobs would complete silently. Rewriting tty hands them
  // to this poller (from next cycle). 90s grace avoids racing a server that
  // registered a watch before its first heartbeat. A watch whose cluster is
  // not configured here is left for a server that can poll it.
  const isOrphan = (w) => w.tty !== windowTty && hostConfigured(watchHost(w)) && !pollerAlive(w.tty) &&
    Date.now() - new Date(w.submittedAt).getTime() > 90_000;
  // Persist time fields repaired by loadWatches (see normalizeWatchTimes):
  // an in-memory "now" would move every cycle, so the 90s adoption grace and
  // the expiry clock would never elapse.
  if (watches.normalized) {
    watches = withFileLock(WATCHES_FILE, () => {
      const fresh = loadWatches();
      saveWatches(fresh);
      return fresh;
    });
  }
  if (watches.some(isOrphan)) {
    // Re-read under the lock so we never clobber a concurrent registration.
    watches = withFileLock(WATCHES_FILE, () => {
      const fresh = loadWatches();
      for (const w of fresh) {
        if (isOrphan(w)) {
          logDebug(`Adopting orphan watch ${w.jobId} (${w.jobName}) from dead session ${w.tty}`);
          w.tty = windowTty;
        }
      }
      saveWatches(fresh);
      return fresh;
    });
  }

  // Only poll watches belonging to this window's tty
  const myWatches = watches.filter(w => w.tty === windowTty);
  if (!myWatches.length) return;

  const completedKeys = new Set();
  let stateChanged = false;

  // Group by cluster; one batched sacct per host. Never generate network
  // traffic toward a host without a live master: each doomed reconnect is
  // a failed auth that feeds the bastion's fail2ban.
  const byHost = new Map();
  for (const w of myWatches) {
    const h = watchHost(w);
    if (!byHost.has(h)) byHost.set(h, []);
    byHost.get(h).push(w);
  }

  const stateMap = new Map(); // key: `${host}|${baseJobId}` → Map(unitKey → state)
  const queriedHosts = new Set(); // hosts whose sacct succeeded this cycle
  for (const [host, hostWatches] of byHost) {
    if (!hostConfigured(host)) continue; // unknown cluster: no traffic at all (see hostConfigured)
    if (!hostPollDue(host)) continue; // backing off: no traffic, not even -O check
    const mode = probeMaster(host).state;
    if (mode === 'dead') {
      const st = noteHostFailure(host, `SSH master to ${host} is dead — its watches paused. Reconnect interactively: run \`ssh ${host}\` in a terminal (needs Duo).`);
      logDebug(st.error);
      continue;
    }
    const jobIds = hostWatches.map(w => w.jobId).join(',');
    try {
      const escaped = `sacct -j ${jobIds} --format=JobID%-20,State -P -n`.replace(/'/g, "'\"'\"'");
      // Large arrays (10k tasks × step rows) exceed Node's default buffer.
      const { stdout } = SHELL_MODE === 'persistent'
        ? { stdout: await shellFor(host).exec(`sacct -j ${jobIds} --format=JobID%-20,State -P -n`, { timeoutMs: 15000, maxBuffer: SACCT_MAX_BUFFER }) }
        : await execFileAsync('ssh', [...sshBaseArgs(mode, host), host, `bash --login -c '${escaped}'`], {
          timeout: 15000, encoding: 'utf8', maxBuffer: SACCT_MAX_BUFFER,
        });
      // Normalize "12345.batch" / "12345_7" / "12345_[8-10]" / "12345+1" to
      // the base id and collect every task/component state under it.
      for (const [baseId, units] of aggregateSacctRows(stdout)) stateMap.set(`${host}|${baseId}`, units);
      queriedHosts.add(host);
      noteHostSuccess(host);
      sacctUnavailable.delete(host);
    } catch (err) {
      if (noteSacctError(host, err?.stderr || err?.message)) {
        logDebug(`sacct unavailable on ${host}: ${sacctUnavailable.get(host).reason}`);
      }
      const why = describeExecError(err, SACCT_MAX_BUFFER, `${hostWatches.length} watched job(s) in one sacct query`);
      noteHostFailure(host, `batch sacct (${host}): ${why}`);
      logDebug(`Batch poll failed for ${host}: ${why}`);
    }
  }
  const hostErrors = [...byHost.keys()].map(h => hostBackoff.get(h)?.error).filter(Boolean);
  lastPollError = hostErrors.length ? hostErrors.join(' | ') : null;

  const nowMs = Date.now();
  const nowIso = new Date(nowMs).toISOString();
  const expiredKeys = new Set();
  for (const w of myWatches) {
    // Host not queried (dead master, sacct failed, backing off): nothing is
    // known about the job — leave the watch, including unseenSince, untouched.
    if (!queriedHosts.has(watchHost(w))) continue;
    // `lastQueriedAt`: last successful sacct of this watch's cluster (updated
    // at most every WATCH_QUERY_REFRESH_MS to avoid a file write per cycle).
    // A larger gap means an outage (dead master, no server running): this is
    // the first query after it.
    const prevQueried = Date.parse(w.lastQueriedAt ?? '');
    const continuous = Number.isFinite(prevQueried) && nowMs - prevQueried <= WATCH_QUERY_GAP_MS;
    if (!continuous || nowMs - prevQueried > WATCH_QUERY_REFRESH_MS) { w.lastQueriedAt = nowIso; stateChanged = true; }
    const tasks = stateMap.get(watchKey(w));
    if (!tasks || !tasks.size) {
      // sacct answered but does not report the job (sacct lag right after
      // submit, or the job is long gone): start the expiry clock once.
      if (!w.unseenSince) { w.unseenSince = nowIso; stateChanged = true; }
      // First successful query after an outage: restart the clock instead of
      // expiring — the absence before the outage says nothing about now.
      else if (!continuous) { w.unseenSince = nowIso; stateChanged = true; }
      // Absent again in a continuous series of successful queries.
      else if (isWatchExpired(w, nowMs)) {
        logDebug(`Watch ${w.jobId} on ${watchHost(w)} expired: not reported by sacct since ${w.unseenSince}`);
        expiredKeys.add(watchKey(w));
      }
      continue;
    }
    if (w.unseenSince) { delete w.unseenSince; stateChanged = true; }
    const sum = summarizeJobRows(tasks);
    if (sum.allDone) {
      let delivered;
      if (sum.isArray) {
        const kinds = [...sum.failedKinds].map(([k, n]) => `${k}×${n}`).join(', ');
        const summary = `${sum.ok} ok / ${sum.failed} failed${kinds ? ` (${kinds})` : ''}`;
        delivered = markCompleted(w, sum.failed ? 'FAILED' : 'COMPLETED', summary);
      } else {
        delivered = markCompleted(w, sum.verdict);
      }
      // Not persisted → keep the watch; the next cycle retries.
      if (delivered) completedKeys.add(watchKey(w));
      continue;
    }
    // Still active: RUNNING if any task/component runs, else the pending state.
    const newState = (sum.isArray || sum.isHet)
      ? (sum.running ? 'RUNNING' : baseState(sum.states.find(st => !isTerminalState(st))))
      : sum.states[0];
    const progress = sum.isArray ? `${sum.ok + sum.failed}/${sum.total}` : undefined;
    if (w.state !== newState || w.progress !== progress) {
      w.state = newState;
      w.progress = progress;
      stateChanged = true;
    }
  }

  if (completedKeys.size || expiredKeys.size || stateChanged) {
    // Re-read from disk (under lock) to avoid overwriting watches added
    // during the async poll by this or another window's server. Matching is by
    // host + job id: the same numeric id can exist on two clusters.
    const polledByKey = new Map(myWatches.map(m => [watchKey(m), m]));
    withFileLock(WATCHES_FILE, () => {
      const updated = loadWatches()
        .filter(w => !completedKeys.has(watchKey(w)) && !expiredKeys.has(watchKey(w)))
        .map(w => mergePolledWatch(w, polledByKey.get(watchKey(w)), windowTty));
      saveWatches(updated);
    });
  }
}

// Poll write-back: the disk entry is the base; only the fields the poll owns
// are copied from the (possibly stale) polled snapshot. Why: writing back the
// whole snapshot undid changes other windows made during the async poll — an
// adoption (tty) or any other field. If the watch on disk no longer belongs
// to `tty`, it is left untouched.
const POLL_OWNED_FIELDS = ['state', 'progress', 'lastSeenAt', 'unseenSince', 'lastQueriedAt'];
function mergePolledWatch(disk, polled, tty) {
  if (!polled || disk.tty !== tty) return disk;
  const out = { ...disk };
  for (const f of POLL_OWNED_FIELDS) {
    if (polled[f] === undefined) delete out[f]; else out[f] = polled[f];
  }
  return out;
}

// Runs one poll cycle and never lets it throw: an uncaught error used to end
// the setTimeout chain (or crash the process via an unhandled rejection), so
// every watch silently stopped being polled.
async function safePoll(fn = pollOnce) {
  try {
    await fn();
    consecutivePollFailures = 0;
  } catch (err) {
    lastPollError = `poll cycle crashed: ${String(err?.message ?? err)}`;
    consecutivePollFailures++;
    logDebug(`${lastPollError}\n${err?.stack ?? ''}`);
  }
}

function pollState() {
  const hosts = Object.fromEntries([...hostBackoff].map(([h, st]) => [h, { failures: st.failures, nextAt: st.nextAt }]));
  return { lastPollTime, lastPollError, pollCount, consecutivePollFailures, hostBackoff: hosts };
}

function startHeartbeat() {
  writeHeartbeat();
  setInterval(() => writeHeartbeat(), HEARTBEAT_INTERVAL).unref();
}

function startWatchPolling() {
  // setTimeout chain: wait for poll to finish before scheduling next.
  // Delay is dynamic: exponential backoff only for crashing cycles; failing
  // hosts back off individually inside pollOnce.
  (function scheduleNext() {
    setTimeout(async () => {
      try { await safePoll(); } finally { scheduleNext(); }
    }, currentPollDelay());
  })();
}

// --- Multi-cluster: HPC_HOST can be comma-separated (e.g. "cluster1,cluster2") ---
const HPC_HOSTS = requireEnvList('HPC_HOST', RE_HOST, 'letters, digits, _ . - and an optional user@ prefix');
const HPC_USERS = requireEnvList('HPC_USER', RE_USER, 'letters, digits, _ . - @ \\');
// Optional: many sites have a default account. Unset/empty → no
// "#SBATCH --account" line; an empty entry in a list means "none" for that
// cluster ("acct1,,acct3").
const SLURM_ACCOUNTS = process.env.SLURM_ACCOUNT
  ? parseEnvList('SLURM_ACCOUNT', process.env.SLURM_ACCOUNT, /^((?!-)[\w.-]+)?$/, 'letters, digits, _ . -')
  : [''];

// Default to first cluster
let SSH_HOST = HPC_HOSTS[0];
let SSH_USER = HPC_USERS[0];
let SLURM_ACCOUNT = SLURM_ACCOUNTS[0] || null;

function getClusterIndex(name) {
  if (!name) return 0;
  const idx = HPC_HOSTS.indexOf(name);
  return idx >= 0 ? idx : 0;
}

function switchCluster(name) {
  const idx = getClusterIndex(name);
  SSH_HOST = HPC_HOSTS[idx];
  SSH_USER = HPC_USERS[Math.min(idx, HPC_USERS.length - 1)];
  SLURM_ACCOUNT = SLURM_ACCOUNTS[Math.min(idx, SLURM_ACCOUNTS.length - 1)] || null;
  return SSH_HOST;
}

const TIMEOUT = 30000;

// sacct output of big array jobs (every task × .batch/.extern rows) can pass
// Node's 1 MB default and the 5 MB used elsewhere.
const SACCT_MAX_BUFFER = 32 * 1024 * 1024;

// Readable text for a failed child process; an output-limit overflow gets an
// explanation instead of Node's bare "stdout maxBuffer length exceeded".
function describeExecError(err, maxBuffer, what = '') {
  const code = err?.code;
  if (code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || code === 'ENOBUFS' || /maxBuffer/i.test(String(err?.message ?? ''))) {
    return `output exceeded ${Math.round(maxBuffer / 1048576)} MB${what ? ` (${what})` : ''} — too many array tasks/steps for one query`;
  }
  return String(err?.message ?? err);
}

// Why: the cluster uses chained publickey+Duo MFA. Without BatchMode, an ssh
// spawned by this server could fall back to an interactive/keyboard auth
// prompt (hang) or make a doomed auth attempt that feeds the bastion's
// fail2ban. BatchMode=yes makes every non-interactive call fail fast instead.
//
// `mode` is the probeMaster state of the target host. In ControlMaster mode
// ('alive') ProxyCommand=false is added: if the master dies between the probe
// and the call, ssh cannot reuse it and would open a NEW connection (a
// publickey attempt against the bastion, fail2ban food); with
// ProxyCommand=false that connection fails locally without touching the
// network. Direct mode ('unconfigured', no ControlPath) must connect, so it
// gets BatchMode only.
//
// The ControlPath is pinned explicitly next to ProxyCommand=false. Why: the
// common `ControlPath ~/.ssh/sockets/%C` hashes the ProxyJump value (%j)
// into the socket name; overriding the proxy changes the hash, ssh then looks
// for a different socket, misses the live master and fails every call
// (found on a real cluster with ProxyJump).
//
// If the path cannot be resolved safely (`ssh -G` failed, or the value holds
// "%" / whitespace / quotes), the call is refused locally (fail-local): without
// a pinned path ProxyCommand=false cannot be used, and a plain BatchMode call
// would open a NEW connection (a publickey attempt against the bastion) if the
// master happened to die. HPC_ALLOW_UNSAFE_REUSE=1 restores the plain-BatchMode
// fallback; under HPC_REQUIRE_MASTER=1 there is never a fallback.
function sshOptsFor(mode, controlPath, {
  reason = 'no ControlPath', allowUnsafe = ALLOW_UNSAFE_REUSE, requireMaster = REQUIRE_MASTER,
} = {}) {
  const args = ['-o', 'BatchMode=yes'];
  if (mode !== 'alive') return args;
  if (controlPath) {
    args.push('-o', controlPath.includes(' ') ? `ControlPath="${controlPath}"` : `ControlPath=${controlPath}`, '-o', 'ProxyCommand=false');
    return args;
  }
  if (allowUnsafe && !requireMaster) return args;
  throw new Error(controlPathUnresolvedMessage(reason, requireMaster));
}

function controlPathUnresolvedMessage(reason, requireMaster = REQUIRE_MASTER) {
  return `ControlMaster detected but its ControlPath could not be resolved safely (${reason}); ` +
    'refusing to open a new connection. Set HPC_ALLOW_UNSAFE_REUSE=1 to override' +
    (requireMaster ? ' (not honored while HPC_REQUIRE_MASTER=1)' : '') + '.';
}

// Effective ControlPath from `ssh -G` output (fully expanded), or null when
// none is configured or the value cannot be passed back verbatim ("%" would be
// re-expanded; whitespace would split `rsync -e`).
//
// Plain spaces inside the path are fine: sshOptsFor wraps such a value in
// double quotes (ssh's -o parser splits on spaces otherwise: "extra arguments
// at end of line"), and rsync -e keeps a single-quoted argument together
// (verified with openrsync; GNU rsync documents the same quoting). Refused:
// "%", quotes, backslashes, tabs/newlines, leading/trailing whitespace.
function parseControlPath(sshGOutput) {
  return controlPathProblem(sshGOutput) ? null : rawControlPath(sshGOutput);
}
function rawControlPath(sshGOutput) {
  const m = String(sshGOutput || '').match(/^controlpath (.+)$/im);
  return m ? m[1].replace(/\r$/, '') : '';
}

// Why the raw value is not usable (for the error message), or null.
function controlPathProblem(sshGOutput) {
  const raw = rawControlPath(sshGOutput);
  if (!raw.trim()) return 'ssh -G reports no controlpath';
  if (raw.trim().toLowerCase() === 'none') return 'ssh -G reports controlpath none';
  if (raw.includes('%')) return `controlpath "${raw}" contains an unexpanded "%" token`;
  if (/['"\\\t\n\r]/.test(raw) || raw !== raw.trim()) return `controlpath "${raw}" contains quotes, backslashes, tabs or leading/trailing whitespace`;
  return null;
}

// ssh argv for `rsync -e`: rsync splits the string on spaces, so an argument
// with a space (a quoted ControlPath) is single-quoted. Values never contain
// a single quote (see controlPathProblem).
function rsyncSshCommand(baseArgs) {
  return ['ssh', ...baseArgs.map(a => (a.includes(' ') ? `'${a}'` : a))].join(' ');
}

// `ssh -G` only evaluates the local config: no network, no auth attempt.
// Returns { path } or { path: null, reason }.
function resolveControlPath(host) {
  const r = spawnSync('ssh', ['-G', String(host)], { timeout: 3000, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
  let reason;
  if (r.status !== 0) {
    const detail = String(r.stderr || r.error?.message || '').trim().split('\n')[0] || `exit ${r.status ?? r.signal}`;
    reason = `ssh -G ${host} failed: ${detail}`;
  } else {
    const cp = parseControlPath(r.stdout);
    if (cp) return { path: cp };
    reason = `${host}: ${controlPathProblem(r.stdout) || 'unusable controlpath'}`;
  }
  logDebug(`ControlPath for ${host} not resolvable via ssh -G (${reason})`);
  return { path: null, reason };
}

// Throws (fail-local, no network) when the master is alive but its
// ControlPath cannot be pinned; see sshOptsFor.
function sshBaseArgs(mode, host) {
  if (mode !== 'alive') return sshOptsFor(mode, null);
  const { path, reason } = resolveControlPath(host);
  return sshOptsFor(mode, path, { reason });
}

function masterDeadMessage(host) {
  return `SSH master connection to ${host} is dead. Background processes cannot ` +
    `re-authenticate (Duo required). Fix: run \`ssh ${host}\` interactively ` +
    `in a terminal once, then retry this tool.`;
}

// ---- Persistent remote shell (HPC_SHELL=persistent) -------------------------------------------------------------
// One long-lived `bash -s` per host behind one ssh channel (lib/remote-shell.mjs). A remote command then costs one round
// trip (~10 ms) instead of a login-shell start (~1.7-2.9 s on a login node with a conda init in ~/.bashrc), and calls
// are async, so they no longer block the event loop. 'legacy' keeps the upstream behaviour (one `ssh host bash --login -c`
// per command, synchronous) is kept as HPC_SHELL=legacy. Commands that need a login shell (functions like `module`) pass { login: true }.
const SHELL_MODE = String(process.env.HPC_SHELL || 'persistent').toLowerCase() === 'legacy' ? 'legacy' : 'persistent';
// HPC_SHELL_LOGIN=1: start the persistent shell from a login shell, for sites that put the Slurm commands on PATH only in profile scripts.
const SHELL_LOGIN = /^(1|true|yes)$/i.test(process.env.HPC_SHELL_LOGIN || '');
const remoteShells = new Map();
const shellMode = new Map(); // host → last probeMaster state, read by the spawn that follows its guard
function shellFor(host) {
  let s = remoteShells.get(host);
  if (!s) {
    s = new RemoteShell({
      // Same fail-fast as the legacy path: a dead master never triggers a reconnect (a doomed Duo-less auth).
      guard: () => {
        const mode = probeMaster(host).state;
        if (mode === 'dead') throw new Error(masterDeadMessage(host));
        shellMode.set(host, mode);
      },
      spawn: () => spawnChild('ssh', [...sshBaseArgs(shellMode.get(host) ?? 'alive', host), '-T', host, SHELL_LOGIN ? "bash --login -c 'exec bash --noprofile --norc -s'" : 'bash --noprofile --norc -s'], { stdio: ['pipe', 'pipe', 'pipe'] }),
      log: logDebug,
      idleMs: Number(process.env.HPC_SHELL_IDLE_MS) > 0 ? Number(process.env.HPC_SHELL_IDLE_MS) : 600_000,
    });
    remoteShells.set(host, s);
  }
  return s;
}
function closeRemoteShells() { for (const s of remoteShells.values()) s.close(); remoteShells.clear(); }
process.on('exit', closeRemoteShells);

// Run one remote command; async in both modes. `login: true` forces the legacy login-shell path.
async function sshExec(cmd, timeout = TIMEOUT, { maxBuffer = 5 * 1024 * 1024, login = false } = {}) {
  if (SHELL_MODE === 'persistent' && !login) {
    try { return await shellFor(SSH_HOST).exec(cmd, { timeoutMs: timeout, maxBuffer }); } catch (e) {
      if (!SHELL_LOGIN && /\b(squeue|sbatch|sacct|scontrol|sacctmgr|scancel|sinfo): (command )?not found/.test(`${e?.stderr ?? ''}${e?.message ?? ''}`)) {
        e.message += '\nHint: Slurm is not on the PATH of the persistent shell. If it is set only in login profiles, start the server with HPC_SHELL_LOGIN=1 (or HPC_SHELL=legacy).';
      }
      throw e;
    }
  }
  return sshExecLegacy(cmd, timeout, { maxBuffer });
}

function sshExecLegacy(cmd, timeout = TIMEOUT, { maxBuffer = 5 * 1024 * 1024 } = {}) {
  // Use login shell so /etc/profile.d/ (SLURM PATH etc.) is sourced
  // execFileSync bypasses local shell — the entire remote command is passed
  // as one SSH argument, so 'bash -c' correctly receives the full string.
  const escaped = cmd.replace(/'/g, "'\"'\"'");
  const doExec = (baseArgs) => withBusyHeartbeat(timeout, () => execFileSync('ssh', [...baseArgs, SSH_HOST, `bash --login -c '${escaped}'`], {
    timeout, encoding: 'utf8', stdio: ['pipe', 'pipe', 'pipe'], maxBuffer,
  }).trim());

  // Fail fast with zero network traffic when the master is dead: chained MFA
  // (publickey+Duo) means a non-interactive reconnect can never succeed — it
  // only records a failed auth on the bastion and feeds fail2ban. The old
  // auto-reconnect here (`ssh -O exit` + `ssh -fN`) killed the shared master
  // (the only Duo-free session token) and retried blindly; combined with
  // zombie pollers it caused the 2026 connection-storm bans. Never restore it.
  const mode = probeMaster(SSH_HOST).state;
  if (mode === 'dead') {
    throw new Error(masterDeadMessage(SSH_HOST));
  }
  // Alive master with an unresolvable ControlPath: refused here, before any
  // ssh that could open a connection (throws like a dead master).
  const baseArgs = sshBaseArgs(mode, SSH_HOST);

  try {
    return doExec(baseArgs);
  } catch (e) {
    const stderr = e.stderr ? String(e.stderr).trim() : '';
    // Exit 255 = ssh itself failed. Other codes come from the remote command,
    // whose own stderr may well say "Connection refused" (e.g. sacct → slurmdbd).
    if (e.status === 255 && (stderr.includes('Connection closed') || stderr.includes('Connection reset') ||
        stderr.includes('Connection refused') || stderr.includes('not a socket') ||
        e.message?.includes('socket is not connected'))) {
      e.message = `SSH connection to ${SSH_HOST} failed mid-command (master may have just died, ` +
        `or the bastion is fail2ban-banned). Do NOT retry in a loop — check \`ssh -O check ${SSH_HOST}\`, ` +
        `reconnect interactively if needed.\nOriginal: ${e.message}`;
    }
    if (stderr) e.message = `${e.message}\nSTDERR: ${stderr}`;
    throw e;
  }
}

// Why the second argument: `instructions` and `capabilities` are ServerOptions.
// `instructions` used to sit in serverInfo (ignored), and without
// capabilities.logging the SDK silently drops sendLoggingMessage.
const server = new McpServer({
  name: 'slurm-mcp-server',
  version: '2.2.0',
}, {
  capabilities: { logging: {} },
  instructions: 'SLURM HPC tools via SSH: job management, file sync, monitoring, and shell-like sessions on a held compute node. Supports multi-cluster setups. HPC_TOOLS=full lists the tools the default list leaves out.',
});

// ---- Guards: tag + ledger, hard caps, agent mode (lib/wrapper.mjs, lib/ledger.mjs, lib/policy.mjs) -------------------------
// HPC_AGENT_MODE=1: an agent gets fixed verbs only. Tools that run arbitrary commands are not registered at all; remote paths are
// confined to HPC_AGENT_ROOT and local paths to HPC_AGENT_LOCAL_ROOT (both fixed by the operator, not movable by the agent);
// cancel works only on jobs this tool submitted under HPC_TAG. HPC_LIMITS: hard caps checked before every sbatch.
const AGENT_MODE = /^(1|true|yes)$/i.test(process.env.HPC_AGENT_MODE || '');
const AGENT_ROOT = process.env.HPC_AGENT_ROOT || null;
const AGENT_LOCAL_ROOT = process.env.HPC_AGENT_LOCAL_ROOT || null;
const TAG = process.env.HPC_TAG || 'agent';
const ledger = new Ledger(process.env.HPC_LEDGER || join(homedir(), '.claude', 'slurm-mcp-ledger.jsonl'));
function guardConfigError(msg) { process.stderr.write(`[slurm-mcp-server] ERROR: ${msg}\n`); process.exit(1); }
if (!RE_TAG.test(TAG)) guardConfigError(`HPC_TAG "${TAG}" must match ${RE_TAG}`);
if (AGENT_MODE) {
  if (!AGENT_ROOT || !AGENT_ROOT.startsWith('/') || /[\s'"%]/.test(AGENT_ROOT)) guardConfigError('HPC_AGENT_MODE=1 needs HPC_AGENT_ROOT: the absolute remote directory agents may use (no spaces, quotes or %)');
  if (!AGENT_LOCAL_ROOT || !AGENT_LOCAL_ROOT.startsWith('/') || !existsSync(AGENT_LOCAL_ROOT)) guardConfigError('HPC_AGENT_MODE=1 needs HPC_AGENT_LOCAL_ROOT: an existing absolute local directory that sync_files and from_file may use');
}
let LIMITS_RAW = null;
const LIMITS = (() => {
  const r = loadLimits(process.env.HPC_LIMITS, { readFile: (p) => readFileSync(p, 'utf8') });
  if (!r.ok) guardConfigError(r.error);
  if (!r.limits) return null;
  LIMITS_RAW = r.limits;
  try { return Object.fromEntries(Object.entries(r.limits).map(([h, l]) => [h, normalizeLimits(l, { parseTime: parseSlurmTime, parseMem: memToMB })])); } catch (e) { guardConfigError(e.message); }
})();
if (LIMITS && !LIMITS['*']) {
  const missing = HPC_HOSTS.filter((h) => !LIMITS[h]);
  if (missing.length) guardConfigError(`HPC_LIMITS has no entry for ${missing.map((h) => `"${h}"`).join(', ')} and no "*" default: a host without limits would run uncapped. Add an entry or a "*" default.`);
}
const limitsFor = (host) => limitsForHost(LIMITS, host);
const capsLine = (host) => describeLimits(limitsForHost(LIMITS_RAW, host)) ?? (AGENT_MODE ? 'NONE: agent mode is running uncapped; set HPC_LIMITS' : null);
if (AGENT_MODE && !LIMITS && process.env.SLURM_MCP_NO_START !== '1') process.stderr.write('[slurm-mcp-server] WARNING: agent mode without HPC_LIMITS: nothing caps what an agent submits\n');
// In agent mode the work area is HPC_AGENT_ROOT unless the agent narrows it with workdir_set.
const effectiveWorkdir = () => loadWorkdir() ?? (AGENT_MODE ? AGENT_ROOT : null);
const refuseText = (text) => ({ content: [{ type: 'text', text }], isError: true });
// Likely wrong names agents use, mapped to the real parameter. Only offered when the real parameter exists on that tool.
const ARG_ALIASES = { time_limit: 'time', walltime: 'time', timelimit: 'time', memory: 'mem', gpu: 'gpus', num_gpus: 'gpus', n_gpus: 'gpus', cpus: 'cpus_per_task', cores: 'cpus_per_task',
  name: 'job_name', jobname: 'job_name', command: 'script', cmd: 'script', queue: 'partition', workdir: 'output_dir', gres: 'gpu_type', cluster_name: 'cluster' };
function unknownArgsText(tool, bad, valid) {
  const near = (k) => {
    const a = ARG_ALIASES[k.toLowerCase()];
    if (a && valid.includes(a)) return a;
    return valid.find(v => v.startsWith(k.toLowerCase()) || k.toLowerCase().startsWith(v)) || null;
  };
  const lines = bad.map(k => { const n = near(k); return n ? `  ${k}: did you mean "${n}"?` : `  ${k}: no such parameter`; });
  return `NOT RUN: ${tool} does not take: ${bad.join(', ')}. Nothing was done.\n${lines.join('\n')}\nValid parameters: ${valid.join(', ')}.`;
}

const agentRemoteErr = (p) => (AGENT_MODE ? (confinedPath(AGENT_ROOT, p).reason ?? null) : null);
const agentLocalErr = (p) => (AGENT_MODE ? (confinedLocal(AGENT_LOCAL_ROOT, p).reason ?? null) : null);

/** The user's active jobs in ONE squeue call (arrays expanded): id, state, cpus, gpus, comment. Throws when unreadable. */
async function activeRows() {
  const out = await sshExec(`squeue -u ${shq(SSH_USER)} -h -r -o '%i|%T|%C|%b|%D|%k'`, 15000);
  const rows = [];
  for (const l of out.split('\n')) {
    const f = l.split('|');
    if (f.length < 6 || !/^\d/.test(f[0])) continue;
    // squeue %b (gres) is PER NODE: a 4-node job with gpu:2 holds 8 GPUs.
    rows.push({ id: f[0].trim(), state: f[1].trim(), cpus: Number(f[2]) || 0, gpus: gresGpuCount(f[3]) * (Number(f[4]) || 1), comment: f.slice(5).join('|').trim() });
  }
  return rows;
}
const usageOf = (rows) => ({ jobs: rows.length, cpus: rows.reduce((a, r) => a + r.cpus, 0), gpus: rows.reduce((a, r) => a + r.gpus, 0) });
const findByRequest = (rows, requestId) => rows.find((r) => parseComment(r.comment)?.requestId === requestId) || null;
// One submit at a time per request id inside this process: parallel calls with the same id must not all reach sbatch.
const submitLocks = new Map();
async function withSubmitLock(key, fn) {
  const prev = submitLocks.get(key) || Promise.resolve();
  let release; const mine = new Promise((r) => { release = r; });
  const tail = prev.then(() => mine);
  submitLocks.set(key, tail);
  await prev;
  try { return await withProcessLock(join(homedir(), '.claude', 'slurm-mcp-locks'), key, fn); } finally { release(); if (submitLocks.get(key) === tail) submitLocks.delete(key); }
}
// With active-usage caps every submit on a host must see the previous one's job before it counts: one host-wide lock (also across
// processes sharing this HOME). Otherwise the lock is per request id, which is what retry safety needs.
function submitLockKey(rawArgs) {
  const lim = limitsFor(SSH_HOST);
  const caps = lim && (lim.max_active_jobs != null || lim.max_active_cpus != null || lim.max_active_gpus != null);
  return caps ? `${SSH_HOST}|caps` : `${SSH_HOST}|req|${rawArgs.request_id ?? JSON.stringify(rawArgs)}`;
}
async function agentOwnershipRefusal(what, jid) {
  if (!AGENT_MODE) return null;
  try { if (await ownsJob(jid)) return null; } catch (e) { return refuseText(`${what} refused: could not check that job ${jid} is yours (${briefSshError(e)}).`); }
  return refuseText(`${what} refused: job ${jid} was not submitted through this tool under the tag "${TAG}" (or the local ledger no longer has it: a finished job whose record was lost cannot be verified). Files inside the agent root can still be read with ssh_read_file.`);
}
// Physical path on the cluster (symlinks resolved). A symlink inside the agent root must not lead outside it.
async function remoteReal(p) {
  // The longest EXISTING ancestor is resolved (readlink -f); the not-yet-created rest is appended unchanged.
  const cmd = `# slm-realpath\np=${shq(p)}; rest=''; while [ ! -e "$p" ] && [ ! -L "$p" ] && [ "$p" != / ]; do rest="/$(basename -- "$p")$rest"; p=$(dirname -- "$p"); done; printf '%s%s\\n' "$(readlink -f -- "$p")" "$rest"`;
  const out = (await sshExec(cmd, 15000)).trim();
  if (!out.startsWith('/')) throw new Error(`cannot resolve ${p}`);
  return out;
}
const realRoots = new Map(); // per host: a cluster_switch must not reuse another host's resolved root
async function agentRemoteRealErr(p) {
  if (!AGENT_MODE) return null;
  const e = agentRemoteErr(p);
  if (e) return e;
  try {
    if (!realRoots.has(SSH_HOST)) realRoots.set(SSH_HOST, await remoteReal(AGENT_ROOT));
    const realRoot = realRoots.get(SSH_HOST);
    const r = await remoteReal(p);
    return confinedPath(realRoot, r).ok ? null : `agent mode: "${p}" resolves to ${r}, outside ${realRoot} (a symlink leads out of the root)`;
  } catch (err) { return `agent mode: could not resolve "${p}" on the cluster (${briefSshError(err)}); refusing`; }
}
/** Did this tool submit job `jid` under this tag? The ledger is a cache; the job --comment on the cluster is the authority. */
async function ownsJob(jid) {
  if (ledger.owns(SSH_HOST, jid, TAG)) return true;
  const out = await sshExec(`squeue -j ${baseJobId(jid)} -h -r -o '%k'`, 15000);
  return out.split('\n').some((c) => parseComment(c)?.tag === TAG);
}

// --- Auto-prepend SLURM notifications to all tool results (piggyback) ---
// IMPORTANT: All server.tool() calls MUST be after this monkey-patch
const SKIP_DRAIN_TOOLS = new Set(['slurm_watches']);
const _origTool = server.tool.bind(server);
// HPC_TOOLS=full lists every tool; the default (lean) leaves out the human-driven tmux login and rarely needed ones.
const FULL_TOOLS = String(process.env.HPC_TOOLS || '').toLowerCase() === 'full';
server.tool = function(...toolArgs) {
  const toolName = typeof toolArgs[0] === 'string' ? toolArgs[0] : '';
  if (AGENT_MODE && AGENT_DENIED_TOOLS.has(toolName)) return undefined; // not registered: not listed, not callable
  if (!FULL_TOOLS && LEAN_HIDDEN.has(toolName)) return undefined;
  // Unknown arguments are an error, never silently dropped: a mistyped name (time_limit for time) would otherwise submit with the defaults.
  // The SDK strips unknown keys of a plain shape, so the shape is kept here and the registered tool gets a strict object instead.
  let strictShape = null;
  for (let i = 1; i < toolArgs.length; i++) {
    const a = toolArgs[i];
    if (a && typeof a === 'object' && !Array.isArray(a) && Object.values(a).every(v => v && typeof v.parse === 'function')) { strictShape = a; break; }
  }
  const handlerIdx = toolArgs.findIndex(a => typeof a === 'function');
  if (handlerIdx >= 0) {
    if (TOOL_ANNOTATIONS[toolName]) toolArgs.splice(handlerIdx, 0, { ...TOOL_ANNOTATIONS[toolName] });
  }
  if (strictShape) {
    const validKeys = Object.keys(strictShape);
    const inner = toolArgs[toolArgs.findIndex(a => typeof a === 'function')];
    if (inner) toolArgs[toolArgs.findIndex(a => typeof a === 'function')] = async function(args, ...rest) {
      const bad = args && typeof args === 'object' ? Object.keys(args).filter(k => !validKeys.includes(k)) : [];
      if (bad.length) return refuseText(unknownArgsText(toolName, bad, validKeys));
      return inner.call(this, args, ...rest);
    };
  }
  const handlerIdx2 = toolArgs.findIndex(a => typeof a === 'function');
  if (handlerIdx2 >= 0 && !SKIP_DRAIN_TOOLS.has(toolName)) {
    const origHandler = toolArgs[handlerIdx2];
    toolArgs[handlerIdx2] = async function(...hArgs) {
      const result = await origHandler.apply(this, hArgs);
      // The tool already ran: a broken notification file must never turn its
      // result (e.g. a queued sbatch) into an error.
      let notif = '';
      try { notif = drainNotifications(); } catch (err) { logDebug(`drainNotifications failed: ${String(err?.message ?? err)}`); }
      if (notif) {
        if (!result) return { content: [{ type: 'text', text: notif.trim() }] };
        if (!result.content) result.content = [];
        if (result.content[0]?.type === 'text') {
          result.content[0].text = notif + result.content[0].text;
        } else {
          result.content.unshift({ type: 'text', text: notif.trim() });
        }
      }
      return result;
    };
  }
  const registered = _origTool(...toolArgs);
  if (strictShape && registered && registered.inputSchema) registered.inputSchema = z.object(strictShape).passthrough(); // unknown keys reach the check below, which names the valid ones
  return registered;
};

// --- SSH ---

// ---- State snapshot (lib/snapshot.mjs): one remote call, appended to every successful submit and on demand ----------
// HPC_SNAPSHOT_HOOKS: operator-defined site commands run inside the same call and shown verbatim (";;"-separated),
// e.g. "myquota;;myaccount". They come from the environment, never from the agent.
const SNAPSHOT_HOOKS = (process.env.HPC_SNAPSHOT_HOOKS || '').split(';;').map(s => s.trim()).filter(Boolean);
// A snapshot taken without a job id is reused for SNAPSHOT_TTL_MS: an agent that calls cluster_snapshot in a loop must not hammer the
// scheduler (shared systems ask users not to). A submit always takes a fresh one.
const SNAPSHOT_TTL_MS = Number(process.env.HPC_SNAPSHOT_TTL_MS) >= 0 && process.env.HPC_SNAPSHOT_TTL_MS !== undefined ? Number(process.env.HPC_SNAPSHOT_TTL_MS) : 15000;
let snapCache = { host: '', at: 0, text: '' };
async function snapshotText(jobId = null) {
  if (jobId == null && snapCache.host === SSH_HOST && Date.now() - snapCache.at < SNAPSHOT_TTL_MS) {
    return `${snapCache.text}\n(cached ${Math.round((Date.now() - snapCache.at) / 1000)} s ago; reused for ${Math.round(SNAPSHOT_TTL_MS / 1000)} s to spare the scheduler)`;
  }
  try {
    const out = await sshExec(buildSnapshotCommand({ userQ: shq(SSH_USER), jobId, hooks: SNAPSHOT_HOOKS }), 20000);
    const text = formatSnapshot(parseSnapshot(out), { host: SSH_HOST, user: SSH_USER, jobId, caps: capsLine(SSH_HOST) }).text;
    if (jobId == null) snapCache = { host: SSH_HOST, at: Date.now(), text };
    return text;
  } catch (e) {
    // Never fail a submit over its snapshot, and never hide that the snapshot is missing.
    return `=== state snapshot unavailable (${briefSshError(e)}) — check slurm_status ${jobId ?? ''} ===`.replace('  ', ' ');
  }
}

server.tool('ssh_status', 'Check if SSH connection to HPC is active', {}, async () => {
  const { state, output } = probeMaster(SSH_HOST);
  if (state === 'alive') {
    noteHostSuccess(SSH_HOST); // master is back: the poller need not wait out its backoff
    return { content: [{ type: 'text', text: `SSH active: ${output}` }] };
  }
  if (state === 'unconfigured') {
    return { content: [{ type: 'text', text: `ControlMaster not configured — direct BatchMode connections to ${SSH_HOST}; for MFA clusters configure ControlMaster (see README).` }] };
  }
  const why = REQUIRE_MASTER && /No ControlPath specified/i.test(output)
    ? ` (HPC_REQUIRE_MASTER=1 and no ControlPath is configured for ${SSH_HOST} — configure ControlMaster, see README)` : '';
  return { content: [{ type: 'text', text: `SSH not connected${why}. Run "ssh ${SSH_HOST}" in terminal to connect.` }] };
});

// === Command Guard: reject prohibited patterns ===
// Not a security boundary: it catches the quoting mistakes that break the
// single-quoted `bash --login -c '...'` transport, nothing more.
// `<<-EOF` (tab-stripping heredoc) is a heredoc too.
const HEREDOC_RE = /<<-?\s*['"]?\w+/;
const BLOCKED_PATTERNS = [
  { re: HEREDOC_RE, reason: 'heredoc is not allowed. Write a local file and upload it with sync_files' },
  // python, python3, python3.11 … with any flags before -c (python -u -c, -uc).
  { re: /\bpython[\d.]*(\s+-\w+)*\s+-\w*c\b/, reason: 'python -c is not allowed. Write a .py file, upload it with sync_files, then ssh_exec python script.py' },
  // Three or more lines (two newlines followed by more content); a single
  // trailing newline does not count as a line.
  { re: /\n[^]*\n[^]*\S/, reason: 'multi-line commands (more than 2 lines) are not allowed. Write a script, upload it with sync_files, then ssh_exec bash script.sh' },
  { re: /"/, reason: 'double quotes are not allowed (layers of shell escaping eat characters). Read the file with ssh_read_file and process it locally' },
  { re: /'/, reason: 'single quotes are not allowed (the command is wrapped in single quotes, so nesting breaks). Avoid echo concatenation; split into several simple commands' },
  { re: /^\s*grep\b/, reason: 'grep through ssh_exec is not allowed (quote and regex escaping break). Fetch the content with ssh_read_file or ssh_exec cat and grep locally' },
  { re: /^\s*awk\b/, reason: 'awk through ssh_exec is not allowed ($variables are expanded by the shell). Write a .py script and upload it with sync_files' },
  { re: /^\s*sed\s+-/, reason: 'sed through ssh_exec is not allowed (regex escaping problems). Use ssh_write_file or upload a script' },
];
// HPC_EXEC_MAX raises (or lowers) the length cap; the default 500 is what a command that embeds code usually exceeds. The persistent
// shell takes up to 100 000 bytes.
const MAX_CMD_LENGTH = (() => { const n = Number(process.env.HPC_EXEC_MAX); return Number.isInteger(n) && n >= 1 ? Math.min(n, 100_000) : 500; })();

// The pattern list guards the LEGACY transport only (HPC_SHELL=legacy), which wraps the command in `bash --login -c '...'`: there a quote,
// a heredoc or a third line breaks the command. The persistent shell frames every command in base64 (lib/remote-shell.mjs; test/remote-shell.test.mjs
// proves quotes, heredocs and newlines arrive unchanged), so only the length cap applies to it.
function guardCommand(cmd, mode = SHELL_MODE) {
  if (cmd.length > MAX_CMD_LENGTH) {
    return `BLOCKED: command length ${cmd.length} exceeds the ${MAX_CMD_LENGTH}-character limit. Write a script file, upload it with sync_files, then run it with ssh_exec${mode === 'persistent' ? ' (or raise the limit with HPC_EXEC_MAX, up to 100000)' : ''}`;
  }
  if (mode !== 'legacy') return null;
  for (const { re, reason } of BLOCKED_PATTERNS) {
    if (re.test(cmd)) return `BLOCKED: ${reason}`;
  }
  return null;
}

// === Output filter: compress trivial command output ===
const QUIET_RE = /^\s*(cd|pwd|mkdir|cp|mv|rm|rmdir|chmod|chown|ln|touch|source|export|module\s+load|module\s+unload|conda\s+activate)\b/;
const NAV_RE = /^\s*(ls|ll|la|ls\s+-[alh]|du|df|wc|file|stat|which|whoami|hostname|date|echo)\b/;

// Why the compound check: "cd /w && python run.py" starts with a quiet verb
// but its real output comes from the later command — never truncate those.
const COMPOUND_RE = /[;&|]/;

function compressOutput(cmd, out) {
  if (!out) return '(no output)';
  if (COMPOUND_RE.test(cmd)) return out;
  if (QUIET_RE.test(cmd)) {
    const first = out.split('\n')[0];
    return first ? `✓ ${first}` : '✓ done';
  }
  if (NAV_RE.test(cmd)) {
    const lines = out.split('\n');
    if (lines.length > 30) {
      return lines.slice(0, 30).join('\n') + `\n... (${lines.length - 30} more lines)`;
    }
  }
  return out;
}

server.tool('ssh_exec', 'Execute a command on HPC via SSH (runs on the login node: put heavy work in a job or a session)', {
  command: z.string().describe(`Shell command to run on HPC. Quotes, heredocs and several lines are fine in the default persistent shell (max ${MAX_CMD_LENGTH} chars, HPC_EXEC_MAX raises it). With HPC_SHELL=legacy: no quotes, heredoc, python -c or more than 2 lines.`),
  cwd: z.string().optional().describe('Absolute directory to run the command in (the command starts there; nothing carries over between calls)'),
  login: z.boolean().optional().default(false).describe('Run in a login shell (profile scripts, `module`, conda functions) via a separate ssh. Default false: the persistent shell, which keeps newlines and quotes intact and prints no login-profile noise. Needed only when the command uses `module` or other profile functions. In login mode the legacy rules apply: no quotes, heredoc, python -c or more than 2 lines.'),
  // Why min 1000: Node treats timeout 0 as "no timeout", and the ssh call is
  // synchronous — it would block the whole server indefinitely.
  timeout: z.number().int().min(1000).max(600000).optional().default(30000).describe('Timeout in ms (1000-600000, default 30000)'),
  verbose: z.boolean().optional().default(false).describe('Force full output (bypass noise filter)'),
}, async (args) => {
  // Hard block prohibited patterns
  const blocked = guardCommand(args.command, args.login ? 'legacy' : SHELL_MODE);
  if (blocked) return { content: [{ type: 'text', text: blocked }], isError: true };
  let command = args.command;
  if (args.cwd != null) {
    const cwdBad = !args.cwd.startsWith('/') ? 'cwd must be an absolute path'
      : /[\u0000-\u001f\u007f]/.test(args.cwd) ? 'cwd contains a control character'
      : ((SHELL_MODE === 'legacy' || args.login) && !/^[\w./@+:=,-]+$/.test(args.cwd)) ? 'in a login shell (login: true or HPC_SHELL=legacy) cwd may hold only letters, digits and _ . / @ + : = , -' : null;
    if (cwdBad) return refuseText(`ssh_exec rejected: ${cwdBad}.`);
    command = (SHELL_MODE === 'persistent' && !args.login) ? `cd -- ${shq(args.cwd)} || exit 1\n${args.command}` : `cd -- ${args.cwd} || exit 1; ${args.command}`;
  }
  try {
    const out = await sshExec(command, args.timeout, { login: args.login }); // default: the persistent shell; login: true is the separate login-shell ssh
    // A manual call just proved the cluster reachable: end the poller's
    // backoff for it (up to 10 min) so watches resume on the next cycle.
    noteHostSuccess(SSH_HOST);
    const text = args.verbose ? (out || '(no output)') : compressOutput(args.command, out);
    return { content: [{ type: 'text', text }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `SSH exec failed: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('ssh_write_file', 'Write content to a file on HPC. Use this instead of ssh_exec with cat/heredoc.', {
  path: z.string().describe('Absolute file path on HPC'),
  content: z.string().optional().describe('File content to write (omit if using from_file)'),
  from_file: z.string().optional().describe('Local file path to read content from (avoids displaying large content in UI)'),
  append: z.boolean().optional().default(false).describe('Append instead of overwrite'),
}, async (args) => {
  { const _e = (await agentRemoteRealErr(args.path)) || (args.from_file ? agentLocalErr(args.from_file) : null); if (_e) return refuseText(_e); }
  try {
    // Resolve content: from_file takes priority, then content
    let fileContent;
    let source;
    if (args.from_file) {
      const raw = readFileSync(args.from_file);
      try { fileContent = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(raw); } catch {
        return { content: [{ type: 'text', text: `Write failed: ${args.from_file} is not valid UTF-8 text, and writing it would corrupt it. Use sync_files to upload binary files.` }], isError: true };
      }
      source = `(from ${args.from_file})`;
    } else if (args.content !== undefined) { // "" is valid: writes an empty file
      fileContent = args.content;
      source = '';
    } else {
      return { content: [{ type: 'text', text: 'Write failed: provide either content or from_file' }], isError: true };
    }
    const op = args.append ? '>>' : '>';
    if (SHELL_MODE === 'persistent') {
      if (Buffer.byteLength(fileContent) > 20_000_000) return { content: [{ type: 'text', text: 'Write failed: content over 20 MB; use sync_files' }], isError: true };
      await shellFor(SSH_HOST).exec(`cat ${op} ${shq(args.path)}`, { timeoutMs: 30000, input: fileContent });
      return { content: [{ type: 'text', text: `Written ${Buffer.byteLength(fileContent, 'utf8')} bytes → ${args.path} ${source}`.trim() }] };
    }
    // Same fail-fast as sshExec: a dead master means any connect attempt is a
    // doomed Duo-less auth against the bastion.
    const mode = probeMaster(SSH_HOST).state;
    if (mode === 'dead') {
      return { content: [{ type: 'text', text: `Write failed: ${masterDeadMessage(SSH_HOST)}` }], isError: true };
    }
    // Use stdin pipe to avoid shell escaping issues with file content
    const escaped = args.path.replace(/'/g, "'\"'\"'");
    withBusyHeartbeat(30000, () => execFileSync('ssh', [...sshBaseArgs(mode, SSH_HOST), SSH_HOST, `cat ${op} '${escaped}'`], {
      input: fileContent,
      timeout: 30000,
      stdio: ['pipe', 'pipe', 'pipe'],
    }));
    const bytes = Buffer.byteLength(fileContent, 'utf8');
    return { content: [{ type: 'text', text: `Written ${bytes} bytes → ${args.path} ${source}`.trim() }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Write failed: ${String(e?.message ?? e).replace(/ControlPath=\S+/g, 'ControlPath=…')}` }], isError: true };
  }
});

// The stamp (mtime:size) of each file this server last read, for ssh_edit_file's "has it changed since you read it" check.
const readStamps = new Map();
const stampKey = (path) => `${SSH_HOST}:${path}`;

server.tool('ssh_read_file', 'Read a file from HPC. Use this instead of ssh_exec with cat. offset/limit read a window of lines (offset is the first line, from 1); head/tail read the first/last N lines. ssh_edit_file needs a read first.', {
  path: z.string().describe('Absolute file path on HPC'),
  tail: z.number().optional().describe('Only read last N lines'),
  head: z.number().optional().describe('Only read first N lines'),
  offset: z.number().int().min(1).optional().describe('First line to read (1-based); with limit, a window of lines'),
  limit: z.number().int().min(1).optional().describe('Number of lines to read, from offset (default: from line 1)'),
}, async (args) => {
  { const _e = await agentRemoteRealErr(args.path); if (_e) return refuseText(_e); }
  if ((args.offset != null || args.limit != null) && (args.head || args.tail)) return refuseText('ssh_read_file: use offset/limit, or head, or tail; not both.');
  if (args.head && args.tail) return refuseText('ssh_read_file: use head or tail, not both.');
  try {
    const raw = await sshExec(readCommand(args), 15000);
    const { stamp, text } = splitRead(raw);
    if (stamp) readStamps.set(stampKey(args.path), stamp);
    return { content: [{ type: 'text', text: text || '(empty file)' }] };
  } catch (e) {
    if (e?.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' || /maxBuffer/.test(String(e?.message))) return { content: [{ type: 'text', text: 'Read failed: the output is over 5 MB. Read part of it with offset/limit, tail or head.' }], isError: true };
    return { content: [{ type: 'text', text: `Read failed: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('ssh_edit_file', 'Replace ONE exact string in a text file on HPC, like an Edit tool. Read the file with ssh_read_file first; the edit is refused if the file changed since that read, if old_string is not found, or if it occurs more than once (add surrounding lines). The file is replaced atomically. Needs the persistent shell (the default).', {
  path: z.string().describe('Absolute file path on HPC'),
  old_string: z.string().describe('The exact text to replace (must occur exactly once)'),
  new_string: z.string().describe('The replacement text'),
}, async (args) => {
  { const _e = await agentRemoteRealErr(args.path); if (_e) return refuseText(_e); }
  if (SHELL_MODE !== 'persistent') return refuseText('ssh_edit_file needs the persistent shell (HPC_SHELL=persistent, the default).');
  if (!args.path.startsWith('/')) return refuseText('Edit refused: the path must be absolute.');
  try {
    const r = await editFile(shellFor(SSH_HOST), { path: args.path, oldString: args.old_string, newString: args.new_string, stamp: readStamps.get(stampKey(args.path)) ?? null });
    if (!r.ok) return refuseText(r.text);
    if (r.stamp) readStamps.set(stampKey(args.path), r.stamp); else readStamps.delete(stampKey(args.path));
    return { content: [{ type: 'text', text: r.text }] };
  } catch (e) {
    return refuseText(`Edit failed: ${briefSshError(e)}`);
  }
});

// --- Workdir Guard ---

server.tool('workdir_set', 'Set HPC working directory for this window (used by slurm_submit guard)', {
  path: z.string().describe('Absolute path on HPC (e.g. /home/user/project)'),
}, async (args) => {
  { const _e = await agentRemoteRealErr(args.path); if (_e) return refuseText(_e); }
  if (!args.path.startsWith('/')) {
    return { content: [{ type: 'text', text: `Error: the path must be absolute, got: ${args.path}` }], isError: true };
  }
  // Why: the workdir is interpolated into the generated job script (cd and
  // mkdir targets), so reject shell metacharacters / quotes / whitespace here.
  // "%" is rejected too: the workdir becomes part of #SBATCH --output, where
  // sbatch expands %j/%A/..., while mkdir creates the literal name.
  const wdErr = validatePath(args.path, 'path') || (/['"\s]/.test(args.path) ? 'path contains quotes or whitespace' : null) ||
    (args.path.includes('%') ? 'path must not contain "%" (sbatch expands it in --output, mkdir does not)' : null);
  if (wdErr) return { content: [{ type: 'text', text: `Error: ${wdErr}` }], isError: true };
  saveWorkdir(args.path);
  return { content: [{ type: 'text', text: `✓ Working directory set\n  window: ${windowTty}\n  cluster: ${SSH_HOST}\n  path: ${args.path}` }] };
});

server.tool('workdir_get', 'Get HPC working directory for this window', {}, async () => {
  const wd = loadWorkdir();
  if (!wd) {
    return { content: [{ type: 'text', text: `Window ${windowTty} has no working directory set on cluster ${SSH_HOST}. Set one with workdir_set.` }] };
  }
  return { content: [{ type: 'text', text: `window: ${windowTty}\ncluster: ${SSH_HOST}\nworking directory: ${wd}` }] };
});

// --- Job Templates ---
const TEMPLATES_FILE = join(homedir(), '.claude', 'slurm-templates.json');

function loadTemplates() {
  return readJsonOrQuarantine(TEMPLATES_FILE, {}, d => d && typeof d === 'object' && !Array.isArray(d));
}
function saveTemplates(t) {
  atomicWriteJson(TEMPLATES_FILE, t);
}

server.tool('template_save', 'Save a reusable SLURM job template', {
  name: z.string().describe('Template name (e.g. "gpu-a100", "cpu-quick")'),
  partition: z.string().optional().describe('Default partition'),
  gpus: z.number().optional().describe('Default GPUs per task'),
  mem: z.string().optional().describe('Default memory, e.g. 8G'),
  time: z.string().optional().describe('Default time limit, e.g. 02:00:00'),
  cpus_per_task: z.number().optional().describe('Default CPUs per task'),
  preamble: z.string().optional().describe('Extra shell lines injected after HPC_PREAMBLE and before cd/the main script when this template is used'),
}, async (args) => {
  if (!/^[A-Za-z0-9_.-]{1,40}$/.test(args.name) || ['__proto__', 'constructor', 'prototype'].includes(args.name)) return refuseText('Template name must match [A-Za-z0-9_.-]{1,40} and not be a reserved word');
  const { name, ...config } = args;
  // Remove undefined values
  Object.keys(config).forEach(k => config[k] === undefined && delete config[k]);
  withFileLock(TEMPLATES_FILE, () => {
    const templates = loadTemplates();
    templates[name] = config;
    saveTemplates(templates);
  });
  return { content: [{ type: 'text', text: `Template "${name}" saved: ${JSON.stringify(config)}` }] };
});

server.tool('template_list', 'List saved SLURM job templates', {}, async () => {
  const templates = loadTemplates();
  const names = Object.keys(templates);
  if (!names.length) return { content: [{ type: 'text', text: 'No templates saved. Use template_save to create one.' }] };
  const lines = names.map(n => `  ${n}: ${JSON.stringify(templates[n])}`);
  return { content: [{ type: 'text', text: `Saved templates:\n${lines.join('\n')}` }] };
});

// --- SLURM ---

// Validate SLURM job ID: plain "12345", a heterogeneous job component
// "12345+1" (same shapes the poller parses), one array task "12345_3", or a
// task range "12345_[1-5]" / "12345_[1,3,5-7]" (scancel/squeue/sacct accept all).
// Callers must single-quote the id in shell commands: [..] is a bash glob.
const VALID_JOB_ID = /^\d+(\+\d+)?(_(\d+|\[\d+(-\d+)?(,\d+(-\d+)?)*\]))?$/;
function validateJobId(id) {
  if (!VALID_JOB_ID.test(id)) throw new Error(`Invalid job ID: ${id} (e.g. "12345", "12345+1", "12345_3" or "12345_[1-5]")`);
  return id;
}

server.tool('slurm_status', 'Check SLURM job status (squeue + sacct). For array jobs pass the base id "12345" to see all tasks, or "12345_3" for one task.', {
  job_id: z.string().optional().describe('Job ID: "12345", hetjob component "12345+1", array task "12345_3", or task range "12345_[1-5]". Omit for all your jobs.'),
}, async (args) => {
  if (AGENT_MODE && args.job_id) { const _r = await agentOwnershipRefusal('slurm_status', baseJobId(args.job_id)); if (_r) return _r; }
  try {
    if (args.job_id) {
      const jid = validateJobId(args.job_id);
      // Why independent: squeue errors out for jobs that already left the
      // queue ("Invalid job id specified"), which used to hide the sacct
      // history — exactly the case where it matters. Error only if both fail.
      // Quoted: "12345_[1-5]" would otherwise be a bash glob.
      // A failure shows the remote stderr only: the raw exec error starts
      // with the whole ssh command line (ControlPath and all), which buried
      // the one useful line ("slurm_load_jobs error: Invalid job id specified").
      const run = async (cmd) => {
        try { return { ok: true, text: await sshExec(cmd, 15000) }; } catch (e) { return { ok: false, text: briefSshError(e) }; }
      };
      const squeue = await run(`squeue -j '${jid}'`);
      const sacct = await run(`sacct -j '${jid}'`);
      const squeueFailure = /invalid job id/i.test(squeue.text)
        ? `(squeue: ${squeue.text} — job left the queue; sacct below)`
        : `(squeue failed: ${squeue.text})`;
      const text = [
        '=== squeue ===',
        squeue.ok ? (squeue.text || '(no output)') : squeueFailure,
        '',
        '=== sacct ===',
        sacct.ok ? (sacct.text || '(no output)') : `(sacct failed: ${sacct.text})`,
      ].join('\n');
      const leftQueue = !squeue.ok && /invalid job id/i.test(squeue.text) ? `\n\nThe job is no longer in the queue: call job_result ${jid} for the verdict.` : '';
      if (!squeue.ok && !sacct.ok) return { content: [{ type: 'text', text: `Error: ${text}${leftQueue}` }], isError: true };
      return { content: [{ type: 'text', text: text + leftQueue }] };
    }
    const out = await sshExec(`squeue -u ${shq(SSH_USER)}`, 15000);
    return { content: [{ type: 'text', text: out || '(no jobs)' }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// --- Resource Check (MUST call before any sbatch) ---

// Short reason for a failed sshExec: the remote stderr if there is one (the
// first message line is "Command failed: ssh ... <whole command>").
function firstLine(err) {
  const msg = String(err?.message ?? err);
  const stderr = msg.match(/STDERR: (.*)/)?.[1]?.trim();
  if (stderr) return stderr;
  return msg.split('\n').find(l => l.trim())?.trim() || 'unknown error';
}

// Like firstLine, but never echoes the "Command failed: ssh <options> ..."
// line (it carries the local ControlPath and the whole remote command).
function briefSshError(err) {
  const line = firstLine(err);
  if (!/^Command failed: /.test(line)) return line;
  const rest = String(err?.message ?? err).split('\n').slice(1).map(l => l.trim())
    .find(l => l && !/^Command failed: /.test(l));
  return rest || `remote command failed${err?.status != null ? ` (exit ${err.status})` : ''}`;
}

// Returns { status: 'ok' | 'empty' | 'error', text, reason }.
// Why two queries: MaxRSS lives only on the step rows (.batch/.extern), the
// allocation row has it empty (verified on SMU SuperPOD). The old single
// `grep COMPLETED | grep -iF name` dropped every step row (they are named
// "batch"/"extern"), so resource_check never saw memory. Step 1 finds the
// recent COMPLETED jobs whose name contains the pattern (case-insensitive, as
// before); step 2 fetches all their rows including steps. Filtering is done
// here, not with a remote `| grep`, so a failing sacct is an error, not "no data".
// sacct -S start date "YYYY-MM-DD", `days` before `now` (local calendar).
// Why computed here: `$(date -d '7 days ago')` is GNU-only and fails on
// BSD/macOS-flavoured login nodes (or wherever `date` is not coreutils).
function sacctSinceDate(days, now = Date.now()) {
  const d = new Date(now - Math.max(0, Number(days) || 0) * 86400_000);
  const pad = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

async function queryResourceHistory(jobNamePattern, limit = 5) {
  const safe = String(jobNamePattern).replace(/[^a-zA-Z0-9._-]/g, '');
  if (!safe) return { status: 'empty', text: '' };
  let ids;
  try {
    const list = await sshExec(
      `sacct -u ${shq(SSH_USER)} -X -S ${sacctSinceDate(7)} -o JobID,JobName%-64,State -P -n`,
      15000
    );
    const needle = safe.toLowerCase();
    ids = list.split('\n')
      .map(l => l.split('|').map(s => s.trim()))
      .filter(([id, name, state]) => /^\d+(\+\d+)?(_\d+)?$/.test(id || '') && baseState(state) === 'COMPLETED' &&
        String(name || '').toLowerCase().includes(needle))
      .map(([id]) => id)
      .slice(-limit);
  } catch (err) {
    return { status: 'error', text: '', reason: firstLine(err) };
  }
  if (!ids.length) return { status: 'empty', text: '' };
  try {
    const text = await sshExec(`sacct -j ${ids.join(',')} -o JobID%-20,JobName%-20,Elapsed,MaxRSS,ReqMem,State -P -n`, 15000, { maxBuffer: SACCT_MAX_BUFFER });
    return text.trim() ? { status: 'ok', text } : { status: 'empty', text: '' };
  } catch (err) {
    return { status: 'error', text: '', reason: (err?.code === 'ENOBUFS' ? describeExecError(err, SACCT_MAX_BUFFER) : firstLine(err)) };
  }
}

/** Parse SLURM elapsed time: D-HH:MM:SS, HH:MM:SS, or MM:SS → seconds */
function parseElapsed(s) {
  if (!s) return 0;
  const dayMatch = s.match(/^(\d+)-(\d+):(\d+):(\d+)$/);
  if (dayMatch) return parseInt(dayMatch[1]) * 86400 + parseInt(dayMatch[2]) * 3600 + parseInt(dayMatch[3]) * 60 + parseInt(dayMatch[4]);
  const parts = s.split(':').map(Number);
  if (parts.length === 3) return (parts[0] || 0) * 3600 + (parts[1] || 0) * 60 + (parts[2] || 0);
  if (parts.length === 2) return (parts[0] || 0) * 60 + (parts[1] || 0);
  return 0;
}

/**
 * Memory string → MB. Accepts K/M/G/T/P suffixes (optional "B"/"iB"), decimals
 * ("1.50G") and the old ReqMem per-node/per-cpu suffix ("4Gn", "500Mc").
 * `bareUnit` is the unit of a suffix-less number. For sacct values (MaxRSS,
 * the default) it is KB: sacct reports memory in KB-based units and normally
 * prints a suffix ("1201368K"); a bare number is rare (e.g. "0", or some
 * --noconvert setups) and KB is the conservative reading — assuming bytes
 * would under-state the peak 1024×, and the recommendation derived from it
 * would OOM. A --mem request without suffix is MB (pass 'M').
 * Returns null if unparsable.
 */
function parseMemToMB(str, bareUnit = 'K') {
  const m = String(str ?? '').trim().match(/^(\d+(?:\.\d+)?)(?:([KMGTP])(?:i?B)?)?([nc])?$/i);
  if (!m) return null;
  const mult = { B: 1 / (1024 * 1024), K: 1 / 1024, M: 1, G: 1024, T: 1024 ** 2, P: 1024 ** 3 }[(m[2] || bareUnit).toUpperCase()];
  return parseFloat(m[1]) * mult;
}

/**
 * sacct rows "JobID|JobName|Elapsed|MaxRSS|ReqMem|State" → per-job peaks.
 * Rows are grouped by job (array task = its own job, steps fold into it); a
 * job counts when its allocation row is COMPLETED (or, without an allocation
 * row, any of its rows), and its MaxRSS is the maximum over all its steps.
 */
function parseResourceHistory(sacctOutput) {
  if (!sacctOutput) return null;
  const jobs = new Map();
  for (const line of sacctOutput.split('\n')) {
    const parts = line.split('|').map(s => s.trim());
    const id = parts[0];
    if (!id || !parseSacctJobId(id)) continue;
    const key = id.split('.')[0];
    const isStep = id.includes('.');
    if (!jobs.has(key)) jobs.set(key, { mainState: null, anyCompleted: false, rssMB: 0, rssSeen: false, secs: 0 });
    const j = jobs.get(key);
    const state = baseState(parts[5]);
    if (!isStep) j.mainState = state;
    if (state === 'COMPLETED') j.anyCompleted = true;
    const rss = parseMemToMB(parts[3]);
    if (rss != null) { j.rssMB = Math.max(j.rssMB, rss); j.rssSeen = true; }
    j.secs = Math.max(j.secs, parseElapsed(parts[2] || ''));
  }
  const done = [...jobs.values()].filter(j => (j.mainState ? j.mainState === 'COMPLETED' : j.anyCompleted));
  if (!done.length) return null;
  // maxMemGB null = no job had a MaxRSS value at all (accounting without
  // memory gathering): "no data", never a 0G peak.
  const measured = done.filter(j => j.rssSeen);
  return {
    maxMemGB: measured.length ? Math.max(...measured.map(j => j.rssMB)) / 1024 : null,
    maxTimeSec: Math.max(...done.map(j => j.secs)),
    count: done.length,
  };
}

function formatRecommendation(hist) {
  if (!hist) return '';
  const recTimeSec = Math.max(hist.maxTimeSec * 4, 300); // x4 margin, minimum 5 min
  const recH = Math.floor(recTimeSec / 3600);
  const recM = Math.floor((recTimeSec % 3600) / 60);
  const recTime = `${String(recH).padStart(2, '0')}:${String(recM).padStart(2, '0')}:00`;
  const timeText = `${Math.floor(hist.maxTimeSec/60)}m${hist.maxTimeSec%60}s time`;
  if (hist.maxMemGB == null) {
    return `\n📊 Resource baseline (${hist.count} recent jobs):\n` +
      `  Actual peak: memory: no measurement available (no MaxRSS in sacct), ${timeText}\n` +
      `  Recommended: --time=${recTime} (×4 time)\n`;
  }
  const recMem = Math.max(Math.ceil(hist.maxMemGB * 3), 2); // x3 margin, minimum 2G
  return `\n📊 Resource baseline (${hist.count} recent jobs):\n` +
    `  Actual peak: ${hist.maxMemGB.toFixed(1)}G mem, ${timeText}\n` +
    `  Recommended: --mem=${recMem}G --time=${recTime} (×3 mem, ×4 time)\n`;
}

function checkResourceWaste(requestedMem, requestedTime, hist) {
  if (!hist || !hist.maxMemGB) return ''; // 0 or null (no measurement)
  const reqMemGB = memToMB(requestedMem) / 1024;
  // Why parseSlurmTime: "1-00:00:00" or "90" used to produce NaN here.
  const reqTimeSec = parseSlurmTime(requestedTime) ?? 0;
  const memRatio = reqMemGB / Math.max(hist.maxMemGB, 0.1);
  const timeRatio = reqTimeSec / Math.max(hist.maxTimeSec, 1);
  const warnings = [];
  if (memRatio > 10) warnings.push(`⚠️ Memory ${+reqMemGB.toFixed(1)}G is ${memRatio.toFixed(0)}x actual usage (${hist.maxMemGB.toFixed(1)}G)`);
  if (timeRatio > 10) warnings.push(`⚠️ Time ${requestedTime} is ${timeRatio.toFixed(0)}x actual usage (${Math.floor(hist.maxTimeSec/60)}min)`);
  return warnings.length ? '\n' + warnings.join('\n') : '';
}

// Returns { status: 'disabled' | 'ok' | 'empty' | 'error', text, reason }.
// grep exits 1 on "no match" (→ empty) and 2 on a real error such as a
// missing file (→ error, with grep's stderr as the reason).
async function queryResourceLog(pattern) {
  if (!RESOURCE_LOG_PATH) return { status: 'disabled', text: '' };
  const safe = String(pattern).replace(/[^a-zA-Z0-9._-]/g, '');
  if (!safe) return { status: 'empty', text: '' };
  try {
    const text = await sshExec(`grep -iF -e ${safe} ${RESOURCE_LOG_PATH}; test $? -le 1`, 10000);
    return text.trim() ? { status: 'ok', text } : { status: 'empty', text: '' };
  } catch (err) {
    return { status: 'error', text: '', reason: firstLine(err) };
  }
}

server.tool('resource_check', 'Look up the resource usage of past jobs by job name (slurm_submit already does this and prints a recommendation; call this to look without submitting)', {
  job_name: z.string().describe('Job name pattern to search (case-insensitive substring of recent COMPLETED job names)'),
}, async (args) => {
  try {
    const sections = [];

    // Source 1: sacct (SLURM accounting)
    const sacct = await queryResourceHistory(args.job_name);
    const hist = sacct.status === 'ok' ? parseResourceHistory(sacct.text) : null;

    // Source 2: external resource log (optional, set HPC_RESOURCE_LOG env var)
    const log = await queryResourceLog(args.job_name);

    // "Run a benchmark" only when both sources answered and found nothing —
    // an ssh/sacct failure is reported as such, not as missing history.
    if (sacct.status === 'empty' && (log.status === 'empty' || log.status === 'disabled')) {
      return { content: [{ type: 'text', text: `No resource data for "${args.job_name}". Submit the job once and let it finish: the history fills from finished jobs.` }] };
    }

    if (sacct.status === 'ok') sections.push(`=== SLURM sacct (last 7 days) ===\n${sacct.text}`);
    else if (sacct.status === 'error') sections.push(`⚠️ resource history unavailable: ${sacct.reason}`);
    if (log.status === 'ok') sections.push(`=== External resource log ===\n${log.text}`);
    else if (log.status === 'error') sections.push(`⚠️ resource log unavailable: ${log.reason}`);
    if (hist) sections.push(formatRecommendation(hist));

    return { content: [{ type: 'text', text: sections.join('\n\n') }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// --- Partition limit awareness ---
// Why: small debug partitions often carry a per-user QoS cap (e.g. SMU short:
// MaxJobsPU=1). Array tasks submitted there silently run one at a time, and
// requests above MaxTRESPU are rejected outright under DenyOnLimit. The model
// cannot know this from `sinfo`, so we surface the caps as submit-time hints.
const partitionLimitsCache = new Map(); // `${host}|${partition}` → limits

/** "256G" / "4096" (MB default) / "1T" → MB; null if unparsable. */
function memToMB(mem) {
  return parseMemToMB(mem, 'M');
}

function parseTres(str) {
  const out = {};
  for (const kv of String(str || '').split(',')) {
    const i = kv.indexOf('=');
    if (i > 0) out[kv.slice(0, i)] = kv.slice(i + 1);
  }
  return out;
}

// Fetches every partition + the QoS they reference in two ssh round-trips and
// caches the result for the lifetime of this process (limits rarely change).
// `scontrol show partition -o` lines → partition records (limits filled in
// later). The QoS key is matched case-insensitively: some Slurm versions
// print "QOS=" instead of "QoS=" ("AllowQos=" never matches: no word boundary).
function parsePartitionLines(text) {
  const found = [];
  for (const line of String(text || '').split('\n')) {
    const name = line.match(/\bPartitionName=(\S+)/)?.[1];
    if (!name) continue;
    const maxTime = line.match(/\bMaxTime=(\S+)/)?.[1] || null;
    const qosRaw = line.match(/\bQoS=(\S+)/i)?.[1] || null;
    found.push({
      partition: name,
      maxTime,
      maxTimeSec: parseSlurmTime(maxTime), // UNLIMITED → null
      qos: qosRaw && qosRaw !== 'N/A' && /^[\w.-]+$/.test(qosRaw) ? qosRaw : null,
      maxJobsPU: null, maxSubmitPU: null, maxTRESPU: null, tres: {},
    });
  }
  return found;
}

async function loadPartitionLimitsForHost() {
  const found = parsePartitionLines(await sshExec('scontrol show partition -o', 15000));
  const qosNames = [...new Set(found.map(p => p.qos).filter(Boolean))];
  // Why a separate try: sacctmgr can fail (slurmdbd down, restricted to
  // admins) while scontrol worked — keep the partition MaxTime we already have.
  let q = null;
  if (qosNames.length) {
    try {
      q = await sshExec(`sacctmgr show qos where name=${qosNames.join(',')} -P -n format=Name,MaxJobsPU,MaxSubmitPU,MaxTRESPU,MaxWall`, 15000);
    } catch (err) {
      logDebug(`sacctmgr QoS query failed: ${String(err?.message ?? err)}`);
      for (const p of found) p.qosUnavailable = true;
    }
  }
  if (q != null) {
    const byName = new Map();
    for (const line of q.split('\n')) {
      const [name, jobs, submit, tres, wall] = line.split('|').map(x => (x ?? '').trim());
      if (name) byName.set(name, { jobs, submit, tres, wall });
    }
    for (const p of found) {
      const r = p.qos && byName.get(p.qos);
      if (!r) continue;
      p.maxJobsPU = r.jobs ? parseInt(r.jobs, 10) : null;
      p.maxSubmitPU = r.submit ? parseInt(r.submit, 10) : null;
      p.maxTRESPU = r.tres || null;
      p.tres = parseTres(r.tres);
      const wallSec = parseSlurmTime(r.wall);
      if (wallSec != null && (p.maxTimeSec == null || wallSec < p.maxTimeSec)) {
        p.maxTimeSec = wallSec; p.maxTime = r.wall;
      }
    }
  }
  for (const p of found) partitionLimitsCache.set(`${SSH_HOST}|${p.partition}`, p);
  return found;
}

/** Limits for one partition on the active host, or null on any failure. */
async function getPartitionLimits(partition) {
  const key = `${SSH_HOST}|${partition}`;
  if (partitionLimitsCache.has(key)) return partitionLimitsCache.get(key);
  try {
    await loadPartitionLimitsForHost();
  } catch (err) {
    // Never block a submission on a limits lookup; failures are not cached.
    logDebug(`getPartitionLimits(${partition}) failed: ${String(err?.message ?? err)}`);
    return null;
  }
  return partitionLimitsCache.get(key) || null;
}

// Hints only — never blocks the submission (the scheduler is the authority).
async function partitionLimitHints(args, timeSec) {
  const lim = await getPartitionLimits(args.partition);
  if (!lim) return '';
  const hints = [];
  if (lim.maxJobsPU != null && lim.maxJobsPU <= 2) {
    let busy = !!args.array;
    if (!busy) {
      try {
        busy = parseInt(await sshExec(`squeue -u ${shq(SSH_USER)} -p ${args.partition} -h | wc -l`, 10000), 10) > 0;
      } catch { /* unknown — stay quiet */ }
    }
    if (busy) {
      hints.push(`⚠️ Partition ${args.partition} allows ${lim.maxJobsPU} concurrent job(s) per user; array tasks / additional jobs will serialize — for parallel chunks use a partition without a per-user cap (e.g. batch).`);
    }
  }
  const gpuCap = lim.tres['gres/gpu'] != null ? parseInt(lim.tres['gres/gpu'], 10) : null;
  if (gpuCap != null && args.gpus > gpuCap) {
    hints.push(`⚠️ gpus=${args.gpus} exceeds per-user cap gres/gpu=${gpuCap} on ${args.partition}; DenyOnLimit will reject.`);
  }
  const memCapMB = lim.tres.mem != null ? memToMB(lim.tres.mem) : null;
  const memMB = memToMB(args.mem);
  if (memCapMB != null && memMB != null && memMB > memCapMB) {
    hints.push(`⚠️ mem=${args.mem} exceeds per-user cap mem=${lim.tres.mem} on ${args.partition}; DenyOnLimit will reject.`);
  }
  if (lim.maxTimeSec != null && timeSec != null && timeSec > lim.maxTimeSec) {
    hints.push(`⚠️ time=${args.time} exceeds ${args.partition} MaxTime=${lim.maxTime}; the job will be rejected or never start.`);
  }
  return hints.length ? '\n' + hints.join('\n') : '';
}

// Input whitelists for slurm_submit. Every value lands in an #SBATCH header or
// shell line of a generated script, so anything outside these shapes is
// rejected rather than escaped.
const RE_JOB_NAME = /^[\w.-]{1,64}$/;
const RE_MODULE = /^(?!-)[\w.+\/-]{1,64}$/;
const RE_CONDA_ENV = /^(?!-)[\w.+\/-]{1,200}$/;
const RE_SLURM_NAME = /^(?!-)[\w.-]{1,64}$/;
const RE_CONSTRAINT = /^[\w.&|()\[\]*:-]{1,128}$/;
// RE_PARTITION is defined next to SLURM_DEFAULT_PARTITION (same whitelist).
const RE_MEM = /^\d+[KMGT]?$/;
// Ranges may carry a step ("1-10:2"), as sbatch accepts.
const RE_ARRAY = /^\d+(-\d+(:\d+)?)?(,\d+(-\d+(:\d+)?)?)*(%\d+)?$/;
// after* types need at least one job id; singleton takes none.
const DEP_ITEM = '((after|afterok|afternotok|afterany|aftercorr)(:\\d+(_\\d+)?)+|singleton)';
const RE_DEPENDENCY = new RegExp(`^${DEP_ITEM}(,${DEP_ITEM})*$`);

function validateSubmitArgs(args) {
  const errs = [];
  if (!RE_JOB_NAME.test(String(args.job_name))) errs.push(`job_name "${args.job_name}" must match ${RE_JOB_NAME} (letters, digits, _ . -, ≤64 chars)`);
  if (!RE_PARTITION.test(String(args.partition))) errs.push(`partition "${args.partition}" must match ${RE_PARTITION}`);
  if (!RE_MEM.test(String(args.mem))) errs.push(`mem "${args.mem}" must look like 4G / 512M / 4096`);
  // Whitespace is rejected (the handler trims first): the checked string must
  // be exactly the one written into #SBATCH --time.
  if (typeof args.time !== 'string' || args.time !== args.time.trim() || parseSlurmTime(args.time) == null) errs.push(`time "${args.time}" is not a SLURM time (M, M:S, H:M:S, D-H, D-H:M, D-H:M:S)`);
  if (args.array != null && !RE_ARRAY.test(String(args.array))) errs.push(`array "${args.array}" must look like 1-10, 1,3,5-7, 1-10:2 or 1-100%5`);
  if (args.dependency != null && !RE_DEPENDENCY.test(String(args.dependency))) errs.push(`dependency "${args.dependency}" must look like afterok:12345, afterany:12345_1,afterok:67890 or singleton`);
  if (!Number.isInteger(args.gpus) || args.gpus < 0) errs.push(`gpus must be a non-negative integer`);
  if (args.account != null && !RE_SLURM_NAME.test(String(args.account))) errs.push(`account "${args.account}" must match ${RE_SLURM_NAME}`);
  if (args.qos != null && !RE_SLURM_NAME.test(String(args.qos))) errs.push(`qos "${args.qos}" must match ${RE_SLURM_NAME}`);
  if (args.gpu_type != null && !RE_SLURM_NAME.test(String(args.gpu_type))) errs.push(`gpu_type "${args.gpu_type}" must match ${RE_SLURM_NAME}`);
  if (args.gpu_type != null && !(args.gpus > 0)) errs.push('gpu_type needs gpus >= 1');
  if (args.modules != null) {
    if (!Array.isArray(args.modules) || args.modules.length > 12 || !args.modules.every(m => typeof m === 'string' && RE_MODULE.test(m))) errs.push(`modules must be a list of at most 12 names, each matching ${RE_MODULE} (see cluster_probe what=modules)`);
  }
  if (args.conda_env != null && !RE_CONDA_ENV.test(String(args.conda_env))) errs.push(`conda_env "${args.conda_env}" must be an env name or a path matching ${RE_CONDA_ENV} (see cluster_probe what=conda_envs)`);
  if (args.constraint != null && !RE_CONSTRAINT.test(String(args.constraint))) errs.push(`constraint "${args.constraint}" must match ${RE_CONSTRAINT}`);
  for (const k of ['nodes', 'ntasks']) if (args[k] != null && (!Number.isInteger(args[k]) || args[k] < 1 || args[k] > 100000)) errs.push(`${k} must be an integer from 1 to 100000`);
  if (args.cpus_per_task != null && (!Number.isInteger(args.cpus_per_task) || args.cpus_per_task < 0)) errs.push(`cpus_per_task must be a non-negative integer`);
  const odErr = validatePath(String(args.output_dir), 'output_dir') || (/['"\s]/.test(String(args.output_dir)) ? 'output_dir contains quotes or whitespace' : null);
  if (odErr) errs.push(odErr);
  // Why: sbatch expands %j/%A/%x/... in --output, but mkdir -p creates the
  // literal name, so logs would land in a directory that was never created.
  if (!odErr && String(args.output_dir).includes('%')) errs.push(`output_dir "${args.output_dir}" must not contain "%" (sbatch would expand the placeholder in --output, but mkdir creates the literal directory, so the log directory would not exist)`);
  return errs;
}

// What sbatch said, first. The error message of a failed ssh command also carries the whole command (here: the rendered script),
// which buried the cause at the bottom.
function sbatchCause(err) {
  const stderr = String(err?.stderr ?? '').trim();
  return (stderr || String(err?.message ?? err)).slice(0, 1500);
}

// sbatch rejected the GPU request: the default gpus=1 (SLURM_DEFAULT_GPUS)
// writes "--gres=gpu:1", which CPU-only sites refuse. Only sbatch's own stderr
// is inspected — the error message also echoes the whole script, which
// contains "--gres" whenever GPUs were requested.
function gresHint(err) {
  const stderr = String(err?.stderr ?? '');
  return /gres|GPU|Invalid generic resource/i.test(stderr)
    ? '\n💡 This site may not offer GPUs: set SLURM_DEFAULT_GPUS=0 or pass gpus:0.'
    : '';
}

const sleepMs = (ms) => new Promise((r) => setTimeout(r, ms));
const WAIT_MAX_S = 600;

const submitCore = (rawArgs) => withSubmitLock(submitLockKey(rawArgs), async () => {
  // Defaults — template values override these, user explicit values override template
  const DEFAULTS = { job_name: 'slurm-job', partition: defaultPartition(), gpus: defaultGpus(), mem: '4G', time: '00:15:00', output_dir: 'results/logs' };
  // Apply template, then user values, on top of defaults
  let tmplValues = {};
  let extraPreamble = null;
  if (rawArgs.template) {
    const templates = loadTemplates();
    const tmpl = Object.hasOwn(templates, rawArgs.template) ? templates[rawArgs.template] : undefined;
    // Why: silently falling back to defaults submitted jobs with the wrong
    // partition/resources when a template name was mistyped.
    if (!tmpl) {
      const known = Object.keys(templates);
      return { content: [{ type: 'text', text: `Unknown template "${rawArgs.template}". Known: ${known.length ? known.join(', ') : '(none — use template_save)'}` }], isError: true };
    }
    tmplValues = { ...tmpl };
    // A template's string `preamble` is extra shell lines, not the boolean
    // HPC_PREAMBLE toggle below — keep them apart so neither clobbers the other.
    if (typeof tmplValues.preamble === 'string') extraPreamble = tmplValues.preamble;
    delete tmplValues.preamble;
  }
  const args = { ...DEFAULTS, ...tmplValues, ...Object.fromEntries(Object.entries(rawArgs).filter(([, v]) => v !== undefined)) };
  // Normalize before validating so the validated string is the written one.
  if (typeof args.time === 'string') args.time = args.time.trim();

  // mem:"none" omits --mem (sites that allocate whole nodes or reject --mem). It cannot be checked against a cap, so it is refused when one is set.
  const memNone = String(args.mem).trim().toLowerCase() === 'none';
  if (memNone) args.mem = '1M'; // placeholder for the validators below; no --mem line is written
  const argErrs = validateSubmitArgs(args);
  if (argErrs.length) {
    return { content: [{ type: 'text', text: `Submit rejected (invalid parameters):\n  - ${argErrs.join('\n  - ')}` }], isError: true };
  }
  const timeSec = parseSlurmTime(args.time);
  if (args.request_id !== undefined && !RE_REQUEST_ID.test(args.request_id)) return refuseText(`Submit rejected: request_id must match ${RE_REQUEST_ID}`);
  // Slurm reads --time=0 as "no time limit" and --mem=0 as "all the memory of the node": never what a cap intends.
  if (!(timeSec > 0)) return refuseText('Submit rejected: time must be greater than zero (Slurm treats 0 as "no limit").');
  if (!(memToMB(args.mem) > 0)) return refuseText('Submit rejected: mem must be greater than zero (Slurm treats 0 as "all the memory of the node").');
  const lim = limitsFor(SSH_HOST);
  if (memNone && lim?.max_mem != null) return refuseText('Submit refused: mem "none" cannot be checked against max_mem, so it is not allowed while HPC_LIMITS sets max_mem.');
  if (args.array && /%0+$/.test(String(args.array))) return refuseText('Submit rejected: an array throttle of %0 is not valid; use %N with N >= 1 or no throttle.');
  if (LIMITS && !lim) return refuseText(`Submit refused: HPC_LIMITS has no entry for ${SSH_HOST} and no "*" default.`);
  // sbatch ignores #SBATCH lines after the first command, so a directive inside the script would silently NOT apply (and could
  // override a capped value if it were first): refuse and say where resources go.
  if ((AGENT_MODE || lim) && hasSbatchDirective(args.script)) return refuseText('Submit rejected: the script contains #SBATCH lines. Pass resources (time, mem, gpus, cpus_per_task, array, partition) as parameters; lines inside the script are not applied.');

  // ---- retry guard and hard caps: before any costly query, with ONE squeue call shared by both ----
  const specFp = fingerprint({ host: SSH_HOST, user: SSH_USER, name: args.job_name, script: args.script, partition: args.partition, time: args.time, mem: memNone ? 'none' : args.mem, cpus: args.cpus_per_task ?? null, gpus: args.gpus ?? null, array: args.array ?? null, dependency: args.dependency ?? null, account: args.account ?? null, qos: args.qos ?? null, nodes: args.nodes ?? null, ntasks: args.ntasks ?? null, constraint: args.constraint ?? null, gpuType: args.gpu_type ?? null, modules: args.modules ?? null, condaEnv: args.conda_env ?? null, outputDir: args.output_dir, workdir: effectiveWorkdir() });
  const requestId = args.request_id ?? specFp;
  const last = ledger.latest(SSH_HOST, requestId);
  const existing = (job, how, still) => ({ content: [{ type: 'text', text: `NOT SUBMITTED AGAIN: request ${requestId} is already job ${job}${still ? ` (${still})` : ''} (${how}). ${args.request_id ? 'Same request_id = same job.' : 'An identical submission is still active; pass force_new=true to submit anyway.'}${args.request_id && last?.fp && last.fp !== specFp ? ' ⚠ This request_id was used for a DIFFERENT request (script or resources differ); nothing new was submitted. Use a new request_id for a new request.' : ''} Check it with slurm_status ${job}, or job_result ${job} once it has finished.` }], ...(args.request_id && last?.fp && last.fp !== specFp ? { isError: true } : {}) });
  if (!args.force_new && args.request_id && last?.jobId) return existing(last.jobId, 'found in the local ledger');
  const needsActive = !!lim && (lim.max_active_jobs != null || lim.max_active_cpus != null || lim.max_active_gpus != null);
  let rows = null;
  if (!args.force_new || needsActive) {
    try { rows = await activeRows(); } catch (e) {
      if (!args.force_new) return refuseText(`Submit refused: could not check whether this request is already queued (${briefSshError(e)}). Not submitting, to avoid a duplicate: retry in a moment.`);
    }
  }
  if (!args.force_new) {
    const dup = findByRequest(rows, requestId);
    if (dup) return existing(dup.id, 'found on the cluster by its --comment', dup.state);
    // An earlier attempt was sent but its answer never arrived, and no active job carries its id: it may or may not exist.
    if (last?.status === 'submitting' && (args.request_id || Date.now() - Date.parse(last.ts) < 600_000)) {
      return refuseText(`Submit refused: an earlier attempt with request ${requestId} was sent at ${last.ts} but its answer never arrived, and no active job carries that id. It may have run and finished, or never reached the cluster. Check with slurm_status / sacct for a job named "${args.job_name}", then submit again with a NEW request_id, or pass force_new=true if you are sure it did not run.`);
    }
  }
  // A per-call account or QOS changes WHO PAYS and WHAT PRIORITY: an agent may use only the ones the operator named.
  if ((AGENT_MODE || lim) && args.account != null && !(lim?.accounts ?? [SLURM_ACCOUNT].filter(Boolean)).includes(args.account)) return refuseText(`Submit refused: account "${args.account}" is not allowed on ${SSH_HOST}. Allowed: ${(lim?.accounts ?? [SLURM_ACCOUNT].filter(Boolean)).join(', ') || '(none configured: set "accounts" in HPC_LIMITS or SLURM_ACCOUNT)'}.`);
  if ((AGENT_MODE || lim) && args.qos != null && !(lim?.qos ?? []).includes(args.qos)) return refuseText(`Submit refused: qos "${args.qos}" is not allowed. Allowed: ${(lim?.qos ?? []).join(', ') || '(none configured: set "qos" in HPC_LIMITS)'}.`);
  if (lim) {
    const violations = checkRequest(lim, { partition: args.partition, timeSec, memMB: memToMB(args.mem), cpus: args.cpus_per_task, gpus: args.gpus, arrayTasks: args.array ? arrayTaskCount(args.array) : 1, account: args.account ?? null, qos: args.qos ?? null, nodes: args.nodes ?? 1, ntasks: args.ntasks ?? null }, needsActive ? (rows ? usageOf(rows) : null) : null);
    if (violations.length) return refuseText(`Submit refused by the configured limits (HPC_LIMITS):\n${violations.map((v) => ` - ${v}`).join('\n')}\nNothing was submitted.`);
  }

  // Auto-check resource history before submitting
  let resourceInfo = '';
  try {
    const rh = await queryResourceHistory(args.job_name);
    const hist = rh.status === 'ok' ? parseResourceHistory(rh.text) : null;
    if (rh.status === 'ok' || rh.status === 'empty') sacctUnavailable.delete(SSH_HOST); // sacct answered → accounting is working (empty history is still an answer)
    if (hist) {
      resourceInfo = formatRecommendation(hist) + (memNone ? '' : checkResourceWaste(args.mem, args.time, hist));
    } else if (rh.status === 'error') {
      resourceInfo = `\n⚠️ resource history unavailable: ${rh.reason}`;
      noteSacctError(SSH_HOST, rh.reason); // accounting-less site → no watch below
    }
  } catch { /* non-fatal */ }

  // --- Workdir guard ---
  const storedWorkdir = effectiveWorkdir();
  let workdirHint = '';
  let cdLine = '';
  let outputDir = args.output_dir;

  if (storedWorkdir) {
    // Stored by an older version without validation — re-check before it is
    // interpolated into the job script.
    const wdErr = validatePath(storedWorkdir, 'stored workdir') || (/['"\s]/.test(storedWorkdir) ? 'stored workdir contains quotes or whitespace' : null);
    if (wdErr) return { content: [{ type: 'text', text: `Submit rejected: ${wdErr} — reset it with workdir_set` }], isError: true };
    // Check if script contains cd to a different directory
    const cdMatch = args.script.match(/\bcd\s+(\/\S+)/);
    if (cdMatch) {
      const scriptDir = cdMatch[1].replace(/\/+$/, ''); // normalize trailing slash
      const normalizedStored = storedWorkdir.replace(/\/+$/, '');
      if (scriptDir !== normalizedStored && !scriptDir.startsWith(normalizedStored + '/')) {
        return {
          content: [{ type: 'text', text:
            `🚫 Working-directory conflict, submit blocked\n` +
            `  window workdir: ${storedWorkdir}\n` +
            `  script cd target: ${scriptDir}\n\n` +
            `To change directory, run workdir_set("${scriptDir}") first` }],
          isError: true,
        };
      }
    }
    // validated above: no quotes inside. "--": a dir can never be an option;
    // "|| exit 1": never run the job in the wrong directory.
    cdLine = `cd -- '${storedWorkdir}' || exit 1`;
    // Why absolute: sbatch resolves a relative --output against the submit
    // cwd (the ssh login dir, $HOME), not the workdir — the `cd` in the script
    // runs later. mkdir and --output must name the same directory.
    if (!outputDir.startsWith('/')) {
      outputDir = `${storedWorkdir.replace(/\/+$/, '')}/${outputDir}`;
    }
  } else {
    workdirHint = '\n💡 Tip: set a working directory with workdir_set so experiment files are saved in the right place';
  }
  // The final log dir (stored workdir + output_dir) must not contain "%":
  // a workdir stored by an older version was never checked for it, and
  // sbatch would expand it in --output while mkdir creates the literal path.
  if (outputDir.includes('%')) {
    return { content: [{ type: 'text', text: `Submit rejected: log directory "${outputDir}" contains "%" (sbatch would expand it in --output, but mkdir creates the literal directory) — fix output_dir or reset the workdir with workdir_set` }], isError: true };
  }

  if (AGENT_MODE) { const _e = await agentRemoteRealErr(outputDir); if (_e) return refuseText(`Submit rejected: ${_e}`); }
  const outputPattern = `${outputDir}/${args.array ? 'slurm_%A_%a.out' : 'slurm_%j.out'}`;
  const lines = [
    '#!/bin/bash',
    ...((args.account ?? SLURM_ACCOUNT) ? [`#SBATCH --account=${args.account ?? SLURM_ACCOUNT}`] : []),
    ...(args.qos ? [`#SBATCH --qos=${args.qos}`] : []),
    `#SBATCH --partition=${args.partition}`,
    `#SBATCH --job-name=${args.job_name}`,
    `#SBATCH --time=${args.time}`,
    ...(memNone ? [] : [`#SBATCH --mem=${args.mem}`]),
    // Array tasks share %j-less names otherwise and overwrite each other's log.
    `#SBATCH --output=${outputPattern}`,
    `#SBATCH --comment=${commentFor(TAG, requestId)}`,
  ];
  if (args.gpus != null && args.gpus > 0) lines.push(`#SBATCH --gres=gpu:${args.gpu_type ? `${args.gpu_type}:` : ''}${args.gpus}`);
  lines.push(`#SBATCH --nodes=${args.nodes ?? 1}`); // one node unless asked: --mem and --gres are per node, so "mem" and "gpus" mean per job by default
  if (args.ntasks) lines.push(`#SBATCH --ntasks=${args.ntasks}`);
  if (args.constraint) lines.push(`#SBATCH --constraint=${args.constraint}`);
  if (args.cpus_per_task) lines.push(`#SBATCH --cpus-per-task=${args.cpus_per_task}`);
  if (args.array) lines.push(`#SBATCH --array=${args.array}`);
  if (args.dependency) lines.push(`#SBATCH --dependency=${args.dependency}`);
  // From here on sbatch reads no more #SBATCH lines: nothing below can change the checked resources.
  lines.push(...wrapperLines(outputDir));
  // Preamble is cluster-specific (module names differ across clusters):
  // only inject on the primary cluster, and honor preamble:false opt-out.
  if (HPC_PREAMBLE && args.preamble !== false && SSH_HOST === HPC_HOSTS[0]) {
    lines.push('', ...HPC_PREAMBLE.split('\n'));
  }
  // Per-job environment, after the site preamble: `module load` and `conda activate` as one types them on a login node. A missing
  // module or env stops the job at once with a clear line instead of a traceback ten minutes later.
  if (args.modules?.length) lines.push('', `module load ${args.modules.join(' ')} || { echo "slurm-mcp: module load failed: ${args.modules.join(' ')}" >&2; exit 97; }`);
  if (args.conda_env) lines.push('', `eval "$(conda shell.bash hook)" && conda activate '${args.conda_env}' || { echo "slurm-mcp: conda env not found or conda not on PATH (load a conda module first): ${args.conda_env}" >&2; exit 98; }`);
  // Template extra preamble: after the site preamble (so it can rely on the
  // loaded modules/env) and before cd, as documented in template_save.
  if (extraPreamble) lines.push('', ...extraPreamble.split('\n'));
  if (cdLine) lines.push(cdLine);
  lines.push(envLine());
  lines.push('', args.script);
  const sbatch = lines.join('\n');
  if (Buffer.byteLength(sbatch) > 90_000) return refuseText(`Submit rejected: the rendered script is ${Buffer.byteLength(sbatch)} bytes (limit 90000). Put the long part in a file (ssh_write_file or sync_files into the work area) and call it from a short script.`);
  // Why a random delimiter: a fixed SLURM_EOF line inside the user's script
  // would terminate the heredoc early and run the rest as login-node shell.
  const eof = `SLURM_EOF_${randomBytes(6).toString('hex')}`;
  if (sbatch.includes(eof)) {
    return { content: [{ type: 'text', text: 'Submit rejected: script/preamble contains the heredoc delimiter' }], isError: true };
  }
  const mkdirTarget = outputDir; // same path as #SBATCH --output (see above)
  // Computed before sbatch so the "other jobs in this partition" count does
  // not include the job we are about to submit.
  let limitHints = '';
  try { limitHints = await partitionLimitHints(args, timeSec); } catch { /* hints are best-effort */ }
  try {
    try { ledger.add({ host: SSH_HOST, user: SSH_USER, tag: TAG, requestId, status: 'submitting', fp: specFp, name: args.job_name }); } catch (e) { logDebug(`ledger intent write failed: ${e.message}`); }
    // Values are whitelisted above (no quotes), so single-quoting is safe.
    const out = await sshExec(`mkdir -p '${mkdirTarget}' && cat <<'${eof}' | sbatch\n${sbatch}\n${eof}`, 60000);

    // Register SLURM watch for automatic monitoring
    const jobMatch = out.match(/Submitted batch job (\d+)/);
    if (jobMatch) {
      const jobId = jobMatch[1];
      const estSeconds = timeSec;
      rememberOutputPattern(jobId, outputPattern); // slurm_logs after sacct/scontrol forget it
      let ledgerNote = '';
      try { ledger.add({ host: SSH_HOST, user: SSH_USER, tag: TAG, requestId, jobId, status: 'submitted', fp: specFp, name: args.job_name, outputDir, outputPattern }); } catch (e) { ledgerNote = `\n⚠ the local ledger could not be written (${e.message}): a retry will not be recognised from the ledger, only from the cluster.`; logDebug(`ledger write failed: ${e.message}`); }
      const badLedger = ledger.badLines ? `\n⚠ ${ledger.badLines} unreadable line(s) in the ledger (${ledger.file}): a retry of a FINISHED job with the same request_id may not be recognised.` : '';
      const idNote = `\nRequest id: ${requestId} (submitting again with it returns this job).${ledgerNote}${badLedger}`;
      // No accounting on this cluster: a watch could never complete.
      if (sacctUnavailableFor(SSH_HOST)) {
        return { content: [{ type: 'text', text: `${out}\n${SACCT_UNAVAILABLE_NOTE} ${jobId}.${idNote}${limitHints}${resourceInfo}${workdirHint}\n\n${await snapshotText(jobId)}` }] };
      }
      const watchErr = tryRegisterWatch(jobId, args.job_name, estSeconds, args.partition, outputPattern);
      const estMin = Math.round(estSeconds / 60);
      // No POLL_CMD suggestion: the built-in 30s batched watcher already
      // monitors this job and piggybacks a notification onto the next tool
      // result. Handing the client a 10s `while true; do ssh ...` loop
      // multiplies SSH traffic for nothing (connection-storm lesson, 2026-07-02).
      const arrayNote = args.array ? ` (array ${args.array}: notifies once ALL tasks finish, with an ok/failed tally)` : '';
      const watchNote = watchErr
        ? `\n⚠️ The job IS queued (do not resubmit), but watch registration failed: ${watchErr} — check it with slurm_status ${jobId}.`
        : `\n👁️ Watch registered: job ${jobId}${arrayNote}, est. ${estMin}min — completion auto-notifies on the next tool call, or call job_wait ${jobId} to wait for it. Do NOT poll with ssh loops.`;
      return { content: [{ type: 'text', text: out + watchNote + idNote + limitHints + resourceInfo + workdirHint + '\n\n' + await snapshotText(jobId) }] };
    }
    return { content: [{ type: 'text', text: out + limitHints + resourceInfo + workdirHint }] };
  } catch (e) {
    // sbatch ran and said no (a real exit status): the request did not create a job. Anything else (timeout, dead ssh) is unknown.
    const definitive = typeof e?.status === 'number' && e.status !== 255 && !e?.timedOut && !e?.dead;
    if (definitive) { try { ledger.add({ host: SSH_HOST, user: SSH_USER, tag: TAG, requestId, status: 'failed', fp: specFp }); } catch { /* best effort */ } }
    const unknown = definitive ? '' : `\n⚠ Outcome unknown: the job may or may not have been created. Call slurm_submit again with the identical arguments (request_id ${requestId}): an active job is found by its --comment, and a blind duplicate is refused. Do not change the request_id.`;
    return { content: [{ type: 'text', text: `Submit failed: ${sbatchCause(e)}${gresHint(e)}${limitHints}${unknown}` }], isError: true };
  }
});

server.tool('slurm_submit',
  'Submit a SLURM batch job built from a command string. Pass request_id so a retry is safe. In agent mode the work area defaults to HPC_AGENT_ROOT. Auto-registers a completion watch: when the job (or, for arrays, EVERY task) finishes, a notification with an ok/failed tally is prepended to your next tool result — never poll with ssh loops. ' +
  'For many independent chunks use `array` (e.g. "1-20" or "1-100%10"; each task reads $SLURM_ARRAY_TASK_ID; logs go to slurm_<jobid>_<task>.out). ' +
  'Chain jobs with `dependency` (e.g. "afterok:12345"). Checks past resource usage, and appends ⚠️ hints (non-blocking) when the partition has a per-user cap that will serialize your jobs or reject the request (gpus/mem/time over the cap).', {
  script: z.string().describe('Main command(s) to run inside the job'),
  job_name: z.string().optional().describe('Job name, [A-Za-z0-9_.-]{1,64} (default: slurm-job)'),
  partition: z.string().optional().describe(`Partition (default: ${DEFAULT_PARTITIONS.join(' / ')}${DEFAULT_PARTITIONS.length > 1 ? ' per cluster, HPC_HOST order' : ''}). Use cluster_info to see per-user caps; small debug partitions often allow 1 job at a time — for parallel chunks pick a partition without a per-user cap.`),
  gpus: z.number().optional().describe(`Number of GPUs (default: ${DEFAULT_GPUS_LIST.join(' / ')}${DEFAULT_GPUS_LIST.length > 1 ? ' per cluster, HPC_HOST order' : ''}; 0 = no --gres line). Some sites reject 0 (every job must request ≥1 GPU).`),
  mem: z.string().optional().describe('Memory, e.g. 4G / 512M (default: 4G)'),
  time: z.string().optional().describe('Time limit: M, M:S, H:M:S, D-H, D-H:M or D-H:M:S (default: 00:15:00)'),
  cpus_per_task: z.number().optional().describe('CPUs per task (default 1)'),
  output_dir: z.string().optional().describe('Log output dir (default: results/logs, under the workdir if set). Avoid /tmp — it is node-local.'),
  array: z.string().optional().describe('SLURM array spec: "1-10", "1,3,5-7", "1-100%5" (%N = max concurrent tasks). Each task gets $SLURM_ARRAY_TASK_ID.'),
  dependency: z.string().optional().describe('SLURM dependency, e.g. "afterok:12345", "afterany:12345_2", "singleton"'),
  ...(FULL_TOOLS ? { template: z.string().optional().describe('Name of saved template to use as defaults (see template_list); unknown names are an error') } : {}),
  preamble: z.boolean().optional().default(true).describe('Include HPC_PREAMBLE (module loads/conda env) in the job script. Set false for generic jobs that do not need the project environment.'),
  request_id: z.string().optional().describe('Idempotency key [A-Za-z0-9_.-]{1,64}. Submitting again with the same request_id returns the existing job instead of a second one. Pass one on every submit: a retry after a lost answer is then safe.'),
  force_new: z.boolean().optional().describe('Submit even if an identical job is still active (a retry guard is on by default).'),
  wait_s: z.number().optional().describe(`Wait for the job in this same call, up to this many seconds (1-${WAIT_MAX_S}), then return its verdict and last log lines. Use it for short jobs. If the job is still running when the wait ends, the reply says so: call job_wait with the id. Without wait_s the call returns at once.`),
  account: z.string().optional().describe('Slurm account to charge, for this job only (default: SLURM_ACCOUNT). Needed on clusters with several allocations (ACCESS). With caps or agent mode it must be listed in HPC_LIMITS "accounts" or in SLURM_ACCOUNT.'),
  qos: z.string().optional().describe('Slurm QOS. With caps or agent mode it must be listed in HPC_LIMITS "qos".'),
  nodes: z.number().optional().describe('Number of nodes (default 1: the whole job runs on one node unless you ask for more). --mem and the GPUs are per node, so with nodes > 1 the totals are multiplied.'),
  ntasks: z.number().optional().describe('Number of tasks (--ntasks), for MPI-style jobs. Total CPUs = ntasks x cpus_per_task. All on one node unless nodes is set.'),
  constraint: z.string().optional().describe('Node features (--constraint), e.g. "a100" or "skylake|cascade". Letters, digits, _ . - : & | ( ) [ ] *'),
  modules: z.array(z.string()).optional().describe('Modules to load before the script, in order, e.g. ["miniforge3", "cuda/12.9.0-cinr"] (names from cluster_probe what=modules). The job stops with exit 97 if one fails.'),
  conda_env: z.string().optional().describe('Conda env name or path to activate, e.g. "ml" (from cluster_probe what=conda_envs). Load a conda module first if conda is not on the PATH. The job stops with exit 98 if it fails.'),
  gpu_type: z.string().optional().describe('GPU model for --gres, e.g. "a100" gives --gres=gpu:a100:<gpus>. Needs gpus >= 1. Names are cluster-specific: see cluster_info / sinfo -o %G.'),
}, async (args) => {
  const { wait_s, ...submitArgs } = args;
  // Checked BEFORE anything is submitted: a bad wait must not leave a job behind with an error on top.
  if (wait_s != null && !(Number.isFinite(wait_s) && wait_s >= 1 && wait_s <= WAIT_MAX_S)) return refuseText(`Submit rejected: wait_s must be a number from 1 to ${WAIT_MAX_S}. Nothing was submitted.`);
  const sub = await submitCore(submitArgs);
  if (wait_s == null || sub?.isError) return sub;
  const text = sub?.content?.[0]?.text ?? '';
  const fresh = /Submitted batch job (\d+)/.exec(text);
  const again = /request \S+ is already job (\d+)/.exec(text);
  const m = fresh || again;
  if (!m) return sub;
  // The id names a job that is NOT what was asked for (same request_id, different request): say so, do not wait on it.
  if (again && /DIFFERENT request/.test(text)) return sub;
  const jid = m[1];
  const warn = text.split('\n').filter((l) => /^⚠/.test(l));
  const waited = await waitForJob(jid, wait_s).catch((e) => refuseText(`Submitted job ${jid}, but the wait failed: ${briefSshError(e)}. The job is queued: call job_wait ${jid}.`));
  const lead = `${fresh ? 'Submitted' : 'Already submitted (same request_id)'}: job ${jid}.${warn.length ? `\n${warn.join('\n')}` : ''}\n`;
  waited.content = [{ type: 'text', text: lead + (waited.content?.[0]?.text ?? '') }, ...(waited.content ?? []).slice(1)];
  return waited;
});

server.tool('slurm_cancel', 'Cancel a SLURM job, a single array task, or a range of array tasks', {
  job_id: z.string().describe('Job ID "12345" (whole job / whole array), hetjob component "12345+1", array task "12345_3", or task range "12345_[1-5]"'),
}, async (args) => {
  try {
    const jid = validateJobId(args.job_id);
    if (AGENT_MODE) {
      { const _r = await agentOwnershipRefusal('Cancel', jid); if (_r) return _r; }
    }
    const out = await sshExec(`scancel '${jid}' && echo "Job ${jid} cancelled"`);
    // Only a whole-job cancel ends the watch; cancelling some array tasks
    // leaves the rest running and the watch reports them when all finish.
    // Scoped to the active cluster: the same id may exist on another one.
    try { removeWatch(jid, SSH_HOST); } catch (err) { logDebug(`removeWatch(${jid}) failed: ${err.message}`); }
    return { content: [{ type: 'text', text: HPC_HOSTS.length > 1 ? `${out} (on ${SSH_HOST})` : out }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Cancel failed: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// A StdOut value from sacct/scontrol is a concrete log path only when it has
// no unexpanded %j/%A/%a placeholder and is not one of Slurm's "no file"
// markers ("(null)", "(none)", "/dev/null", "-", "|"); any of those used to
// stop the fallback chain (scontrol → pattern → workdir) early.
const NO_LOG_PATHS = new Set(['|', '-', '(null)', '(none)', '/dev/null']);
function isUsableLogPath(p) {
  const s = String(p ?? '').trim();
  return !!s && !NO_LOG_PATHS.has(s.toLowerCase()) && !s.includes('%');
}

server.tool('slurm_logs', 'Read SLURM job output log. For array jobs pass one task, e.g. "12345_3" (logs are slurm_<jobid>_<task>.out). Remembers the --output pattern of jobs submitted through slurm_submit/slurm_submit_file, so logs of finished jobs are found even where sacct stores no StdOut; pass `path` to read a known log file directly.', {
  job_id: z.string().describe('Job ID "12345", or for an array job one task "12345_3"'),
  lines: z.number().optional().default(50).describe('Number of lines to read (default 50, use 0 for all)'),
  path: z.string().optional().describe('Log file path on the cluster (skips the lookup), e.g. the --output file of a job submitted outside this server'),
}, async (args) => {
  if (!Number.isInteger(args.lines) || args.lines < 0 || args.lines > 100000) return refuseText('Log read rejected: lines must be a whole number from 0 to 100000 (0 = the last 1 MiB).');
  if (AGENT_MODE) {
    const _e = args.path ? await agentRemoteRealErr(args.path) : null;
    if (_e) return refuseText(_e);
    if (!VALID_JOB_ID.test(args.job_id)) return refuseText(`Log read rejected: invalid job id ${args.job_id}`);
    { const _r = await agentOwnershipRefusal('Log read', args.job_id); if (_r) return _r; }
  }
  try {
    const jid = validateJobId(args.job_id);
    // Lookup order: explicit path → the --output pattern remembered at submit
    // (OUTPUTS_FILE / watch) → sacct StdOut → scontrol → the stored workdir's
    // log dirs. Why the remembered pattern comes before sacct: sacct StdOut is
    // empty on clusters whose accounting doesn't store it (e.g. SMU SuperPOD,
    // verified 2026-07-02) and scontrol forgets a job minutes after it ends,
    // so a custom output_dir was unfindable once the job had finished.
    // A path is usable only if it is concrete: sacct may return the raw
    // --output pattern with %j/%A/%a placeholders unexpanded.
    const usable = isUsableLogPath;
    const exists = async (p) => {
      try { return (await sshExec(`ls '${p}' 2>/dev/null | head -1`, 10000)).trim() || ''; } catch { return ''; }
    };
    let stdoutPath = '';
    let expected = '';
    if (args.path != null) {
      const p = String(args.path).trim();
      const err = !p ? 'path is empty' : validatePath(p, 'path');
      if (err) return { content: [{ type: 'text', text: `Log read rejected: ${err}` }], isError: true };
      stdoutPath = p;
    }
    if (!stdoutPath) {
      const remembered = lookupOutputPattern(jid);
      const p = remembered ? expandLogPattern(remembered, jid) : null;
      if (p) {
        stdoutPath = await exists(p);
        if (!stdoutPath) expected = p;
      }
    }
    let sacctPath = '';
    if (!stdoutPath) {
      sacctPath = (await sshExec(`sacct -j '${jid}' --format=StdOut%-200 -P -n | head -1`, 10000)).trim();
      if (usable(sacctPath)) stdoutPath = sacctPath;
    }
    if (!stdoutPath) {
      try {
        // An array base id prints one record (one StdOut=) per task: use the
        // first; a multi-line value would otherwise trip UNSAFE_PATH ("\n").
        const p = parseScontrolStdOut(await sshExec(`scontrol show job -o '${jid}' 2>/dev/null`, 10000))[0] || '';
        if (usable(p)) stdoutPath = p; // scontrol expands the placeholders
      } catch { /* job no longer known to slurmctld */ }
    }
    if (!stdoutPath && sacctPath.includes('%')) {
      const p = expandLogPattern(sacctPath, jid);
      if (p) stdoutPath = await exists(p);
    }
    if (!stdoutPath) {
      const wd = loadWorkdir();
      if (wd && !validatePath(wd, 'workdir') && !/['"\s]/.test(wd)) {
        // Array task "123_4": slurm_submit writes slurm_%A_%a.out, which is
        // exactly slurm_${jid}.out — no separate array candidates needed.
        const names = [`slurm_${jid}.out`, `slurm-${jid}.out`];
        const candidates = names.flatMap(n => [`${wd}/results/logs/${n}`, `${wd}/logs/${n}`, `${wd}/${n}`]);
        try {
          stdoutPath = (await sshExec(`ls ${candidates.map(c => `'${c}'`).join(' ')} 2>/dev/null | head -1`, 10000)).trim();
        } catch { stdoutPath = ''; }
      }
    }
    if (!stdoutPath || stdoutPath === '|') {
      const exp = expected ? ` Expected ${expected} (from the --output pattern used at submit) — it does not exist (yet): the job may not have started, or wrote elsewhere.` : '';
      return { content: [{ type: 'text', text: `No log file found for job ${jid}.${exp} Notes: this cluster's sacct does not store StdOut and scontrol only knows recent jobs — pass \`path\` (the log file, i.e. the --output you used) to read it directly, and avoid /tmp for --output (it is node-local on compute nodes, the file never reaches the login node).` }] };
    }
    if (UNSAFE_PATH.test(stdoutPath)) {
      return { content: [{ type: 'text', text: `Suspicious log path from sacct: ${stdoutPath}` }], isError: true };
    }
    if (AGENT_MODE) { const _pe = await agentRemoteRealErr(stdoutPath); if (_pe) return refuseText(`Log read refused: the log of job ${jid} is at ${stdoutPath}. ${_pe}`); }
    const quoted = `'${stdoutPath.replace(/'/g, "'\\''")}'`;
    const cmd = args.lines === 0 ? `tail -c 1048576 ${quoted}` : `tail -n ${args.lines} ${quoted}`;
    const out = await sshExec(cmd, 15000);
    return { content: [{ type: 'text', text: out || '(empty log)' }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Log read failed: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// StdOut paths from `scontrol show job -o` (one record per line; an array
// base id prints one record per task). The value runs from "StdOut=" to the
// next " Key=" (a space, then an upper-case key name and "="), or to the end
// of the line — so paths with "=" or spaces survive (the old
// `grep -o 'StdOut=[^ ]*' | cut -d= -f2` cut both). Also works on the
// multi-line format, where each key/value pair is on its own line.
function parseScontrolStdOut(text) {
  const out = [];
  for (const line of String(text || '').split('\n')) {
    const m = line.match(/(?:^|\s)StdOut=(.*)$/);
    if (!m) continue;
    const next = m[1].search(/ [A-Z][A-Za-z0-9_:/]*=/);
    const v = (next >= 0 ? m[1].slice(0, next) : m[1]).trim();
    if (v) out.push(v);
  }
  return out;
}

// Expand an sbatch --output pattern for a job id we know. Only placeholders
// that are fully determined by the id are handled (%j for a plain job, %A/%a
// for an array task, %%); anything else (%x, %N, %u, …) → null.
function expandLogPattern(pattern, jid) {
  const arr = String(jid).match(/^(\d+)_(\d+)$/);
  const plain = /^\d+$/.test(jid) ? jid : null;
  let failed = false;
  const out = String(pattern).replace(/%(\d*)([%jAa])|%./g, (tok, width, ch) => {
    if (!ch) { failed = true; return tok; }
    if (ch === '%') return '%';
    let v = null;
    if (ch === 'j') v = plain;
    else if (ch === 'A') v = arr ? arr[1] : null;
    else if (ch === 'a') v = arr ? arr[2] : null;
    if (v == null) { failed = true; return tok; }
    return width ? v.padStart(+width, '0') : v;
  });
  if (failed || UNSAFE_PATH.test(out) || /['"]/.test(out)) return null;
  return out;
}

const SCRIPT_HEADER_LINES = 500;
server.tool('slurm_submit_file', 'Submit an existing .slurm/.sh script file on HPC', {
  path: z.string().describe('Absolute path to the .slurm/.sh file on HPC'),
}, async (args) => {
  try {
    // Basic path validation
    if (!args.path.startsWith('/')) {
      return { content: [{ type: 'text', text: 'Path must be absolute' }], isError: true };
    }
    if (UNSAFE_PATH.test(args.path)) {
      return { content: [{ type: 'text', text: 'Path contains unsafe characters' }], isError: true };
    }
    // HPC_LIMITS: the script is not rendered by this tool, so its #SBATCH header is read and checked against the caps first. Anything the
    // header does that cannot be checked (an unknown directive, no --time under max_time, no --mem under max_mem) is a refusal that names it.
    if (LIMITS) {
      const lim = limitsFor(SSH_HOST);
      if (!lim) return refuseText(`Submit refused: HPC_LIMITS has no entry for ${SSH_HOST} and no "*" default.`);
      let header;
      try { header = await sshExec(`head -n ${SCRIPT_HEADER_LINES} '${args.path.replace(/'/g, "'\\''")}'`, 10000); } catch (e) {
        return refuseText(`Submit refused: could not read the #SBATCH header of ${args.path} to check it against the caps (${briefSshError(e)}). Nothing was submitted.`);
      }
      const h = requestFromHeader(header, { parseTime: parseSlurmTime, parseMem: memToMB, gresGpuCount, arrayTaskCount, defaultPartition: defaultPartition() });
      const problems = [...h.problems];
      if (lim.max_time != null && h.missingTime) problems.push('the script has no --time: the partition default would apply and cannot be checked against max_time');
      if (lim.max_mem != null && h.missingMem) problems.push('the script has no --mem or --mem-per-cpu: the default would apply and cannot be checked against max_mem');
      if (problems.length) return refuseText(`Submit refused by the configured limits (HPC_LIMITS): the #SBATCH header of ${args.path} cannot be checked:\n${problems.map((x) => ` - ${x}`).join('\n')}\nNothing was submitted.`);
      if (h.request.account != null && !(lim.accounts ?? [SLURM_ACCOUNT].filter(Boolean)).includes(h.request.account)) return refuseText(`Submit refused: account "${h.request.account}" is not allowed on ${SSH_HOST}.`);
      if (h.request.qos != null && !(lim.qos ?? []).includes(h.request.qos)) return refuseText(`Submit refused: qos "${h.request.qos}" is not allowed.`);
      const needsActive = lim.max_active_jobs != null || lim.max_active_cpus != null || lim.max_active_gpus != null;
      let usage = null;
      if (needsActive) { try { usage = usageOf(await activeRows()); } catch { usage = null; } }
      const violations = [];
      for (const partition of h.partitions) for (const v of checkRequest(lim, { ...h.request, partition }, usage)) if (!violations.includes(v)) violations.push(v);
      if (violations.length) return refuseText(`Submit refused by the configured limits (HPC_LIMITS), from the #SBATCH header of ${args.path}:\n${violations.map((x) => ` - ${x}`).join('\n')}\nNothing was submitted.`);
    }

    const out = await sshExec(`sbatch '${args.path.replace(/'/g, "'\\''")}'`, 60000);

    // Register watch if job submitted
    const jobMatch = out.match(/Submitted batch job (\d+)/);
    if (jobMatch) {
      const jobId = jobMatch[1];
      // The watch label ends up in notifications; keep it to the same
      // [\w.-]{1,64} shape slurm_submit enforces for job_name.
      const baseName = args.path.split('/').pop() || '';
      const jobName = RE_JOB_NAME.test(baseName) ? baseName : (baseName.replace(/[^\w.-]/g, '_').slice(0, 64) || 'script-job');
      // The script's #SBATCH --output (if any), for slurm_logs. Best effort:
      // the job is queued already, a failed read only loses the log hint.
      let outputPattern = null;
      try {
        const header = await sshExec(`head -n ${SCRIPT_HEADER_LINES} '${args.path.replace(/'/g, "'\\''")}'`, 10000);
        outputPattern = outputPatternFromScript(header, { scriptPath: args.path });
      } catch (err) { logDebug(`submit_file: reading #SBATCH header of ${args.path} failed: ${err.message}`); }
      if (outputPattern) rememberOutputPattern(jobId, outputPattern);
      if (sacctUnavailableFor(SSH_HOST)) {
        return { content: [{ type: 'text', text: `${out}\n${SACCT_UNAVAILABLE_NOTE} ${jobId}.` }] };
      }
      const watchErr = tryRegisterWatch(jobId, jobName, 3600, defaultPartition(), outputPattern);
      const watchNote = watchErr
        ? `\n⚠️ The job IS queued (do not resubmit), but watch registration failed: ${watchErr} — check it with slurm_status ${jobId}.`
        : `\n👁️ Watch registered: job ${jobId}`;
      return { content: [{ type: 'text', text: `${out}${watchNote}` }] };
    }
    return { content: [{ type: 'text', text: out }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Submit failed: ${sbatchCause(e)}${gresHint(e)}` }], isError: true };
  }
});

// Only the partition QoS is queried; association limits and the job's own
// QoS can be stricter, so the section says what it covers.
const LIMITS_TITLE = 'Per-user limits (partition QoS only; association/job QoS not queried)';

// ---- cluster_probe: read-only questions an agent asks first on a login node ("is the module there?", "what is the GPU type called?") ----
const RE_PROBE_NAME = /^[\w.+\/-]{1,64}$/;
server.tool('cluster_probe', 'Look something up on the cluster without a shell. what = modules (list or filter module names; name optional), conda_envs, gpu_types (partition, GPU type names, node counts: use the type name in gpu_type), disk_quota (your quota and free space), which (is this program on the PATH; name required). Read-only; nothing runs as a job.', {
  what: z.enum(['modules', 'conda_envs', 'gpu_types', 'disk_quota', 'which']).describe('What to look up'),
  name: z.string().optional().describe('modules: substring filter (case-insensitive); which: the program name'),
}, async ({ what, name }) => {
  if (name != null && !RE_PROBE_NAME.test(name)) return refuseText(`name "${name}" must match ${RE_PROBE_NAME}`);
  if (what === 'which' && !name) return refuseText('which needs a name, e.g. name: "python3"');
  const cmds = {
    modules: name ? `module -t avail 2>&1 | grep -iF -e '${name}' | head -60` : 'module -t avail 2>&1 | head -80',
    conda_envs: 'conda env list 2>&1 | head -60',
    gpu_types: "sinfo -h -o '%P|%G|%D' 2>&1 | grep -i gpu | sort -u | head -60",
    disk_quota: '(if command -v checkquota >/dev/null; then checkquota; elif command -v myquota >/dev/null; then myquota; fi) 2>&1 | head -30; df -h "$HOME" 2>&1 | head -5',
    which: `command -v '${name}' || echo "not found on PATH: ${name}"`,
  };
  // modules and conda come from the login profiles, so they need a login shell; the rest also work in the persistent shell.
  const login = ['modules', 'conda_envs', 'which', 'disk_quota'].includes(what);
  try {
    let out = await sshExec(cmds[what], 20000, { login });
    out = out.replace(/\u001b\[[0-9;]*m/g, ''); // colour codes from site scripts
    if (what === 'gpu_types') {
      // partition|gres|nodes -> one line per partition and GPU type: "partition: type x N per node, M node(s)"
      const agg = new Map();
      for (const line of out.split('\n')) {
        const [part, gres, nodes] = line.split('|');
        const m = /gpu:([\w.-]+):(\d+)/.exec(gres ?? '');
        if (!m) continue;
        const key = `${part.replace(/\*$/, '')}: ${m[1]} x ${m[2]} per node`;
        agg.set(key, (agg.get(key) || 0) + (Number(nodes) || 0));
      }
      out = [...agg].map(([k, n]) => `${k}, ${n} node(s)`).join('\n');
    }
    const hint = { modules: 'Put the module lines in HPC_PREAMBLE or in the script.', conda_envs: 'Activate with `conda activate <name>` in HPC_PREAMBLE.', gpu_types: 'Pass the type name as gpu_type (the word after the partition, e.g. gpu_type \"nvidia_a40\"), with partition set to match.' }[what];
    return { content: [{ type: 'text', text: `=== ${what}${name ? ` ${name}` : ''}${HPC_HOSTS.length > 1 ? ` (on ${SSH_HOST})` : ''} ===\n${out || '(nothing found)'}${hint ? `\n${hint}` : ''}` }] };
  } catch (e) {
    return refuseText(`cluster_probe ${what} failed: ${sbatchCause(e)}`);
  }
});

// ---- sessions: a held allocation that commands run in, so a compute node feels like a shell you are logged into ----
// A session is an ordinary batch job (a "holder") that sleeps until its time limit. session_exec runs one command in it with
// `srun --jobid=<holder> --overlap`, so the command runs ON the allocated node, never on the login node. State is kept in one place:
// the cluster (the holder's --comment names the tag and session). The local file only remembers the environment lines and the cwd.
const RE_SESSION_NAME = /^[A-Za-z0-9_-]{1,32}$/;
const SESSION_MAX = Number(process.env.HPC_MAX_SESSIONS) >= 1 ? Number(process.env.HPC_MAX_SESSIONS) : 2;
const SESSION_EXEC_MAX_S = 600;
const SESSION_OUT_MAX = 20000; // characters returned from one command
const sessionsFile = process.env.HPC_SESSIONS || join(homedir(), '.claude', 'slurm-mcp-sessions.json');
const loadSessions = () => readJsonOrQuarantine(sessionsFile, {}, (d) => d && typeof d === 'object' && !Array.isArray(d));
const saveSessions = (d) => atomicWriteJson(sessionsFile, d);
const sessKey = (id, host = SSH_HOST) => `${host}|${id}`;

/** Your session holders on the cluster now: [{ id, state, node, left, name }]. Throws when the queue cannot be read. */
async function sessionRows() {
  const out = await sshExec(`squeue -u ${shq(SSH_USER)} -h -o '%i|%T|%N|%L|%k'`, 15000);
  const rows = [];
  for (const l of out.split('\n')) {
    const f = l.split('|');
    if (f.length < 5 || !/^\d+$/.test(f[0].trim())) continue;
    const c = parseComment(f.slice(4).join('|').trim());
    if (c?.tag !== TAG || !String(c.requestId).startsWith('sess-') || /^(COMPLETING|COMPLETED|CANCELLED|FAILED|TIMEOUT)$/.test(f[1].trim())) continue;
    rows.push({ id: f[0].trim(), state: f[1].trim(), node: f[2].trim(), left: f[3].trim(), name: String(c.requestId).slice(5) });
  }
  return rows;
}
const sessionLine = (r) => `${r.name}  job ${r.id}  ${r.state}${r.node && r.state === 'RUNNING' ? ` on ${r.node}` : ''}${r.state === 'RUNNING' ? `, ${r.left} left` : ''}`;
const findSession = (rows, ref) => rows.find((r) => r.name === ref || r.id === ref) || null;

server.tool('session_start', 'Open a shell-like session: hold ONE compute node so you can run many commands on it with session_exec, as if logged in there (no script and no queue wait per command). It is a batch job that sleeps until its time limit, so it ends by itself; call session_stop when done. The environment (modules, conda_env) is applied to every command. At most ' + SESSION_MAX + ' sessions at once.', {
  name: z.string().optional().describe('Session name, [A-Za-z0-9_-]{1,32} (default: generated). Starting again with the same name returns the open session.'),
  time: z.string().optional().describe('How long the node is held: M, M:S, H:M:S, D-H, ... (default 00:30:00). Short is polite: the allocation sits idle between your commands.'),
  partition: z.string().optional().describe('Partition (default as for slurm_submit)'),
  gpus: z.number().optional().describe('Number of GPUs (default as for slurm_submit; 0 = none)'),
  gpu_type: z.string().optional().describe('GPU model, see cluster_probe what=gpu_types'),
  mem: z.string().optional().describe('Memory, e.g. 8G (default 4G)'),
  cpus_per_task: z.number().optional().describe('CPUs (default 1)'),
  account: z.string().optional().describe('Slurm account (default: SLURM_ACCOUNT)'),
  qos: z.string().optional().describe('Slurm QOS'),
  modules: z.array(z.string()).optional().describe('Modules loaded before every command, e.g. ["miniforge3"]'),
  conda_env: z.string().optional().describe('Conda env activated before every command'),
  wait_s: z.number().optional().describe('How long to wait for the node to start (1-300, default 60). If the queue is slower, the session stays pending: call session_list, then session_exec.'),
}, async (args) => {
  const { name: nameIn, wait_s, modules, conda_env, ...res } = args;
  const name = nameIn ?? `s${randomBytes(2).toString('hex')}`;
  if (!RE_SESSION_NAME.test(name)) return refuseText(`session_start rejected: name must match ${RE_SESSION_NAME}`);
  if (modules?.length > 12 || modules?.some((m) => !RE_MODULE.test(m))) return refuseText('session_start rejected: modules must be up to 12 names of letters, digits and _ . + / -');
  if (conda_env != null && !RE_CONDA_ENV.test(conda_env)) return refuseText('session_start rejected: conda_env has characters that are not allowed');
  const wait = wait_s ?? 60;
  if (!(Number.isFinite(wait) && wait >= 1 && wait <= 300)) return refuseText('session_start rejected: wait_s must be 1 to 300');
  let rows;
  try { rows = await sessionRows(); } catch (e) { return refuseText(`session_start refused: could not read the queue (${briefSshError(e)}). Nothing was started.`); }
  const have = findSession(rows, name);
  if (!have && rows.length >= SESSION_MAX) return refuseText(`session_start refused: ${rows.length} session(s) already open (limit ${SESSION_MAX}):\n${rows.map(sessionLine).join('\n')}\nUse one of them, or session_stop one first. Nothing was started.`);
  let id = have?.id ?? null; let note = have ? `Session ${name} is already open: job ${have.id}.` : '';
  if (!have) {
    const time = (res.time ?? '00:30:00').trim();
    const secs = parseSlurmTime(time);
    if (!(secs > 0)) return refuseText('session_start rejected: time must be greater than zero');
    const sub = await submitCore({ ...res, time, script: `echo "slurm-mcp session ${name} holding $(hostname -s)"; sleep ${secs}`, job_name: `sess-${name}`, request_id: `sess-${name}`, preamble: false });
    const text = sub?.content?.[0]?.text ?? '';
    const m = /Submitted batch job (\d+)/.exec(text) || /request \S+ is already job (\d+)/.exec(text);
    if (sub?.isError || !m) return sub;
    id = m[1]; note = `Session ${name} requested: job ${id}.`;
  }
  const sessions = loadSessions();
  const startedAt = Date.now();
  sessions[sessKey(id)] = { name, modules: modules ?? [], conda_env: conda_env ?? null, cwd: null, at: new Date().toISOString() };
  try { saveSessions(sessions); } catch (e) { logDebug(`sessions write failed: ${e.message}`); }
  // Wait for the node: the holder is RUNNING when the allocation exists.
  const deadline = startedAt + wait * 1000; let cur = findSession(rows, id);
  for (;;) {
    try { cur = findSession(await sessionRows(), id); } catch { /* retried until the deadline */ }
    if (cur?.state === 'RUNNING' || (!cur && Date.now() - startedAt > 15000) || Date.now() >= deadline) break;
    await sleepMs(Math.min(3000, Math.max(250, deadline - Date.now())));
  }
  if (cur?.state === 'RUNNING') {
    // Capture the environment ONCE (login shell + modules + conda), on the node, into a node-local file. Every session_exec then sources it
    // instead of running a login shell, `module load` and `conda activate` again: about 4 s saved per command on Oscar (measured).
    let envNote = '';
    const envFile = `/tmp/slurm-mcp-sess-${id}.env`;
    const pre = [
      ...(modules?.length ? [`module load ${modules.join(' ')} || { echo "slurm-mcp: module load failed: ${modules.join(' ')}" >&2; exit 97; }`] : []),
      ...(conda_env ? [`eval "$(conda shell.bash hook)" && conda activate '${conda_env}' || { echo "slurm-mcp: conda env not found: ${conda_env}" >&2; exit 98; }`] : []),
    ];
    const capture = [
      ...pre,
      `{ export -p | grep -Ev '^declare -x (PWD|OLDPWD|SHLVL|_|TERM|SLURM_[A-Z_]*)='; for f in $(declare -F | awk '{print $3}' | grep -E '^(_*module|_*ml|_*conda|_*lmod|clearMT|clearLMOD)'); do declare -f "$f"; done; } > '${envFile}'`,
    ].join('\n');
    try {
      const out = await sshExec(`TERM=dumb srun --jobid=${id} --overlap --nodes=1 --ntasks=1 bash -l -c "$(printf %s '${Buffer.from(capture).toString('base64')}' | base64 -d)" 2>&1; echo "__SM_RC__=$?"`, 120000);
      const rc = /__SM_RC__=(\d+)/.exec(out)?.[1];
      if (rc === '0') { sessions[sessKey(id)].envfile = envFile; saveSessions(sessions); } else envNote = `\n⚠ The environment could not be prepared (${out.replace(/__SM_RC__=\d+/, '').replace(/^TERM environment variable not set\.\n?/gm, '').trim().slice(0, 300) || `exit ${rc}`}). The session is open; fix the name and open a new one, or commands run in a plain login shell (slow).`;
    } catch (e) { envNote = `\n⚠ The environment could not be prepared (${briefSshError(e)}); commands will run in a plain login shell (slow).`; }
    return { content: [{ type: 'text', text: `${note}\nRUNNING on ${cur.node}, ${cur.left} left.${envNote} Run commands with session_exec session:"${name}". End it with session_stop when finished (it ends by itself at the time limit).` }] };
  }
  if (!cur) return refuseText(`${note}\nThe holder job is not in the queue any more: it may have failed to start. Check job_result ${id}.`);
  return { content: [{ type: 'text', text: `${note}\nStill ${cur.state} after ${wait} s (the queue is busy). The session keeps waiting: call session_list, then session_exec once it is RUNNING. session_stop cancels it.` }] };
});

server.tool('session_exec', 'Run ONE command in an open session, on its compute node, and return its output and exit code. Each call is a fresh bash (login shell with the session\'s modules / conda env applied): variables and background jobs do not carry over, but the working directory does. Put several steps in one command with && or ;. A command that exceeds timeout_s is killed (exit 124).', {
  session: z.string().describe('Session name or job id (see session_list)'),
  command: z.string().describe('Shell command(s) to run on the node'),
  timeout_s: z.number().optional().describe(`Kill the command after this many seconds (1-${SESSION_EXEC_MAX_S}, default 120)`),
  cwd: z.string().optional().describe('Directory to run in (absolute). Default: where the last command in this session ended, else the workdir, else your home.'),
}, async (args) => {
  const t = args.timeout_s ?? 120;
  if (!(Number.isFinite(t) && t >= 1 && t <= SESSION_EXEC_MAX_S)) return refuseText(`session_exec rejected: timeout_s must be 1 to ${SESSION_EXEC_MAX_S}`);
  if (!args.command.trim()) return refuseText('session_exec rejected: command is empty');
  if (args.command.length > 20000) return refuseText('session_exec rejected: command is longer than 20000 characters; put the long part in a file and run that');
  if (args.cwd != null && (!args.cwd.startsWith('/') || /[\u0000-\u001f\u007f']/.test(args.cwd))) return refuseText('session_exec rejected: cwd must be an absolute path without quotes');
  if (AGENT_MODE && args.cwd != null) { const _e = await agentRemoteRealErr(args.cwd); if (_e) return refuseText(`session_exec rejected: ${_e}`); }
  let rows;
  try { rows = await sessionRows(); } catch (e) { return refuseText(`session_exec refused: could not read the queue (${briefSshError(e)}). The command was NOT run.`); }
  const s = findSession(rows, args.session);
  if (!s) return refuseText(`session_exec: no open session "${args.session}" (it may have reached its time limit). ${rows.length ? `Open: ${rows.map((r) => r.name).join(', ')}.` : 'None open.'} Start one with session_start. The command was NOT run.`);
  if (s.state !== 'RUNNING') return refuseText(`session_exec: session ${s.name} is ${s.state}, not RUNNING yet. The command was NOT run. Wait, then call again.`);
  const sessions = loadSessions(); const rec = sessions[sessKey(s.id)] ?? { modules: [], conda_env: null, cwd: null };
  const node = s.node.replace(/\..*$/, '');
  if (!/^[\w.-]{1,64}$/.test(node)) return refuseText(`session_exec refused: the node name "${s.node}" is not usable for the location check. The command was NOT run.`);
  const startDir = args.cwd ?? rec.cwd ?? effectiveWorkdir() ?? null;
  const pre = [];
  if (rec.envfile) pre.push(`. '${rec.envfile}' 2>/dev/null || { echo "slurm-mcp: the session environment file is missing; stop and start the session again" >&2; exit 96; }`);
  else if (rec.modules?.length) pre.push(`module load ${rec.modules.join(' ')} || { echo "slurm-mcp: module load failed: ${rec.modules.join(' ')}" >&2; exit 97; }`);
  if (!rec.envfile && rec.conda_env) pre.push(`eval "$(conda shell.bash hook)" && conda activate '${rec.conda_env}' || { echo "slurm-mcp: conda env not found: ${rec.conda_env}" >&2; exit 98; }`);
  // The location check runs first: the command must be on the allocated node, never the login node.
  const inner = [
    `[ "$(hostname -s)" = '${node}' ] || { echo "__SM_WRONGHOST__=$(hostname -s)"; exit 99; }`,
    ...pre,
    startDir ? `cd -- '${startDir.replace(/'/g, "'\\''")}' 2>/dev/null || echo "slurm-mcp: cannot cd to the saved directory; staying in $PWD" >&2` : ':',
    `trap 'echo "__SM_CWD__=$PWD"' EXIT`, // prints where the command ended, also after its own "exit N"
    args.command,
  ].join('\n');
  const b64 = Buffer.from(inner).toString('base64');
  const remote = `TERM=dumb srun --jobid=${s.id} --overlap --nodes=1 --ntasks=1 timeout -k 5 ${t} bash ${rec.envfile ? '--noprofile --norc' : '-l'} -c "$(printf %s '${b64}' | base64 -d)" 2>&1; echo "__SM_RC__=$?"`;
  const t0 = Date.now();
  let raw;
  try { raw = await sshExec(remote, (t + 30) * 1000, { maxBuffer: 8 * 1024 * 1024 }); } catch (e) {
    return refuseText(`session_exec: the connection failed (${briefSshError(e)}). The command may or may not have run: check the session with session_list before repeating anything that is not safe to repeat.`);
  }
  raw = raw.replace(/\u001b\[[0-9;]*[A-Za-z]/g, '');
  const rcM = /__SM_RC__=(\d+)\s*$/.exec(raw); const rc = rcM ? Number(rcM[1]) : null;
  const wrong = /__SM_WRONGHOST__=(\S+)/.exec(raw);
  if (wrong) return refuseText(`session_exec REFUSED: the step ran on ${wrong[1]}, not on the allocated node ${node}. The command was NOT run.`);
  const cwdM = /__SM_CWD__=(.*)$/m.exec(raw);
  if (cwdM) { sessions[sessKey(s.id)] = { ...rec, cwd: cwdM[1].trim() }; try { saveSessions(sessions); } catch { /* the cwd is a convenience */ } }
  // site login-shell noise and srun's own "Exited with exit code" line (the exit code is in the first line of this reply)
  let body = raw.replace(/^__SM_CWD__=.*\n?/m, '').replace(/__SM_RC__=\d+\s*$/, '').replace(/^TERM environment variable not set\.\n?/gm, '').replace(/^srun: error: \S+: task \d+: Exited with exit code \d+\n?/gm, '').replace(/\n+$/, '');
  if (body.length > SESSION_OUT_MAX) body = `${body.slice(0, SESSION_OUT_MAX / 2)}\n... [${body.length - SESSION_OUT_MAX} characters cut] ...\n${body.slice(-SESSION_OUT_MAX / 2)}`;
  const secs = ((Date.now() - t0) / 1000).toFixed(1);
  const head = rc === 0 ? `exit 0 on ${node} (${secs} s)` : rc === 124 ? `TIMED OUT after ${t} s on ${node}: the command was killed (exit 124)` : rc === null ? `exit status unknown on ${node} (${secs} s): the output may be cut` : `exit ${rc} on ${node} (${secs} s)`;
  return { content: [{ type: 'text', text: `${head}${cwdM ? `\ncwd ${cwdM[1].trim()}` : ''}\n${body}` }], ...(rc === 0 ? {} : { isError: true }) };
});

server.tool('session_list', 'List your open sessions: name, job id, state, node, time left. Read-only.', {}, async () => {
  try {
    const rows = await sessionRows();
    return { content: [{ type: 'text', text: rows.length ? rows.map(sessionLine).join('\n') : 'No open sessions. Start one with session_start.' }] };
  } catch (e) { return refuseText(`session_list failed: ${briefSshError(e)}`); }
});

server.tool('session_stop', 'End a session: sends the cancel for its holder job. The scheduler may list the job as COMPLETING for a minute or two before the node is free; wait=true polls until it has left the queue. Only sessions this tool started can be stopped.', {
  session: z.string().describe('Session name or job id (see session_list)'),
  wait: z.boolean().optional().default(false).describe('Poll the queue until the job has left it (at most wait_s seconds)'),
  wait_s: z.number().int().min(5).max(300).optional().default(120).describe('Most seconds to wait when wait=true (default 120)'),
}, async ({ session, wait, wait_s }) => {
  let rows;
  try { rows = await sessionRows(); } catch (e) { return refuseText(`session_stop failed: could not read the queue (${briefSshError(e)}). Nothing was cancelled.`); }
  const s = findSession(rows, session);
  if (!s) return refuseText(`session_stop: no open session "${session}". ${rows.length ? `Open: ${rows.map((r) => r.name).join(', ')}.` : 'None open.'} Nothing was cancelled.`);
  try { await sshExec(`scancel '${s.id}'`, 20000); } catch (e) { return refuseText(`session_stop failed: ${briefSshError(e)}`); }
  try { const d = loadSessions(); delete d[sessKey(s.id)]; saveSessions(d); } catch { /* the record is only a cache */ }
  try { removeWatch(s.id, SSH_HOST); } catch { /* no watch is fine */ }
  const sent = `Session ${s.name} (job ${s.id}): cancel sent.`;
  if (!wait) return { content: [{ type: 'text', text: `${sent} The scheduler may list the job as COMPLETING for a minute or two; the node is free when it has left the queue (session_stop with wait=true polls for it).` }] };
  const pollMs = Number(process.env.SLURM_MCP_STOP_POLL_MS) > 0 ? Number(process.env.SLURM_MCP_STOP_POLL_MS) : 5000;
  const t0 = Date.now();
  while (Date.now() - t0 < wait_s * 1000) {
    let now;
    try { now = await sessionRows(); } catch (e) { return { content: [{ type: 'text', text: `${sent} Could not read the queue to confirm (${briefSshError(e)}).` }], isError: true }; }
    if (!now.some((r) => String(r.id) === String(s.id))) return { content: [{ type: 'text', text: `${sent} The job left the queue after ${Math.round((Date.now() - t0) / 1000)} s: the node is free.` }] };
    await new Promise((r) => setTimeout(r, pollMs));
  }
  return { content: [{ type: 'text', text: `${sent} After ${wait_s} s the job is still in the queue (COMPLETING). Check with session_list.` }] };
});

server.tool('cluster_snapshot', 'One-call state of your work on the cluster: running and pending jobs (time left, CPUs, memory, QoS, node or pending reason), usage against the QoS pool and your per-user cap, and ⚠ warnings (pool nearly full, job that will never start, failed query). Read-only. Call it before submitting a batch.', {}, async () => {
  const text = await snapshotText(null);
  return { content: [{ type: 'text', text }], ...(text.startsWith('=== state snapshot unavailable') || text.includes('Running: unknown') ? { isError: true } : {}) };
});

async function jobResultText(jid) {
  const pattern = lookupOutputPattern(jid);
  const logPath = pattern ? expandLogPattern(pattern, jid) : null;
  const rec = ledger.all().filter((r) => r.host === SSH_HOST && String(r.jobId) === baseJobId(jid)).pop();
  const exitPath = rec?.outputDir ? exitRecordPath(rec.outputDir, jid) : null;
  // A job that just finished can show only the head of its log for a moment (network file system): read again, twice at most.
  const retryMs = Number(process.env.HPC_LOG_RETRY_MS) || 2000;
  let parsed;
  for (let attempt = 0; ; attempt++) {
    parsed = parseResult(await sshExec(buildResultCommand({ jobId: jid, logPath, exitPath }), 20000));
    if (attempt < 2 && logLooksIncomplete(parsed, !!rec)) { await sleepMs(retryMs); continue; }
    break;
  }
  const r = diagnose(parsed, { jobId: jid, logExpected: !!logPath, exitExpected: !!rec, logIncomplete: logLooksIncomplete(parsed, !!rec) });
  const text = HPC_HOSTS.length > 1 ? r.text.replace(`=== job ${jid} result ===`, `=== job ${jid} result (on ${SSH_HOST}) ===`) : r.text;
  return text + (logPath ? '' : `\nLog path unknown for this job: use slurm_logs ${jid}.`);
}

server.tool('job_result', 'Verdict for a finished job in one call: exit code and reason (TIMEOUT, OUT_OF_MEMORY, killed by a signal, node failure), runtime and memory used vs requested, the exit record the job wrote, and the last log lines, with ⚠ flags for jobs that "completed" but probably did nothing (finished in seconds, empty log, an error in the log tail). Read-only. Call it when a job finishes, before trusting its output.', {
  job_id: z.string().describe('Job ID "12345", or one array task "12345_3"'),
}, async (args) => {
  try {
    const jid = validateJobId(args.job_id);
    if (!/^\d+(?:_\d+)?$/.test(jid)) return refuseText('job_result takes a plain job id or one array task ("12345_3")');
    { const _r = await agentOwnershipRefusal('job_result', jid); if (_r) return _r; }
    return { content: [{ type: 'text', text: await jobResultText(jid) }] };
  } catch (e) {
    return refuseText(`job_result failed: ${briefSshError(e)}`);
  }
});


async function waitForJob(jid, timeoutS) {
  const t = Number(timeoutS ?? 45);
  if (!Number.isFinite(t) || t < 1 || t > WAIT_MAX_S) return refuseText(`job_wait: timeout_s must be a number from 1 to ${WAIT_MAX_S}`);
  const host = SSH_HOST; // job ids repeat across clusters: every poll and the verdict must go to the cluster this call started on
  const switched = () => (SSH_HOST !== host ? refuseText(`job_wait stopped: the active cluster changed from ${host} to ${SSH_HOST} during the wait. Job ${jid} is on ${host}: switch back, then call job_wait again.`) : null);
  const t0 = Date.now();
  const deadline = t0 + t * 1000;
  const stepMs = Number(process.env.HPC_WAIT_POLL_MS) || 3000; // first poll interval; grows to 10x
  const absentMs = Number(process.env.HPC_WAIT_ABSENT_MS) || 20000;
  let delay = stepMs; let errors = 0; let unseen = 0; let sum = null; let queued = null; let lastErr = null; let noAcct = false; let lastUnits = null;
  const known = ledger.owns(host, jid); // a job this tool submitted exists: accounting lag must never turn it into "unknown job"
  for (;;) {
    { const sw = switched(); if (sw) return sw; }
    sum = null; queued = null;
    try {
      if (!noAcct) {
        const out = await sshExec(`sacct -j ${jid} -X --format=JobID%-20,State -P -n`, 15000, { maxBuffer: SACCT_MAX_BUFFER });
        const units = [...aggregateSacctRows(out).values()][0];
        if (units && units.size) { sum = summarizeJobRows(units); lastUnits = units; }
      }
      if (!sum) { // accounting lags behind sbatch, or this site has none: the queue answers for a job that is still active
        try {
          const q = (await sshExec(`squeue -h -r -j ${jid} -o '%T'`, 15000)).split('\n').map((x) => x.trim()).filter(Boolean);
          if (q.length) queued = q.find((x) => x === 'RUNNING') || q[0];
        } catch (e) { if (!/invalid job id/i.test(`${e?.stderr ?? ''}${e?.message ?? ''}`)) throw e; }
      }
      errors = 0; lastErr = null;
    } catch (e) {
      const txt = `${e?.stderr ?? ''}${e?.message ?? ''}`;
      if (!noAcct && SACCT_UNAVAILABLE_RE.test(txt)) { noAcct = true; continue; } // no accounting here: use the queue from now on
      lastErr = briefSshError(e);
      if (++errors >= 6) return refuseText(`job_wait: the cluster could not be queried 6 times in a row (${lastErr}). The job may still be running.${/master|reconnect|connection/i.test(lastErr) ? '' : ` Check slurm_status ${jid}.`}`);
    }
    if (sum?.allDone) break;
    if (noAcct && !queued && !lastErr) break; // no accounting, and the queue no longer lists the job: it has ended
    if (!sum && !queued && !lastErr) {
      // Not in accounting and not in the queue. Right after sbatch that is lag; after a while it means "unknown job".
      if (++unseen >= 4 && !known && Date.now() - t0 >= absentMs) return refuseText(`job_wait: neither Slurm accounting nor the queue knows job ${jid} on ${host}. It may not exist on this cluster: check slurm_status ${jid}.`);
    } else unseen = 0;
    const remaining = deadline - Date.now();
    if (remaining <= 0) {
      const st = sum ? (sum.isArray ? `${sum.ok + sum.failed} of ${sum.total} tasks finished${sum.running ? ', some running' : ''}` : baseState(sum.states[0])) : (queued ? `${queued}${noAcct ? ' (from the queue: this site has no accounting)' : ''}` : 'not yet reported');
      return { content: [{ type: 'text', text: `STILL NOT FINISHED after ${Math.round((Date.now() - t0) / 1000)} s: job ${jid}: ${st}. This wait did not change the job. Call job_wait ${jid} again, or slurm_status ${jid}.` }] };
    }
    await sleepMs(Math.min(delay, remaining));
    delay = Math.min(delay * 1.5, stepMs * 10);
  }
  { const sw = switched(); if (sw) return sw; }
  // Only a whole job or array ends its watch: waiting on one array task must not silence the notice for the others.
  if (/^\d+$/.test(jid)) { try { removeWatch(jid, host); } catch { /* the watch notice would only repeat what this call returns */ } }
  if (sum?.isArray) {
    const kinds = [...sum.failedKinds].map(([k, n]) => `${k}×${n}`).join(', ');
    const bad = sum.failed > 0;
    const failedTasks = [...(lastUnits ?? [])].filter(([, st]) => isTerminalState(st) && baseState(st) !== 'COMPLETED').map(([k, st]) => `${k} ${baseState(st)}`);
    const shown = failedTasks.slice(0, 15).join(', ') + (failedTasks.length > 15 ? `, ... (${failedTasks.length - 15} more)` : '');
    const single = jid.includes('_');
    return { content: [{ type: 'text', text: `=== ${single ? 'job' : 'array'} ${jid} finished ===\nVerdict: ${sum.ok} ok / ${sum.failed} failed${kinds ? ` (${kinds})` : ''} of ${sum.total} tasks${bad ? `\nFailed tasks: ${shown}\n⚠ some tasks did not complete: call job_result ${jid}_<task number> for the reason (exit code, memory, log tail).` : (single ? '' : `\nEach task still needs a look: job_result ${jid}_<task number> checks one for "completed but did nothing".`)}` }], ...(bad ? { isError: true } : {}) };
  }
  return { content: [{ type: 'text', text: await jobResultText(jid) }] };
}

server.tool('job_wait', `Block until a job has finished, then return its verdict (same text as job_result). One call replaces a polling loop. For an array, waits for EVERY task and returns the ok/failed tally. If the job is still running after timeout_s (default 45, max ${WAIT_MAX_S}), it returns the current state and the job is unaffected: call job_wait again. Works on sites without accounting (it asks the queue instead). Read-only.`, {
  job_id: z.string().describe('Job ID "12345" (a whole array too), or one array task "12345_3"'),
  timeout_s: z.number().optional().describe(`Longest wait in this call, 1-${WAIT_MAX_S} seconds (default 45: many clients cancel a tool call after about 60 s)`),
}, async (args) => {
  try {
    const jid = validateJobId(args.job_id);
    if (!/^\d+(?:_\d+)?$/.test(jid)) return refuseText('job_wait takes a plain job id or one array task ("12345_3")');
    { const _r = await agentOwnershipRefusal('job_wait', jid); if (_r) return _r; }
    return await waitForJob(jid, args.timeout_s);
  } catch (e) {
    return refuseText(`job_wait failed: ${briefSshError(e)}`);
  }
});

server.tool('cluster_info', 'Get HPC cluster partitions, queue load, your jobs, and per-user partition limits (MaxTime / MaxJobsPU / MaxTRESPU) — check before choosing a partition for parallel work', {}, async () => {
  try {
    const host = await sshExec('hostname', 10000);
    const partitions = await sshExec('sinfo -s', 15000);
    const jobs = await sshExec(`squeue -u ${shq(SSH_USER)}`, 15000);
    const out = [
      '=== Host ===',
      host || '(unknown)',
      '',
      '=== Partitions ===',
      partitions || '(no output)',
      '',
      '=== Your Jobs ===',
      jobs || '(no output)',
    ].join('\n');

    // Queue wait estimation
    let queueInfo = '';
    try {
      const pending = (await sshExec(`squeue -t PENDING -h | wc -l`, 10000)).trim();
      const running = (await sshExec(`squeue -t RUNNING -h | wc -l`, 10000)).trim();
      queueInfo = `\n=== Queue Estimate ===\nRunning: ${running} jobs\nPending: ${pending} jobs`;
      if (parseInt(pending) > 50) queueInfo += '\n⚠️ High queue load — expect longer wait times';
    } catch { /* non-fatal */ }

    // Per-user caps are what decide whether N submissions run in parallel;
    // sinfo does not show them.
    let limitsInfo = '';
    try {
      const all = await loadPartitionLimitsForHost();
      const rows = all.map(p =>
        p.qosUnavailable
        ? `${p.partition}: MaxTime=${p.maxTime ?? 'n/a'} (QoS limits unavailable)`
        : `${p.partition}: MaxTime=${p.maxTime ?? 'n/a'} MaxJobsPU=${p.maxJobsPU ?? 'n/a'}` +
          (p.maxSubmitPU != null ? ` MaxSubmitPU=${p.maxSubmitPU}` : '') +
          ` MaxTRESPU=${p.maxTRESPU || 'none'}` + (p.qos ? ` (QoS ${p.qos})` : ''));
      const qosNote = all.some(p => p.qosUnavailable) ? '\nQoS limits unavailable (sacctmgr query failed); per-user caps are not shown.' : '';
      limitsInfo = `\n\n=== ${LIMITS_TITLE} ===\n${rows.join('\n')}${qosNote}`;
    } catch (err) {
      limitsInfo = `\n\n=== ${LIMITS_TITLE} ===\n(unavailable: ${String(err?.message ?? err).split('\n')[0]})`;
    }

    return { content: [{ type: 'text', text: out + queueInfo + limitsInfo }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('cluster_switch', 'Switch active HPC cluster (when multiple clusters configured)', {
  host: z.string().optional().describe('Cluster host name to switch to. Omit to list available clusters.'),
}, async (args) => {
  if (!args.host) {
    const list = HPC_HOSTS.map((h, i) => `  ${h === SSH_HOST ? '→' : ' '} ${h}${i === 0 ? ' (default)' : ''}`).join('\n');
    return { content: [{ type: 'text', text: `Available clusters:\n${list}\n\nActive: ${SSH_HOST}` }] };
  }
  if (!HPC_HOSTS.includes(args.host)) {
    return { content: [{ type: 'text', text: `Unknown cluster: ${args.host}. Available: ${HPC_HOSTS.join(', ')}` }], isError: true };
  }
  const prevHost = SSH_HOST;
  const switched = switchCluster(args.host);
  let warning = '';
  try {
    // Why: this referenced an undefined WATCH_FILE and treated the watch array
    // as an object, so the warning never fired. Watches carry `host` (absent on
    // pre-multi-cluster entries → first host) and are removed when finished.
    const activeCount = loadWatches()
      .filter(w => w.tty === windowTty && (w.host || HPC_HOSTS[0]) === prevHost).length;
    if (activeCount > 0) {
      warning = `\n⚠️ ${activeCount} active job watch(es) from ${prevHost} — they will continue polling the previous cluster.`;
    }
  } catch { /* no watches */ }
  return { content: [{ type: 'text', text: `Switched to cluster: ${switched}${warning}` }] };
});

// sacct rows "JobID|JobName|Partition|Elapsed|MaxRSS|ReqMem|ReqTRES|State"
// → totals. Jobs are counted on their allocation row; peak memory is the max
// MaxRSS over ALL rows of a job, because MaxRSS is only filled on the step
// rows (.batch/.extern) — skipping steps made the peak always 0.
function summarizeResourceReport(raw) {
  const jobs = new Map();
  for (const line of String(raw || '').split('\n')) {
    if (!line.trim()) continue;
    const parts = line.split('|').map(x => x.trim());
    const id = parts[0] || '';
    const key = id.split('.')[0];
    if (!key) continue;
    if (!jobs.has(key)) jobs.set(key, { main: null, rssMB: 0 });
    const j = jobs.get(key);
    if (!id.includes('.')) j.main = parts;
    const rss = parseMemToMB(parts[4]);
    if (rss != null) j.rssMB = Math.max(j.rssMB, rss);
  }
  let totalJobs = 0, completed = 0, failed = 0, totalTimeSec = 0, maxMB = 0, gpuJobs = 0;
  for (const j of jobs.values()) {
    if (!j.main) continue; // steps without their allocation row (outside the window)
    const parts = j.main;
    const state = baseState(parts[7]);
    totalJobs++;
    if (state === 'COMPLETED') completed++;
    if (state === 'FAILED' || state === 'TIMEOUT' || state === 'OUT_OF_MEMORY') failed++;
    totalTimeSec += parseElapsed(parts[3] || '');
    maxMB = Math.max(maxMB, j.rssMB);
    if ((parts[6] || '').includes('gpu')) gpuJobs++;
  }
  return { totalJobs, completed, failed, totalTimeSec, maxMemGB: maxMB / 1024, gpuJobs };
}

server.tool('resource_report', 'Summarize resource usage over a time period', {
  days: z.number().min(0).max(3650).optional().default(7).describe('Number of days to look back (default 7)'),
  format: z.enum(['text', 'csv']).optional().default('text').describe('text = readable summary; csv = one row per job'),
}, async (args) => {
  try {
    const raw = await sshExec(
      `sacct -u ${shq(SSH_USER)} --format=JobID%-20,JobName%-30,Partition,Elapsed,MaxRSS,ReqMem,ReqTRES,State -P -S ${sacctSinceDate(args.days)} -n`,
      20000
    );
    if (!raw) return { content: [{ type: 'text', text: 'No jobs found in the specified period.' }] };

    const lines = raw.split('\n').filter(l => l.trim());
    const s = summarizeResourceReport(raw);
    const { totalJobs, completed, failed, totalTimeSec, maxMemGB, gpuJobs } = s;

    const totalH = (totalTimeSec / 3600).toFixed(1);

    if (args.format === 'csv') {
      return { content: [{ type: 'text', text: raw }] };
    }

    const report = [
      `📊 Resource Report (last ${args.days} days)`,
      ``,
      `Jobs: ${totalJobs} total, ${completed} completed, ${failed} failed`,
      `Total compute time: ${totalH} hours`,
      `GPU jobs: ${gpuJobs}`,
      `Peak memory: ${maxMemGB.toFixed(1)} GB`,
      ``,
      `Recent jobs:`,
      raw.split('\n').slice(0, 20).join('\n'),
      lines.length > 20 ? `... (${lines.length - 20} more)` : '',
    ].join('\n');

    return { content: [{ type: 'text', text: report }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Report failed: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// --- File Sync ---
// (UNSAFE_PATH / validatePath are defined at the top: env validation uses them.)

// rsync is spawned without a shell, so "~/x" would be a literal directory
// named "~" under the server's cwd. Expand "~" and "~/..." here; "~user"
// forms are left as-is (rejected as not absolute).
function expandLocalHome(p) {
  if (p === '~') return homedir();
  // Not path.join: it would drop a trailing "/", which changes rsync semantics.
  if (p.startsWith('~/')) return `${homedir().replace(/\/+$/, '')}/${p.slice(2)}`;
  return p;
}

// -s (--protect-args): the remote path is sent to the remote rsync without
// being word-split or glob-expanded by the remote shell. openrsync (the macOS
// default /usr/bin/rsync since 15.x) rejects -s, so support is probed once
// locally (`rsync -s --version`, no network); without it remote_path's
// whitelist (no whitespace, no shell metacharacters) is the only guard.
let rsyncProtectArgs = null;
function rsyncSupportsProtectArgs() {
  if (rsyncProtectArgs == null) {
    const r = spawnSync('rsync', ['-s', '--version'], { timeout: 3000, stdio: ['ignore', 'ignore', 'ignore'] });
    rsyncProtectArgs = r.status === 0;
    if (!rsyncProtectArgs) logDebug('local rsync has no -s (protect-args), e.g. openrsync; relying on the remote_path whitelist');
  }
  return rsyncProtectArgs;
}

server.tool('sync_files', 'Sync files between local and HPC via rsync', {
  direction: z.enum(['upload', 'download']).describe('upload = this computer to the cluster; download = cluster to this computer'),
  local_path: z.string().describe('Local absolute path'),
  remote_path: z.string().describe('Remote path on HPC (use ~ for home)'),
  delete: z.boolean().optional().default(false).describe('rsync --delete: remove files at the destination that are not at the source. Refused in agent mode'),
}, async (args) => {
  { const _e = (await agentRemoteRealErr(args.remote_path)) || agentLocalErr(expandLocalHome(args.local_path)) || (AGENT_MODE && args.delete ? 'agent mode: sync_files delete is not allowed' : null); if (_e) return refuseText(_e); }
  const localErr = validatePath(args.local_path, 'local_path');
  if (localErr) return { content: [{ type: 'text', text: localErr }], isError: true };
  // Whitespace is rejected in remote_path (like the other UNSAFE_PATH
  // characters): without protect-args (-s) the remote shell splits it, and
  // openrsync (macOS default) has no -s.
  // Why the allowlist (beyond UNSAFE_PATH): without protect-args the remote
  // shell expands quotes and globs in the path — `/data/""` becomes /data/ and
  // `--delete` would then prune the wrong directory (final-review finding).
  const remoteErr = validatePath(args.remote_path, 'remote_path')
    || (/\s/.test(args.remote_path) ? 'remote_path contains whitespace' : null)
    || (!RE_REMOTE_PATH.test(args.remote_path) ? 'remote_path may only contain letters, digits, and . / _ - + @ : , = ~ (no quotes, spaces or glob characters)' : null);
  if (remoteErr) return { content: [{ type: 'text', text: remoteErr }], isError: true };
  const localPath = expandLocalHome(args.local_path);
  if (!localPath.startsWith('/')) {
    return { content: [{ type: 'text', text: 'local_path must be an absolute path (a leading ~/ is expanded to your home)' }], isError: true };
  }
  // Same guard as sshExec: rsync spawns ssh underneath — with a dead master
  // it would burn a doomed (Duo-required) auth attempt against the bastion.
  const mode = probeMaster(SSH_HOST).state;
  if (mode === 'dead') {
    return { content: [{ type: 'text', text: `SSH master connection to ${SSH_HOST} is dead. Run \`ssh ${SSH_HOST}\` interactively in a terminal once (needs Duo), then retry.` }], isError: true };
  }
  // Same ssh options for the rsync spawns as sshExec (BatchMode, and
  // ProxyCommand=false in ControlMaster mode); refused locally when the
  // ControlPath cannot be pinned (see sshOptsFor).
  let baseArgs;
  try { baseArgs = sshBaseArgs(mode, SSH_HOST); } catch (e) {
    return { content: [{ type: 'text', text: `Sync failed: ${String(e?.message ?? e)}` }], isError: true };
  }
  const rsyncArgs = ['-avz', '--partial', ...(rsyncSupportsProtectArgs() ? ['-s'] : []), '-e', rsyncSshCommand(baseArgs)];
  if (args.delete) rsyncArgs.push('--delete');
  // "--" ends option parsing: a path can never be read as an rsync option.
  if (args.direction === 'upload') {
    rsyncArgs.push('--', localPath, `${SSH_HOST}:${args.remote_path}`);
  } else {
    rsyncArgs.push('--', `${SSH_HOST}:${args.remote_path}`, localPath);
  }
  try {
    const out = withBusyHeartbeat(300000, () => execFileSync('rsync', rsyncArgs, {
      timeout: 300000, encoding: 'utf8', stdio: ['pipe', 'pipe', 'pipe'], maxBuffer: 5 * 1024 * 1024,
    }).trim());
    return { content: [{ type: 'text', text: out }] };
  } catch (e) {
    return { content: [{ type: 'text', text: syncFailureText(e) }], isError: true };
  }
});

// The cause first: rsync's exit code and the end of its stderr; the command line (ssh options, ControlPath) last, shortened.
function syncFailureText(e) {
  const stderr = String(e?.stderr ?? '').split('\n').map((l) => l.trim()).filter(Boolean);
  const cause = stderr.length ? stderr.slice(-4).join('\n') : String(e?.message ?? e).split('\n')[0].replace(/^Command failed: /, '').slice(0, 300);
  const code = e?.status != null ? ` (rsync exit ${e.status})` : (e?.code === 'ETIMEDOUT' ? ' (timed out after 300 s)' : '');
  const cmd = /^Command failed: (.*)$/m.exec(String(e?.message ?? ''))?.[1];
  return `Sync failed${code}:\n${cause}${cmd ? `\nCommand: ${cmd.length > 200 ? `${cmd.slice(0, 200)} ...` : cmd}` : ''}`;
}

// --- tmux ---

// Session name sanitizer: only allow alphanumeric, dash, underscore
const SAFE_SESSION = /^[a-zA-Z0-9_-]+$/;
function validateSession(s) {
  if (!SAFE_SESSION.test(s)) throw new Error(`Invalid session name: ${s} (only a-z, 0-9, _, - allowed)`);
  return s;
}

// tmux key names that terminal_send forwards as keys (not literal text).
// "Ctrl-C" style is accepted as an alias of tmux's "C-c".
const TMUX_KEY_RE = /^(Enter|Tab|BTab|Escape|Space|BSpace|Up|Down|Left|Right|Home|End|PageUp|PageDown|PPage|NPage|Insert|IC|Delete|DC|F([1-9]|1[0-2])|[CMS]-.)$/;
function tmuxKeyName(keys) {
  const alias = String(keys).match(/^Ctrl-(.)$/i);
  if (alias) return `C-${alias[1].toLowerCase()}`;
  return TMUX_KEY_RE.test(keys) ? keys : null;
}

// Arguments for `tmux send-keys` into session `s`. Text is sent with
// `-l --`: literal (no key-name lookup, so "Enter" inside a command is typed,
// not pressed) and never parsed as a send-keys option even when it starts
// with "-" (tmux ≥ 1.x accepts "--"; verified on tmux 3.7c).
function sendKeysArgs(s, text, { key = false } = {}) {
  return key ? ['send-keys', '-t', s, '--', text] : ['send-keys', '-t', s, '-l', '--', text];
}

function tmuxExec(tmuxArgs, timeout = 5000) {
  return execFileSync('tmux', tmuxArgs, {
    timeout, encoding: 'utf8', stdio: ['pipe', 'pipe', 'pipe'], maxBuffer: 5 * 1024 * 1024,
  }).trim();
}

server.tool('terminal_start', 'Start a tmux session', {
  session: z.string().optional().default('hpc'),
  command: z.string().optional().describe('Initial command (e.g. "ssh hpc-host")'),
}, async (args) => {
  try {
    const s = validateSession(args.session);
    try { tmuxExec(['kill-session', '-t', s], 3000); } catch { /* ignore */ }
    if (args.command) {
      tmuxExec(['new-session', '-d', '-s', s, args.command]);
    } else {
      tmuxExec(['new-session', '-d', '-s', s]);
    }
    return { content: [{ type: 'text', text: `tmux session "${s}" started` }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('terminal_read', 'Read tmux terminal content', {
  session: z.string().optional().default('hpc'),
}, async (args) => {
  try {
    const s = validateSession(args.session);
    const out = tmuxExec(['capture-pane', '-t', s, '-p', '-S', '-100']);
    return { content: [{ type: 'text', text: out || '(empty)' }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('terminal_send', 'Send keys to tmux session. No heredoc or multi-line scripts.', {
  session: z.string().optional().default('hpc'),
  keys: z.string().describe('Text (typed literally) or one special key: Enter, Tab, Escape, C-c / Ctrl-C, Up, ... No heredoc (<<), no multi-line code.'),
}, async (args) => {
  if (HEREDOC_RE.test(args.keys)) {
    return { content: [{ type: 'text', text: 'BLOCKED: heredoc not allowed via terminal_send. Write local file → sync_files upload.' }], isError: true };
  }
  if (args.keys.length > 500) {
    return { content: [{ type: 'text', text: `BLOCKED: content length ${args.keys.length} exceeds limit. Write local file → sync_files upload.` }], isError: true };
  }
  try {
    const s = validateSession(args.session);
    const key = tmuxKeyName(args.keys);
    tmuxExec(key ? sendKeysArgs(s, key, { key: true }) : sendKeysArgs(s, args.keys));
    await new Promise(r => setTimeout(r, 200));
    const out = tmuxExec(['capture-pane', '-t', s, '-p', '-S', '-100']);
    return { content: [{ type: 'text', text: out || '(empty)' }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('terminal_exec', 'Run an INTERACTIVE command in tmux and return output. Only for interactive/monitoring use (top, watch, conda activate). For batch commands, use ssh_exec instead.', {
  session: z.string().optional().default('hpc'),
  command: z.string().describe('Shell command to run'),
  wait: z.number().optional().default(1000).describe('Ms to wait for output (default 1000, max 30000)'),
}, async (args) => {
  try {
    const s = validateSession(args.session);
    tmuxExec(sendKeysArgs(s, args.command));
    tmuxExec(sendKeysArgs(s, 'Enter', { key: true }));
    const wait = Math.min(args.wait ?? 1000, 30000); // cap at 30s
    await new Promise(r => setTimeout(r, wait));
    const out = tmuxExec(['capture-pane', '-t', s, '-p', '-S', '-100']);
    return { content: [{ type: 'text', text: out || '(empty)' }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('terminal_stop', 'Kill a tmux session', {
  session: z.string().optional().default('hpc'),
}, async (args) => {
  try {
    const s = validateSession(args.session);
    tmuxExec(['kill-session', '-t', s]);
    return { content: [{ type: 'text', text: `Session "${s}" stopped` }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('ssh_interactive', 'Start an interactive SSH session to HPC via tmux (for commands needing confirmation, 2FA, etc.)', {
  command: z.string().optional().describe('Command to run after connecting (optional)'),
  session: z.string().optional().default('hpc-interactive'),
}, async (args) => {
  try {
    const s = validateSession(args.session);
    // Kill existing session if any
    try { tmuxExec(['kill-session', '-t', s], 3000); } catch { /* ignore */ }

    // Start tmux with SSH
    // SSH_HOST is from env var; validate to prevent injection if ever tainted
    // "@" is kept: HPC_HOST may be "user@host". A leading "-" is stripped (it
    // is rejected at startup anyway) so it can never become an ssh option.
    const safeHost = SSH_HOST.replace(/[^a-zA-Z0-9._@-]/g, '').replace(/^-+/, '');
    tmuxExec(['new-session', '-d', '-s', s, `ssh ${safeHost}`]);

    // Wait for SSH to connect
    await new Promise(r => setTimeout(r, 2000));

    // Run command if provided
    if (args.command) {
      await new Promise(r => setTimeout(r, 1000));
      tmuxExec(sendKeysArgs(s, args.command));
      tmuxExec(sendKeysArgs(s, 'Enter', { key: true }));
      await new Promise(r => setTimeout(r, 1500));
    }

    const out = tmuxExec(['capture-pane', '-t', s, '-p', '-S', '-30']);
    return { content: [{ type: 'text', text: `Interactive session "${s}" started on ${SSH_HOST}.\nUse terminal_read/terminal_send to interact.\n\n--- Current output ---\n${out}` }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// --- HPC Guide (resource) ---

server.tool('guide', 'Read the HPC guide (experiment workflow, data, SLURM templates, plus the site-specific guide if HPC_GUIDE_EXTRA is set)', {}, async () => {
  try {
    const guidePath = join(__dirname, 'docs', 'GUIDE.md');
    let guide = readFileSync(guidePath, 'utf-8');
    // Site-specific rules (accounts, partition policy, conda envs) live outside
    // this public repo; HPC_GUIDE_EXTRA points at such a file. Read errors are
    // ignored so a missing file never breaks the generic guide.
    if (process.env.HPC_GUIDE_EXTRA) {
      try { guide += `\n\n---\n# Site-specific guide\n${readFileSync(process.env.HPC_GUIDE_EXTRA, 'utf-8')}`; }
      catch (err) { logDebug(`HPC_GUIDE_EXTRA unreadable: ${err.message}`); }
    }
    const watches = loadWatches();
    const myNotifs = loadNotifications().filter(n => n.tty === windowTty);
    const watchSection = `\n\n---\n${formatWatchStatus(watches)}\n` +
      `Pending notifications: ${myNotifs.length}`;
    return { content: [{ type: 'text', text: guide + watchSection }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Cannot read guide: ${String(e?.message ?? e)}` }], isError: true };
  }
});

server.tool('slurm_watches', 'Show active job watches and any completion notices not yet delivered. Notices are also attached to your next tool call; use this to read them without making another call', {}, async () => {
  try {
    const watches = loadWatches();
    const myWatches = watches.filter(w => w.tty === windowTty);
    const otherWatches = watches.filter(w => w.tty !== windowTty);
    const parts = [];

    // Header with tty
    parts.push(`Active SLURM Watches (tty=${windowTty}):`);

    if (myWatches.length) {
      const now = Date.now();
      for (const w of myWatches) parts.push(formatWatchLine(w, now));
    } else {
      parts.push('  (no watches for this window)');
    }

    if (otherWatches.length) {
      parts.push(`\nOther windows: ${otherWatches.length} watch(es)`);
    }

    // Clusters whose sacct reports no accounting: their watches cannot complete.
    for (const h of HPC_HOSTS) {
      const st = sacctUnavailableFor(h);
      if (st) parts.push(`\n${SACCT_UNAVAILABLE_NOTE} (${h}: ${st.reason})`);
    }

    // Polling diagnostics
    parts.push('');
    if (lastPollTime) {
      const ago = Math.round((Date.now() - new Date(lastPollTime).getTime()) / 1000);
      parts.push(`Last poll: ${lastPollTime} (${ago}s ago, #${pollCount})`);
    } else {
      parts.push('Last poll: (not yet polled)');
    }
    parts.push(`Last poll error: ${lastPollError || '(none)'}`);

    // Notifications from disk (not memory — eliminates drain race).
    // Show ALL ttys' pending notifications: a job submitted from a closed
    // session must still be discoverable here.
    const allNotifs = loadNotifications();
    if (allNotifs.length) {
      parts.push(`\nPending notifications (${allNotifs.length}):`);
      parts.push(allNotifs.map(n => `  ${n.message}${n.tty === windowTty ? '' : ` [session ${n.tty}]`}`).join('\n'));
    } else {
      parts.push('\nNo pending notifications.');
    }

    return { content: [{ type: 'text', text: parts.join('\n') }] };
  } catch (e) {
    return { content: [{ type: 'text', text: `Error reading watches: ${String(e?.message ?? e)}` }], isError: true };
  }
});

// SLURM_MCP_NO_START=1: import for unit tests without starting the poller,
// the stdin lifecycle hooks or the stdio transport (pure helpers only).
if (process.env.SLURM_MCP_NO_START !== '1') {
  // Liveness heartbeat on its own timer (independent of poll backoff), then
  // the watch polling loop.
  startHeartbeat();
  startWatchPolling();

  // Lifecycle: a stdio MCP server must die with its client. Without these, the
  // setTimeout polling chain keeps the event loop alive forever after the
  // Claude session exits (2026-07-02: 28 zombie servers from 3 weeks found).
  function shutdown() {
    // Remove our heartbeat so other pollers can adopt our watches immediately.
    removeOwnHeartbeat();
    process.exit(0);
  }
  process.stdin.on('end', () => { logDebug('stdin closed, exiting.'); shutdown(); });
  process.stdin.on('close', () => { logDebug('stdin closed, exiting.'); shutdown(); });
  process.stdin.on('error', () => shutdown());

  const transport = new StdioServerTransport();
  await server.connect(transport);
}

export {
  RE_REMOTE_PATH,
  parseSacctJobId, countTasksInKey, summarizeJobRows, baseState, isTerminalState, TERMINAL_STATES,
  parseSlurmTime, parseElapsed, parseResourceHistory, formatRecommendation, checkResourceWaste,
  memToMB, parseTres, validateSubmitArgs, RE_JOB_NAME, RE_PARTITION, RE_MEM, RE_ARRAY, RE_DEPENDENCY,
  VALID_JOB_ID, validateJobId, validatePath, validateSession, UNSAFE_PATH,
  guardCommand, BLOCKED_PATTERNS, MAX_CMD_LENGTH, compressOutput, syncFailureText,
  atomicWriteJson, readJsonOrQuarantine, withFileLock, reclaimStaleLock,
  aggregateSacctRows, isWatchExpired, isValidWatch, parseMemToMB, summarizeResourceReport,
  expandLogPattern, safePoll, pollState, taskKeyRanges, unitWeights, briefSshError,
  rememberOutputPattern, lookupOutputPattern, loadOutputPatterns, outputPatternFromScript, OUTPUTS_FILE, OUTPUTS_MAX,
  sshBaseArgs, sshOptsFor, parseControlPath, pollerAlive, withBusyHeartbeat, loadNotifications, NOTIF_FILE, partitionNotifications,
  mergePolledWatch, formatWatchLine, parseScontrolStdOut, expandLocalHome,
  RE_HOST, RE_USER, RE_ENV_TOKEN, shq, sacctSinceDate, isLockStale, readLockOwner,
  writeHeartbeat, removeOwnHeartbeat, HEARTBEAT_DIR, tmuxKeyName, sendKeysArgs, gresHint,
  noteHostFailure, noteHostSuccess, hostPollDue, currentPollDelay,
  controlPathProblem, controlPathUnresolvedMessage, normalizeWatchTimes, loadWatches, WATCHES_FILE,
  noteSacctError, sacctUnavailableFor, SACCT_UNAVAILABLE_NOTE, hostConfigured,
  rsyncSshCommand, isUsableLogPath, describeExecError, SACCT_MAX_BUFFER, parseDefaultGpus, pickPerCluster,
  parsePartitionLines, LOCK_OWNER_FILE,
};
