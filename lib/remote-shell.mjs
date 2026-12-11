// A persistent remote shell: one long-lived `bash -s` behind one ssh channel, commands framed over stdin/stdout/stderr.
//
// Why: on a login node every `ssh host cmd` starts the user's login shell and reads ~/.bashrc (a conda init block alone
// costs ~1 s there), so a remote command costs ~1.7 s no matter how small it is. Here that cost is paid once; each later
// command costs one round trip (~10 ms measured). The shell inherits the same environment a plain `ssh host cmd` gets.
//
// Guarantees (each one has a test in test/remote-shell.test.mjs):
//   - Commands are base64-framed: quoting, heredocs, newlines or marker-looking output cannot break the protocol.
//   - Every command runs in its own subshell with stdin = /dev/null (or the given input): no `cd` or variable leaks to the
//     next command, and a command that reads stdin cannot swallow the next frame.
//   - Calls are serialized in order. A command that runs past its timeout is killed on the remote side too (when the
//     remote has `timeout`), and the shell is replaced; the caller gets a clear timeout error, never a hang.
//   - A dead shell (master died, network gone) fails the in-flight call at once. The next call asks `guard()` first, so a
//     dead master fails fast and never triggers a reconnect.
//   - The shell closes itself after `idleMs` without a command, so no idle sessions pile up on a login node.
import { randomBytes } from 'node:crypto';

const READY = '__SLM_READY__';
// Defined once per shell. $1 base64 command, $2 base64 stdin or "-", $3 token, $4 remote timeout seconds (0 = none).
const PREAMBLE = String.raw`
set +o history 2>/dev/null; set +H 2>/dev/null; unset PROMPT_COMMAND
if [ "$(printf 'eA==' | base64 -d 2>/dev/null)" != x ]; then echo 'slurm-mcp: the remote has no working base64 -d, so the persistent shell cannot run here (set HPC_SHELL=legacy)' >&2; exit 3; fi
__slm_t=""; if command -v timeout >/dev/null 2>&1; then __slm_t=timeout; fi
# No GNU timeout (some sites): a pure-bash watchdog in its own process group, so a timed-out command does not outlive its caller.
__slm_wd() {
  local __s=$1 __f __p __w __rc; shift
  __f="/tmp/.slm-wd.$$.$RANDOM"
  set -m
  "$@" <&0 &
  __p=$!
  ( sleep "$__s"; : > "$__f"; kill -TERM -- "-$__p" 2>/dev/null; sleep 2; kill -KILL -- "-$__p" 2>/dev/null; rm -f "$__f" ) >/dev/null 2>&1 &
  __w=$!
  wait "$__p"; __rc=$?
  kill -TERM -- "-$__w" 2>/dev/null; wait "$__w" 2>/dev/null
  set +m
  if [ -e "$__f" ]; then rm -f "$__f"; __rc=124; fi
  return $__rc
}
__slm_run() {
  local __c __rc
  if ! __c=$(printf %s "$1" | base64 -d 2>/dev/null) || [ -z "$__c" ]; then
    echo 'slurm-mcp: could not decode the command on the remote (base64 -d failed)' >&2
    __rc=125
  else
    if [ "$4" -gt 0 ] 2>/dev/null && [ -n "$__slm_t" ]; then
      if [ "$2" = "-" ]; then $__slm_t -k 2 "$4" bash --noprofile --norc -c "$__c" </dev/null
      else printf %s "$2" | base64 -d | $__slm_t -k 2 "$4" bash --noprofile --norc -c "$__c"; fi
    elif [ "$4" -gt 0 ] 2>/dev/null; then
      if [ "$2" = "-" ]; then __slm_wd "$4" bash --noprofile --norc -c "$__c" </dev/null
      else printf %s "$2" | base64 -d | __slm_wd "$4" bash --noprofile --norc -c "$__c"; fi
    else
      if [ "$2" = "-" ]; then bash --noprofile --norc -c "$__c" </dev/null
      else printf %s "$2" | base64 -d | bash --noprofile --norc -c "$__c"; fi
    fi
    __rc=$?
  fi
  printf '\n%s %d\n' "$3" "$__rc"
  printf '\n%s\n' "$3" >&2
}
echo ${READY}
`;

export class ShellError extends Error {
  constructor(message, { status = null, stdout = '', stderr = '', timedOut = false, dead = false, code = null } = {}) {
    super(message);
    this.name = 'ShellError';
    this.status = status;
    this.stdout = stdout;
    this.stderr = stderr;
    this.timedOut = timedOut;
    this.dead = dead;
    if (timedOut) this.code = 'ETIMEDOUT';
    else if (code) this.code = code;
  }
}

const fmtSecs = (ms) => (ms >= 10_000 ? `${Math.round(ms / 1000)} s` : `${Math.round(ms / 100) / 10} s`);
const MAX_CMD_BYTES = 100_000; // bash -c takes the command as one exec argument (Linux limit 128 KiB); pass big data as `input`

export class RemoteShell {
  /**
   * @param {object} o
   * @param {() => import('node:child_process').ChildProcess} o.spawn  starts the transport (ssh ... bash --noprofile --norc -s)
   * @param {() => void} [o.guard]  called before each (re)spawn; throw to refuse (dead master)
   */
  constructor({ spawn, guard = () => {}, idleMs = 600_000, startupMs = 20_000, graceMs = 5_000, maxBuffer = 5 * 1024 * 1024, log = () => {} }) {
    this._spawn = spawn; this._guard = guard; this._idleMs = idleMs; this._startupMs = startupMs;
    this._graceMs = graceMs; this._maxBuffer = maxBuffer; this._log = log;
    this._child = null; this._starting = null; this._queue = Promise.resolve(); this._idleTimer = null;
    this._pending = null; // { reject } of the in-flight command, so a dead shell fails it at once
    this.stats = { spawns: 0, commands: 0, timeouts: 0 };
  }

  get alive() { return !!this._child && this._child.exitCode == null && this._child.signalCode == null && !this._child.killed; }

  /** Run one command. Resolves { stdout, stderr, code } for any exit code; rejects ShellError on timeout / dead shell. */
  run(cmd, { timeoutMs = 30_000, input = null, maxBuffer = this._maxBuffer } = {}) {
    const job = this._queue.then(() => this._runOne(String(cmd), { timeoutMs, input, maxBuffer }));
    this._queue = job.catch(() => {}); // a failed call must not break the queue
    return job;
  }

  /** Like run(), but throws a ShellError (status, stderr) on a non-zero exit and returns trimmed stdout otherwise. */
  async exec(cmd, opts = {}) {
    const r = await this.run(cmd, opts);
    const limit = opts.timeoutMs ?? 30_000;
    if ((r.code === 124 || r.code === 137) && r.elapsedMs >= 0.8 * limit) {
      throw new ShellError(`timed out after ${fmtSecs(limit)} (stopped on the remote side)`, { status: r.code, stdout: r.stdout, stderr: r.stderr, timedOut: true });
    }
    if (r.code !== 0) {
      const stderr = r.stderr.trim();
      throw new ShellError(`Command failed: ${cmd.slice(0, 200)}${stderr ? `\nSTDERR: ${stderr}` : ''}`, { status: r.code, stdout: r.stdout, stderr: r.stderr });
    }
    return r.stdout.trim();
  }

  close() {
    clearTimeout(this._idleTimer); this._idleTimer = null;
    const c = this._child; this._child = null; this._starting = null;
    if (c) { try { c.stdin.end(); } catch { /* gone */ } setTimeout(() => { try { c.kill('SIGKILL'); } catch { /* gone */ } }, 500).unref?.(); }
  }

  // ---- internals ----
  async _ensure() {
    if (this.alive) return this._child;
    if (this._starting) return this._starting;
    this._guard(); // may throw: dead master → fail fast, no spawn
    this._starting = this._start().finally(() => { this._starting = null; });
    return this._starting;
  }

  _start() {
    return new Promise((resolve, reject) => {
      const child = this._spawn();
      child.stdout.setEncoding('utf8'); child.stderr.setEncoding('utf8'); // keeps multi-byte characters intact across chunks
      this.stats.spawns++;
      let out = '', err = '', done = false;
      const fail = (e) => { if (done) return; done = true; clearTimeout(timer); try { child.kill('SIGKILL'); } catch { /* gone */ } reject(e); };
      const timer = setTimeout(() => fail(new ShellError(`remote shell did not start within ${this._startupMs} ms${err ? `\nSTDERR: ${err.trim().slice(-500)}` : ''}`, { stderr: err, dead: true })), this._startupMs);
      child.stdout.on('data', (d) => {
        if (done) return;
        out += d;
        if (out.includes(READY + '\n')) {
          done = true; clearTimeout(timer);
          child.stdout.removeAllListeners('data'); child.stderr.removeAllListeners('data');
          this._child = child;
          child.once('exit', () => { if (this._child === child) { this._child = null; } if (this._pending && this._pending.child === child) this._pending.reject(new ShellError('remote shell ended while a command was running', { dead: true })); });
          resolve(child);
        }
      });
      child.stderr.on('data', (d) => { if (!done) err += d; }); // banner / rc noise before READY is dropped on purpose
      child.once('error', (e) => fail(new ShellError(`cannot start ssh: ${e.message}`, { dead: true })));
      child.once('exit', (code) => fail(new ShellError(`remote shell exited during startup (exit ${code})${err ? `\nSTDERR: ${err.trim().slice(-500)}` : ''}`, { status: code, stderr: err, dead: true })));
      child.stdin.on('error', () => { /* surfaced through exit */ });
      child.stdin.write(PREAMBLE);
    });
  }

  async _runOne(cmd, { timeoutMs, input, maxBuffer }) {
    if (!cmd.trim()) throw new ShellError('empty command', {});
    if (cmd.includes('\0')) throw new ShellError('the command contains a NUL byte, which the remote shell would silently drop', {});
    if (Buffer.byteLength(cmd) > MAX_CMD_BYTES) throw new ShellError(`command is ${Buffer.byteLength(cmd)} bytes (limit ${MAX_CMD_BYTES}); pass large data as input`, {});
    clearTimeout(this._idleTimer);
    const child = await this._ensure();
    this.stats.commands++;
    const started = Date.now();
    const token = `__SLM_${randomBytes(8).toString('hex')}__`;
    const remoteSecs = Math.max(1, Math.ceil(timeoutMs / 1000));
    const frame = `__slm_run ${Buffer.from(cmd).toString('base64')} ${input == null ? '-' : (Buffer.from(String(input)).toString('base64') || '-')} ${token} ${remoteSecs}\n`;
    const needleOut = `\n${token} `;
    const endErr = `\n${token}\n`;
    return new Promise((resolve, reject) => {
      // Chunks are kept in arrays and only a small tail window is searched for the marker: a big output is read in
      // linear time (V8 would flatten a growing string on every indexOf).
      const parts = []; let outLen = 0, tailOut = '';
      const eparts = []; let tailErr = '';
      let out = '', err = '', code = null, errDone = false, finished = false;
      const cleanup = () => {
        clearTimeout(timer); this._pending = null;
        child.stdout.off('data', onOut); child.stderr.off('data', onErr);
        this._idleTimer = setTimeout(() => this.close(), this._idleMs); this._idleTimer.unref?.();
      };
      const finish = (fn) => { if (finished) return; finished = true; cleanup(); fn(); };
      const maybeDone = () => {
        if (code !== null && errDone) finish(() => resolve({ stdout: out, stderr: err, code, elapsedMs: Date.now() - started }));
      };
      const onOut = (d) => {
        outLen += d.length;
        if (outLen > maxBuffer) return finish(() => { this.close(); reject(new ShellError(`stdout maxBuffer length exceeded (${maxBuffer} bytes)`, { stdout: (parts[0] || d).slice(0, 200), dead: true, code: 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' })); });
        const hay = tailOut + d;
        const k = hay.indexOf(needleOut);
        if (k >= 0) {
          const m = /^(\d+)\n/.exec(hay.slice(k + needleOut.length, k + needleOut.length + 12));
          if (m) {
            code = Number(m[1]);
            const full = parts.join('') + d;
            out = full.slice(0, full.length - hay.length + k);
            parts.length = 0; maybeDone(); return;
          }
        }
        parts.push(d);
        tailOut = hay.slice(-(needleOut.length + 16));
      };
      let errLen = 0;
      const onErr = (d) => {
        errLen += d.length;
        if (errLen > maxBuffer) return finish(() => { this.close(); reject(new ShellError(`stderr maxBuffer length exceeded (${maxBuffer} bytes)`, { stderr: (eparts[0] || d).slice(0, 200), dead: true, code: 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER' })); });
        const hay = tailErr + d;
        const i = hay.indexOf(endErr);
        if (i >= 0) {
          const full = eparts.join('') + d;
          err = full.slice(0, full.length - hay.length + i);
          eparts.length = 0; errDone = true; maybeDone(); return;
        }
        eparts.push(d);
        tailErr = hay.slice(-(endErr.length + 2));
      };
      const timer = setTimeout(() => finish(() => {
        this.stats.timeouts++;
        const partial = { stdout: parts.join('').slice(0, 2000), stderr: eparts.join('').slice(0, 2000) };
        this.close(); // the shell is in an unknown state: replace it
        reject(new ShellError(`timed out after ${fmtSecs(timeoutMs)}`, { ...partial, timedOut: true }));
      }), timeoutMs + this._graceMs);
      this._pending = { child, reject: (e) => finish(() => reject(e)) };
      child.stdout.on('data', onOut); child.stderr.on('data', onErr);
      child.stdin.write(frame, (e) => { if (e) finish(() => reject(new ShellError(`write to remote shell failed: ${e.message}`, { dead: true }))); });
    }).then((r) => {
      // Remote-side `timeout` ends a command with 124 (137 after -k, but 137 alone can be a kill). Flag it; the caller decides (a command may exit 124 itself).
      // 137 is also SIGKILL from the OOM killer or scancel -9: count it as a timeout only when the command ran close to its limit.
      if (r.code === 124 || (r.code === 137 && r.elapsedMs >= 0.8 * timeoutMs)) r.timedOutRemote = true;
      return r;
    });
  }
}
