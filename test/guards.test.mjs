// Policy (caps, agent mode), ledger, wrapper (run in a real bash) and verdict: the pure parts of the silent-failure handling.
import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { loadLimits, limitsForHost, normalizeLimits, checkRequest, arrayTaskCount, confinedPath, confinedLocal, hasSbatchDirective, gresGpuCount, describeLimits, AGENT_DENIED_TOOLS } from '../lib/policy.mjs';
import { Ledger, baseJobId } from '../lib/ledger.mjs';
import { wrapperLines, envLine, commentFor, parseComment, fingerprint, exitRecordPath } from '../lib/wrapper.mjs';
import { parseResult, diagnose, buildResultCommand, secs } from '../lib/verdict.mjs';

const parseTime = (s) => secs(s.includes(':') ? s : `${s}:00`);
const parseMem = (s) => { const m = /^(\d+)([KMGT]?)$/.exec(s); return m ? Number(m[1]) * { K: 1 / 1024, M: 1, G: 1024, T: 1048576, '': 1 }[m[2]] : null; };

describe('limits', () => {
  const lim = normalizeLimits({ partitions: ['batch'], max_time: '24:00:00', max_mem: '64G', max_cpus: 16, max_gpus: 1, max_array_tasks: 100, max_active_jobs: 30, max_active_cpus: 96 }, { parseTime, parseMem });
  const ok = { partition: 'batch', timeSec: 3600, memMB: 4096, cpus: 2, gpus: 0, arrayTasks: 1 };
  test('a request inside every cap passes', () => assert.deepEqual(checkRequest(lim, ok, { jobs: 3, cpus: 10 }), []));
  test('each cap names the value and the cap', () => {
    const v = checkRequest(lim, { ...ok, partition: 'gpu', timeSec: 90000, memMB: 70 * 1024, cpus: 32, gpus: 2, arrayTasks: 500 }, { jobs: 0, cpus: 0 });
    for (const re of [/partition "gpu" is not allowed/, /time 1-01:00:00 is over the cap 1-00:00:00/, /memory 71680 MB is over the cap 65536 MB/, /2 GPU\(s\) is over the cap 1/, /array of 500 tasks is over the cap 100/, /32 CPUs per task is over the cap 16/]) assert.ok(v.some((x) => re.test(x)), `${re}: ${v}`);
  });
  test('active jobs and CPUs count the new tasks too', () => {
    assert.match(checkRequest(lim, { ...ok, arrayTasks: 10 }, { jobs: 25, cpus: 0 }).join(), /25 active job\(s\) \+ 10 new is over the cap 30/);
    assert.match(checkRequest(lim, { ...ok, cpus: 8, arrayTasks: 4 }, { jobs: 0, cpus: 80 }).join(), /80 active CPU\(s\) \+ 32 new is over the cap 96/);
  });
  test('FAIL CLOSED: an active-usage cap with unreadable usage refuses instead of guessing', () => {
    assert.match(checkRequest(lim, ok, null).join(), /could not be read.*refusing/);
    const noActive = normalizeLimits({ max_time: '24:00:00' }, { parseTime, parseMem });
    assert.deepEqual(checkRequest(noActive, ok, null), [], 'no active cap configured: usage is not needed');
  });
  test('an unreadable array spec cannot slip past an array/active cap', () => assert.match(checkRequest(lim, { ...ok, arrayTasks: null }, { jobs: 0, cpus: 0 }).join(), /array spec could not be read/));
  test('max_active_gpus: GPUs per task x tasks plus the GPUs already running; gresGpuCount reads real squeue %b values', () => {
    const l = normalizeLimits({ max_active_gpus: 4 }, { parseTime, parseMem });
    assert.match(checkRequest(l, { ...ok, gpus: 1, arrayTasks: 3 }, { jobs: 0, cpus: 0, gpus: 2 }).join(), /2 active GPU\(s\) \+ 3 new \(1 per task x 3\) is over the cap 4/);
    assert.deepEqual(checkRequest(l, { ...ok, gpus: 1, arrayTasks: 2 }, { jobs: 0, cpus: 0, gpus: 2 }), []);
    assert.deepEqual(['gres/gpu:2', 'gpu:a100:4', 'gres/gpu=1', 'gres/gpu', 'N/A', '(null)', 'gres/gpu:nvidia_h100_80gb_hbm3_1g.10gb:1'].map(gresGpuCount), [2, 4, 1, 1, 0, 0, 1]);
  });
  test('arrayTaskCount: ranges, lists, steps, throttle; garbage is null', () => {
    assert.deepEqual(['1-10', '1,3,5-7', '0-99:2', '1-100%5', '4'].map(arrayTaskCount), [10, 5, 50, 100, 1]);
    assert.deepEqual(['x', '5-1', '1-5:0', ''].map(arrayTaskCount), [null, null, null, null]);
  });
  test('loading: JSON, @file, host keys, "*" fallback; a mistyped key is an error, never a silently missing cap', () => {
    const dir = mkdtempSync(join(tmpdir(), 'lim-')); writeFileSync(join(dir, 'l.json'), '{"*":{"max_cpus":4}}');
    const readFile = (p) => readFileSync(p, 'utf8');
    assert.equal(limitsForHost(loadLimits(`@${join(dir, 'l.json')}`, { readFile }).limits, 'any').max_cpus, 4);
    assert.equal(limitsForHost({ a: { max_cpus: 1 }, '*': { max_cpus: 9 } }, 'a').max_cpus, 1);
    assert.equal(limitsForHost({ a: { max_cpus: 1 } }, 'b'), null);
    assert.match(loadLimits('{"*":{"max_cpu":4}}', { readFile }).error, /unknown key "max_cpu".*silently not apply/);
    assert.match(loadLimits('{oops', { readFile }).error, /unreadable/);
    assert.match(loadLimits('@/no/such/file', { readFile }).error, /unreadable/);
    assert.deepEqual(loadLimits('', { readFile }), { ok: true, limits: null });
    assert.throws(() => normalizeLimits({ max_time: 'soon' }, { parseTime, parseMem }), /not a Slurm time/);
    assert.throws(() => normalizeLimits({ max_cpus: -1 }, { parseTime, parseMem }), /non-negative integer/);
  });
});

describe('agent mode', () => {
  test('arbitrary-exec tools and unrendered-script submit are denied by name', () => {
    for (const n of ['ssh_exec', 'ssh_interactive', 'terminal_start', 'terminal_exec', 'slurm_submit_file']) assert.ok(AGENT_DENIED_TOOLS.has(n), n);
    for (const n of ['slurm_submit', 'slurm_status', 'cluster_snapshot', 'slurm_logs', 'session_start', 'session_exec', 'session_list', 'session_stop']) assert.ok(!AGENT_DENIED_TOOLS.has(n), n);
  });
  test('paths are confined to the workdir: no ~, no relative, no .. escape, no sibling prefix', () => {
    const w = '/home/u/proj';
    assert.equal(confinedPath(w, '/home/u/proj').ok, true);
    assert.equal(confinedPath(w, '/home/u/proj/a/b.txt').ok, true);
    assert.equal(confinedPath(w, '/home/u/proj/').ok, true);
    for (const bad of ['/home/u/.bashrc', '/home/u/proj/../.ssh/authorized_keys', '/home/u/project2/x', '~/x', 'rel/x', '/etc/passwd', '']) assert.equal(confinedPath(w, bad).ok, false, bad);
    assert.match(confinedPath(null, '/a').reason, /HPC_AGENT_ROOT is not set/);
  });
  test('a NUL or any control character in a path is refused (a later layer could drop it and change the meaning)', () => {
    for (const bad of ['/home/u/proj/\u0000../x', '/home/u/proj/a\nb', '/home/u/proj/a\u0007', '/home/u/proj/\u007f']) assert.match(confinedPath('/home/u/proj', bad).reason, /control character/, JSON.stringify(bad));
    assert.match(confinedLocal(tmpdir(), join(tmpdir(), 'a\u0000b')).reason, /control character/);
  });
  test('describeLimits prints the caps as the operator wrote them', () => {
    assert.equal(describeLimits({ partitions: ['batch', 'gpu'], max_time: '24:00:00', max_active_gpus: 4 }), 'partitions batch/gpu, time <= 24:00:00, active GPUs <= 4');
    assert.equal(describeLimits(null), null); assert.equal(describeLimits({}), null);
  });
  test('#SBATCH lines in the user script are detected (they would override the capped resources)', () => {
    assert.equal(hasSbatchDirective('echo hi\n#SBATCH --mem=2T\n'), true);
    assert.equal(hasSbatchDirective('  # SBATCH --time=99:00:00'), true);
    assert.equal(hasSbatchDirective('echo "not a #SBATCH directive"'), false);
  });
});

describe('ledger', () => {
  test('request id finds the job; ownership covers array tasks; a corrupt line is skipped and counted', () => {
    const f = join(mkdtempSync(join(tmpdir(), 'led-')), 'sub', 'l.jsonl');
    const l = new Ledger(f);
    assert.equal(l.findRequest('h', 'r1'), null);
    l.add({ host: 'h', requestId: 'r1', jobId: '123', name: 'a' });
    writeFileSync(f, readFileSync(f, 'utf8') + 'not json\n');
    l.add({ host: 'h', requestId: 'r2', jobId: '124' });
    assert.equal(l.findRequest('h', 'r1').jobId, '123');
    assert.equal(l.findRequest('other', 'r1'), null, 'per host');
    assert.equal(l.owns('h', '123_4'), true);
    assert.equal(l.owns('h', '999'), false);
    assert.equal(l.badLines, 1);
    assert.equal(baseJobId('55_[1-3]'), '55');
  });
});

describe('wrapper (run in a real bash)', () => {
  const run = (body, { signal = null, env = {} } = {}) => new Promise((resolve) => {
    const dir = mkdtempSync(join(tmpdir(), 'wrap-'));
    const script = ['#!/bin/bash', ...wrapperLines(dir), envLine(), body].join('\n');
    const f = join(dir, 's.sh'); writeFileSync(f, script);
    const p = spawn('bash', [f], { env: { ...process.env, SLURM_JOB_ID: '42', LOADEDMODULES: 'gcc/12', ...env }, stdio: ['ignore', 'pipe', 'pipe'] });
    let out = ''; p.stdout.on('data', (d) => { out += d; });
    if (signal) setTimeout(() => p.kill(signal), 400);
    p.on('exit', (code) => resolve({ code, out, rec: existsSync(exitRecordPath(dir, 42)) ? JSON.parse(readFileSync(exitRecordPath(dir, 42), 'utf8')) : null }));
  });
  test('success: exit record says 0, the log has the environment line', async () => {
    const r = await run('echo work');
    assert.equal(r.code, 0); assert.equal(r.rec.exit, 0); assert.equal(r.rec.job, '42');
    assert.match(r.out, /slurm-mcp: job=42 node=\S+ python=\S+ modules=gcc\/12 cwd=/);
  });
  test('a failing script keeps its exit code in the record and in the process', async () => {
    const r = await run('echo before; exit 3');
    assert.equal(r.code, 3); assert.equal(r.rec.exit, 3);
  });
  test('a TERM (the time limit) still leaves a record, with 143', async () => {
    const r = await run('sleep 5 & wait', { signal: 'SIGTERM' });
    assert.equal(r.rec?.exit, 143, JSON.stringify(r));
  });
  test('a script that fails in the preamble still leaves a record', async () => {
    const r = await run('false; set -e; false; echo unreachable');
    assert.ok(r.rec && r.rec.exit !== 0);
  });
  test('comment tag round trip; fingerprint is stable and order-independent', () => {
    assert.equal(commentFor('t1', 'r-9'), 'slurm-mcp:t1:r-9');
    assert.deepEqual(parseComment('slurm-mcp:t1:r-9'), { tag: 't1', requestId: 'r-9' });
    for (const bad of ['', 'other', 'slurm-mcp:', 'slurm-mcp:a b:c', 'slurm-mcp:t:' + 'x'.repeat(70)]) assert.equal(parseComment(bad), null, bad);
    assert.equal(fingerprint({ a: 1, b: 'x' }), fingerprint({ b: 'x', a: 1 }));
    assert.notEqual(fingerprint({ a: 1 }), fingerprint({ a: 2 }));
  });
});

describe('verdict', () => {
  const sacct = (rows) => `###sacct\n${rows.join('\n')}\n###scontrol\nslurm_load_jobs error: Invalid job id specified\n`;
  const A = (state, exit, elapsed, extra = {}) => `7|${state}|${exit}|${elapsed}|${extra.limit || '01:00:00'}|${extra.mem || '4G'}||node9|${extra.cpus || 1}`;
  const d = (text, o = {}) => diagnose(parseResult(text), { jobId: '7', ...o });
  test('COMPLETED in 3 s is flagged as too fast', () => assert.match(d(sacct([A('COMPLETED', '0:0', '00:00:03')])).flags.join(), /finished in 3 s: too fast/));
  test('COMPLETED with an empty log is flagged', () => assert.match(d(sacct([A('COMPLETED', '0:0', '00:10:00')]) + '###log\n', { logExpected: true }).flags.join(), /log is empty/));
  test('TIMEOUT, OUT_OF_MEMORY, FAILED with signal, NODE_FAIL each say what to do', () => {
    assert.match(d(sacct([A('TIMEOUT', '0:0', '01:00:00')])).text, /TIMED OUT at the 01:00:00[\s\S]*raise the time/);
    assert.match(d(sacct([A('OUT_OF_MEMORY', '0:125', '00:05:00')])).text, /OUT OF MEMORY \(requested 4\.0G\)[\s\S]*raise the memory/);
    assert.match(d(sacct([A('FAILED', '1:9', '00:00:20')])).headline, /FAILED: exit code 1, killed by signal 9 after 00:00:20/);
    assert.match(d(sacct([A('NODE_FAIL', '0:0', '00:05:00')])).text, /ended by the cluster, not by the code[\s\S]*resubmit/);
  });
  test('a job that FAILED within seconds is called a probable setup error', () => {
    assert.match(d(sacct([A('FAILED', '1:0', '00:00:04')])).flags.join(), /failed after 4 s: almost always a setup error/);
    assert.equal(d(sacct([A('FAILED', '1:0', '00:20:00')])).flags.some((f) => /setup error/.test(f)), false);
  });
  test('peak memory near the request on a FAILED job points at the memory limit; a big over-request on COMPLETED is flagged', () => {
    const hot = sacct([A('FAILED', '1:0', '00:05:00'), '7.batch|FAILED|1:0|00:05:00||4G|3900M|node9|1']);
    assert.match(d(hot).flags.join(), /reached 95% of the request/);
    const cold = sacct([A('COMPLETED', '0:0', '00:30:00', { mem: '64G' }), '7.batch|COMPLETED|0:0|00:30:00||64G|200M|node9|1']);
    assert.match(d(cold).flags.join(), /over-requested: peak 200M of 64G/);
  });
  test('the log tail is scanned for swallowed errors even when the state is COMPLETED', () => {
    const t = sacct([A('COMPLETED', '0:0', '00:10:00')]) + '###log\nTraceback (most recent call last):\n  File "x.py"\nValueError: bad\n';
    const r = d(t);
    assert.match(r.flags.join(), /a Python traceback/); assert.equal(r.ok, false);
  });
  test('the exit record is shown, and a missing one is flagged when the job was submitted by this tool', () => {
    const rec = '###exit\n{"job":"7","exit":0,"elapsed_s":600,"node":"n9","finished":"x"}\n';
    assert.match(d(sacct([A('COMPLETED', '0:0', '00:10:00')]) + rec).text, /Exit record: exit 0 after 600 s on n9/);
    assert.match(d(sacct([A('FAILED', '137:0', '00:10:00')]) + '###exit\ncat: x: No such file or directory\n', { exitExpected: true }).flags.join(), /no exit record/);
  });
  test('a missing exit record is only suspicious for a job that did not COMPLETE, and the message names exec and trap resets', () => {
    assert.deepEqual(d(sacct([A('COMPLETED', '0:0', '00:10:00')]) + '###exit\ncat: x: No such file or directory\n', { exitExpected: true }).flags, []);
    assert.match(d(sacct([A('FAILED', '137:0', '00:10:00')]) + '###exit\ncat: x: No such file or directory\n', { exitExpected: true }).flags.join(), /replaced the shell with exec or reset the EXIT trap/);
  });
  test('no accounting record and not in scontrol: UNKNOWN, never "ok"', () => {
    const r = d('###sacct\n###scontrol\nslurm_load_jobs error: Invalid job id specified\n');
    assert.match(r.headline, /^UNKNOWN/); assert.equal(r.ok, false);
  });
  test('a clean job is ok, and a running job is "not finished"', () => {
    assert.equal(d(sacct([A('COMPLETED', '0:0', '00:10:00')]) + '###log\nstep 1\ndone\n').ok, true);
    assert.match(d(sacct([A('RUNNING', '0:0', '00:10:00')])).headline, /^NOT FINISHED: RUNNING/);
  });
  test('sacct disabled: the verdict falls back to scontrol while the job is still known', () => {
    const t = '###sacct\nsacct: error: Slurm accounting storage is disabled\n###scontrol\nJobId=7 JobName=x JobState=COMPLETED ExitCode=0:0 RunTime=00:20:00 TimeLimit=01:00:00\n';
    assert.match(d(t).headline, /COMPLETED in 00:20:00, exit 0/);
  });
  test('live finding: a log line that starts with ### (the scheduler prolog banner ends with one) stays log text and does not cut the log short', () => {
    const banner = '#'.repeat(79);
    const text = ["###sacct", "###scontrol", "###exit", '{"job":"1","exit":0,"elapsed_s":3,"node":"n1"}', "###log",
      '## SLURM PROLOG ####', '##    Job ID : 1', banner, 'slurm-mcp: job=1 node=n1 python=p modules=m cwd=/w', 'lt: host=n1 env=testyaml', 'Python 3.12.10'].join('\n');
    const p = parseResult(text);
    assert.deepEqual(p.log.slice(-3), ['slurm-mcp: job=1 node=n1 python=p modules=m cwd=/w', 'lt: host=n1 env=testyaml', 'Python 3.12.10']);
    assert.ok(p.log.includes(banner));
    assert.equal(p.exitRecord.exit, 0, 'the exit record before the log is still read');
  });

  test('only a numeric job id is accepted, and paths are quoted', () => {
    assert.throws(() => buildResultCommand({ jobId: '1;rm -rf ~' }), /bad job id/);
    assert.match(buildResultCommand({ jobId: '12', logPath: "/a/it's.out", exitPath: '/a/e.json' }), /tail -n 20 '\/a\/it'"'"'s\.out'/);
  });
});
