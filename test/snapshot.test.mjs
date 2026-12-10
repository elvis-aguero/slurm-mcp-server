import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, delimiter } from 'node:path';
import { buildSnapshotCommand, parseSnapshot, formatSnapshot, memMB, explainReason } from '../lib/snapshot.mjs';

const MINE = ['10407849|train-a|RUNNING|3:56|12:00|8:04|1|4G|lab-condo|node1831|N/A',
  '10407850|train-b|RUNNING|1:00|17:00|16:00|1|4G|lab-condo|node1827|N/A'];
const sample = ({ mine = MINE, job = null, qosLimits = 'cpu=10,mem=100G|cpu=2|', run = ['1|4G', '1|4G'], extra = '' } = {}) =>
  `###mine\n${mine.join('\n')}\n${job != null ? `###job\n${job}\n` : ''}###qos lab-condo\n${qosLimits}\n###qosrun\n${run.join('\n')}\n${extra}`;

describe('parse + format', () => {
  test('counts running/pending, shows the table, and per-QoS pool and per-user usage', () => {
    const t = sample({ mine: [...MINE, '10407851|train-c|PENDING|0:00|12:00|12:00|1|4G|lab-condo|QOSMaxCpuPerUserLimit|2026-12-10T21:05:00'], run: ['1|4G', '1|4G', '8|32G'] });
    const r = formatSnapshot(parseSnapshot(t), { host: 'h', user: 'u' });
    assert.match(r.text, /Running: 2 job\(s\), 2 CPU, 8\.0G mem \| Pending: 1 \(QOSMaxCpuPerUserLimit x1\)/);
    assert.match(r.text, /10407849 +train-a +RUNNING +3:56 +12:00 +8:04/);
    assert.match(r.text, /QOSMaxCpuPerUserLimit \(est\. 2026-12-10T21:05:00\)/);
    assert.match(r.text, /QoS lab-condo: all users 10\/10 CPU \(100%\) \| \S+\/100G mem \(40%\) \| you 2\/2 CPU per-user cap \(100%\)/);
    assert.ok(r.warnings.some((w) => /100% full/.test(w)));
    assert.ok(r.warnings.some((w) => /100% of your per-user CPU cap/.test(w)));
  });

  test('parenthesised pending reasons such as (Dependency) are shown bare and still explained', () => {
    const t = sample({ mine: [...MINE, '10403444|archive|PENDING|0:00|6:00:00|6:00:00|2|4G|lab-condo|(Dependency)|N/A'], job: '10403444|PENDING|(Dependency)|N/A' });
    const r = formatSnapshot(parseSnapshot(t), { jobId: '10403444' });
    assert.match(r.text, /Pending: 1 \(Dependency x1\)/);
    assert.match(r.text, /PENDING .* Dependency$/m);
    assert.match(r.text, /reason Dependency \(waiting for the job it depends on\)/);
    assert.ok(!/\(\(/.test(r.text), r.text);
  });

  test('every pending reason is explained once under the table, including comma-suffixed ones; configured caps are shown', () => {
    const t = sample({ mine: [...MINE, '10403444|a|PENDING|0:00|6:00:00|6:00:00|2|4G|lab-condo|ReqNodeNotAvail,_UnavailableNodes:node1|N/A', '10403445|b|PENDING|0:00|6:00:00|6:00:00|2|4G|lab-condo|(Priority)|N/A'] });
    const r = formatSnapshot(parseSnapshot(t), { caps: 'time <= 24:00:00, mem <= 64G' });
    assert.match(r.text, /\n {2}ReqNodeNotAvail,_UnavailableNodes:node1: a requested node is down, drained or reserved/);
    assert.match(r.text, /\n {2}Priority: other jobs rank higher/);
    assert.match(r.text, /Configured caps \(HPC_LIMITS\): time <= 24:00:00, mem <= 64G/);
  });

  test('a new job that is PENDING is explained in words, with the estimated start', () => {
    const r = formatSnapshot(parseSnapshot(sample({ job: '541806|PENDING|QOSGrpCpuLimit|2026-12-11T01:00:00' })), { jobId: '541806' });
    assert.match(r.text, /This job: 541806 PENDING, reason QOSGrpCpuLimit, est\. start 2026-12-11T01:00:00 \(the whole QoS \(shared by all its users\) is out of CPUs/);
    assert.equal(r.warnings.some((w) => /WILL NOT START/.test(w)), false);
  });

  test('a pending reason that can never resolve is a loud warning', () => {
    const r = formatSnapshot(parseSnapshot(sample({ job: '541806|PENDING|PartitionTimeLimit|N/A' })), { jobId: '541806' });
    assert.ok(r.warnings.some((w) => /job 541806 WILL NOT START by itself: .*cancel and resubmit with less time/.test(w)), r.text);
    assert.deepEqual([explainReason('DependencyNeverSatisfied').never, explainReason('Priority').never, explainReason('').text], [true, false, '']);
  });

  test('a job that is no longer in the queue is flagged, never reported as fine', () => {
    const r = formatSnapshot(parseSnapshot(sample({ job: null })), { jobId: '541806' });
    assert.match(r.text, /This job: 541806 left the queue already/);
    assert.ok(r.warnings.some((w) => /already finished, failed or was cancelled/.test(w)));
  });

  test('a failed query shows as a warning, not as an empty "no jobs" report', () => {
    const t = '###mine\nslurm_load_jobs error: Socket timed out on send/recv operation\n###qos x\nsacctmgr: error: Problem talking to the database\n###qosrun\n';
    const r = formatSnapshot(parseSnapshot(t), {});
    assert.ok(r.warnings.some((w) => /partial snapshot.*slurm_load_jobs error/.test(w)), r.text);
    assert.match(r.text, /limits unavailable: sacctmgr: error/);
  });

  test('a quiet account is an explicit zero, with no warnings', () => {
    const r = formatSnapshot(parseSnapshot('###mine\n'), { user: 'u' });
    assert.match(r.text, /Running: 0 job\(s\), 0 CPU, 0M mem \| Pending: 0/);
    assert.deepEqual(r.warnings, []);
  });

  test('operator hook output is shown verbatim and indented', () => {
    const r = formatSnapshot(parseSnapshot(sample({ extra: '###hook\nmyquota\nhome 10G of 20G\n' })), {});
    assert.match(r.text, /\[myquota\]\n {2}home 10G of 20G/);
  });

  test('memory units: G, M, T and per-CPU suffix', () => {
    assert.deepEqual([memMB('4G'), memMB('4000M'), memMB('1T'), memMB('2Gc', 4), memMB('weird')], [4096, 4000, 1048576, 8192, null]);
  });
});

describe('the generated shell script really runs', () => {
  test('against stub squeue/sacctmgr in a real bash: output parses to the stubbed state', () => {
    const dir = mkdtempSync(join(tmpdir(), 'snap-bin-'));
    const put = (n, body) => { writeFileSync(join(dir, n), `#!/bin/bash\n${body}\n`); chmodSync(join(dir, n), 0o755); };
    put('squeue', `
case "$*" in
  *"-o %q"*) echo lab-condo; echo lab-condo ;;
  *"-u"*"%i|%j"*) printf '%s\\n' '10407849|a b|RUNNING|3:56|12:00|8:04|1|4G|lab-condo|node1|N/A' ;;
  *"-j 541806"*) echo '541806|PENDING|Priority|2026-12-11T01:00:00' ;;
  *"-q"*"-t R"*) printf '%s\\n' '1|4G' '2|8G' ;;
  *) echo "unexpected: $*" >&2; exit 3 ;;
esac`);
    put('sacctmgr', `echo 'cpu=320,mem=2T|cpu=64|'`);
    const out = execFileSync('bash', ['-c', buildSnapshotCommand({ userQ: `'u'`, jobId: '541806', hooks: ['echo "it\'s fine"', "echo it's broken"] })], {
      env: { ...process.env, PATH: `${dir}${delimiter}${process.env.PATH}` }, encoding: 'utf8',
    });
    const snap = parseSnapshot(out);
    assert.equal(snap.errors.length, 0, out);
    assert.equal(snap.mine.length, 1);
    assert.equal(snap.mine[0].name, 'a b');
    assert.deepEqual(snap.job, { id: '541806', state: 'PENDING', reason: 'Priority', start: '2026-12-11T01:00:00' });
    assert.equal(snap.qos.length, 1, 'one QoS block per distinct QoS, not per job');
    assert.deepEqual(snap.qos[0].grp, { cpu: '320', mem: '2T' });
    assert.equal(snap.qos[0].running.length, 2);
    // a good hook shows its output; a malformed hook (unbalanced quote) fails alone and the rest of the report is intact
    assert.equal(snap.hooks.length, 2);
    assert.deepEqual(snap.hooks[0], { cmd: 'echo "it\'s fine"', out: ["it's fine"] });
    assert.match(snap.hooks[1].out.join(' '), /unexpected EOF|syntax error/);
  });

  test('a job id that is not digits is refused before any command is built', () => {
    assert.throws(() => buildSnapshotCommand({ userQ: `'u'`, jobId: '1; rm -rf ~' }), /bad job id/);
  });
});
