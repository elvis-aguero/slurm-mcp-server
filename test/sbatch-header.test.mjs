import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import { readHeader, requestFromHeader } from '../lib/sbatch-header.mjs';
import { gresGpuCount, arrayTaskCount } from '../lib/policy.mjs';

const parseTime = (s) => { const m = /^(?:(\d+)-)?(\d+):(\d+)(?::(\d+))?$/.exec(s); if (!m) return /^\d+$/.test(s) ? Number(s) * 60 : null; return (Number(m[1] || 0) * 86400) + Number(m[2]) * 3600 + Number(m[3]) * 60 + Number(m[4] || 0); };
const parseMem = (s) => { const m = /^(\d+)([KMGT]?)$/.exec(s); return m ? Number(m[1]) * { K: 1 / 1024, M: 1, G: 1024, T: 1048576, '': 1 }[m[2]] : null; };
const req = (t, o = {}) => requestFromHeader(t, { parseTime, parseMem, gresGpuCount, arrayTaskCount, defaultPartition: 'batch', ...o });

describe('readHeader', () => {
  test('long, short and attached forms; comments and the shebang are skipped; the first command ends the header', () => {
    const { directives } = readHeader('#!/bin/bash\n# a comment\n#SBATCH --time=01:00:00\n#SBATCH -p gpu\n#SBATCH -c4 # trailing\n\n#SBATCH --mem 8G\nmodule load x\n#SBATCH --gres=gpu:9');
    assert.deepEqual(directives.map((d) => [d.flag, d.value]), [['--time', '01:00:00'], ['-p', 'gpu'], ['-c', '4'], ['--mem', '8G']]);
  });
});

describe('requestFromHeader', () => {
  test('time, mem, cpus, gpus, array, account, qos, partitions; defaults are 1 cpu, 0 gpus, 1 task', () => {
    const r = req('#SBATCH -p gpu,batch\n#SBATCH -t 1-00:00:00\n#SBATCH --mem=16G\n#SBATCH -c 8\n#SBATCH --gres=gpu:a100:2\n#SBATCH --array=1-10%2\n#SBATCH -A lab\n#SBATCH --qos=normal');
    assert.deepEqual(r.problems, []);
    assert.deepEqual(r.partitions, ['gpu', 'batch']);
    assert.deepEqual(r.request, { timeSec: 86400, memMB: 16384, cpus: 8, gpus: 2, arrayTasks: 10, account: 'lab', qos: 'normal', nodes: 1, ntasks: 1 });
    const d = req('#SBATCH --time=00:10:00');
    assert.deepEqual([d.partitions, d.request.cpus, d.request.gpus, d.request.arrayTasks, d.missingTime, d.missingMem], [['batch'], 1, 0, 1, false, true]);
  });
  test('--mem-per-cpu multiplies by cpus and tasks; --gpus-per-task by tasks', () => {
    const r = req('#SBATCH --mem-per-cpu=2G\n#SBATCH -c 4\n#SBATCH -n 2\n#SBATCH --gpus-per-task=1');
    assert.equal(r.request.memMB, 2048 * 4 * 2); assert.equal(r.request.gpus, 2); assert.equal(r.missingMem, false);
  });
  test('FAIL CLOSED: an unknown directive, an unreadable value and a --time of 0 are problems that name themselves', () => {
    assert.match(req('#SBATCH --exclusive').problems.join(), /directive --exclusive is not recognised/);
    assert.match(req('#SBATCH --reservation=r1').problems.join(), /--reservation=r1 is not recognised/);
    assert.match(req('#SBATCH --array=x').problems.join(), /array "x" cannot be read/);
    assert.match(req('#SBATCH --time=0').problems.join(), /time "0" cannot be read/);
    assert.match(req('#SBATCH -c abc').problems.join(), /cpus-per-task "abc" is not a whole number/);
  });
  test('options that do not change what the caps measure are accepted', () => {
    assert.deepEqual(req('#SBATCH -J name\n#SBATCH -o out_%j.log\n#SBATCH --mail-type=END\n#SBATCH --requeue\n#SBATCH -C a100\n#SBATCH -d afterok:1').problems, []);
  });
});
