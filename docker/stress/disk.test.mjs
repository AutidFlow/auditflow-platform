import assert from 'node:assert/strict';
import test from 'node:test';
import {counters, deviceOf, diskUse} from './disk.mjs';

const mounts = ['130 84 0:45 / / ro,relatime - overlay overlay rw',
  '141 130 254:1 /docker/volumes/x/_data /data ro,relatime - ext4 /dev/vda1 rw'].join('\n');

test('the disk is the one below the evidence volume', () => {
  assert.equal(deviceOf(mounts, '/data'), '254:1');
  assert.equal(deviceOf(mounts, '/other'), null);
  // A device number without a driver belongs to no disk.
  assert.equal(deviceOf(mounts, '/'), null);
});

const line = '254 0 vda 100 0 2048 300 50 0 4096 200 0 400 500 0 0 0 0 10 80';

test('the counters of the kernel are read by device', () => {
  const stats = ` 254 16 vdb 1 1 1 1 1 1 1 1 1 1 1\n ${line}\n`;
  assert.deepEqual(counters(stats, '254:0'), {name: 'vda', reads: 100, readBytes: 1048576, readMs: 300,
    writes: 50, writtenBytes: 2097152, writeMs: 200, busyMs: 400, flushes: 10, flushMs: 80});
  // Old kernels do not count flushes.
  assert.equal(counters(line.split(' ').slice(0, 14).join(' '), '254:0').flushes, null);
  assert.equal(counters(stats, '8:0'), null);
});

test('throughput and waiting times come from the counters of the scored time', () => {
  const zero = {reads: 0, readBytes: 0, readMs: 0, writes: 0, writtenBytes: 0, writeMs: 0, busyMs: 0, flushes: 0, flushMs: 0, pressureMs: 0};
  const at = (ms, change) => ({at: ms, disk: {...zero, ...change}});
  const list = [at(0, {writes: 999}), at(2000), at(4000, {writes: 100, writtenBytes: 20 * 1048576, writeMs: 200, busyMs: 500, flushes: 10, flushMs: 40, pressureMs: 100}),
    at(6000, {writes: 110, writtenBytes: 22 * 1048576, writeMs: 700, busyMs: 2500, flushes: 10, flushMs: 40, pressureMs: 1100}), at(9000, {writes: 9999})];
  assert.deepEqual(diskUse({name: 'vda'}, list, 2000, 6000), {device: 'vda', samples: 3,
    readMiBPerSecond: {mean: 0, max: 0}, writtenMiBPerSecond: {mean: 5.5, max: 10}, readsPerSecond: 0, writesPerSecond: 27.5,
    msPerRead: {mean: null, slowest: null}, msPerWrite: {mean: 6.36, slowest: 50}, msPerFlush: {mean: 4, slowest: 4},
    busyPercent: {mean: 62.5, max: 100}, waitingPercent: {mean: 27.5, max: 50}});
});

test('a disk that cannot be read is said to be unknown', () => {
  assert.deepEqual(diskUse({unavailable: 'no counters'}, [], 0, 1), {unavailable: 'no counters'});
  assert.deepEqual(diskUse(undefined, [], 0, 1), {unavailable: 'the loader did not record it'});
  assert.deepEqual(diskUse({name: 'vda'}, [{at: 0, disk: null}], 0, 1), {unavailable: 'too few samples in the scored time'});
});
