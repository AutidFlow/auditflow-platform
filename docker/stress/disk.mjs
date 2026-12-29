// The disk that holds the Docker volumes, from counters that every container
// can read. They cover everything that uses this disk, not only this project.
import {readFileSync} from 'node:fs';
import {highest} from './percentiles.mjs';

const SECTOR = 512;
const MIB = 1048576;

// The device behind a mounted folder, as major:minor.
export function deviceOf(mounts, folder) {
  for (const line of mounts.split('\n')) {
    const [, , device, , target] = line.split(' ');
    if (target === folder) return device.startsWith('0:') ? null : device;
  }
  return null;
}

export function counters(stats, device) {
  for (const line of stats.split('\n')) {
    const [major, minor, name, ...rest] = line.trim().split(/\s+/);
    if (`${major}:${minor}` !== device) continue;
    const n = rest.map(Number);
    return {name, reads: n[0], readBytes: n[2] * SECTOR, readMs: n[3], writes: n[4], writtenBytes: n[6] * SECTOR, writeMs: n[7],
      busyMs: n[9], flushes: n[15] ?? null, flushMs: n[16] ?? null};
  }
  return null;
}

// Finds the disk once. The volume can be on a partition, and only the whole disk counts flushes.
export function openDisk(folder) {
  try {
    const part = deviceOf(readFileSync('/proc/self/mountinfo', 'utf8'), folder);
    if (!part) return {unavailable: 'the volumes are not on a disk that the kernel counts'};
    let device = part;
    try {
      readFileSync(`/sys/dev/block/${part}/partition`);
      device = readFileSync(`/sys/dev/block/${part}/../dev`, 'utf8').trim();
    } catch { /* not a partition */ }
    const first = counters(readFileSync('/proc/diskstats', 'utf8'), device);
    return first ? {name: first.name, device} : {unavailable: 'the kernel shows no counters for the disk'};
  } catch (error) {
    return {unavailable: 'the counters cannot be read: ' + error.code};
  }
}

export function readDisk({device}) {
  if (!device) return null;
  try {
    const now = counters(readFileSync('/proc/diskstats', 'utf8'), device);
    // The time in which at least one process of the engine waited for a disk, in microseconds.
    let pressureMs = null;
    try { pressureMs = Number(/^some .*total=(\d+)/m.exec(readFileSync('/proc/pressure/io', 'utf8'))[1]) / 1000; } catch { /* not in every kernel */ }
    return now && {...now, pressureMs};
  } catch {
    return null;
  }
}

const hundredths = value => value === null ? null : Math.round(value * 100) / 100;

// Counters of samples in the scored time turned into rates and waiting times.
export function diskUse(disk, samples, from, to) {
  if (!disk) return {unavailable: 'the loader did not record it'};
  if (disk.unavailable) return {unavailable: disk.unavailable};
  const own = samples.filter(s => s.disk && s.at >= from && s.at <= to);
  if (own.length < 2) return {unavailable: 'too few samples in the scored time'};
  const steps = own.slice(1).map((s, i) => [own[i], s]), whole = [own[0], own.at(-1)];
  const grown = ([a, b], field) => b.disk[field] === null ? null : b.disk[field] - a.disk[field];
  // A share of the time or a rate, for the whole time and for the highest sample.
  const rate = (field, scale) => {
    const per = step => { const n = grown(step, field); return n === null ? null : n / (step[1].at - step[0].at) * scale; };
    return per(whole) === null ? {mean: null, max: null} : {mean: hundredths(per(whole)), max: hundredths(highest(steps.map(per)))};
  };
  // From the request to its end, so it includes the wait behind other requests.
  const wait = (time, count) => {
    const per = step => grown(step, count) ? grown(step, time) / grown(step, count) : null;
    const each = steps.map(per).filter(v => v !== null);
    return {mean: hundredths(per(whole)), slowest: each.length ? hundredths(highest(each)) : null};
  };
  return {
    device: disk.name, samples: own.length,
    readMiBPerSecond: rate('readBytes', 1000 / MIB), writtenMiBPerSecond: rate('writtenBytes', 1000 / MIB),
    readsPerSecond: rate('reads', 1000).mean, writesPerSecond: rate('writes', 1000).mean,
    msPerRead: wait('readMs', 'reads'), msPerWrite: wait('writeMs', 'writes'), msPerFlush: wait('flushMs', 'flushes'),
    busyPercent: rate('busyMs', 100), waitingPercent: rate('pressureMs', 100)
  };
}
