// How far one clock is ahead of another during a run, from regular samples.
// The engine corrects its time of day in small steps, so two samples at the
// ends of a run say little about the time between them. No I/O, so tests need
// no stack. Times are in milliseconds.
import {round} from './percentiles.mjs';

// Without a usable sample for longer than this nobody knows what the clocks did.
export const GAP_LIMIT_MS = 5000;
// A slower answer says too little about the offset. It is left out.
export const UNCERTAINTY_LIMIT_MS = 5;
// Around a step the offset lies between two samples. A larger range excuses too much.
export const ALLOWANCE_LIMIT_MS = 25;

const hundredths = value => Math.round(value * 100) / 100;

// A sample was taken at a time of the first clock. The offset is what has to be
// added to that time to get the time of the second clock.
export function track(samples) {
  let broken = 0, inexact = 0;
  const usable = [];
  for (const s of samples) {
    if (![s?.at, s?.offsetMs, s?.uncertaintyMs].every(Number.isFinite) || s.uncertaintyMs < 0
      || usable.length && s.at <= usable.at(-1).at) broken++;
    else if (s.uncertaintyMs > UNCERTAINTY_LIMIT_MS) inexact++;
    else usable.push(s);
  }

  // Between two samples the offset lies within both of them.
  const parts = usable.slice(1).map((b, i) => {
    const a = usable[i];
    return {from: a.at, to: b.at, low: Math.min(a.offsetMs - a.uncertaintyMs, b.offsetMs - b.uncertaintyMs),
      high: Math.max(a.offsetMs + a.uncertaintyMs, b.offsetMs + b.uncertaintyMs)};
  });
  // What the second clock can show at the earliest from a part on, and at the latest up to it.
  const earliestFrom = [], latestUpTo = [];
  for (let i = parts.length - 1; i >= 0; i--) earliestFrom[i] = Math.min(parts[i].from + parts[i].low, earliestFrom[i + 1] ?? Infinity);
  parts.forEach((p, i) => { latestUpTo[i] = Math.max(p.to + p.high, latestUpTo[i - 1] ?? -Infinity); });

  function partAt(time) {
    let low = 0, high = parts.length - 1;
    while (low <= high) {
      const middle = (low + high) >> 1;
      if (time < parts[middle].from) high = middle - 1;
      else if (time > parts[middle].to) low = middle + 1;
      else return middle;
    }
    return -1;
  }
  const known = value => time => {
    const i = partAt(time);
    return i < 0 ? null : value(time, i);
  };
  const earliest = known((time, i) => Math.min(time + parts[i].low, earliestFrom[i + 1] ?? Infinity));
  const latest = known((time, i) => Math.max(time + parts[i].high, latestUpTo[i - 1] ?? -Infinity));

  // A change is proven when no single offset fits all samples since the last one.
  // Its time is that of the sample which showed it, on the second clock.
  const changes = [];
  let low = -Infinity, high = Infinity;
  for (const s of usable) {
    const least = s.offsetMs - s.uncertaintyMs, most = s.offsetMs + s.uncertaintyMs;
    if (least > high || most < low) {
      changes.push({at: s.at + s.offsetMs, byMs: hundredths(s.offsetMs - (low + high) / 2)});
      [low, high] = [least, most];
    } else [low, high] = [Math.max(low, least), Math.min(high, most)];
  }
  const offsets = usable.map(s => s.offsetMs);
  const extreme = pick => offsets.length ? hundredths(offsets.reduce((a, b) => pick(a, b))) : null;

  return {
    // Something that happens at or after this time of the first clock cannot
    // carry an earlier time of the second one. Null outside the samples.
    earliest,
    // Something that happened at or before this time cannot carry a later one.
    latest,
    allowance: time => partAt(time) < 0 ? null : latest(time) - earliest(time),
    // For the reported times. Outside the samples the nearest one has to do, and without any the clocks count as equal.
    offset(time) {
      const i = partAt(time);
      if (i >= 0) return (parts[i].low + parts[i].high) / 2;
      if (!usable.length) return 0;
      return (time < usable[0].at ? usable[0] : usable.at(-1)).offsetMs;
    },
    // Whether the samples reach from a time of the first clock to one of the second.
    covers: (from, until) => parts.length > 0 && parts[0].from <= from
      && usable.at(-1).at + usable.at(-1).offsetMs - usable.at(-1).uncertaintyMs >= until,
    summary: {
      samples: usable.length, inexact, broken,
      longestGapMs: parts.length ? round(parts.reduce((gap, p) => Math.max(gap, p.to - p.from), 0)) : null,
      mostUncertainMs: usable.length ? hundredths(usable.reduce((most, s) => Math.max(most, s.uncertaintyMs), 0)) : null,
      lowestOffsetMs: extreme(Math.min), highestOffsetMs: extreme(Math.max), changes
    }
  };
}
