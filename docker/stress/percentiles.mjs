// Shared arithmetic of the scoring modules. All times are in milliseconds.

export const sum = values => values.reduce((a, b) => a + b, 0);
export const round = value => value === null ? null : Math.round(value);
// A long run has more batches than a function can take as arguments.
export const highest = values => values.reduce((a, b) => Math.max(a, b), -Infinity);
// A value that is missing or not a number is within no limit. A plain comparison with it would only be false.
export const within = (value, limit) => Number.isFinite(value) && value <= limit;
export const plus = (time, from) => time === null || from === null ? null : time - from;

// How much two clocks may have moved apart during the run, at worst.
export const clockError = ({before, after}) =>
  Math.abs(after.offsetMs - before.offsetMs) + before.uncertaintyMs + after.uncertaintyMs;

// Nearest rank over events. A null value is an event that never finished. It
// is slower than any other, so it cannot improve a percentile by its absence.
function ranked(weighted) {
  const sorted = weighted.filter(([, n]) => n > 0).sort(([a], [b]) => (a ?? Infinity) - (b ?? Infinity));
  const all = sum(sorted.map(([, n]) => n));
  return p => {
    // An integer comparison. 0.95 * 100 is not exactly 95 in floating point.
    const rank = Math.ceil(Math.round(p * 1000) * all / 1000);
    let reached = 0;
    for (const [value, n] of sorted) {
      reached += n;
      if (reached >= rank) return value;
    }
    return null;
  };
}
export const percentile = (weighted, p) => ranked(weighted)(p);

export function waiting(weighted) {
  const percentileOf = ranked(weighted), at = p => round(percentileOf(p));
  return {p50: at(0.50), p95: at(0.95), p99: at(0.99), unfinished: sum(weighted.filter(([v]) => v === null).map(([, n]) => n))};
}
