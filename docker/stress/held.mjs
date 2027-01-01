// Whether one report was under way for as long as a run with HOLD_REPORT needs. No I/O, so tests need no stack.

// The value of audit.database.report-timeout, after which the gateway cuts a download.
export const GATEWAY_LIMIT_SECONDS = 600;
const TOLERANCE_SECONDS = 10;

// What is wrong with it, or null. A download that breaks off early has kept no old snapshot of the database for long.
export function heldProblem({plannedSeconds, heldSeconds, ended}) {
  if (ended === 'complete') return 'The report was too short to be held';
  if (ended === 'ended by the client') return 'The report stood still until its client ended it';
  const needed = Math.min(plannedSeconds, GATEWAY_LIMIT_SECONDS);
  return !(heldSeconds >= needed - TOLERANCE_SECONDS) ? `The report was held for ${heldSeconds} s instead of ${needed} s` : null;
}
