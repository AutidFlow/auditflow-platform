// How long an auditor waits for the gateway, and the name of an end that the auditor causes. The gateway ends a
// report after 10 minutes, or if it cannot send anything for 20 seconds. Its client has to wait longer than
// that. Otherwise an end of its own would look like a connection that the gateway broke.
import {GATEWAY_LIMIT_SECONDS} from './held.mjs';

// Every answer has to begin in this time, and any but a report has to be complete by then.
export const START_MS = 120000;
// A report may take longer as long as it moves. No two parts of it may be this far apart.
export const STALL_MS = 60000;
// The gateway should have ended it before.
export const REPORT_MS = 1000 * (GATEWAY_LIMIT_SECONDS + 60);

export class EndedByClient extends Error {
  name = 'EndedByClient';
}

// For one request, which takes the signal. Call `moved` for each part of a report and `done` at the end.
export function patience(what) {
  const control = new AbortController();
  const endAfter = (ms, problem) => setTimeout(() => control.abort(new EndedByClient(`The client ended ${what}, which ${problem} ${ms / 1000} s`)), ms);
  const whole = endAfter(REPORT_MS, 'was not complete after');
  let next = endAfter(START_MS, 'got no answer within');
  return {
    signal: control.signal,
    moved() {
      clearTimeout(next);
      next = endAfter(STALL_MS, 'stood still for');
    },
    done() {
      clearTimeout(next);
      clearTimeout(whole);
    }
  };
}
