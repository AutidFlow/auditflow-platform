// Whether the auditors of a run with AUDITORS=1 were served. No I/O, so tests need no stack.

// What they ask for, with its name in a sentence.
export const KINDS = {search: 'searches', statistics: 'requests for statistics', summary: 'report summaries', list: 'ordinary lists', preview: 'previews of a rule', export: 'exports'};
export const LIST_LIMIT_MS = 2000;
// The slow line over which they read a report. At the end of a long run the largest one takes several minutes.
export const REPORT_BYTES_PER_SECOND = 2 * 1048576;

// Nobody agreed to a limit for the time of anything but ordinary lists, so the other times only have to be there.
export function checkAuditors({exports, abandoned, answered = {}, stillRefused = {}, p95Ms = {}, copies = [], unexplained, waitedInVain}, gateways) {
  const missed = [], unfit = [];
  for (const [kind, name] of Object.entries(KINDS)) {
    const served = answered[kind], refused = stillRefused[kind];
    if (!Number.isFinite(served) || !Number.isFinite(refused)) unfit.push(`The record of the auditors does not say how many ${name} were answered`);
    else if (refused > served) missed.push(`Auditors: ${refused} of ${served + refused} ${name} were refused again after their one repeat`);
    else if (!served) unfit.push(`Auditors got no answer to any of their ${name}`);
    else if (!Number.isFinite(p95Ms[kind])) unfit.push(`The record of the auditors has no time for their ${name}`);
  }
  if (p95Ms.list > LIST_LIMIT_MS) missed.push(`Auditors: 95% of the ordinary lists within ${p95Ms.list} ms, limit ${LIST_LIMIT_MS} ms`);
  // Without any answered export the reason is above.
  if (answered.export) {
    if (!(exports > 0)) unfit.push('No auditor read a report to its end');
    if (!(abandoned > 0)) unfit.push('No auditor gave up a report on the way');
  }
  if (copies.filter(n => n > 0).length !== gateways) unfit.push('A gateway answered nothing to the auditors');
  if (unexplained !== 0) unfit.push(`${unexplained ?? 'An unknown number of'} connections of the auditors broke, and no lost copy explains it`);
  if (waitedInVain !== 0) unfit.push(`${waitedInVain ?? 'An unknown number of'} requests of the auditors were ended by their own client, which waited in vain, and no lost copy explains it`);
  return {missed, unfit};
}
