// How both load profiles treat an answer other than success. No I/O, so tests
// need no stack.

// Only these say that the platform is busy. Any other answer to a customer's
// own valid batch is a defect, even if a later attempt succeeds.
export const isRefusal = status => status === 429 || status === 503;

export function refusalKind(status, refusal) {
  let message = '';
  try { message = JSON.parse(refusal).message || ''; } catch { /* classify by HTTP status */ }
  // Backlog and tenant quota deliberately share the same public refusal.
  return message.startsWith('too many events') ? '429-event-capacity'
    : message.startsWith('too many requests are waiting') ? '503-in-flight'
    : message.startsWith('too many requests') ? '429-ip'
    : message.startsWith('the events could not be stored') ? '503-storage'
    : String(status);
}
// How often one batch was refused in a row. It is sent until it is accepted, so all of its refusals follow
// each other. An attempt without an answer is not a refusal and does not end the row.
export const refusedInARow = refusals =>
  Object.entries(refusals).reduce((n, [kind, times]) => /^(429|503)/.test(kind) ? n + times : n, 0);
// Respect Retry-After, with jitter so that refused senders do not return together.
export const retryDelay = response =>
  Math.max(1,Number(response?.headers.get('retry-after'))||1)*1000 + Math.random()*200;
