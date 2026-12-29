// Where the alerts of a delivery run go, and what the platform may record
// about them. No I/O except for the runner, so tests need no stack.
import {pathToFileURL} from 'node:url';
import {customerName, settings} from './schedule.mjs';

// Alerts of these can stay undelivered for as long as the retries last.
const UNRELIABLE = ['slow', 'refuse', 'fail', 'hang'];
export const reliable = kind => !UNRELIABLE.includes(kind);

// Everything is configured, also what is not approved. The approvals are in deliveries.sql.
export function destinations({customers, delivery: {receivers}}) {
  const names = Array.from({length: customers}, (_, i) => customerName(i + 1));
  const having = test => names.filter(customer => test(receivers[customer]));
  return {
    webhooks: names.map(customer => `${customer}=https://receivers:8443/${customer}`).join(','),
    // The second channel of these customers has an address that nobody approved.
    emails: having(kind => kind === 'partial').map(customer => `${customer}=${customer}@example.invalid`).join(','),
    unreliable: having(kind => !reliable(kind))
  };
}

const channels = text => (text ?? '').split(',').filter(Boolean);

// One alert as the gateway shows it. A run without delivery approves nobody.
export function consistent({delivery, notifiedChannels, deliveredAt, ruleChannels}, approved) {
  const told = channels(notifiedChannels);
  if (Boolean(deliveredAt) !== told.length > 0) return false;
  if (told.some(channel => channel !== 'slack') || told.length && !approved) return false;
  const complete = channels(ruleChannels).every(channel => told.includes(channel));
  switch (delivery) {
    case 'FAILED': case 'SUPPRESSED': return !told.length;
    case 'SENT': return told.length > 0 && complete;
    case 'PARTIAL': return told.length > 0 && !complete;
    case 'PENDING': return approved && !complete;
    default: return false;
  }
}

// The runner reads one line each: webhooks, e-mail addresses, customers whose alerts it does not wait for.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const d = destinations(settings(process.env));
  console.log([d.webhooks, d.emails, d.unreliable.join(',')].join('\n'));
}
