import type { AlertDetail, AlertRow, Delivery } from '../api/types';
import { humanize } from './format';

/** A provider may have accepted a message before the receipt was lost. */
export function deliveryLabel(status: Delivery): string {
  if (status === 'FAILED') return 'No confirmation';
  if (status === 'PARTIAL') return 'Partly confirmed';
  return humanize(status);
}

/** "slack,email" -> ["slack", "email"]; null and blanks -> []. */
export function channels(commaSeparated: string | null | undefined): string[] {
  if (!commaSeparated) return [];
  return commaSeparated
    .split(',')
    .map((c) => c.trim())
    .filter(Boolean);
}

/** Receipts remain valid during retries. Only show missing confirmations after delivery attempts end. */
export function deliverySummary(source: AlertRow | AlertDetail) {
  const alert = 'alert' in source ? source.alert : source;
  const confirmed = 'alert' in source ? source.notifiedChannels : channels(source.notifiedChannels);
  const pending = alert.delivery === 'PENDING';
  const suppressed = alert.delivery === 'SUPPRESSED';
  const unconfirmed = pending || suppressed ? [] : 'alert' in source
    ? source.undeliveredChannels
    : channels(source.ruleChannels).filter(channel => !confirmed.includes(channel));
  return { label: deliveryLabel(alert.delivery), pending, confirmed, unconfirmed };
}
