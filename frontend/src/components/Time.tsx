import { formatDateTime } from '../util/format';
import { shortDate } from '../util/timeRange';

export default function Time({ at }: { at: string }) {
  const date = new Date(at);
  return <time className="nowrap" dateTime={at} title={formatDateTime(at)}>
    {shortDate(date)} <span>{date.toISOString().slice(11, 19)}</span>
  </time>;
}
