import type { PlatformStats } from '../api/types';
import EmptyState from '../components/EmptyState';
import { formatCount, shortDay } from '../util/format';
import ChartCard from './ChartCard';
import { CATEGORICAL } from './palette';

const MAX_SERIES = CATEGORICAL.light.length;

/**
 * Events per UTC day across the platform, stacked per customer. The
 * customers are names, not an order, so each takes the next categorical
 * slot in fixed order (assigned by rank on the first render of a window
 * and never cycled); past six, the rest fold into "Other". A legend is
 * always present, and the table view names every customer.
 */
export default function PlatformPerDayChart({ stats }: { stats: PlatformStats }) {
  const ranked = stats.topCustomers.map((c) => c.customerId);
  const named = ranked.slice(0, MAX_SERIES);

  const label = (id: string) => Object.hasOwn(stats.byCustomer, id) ? stats.byCustomer[id] ?? id : id;
  const count = (values: Record<string, number>, id: string) => Object.hasOwn(values, id) ? values[id] : 0;
  const hasOther = stats.perDay.some(d => d.events > named.reduce((n, id) => n + count(d.eventsByCustomer, id), 0));
  const series = [...named.map(label), ...(hasOther ? ['Other'] : [])];
  const data = stats.perDay.map(d => {
    const values = named.map(id => count(d.eventsByCustomer, id));
    if (hasOther) values.push(d.events - values.reduce((a, b) => a + b, 0));
    return { ...d, values, label: shortDay(d.day) };
  });
  const peak = Math.max(1, ...data.map(d => d.events));
  const total = stats.totals.events;
  const colors = CATEGORICAL.light.map((color, i) => `light-dark(${color}, ${CATEGORICAL.dark[i]})`).concat('var(--muted)');

  return (
    <ChartCard
      title="Events per day, by customer"
      description="The six busiest customers are shown separately."
      empty={total === 0 ? <EmptyState title="No events on the platform in this window" /> : undefined}
      table={
        <table>
          <caption className="sr-only">Events per day by customer</caption>
          <thead>
            <tr>
              <th scope="col">Day</th>
              {series.map((s, i) => (
                <th key={i} scope="col" className="num">
                  {s}
                </th>
              ))}
              <th scope="col" className="num">
                Total
              </th>
            </tr>
          </thead>
          <tbody>
            {data.map((d) => (
              <tr key={String(d.day)}>
                <td>{d.label}</td>
                {series.map((_, i) => (
                  <td key={i} className="num">
                    {formatCount(d.values[i])}
                  </td>
                ))}
                <td className="num">{formatCount(Number(d.events))}</td>
              </tr>
            ))}
          </tbody>
        </table>
      }
    >
      {() => (
        <div role="img" aria-label={`Events per day by customer over ${data.length} days: ${total} events from ${stats.totals.customers} customers`}>
          <div className="stacked">
            {data.map(d => <div key={d.day} title={d.label + ' · ' + series.map((s, i) => s + ' ' + d.values[i]).join(', ')}>
              {d.values.map((n, i) => <span key={i} style={{ background: colors[i], height: 100 * n / peak + '%' }} />)}
            </div>)}
          </div>
          <div className="row-line muted small"><span>{data[0]?.label}</span><span>{data[data.length - 1]?.label}</span></div>
          <div className="legend">{series.map((s, i) => <span key={i}><i style={{ background: colors[i] }} />{s}</span>)}</div>
        </div>
      )}
    </ChartCard>
  );
}
