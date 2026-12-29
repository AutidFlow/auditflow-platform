import { useState } from 'react';
import { Link } from 'react-router-dom';
import type { Stats } from '../api/types';
import { deltaText, shortDay } from '../util/format';
import { withCustomRange } from '../util/timeRange';
import ChartCard from './ChartCard';

const lanes = ['Events', 'Anomalous', 'Critical', 'Alerts'];

/** One time axis, independent scales. Clamp the first and last drill-down to
 * the actual query window so a partial UTC day never gains extra records. */
export default function Activity({ stats }: { stats: Stats }) {
  const hourly = stats.perHour.length > 0;
  const rows = (hourly ? stats.perHour : stats.perDay).map(bucket => {
    const stamp = 'hour' in bucket ? bucket.hour : bucket.day;
    const start = Date.parse(stamp);
    const end = start + (hourly ? 3600000 : 86400000);
    const from = new Date(Math.max(start, Date.parse(stats.window.from)));
    const to = new Date(Math.min(end, Date.parse(stats.window.to)));
    const label = shortDay(stamp.slice(0, 10)) + (hourly ? ' ' + stamp.slice(11, 16) : '');
    return {
      stamp, label, url: '/audit-log?' + withCustomRange(new URLSearchParams(), from, to),
      values: [bucket.events, bucket.anomalous, bucket.byRisk.CRITICAL ?? 0, bucket.alerts],
      risks: bucket.byRisk,
    };
  });
  const [index, select] = useState<number | null>(null);
  const active = index === null ? null : rows[index];
  const { totals, previous } = stats;
  const sums = [totals.events, totals.anomalous, totals.critical, totals.alerts];
  const before = [previous.events, previous.anomalous, previous.critical, previous.alerts];
  const peaks = lanes.map((_, j) => Math.max(1, ...rows.map(r => r.values[j])));
  const unit = hourly ? 'hour' : 'day';

  return <ChartCard title="Activity" description={`Events and alerts by ${unit} in UTC. Each row uses its own scale.`}
    table={<table><caption className="sr-only">Events per {unit} by risk level</caption>
      <thead><tr><th>UTC</th><th>Events</th><th>Low</th><th>Medium</th><th>High</th><th>Critical</th><th>Anomalous</th><th>Alerts</th></tr></thead>
      <tbody>{rows.map(r => <tr key={r.stamp}>
        <td><Link to={r.url}>{r.label}</Link></td><td>{r.values[0]}</td>
        {['LOW', 'MEDIUM', 'HIGH', 'CRITICAL'].map(k => <td key={k}>{r.risks[k] ?? 0}</td>)}
        <td>{r.values[1]}</td><td>{r.values[3]}</td>
      </tr>)}</tbody></table>}>
    {width => <div className="activity">
      <div className="lane-labels">
        {lanes.map((label, i) => <div key={label} className="lane-label">
          <span className="stat-label">{label}</span>
          <strong>{sums[i].toLocaleString()}</strong>
          <span className="change" title={`Previous window: ${before[i].toLocaleString()}`}>{deltaText(sums[i], before[i])}</span>
        </div>)}
      </div>
      <div className="plot" aria-label={`Activity by ${unit}, open a column to inspect events`} role="group"
        onMouseLeave={() => select(null)} onBlur={() => select(null)}>
        {rows.map((row, i) => {
          const stride = Math.ceil(rows.length * (hourly ? 110 : 62) / Math.max(width - 150, 120));
          const tick = i % stride === 0 && (i === 0 || rows.length - i >= stride);
          return <Link key={row.stamp} to={row.url} className={`column${i === index ? ' inspecting' : ''}`}
            tabIndex={i === (index ?? 0) ? 0 : -1}
            aria-label={row.label + ' UTC, ' + lanes.map((lane, j) => row.values[j] + ' ' + lane).join(', ')}
            onFocus={() => select(i)} onMouseEnter={() => select(i)}
            onKeyDown={e => {
              const shift = e.key === 'ArrowRight' ? 1 : e.key === 'ArrowLeft' ? -1 : 0;
              if (!shift) return;
              e.preventDefault();
              const next = shift === 1 ? e.currentTarget.nextElementSibling : e.currentTarget.previousElementSibling;
              if (next instanceof HTMLElement) next.focus();
            }}>
            {row.values.map((value, j) => <span className="track" key={j}>
              {value > 0 && <span className="bar" style={{ height: (100 * value / peaks[j]) + '%' }} />}
            </span>)}
            {tick && <span className="tick">{row.label}</span>}
          </Link>;
        })}
      </div>
      <div className="readout small">{active
        ? <><strong>{active.label} UTC</strong>{lanes.map((lane, i) => <span key={lane}>{lane} <b>{active.values[i].toLocaleString()}</b></span>)}</>
        : <span className="muted">Changes compare with the preceding window. Select a {unit} to inspect its events.</span>}
      </div>
    </div>}
  </ChartCard>;
}
