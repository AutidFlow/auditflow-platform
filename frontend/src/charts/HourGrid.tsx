import { useState } from 'react';

const days = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];

export default function HourGrid({ data }: { data: number[][] }) {
  const max = Math.max(1, ...data.flat());
  const [readout, setReadout] = useState('');
  const [numbers, setNumbers] = useState(false);
  return <section className="card">
    <div className="card-title">
      <h2>Events by hour</h2>
      <button type="button" className="btn btn-ghost" aria-pressed={numbers} onClick={() => setNumbers(v => !v)}>
        {numbers ? 'Show intensity' : 'Show counts'}
      </button>
    </div>
    <div className="chart-body">
      <table className={numbers ? 'hour-counts' : 'heat'} onMouseLeave={() => setReadout('')}>
        <caption className="sr-only">Events by weekday and hour, UTC</caption>
        <thead><tr><th>UTC</th>{data[0]?.map((_, h) => <th scope="col" key={h}><span className={!numbers && h % 4 !== 0 ? 'sr-only' : ''}>{h}</span></th>)}</tr></thead>
        <tbody>{data.map((hours, d) => <tr key={d}>
          <th scope="row">{days[d]}</th>
          {hours.map((n, h) => {
            const label = `${days[d]} ${h}:00 UTC · ${n.toLocaleString()} events`;
            return <td key={h} onMouseEnter={() => setReadout(label)} title={label}
              data-level={numbers ? undefined : Math.ceil(n / max * 5)}>
              <span className={numbers ? '' : 'sr-only'}>{n}</span>
            </td>;
          })}
        </tr>)}</tbody>
      </table>
    </div>
    <p className="muted small">{readout || `Peak hour · ${Math.max(0, ...data.flat()).toLocaleString()} events`}</p>
  </section>;
}
