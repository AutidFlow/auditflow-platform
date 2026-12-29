// Writes the statements of the schedule to standard output, which leads to the
// MySQL client. It does not wait for anything that the platform does.
import {readFileSync, writeFileSync} from 'node:fs';
import {plan, settings, statement} from './collector-plan.mjs';

if (process.argv[2] === 'refused') {
  // Dated 13 hours ago, which is older than intake takes here. Not a wait: they were written just now.
  process.stdout.write("SET time_zone='-13:00';\n");
  for (let i = 0; i < settings(process.env).refusedRows; i++) process.stdout.write(statement('x_' + i));
} else if (process.argv[2] === 'until') {
  // The runner waits here for a time of the schedule.
  const {startedAt} = JSON.parse(readFileSync('/tmp/load.json', 'utf8'));
  setTimeout(() => {}, Math.max(0, startedAt + Number(process.argv[3]) - Date.now()));
} else {
  const p = plan(settings(process.env));
  const startedAt = Date.now() + 500;
  writeFileSync('/tmp/load.json', JSON.stringify({startedAt, rows: p.rows}), {mode: 0o600});
  let n = 0;
  const timer = setInterval(() => {
    let due = '';
    for (; n < p.rows && startedAt + p.due(n) <= Date.now(); n++) due += statement('r_' + n);
    if (due) process.stdout.write(due);
    if (n === p.rows) clearInterval(timer);
  }, 10);
}
