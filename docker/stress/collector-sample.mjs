// Reads the checkpoint of the collector once a second, from its volume and with
// its user. Nothing is asked of the source, which would log the question.
import {appendFileSync, existsSync, readFileSync} from 'node:fs';

const CHECKPOINT = '/data/enrolled.checkpoint', QUARANTINE = CHECKPOINT + '.quarantine.jsonl';
const checkpoint = () => {
  const {cursor} = JSON.parse(readFileSync(CHECKPOINT, 'utf8'));
  return {position: cursor.position, since: Date.parse(cursor.since)};
};
// The kernel counts the time of all processors of the engine, not of this container.
function processorTimes() {
  const [user, nice, system, idle, wait, irq, soft, stolen] =
    readFileSync('/proc/stat', 'utf8').split('\n')[0].trim().split(/\s+/).slice(1).map(Number);
  const busy = user + nice + system + irq + soft;
  return {busy, stolen, total: busy + idle + wait + stolen};
}

if (process.argv[2] === 'final') {
  const kept = existsSync(QUARANTINE) ? readFileSync(QUARANTINE, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line)) : [];
  console.log(JSON.stringify({...checkpoint(),
    quarantined: kept.map(e => /^UPDATE orders AS ([rx]_\d+) /.exec(e.query ?? '')?.[1]).filter(Boolean)}));
} else {
  let before = processorTimes();
  setInterval(() => {
    const at = Date.now(), monotonic = Number(process.hrtime.bigint()) / 1e6;
    const times = processorTimes();
    const share = field => 100 * (times[field] - before[field]) / Math.max(1, times.total - before.total);
    const usage = {busy: share('busy'), stolen: share('stolen')};
    before = times;
    appendFileSync('/tmp/samples.jsonl', JSON.stringify({at, monotonic, ...checkpoint(), ...usage}) + '\n');
  }, 1000);
}
