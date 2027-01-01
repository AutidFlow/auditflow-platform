// Run against the offline artifact. Only the guide's own logic runs here.
// Visual Explainer handles the diagram and checks its responsive layout.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInContext } from 'node:vm';
import { JSDOM } from 'jsdom';

const load = path => readFileSync(new URL(path, import.meta.url), 'utf8');
const graph = JSON.parse(load('../.ua/knowledge-graph.json'));
const dom = new JSDOM(load('auditflow.html'), { runScripts: 'outside-only' });
const { document } = dom.window;
const byId = id => document.getElementById(id);
const change = (id, value, event = 'change') => {
  byId(id).value = value;
  byId(id).dispatchEvent(new dom.window.Event(event));
};
assert.deepEqual(JSON.parse(byId('graph').textContent), graph);
assert.ok(document.querySelector('meta[http-equiv="Content-Security-Policy"]').content.includes("default-src 'none'"));
assert.equal(document.querySelectorAll('script[src], img[src^="http"], link[href^="http"]').length, 0);
assert.equal(byId('guideLogic').textContent.trim(),
  load('auditflow.src.html').split('<script id="guideLogic">')[1].split('</script>')[0].trim());
dom.window.matchMedia = () => ({ matches: false });
runInContext(byId('guideLogic').textContent, dom.getInternalVMContext());

const runs = JSON.parse(load('stress-samples.json'));
const format = n => n.toLocaleString('en-US');
assert.deepEqual(JSON.parse(byId('runData').textContent), runs);
assert.equal(byId('runChoice').value, '0');
assert.equal(byId('runChoice').options.length, runs.length);
assert.equal(byId('runRows').rows.length, runs.length);
assert.match(byId('runScope').textContent, /0 unexpected customer markers/);
assert.match(byId('runScope').textContent, /only the synthetic data/);
for (const [i, run] of runs.entries()) {
  const { customers, partitions, events, alerts, peakLag, storageMs, samples } = run;
  const option = byId('runChoice').options[i];
  assert.equal(option.value, String(i));
  assert.ok(option.textContent.startsWith(format(customers)+' customers'));
  if (partitions === 24) assert.match(option.textContent, /\(new\)/);
  if (partitions === 6) assert.match(option.textContent, /\(prior\)/);
  change('runChoice', String(i));
  const row = byId('runRows').rows[i];
  assert.equal(row.getAttribute('aria-current'), 'true');
  assert.equal(byId('runRows').querySelectorAll('[aria-current="true"]').length, 1);
  const duration = Math.floor(storageMs/60000)+'m '+((storageMs%60000)/1000).toFixed(3)+'s';
  assert.deepEqual(Array.from(row.cells, cell => cell.textContent),
    [option.textContent, format(partitions), format(events), format(alerts), duration, format(peakLag)]);
  assert.equal(byId('runFacts').textContent, format(events)+' unique events · '+format(partitions)+' Kafka partitions');
  assert.equal(byId('runAxis').children.length, 5);
  assert.equal(byId('runSeek').max, String(samples.length-1));
  assert.equal(byId('runProfile').getAttribute('d').split('L').length, samples.length);
  const gaps = samples.map(([,a,b]) => Math.max(0, a-b));
  const largest = Math.max(...gaps);
  assert.equal(byId('runGap').textContent, format(largest));
  byId('runLast').click();
  assert.equal(byId('runAccepted').textContent, format(events));
  assert.equal(byId('runStored').textContent, format(events));
  assert.equal(byId('runGap').textContent, '0');
  byId('runPeak').click();
  assert.equal(byId('runSeek').value, String(gaps.indexOf(largest)));
  const minute = samples.findIndex(([t]) => t >= 60);
  assert.equal(byId('runMinute').disabled, minute < 0);
  if (minute >= 0) {
    byId('runMinute').click();
    assert.equal(byId('runSeek').value, String(minute));
  }
  const ahead = Math.max(0,samples.findIndex(([,a,b]) => b > a));
  change('runSeek', String(ahead), 'input');
  assert.equal(byId('runGap').textContent, format(gaps[ahead]));
  change('runSeek','0','input');
  assert.equal(byId('runStored').textContent, format(samples[0][2]));
}
change('runChoice', '0');
assert.equal(byId('runRows').rows[0].getAttribute('aria-current'), 'true');

assert.match(byId('result').textContent, /Allowed/);
change('reason', 'none');
assert.match(byId('result').textContent, /400/);
change('reason', 'down');
assert.match(byId('result').textContent, /read stops/);
change('intent', 'change');
assert.match(byId('result').textContent, /403/);
change('intent', 'ownrule');
assert.match(byId('result').textContent, /403/);
change('role', 'admin');
assert.match(byId('result').textContent, /rolls back/);
change('intent', 'export');
assert.match(byId('result').textContent, /download stops/);
change('reason', 'yes');
for (const role of ['auditor','analyst','admin']) {
  change('role', role);
  for (const action of ['own','preview','ownrule','export','other','otherexport','change']) {
    change('intent',action);
    const allowed = action === 'own' || action === 'other' || (action === 'ownrule' && role === 'admin') ||
      (['preview','export'].includes(action) && role !== 'auditor');
    assert.match(byId('result').textContent, allowed ? /Allowed/ : /403/, role + ' ' + action);
  }
}
byId('platform').click();
change('intent', 'other');
assert.match(byId('result').textContent, /403/);
change('intent', 'own');
assert.match(byId('result').textContent, /Allowed/);

assert.equal(byId('download').disabled, true);
change('tour', '9');
assert.equal(byId('filePath').getAttribute('href'), '../docker/stress/README.md');
assert.equal(byId('results').children.length, graph.tour[9].nodeIds.length);
change('tour', '0');
byId('next').click();
assert.equal(byId('tour').value, '1');
byId('prev').click();
byId('addStop').click();
const count = graph.tour[0].nodeIds.length;
assert.equal(byId('itinerary').children.length, count);
byId('addStop').click();
assert.equal(byId('itinerary').children.length, count);
change('find', 'TenantJdbc.java', 'input');
assert.equal(byId('name').textContent,'TenantJdbc.java');
assert.ok(byId('filePath').getAttribute('href').endsWith('/TenantJdbc.java'));
byId('add').click();
byId('connections').querySelector('button').click();
assert.notEqual(byId('name').textContent,'TenantJdbc.java');
change('layer', 'layer:console');
assert.ok(byId('filePath').getAttribute('href').includes('frontend/'));
change('find', 'unlisted-unlisted', 'input');
assert.equal(byId('selected').hidden,true);
byId('all').click();
assert.equal(byId('results').children.length,graph.nodes.length);

const row = byId('itinerary').firstElementChild;
const note = row.querySelector('textarea');
note.value = 'Trace rejected records.';
note.dispatchEvent(new dom.window.Event('input'));
row.querySelector('[aria-label^="Move down"]').click();
assert.equal(byId('itinerary').children[1].querySelector('textarea').value, note.value);
byId('itinerary').firstElementChild.querySelector('[aria-label^="Remove"]').click();
assert.equal(byId('itinerary').children.length, count);
change('notes','<b>Review</b> [fake](https://example.invalid)','input');
const md = byId('preview').textContent;
assert.ok(md.includes('> Trace rejected records.'));
assert.ok(md.includes('TenantJdbc.java'));
assert.ok(!md.includes('<b>') && !md.includes('[fake]'));
assert.ok(md.includes('[Open source](../'));
let file;
dom.window.URL.createObjectURL = blob => { file = blob; return 'blob:local' };
dom.window.HTMLAnchorElement.prototype.click = function () { assert.equal(this.download,'auditflow-guide.md') };
byId('download').click();
assert.equal(file.size, Buffer.byteLength(md));
dom.window.close();
console.log('Guide checks passed. Offline assets, access rules, stress comparisons and timelines, tour, search, connections, notes and Markdown export.');
