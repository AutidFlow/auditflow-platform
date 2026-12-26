// Build from a local Understand Anything snapshot. See graph.md for the Docker command.
import { execFileSync } from 'node:child_process';
import { readFileSync as read, writeFileSync, mkdtempSync, rmSync, readdirSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const docs = fileURLToPath(new URL('.', import.meta.url));
const modules = resolve(docs, '..', 'node_modules');
const ve = join(modules, 'visual-explainer');
const graph = JSON.parse(read(resolve(docs, '../.ua/knowledge-graph.json'), 'utf8'));
const ids = new Set(graph.nodes.map(node => node.id));
const members = graph.layers.flatMap(layer => layer.nodeIds);
if (!ids.size || ids.size !== graph.nodes.length ||
    members.length !== ids.size || new Set(members).size !== ids.size ||
    graph.edges.some(edge => !ids.has(edge.source) || !ids.has(edge.target)) ||
    [...graph.layers, ...graph.tour].some(group => group.nodeIds.some(id => !ids.has(id)))) {
  throw new Error('Check graph node IDs and links before building the guide.');
}

const licenses = [read(join(ve, 'LICENSE'), 'utf8')];
function font(variant, family) {
  const name = 'atkinson-hyperlegible-' + variant;
  const dir = join(modules, '@fontsource-variable', name);
  const bytes = read(join(dir, 'files', name + '-latin-wght-normal.woff2'));
  licenses.push(read(join(dir, 'LICENSE'), 'utf8'));
  return `@font-face{font-family:"${family}";font-weight:200 800;font-display:swap;src:url(data:font/woff2;base64,${bytes.toString('base64')}) format("woff2")}`;
}

const template = read(join(docs, 'auditflow.src.html'), 'utf8');
const runs = JSON.parse(read(join(docs, 'stress-samples.json'),'utf8'));
const validCount = n => Number.isSafeInteger(n) && n >= 0;
const runFields = ['customers', 'events', 'alerts', 'peakLag', 'storageMs', 'partitions', 'samples'];
function validRun(run) {
  if (!run || typeof run !== 'object' || Object.keys(run).some(key => !runFields.includes(key))) return false;
  const { customers, events, alerts, peakLag, storageMs, partitions, samples } = run;
  if (![customers, events, alerts, peakLag, storageMs, partitions].every(validCount) ||
      !customers || !events || !storageMs || !partitions || alerts > events ||
      !Array.isArray(samples) || samples.length < 2) return false;
  for (const [i, row] of samples.entries()) {
    if (!Array.isArray(row) || row.length !== 3 || !row.every(validCount)) return false;
    const [t, accepted, stored] = row;
    if (accepted > events || stored > events) return false;
    // The database is read after the loader and can briefly be ahead.
    if (i && (t <= samples[i-1][0] || accepted < samples[i-1][1] || stored < samples[i-1][2])) return false;
  }
  return samples.at(-1)[1] === events && samples.at(-1)[2] === events;
}
if (!Array.isArray(runs) || !runs.length || !runs.every(validRun)) throw new Error('Invalid aggregate stress runs');
const inlineJson = data => JSON.stringify(data).replaceAll('<', '\\u003c').replaceAll('>', '\\u003e').replaceAll('&', '\\u0026');
const policy = template.match(/<meta http-equiv="Content-Security-Policy"[^>]+>/)[0];
const source = template.replace(policy, '')
  .replace('RUN_DATA', () => inlineJson(runs))
  .replace('/*FONT_DATA*/', () => font('next', 'Atkinson') + font('mono', 'Atkinson Mono'))
  .replace('GRAPH_DATA', () => inlineJson(graph));
const work = mkdtempSync(join(tmpdir(), 'auditflow-guide-'));
try {
  const input = join(work, 'auditflow.src.html');
  writeFileSync(input, source);
  const flags = process.argv.includes('--no-check') ? ['--no-check'] : [];
  execFileSync(process.execPath, [join(ve, 'plugins/visual-explainer/kit/render.mjs'), input, ...flags], { stdio: 'inherit' });
  // Remove the renderer's font service and keep licenses with the portable document.
  const html = read(join(work, 'auditflow.html'), 'utf8')
    .replace(/<link\b[^>]*https:\/\/fonts\.(?:googleapis|gstatic)\.com[^>]*>/gi, '')
    .replace('<head>', () => '<head>\n' + policy)
    .replace('</body>', () => '<!--\n' + [...new Set(licenses)].join('\n') + '\n-->\n</body>');
  if (/<(?:link|script|img)\b[^>]*(?:src|href)=["']https?:/i.test(html)) {
    throw new Error('Guide assets must be local.');
  }
  if (!html.includes(policy)) throw new Error('Missing offline policy.');
  for (const name of readdirSync(work).filter(f => f.endsWith('.png'))) {
    const path = join(tmpdir(), name);
    writeFileSync(path, read(join(work, name)));
    console.log('Preview', path);
  }
  writeFileSync(join(docs, 'auditflow.html'), html);
} finally {
  rmSync(work, { recursive: true, force: true });
}
