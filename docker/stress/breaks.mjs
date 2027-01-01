// Helps the tests that break a sound run one thing at a time. No stack.
import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import {mkdtempSync, readFileSync, rmSync, writeFileSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {compare} from './compare.mjs';
import {linesOf} from './sound.mjs';

const own = name => fileURLToPath(new URL(name, import.meta.url));
export const LIST = linesOf(readFileSync(own('qualification.list'), 'utf8'));

// Changes values and takes all changes back. Copies of all records for each case would take too long.
export function editor() {
  const undo = [];
  return {
    put(object, key, value) {
      const had = key in object, old = object[key];
      undo.push(() => { if (had) object[key] = old; else delete object[key]; });
      if (value === undefined) delete object[key];
      else object[key] = value;
    },
    back() { while (undo.length) undo.pop()(); }
  };
}

const NAMES = /^load-\d+$/;
// Every value of a result or of its records under the name of its field. Customers and positions in a list do
// not tell fields apart, except in a row whose values have different meanings.
export function fields(value, {rows = () => false} = {}) {
  const found = new Map();
  (function walk(value, path, holder, key) {
    if (value && typeof value === 'object' && Object.keys(value).length) {
      const list = Array.isArray(value) && !rows(path);
      for (const k of Object.keys(value)) walk(value[k], [...path, list || NAMES.test(k) ? '*' : k], value, k);
      return;
    }
    const name = path.join('.');
    if (!found.has(name)) found.set(name, []);
    found.get(name).push({holder, key, value});
  })(value, [], null, null);
  return found;
}
// What a field held, to see whether a case changed it.
export const content = places => places?.map(({value}) => JSON.stringify(value)).join(' ');

// "*" stands for one step of a name, "**" for any number of them, and {a,b} for either.
export const named = pattern => new RegExp('^' + pattern.replaceAll('.', '\\.').replaceAll('**', '#').replaceAll('*', '[^.]+').replaceAll('#', '.*')
  .replace(/\{([^}]*)\}/g, (_, either) => `(${either.replaceAll(',', '|')})`) + '$');

// Says all that is wrong at once.
export const nothing = wrong => assert.equal(wrong.length, 0, `${wrong.length} wrong:\n${wrong.join('\n')}`);

// Every field of a result needs a line in a table: the groups of cases that break it, or why nothing has to.
// A case has to change the field, so a line that names the wrong cases is found too.
export function coverage(table) {
  const lines = table.map(([pattern, by]) => ({pattern, by, test: named(pattern)})), of = name => lines.find(line => line.test.test(name));
  const changed = new Map();
  return {
    // Remembers what a case of this group has changed.
    note(group, before, result) {
      const seen = changed.get(group) ?? changed.set(group, new Set()).get(group);
      if (!result) return;
      const after = fields(result);
      for (const name of new Set([...before.keys(), ...after.keys()])) if (!seen.has(name) && Array.isArray(of(name)?.by) && content(before.get(name)) !== content(after.get(name))) seen.add(name);
    },
    missing(results, limits) {
      const wrong = new Set(), used = new Set(), exists = (name, groups) => { for (const group of groups) if (!changed.has(group)) wrong.add(`${name}: there is no case ${group}`); };
      for (const result of results) for (const name of fields(result).keys()) {
        const line = of(name);
        if (!line) { wrong.add(`${name}: has no line`); continue; }
        used.add(line);
        if (!Array.isArray(line.by)) continue;
        exists(name, line.by);
        if (!line.by.some(group => changed.get(group)?.has(name))) wrong.add(`${name}: no case of ${line.by} changes it`);
      }
      for (const line of lines) if (!used.has(line)) wrong.add(`${line.pattern}: is no field any more`);
      for (const [given, known] of limits) {
        for (const name of new Set([...Object.keys(given), ...Object.keys(known)])) if (!(name in given && name in known)) wrong.add(`limit ${name}: is only in one of the settings and the test`);
        for (const [name, groups] of Object.entries(known)) if (Array.isArray(groups)) exists(name, groups);
      }
      return [...wrong];
    }
  };
}

// Takes each value away from the records, in three ways. `passes` looks at them then and says why the run still counts.
export function withoutValues(records, harmless, skipped, rows, passes, only = /./) {
  const wrong = [];
  for (const [name, places] of fields(records, {rows})) {
    if (!only.test(name)) continue;
    const reason = harmless.find(([pattern]) => named(pattern).test(name));
    if (reason) { skipped.add(reason[0]); continue; }
    // The one in the middle stands for all of them.
    const {holder, key, value} = places[Math.floor(places.length / 2)];
    for (const [what, to] of [['null', null], ['missing', undefined], ['not a number', NaN]]) {
      if (Object.is(value, to)) continue;
      const {put, back} = editor();
      try {
        put(holder, key, to);
        wrong.push(...passes().map(why => `${name} ${what}: ${why}`));
      } catch { /* A run that cannot be scored has no result. */ } finally { back(); }
    }
  }
  return wrong;
}

// Whether the table of a series counts a run, by the rule for a loss. Without a lost copy the exit code alone decides.
export function counted(result, exit) {
  const read = JSON.parse(JSON.stringify(result));
  const {rows: [row]} = compare([{name: 'line', n: 1, exit, result: read}]);
  return {met: row.met, ...row.lossRules};
}

// Writes the files that the runner gives to a report, and runs it as the runner does.
export function reported(script, env, files, args = []) {
  const folder = mkdtempSync(join(tmpdir(), 'stress-'));
  try {
    for (const [name, content] of Object.entries(files)) writeFileSync(join(folder, name), content);
    const {status, stdout, stderr} = spawnSync(process.execPath, [own(script), ...args, folder], {encoding: 'utf8', env: {...env, PROJECT: 'p', REVISION: 'abc'}});
    let result = null;
    try { result = JSON.parse(readFileSync(join(folder, 'result.json'), 'utf8')); } catch { /* the run could not be scored */ }
    return {exit: status, result, summary: stdout, errors: stderr};
  } finally {
    rmSync(folder, {recursive: true, force: true});
  }
}
export const jsonLines = list => list.map(entry => JSON.stringify(entry) + '\n').join('');

// The table that a series prints for these runs.
export function printed(runs) {
  const input = runs.map(({name, n, exit, result}) => [name, n, exit, result ? JSON.stringify(result) : ''].join('\t') + '\n').join('');
  return spawnSync(process.execPath, [own('compare.mjs')], {encoding: 'utf8', input, maxBuffer: 1e8}).stdout;
}
