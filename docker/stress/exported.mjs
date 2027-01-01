// Checks a report while it is read, line by line, for the customer who asked for
// it. No I/O, so tests need no stack. A report can be too large to keep.
import assert from 'node:assert/strict';

// Every event of the load names its customer, for example in its resource and in its evidence key.
export function exported(name) {
  let head = '', tail = '', rest = '', lines = 0;
  function check(line, cut = false) {
    const found = [...line.matchAll(/load-\d+/g)].filter(m =>
      // The last name of a part can be incomplete.
      !(cut && m.index + m[0].length === line.length && name.startsWith(m[0])));
    assert.ok(found.every(m => m[0] === name), 'foreign marker in an export');
    if (cut || !line.includes('controls=')) return;
    assert.ok(found.length, 'an event without its customer in an export');
    lines++;
  }
  return {
    add(text) {
      if (head.length < 8192) head += text;
      tail = (tail + text).slice(-200);
      const complete = (rest + text).split('\n');
      rest = complete.pop();
      for (const line of complete) check(line);
    },
    // Also for a report that was given up or broke off. The part that was read has left the gateway too.
    cut() { check(rest, true); },
    // Returns the number of events of a complete report.
    end() {
      check(rest);
      const promised = Number(/^Events: (\d+)$/m.exec(head)?.[1] ?? NaN);
      const reached = Number(/\nEND OF REPORT, (\d+) events\n$/.exec(tail)?.[1] ?? NaN);
      assert.deepEqual([reached, lines], [promised, promised], 'the lines of a report disagree with its totals');
      assert.ok(head.includes('Customer: ' + name + '\n'), 'a report of somebody else');
      return promised;
    }
  };
}
