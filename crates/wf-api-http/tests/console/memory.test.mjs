// What the console remembers between visits: the Flow types a person
// watches, each in one partition or in none. Never a credential.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { loadWatch, parseStates, saveWatch, watchWith, watchWithout } from '../../src/console/assets/memory.mjs';

/// A `localStorage` that keeps what it is given, or throws when `broken`.
function storage(initial = {}, broken = false) {
  const kept = new Map(Object.entries(initial));
  return {
    kept,
    getItem(name) {
      if (broken) {
        throw new Error('storage is off');
      }
      return kept.has(name) ? kept.get(name) : null;
    },
    setItem(name, value) {
      if (broken) {
        throw new Error('storage is full');
      }
      kept.set(name, String(value));
    },
  };
}

test('nothing is watched until something is', () => {
  assert.deepEqual(loadWatch(storage()), []);
  assert.deepEqual(loadWatch(storage({}, true)), []);
  assert.deepEqual(loadWatch(null), []);
});

test('what is saved is read back', () => {
  const store = storage();
  const watch = [
    { type: 'order', partition: '', states: ['new', 'paid'] },
    { type: 'order', partition: 'tenant-a', states: [] },
    { type: 'payment', partition: '', states: [] },
  ];
  saveWatch(store, watch);
  assert.deepEqual(loadWatch(store), watch);
  assert.deepEqual([...store.kept.keys()], ['ferricstore.console.watch']);
  // A store that cannot keep it is no failure of the page.
  saveWatch(storage({}, true), watch);
  saveWatch(null, watch);
});

test('what another page left there is read only when it is a watch list', () => {
  const read = (text) => loadWatch(storage({ 'ferricstore.console.watch': text }));
  assert.deepEqual(read('not json'), []);
  assert.deepEqual(read('{"type":"order"}'), []);
  assert.deepEqual(read('[{"type":"order","states":["new"]},{"type":7},"x",{"type":""},{"type":"p","states":"no"}]'), [
    { type: 'order', partition: '', states: ['new'] },
    { type: 'p', partition: '', states: [] },
  ]);
  assert.deepEqual(read('[{"type":"a","states":["ok",7,"","ok"]}]'), [{ type: 'a', partition: '', states: ['ok'] }]);
  // A partition is a name; anything else is none, and a pair is kept once.
  assert.deepEqual(read('[{"type":"a","partition":"t1"},{"type":"a","partition":7},{"type":"a","partition":"t1"},{"type":"a"}]'), [
    { type: 'a', partition: 't1', states: [] },
    { type: 'a', partition: '', states: [] },
  ]);
});

test('a type is watched once in a partition, with every state asked for it', () => {
  let watch = watchWith([], 'order', '', []);
  assert.deepEqual(watch, [{ type: 'order', partition: '', states: [] }]);
  watch = watchWith(watch, 'payment', '', ['pending']);
  watch = watchWith(watch, 'order', '', ['new', 'paid']);
  watch = watchWith(watch, 'order', '', ['paid', 'shipped']);
  assert.deepEqual(watch, [
    { type: 'order', partition: '', states: ['new', 'paid', 'shipped'] },
    { type: 'payment', partition: '', states: ['pending'] },
  ]);
  // The same type in a partition is another row.
  watch = watchWith(watch, 'order', ' tenant-a ', ['new']);
  assert.deepEqual(watch[2], { type: 'order', partition: 'tenant-a', states: ['new'] });
  // A name is trimmed, and nothing is no name.
  assert.deepEqual(watchWith([], '  order ', '', []), [{ type: 'order', partition: '', states: [] }]);
  assert.deepEqual(watchWith(watch, '   ', '', ['x']), watch);
  assert.deepEqual(watchWithout(watch, 'order', ''), [
    { type: 'payment', partition: '', states: ['pending'] },
    { type: 'order', partition: 'tenant-a', states: ['new'] },
  ]);
  assert.deepEqual(watchWithout(watch, 'order', 'tenant-b'), watch);
  assert.deepEqual(watchWithout(watch, 'nope', ''), watch);
});

test('states are names apart by commas or spaces, each once', () => {
  assert.deepEqual(parseStates(''), []);
  assert.deepEqual(parseStates(' new, paid  shipped,new ,, '), ['new', 'paid', 'shipped']);
  // The states the node counts by itself are not asked for again.
  assert.deepEqual(parseStates('queued running new completed failed cancelled'), ['new']);
});
