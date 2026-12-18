// What the console remembers between visits (ADR-038): the Flow types a
// person watches, each in one partition or in none, and the other states
// counted for each. Names only; a credential is never kept.

import { COUNTED } from './model.mjs';

const KEY = 'ferricstore.console.watch';

/** `values` that are names, each once. */
function names(values) {
  const seen = [];
  for (const value of Array.isArray(values) ? values : []) {
    if (typeof value === 'string' && value !== '' && !seen.includes(value)) {
      seen.push(value);
    }
  }
  return seen;
}

/** Whether `entry` counts `type` in `partition`. */
const counts = (entry, type, partition) => entry.type === type && entry.partition === partition;

/** The watch list `storage` holds; nothing when it holds none it can read. */
export function loadWatch(storage) {
  let kept;
  try {
    kept = JSON.parse(storage.getItem(KEY));
  } catch {
    return [];
  }
  const watch = [];
  for (const entry of Array.isArray(kept) ? kept : []) {
    if (entry === null || typeof entry !== 'object' || typeof entry.type !== 'string' || entry.type === '') {
      continue;
    }
    const partition = typeof entry.partition === 'string' ? entry.partition : '';
    if (!watch.some((seen) => counts(seen, entry.type, partition))) {
      watch.push({ type: entry.type, partition, states: names(entry.states) });
    }
  }
  return watch;
}

/** Keeps `watch` in `storage`; a store that cannot keep it is left alone. */
export function saveWatch(storage, watch) {
  try {
    storage.setItem(KEY, JSON.stringify(watch));
  } catch {
    // Private windows and full stores: the list lasts as long as the page.
  }
}

/**
 * `watch` with `type` in `partition` in it once, counting `states` besides
 * what it had. No partition is the Flows that were given none.
 */
export function watchWith(watch, type, partition, states) {
  const name = type.trim();
  const scope = partition.trim();
  if (name === '') {
    return watch;
  }
  if (!watch.some((entry) => counts(entry, name, scope))) {
    return [...watch, { type: name, partition: scope, states: names(states) }];
  }
  return watch.map((entry) =>
    counts(entry, name, scope) ? { ...entry, states: names([...entry.states, ...states]) } : entry,
  );
}

/** `watch` without `type` in `partition`. */
export function watchWithout(watch, type, partition) {
  return watch.some((entry) => counts(entry, type, partition))
    ? watch.filter((entry) => !counts(entry, type, partition))
    : watch;
}

/** The states `text` names, apart from the ones the node counts by itself. */
export function parseStates(text) {
  return names(text.split(/[\s,]+/)).filter((state) => !COUNTED.includes(state));
}
