// The pieces every page of the console is drawn from (ADR-038): a value,
// a table of records, one record's fields, a failure, an answer as it came.

import { ApiError, CommandError } from '../api.mjs';
import { h } from '../dom.mjs';
import { cell, json, label } from '../format.mjs';
import { hrefOf } from '../model.mjs';

/** What a state means to someone looking for trouble. */
const TONES = {
  queued: 'wait',
  pending: 'wait',
  waiting: 'wait',
  scheduled: 'wait',
  reserved: 'wait',
  half_open: 'wait',
  running: 'run',
  active: 'run',
  completed: 'good',
  approved: 'good',
  closed: 'good',
  committed: 'good',
  confirmed: 'good',
  failed: 'bad',
  rejected: 'bad',
  open: 'bad',
  expired: 'bad',
  cancelled: 'off',
  paused: 'off',
  released: 'off',
  ended: 'off',
};

/** A state as a badge. A state the application named has no tone. */
export function badge(state) {
  const tone = Object.hasOwn(TONES, state) ? TONES[state] : 'plain';
  return h('span', { class: `badge tone-${tone}` }, state);
}

/** The value under `name`, shown by its kind at the moment `now`. */
export function shown(name, value, now) {
  const { text, kind, title } = cell(name, value, now);
  if (kind === 'state') {
    return badge(text);
  }
  return h('span', { class: `value value-${kind}`, title }, text);
}

/** A link to Flow `id`, read in `partition` when one is named. */
export function flowLink(id, partition) {
  return h('a', { href: hrefOf('flow', { id, partition }) }, id);
}

/** The head of the column that holds what can be done to a row. */
export function actsHead() {
  return h('th', { scope: 'col', class: 'acts', 'aria-label': 'Actions' });
}

/**
 * A table with a column for each of `columns` and a row for each of
 * `rows`. `link` gives the address a row's cell leads to, if any. With
 * `acts`, each row ends in what it gives for that row: what can be done.
 */
export function table(columns, rows, now, link = () => null, acts = null) {
  const head = h(
    'tr',
    {},
    columns.map((name) => h('th', { scope: 'col' }, label(name))),
    acts === null ? null : actsHead(),
  );
  const body = rows.map((row) =>
    h(
      'tr',
      {},
      columns.map((name) => {
        const value = shown(name, row?.[name], now);
        const href = link(row, name);
        return h('td', {}, href === null ? value : h('a', { href }, value));
      }),
      acts === null ? null : h('td', { class: 'acts' }, acts(row)),
    ),
  );
  return h('div', { class: 'scroll' }, h('table', {}, h('thead', {}, head), h('tbody', {}, body)));
}

/** Whether `value` holds nothing worth a line. */
function blank(value) {
  if (value === null || value === undefined || value === '') {
    return true;
  }
  if (Array.isArray(value)) {
    return value.length === 0;
  }
  return typeof value === 'object' && !(value instanceof Uint8Array) && Object.keys(value).length === 0;
}

/** Whether `value` has parts of its own. */
const nested = (value) => typeof value === 'object' && !(value instanceof Uint8Array);

/**
 * One record: each field that holds something, then the names of the ones
 * that hold nothing. `skip` names fields shown elsewhere.
 */
export function fields(record, now, skip = []) {
  const names = Object.keys(record).filter((name) => !skip.includes(name));
  const full = names.filter((name) => !blank(record[name]));
  const empty = names.filter((name) => blank(record[name]));
  return h(
    'div',
    {},
    h(
      'dl',
      { class: 'fields' },
      full.map((name) => [
        h('dt', {}, label(name)),
        h('dd', {}, nested(record[name]) ? h('pre', {}, json(record[name], 2)) : shown(name, record[name], now)),
      ]),
    ),
    empty.length === 0 ? null : h('p', { class: 'muted' }, `Empty: ${empty.map(label).join(', ')}`),
  );
}

/** What went wrong, in words a person can act on. */
function told(error) {
  if (error instanceof CommandError && error.code === 'reroute') {
    return 'This member does not lead its group. Open the console on the leader to do this.';
  }
  if (!(error instanceof ApiError)) {
    return error instanceof Error ? error.message : String(error);
  }
  const known = {
    unreachable: 'The node did not answer.',
    server_overloaded: 'The node is busy. Try again in a moment.',
    rate_limited: 'Too many sign-in attempts. Wait a minute and try again.',
    authentication_unavailable: 'The node cannot check a password right now. Try again in a moment.',
    unauthenticated: 'The node did not take this user and password.',
    signed_out: 'Nobody is signed in.',
  };
  return Object.hasOwn(known, error.code) ? known[error.code] : error.message;
}

/** A failure: what was said, its code, and where a query went wrong. */
export function failure(error) {
  const details = error instanceof CommandError ? error.details : {};
  const { line, column } = details.position ?? {};
  // A code that only says "error" adds nothing to what is said.
  const code = (error instanceof ApiError || error instanceof CommandError) && error.code !== 'error' ? error.code : null;
  return h(
    'div',
    { class: 'failure', role: 'alert' },
    h('p', {}, h('strong', {}, told(error)), code === null ? null : [' ', h('code', {}, code)]),
    typeof details.detail === 'string' ? h('p', {}, details.detail) : null,
    typeof details.hint === 'string' ? h('p', {}, details.hint) : null,
    line === undefined ? null : h('p', { class: 'muted' }, `At line ${line}, column ${column}.`),
  );
}

/** `value` as it came, folded away under `title`. */
export function raw(title, value) {
  return h('details', { class: 'raw' }, h('summary', {}, title), h('pre', {}, json(value, 2)));
}

/** That the node listed as many of `what` as it lists at once: `most`. */
export function cut(most, what) {
  return h('p', { class: 'notice' }, `The node lists ${most} ${what} at once; there may be more.`);
}

/**
 * Counts as tiles: each a label, a number and, optionally, the tone it
 * wears when it is not zero.
 */
export function tiles(entries) {
  return h(
    'div',
    { class: 'tiles' },
    entries.map(([name, count, tone]) =>
      h(
        'div',
        { class: tone !== undefined && Number(count) > 0 ? `tile tone-${tone}` : 'tile' },
        h('span', { class: 'count' }, count ?? '—'),
        h('span', { class: 'name' }, name),
      ),
    ),
  );
}
