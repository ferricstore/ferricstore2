// The overview (ADR-038): counts of the Flow types a person watches, and
// what governance and the schedules hold. The node keeps no list of Flow
// types, so the page counts the ones it is told to and remembers them.

import { CommandError, typed } from '../api.mjs';
import { fill, h } from '../dom.mjs';
import { time } from '../format.mjs';
import { loadWatch, parseStates, saveWatch, watchWith, watchWithout } from '../memory.mjs';
import { COUNTED, LISTED, countCommands, counts, hrefOf, recordsQuery, schedulesCommand } from '../model.mjs';
import { cut, failure, tiles } from './parts.mjs';

/** The counted names that are states; the last is leases, not a state. */
const STATES = COUNTED.filter((name) => name !== 'inflight');

/** `text`, leading to the records of `row` in `state` when they can be listed. */
function listed(row, text, state = null) {
  if (row.partition === '') {
    return text;
  }
  return h('a', { href: hrefOf('query', recordsQuery(row.type, row.partition, state)) }, text);
}

/** `count` as `text`, quiet when it counts nothing; `some` shows any other. */
function quiet(count, text, some) {
  if (count === null || count === undefined) {
    return '—';
  }
  return Number(count) === 0 ? h('span', { class: 'muted' }, text) : some(text);
}

/** `count` of `row` in `state` as `text`: a count of none leads nowhere. */
function counted(row, count, state, text = count) {
  return quiet(count, text, (shown) => listed(row, shown, state));
}

/** One watched type's row. `change` edits the watch list. */
function watchedRow(row, change) {
  const numbers =
    row.error === null
      ? [
          STATES.map((state) => h('td', { class: 'number' }, counted(row, row[state], state))),
          h('td', { class: 'number' }, quiet(row.inflight, row.inflight, (shown) => shown)),
          h(
            'td',
            {},
            row.others.length === 0
              ? '—'
              : row.others.map(([state, count]) =>
                  h('span', { class: 'chip' }, count === null ? `${state} —` : counted(row, count, state, `${state} ${count}`)),
                ),
          ),
        ]
      : h('td', { colspan: COUNTED.length + 1, class: 'refused' }, row.error);
  const drop = () => change((watch) => watchWithout(watch, row.type, row.partition));
  return h(
    'tr',
    {},
    h('td', {}, listed(row, row.type)),
    h('td', {}, row.partition === '' ? h('span', { class: 'muted' }, 'none') : row.partition),
    numbers,
    h('td', {}, h('button', { type: 'button', class: 'quiet', onclick: drop }, 'Stop watching')),
  );
}

/** The watched types and the form that adds one. */
function watched(app, rows) {
  const change = (edit) => {
    saveWatch(app.storage, edit(loadWatch(app.storage)));
    app.redraw();
  };
  const type = h('input', { name: 'type', required: true, autocomplete: 'off', placeholder: 'order' });
  const partition = h('input', { name: 'partition', autocomplete: 'off', placeholder: 'none' });
  const states = h('input', { name: 'states', autocomplete: 'off', placeholder: 'new, paid' });
  const add = (event) => {
    event.preventDefault();
    if (type.value.trim() !== '') {
      change((watch) => watchWith(watch, type.value, partition.value, parseStates(states.value)));
    }
  };
  const heads = ['Type', 'Partition', 'Queued', 'Running', 'Completed', 'Failed', 'Cancelled', 'Leased', 'Other states', ''];
  const numbers = heads.slice(2, 2 + COUNTED.length);
  const head = (name) => h('th', numbers.includes(name) ? { scope: 'col', class: 'number' } : { scope: 'col' }, name);
  return h(
    'section',
    { class: 'card' },
    h('h2', {}, 'Watched Flow types'),
    rows.length === 0
      ? h(
          'p',
          { class: 'muted' },
          'The node keeps no list of Flow types, so this page counts the ones named here and remembers them in this browser.',
        )
      : h(
          'div',
          { class: 'scroll' },
          h(
            'table',
            {},
            h('thead', {}, h('tr', {}, heads.map(head))),
            h('tbody', {}, rows.map((row) => watchedRow(row, change))),
          ),
        ),
    h(
      'form',
      { class: 'inline', onsubmit: add },
      h('label', {}, 'Type', type),
      h('label', {}, 'Partition', partition),
      h('label', {}, 'Other states to count', states),
      h('button', { type: 'submit' }, 'Watch'),
    ),
    h(
      'p',
      { class: 'muted' },
      'Counts are of one partition: name it, or leave it empty for the Flows that were given none.',
    ),
  );
}

/** What governance holds, as counts. */
function governed(result) {
  const body = result.ok
    ? tiles([
        ['Pending approvals', result.value?.counts?.pending_approvals, 'wait'],
        ['Open circuits', result.value?.counts?.open_circuits, 'bad'],
        ['Half-open circuits', result.value?.counts?.half_open_circuits, 'wait'],
        ['Budgets', result.value?.counts?.budgets],
        ['Limits', result.value?.counts?.limits],
      ])
    : failure(new CommandError(result.error));
  return h('section', { class: 'card' }, h('h2', {}, h('a', { href: hrefOf('governance', {}) }, 'Governance')), body);
}

/** A schedule's states in the order they are counted, and the tone of each. */
const SCHEDULED = [
  ['active'],
  ['running', 'run'],
  ['paused', 'off'],
  ['completed'],
  ['failed', 'bad'],
  ['cancelled'],
];

/** `word` with its first letter in upper case. */
const titled = (word) => `${word.slice(0, 1).toUpperCase()}${word.slice(1)}`;

/** The schedules, as a count of each state that has some, and the next one due. */
function scheduled(result) {
  const heading = h('h2', {}, h('a', { href: hrefOf('schedules', {}) }, 'Schedules'));
  if (!result.ok) {
    return h('section', { class: 'card' }, heading, failure(new CommandError(result.error)));
  }
  const all = Array.isArray(result.value) ? result.value : [];
  if (all.length === 0) {
    return h('section', { class: 'card' }, heading, h('p', { class: 'muted' }, 'No schedules.'));
  }
  const of = (state) => all.filter((schedule) => schedule?.state === state);
  const due = of('active')
    .map((schedule) => schedule.next_run_at_ms)
    .filter((at) => typeof at === 'number')
    .sort((first, second) => first - second);
  return h(
    'section',
    { class: 'card' },
    heading,
    tiles(
      SCHEDULED.map(([state, tone]) => [titled(state), of(state).length, tone]).filter(([, count]) => count > 0),
    ),
    due.length === 0 ? null : h('p', { class: 'muted' }, `Next run ${time(due[0])}`),
    all.length < LISTED ? null : cut(LISTED, 'schedules'),
  );
}

/** Draws the overview into `root`. */
export async function overview(app, root) {
  const title = h(
    'header',
    { class: 'title' },
    h('h1', {}, 'Overview'),
    h('button', { type: 'button', onclick: () => app.redraw() }, 'Refresh'),
  );
  fill(root, title, h('p', { class: 'muted' }, 'Loading…'));
  const watch = loadWatch(app.storage);
  const counting = countCommands(watch);
  const results = await app.client.run([
    ...counting,
    typed(app.operations, 'FLOW.GOVERNANCE.OVERVIEW', {}),
    schedulesCommand(app.operations),
  ]);
  const [governance, schedules] = results.slice(counting.length);
  fill(root, title, watched(app, counts(watch, results)), governed(governance), scheduled(schedules));
}
