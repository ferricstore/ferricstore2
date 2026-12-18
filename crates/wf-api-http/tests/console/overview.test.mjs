// The overview: counts of the Flow types a person watches, and what
// governance and the schedules hold.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { overview } from '../../src/console/assets/views/overview.mjs';
import { install } from './fake-dom.mjs';
import { SCHEDULES, bare, kit, map, ok, refused, scripted } from './view-kit.mjs';

const WATCH = 'ferricstore.console.watch';
const kept = (watch) => ({ [WATCH]: JSON.stringify(watch) });
const info = (counts) =>
  ok(map({ cancelled: 0, completed: 0, failed: 0, inflight: 0, partition_key: null, queued: 0, running: 0, type: 'order', ...counts }));
const governance = ok(
  map({
    approvals: [],
    budgets: [],
    limits: [],
    circuits: [],
    counts: map({
      approvals: 5,
      pending_approvals: 2,
      budgets: 3,
      limits: 1,
      circuits: 4,
      open_circuits: 1,
      half_open_circuits: 0,
    }),
  }),
);
const schedules = ok([
  map({ id: 'early', state: 'paused', next_run_at_ms: 1797585490000 }),
  map({ id: 'hourly', state: 'active', next_run_at_ms: 1797585500000 }),
  map({ id: 'nightly', state: 'active', next_run_at_ms: 1797588143195 }),
  map({ id: 'launch', state: 'completed', next_run_at_ms: null }),
  map({ id: 'broken', state: 'failed', next_run_at_ms: null }),
]);

beforeEach(() => {
  install();
});

test('the watched types are counted in one batch with governance and the schedules', async () => {
  const watch = [
    { type: 'order', partition: '', states: ['new'] },
    { type: 'order', partition: 'tenant-a', states: [] },
  ];
  const client = scripted([
    info({ queued: 7, running: 3, failed: 2 }),
    ok(map({ attributes: map({}), count: 4, state: 'new', type: 'order' })),
    info({ partition_key: 'tenant-a', completed: 12, failed: 1 }),
    governance,
    schedules,
  ]);
  const { app, root } = kit(client, kept(watch));
  await overview(app, root, {});
  assert.deepEqual(client.batches, [
    [
      ['FLOW.INFO', 'order'],
      ['FLOW.STATS', 'order', 'STATE', 'new'],
      ['FLOW.INFO', 'order', 'PARTITION', 'tenant-a'],
      bare('FLOW.GOVERNANCE.OVERVIEW'),
      SCHEDULES,
    ],
  ]);
  const rows = root.tags('tbody')[0].children;
  const cells = (row) => row.tags('td').map((cell) => cell.textContent);
  assert.deepEqual(cells(rows[0]).slice(0, 9), ['order', 'none', '7', '3', '0', '2', '0', '0', 'new 4']);
  assert.deepEqual(cells(rows[1]).slice(0, 9), ['order', 'tenant-a', '0', '0', '12', '1', '0', '0', '—']);
  // A column of numbers is headed where its numbers are.
  assert.deepEqual(
    root.tags('th').filter((head) => head.getAttribute('class') === 'number').map((head) => head.textContent),
    ['Queued', 'Running', 'Completed', 'Failed', 'Cancelled', 'Leased'],
  );
  // A count in a named partition leads to the records it counts; a count
  // of none has nothing to lead to.
  const links = rows[1].tags('a');
  assert.deepEqual(links.map((link) => link.textContent), ['order', '12', '1']);
  const [type, completed] = links.map((link) => link.getAttribute('href'));
  assert.ok(type.startsWith('#/query?q=FROM+runs+WHERE+partition_key'), type);
  assert.ok(type.includes('type+%3D+order') && !type.includes('state'), type);
  assert.ok(completed.includes('state+%3D+completed'), completed);
  // Flows given no partition are spread over many: no one query lists them.
  assert.equal(rows[0].tags('a').length, 0);
  // Nothing is quiet wherever it is counted: queued, running, cancelled, leased.
  assert.deepEqual(rows[1].classed('muted').map((quiet) => quiet.textContent), ['0', '0', '0', '0']);
  // Governance and the schedules, each with its page.
  const tiles = root.classed('tile').map((tile) => tile.textContent);
  assert.deepEqual(tiles, [
    '2Pending approvals',
    '1Open circuits',
    '0Half-open circuits',
    '3Budgets',
    '1Limits',
    '2Active',
    '1Paused',
    '1Completed',
    '1Failed',
  ]);
  // What needs a look wears its tone; what is at rest wears none.
  const toned = root.classed('tile').map((tile) => tile.getAttribute('class'));
  assert.deepEqual(toned, [
    'tile tone-wait',
    'tile tone-bad',
    'tile',
    'tile',
    'tile',
    'tile',
    'tile tone-off',
    'tile',
    'tile tone-bad',
  ]);
  assert.ok(root.textContent.includes('Next run 2026-12-18 09:18:20.000Z'), 'the soonest schedule that is active');
  const pages = root.tags('a').map((link) => link.getAttribute('href'));
  assert.ok(pages.includes('#/governance') && pages.includes('#/schedules'));
});

test('with nothing watched the page says why it has no list of its own', async () => {
  const client = scripted([governance, ok([])]);
  const { app, root } = kit(client);
  await overview(app, root, {});
  assert.deepEqual(client.batches, [[bare('FLOW.GOVERNANCE.OVERVIEW'), SCHEDULES]]);
  assert.equal(root.tags('table').length, 0);
  assert.match(root.textContent, /The node keeps no list of Flow types/);
  assert.match(root.textContent, /No schedules/);
});

test('a type is watched from the form and dropped from its row', async () => {
  const client = scripted([info({}), governance, ok([])]);
  const { app, root, store, went } = kit(client, kept([{ type: 'order', partition: '', states: [] }]));
  await overview(app, root, {});
  const form = root.tags('form')[0];
  const [type, partition, states] = form.tags('input');
  type.value = ' payment ';
  partition.value = 'tenant-a';
  states.value = 'new, paid queued';
  const event = form.dispatch('submit');
  assert.equal(event.defaultPrevented, true, 'the page does not reload');
  assert.deepEqual(JSON.parse(store.get(WATCH)), [
    { type: 'order', partition: '', states: [] },
    { type: 'payment', partition: 'tenant-a', states: ['new', 'paid'] },
  ]);
  assert.deepEqual(went, [['redraw']]);
  // A form with no type watches nothing.
  type.value = '  ';
  form.dispatch('submit');
  assert.equal(went.length, 1);
  root.labelled('button', 'Stop watching').dispatch('click');
  assert.deepEqual(JSON.parse(store.get(WATCH)), [{ type: 'payment', partition: 'tenant-a', states: ['new', 'paid'] }]);
  assert.equal(went.length, 2);
});

test('what the user may not read is said in its place, and the rest is shown', async () => {
  const client = scripted([
    refused("NOPERM this user has no permissions to run the 'flow.info' command", 'noperm'),
    refused("NOPERM this user has no permissions to run the 'flow.governance.overview' command", 'noperm'),
    schedules,
  ]);
  const { app, root } = kit(client, kept([{ type: 'order', partition: '', states: [] }]));
  await overview(app, root, {});
  const row = root.tags('tbody')[0].children[0];
  assert.match(row.textContent, /NOPERM this user has no permissions to run the 'flow.info' command/);
  assert.equal(root.classed('failure').length, 1, 'governance');
  assert.match(root.classed('failure')[0].textContent, /flow\.governance\.overview/);
  assert.ok(root.classed('tile').some((tile) => tile.textContent === '2Active'));
});

test('a count of an other state leads to its records only when there are some', async () => {
  const stats = (state, count) => ok(map({ attributes: map({}), count, state, type: 'order' }));
  const client = scripted([info({ partition_key: 'tenant-a' }), stats('new', 0), stats('paid', 3), governance, ok([])]);
  const { app, root } = kit(client, kept([{ type: 'order', partition: 'tenant-a', states: ['new', 'paid'] }]));
  await overview(app, root, {});
  const chips = root.classed('chip');
  assert.deepEqual(chips.map((chip) => chip.textContent), ['new 0', 'paid 3']);
  assert.deepEqual(chips.map((chip) => chip.tags('a').length), [0, 1]);
});

test('a list the node cut short is said to be one', async () => {
  const many = Array.from({ length: 1000 }, (_, index) => map({ id: `s-${index}`, state: 'active', next_run_at_ms: 1797585500000 + index }));
  const client = scripted([governance, ok(many)]);
  const { app, root } = kit(client);
  await overview(app, root, {});
  assert.ok(root.classed('tile').some((tile) => tile.textContent === '1000Active'));
  assert.deepEqual(
    root.classed('notice').map((notice) => notice.textContent),
    ['The node lists 1000 schedules at once; there may be more.'],
  );
});

test('the page is drawn again on demand', async () => {
  const client = scripted([governance, ok([])]);
  const { app, root, went } = kit(client);
  await overview(app, root, {});
  root.labelled('button', 'Refresh').dispatch('click');
  assert.deepEqual(went, [['redraw']]);
});
