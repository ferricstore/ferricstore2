// The schedules page: every schedule, and one of them in full.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { schedules } from '../../src/console/assets/views/schedules.mjs';
import { install, settle } from './fake-dom.mjs';
import { SCHEDULES, kit, map, ok, refused, scripted, sent, told } from './view-kit.mjs';

const schedule = (fields) =>
  map({
    id: 'nightly',
    kind: 'interval',
    state: 'active',
    next_run_at_ms: 1797588143195,
    last_fire_at_ms: null,
    fire_count: 0,
    every_ms: 86400000,
    cron: null,
    timezone: null,
    overlap_policy: 'allow',
    target: map({ partition_key: 'tenant-a', state: 'queued', type: 'report' }),
    ...fields,
  });
const listed = ok([
  schedule({}),
  schedule({ id: 'weekdays', kind: 'cron', every_ms: null, cron: '0 9 * * 1-5', timezone: 'Europe/Paris', fire_count: 41 }),
  schedule({ id: 'once', kind: 'one_shot', state: 'paused', every_ms: null, target: map({ id: 'r-1', type: 'report' }) }),
]);

beforeEach(() => {
  install();
});

test('every schedule is a row: when it runs next, how often, and what it starts', async () => {
  const client = scripted([listed]);
  const { app, root } = kit(client);
  await schedules(app, root, {});
  // Left to itself the node lists only the active ones.
  assert.deepEqual(client.batches, [[SCHEDULES]]);
  assert.deepEqual(
    root.tags('th').map((head) => head.textContent),
    ['Schedule', 'State', 'Kind', 'Next run', 'Repeats', 'Fired', 'Last fired', 'Starts', ''],
  );
  const rows = root.tags('tbody')[0].children.map((row) => row.tags('td').map((cell) => cell.textContent));
  // A row ends in what can be done to its schedule.
  assert.deepEqual(rows, [
    ['nightly', 'active', 'interval', '2026-12-18 10:02:23.195Z', 'every 1 d', '0', '—', 'report in tenant-a', 'Pause…'],
    ['weekdays', 'active', 'cron', '2026-12-18 10:02:23.195Z', '0 9 * * 1-5 Europe/Paris', '41', '—', 'report in tenant-a', 'Pause…'],
    ['once', 'paused', 'one_shot', '2026-12-18 10:02:23.195Z', 'once', '0', '—', 'report r-1', 'Resume…'],
  ]);
  // A row leads to its schedule in full.
  assert.deepEqual(
    root.tags('tbody')[0].tags('a').map((link) => link.getAttribute('href')),
    ['#/schedules?id=nightly', '#/schedules?id=weekdays', '#/schedules?id=once'],
  );
  assert.equal(root.tags('dl').length, 0, 'none is open yet');
  assert.deepEqual(
    root.tags('th').filter((head) => head.getAttribute('class') === 'number').map((head) => head.textContent),
    ['Fired'],
  );
  assert.equal(root.classed('notice').length, 0, 'the list is whole');
});

test('a list the node cut short is said to be one', async () => {
  const many = Array.from({ length: 1000 }, (_, index) => schedule({ id: `s-${index}` }));
  const { app, root } = kit(scripted([ok(many)]));
  await schedules(app, root, {});
  assert.equal(root.tags('tbody')[0].children.length, 1000);
  assert.deepEqual(
    root.classed('notice').map((notice) => notice.textContent),
    ['The node lists 1000 schedules at once; there may be more.'],
  );
});

test('the schedule the address names is shown in full under the list', async () => {
  const client = scripted([listed]);
  const { app, root } = kit(client);
  await schedules(app, root, { id: 'weekdays' });
  const open = root.classed('card').find((card) => card.tags('h2').some((head) => head.textContent.startsWith('weekdays')));
  assert.ok(open, 'the open schedule has a card of its own');
  const terms = open.tags('dt').map((term) => term.textContent);
  assert.ok(terms.includes('cron') && terms.includes('timezone') && terms.includes('target'), terms.join());
  assert.match(open.textContent, /"type": "report"/);
  // One that is not in the list is said so.
  const missing = kit(scripted([listed]));
  await schedules(missing.app, missing.root, { id: 'gone' });
  assert.match(missing.root.textContent, /No schedule gone/);
});

test('no schedules, and schedules the user may not read, are each said', async () => {
  const none = kit(scripted([ok([])]));
  await schedules(none.app, none.root, {});
  assert.match(none.root.textContent, /No schedules/);
  assert.equal(none.root.tags('table').length, 0);
  const denied = kit(scripted([refused("NOPERM this user has no permissions to run the 'flow.schedule.list' command", 'noperm')]));
  await schedules(denied.app, denied.root, {});
  assert.match(denied.root.classed('failure')[0].textContent, /flow\.schedule\.list/);
});

test('a schedule that runs can be paused, and a paused one resumed', async () => {
  const client = scripted([listed], [ok(schedule({ state: 'paused' }))]);
  const { app, root, went } = kit(client);
  await schedules(app, root, {});
  const rows = root.tags('tbody')[0].children;
  rows[0].labelled('button', 'Pause…').dispatch('click');
  const form = root.tags('form')[0];
  assert.equal(form.tags('h3')[0].textContent, 'Pause nightly');
  assert.equal(form.tags('input').length, 0, 'there is nothing to fill in');
  assert.equal(form.classed('command')[0].textContent, 'FLOW.SCHEDULE.PAUSE {"id":"nightly"}');
  form.dispatch('submit');
  await settle();
  assert.deepEqual(client.batches[1], [sent('FLOW.SCHEDULE.PAUSE', { id: 'nightly' })]);
  assert.equal(told(went[0][1]), 'Schedule nightly is paused.');

  const resuming = kit(scripted([listed], [ok(schedule({ id: 'once' }))]));
  await schedules(resuming.app, resuming.root, {});
  resuming.root.tags('tbody')[0].children[2].labelled('button', 'Resume…').dispatch('click');
  resuming.root.tags('form')[0].dispatch('submit');
  await settle();
  assert.deepEqual(resuming.app.client.batches[1], [sent('FLOW.SCHEDULE.RESUME', { id: 'once' })]);
  assert.equal(told(resuming.went[0][1]), 'Schedule once runs again.');

  // A schedule that ended is neither paused nor resumed.
  const ended = ok(['completed', 'failed', 'cancelled', 'running'].map((state) => schedule({ id: state, state })));
  const over = kit(scripted([ended]));
  await schedules(over.app, over.root, {});
  assert.equal(over.root.tags('tbody')[0].tags('button').length, 0);
});
