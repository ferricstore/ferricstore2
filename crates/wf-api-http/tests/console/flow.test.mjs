// The Flow page: one Flow's record, its values and its history.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { routeOf } from '../../src/console/assets/model.mjs';
import { flow } from '../../src/console/assets/views/flow.mjs';
import { install, settle } from './fake-dom.mjs';
import { kit, map, ok, refused, scripted, told } from './view-kit.mjs';

const WATCH = 'ferricstore.console.watch';
const record = (fields = {}) =>
  map({
    id: 'o-1',
    priority: 0,
    type: 'order',
    version: 2,
    state: 'running',
    parent_flow_id: null,
    root_flow_id: 'o-1',
    partition_key: 'tenant-a',
    created_at_ms: 1797585473518,
    updated_at_ms: 1797585475518,
    attempts: 0,
    fencing_token: 1,
    lease_token: 'w1:1797585475518:1',
    lease_owner: 'w1',
    child_groups: map({}),
    parent_partition_key: null,
    error_ref: null,
    payload: '{"sku":"a","qty":2}',
    payload_size: 19,
    ...fields,
  });
const event = (id, fields) => [
  id,
  map({ at: id.split('-')[0], attempts: '0', event: 'created', lease_owner: '', state: 'queued', version: '1', ...fields }),
];
const history = ok([
  event('1797585473518-1', {}),
  event('1797585475518-2', { event: 'claimed', lease_owner: 'w1', state: 'running', version: '2' }),
]);

beforeEach(() => {
  install();
});

test('with no Flow named the page asks for one', async () => {
  const client = scripted();
  const { app, root, went } = kit(client);
  await flow(app, root, {});
  assert.deepEqual(client.batches, []);
  const [id, partition] = root.tags('input');
  id.value = ' o-1 ';
  partition.value = ' tenant-a ';
  const submitted = root.tags('form')[0].dispatch('submit');
  assert.equal(submitted.defaultPrevented, true);
  assert.deepEqual(went, [['flow', { id: 'o-1', partition: 'tenant-a' }]]);
});

test('a Flow is shown with its values written out and its history newest first', async () => {
  const client = scripted([ok(record()), history]);
  const { app, root } = kit(client);
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  assert.deepEqual(client.batches, [
    [
      ['FLOW.GET', 'o-1', 'PARTITION', 'tenant-a', 'FULL'],
      ['FLOW.HISTORY', 'o-1', 'PARTITION', 'tenant-a'],
    ],
  ]);
  const [id, partition] = root.tags('input');
  assert.deepEqual([id.value, partition.value], ['o-1', 'tenant-a']);
  const heading = root.tags('h2')[0];
  assert.equal(heading.textContent, 'o-1 running order');
  assert.equal(heading.classed('badge')[0].getAttribute('class'), 'badge tone-run');
  // The record's fields, without the value shown below them.
  const terms = root.tags('dt').map((term) => term.textContent);
  assert.ok(terms.includes('lease owner') && terms.includes('updated at'), terms.join());
  assert.equal(terms.includes('payload'), false);
  // A payload that is JSON is laid out; its size is said.
  const payload = root.classed('stored')[0];
  assert.match(payload.tags('h3')[0].textContent, /^Payload\s*19 B$/);
  assert.equal(payload.tags('pre')[0].textContent, '{\n  "sku": "a",\n  "qty": 2\n}');
  // The history: what happened, when, and what it changed.
  const events = root.classed('event');
  assert.deepEqual(
    events.map((entry) => entry.tags('strong')[0].textContent),
    ['claimed', 'created'],
  );
  assert.match(events[0].textContent, /2026-12-18 09:17:55\.518Z/);
  const changes = events[0].tags('li').map((change) => change.textContent);
  assert.deepEqual(changes, ['lease owner — → w1', 'state queued → running', 'version 1 → 2']);
  assert.equal(events[1].tags('li').length, 0);
});

test('a Flow that is not there is said so, with why it might be', async () => {
  const client = scripted([ok(null), ok([])]);
  const { app, root } = kit(client);
  await flow(app, root, { id: 'o-9' });
  assert.deepEqual(client.batches[0][0], ['FLOW.GET', 'o-9', 'FULL']);
  assert.match(root.textContent, /No Flow o-9 was found/);
  assert.match(root.textContent, /given a partition is read with it/);
  assert.equal(root.tags('dl').length, 0);
});

test('a Flow leads to its parent and its root, each read where it lives', async () => {
  const child = record({
    id: 'c-1',
    parent_flow_id: 'o-1',
    parent_partition_key: 'tenant-a',
    root_flow_id: 'r-0',
    partition_key: '__flow_auto__:12',
  });
  const client = scripted([ok(child), ok([])]);
  const { app, root } = kit(client);
  await flow(app, root, { id: 'c-1' });
  const links = root.classed('relations')[0].tags('a');
  assert.deepEqual(
    links.map((link) => [link.textContent, link.getAttribute('href')]),
    [
      ['o-1', '#/flow?id=o-1&partition=tenant-a'],
      ['r-0', '#/flow?id=r-0'],
    ],
  );
  // A Flow that is its own root and has no parent has no relations to show.
  const alone = kit(scripted([ok(record()), ok([])]));
  await flow(alone.app, alone.root, { id: 'o-1', partition: 'tenant-a' });
  assert.equal(alone.root.classed('relations').length, 0);
});

test('a value is shown as what it is: text, bytes, parts, or too large to carry', async () => {
  const bytes = new Uint8Array([0, 1, 254, 255]);
  const stored = record({
    payload: 'plain words',
    payload_size: 11,
    result: map({ ok: true, items: [1, 2] }),
    result_size: 24,
    error: bytes,
    error_size: 4,
  });
  const first = kit(scripted([ok(stored), ok([])]));
  await flow(first.app, first.root, { id: 'o-1', partition: 'tenant-a' });
  const blocks = first.root.classed('stored');
  assert.deepEqual(
    blocks.map((block) => block.tags('h3')[0].textContent.replace(/\s+/g, ' ')),
    ['Payload 11 B', 'Result 24 B', 'Error 4 B'],
  );
  assert.equal(blocks[0].tags('pre')[0].textContent, 'plain words');
  assert.equal(blocks[1].tags('pre')[0].textContent, '{\n  "ok": true,\n  "items": [\n    1,\n    2\n  ]\n}');
  assert.equal(blocks[2].tags('pre')[0].textContent, '00 01 fe ff');

  const large = record({ payload: undefined, payload_omitted: true, payload_size: 5 * 1024 * 1024 });
  const second = kit(scripted([ok(large), ok([])]));
  await flow(second.app, second.root, { id: 'o-1', partition: 'tenant-a' });
  const omitted = second.root.classed('stored')[0];
  assert.match(omitted.textContent, /Payload\s*5 MiB/);
  assert.match(omitted.textContent, /too large for a read to carry/);
  assert.equal(omitted.tags('pre').length, 0);
});

test('the type of a Flow can be watched from its page', async () => {
  const client = scripted([ok(record()), history]);
  const { app, root, store, went } = kit(client);
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  root.labelled('button', 'Watch order in tenant-a').dispatch('click');
  assert.deepEqual(JSON.parse(store.get(WATCH)), [{ type: 'order', partition: 'tenant-a', states: [] }]);
  assert.deepEqual(went, [['redraw']]);
  // A type already watched there is not offered again.
  const watched = kit(scripted([ok(record()), history]), {
    [WATCH]: JSON.stringify([{ type: 'order', partition: 'tenant-a', states: [] }]),
  });
  await flow(watched.app, watched.root, { id: 'o-1', partition: 'tenant-a' });
  assert.equal(watched.root.tags('button').some((button) => button.textContent.startsWith('Watch ')), false);
});

test('what the user may not read is said in its place', async () => {
  const denied = kit(scripted([refused("NOPERM this user has no permissions to run the 'flow.get' command", 'noperm'), ok([])]));
  await flow(denied.app, denied.root, { id: 'o-1' });
  assert.match(denied.root.classed('failure')[0].textContent, /flow\.get/);
  // The record without its history is still the record.
  const partial = kit(scripted([ok(record()), refused("NOPERM this user has no permissions to run the 'flow.history' command", 'noperm')]));
  await flow(partial.app, partial.root, { id: 'o-1', partition: 'tenant-a' });
  assert.equal(partial.root.tags('h2')[0].textContent, 'o-1 running order');
  assert.match(partial.root.classed('failure')[0].textContent, /flow\.history/);
});

// A Flow that ran and failed: it waited twice, was claimed twice, and ended.
const FAILED = { state: 'failed', version: 5, fencing_token: 2, lease_token: null, lease_owner: null };
const failedHistory = ok([
  event('1797585473518-1', {}),
  event('1797585474518-2', { event: 'claimed', lease_owner: 'w1', state: 'running', version: '2' }),
  event('1797585475518-3', { event: 'retry', attempts: '1', state: 'queued', version: '3' }),
  event('1797585476518-4', { event: 'claimed', attempts: '1', lease_owner: 'w1', state: 'running', version: '4' }),
  event('1797585477518-5', { event: 'failed', attempts: '2', state: 'failed', version: '5' }),
]);
const buttons = (element) => element.tags('button').map((button) => button.textContent);
/** Opens the question `label` asks under `element`, and gives its form. */
function asked(element, label) {
  element.labelled('button', label).dispatch('click');
  const [form] = element.tags('form').filter((candidate) => candidate.getAttribute('class') === 'ask');
  return form;
}

test('the page can be read again', async () => {
  const { app, root, went } = kit(scripted([ok(record()), history]));
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  root.classed('title')[0].labelled('button', 'Refresh').dispatch('click');
  assert.deepEqual(went, [['redraw']]);
  // With no Flow named there is nothing to read again.
  const unnamed = kit(scripted());
  await flow(unnamed.app, unnamed.root, {});
  assert.equal(buttons(unnamed.root).includes('Refresh'), false);
});

test('a Flow that has not ended can be signalled and cancelled', async () => {
  const client = scripted([ok(record()), history], [ok('OK')]);
  const { app, root, went } = kit(client);
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  const card = root.classed('card')[1];
  assert.deepEqual(buttons(card.classed('actions')[0]), ['Signal…', 'Cancel…']);
  const form = asked(card, 'Cancel…');
  // A worker holds this Flow: the cancel says whose work it takes.
  assert.match(form.textContent, /w1/);
  form.tags('input')[0].value = 'stuck';
  form.dispatch('submit');
  await settle();
  assert.deepEqual(client.batches[1], [
    ['FLOW.CANCEL', 'o-1', 'FENCING', '1', 'LEASE_TOKEN', 'w1:1797585475518:1', 'REASON', 'stuck', 'PARTITION', 'tenant-a'],
  ]);
  assert.equal(told(went[0][1]), 'o-1 was cancelled.');

  const signalled = kit(scripted([ok(record()), history], [ok('OK')], [ok('OK')]));
  await flow(signalled.app, signalled.root, { id: 'o-1', partition: 'tenant-a' });
  const signal = asked(signalled.root, 'Signal…');
  const [name] = signal.tags('input');
  name.value = 'customer-called';
  signal.dispatch('submit');
  await settle();
  // A signal goes under a key, so one that is sent twice is taken once.
  const [[sent]] = signalled.app.client.batches.slice(1);
  assert.match(sent[5], /^[0-9a-f]{32}$/);
  assert.deepEqual(sent, ['FLOW.SIGNAL', 'o-1', 'SIGNAL', 'customer-called', 'IDEMPOTENCY', sent[5], 'PARTITION', 'tenant-a']);
  assert.equal(told(signalled.went[0][1]), 'customer-called was sent to o-1.');
  assert.equal(signalled.root.tags('form').length, 1, 'the question is gone once it is answered');
  // Naming a state moves the Flow, from the state the page saw.
  const moving = asked(signalled.root, 'Signal…');
  const [again, to] = moving.tags('input');
  again.value = 'customer-called';
  to.value = 'on_hold';
  moving.dispatch('submit');
  await settle();
  const [moved] = signalled.app.client.batches[2];
  assert.deepEqual(moved, [
    'FLOW.SIGNAL',
    'o-1',
    'SIGNAL',
    'customer-called',
    'IF_STATE',
    'running',
    'TRANSITION_TO',
    'on_hold',
    'IDEMPOTENCY',
    moved[9],
    'PARTITION',
    'tenant-a',
  ]);
  assert.notEqual(moved[9], sent[5], 'another question, another key');
  assert.equal(told(signalled.went[1][1]), 'customer-called was sent to o-1, which moved to on_hold.');
});

test('a Flow that ended is neither signalled nor cancelled; one that failed can be retried', async () => {
  const done = kit(scripted([ok(record({ ...FAILED, state: 'completed' })), failedHistory]));
  await flow(done.app, done.root, { id: 'o-1', partition: 'tenant-a' });
  assert.equal(done.root.classed('card')[1].classed('actions').length, 0, 'a Flow that completed has nothing to do');

  const client = scripted([ok(record(FAILED)), failedHistory], [ok('OK')]);
  const { app, root, went } = kit(client);
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  const card = root.classed('card')[1];
  assert.deepEqual(buttons(card.classed('actions')[0]), ['Retry…']);
  const form = asked(card, 'Retry…');
  // A retry goes back to the last event at which the Flow waited: it says which.
  assert.match(form.textContent, /retry/);
  assert.match(form.textContent, /queued/);
  assert.match(form.textContent, /2026-12-18 09:17:55\.518Z/);
  assert.match(form.textContent, /rewind/);
  form.dispatch('submit');
  await settle();
  assert.deepEqual(client.batches[1], [
    ['FLOW.REWIND', 'o-1', 'TO_EVENT', '1797585475518-3', 'EXPECT_STATE', 'failed', 'PARTITION', 'tenant-a'],
  ]);
  assert.equal(told(went[0][1]), 'o-1 went back to queued and waits to run again.');
});

test('an event the Flow can go back to offers a rewind, and one it waited at a fork', async () => {
  const client = scripted([ok(record(FAILED)), failedHistory], [ok('OK')]);
  const { app, root, went } = kit(client);
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  const events = root.classed('event');
  assert.deepEqual(
    events.map((entry) => [entry.tags('strong')[0].textContent, buttons(entry)]),
    [
      // Where the Flow is now is nowhere to go back to, and an end is not copied.
      ['failed', []],
      // A claim is entered only by a worker.
      ['claimed', []],
      ['retry', ['Rewind to here…', 'Fork from here…']],
      ['claimed', []],
      ['created', ['Rewind to here…', 'Fork from here…']],
    ],
  );
  const form = asked(events[4], 'Rewind to here…');
  assert.match(form.textContent, /queued/);
  assert.match(form.textContent, /still failed/);
  form.tags('input')[0].value = 'card fixed';
  form.dispatch('submit');
  await settle();
  assert.deepEqual(client.batches[1], [
    ['FLOW.REWIND', 'o-1', 'TO_EVENT', '1797585473518-1', 'EXPECT_STATE', 'failed', 'REASON', 'card fixed', 'PARTITION', 'tenant-a'],
  ]);
  assert.equal(told(went[0][1]), 'o-1 went back to created: it is queued again.');
});

test('a fork copies an event into runs of their own and leads to them', async () => {
  const forked = map({
    arm: 'new-code',
    event_id: '1797585475518-3',
    group: 'fix-1',
    ids: ['o-1~fix-1~new-code~0', 'o-1~fix-1~new-code~1', 'o-1~fix-1~new-code~2', 'o-1~fix-1~new-code~3'],
    partition_key: '__flow_fork__:fix-1',
    source_id: 'o-1',
    type: 'order#fork:fix-1:new-code',
  });
  const client = scripted([ok(record(FAILED)), failedHistory], [ok(forked)]);
  const { app, root, went } = kit(client);
  await flow(app, root, { id: 'o-1', partition: 'tenant-a' });
  const form = asked(root.classed('event')[2], 'Fork from here…');
  assert.deepEqual(
    form.tags('label').map((label) => label.textContent),
    ['Group', 'Arm', 'Runs'],
  );
  const [group, arm, count] = form.tags('input');
  assert.equal(count.value, '1');
  group.value = 'fix-1';
  arm.value = 'new-code';
  count.value = '4';
  form.dispatch('submit');
  await settle();
  assert.deepEqual(client.batches[1], [
    ['FLOW.FORK', 'o-1', 'TO_EVENT', '1797585475518-3', 'GROUP', 'fix-1', 'ARM', 'new-code', 'COUNT', '4', 'PARTITION', 'tenant-a'],
  ]);
  const said = went[0][1];
  assert.equal(
    told(said),
    'o-1 was copied into 4 runs: o-1~fix-1~new-code~0, o-1~fix-1~new-code~1, o-1~fix-1~new-code~2 and 1 more. List them',
  );
  // Each run is read where the fork put it, and the list is a query for them.
  const links = said.flat(Infinity).filter((part) => typeof part === 'object' && part.tagName === 'A');
  assert.deepEqual(
    links.map((link) => routeOf(link.getAttribute('href'))),
    [
      { page: 'flow', params: { id: 'o-1~fix-1~new-code~0', partition: '__flow_fork__:fix-1' } },
      { page: 'flow', params: { id: 'o-1~fix-1~new-code~1', partition: '__flow_fork__:fix-1' } },
      { page: 'flow', params: { id: 'o-1~fix-1~new-code~2', partition: '__flow_fork__:fix-1' } },
      {
        page: 'query',
        params: {
          q: 'FROM runs WHERE partition_key = @p AND type = @type ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS',
          p: 'p = __flow_fork__:fix-1\ntype = order#fork:fix-1:new-code',
        },
      },
    ],
  );
});

test('a Flow that cannot be rewound says why, and a fork is not forked again', async () => {
  // A worker holds it: the events it waited at can be copied, not gone back to.
  const held = kit(scripted([ok(record()), failedHistory]));
  await flow(held.app, held.root, { id: 'o-1', partition: 'tenant-a' });
  const heldEvents = held.root.classed('event');
  assert.deepEqual(buttons(heldEvents[2]), ['Fork from here…']);
  assert.match(held.root.classed('card')[2].textContent, /A worker holds this Flow/);
  assert.equal(buttons(held.root.classed('card')[1]).includes('Retry…'), false);

  const child = kit(scripted([ok(record({ ...FAILED, parent_flow_id: 'o-0', parent_partition_key: 'tenant-a' })), failedHistory]));
  await flow(child.app, child.root, { id: 'o-1', partition: 'tenant-a' });
  assert.deepEqual(buttons(child.root.classed('event')[2]), ['Fork from here…']);
  assert.match(child.root.classed('card')[2].textContent, /a parent or children/);
  assert.equal(buttons(child.root.classed('card')[1]).includes('Retry…'), false);

  const copy = kit(scripted([ok(record({ ...FAILED, type: 'order#fork:fix-1:new-code' })), failedHistory]));
  await flow(copy.app, copy.root, { id: 'o-1', partition: 'tenant-a' });
  assert.deepEqual(buttons(copy.root.classed('event')[2]), ['Rewind to here…']);
  // A Flow that can be rewound says nothing about it.
  assert.doesNotMatch(copy.root.classed('card')[2].textContent, /cannot be rewound/);
});
