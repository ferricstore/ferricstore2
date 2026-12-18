// The Flow page: one Flow's record, its values and its history.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { flow } from '../../src/console/assets/views/flow.mjs';
import { install } from './fake-dom.mjs';
import { kit, map, ok, refused, scripted } from './view-kit.mjs';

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
