// The query page: FQL in, its records, count or plan out.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { ApiError } from '../../src/console/assets/api.mjs';
import { query } from '../../src/console/assets/views/query.mjs';
import { install, settle } from './fake-dom.mjs';
import { kit, map, ok, scripted } from './view-kit.mjs';

const Q = 'FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS';
const quality = map({ coverage: 'complete', exactness: 'authoritative', freshness: 'current', pagination: 'live_seek' });
const usage = map({ range_seeks: 1, scanned_entries: 2, result_records: 2, wall_time_us: 0 });
const run = (id, fields = {}) =>
  map({ id, type: 'order', state: 'queued', partition_key: 'tenant-a', updated_at_ms: 1797585473518, ...fields });
const page = (records, cursor) =>
  ok(map({ page: map({ cursor, has_more: cursor !== null }), quality, records, usage, version: 'ferric.flow.query.result/v1' }));

beforeEach(() => {
  install();
});

test('with no query in the address the page waits with an example', async () => {
  const client = scripted();
  const { app, root } = kit(client);
  await query(app, root, {});
  assert.deepEqual(client.batches, []);
  const [q, p] = root.tags('textarea');
  assert.match(q.value, /^FROM runs WHERE partition_key = @p /);
  assert.equal(p.value, 'p = ');
  // Another shape of query is one press away.
  root.labelled('button', 'Count').dispatch('click');
  assert.equal(q.value, 'FROM runs WHERE partition_key = @p RETURN COUNT');
  root.labelled('button', 'Events of a Flow').dispatch('click');
  assert.match(q.value, /^FROM events WHERE run_id = @id ORDER BY event_id DESC LIMIT 100 RETURN RECORDS$/);
  assert.equal(p.value, 'id = ');
  assert.deepEqual(client.batches, [], 'an example is not run until asked');
});

test('a query in the address is run, and its records are a table that leads to each Flow', async () => {
  const client = scripted([page([run('o-2'), run('o-1', { partition_key: '__flow_auto__:7', state: 'failed' })], null)]);
  const { app, root } = kit(client);
  await query(app, root, { q: Q, p: 'p = tenant-a' });
  assert.deepEqual(client.batches, [[['FLOW.QUERY', 'FQL1', Q, 'p', 'tenant-a']]]);
  const [q, p] = root.tags('textarea');
  assert.deepEqual([q.value, p.value], [Q, 'p = tenant-a']);
  assert.deepEqual(
    root.tags('th').map((head) => head.textContent),
    ['id', 'type', 'state', 'partition key', 'updated at'],
  );
  const rows = root.tags('tbody')[0].children;
  assert.deepEqual(
    rows.map((row) => row.tags('td').map((cell) => cell.textContent)),
    [
      ['o-2', 'order', 'queued', 'tenant-a', '2026-12-18 09:17:53.518Z'],
      ['o-1', 'order', 'failed', '__flow_auto__:7', '2026-12-18 09:17:53.518Z'],
    ],
  );
  assert.deepEqual(
    root.tags('tbody')[0].tags('a').map((link) => link.getAttribute('href')),
    ['#/flow?id=o-2&partition=tenant-a', '#/flow?id=o-1'],
  );
  assert.match(root.textContent, /2 records/);
  assert.match(root.textContent, /coverage complete · exactness authoritative · freshness current/);
  assert.equal(root.tags('button').some((button) => button.textContent === 'Next page'), false);
});

test('the next page is asked with the cursor the last one gave, and joins the table', async () => {
  const client = scripted([page([run('o-3'), run('o-2')], 'fqc1_one')], [page([run('o-1')], null)]);
  const { app, root } = kit(client);
  await query(app, root, { q: Q, p: 'p = tenant-a' });
  root.labelled('button', 'Next page').dispatch('click');
  await settle();
  assert.deepEqual(client.batches[1], [
    [
      'FLOW.QUERY',
      'FQL1',
      'FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 2 CURSOR @console_cursor RETURN RECORDS',
      'p',
      'tenant-a',
      'console_cursor',
      'fqc1_one',
    ],
  ]);
  assert.deepEqual(
    root.tags('tbody')[0].children.map((row) => row.tags('td')[0].textContent),
    ['o-3', 'o-2', 'o-1'],
  );
  assert.match(root.textContent, /3 records/);
  assert.equal(root.tags('button').some((button) => button.textContent === 'Next page'), false, 'that was the last');
});

test('a count is its number, and a plan is shown as it came', async () => {
  const counted = scripted([ok(map({ quality, result: map({ kind: 'count', value: 1234 }), usage }))]);
  const first = kit(counted);
  await query(first.app, first.root, { q: 'FROM runs WHERE partition_key = @p RETURN COUNT', p: 'p = a' });
  assert.equal(first.root.classed('answer-count')[0].textContent, '1234');
  assert.equal(first.root.tags('table').length, 0);

  const planned = scripted([ok(map({ version: 'ferric.flow.explain/v1', status: 'planned', plan: map({ path: 'catalog_filter' }) }))]);
  const second = kit(planned);
  await query(second.app, second.root, { q: `EXPLAIN ${Q}`, p: 'p = a' });
  assert.match(second.root.tags('pre')[0].textContent, /"path": "catalog_filter"/);
});

test('a query the node refuses says why, and one that cannot be sent is not sent', async () => {
  const error = map({
    code: 'unsupported_query_shape',
    message: 'ERR FQL1 query shape is not supported',
    hint: 'Collection reads require a partition_key predicate.',
    position: map({ byte: 16, column: 16, line: 1 }),
  });
  const client = scripted([{ ok: false, error }]);
  const { app, root } = kit(client);
  await query(app, root, { q: 'FROM runs WHERE', p: '' });
  const refusal = root.classed('failure')[0].textContent;
  assert.match(refusal, /ERR FQL1 query shape is not supported/);
  assert.match(refusal, /Collection reads require a partition_key predicate\./);
  assert.match(refusal, /line 1, column 16/);
  assert.equal(root.tags('textarea')[0].value, 'FROM runs WHERE', 'the query is still there to mend');

  const unsent = scripted();
  const second = kit(unsent);
  await query(second.app, second.root, { q: Q, p: 'tenant-a' });
  assert.match(second.root.classed('failure')[0].textContent, /line 1: a parameter is name = value/);
  assert.deepEqual(unsent.batches, []);

  // A request that fails whole is said in the page, under the query.
  const down = scripted(new ApiError(0, 'unreachable', 'the node did not answer'));
  const third = kit(down);
  await query(third.app, third.root, { q: Q, p: 'p = a' });
  assert.match(third.root.classed('failure')[0].textContent, /The node did not answer\./);
  assert.equal(third.root.tags('textarea')[0].value, Q);
});

test('running a query puts it in the address', async () => {
  const client = scripted();
  const { app, root, went } = kit(client);
  await query(app, root, {});
  const [q, p] = root.tags('textarea');
  q.value = Q;
  p.value = 'p = tenant-a';
  const event = root.tags('form')[0].dispatch('submit');
  assert.equal(event.defaultPrevented, true);
  assert.deepEqual(went, [['query', { q: Q, p: 'p = tenant-a' }]]);
  // Control or Command with Enter runs it from the keyboard.
  q.dispatch('keydown', { key: 'Enter', ctrlKey: true });
  q.dispatch('keydown', { key: 'Enter' });
  q.dispatch('keydown', { key: 'a', metaKey: true });
  assert.equal(went.length, 2);
});

test('an event is a row of its fields, and leads nowhere', async () => {
  const event = map({
    event_id: '1797585473518-1',
    fields: map({ at: '1797585473518', event: 'created', id: 'o-1', state: 'queued' }),
  });
  const client = scripted([page([event], null)]);
  const { app, root } = kit(client);
  await query(app, root, {
    q: 'FROM events WHERE run_id = @id ORDER BY event_id DESC LIMIT 100 RETURN RECORDS',
    p: 'id = o-1',
  });
  assert.deepEqual(
    root.tags('th').map((head) => head.textContent),
    ['id', 'event id', 'event', 'at', 'state'],
  );
  assert.equal(root.tags('tbody')[0].tags('a').length, 0);
  assert.match(root.textContent, /1 record(?!s)/);
});
