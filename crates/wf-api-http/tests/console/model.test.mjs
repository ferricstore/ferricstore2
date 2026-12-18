// What the console's pages show, worked out from the node's answers.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  columns,
  counts,
  countCommands,
  cursorName,
  flowCommands,
  flowScope,
  parseParams,
  queryAnswer,
  queryCommand,
  recordsQuery,
  routeOf,
  hrefOf,
  schedulesCommand,
  timeline,
  withCursor,
} from '../../src/console/assets/model.mjs';

const map = (entries) => Object.assign(Object.create(null), entries);

test('a query is the text command with its parameters as name and value pairs', () => {
  assert.deepEqual(queryCommand('FROM runs WHERE run_id = @id RETURN RECORD', 'id = o-1'), [
    'FLOW.QUERY',
    'FQL1',
    'FROM runs WHERE run_id = @id RETURN RECORD',
    'id',
    'o-1',
  ]);
  assert.deepEqual(queryCommand('  FROM runs RETURN COUNT \n', ''), ['FLOW.QUERY', 'FQL1', 'FROM runs RETURN COUNT']);
});

test('parameters are one name = value a line', () => {
  assert.deepEqual(parseParams(''), []);
  assert.deepEqual(parseParams('p = tenant-a\n\n  from=10 \n# a note\nq = a = b'), [
    ['p', 'tenant-a'],
    ['from', '10'],
    ['q', 'a = b'],
  ]);
  // A leading @ is the query's way to name it, not part of the name.
  assert.deepEqual(parseParams('@p = x'), [['p', 'x']]);
  assert.throws(() => parseParams('dangling'), /line 1.*name = value/);
  assert.throws(() => parseParams('a = 1\n = 2'), /line 2/);
  assert.throws(() => parseParams('a = 1\na = 2'), /line 2.*twice/);
});

test('a table opens with what tells its records apart, then every other key they have', () => {
  assert.deepEqual(columns([]), []);
  assert.deepEqual(
    columns([
      map({ attempts: 0, created_at_ms: 1, id: 'a', state: 'new', type: 'order', zeta: 1 }),
      map({ extra: 1, id: 'b', partition_key: 'p', state: 'done', updated_at_ms: 2 }),
    ]),
    ['id', 'type', 'state', 'partition_key', 'updated_at_ms', 'attempts', 'created_at_ms', 'zeta', 'extra'],
  );
  // An event opens with its id, what happened and when.
  assert.deepEqual(
    columns([{ event_id: '1000-1', at: '1000', attempts: '0', event: 'created', state: 'new' }]),
    ['event_id', 'event', 'at', 'state', 'attempts'],
  );
  // Records with none of those keep their own order.
  assert.deepEqual(columns([map({ scope: 'a', limit: 1 })]), ['scope', 'limit']);
});

test('the schedules are asked for in every state, as many as the node lists at once', () => {
  assert.deepEqual(schedulesCommand({ 'FLOW.SCHEDULE.LIST': 553 }), {
    command: 'FLOW.SCHEDULE.LIST',
    opcode: 553,
    payload: { $ferricstore_map: [['state', 'all'], ['count', 1000]] },
  });
});

test('a watched type is counted by one command for its states and one for each other state', () => {
  const watch = [
    { type: 'order', partition: '', states: ['new', 'paid'] },
    { type: 'order', partition: 'tenant-a', states: ['new'] },
    { type: 'payment', partition: '', states: [] },
  ];
  assert.deepEqual(countCommands(watch), [
    ['FLOW.INFO', 'order'],
    ['FLOW.STATS', 'order', 'STATE', 'new'],
    ['FLOW.STATS', 'order', 'STATE', 'paid'],
    ['FLOW.INFO', 'order', 'PARTITION', 'tenant-a'],
    ['FLOW.STATS', 'order', 'STATE', 'new', 'PARTITION', 'tenant-a'],
    ['FLOW.INFO', 'payment'],
  ]);
  assert.deepEqual(countCommands([]), []);
});

test('counts are a type\'s states in the node\'s order, with what failed to load', () => {
  const info = map({ cancelled: 1, completed: 5, failed: 2, inflight: 3, partition_key: null, queued: 7, running: 3, type: 'order' });
  const watch = [
    { type: 'order', partition: 'tenant-a', states: ['new', 'paid'] },
    { type: 'gone', partition: '', states: [] },
  ];
  const rows = counts(watch, [
    { ok: true, value: info },
    { ok: true, value: map({ attributes: map({}), count: 4, state: 'new', type: 'order' }) },
    { ok: false, error: map({ code: 'error', message: 'ERR no such state' }) },
    { ok: false, error: map({ code: 'error', message: 'NOPERM no' }) },
  ]);
  assert.deepEqual(rows, [
    {
      type: 'order',
      partition: 'tenant-a',
      queued: 7,
      running: 3,
      completed: 5,
      failed: 2,
      cancelled: 1,
      inflight: 3,
      others: [
        ['new', 4],
        ['paid', null],
      ],
      error: null,
    },
    {
      type: 'gone',
      partition: '',
      queued: null,
      running: null,
      completed: null,
      failed: null,
      cancelled: null,
      inflight: null,
      others: [],
      error: 'NOPERM no',
    },
  ]);
  // An answer that never came is no count.
  assert.equal(counts([{ type: 'x', partition: '', states: [] }], [])[0].error, 'no answer');
});

test('a page of a query resumes through the parameter its CURSOR names', () => {
  assert.equal(cursorName('FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 2 CURSOR @c RETURN RECORDS'), 'c');
  assert.equal(cursorName('from runs where partition_key = @p order by updated_at_ms desc limit 2 cursor @next_page return records'), 'next_page');
  assert.equal(cursorName('FROM runs WHERE partition_key = @p RETURN COUNT'), null);
  // The word inside a literal is not the clause.
  assert.equal(cursorName("FROM runs WHERE partition_key = 'CURSOR @x' RETURN COUNT"), null);
  assert.deepEqual(queryCommand('FROM runs LIMIT 2 CURSOR @c RETURN RECORDS', 'p = a', ['c', 'opaque']), [
    'FLOW.QUERY',
    'FQL1',
    'FROM runs LIMIT 2 CURSOR @c RETURN RECORDS',
    'p',
    'a',
    'c',
    'opaque',
  ]);
  // The page's cursor replaces one typed by hand.
  assert.deepEqual(queryCommand('Q CURSOR @c', 'c = old\np = a', ['c', 'new']).slice(3), ['p', 'a', 'c', 'new']);
});

test('a Flow in a partition of its own is read there, one in an auto bucket by its id', () => {
  assert.equal(flowScope(map({ id: 'o-1', partition_key: 'tenant-a' })), 'tenant-a');
  assert.equal(flowScope(map({ id: 'o-1', partition_key: '__flow_auto__:239' })), '');
  assert.equal(flowScope(map({ id: 'o-1', partition_key: null })), '');
  assert.equal(flowScope(map({ id: 'o-1' })), '');
});

test('the next page of a query runs it with a cursor after its LIMIT', () => {
  // A query that names its cursor keeps the name.
  assert.deepEqual(withCursor('FROM runs LIMIT 2 CURSOR @c RETURN RECORDS'), {
    query: 'FROM runs LIMIT 2 CURSOR @c RETURN RECORDS',
    name: 'c',
  });
  // One that does not is given one, where the clause goes.
  assert.deepEqual(withCursor('FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS'), {
    query: 'FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 50 CURSOR @console_cursor RETURN RECORDS',
    name: 'console_cursor',
  });
  assert.deepEqual(withCursor('from runs where partition_key = @p order by updated_at_ms desc limit @n\n return records;'), {
    query: 'from runs where partition_key = @p order by updated_at_ms desc limit @n CURSOR @console_cursor\n return records;',
    name: 'console_cursor',
  });
  // The words inside a literal are not the clause.
  assert.deepEqual(withCursor("FROM runs WHERE type = 'LIMIT 5 RETURN' AND partition_key = @p ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS"), {
    query:
      "FROM runs WHERE type = 'LIMIT 5 RETURN' AND partition_key = @p ORDER BY updated_at_ms DESC LIMIT 5 CURSOR @console_cursor RETURN RECORDS",
    name: 'console_cursor',
  });
  // A query with no LIMIT has no next page.
  assert.equal(withCursor('FROM runs WHERE partition_key = @p RETURN COUNT'), null);
  assert.equal(withCursor("FROM runs WHERE type = 'LIMIT 5 RETURN RECORDS'"), null);
});

test('an answer to a query is its records, its count, or whatever else it is', () => {
  const quality = map({ coverage: 'complete', exactness: 'authoritative' });
  const usage = map({ scanned_entries: 2 });
  const records = [map({ id: 'o-1', state: 'new' })];
  assert.deepEqual(
    queryAnswer(map({ page: map({ cursor: 'fqc1_x', has_more: true }), quality, records, usage, version: 'v1' })),
    { kind: 'records', records, cursor: 'fqc1_x', more: true, quality, usage },
  );
  assert.deepEqual(queryAnswer(map({ page: map({ cursor: null, has_more: false }), quality, records: [], usage })), {
    kind: 'records',
    records: [],
    cursor: null,
    more: false,
    quality,
    usage,
  });
  assert.deepEqual(queryAnswer(map({ quality, result: map({ kind: 'count', value: 7 }), usage })), {
    kind: 'count',
    count: 7,
    quality,
    usage,
  });
  // An event is shown as its fields beside its id.
  const event = map({ event_id: '1000-1', fields: map({ event: 'created', state: 'new' }) });
  assert.deepEqual(queryAnswer(map({ page: map({ cursor: null, has_more: false }), records: [event] })).records, [
    { event_id: '1000-1', event: 'created', state: 'new' },
  ]);
  // A plan, or anything the page does not know, is shown as it came.
  const plan = map({ version: 'ferric.flow.explain/v1', status: 'planned' });
  assert.deepEqual(queryAnswer(plan), { kind: 'other', value: plan });
  assert.deepEqual(queryAnswer('OK'), { kind: 'other', value: 'OK' });
  assert.deepEqual(queryAnswer(null), { kind: 'other', value: null });
});

test('a history is its events, newest first, each with what changed', () => {
  const event = (fields) => map({ at: '1000', attempts: '0', event: 'created', lease_owner: '', state: 'new', version: '1', ...fields });
  const history = [
    ['1000-1', event({})],
    ['2000-2', event({ at: '2000', event: 'claimed', state: 'running', lease_owner: 'w1', version: '2' })],
    ['3000-3', event({ at: '3000', event: 'completed', state: 'completed', lease_owner: '', version: '3' })],
  ];
  const events = timeline(history);
  assert.deepEqual(events.map((entry) => entry.id), ['3000-3', '2000-2', '1000-1']);
  assert.deepEqual(events.map((entry) => entry.event), ['completed', 'claimed', 'created']);
  assert.deepEqual(events.map((entry) => entry.at), [3000, 2000, 1000]);
  assert.deepEqual(events[1].changed, [
    ['lease_owner', '', 'w1'],
    ['state', 'new', 'running'],
    ['version', '1', '2'],
  ]);
  // The first event changed nothing: it is where the Flow starts.
  assert.deepEqual(events[2].changed, []);
  assert.equal(events[0].fields.state, 'completed');
  assert.deepEqual(timeline([]), []);
  assert.deepEqual(timeline(null), []);
});

test('a Flow is read with its payload and its history in one batch', () => {
  assert.deepEqual(flowCommands('o-1', ''), [
    ['FLOW.GET', 'o-1', 'FULL'],
    ['FLOW.HISTORY', 'o-1'],
  ]);
  assert.deepEqual(flowCommands('o-1', 'tenant-a'), [
    ['FLOW.GET', 'o-1', 'PARTITION', 'tenant-a', 'FULL'],
    ['FLOW.HISTORY', 'o-1', 'PARTITION', 'tenant-a'],
  ]);
});

test('a page is named by the address after the #', () => {
  assert.deepEqual(routeOf(''), { page: 'overview', params: {} });
  assert.deepEqual(routeOf('#/'), { page: 'overview', params: {} });
  assert.deepEqual(routeOf('#/query'), { page: 'query', params: {} });
  assert.deepEqual(routeOf('#/flow?id=o%2F1&partition=tenant%20a'), {
    page: 'flow',
    params: { id: 'o/1', partition: 'tenant a' },
  });
  assert.deepEqual(routeOf('#/nowhere'), { page: 'overview', params: {} });
  assert.equal(hrefOf('flow', { id: 'o/1', partition: 'tenant a' }), '#/flow?id=o%2F1&partition=tenant+a');
  assert.equal(hrefOf('flow', { id: 'o-1', partition: '' }), '#/flow?id=o-1');
  assert.equal(hrefOf('overview', {}), '#/overview');
  assert.deepEqual(routeOf(hrefOf('flow', { id: 'a&b=c', partition: 'p#1' })).params, { id: 'a&b=c', partition: 'p#1' });
});

test('the records of a type in a partition are a query a person can change', () => {
  const all = recordsQuery('order', 'tenant-a');
  assert.deepEqual(all, {
    q: 'FROM runs WHERE partition_key = @p AND type = @type ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS',
    p: 'p = tenant-a\ntype = order',
  });
  assert.deepEqual(queryCommand(all.q, all.p).slice(3), ['p', 'tenant-a', 'type', 'order']);
  const failed = recordsQuery('order', 'tenant-a', 'failed');
  assert.match(failed.q, /AND type = @type AND state = @state ORDER BY/);
  assert.deepEqual(queryCommand(failed.q, failed.p).slice(3), ['p', 'tenant-a', 'type', 'order', 'state', 'failed']);
});
