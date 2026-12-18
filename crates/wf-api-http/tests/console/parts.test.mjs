// The pieces every page of the console is drawn from.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { ApiError, CommandError } from '../../src/console/assets/api.mjs';
import { badge, failure, fields, flowLink, raw, shown, table, tiles } from '../../src/console/assets/views/parts.mjs';
import { h } from '../../src/console/assets/dom.mjs';
import { install } from './fake-dom.mjs';

const NOW = 1797585480000;
const map = (entries) => Object.assign(Object.create(null), entries);
const classes = (element) => element.getAttribute('class');

beforeEach(() => {
  install();
});

test('a state is a badge toned by what it means', () => {
  assert.equal(classes(badge('queued')), 'badge tone-wait');
  assert.equal(classes(badge('running')), 'badge tone-run');
  assert.equal(classes(badge('completed')), 'badge tone-good');
  assert.equal(classes(badge('failed')), 'badge tone-bad');
  assert.equal(classes(badge('cancelled')), 'badge tone-off');
  // A circuit that is open is the bad news; a closed one is the good.
  assert.equal(classes(badge('open')), 'badge tone-bad');
  assert.equal(classes(badge('closed')), 'badge tone-good');
  // A state the application named is shown as it is, with no tone of its
  // own: its name never becomes a class.
  const custom = badge('awaiting review');
  assert.equal(classes(custom), 'badge tone-plain');
  assert.equal(custom.textContent, 'awaiting review');
});

test('a value is shown by its kind, with what else there is to say in its title', () => {
  const time = shown('created_at_ms', 1797585473518, NOW);
  assert.equal(time.textContent, '2026-12-18 09:17:53.518Z');
  assert.equal(classes(time), 'value value-time');
  assert.equal(time.getAttribute('title'), '6.5 s ago');
  const number = shown('attempts', 3, NOW);
  assert.equal(classes(number), 'value value-number');
  assert.equal(number.hasAttribute('title'), false);
  assert.equal(shown('lease_owner', null, NOW).textContent, '—');
  // A state is its badge.
  assert.equal(classes(shown('state', 'running', NOW)), 'badge tone-run');
  assert.equal(classes(shown('status', 'pending', NOW)), 'badge tone-wait');
});

test('a Flow is linked by its id and the partition it is read in', () => {
  const link = flowLink('o/1', 'tenant a');
  assert.equal(link.tagName, 'A');
  assert.equal(link.getAttribute('href'), '#/flow?id=o%2F1&partition=tenant+a');
  assert.equal(link.textContent, 'o/1');
  assert.equal(flowLink('o-1', '').getAttribute('href'), '#/flow?id=o-1');
});

test('a table has a column for each name and a row for each record', () => {
  const rows = [map({ id: 'o-1', state: 'queued', attempts: 0 }), map({ id: 'o-2', state: 'failed' })];
  const drawn = table(['id', 'state', 'attempts'], rows, NOW, (row, name) =>
    name === 'id' ? `#/flow?id=${row.id}` : null,
  );
  assert.deepEqual(
    drawn.tags('th').map((cell) => [cell.textContent, cell.getAttribute('scope')]),
    [
      ['id', 'col'],
      ['state', 'col'],
      ['attempts', 'col'],
    ],
  );
  const body = drawn.tags('tbody')[0].children;
  assert.equal(body.length, 2);
  assert.deepEqual(
    body.map((row) => row.children.map((cell) => cell.textContent)),
    [
      ['o-1', 'queued', '0'],
      ['o-2', 'failed', '—'],
    ],
  );
  // The id leads to its Flow; no other cell is a link.
  assert.deepEqual(
    drawn.tags('a').map((link) => link.getAttribute('href')),
    ['#/flow?id=o-1', '#/flow?id=o-2'],
  );
  // A column is headed by its name as a person reads it.
  const headed = table(['next_run_at_ms', 'payload_size'], [], NOW);
  assert.deepEqual(
    headed.tags('th').map((cell) => cell.textContent),
    ['next run at', 'payload size'],
  );
});

test('a table can end each row in what can be done to its record', () => {
  const rows = [map({ id: 'ap-1', status: 'pending' }), map({ id: 'ap-2', status: 'approved' })];
  const acts = (row) => (row.status === 'pending' ? h('button', { type: 'button' }, `Approve ${row.id}`) : null);
  const drawn = table(['id', 'status'], rows, NOW, () => null, acts);
  const heads = drawn.tags('th');
  assert.deepEqual(
    heads.map((cell) => cell.textContent),
    ['id', 'status', ''],
  );
  // The column has no words over it, and still a name for who cannot see it.
  assert.equal(heads[2].getAttribute('aria-label'), 'Actions');
  // It wears the class that keeps it in sight beside a wide table.
  assert.equal(heads[2].getAttribute('class'), 'acts');
  const cells = drawn.tags('tbody')[0].children.map((row) => row.children.at(-1));
  assert.deepEqual(
    cells.map((cell) => [cell.getAttribute('class'), cell.textContent]),
    [
      ['acts', 'Approve ap-1'],
      ['acts', ''],
    ],
  );
});

test('a record is its fields that hold something, and the names of the ones that do not', () => {
  const record = map({
    id: 'nightly',
    state: 'active',
    every_ms: 86400000,
    cron: null,
    target: map({ type: 'report', partition_key: 'tenant-a' }),
    timezone: null,
    assignees: [],
    skipped: 'not shown',
  });
  const drawn = fields(record, NOW, ['skipped']);
  assert.deepEqual(
    drawn.tags('dt').map((term) => term.textContent),
    ['id', 'state', 'every', 'target'],
  );
  const values = drawn.tags('dd');
  assert.equal(values[0].textContent, 'nightly');
  assert.equal(values[2].textContent, '1 d');
  // A value with parts of its own is written out in full.
  assert.equal(values[3].tags('pre')[0].textContent, '{\n  "type": "report",\n  "partition_key": "tenant-a"\n}');
  assert.equal(drawn.classed('muted')[0].textContent, 'Empty: cron, timezone, assignees');
  // With nothing empty, nothing is said about it.
  assert.equal(fields(map({ id: 'x' }), NOW).classed('muted').length, 0);
});

test('a failure says what the node said, and where a query went wrong', () => {
  const refused = failure(
    new CommandError(
      map({
        code: 'unsupported_query_shape',
        message: 'ERR FQL1 query shape is not supported',
        detail: 'The query parsed, but its clauses do not match a supported FQL1 request shape.',
        hint: 'Point reads require run_id.',
        position: map({ byte: 16, column: 17, line: 2 }),
      }),
    ),
  );
  assert.equal(refused.getAttribute('role'), 'alert');
  assert.equal(classes(refused), 'failure');
  const text = refused.textContent;
  for (const part of [
    'ERR FQL1 query shape is not supported',
    'unsupported_query_shape',
    'The query parsed, but its clauses do not match',
    'Point reads require run_id.',
    'line 2, column 17',
  ]) {
    assert.ok(text.includes(part), `${part} in ${text}`);
  }
  // A request refused whole is told in words a person can act on.
  assert.match(failure(new ApiError(0, 'unreachable', 'the node did not answer')).textContent, /did not answer/);
  assert.match(failure(new ApiError(503, 'server_overloaded')).textContent, /busy/);
  assert.match(failure(new ApiError(429, 'rate_limited')).textContent, /Too many sign-in attempts\. Wait a minute/);
  assert.match(failure(new ApiError(503, 'authentication_unavailable')).textContent, /cannot check a password right now/);
  assert.match(failure(new ApiError(403, 'forbidden', 'ERR TLS required')).textContent, /ERR TLS required/);
  // Anything else is shown as it is, so a fault in the page is seen.
  assert.match(failure(new TypeError('x is not a function')).textContent, /x is not a function/);
});

test('a failure names its code only when the code says something', () => {
  const coded = failure(new CommandError(map({ code: 'noperm', message: 'NOPERM this user may not' })));
  assert.deepEqual(
    coded.tags('code').map((code) => code.textContent),
    ['noperm'],
  );
  // That an error is an error is already said.
  assert.equal(failure(new CommandError(map({ code: 'error', message: 'ERR flow wrong state' }))).tags('code').length, 0);
  assert.equal(failure(new CommandError(map({ message: 'ERR flow wrong state' }))).tags('code').length, 0);
});

test('a member that does not lead says where to go instead', () => {
  const rerouted = failure(new CommandError(map({ code: 'reroute', message: 'ERR not the leader', retryable: true })));
  assert.match(rerouted.textContent, /This member does not lead its group\./);
  assert.match(rerouted.textContent, /on the leader/);
  assert.match(rerouted.tags('code')[0].textContent, /reroute/);
});

test('an answer can be read as it came', () => {
  const drawn = raw('Raw answer', map({ id: 'o-1', big: 9223372036854775807n, bytes: new Uint8Array([0, 255]) }));
  assert.equal(drawn.tagName, 'DETAILS');
  assert.equal(drawn.tags('summary')[0].textContent, 'Raw answer');
  assert.equal(
    drawn.tags('pre')[0].textContent,
    '{\n  "id": "o-1",\n  "big": 9223372036854775807,\n  "bytes": {\n    "bytes": "00ff"\n  }\n}',
  );
});

test('counts are tiles, one of them the bad news when it is not zero', () => {
  const drawn = tiles([
    ['Pending approvals', 2, 'wait'],
    ['Open circuits', 0, 'bad'],
    ['Budgets', 3],
  ]);
  const drawnTiles = drawn.classed('tile');
  assert.deepEqual(
    drawnTiles.map((tile) => tile.textContent),
    ['2Pending approvals', '0Open circuits', '3Budgets'],
  );
  // A tone is worn only by a count that is not zero.
  assert.deepEqual(
    drawnTiles.map((tile) => classes(tile)),
    ['tile tone-wait', 'tile', 'tile'],
  );
});
