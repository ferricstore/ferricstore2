// How the console writes values: times, spans, sizes and a record's cells.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ago, cell, json, label, size, span, time } from '../../src/console/assets/format.mjs';

test('a time is written in UTC to the millisecond', () => {
  assert.equal(time(0), '1970-01-01 00:00:00.000Z');
  assert.equal(time(1797585473518), '2026-12-18 09:17:53.518Z');
  assert.equal(time('1797585473518'), '2026-12-18 09:17:53.518Z');
  assert.equal(time(1797585473518n), '2026-12-18 09:17:53.518Z');
  assert.equal(time('soon'), 'soon');
  assert.equal(time(8.64e15 + 1), '8640000000000001');
});

test('a span is written in its two largest units', () => {
  assert.equal(span(0), '0 ms');
  assert.equal(span(999), '999 ms');
  assert.equal(span(1000), '1 s');
  assert.equal(span(1500), '1.5 s');
  assert.equal(span(59_999), '60 s');
  assert.equal(span(60_000), '1 min');
  assert.equal(span(90_000), '1 min 30 s');
  assert.equal(span(3_600_000), '1 h');
  assert.equal(span(5_400_000), '1 h 30 min');
  assert.equal(span(604_800_000), '7 d');
  assert.equal(span(694_800_000), '8 d 1 h');
  assert.equal(span(-1500), '-1.5 s');
});

test('how long ago, or how far ahead', () => {
  const now = 1_000_000_000_000;
  assert.equal(ago(now, now), 'now');
  assert.equal(ago(now - 400, now), 'now');
  assert.equal(ago(now - 3_000, now), '3 s ago');
  assert.equal(ago(now - 90_000, now), '1 min 30 s ago');
  assert.equal(ago(now + 30_000, now), 'in 30 s');
});

test('a size is written in binary units', () => {
  assert.equal(size(0), '0 B');
  assert.equal(size(1023), '1023 B');
  assert.equal(size(1024), '1 KiB');
  assert.equal(size(1536), '1.5 KiB');
  assert.equal(size(64 * 1024 * 1024), '64 MiB');
  assert.equal(size(5 * 1024 ** 3), '5 GiB');
});

test('a value is written as JSON a person can read, bytes and big integers included', () => {
  const value = Object.assign(Object.create(null), {
    id: 'o-1',
    big: 9223372036854775807n,
    raw: new Uint8Array([0, 1, 255]),
    nested: [1, null, { a: true }],
  });
  assert.equal(
    json(value),
    '{"id":"o-1","big":9223372036854775807,"raw":{"bytes":"0001ff"},"nested":[1,null,{"a":true}]}',
  );
  assert.equal(json('text'), '"text"');
  assert.equal(json(null), 'null');
  assert.equal(json(value, 2).split('\n').length, 14);
  assert.equal(json([], 2), '[]');
  assert.equal(json(Object.create(null), 2), '{}');
});

test('a cell is written by what its key and value are', () => {
  const now = 1797585480000;
  assert.deepEqual(cell('state', 'running', now), { text: 'running', kind: 'state' });
  assert.deepEqual(cell('status', 'pending', now), { text: 'pending', kind: 'state' });
  // A history keeps a field it has nothing for as empty text.
  assert.deepEqual(cell('lease_owner', '', now), { text: '—', kind: 'empty' });
  assert.deepEqual(cell('state', '', now), { text: '—', kind: 'empty' });
  assert.deepEqual(cell('id', 'o-1', now), { text: 'o-1', kind: 'id' });
  assert.deepEqual(cell('attempts', 3, now), { text: '3', kind: 'number' });
  assert.deepEqual(cell('lease_owner', null, now), { text: '—', kind: 'empty' });
  assert.deepEqual(cell('active', true, now), { text: 'true', kind: 'text' });
  // A time: when, and how long ago.
  assert.deepEqual(cell('created_at_ms', 1797585473518, now), {
    text: '2026-12-18 09:17:53.518Z',
    kind: 'time',
    title: '6.5 s ago',
  });
  assert.deepEqual(cell('at', '1797585473518', now), {
    text: '2026-12-18 09:17:53.518Z',
    kind: 'time',
    title: '6.5 s ago',
  });
  // A deadline that is not set.
  assert.deepEqual(cell('lease_deadline_ms', 0, now), { text: '—', kind: 'empty' });
  // A span, with its exact value beside it.
  assert.deepEqual(cell('retention_ttl_ms', 604800000, now), { text: '7 d', kind: 'span', title: '604800000 ms' });
  assert.deepEqual(cell('lease_ms', 30000, now), { text: '30 s', kind: 'span', title: '30000 ms' });
  // Sizes, bytes and what nests.
  assert.deepEqual(cell('payload_size', 2048, now), { text: '2 KiB', kind: 'number', title: '2048 bytes' });
  assert.deepEqual(cell('payload', new Uint8Array([0, 1, 255]), now), {
    text: '3 bytes: 0001ff',
    kind: 'bytes',
  });
  assert.deepEqual(cell('child_groups', Object.create(null), now), { text: '{}', kind: 'json' });
  assert.deepEqual(cell('tags', ['a', 'b'], now), { text: '["a","b"]', kind: 'json' });
  assert.deepEqual(cell('budget', 9223372036854775807n, now), { text: '9223372036854775807', kind: 'number' });
});

test('a long value is cut where it is shown and whole in its title', () => {
  const long = 'x'.repeat(500);
  const shown = cell('payload', long, 0);
  assert.equal(shown.text.length, 201);
  assert.ok(shown.text.endsWith('…'));
  assert.equal(shown.title, long);
  const bytes = cell('payload', new Uint8Array(100).fill(171), 0);
  assert.equal(bytes.text, `100 bytes: ${'ab'.repeat(32)}…`);
});

test('a field is headed by its name as a person reads it', () => {
  assert.equal(label('id'), 'id');
  assert.equal(label('next_run_at_ms'), 'next run at');
  assert.equal(label('every_ms'), 'every');
  assert.equal(label('payload_size'), 'payload size');
  assert.equal(label('half_open_max_probes'), 'half open max probes');
});
