// The console's wire values: base64, and the `ferricstore-json-v1` markers
// read into what the page shows.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { decode, fromBase64, parse, toBase64, utf8 } from '../../src/console/assets/codec.mjs';

test('base64 writes the standard alphabet with padding', () => {
  assert.equal(toBase64(new Uint8Array([])), '');
  assert.equal(toBase64(utf8('f')), 'Zg==');
  assert.equal(toBase64(utf8('fo')), 'Zm8=');
  assert.equal(toBase64(utf8('foo')), 'Zm9v');
  assert.equal(toBase64(utf8('foobar')), 'Zm9vYmFy');
  assert.equal(toBase64(new Uint8Array([0, 1, 255])), 'AAH/');
  assert.equal(toBase64(new Uint8Array([251, 255, 190])), '+/++');
});

test('base64 reads back what it wrote', () => {
  for (let length = 0; length < 70; length += 1) {
    const bytes = Uint8Array.from({ length }, (_, index) => (index * 37 + length) % 256);
    assert.deepEqual(fromBase64(toBase64(bytes)), bytes);
  }
});

test('base64 that is not the node\'s is refused', () => {
  for (const text of ['A', 'AA', 'AAA', 'AA=A', '====', 'AA==AA==', 'A A=', 'AAH_', 'AAH-', 'Zg=', 'Zh==']) {
    assert.throws(() => fromBase64(text), /base64/, text);
  }
});

test('a marked binary is text when it is UTF-8 and bytes when it is not', () => {
  assert.equal(decode({ $ferricstore_bytes: 'aGVsbG8=' }), 'hello');
  assert.equal(decode({ $ferricstore_bytes: '' }), '');
  assert.equal(decode({ $ferricstore_bytes: '4pyT' }), '✓');
  assert.deepEqual(decode({ $ferricstore_bytes: 'AAH/' }), new Uint8Array([0, 1, 255]));
});

test('a marked map keeps its entries in order under text keys', () => {
  const map = decode({
    $ferricstore_map: [
      [{ $ferricstore_bytes: 'aWQ=' }, { $ferricstore_bytes: 'by0x' }],
      [{ $ferricstore_bytes: 'dmVyc2lvbg==' }, 2],
      ['plain', null],
    ],
  });
  assert.deepEqual(Object.keys(map), ['id', 'version', 'plain']);
  assert.deepEqual({ ...map }, { id: 'o-1', version: 2, plain: null });
});

test('a map holds any key as its own entry', () => {
  // `__proto__` and `constructor` are entries like any other: a record's
  // keys come from the node's users.
  const map = decode({ $ferricstore_map: [['__proto__', 1], ['constructor', 2], ['toString', 3]] });
  assert.deepEqual(Object.keys(map), ['__proto__', 'constructor', 'toString']);
  assert.equal(map.__proto__, 1);
  assert.equal(Object.getPrototypeOf(map), null);
  assert.equal({}.polluted, undefined);
  const plain = decode(JSON.parse('{"__proto__": {"polluted": true}, "a": 1}'));
  assert.equal(Object.getPrototypeOf(plain), null);
  assert.equal({}.polluted, undefined);
  assert.deepEqual(Object.keys(plain), ['__proto__', 'a']);
});

test('values nest: lists, maps and binaries inside each other', () => {
  const value = decode({
    $ferricstore_map: [
      ['events', [['1-1', { $ferricstore_map: [['event', { $ferricstore_bytes: 'Y3JlYXRlZA==' }]] }]]],
      ['flags', [true, false, null, 1.5]],
    ],
  });
  assert.equal(value.events[0][0], '1-1');
  assert.equal(value.events[0][1].event, 'created');
  assert.deepEqual(value.flags, [true, false, null, 1.5]);
});

test('a marker that is malformed is refused', () => {
  for (const value of [
    { $ferricstore_bytes: 7 },
    { $ferricstore_bytes: '*' },
    { $ferricstore_map: 'x' },
    { $ferricstore_map: [['only-a-key']] },
    { $ferricstore_map: [[1, 2]] },
  ]) {
    assert.throws(() => decode(value), /marker|base64/, JSON.stringify(value));
  }
});

test('an integer past what a number holds is read exactly', () => {
  const parsed = parse('{"big":9223372036854775807,"small":42,"neg":-9223372036854775808,"float":1.5,"exp":1e30}');
  assert.equal(parsed.small, 42);
  assert.equal(parsed.float, 1.5);
  assert.equal(parsed.exp, 1e30);
  assert.equal(parsed.big, 9223372036854775807n);
  assert.equal(parsed.neg, -9223372036854775808n);
  // The largest integer a number holds stays a number.
  assert.equal(parse('9007199254740991'), 9007199254740991);
  assert.equal(parse('9007199254740992'), 9007199254740992n);
});

test('a stored key that is the name parse marks integers with stays a key', () => {
  // The envelope carries every key and every text as base64 in a marker,
  // so nothing a client stored reaches `parse` as an object's own name.
  const bytes = (text) => ({ $ferricstore_bytes: toBase64(utf8(text)) });
  const stored = JSON.stringify({ $ferricstore_map: [[bytes('$console_integer'), bytes('5')]] });
  const shown = decode(parse(stored));
  assert.deepEqual(Object.keys(shown), ['$console_integer']);
  assert.equal(shown.$console_integer, '5');
});
