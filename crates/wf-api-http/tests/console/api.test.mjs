// The console's one call: `POST /v1/commands` as the signed-in user.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ApiError, basic, createClient, text, typed } from '../../src/console/assets/api.mjs';

const OPERATIONS = { 'FLOW.GET': 514, 'FLOW.SCHEDULE.LIST': 553 };

/// A `fetch` that records each call and answers from `answers` in turn.
function scripted(...answers) {
  const calls = [];
  const fetch = async (url, options) => {
    calls.push({ url, options, body: options.body === undefined ? undefined : JSON.parse(options.body) });
    const next = answers.shift();
    if (next instanceof Error) {
      throw next;
    }
    const [status, body] = next;
    return { status, text: async () => (typeof body === 'string' ? body : JSON.stringify(body)) };
  };
  return { fetch, calls };
}

const ok = (...values) => [
  200,
  { encoding: 'ferricstore-json-v1', results: values.map((value) => ({ status: 'ok', value })) },
];

test('Basic credentials are the base64 of user:password as UTF-8', () => {
  assert.equal(basic('default', ''), 'Basic ZGVmYXVsdDo=');
  assert.equal(basic('alice', 'secret'), 'Basic YWxpY2U6c2VjcmV0');
  assert.equal(basic('alice', 'a:b'), 'Basic YWxpY2U6YTpi');
  assert.equal(basic('zoë', 'päss'), 'Basic em/Dqzpww6Rzcw==');
});

test('a text command is its name and its arguments as text', () => {
  assert.deepEqual(text('FLOW.GET', 'o-1', 'PARTITION', 'tenant-a'), ['FLOW.GET', 'o-1', 'PARTITION', 'tenant-a']);
  assert.deepEqual(text('FLOW.HISTORY', 'o-1', 'COUNT', 50), ['FLOW.HISTORY', 'o-1', 'COUNT', '50']);
  assert.deepEqual(text('FLOW.VALUE.PUT', new Uint8Array([0, 1, 255])), [
    'FLOW.VALUE.PUT',
    { $ferricstore_bytes: 'AAH/' },
  ]);
  assert.throws(() => text('FLOW.GET', undefined), /argument/);
  assert.throws(() => text('FLOW.GET', { id: 1 }), /argument/);
});

test('a typed command names its opcode and carries its options', () => {
  assert.deepEqual(typed(OPERATIONS, 'FLOW.GET', { id: 'o-1', full: true }), {
    command: 'FLOW.GET',
    opcode: 514,
    payload: { $ferricstore_map: [['id', 'o-1'], ['full', true]] },
  });
  assert.deepEqual(typed(OPERATIONS, 'FLOW.SCHEDULE.LIST', {}), {
    command: 'FLOW.SCHEDULE.LIST',
    opcode: 553,
    payload: { $ferricstore_map: [] },
  });
  // Options nest: a map inside a map, a list of maps, bytes.
  assert.deepEqual(
    typed(OPERATIONS, 'FLOW.GET', { a: { b: [1, { c: new Uint8Array([255]) }] }, skipped: undefined }).payload,
    {
      $ferricstore_map: [
        ['a', { $ferricstore_map: [['b', [1, { $ferricstore_map: [['c', { $ferricstore_bytes: '/w==' }]] }]]] }],
      ],
    },
  );
  assert.throws(() => typed(OPERATIONS, 'FLOW.NOPE', {}), /FLOW.NOPE/);
});

test('a batch is posted in the binary-safe envelope with the credentials and nothing the browser keeps', async () => {
  const { fetch, calls } = scripted(ok({ $ferricstore_bytes: 'ZGVmYXVsdA==' }), ok('PONG', { $ferricstore_bytes: 'AAH/' }));
  const client = createClient({ fetch });
  assert.equal(client.user(), null);
  assert.equal(await client.signIn('default', ''), 'default');
  assert.equal(client.user(), 'default');
  const results = await client.run([text('PING'), text('FLOW.GET', 'o-1')]);
  assert.deepEqual(results, [
    { ok: true, value: 'PONG' },
    { ok: true, value: new Uint8Array([0, 1, 255]) },
  ]);
  assert.equal(calls.length, 2);
  // The sign-in asks who the credentials are.
  assert.deepEqual(calls[0].body, { encoding: 'ferricstore-json-v1', commands: [['ACL', 'WHOAMI']] });
  const { url, options, body } = calls[1];
  assert.equal(url, '/v1/commands');
  assert.equal(options.method, 'POST');
  assert.equal(options.credentials, 'omit');
  assert.equal(options.cache, 'no-store');
  assert.equal(options.redirect, 'error');
  assert.equal(options.referrerPolicy, 'no-referrer');
  assert.deepEqual(options.headers, { 'content-type': 'application/json', authorization: 'Basic ZGVmYXVsdDo=' });
  assert.deepEqual(body, { encoding: 'ferricstore-json-v1', commands: [['PING'], ['FLOW.GET', 'o-1']] });
});

test('a failed command is a result, not a failure of the batch', async () => {
  const error = { code: 'error', message: 'ERR flow not found', retry_after_ms: 0, retryable: false, safe_to_retry: false };
  const { fetch } = scripted(ok('default'), [
    200,
    { encoding: 'ferricstore-json-v1', results: [{ status: 'error', error }, { status: 'ok', value: 1 }] },
  ]);
  const client = createClient({ fetch });
  await client.signIn('default', '');
  const results = await client.run([text('FLOW.GET', 'nope'), text('PING')]);
  assert.equal(results[0].ok, false);
  assert.equal(results[0].error.code, 'error');
  assert.equal(results[0].error.message, 'ERR flow not found');
  assert.deepEqual(results[1], { ok: true, value: 1 });
});

test('a request refused whole throws its status and code', async () => {
  const { fetch } = scripted(
    ok('default'),
    [503, { error: { code: 'server_overloaded' } }],
    [403, { error: { code: 'forbidden', message: 'ERR TLS required' } }],
    [431, ''],
    new TypeError('Failed to fetch'),
    [200, 'not json'],
    [200, { results: [] }],
  );
  const client = createClient({ fetch });
  await client.signIn('default', '');
  const refusal = async () => client.run([text('PING')]).then(
    () => assert.fail('the request was not refused'),
    (error) => error,
  );
  let error = await refusal();
  assert.ok(error instanceof ApiError);
  assert.deepEqual([error.status, error.code], [503, 'server_overloaded']);
  error = await refusal();
  assert.deepEqual([error.status, error.code, error.message], [403, 'forbidden', 'ERR TLS required']);
  error = await refusal();
  assert.deepEqual([error.status, error.code], [431, 'http_431']);
  error = await refusal();
  assert.deepEqual([error.status, error.code], [0, 'unreachable']);
  error = await refusal();
  assert.deepEqual([error.status, error.code], [200, 'malformed_answer']);
  // One result for each command, or the answer is not the batch's.
  error = await refusal();
  assert.deepEqual([error.status, error.code], [200, 'malformed_answer']);
});

test('credentials the node refuses sign nobody in, and a later 401 signs out', async () => {
  const { fetch, calls } = scripted(
    [401, { error: { code: 'unauthenticated' } }],
    ok('alice'),
    [401, { error: { code: 'unauthenticated' } }],
  );
  const signedOut = [];
  const client = createClient({ fetch, onSignedOut: (reason) => signedOut.push(reason) });
  await assert.rejects(client.signIn('alice', 'wrong'), (error) => error.code === 'unauthenticated');
  assert.equal(client.user(), null);
  assert.deepEqual(signedOut, []);
  assert.equal(await client.signIn('alice', 'secret'), 'alice');
  // The password changed under the page: the next call is refused.
  await assert.rejects(client.run([text('PING')]), (error) => error.status === 401);
  assert.equal(client.user(), null);
  assert.deepEqual(signedOut, ['unauthenticated']);
  // Signed out, the page sends nothing.
  await assert.rejects(client.run([text('PING')]), (error) => error.code === 'signed_out');
  assert.equal(calls.length, 3);
});

test('signing out forgets the credentials', async () => {
  const { fetch, calls } = scripted(ok('default'));
  const client = createClient({ fetch });
  await client.signIn('default', '');
  client.signOut();
  assert.equal(client.user(), null);
  await assert.rejects(client.run([text('PING')]), (error) => error.code === 'signed_out');
  assert.equal(calls.length, 1);
});

test('one command answers its value or throws its error', async () => {
  const error = { code: 'error', message: 'NOPERM this user has no permissions to run the command' };
  const { fetch } = scripted(ok('default'), ok({ $ferricstore_map: [['id', 'o-1']] }), [
    200,
    { encoding: 'ferricstore-json-v1', results: [{ status: 'error', error }] },
  ]);
  const client = createClient({ fetch });
  await client.signIn('default', '');
  assert.deepEqual({ ...(await client.one(text('FLOW.GET', 'o-1'))) }, { id: 'o-1' });
  await assert.rejects(client.one(text('FLOW.GET', 'o-2')), (failure) => {
    assert.equal(failure.code, 'error');
    assert.match(failure.message, /NOPERM/);
    return true;
  });
});

test('a user who may not ask who they are is signed in all the same', async () => {
  const error = { code: 'noperm', message: "NOPERM this user has no permissions to run the 'acl.whoami' command" };
  const { fetch } = scripted([200, { results: [{ status: 'error', error }] }], ok('PONG'));
  const client = createClient({ fetch });
  // The node took the credentials: it answered, and its answer is that
  // this user may not run that command.
  assert.equal(await client.signIn('viewer', 'pw'), 'viewer');
  assert.equal(client.user(), 'viewer');
  assert.deepEqual(await client.run([text('PING')]), [{ ok: true, value: 'PONG' }]);
});

test('the node says whether it is ready and whether it leads', async () => {
  const { fetch, calls } = scripted(
    [200, { status: 'ready' }],
    [503, { status: 'follower' }],
    new Error('down'),
    new Error('down'),
  );
  const client = createClient({ fetch });
  assert.deepEqual(await client.status(), { ready: true, leader: false });
  assert.deepEqual(
    calls.map((call) => [call.url, call.options.method, call.options.credentials, call.options.headers]),
    [
      ['/ready', 'GET', 'omit', undefined],
      ['/leader', 'GET', 'omit', undefined],
    ],
  );
  // A node that does not answer is neither.
  assert.deepEqual(await client.status(), { ready: null, leader: null });
});
