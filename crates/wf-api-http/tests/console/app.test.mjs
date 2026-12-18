// The console as a whole: signing in, moving between pages, signing out.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { start } from '../../src/console/assets/app.mjs';
import { h } from '../../src/console/assets/dom.mjs';
import { install, settle } from './fake-dom.mjs';
import { NOW, OPERATIONS } from './view-kit.mjs';

const results = (...values) => [200, { results: values.map((value) => ({ status: 'ok', value })) }];
const GOVERNANCE = { $ferricstore_map: [['counts', { $ferricstore_map: [['pending_approvals', 2]] }]] };

/**
 * A browser's worth of surroundings: a place to draw, an address, a store,
 * and a node that answers `/v1/commands` from `answers` in turn.
 */
function surroundings(...answers) {
  const calls = [];
  const probes = { '/ready': 200, '/leader': 200 };
  const fetch = async (url, options = {}) => {
    calls.push({ url, options, body: options.body === undefined ? undefined : JSON.parse(options.body) });
    if (url === '/console/operations.json') {
      return { status: 200, text: async () => JSON.stringify(OPERATIONS) };
    }
    if (url in probes) {
      return { status: probes[url], text: async () => '{}' };
    }
    if (answers.length === 0) {
      throw new Error(`no answer was scripted for ${options.body}`);
    }
    const [status, body] = answers.shift();
    return { status, text: async () => JSON.stringify(body) };
  };
  const kept = new Map();
  const location = { hash: '' };
  let navigated = () => {};
  const root = h('div', {});
  const env = {
    root,
    location,
    fetch,
    now: () => NOW,
    storage: { getItem: (name) => kept.get(name) ?? null, setItem: (name, value) => kept.set(name, String(value)) },
    onNavigate: (listener) => {
      navigated = listener;
    },
  };
  const commands = () => calls.filter((call) => call.url === '/v1/commands');
  const go = async (hash) => {
    location.hash = hash;
    navigated();
    await settle();
  };
  return { env, root, calls, commands, probes, location, go };
}

/** Signs in through the form as `user`. */
async function signIn(root, user = 'default', password = '') {
  const form = root.tags('form')[0];
  const [name, secret] = form.tags('input');
  name.value = user;
  secret.value = password;
  form.dispatch('submit');
  await settle();
}

beforeEach(() => {
  install();
});

test('the console opens signed out, and asks who is there', async () => {
  const { env, root, commands } = surroundings();
  start(env);
  await settle();
  const form = root.tags('form')[0];
  const [user, password] = form.tags('input');
  assert.equal(user.value, 'default');
  assert.equal(password.getAttribute('type'), 'password');
  assert.equal(root.tags('nav').length, 0, 'no pages before someone signs in');
  assert.deepEqual(commands(), [], 'and nothing is asked of the node');
});

test('signing in shows the pages as that user, on the page the address names', async () => {
  const { env, root, commands, location, calls } = surroundings(results('alice'), results(GOVERNANCE, []));
  location.hash = '#/overview';
  start(env);
  await settle();
  await signIn(root, 'alice', 'secret');
  const [signedIn, overview] = commands();
  assert.equal(signedIn.options.headers.authorization, 'Basic YWxpY2U6c2VjcmV0');
  assert.deepEqual(signedIn.body.commands, [['ACL', 'WHOAMI']]);
  assert.equal(overview.options.headers.authorization, 'Basic YWxpY2U6c2VjcmV0');
  assert.deepEqual(
    overview.body.commands.map((command) => command.command),
    ['FLOW.GOVERNANCE.OVERVIEW', 'FLOW.SCHEDULE.LIST'],
  );
  assert.deepEqual(
    root.tags('nav')[0].tags('a').map((link) => [link.textContent, link.getAttribute('href'), link.getAttribute('aria-current')]),
    [
      ['Overview', '#/overview', 'page'],
      ['Query', '#/query', null],
      ['Flow', '#/flow', null],
      ['Schedules', '#/schedules', null],
      ['Governance', '#/governance', null],
    ],
  );
  assert.equal(root.classed('user')[0].textContent, 'alice');
  assert.equal(root.tags('h1')[0].textContent, 'Overview');
  assert.ok(root.classed('tile').some((tile) => tile.textContent === '2Pending approvals'));
  // The password is not left in the page.
  assert.equal(root.tags('input').some((input) => input.getAttribute('type') === 'password'), false);
  // The node's probes are asked without credentials.
  const probed = calls.filter((call) => call.url === '/ready' || call.url === '/leader');
  assert.equal(probed.length, 2);
  assert.ok(probed.every((call) => call.options.headers === undefined));
  assert.deepEqual(
    root.classed('status').map((chip) => chip.textContent),
    ['ready', 'leader'],
  );
});

test('credentials the node refuses leave the form up, saying so', async () => {
  const { env, root } = surroundings([401, { error: { code: 'unauthenticated' } }], [429, { error: { code: 'rate_limited' } }]);
  start(env);
  await settle();
  await signIn(root, 'alice', 'wrong');
  assert.match(root.classed('failure')[0].textContent, /The node did not take this user and password\./);
  assert.equal(root.tags('nav').length, 0);
  await signIn(root, 'alice', 'wrong');
  assert.match(root.classed('failure')[0].textContent, /Too many sign-in attempts/);
});

test('the address chooses the page', async () => {
  const { env, root, commands, go, location } = surroundings(results('default'), results(GOVERNANCE, []), results([]), results(null, []));
  start(env);
  await settle();
  await signIn(root);
  await go('#/schedules');
  assert.equal(root.tags('h1')[0].textContent, 'Schedules');
  assert.deepEqual(
    root.tags('nav')[0].tags('a').filter((link) => link.getAttribute('aria-current') === 'page').map((link) => link.textContent),
    ['Schedules'],
  );
  assert.equal(commands()[2].body.commands[0].command, 'FLOW.SCHEDULE.LIST');
  // A page asks to go somewhere by changing the address.
  await go('#/flow');
  const [id] = root.tags('main')[0].tags('input');
  id.value = 'o-1';
  root.tags('main')[0].tags('form')[0].dispatch('submit');
  assert.equal(location.hash, '#/flow?id=o-1');
  await go(location.hash);
  assert.deepEqual(commands()[3].body.commands[0], ['FLOW.GET', 'o-1', 'FULL']);
  assert.match(root.textContent, /No Flow o-1 was found/);
});

test('signing out forgets the user and clears what the pages showed', async () => {
  const { env, root, commands, go } = surroundings(results('default'), results(GOVERNANCE, []));
  start(env);
  await settle();
  await signIn(root);
  root.labelled('button', 'Sign out').dispatch('click');
  await settle();
  assert.equal(root.tags('nav').length, 0);
  assert.equal(root.classed('tile').length, 0, 'nothing the node said stays on the screen');
  assert.equal(root.tags('form')[0].tags('input')[1].getAttribute('type'), 'password');
  // Signed out, the address draws nothing and asks nothing.
  await go('#/schedules');
  assert.equal(commands().length, 2);
  assert.equal(root.tags('h1')[0].textContent, 'FerricStore console');
});

test('a node that stops taking the credentials signs the user out, saying why', async () => {
  const { env, root, go } = surroundings(results('default'), results(GOVERNANCE, []), [401, { error: { code: 'unauthenticated' } }]);
  start(env);
  await settle();
  await signIn(root);
  await go('#/schedules');
  assert.equal(root.tags('nav').length, 0);
  assert.match(root.textContent, /The node no longer takes these credentials/);
  assert.equal(root.tags('form')[0].tags('input')[1].getAttribute('type'), 'password');
});

test('a page that cannot be read says so and the others still open', async () => {
  const { env, root, go } = surroundings(results('default'), [503, { error: { code: 'server_overloaded' } }], results([]));
  start(env);
  await settle();
  await signIn(root);
  assert.match(root.tags('main')[0].classed('failure')[0].textContent, /The node is busy/);
  assert.equal(root.tags('nav').length, 1, 'still signed in');
  await go('#/schedules');
  assert.match(root.tags('main')[0].textContent, /No schedules/);
});

test('the node\'s state is shown beside the user', async () => {
  const { env, root, probes, go } = surroundings(results('default'), results(GOVERNANCE, []), results([]));
  start(env);
  await settle();
  await signIn(root);
  probes['/ready'] = 503;
  probes['/leader'] = 503;
  await go('#/schedules');
  assert.deepEqual(
    root.classed('status').map((chip) => chip.textContent),
    ['not ready', 'follower'],
  );
});

test('a console whose files did not load says so instead of signing in', async () => {
  const { env, root, commands } = surroundings();
  const fetch = env.fetch;
  env.fetch = async (url, options) => (url === '/console/operations.json' ? { status: 404, text: async () => '{}' } : fetch(url, options));
  start(env);
  await settle();
  await signIn(root);
  assert.match(root.classed('failure')[0].textContent, /could not load its list of commands/);
  assert.deepEqual(commands(), []);
});

test('what a change did is said once, over the page drawn again', async () => {
  const nightly = (state) => ({ id: 'nightly', kind: 'interval', state, every_ms: 86400000, fire_count: 0 });
  const { env, root, commands, go } = surroundings(
    results('default'),
    results(GOVERNANCE, []),
    results([nightly('active')]),
    results(nightly('paused')),
    results([nightly('paused')]),
    results([nightly('paused')]),
  );
  start(env);
  await settle();
  await signIn(root);
  await go('#/schedules');
  const main = root.tags('main')[0];
  main.labelled('button', 'Pause…').dispatch('click');
  main.tags('form')[0].dispatch('submit');
  await settle();
  assert.deepEqual(
    commands().slice(3).map((call) => call.body.commands[0].command),
    ['FLOW.SCHEDULE.PAUSE', 'FLOW.SCHEDULE.LIST'],
  );
  // The page is read again, and says over it what was done.
  const [done] = main.classed('done');
  assert.equal(done.textContent, 'Schedule nightly is paused.');
  assert.equal(done.getAttribute('role'), 'status');
  assert.equal(main.children[0], done, 'above the page');
  assert.equal(main.labelled('button', 'Resume…').tagName, 'BUTTON');
  // It is said once: the next drawing does not repeat it.
  main.labelled('button', 'Refresh').dispatch('click');
  await settle();
  assert.equal(main.classed('done').length, 0);
  assert.equal(commands().length, 6);
});
