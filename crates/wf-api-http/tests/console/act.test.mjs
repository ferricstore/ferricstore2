// A change is asked about before it is made.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { ApiError } from '../../src/console/assets/api.mjs';
import { h } from '../../src/console/assets/dom.mjs';
import { asking } from '../../src/console/assets/views/act.mjs';
import { install, settle } from './fake-dom.mjs';
import { kit, ok, refused, scripted, told } from './view-kit.mjs';

const CANCEL = ['FLOW.CANCEL', 'o-1', 'FENCING', '0'];
const spec = (more = {}) => ({
  label: 'Cancel…',
  title: 'Cancel o-1',
  says: 'The Flow ends as cancelled and runs no further.',
  fields: [{ name: 'reason', label: 'Reason' }],
  confirm: 'Cancel the Flow',
  danger: true,
  command: ({ reason }) => (reason === '' ? CANCEL : [...CANCEL, 'REASON', reason]),
  done: (value, { reason }) => `o-1 was cancelled (${reason}): ${value}`,
  ...more,
});

/** The button of `spec` on a page of `client`, and the place it asks in. */
function offered(client, more) {
  const { app, went } = kit(client);
  const place = h('div', {});
  const button = asking(app, place, spec(more));
  return { went, place, button };
}

const classes = (element) => element.getAttribute('class');

beforeEach(() => {
  install();
});

test('nothing is asked of the node until the change is confirmed', async () => {
  const client = scripted();
  const { place, button } = offered(client);
  assert.equal(button.tagName, 'BUTTON');
  assert.equal(button.textContent, 'Cancel…');
  assert.equal(button.getAttribute('type'), 'button');
  assert.equal(place.children.length, 0, 'nothing is asked before the button is pressed');
  button.dispatch('click');
  const form = place.tags('form')[0];
  assert.equal(classes(form), 'ask');
  assert.equal(form.tags('h3')[0].textContent, 'Cancel o-1');
  assert.ok(form.textContent.includes('The Flow ends as cancelled and runs no further.'));
  // What will be sent is shown as it would be typed, and follows the fields.
  assert.equal(form.classed('command')[0].textContent, 'FLOW.CANCEL o-1 FENCING 0');
  const [reason] = form.tags('input');
  assert.equal(form.tags('label')[0].textContent, 'Reason');
  assert.equal(reason.focused, true, 'the first field is where typing goes');
  reason.value = ' not needed ';
  reason.dispatch('input');
  assert.equal(form.classed('command')[0].textContent, 'FLOW.CANCEL o-1 FENCING 0 REASON "not needed"');
  // A change that cannot be taken back wears the colour of one.
  const confirm = form.labelled('button', 'Cancel the Flow');
  assert.equal(confirm.getAttribute('type'), 'submit');
  assert.equal(classes(confirm), 'danger');
  assert.equal(offered(scripted(), { danger: false }).button.textContent, 'Cancel…');
  await settle();
  assert.deepEqual(client.batches, []);
});

test('confirming sends the one command and tells the page what it did', async () => {
  const client = scripted([ok('OK')]);
  const { place, button, went } = offered(client);
  button.dispatch('click');
  const form = place.tags('form')[0];
  form.tags('input')[0].value = 'not needed';
  const submitted = form.dispatch('submit');
  assert.equal(submitted.defaultPrevented, true, 'the page is not left');
  await settle();
  assert.deepEqual(client.batches, [[[...CANCEL, 'REASON', 'not needed']]]);
  assert.equal(went.length, 1);
  assert.equal(went[0][0], 'redraw');
  assert.equal(told(went[0][1]), 'o-1 was cancelled (not needed): OK');
  assert.equal(place.children.length, 0, 'the question is gone once it is answered');
});

test('never mind, and Escape, close the question and send nothing', async () => {
  const client = scripted();
  const { place, button, went } = offered(client);
  button.dispatch('click');
  place.labelled('button', 'Never mind').dispatch('click');
  assert.equal(place.children.length, 0);
  assert.equal(button.focused, true, 'and the keyboard is back where it was');
  button.dispatch('click');
  place.tags('form')[0].dispatch('keydown', { key: 'Enter' });
  assert.equal(place.tags('form').length, 1, 'another key closes nothing');
  place.tags('form')[0].dispatch('keydown', { key: 'Escape' });
  assert.equal(place.children.length, 0);
  await settle();
  assert.deepEqual(client.batches, []);
  assert.deepEqual(went, []);
});

test('a refusal stays in the question, which can be tried again', async () => {
  const client = scripted([refused('ERR stale flow lease')], [ok('OK')]);
  const { place, button, went } = offered(client);
  button.dispatch('click');
  const form = place.tags('form')[0];
  form.dispatch('submit');
  await settle();
  assert.match(form.classed('failure')[0].textContent, /ERR stale flow lease/);
  // The node refuses a command made from an old reading: the question says so.
  assert.match(form.textContent, /may be out of date: read it again/);
  assert.deepEqual(went, [], 'the page is not drawn again over the refusal');
  const confirm = form.labelled('button', 'Cancel the Flow');
  assert.equal(confirm.hasAttribute('disabled'), false);
  form.dispatch('submit');
  await settle();
  assert.equal(client.batches.length, 2);
  assert.equal(went.length, 1);
});

test('a refusal says the page may be out of date only when that is what the node refused', async () => {
  const outdated = [
    ['ERR stale flow lease'],
    ['ERR flow lease token mismatch'],
    ['ERR flow fencing token mismatch'],
    ['ERR flow wrong state'],
    ['ERR flow state mismatch'],
    ['ERR flow is terminal; use FLOW.REWIND'],
    ['ERR flow cannot rewind leased flow'],
    ['ERR flow schedule is not active'],
    ['ERR flow schedule is not paused'],
    ['Approval ap-1 already has terminal status approved', 'GOVERNANCE_CONFLICT'],
  ];
  const typed = [
    ["ERR flow fork group may hold only letters, digits, '.', '_' and '-'"],
    ['ERR flow approval approver must be a non-empty string'],
    ["NOPERM this user has no permissions to run the 'flow.cancel' command", 'noperm'],
    ['ERR not the leader', 'reroute'],
  ];
  for (const [refusals, hinted] of [
    [outdated, true],
    [typed, false],
  ]) {
    for (const [message, code] of refusals) {
      const { place, button } = offered(scripted([refused(message, code)]));
      button.dispatch('click');
      place.tags('form')[0].dispatch('submit');
      await settle();
      assert.equal(place.classed('failure').length, 1, message);
      assert.equal(/may be out of date/.test(place.textContent), hinted, message);
    }
  }
});

test('a question has a key of its own: the same for a second yes, another once the answer changes', async () => {
  const keyed = {
    fields: [{ name: 'signal', label: 'Signal', required: true }],
    command: ({ signal }, key) => ['FLOW.SIGNAL', 'o-1', 'SIGNAL', signal, 'IDEMPOTENCY', key],
  };
  // The answer to the first yes is lost; the second yes is the same command,
  // so the node, which keeps the key, does not run it twice.
  const client = scripted(new ApiError(0, 'unreachable', 'the node did not answer'), [ok('OK')], [refused('ERR flow not found')], [ok('OK')]);
  const { place, button } = offered(client, keyed);
  button.dispatch('click');
  const form = place.tags('form')[0];
  const [signal] = form.tags('input');
  signal.value = 'customer-called';
  signal.dispatch('input');
  const shown = form.classed('command')[0].textContent;
  form.dispatch('submit');
  await settle();
  form.dispatch('submit');
  await settle();
  const [[first], [second]] = client.batches;
  assert.match(first[5], /^[0-9a-f]{32}$/);
  assert.deepEqual(second, first);
  assert.equal(shown, `FLOW.SIGNAL o-1 SIGNAL customer-called IDEMPOTENCY ${first[5]}`, 'the key that is shown is the key that is sent');

  // Another question is another key; so is another answer to the same one.
  button.dispatch('click');
  const next = place.tags('form')[0];
  const [again] = next.tags('input');
  again.value = 'customer-called';
  next.dispatch('submit');
  await settle();
  again.value = 'customer-wrote';
  next.dispatch('submit');
  await settle();
  const keys = client.batches.map(([command]) => command[5]);
  assert.equal(new Set(keys).size, 3, keys.join());
  assert.notEqual(keys[2], keys[0]);
  assert.notEqual(keys[3], keys[2]);
});

test('a field that is needed is asked for before anything is sent', async () => {
  const client = scripted();
  const { place, button } = offered(client, {
    fields: [
      { name: 'signal', label: 'Signal', required: true },
      { name: 'to', label: 'Move to state', placeholder: 'stay' },
    ],
    command: ({ signal, to }) => ['FLOW.SIGNAL', 'o-1', 'SIGNAL', signal, ...(to === '' ? [] : ['TRANSITION_TO', to])],
  });
  button.dispatch('click');
  const form = place.tags('form')[0];
  const [signal, to] = form.tags('input');
  assert.equal(signal.hasAttribute('required'), true);
  assert.equal(to.hasAttribute('required'), false);
  assert.equal(to.getAttribute('placeholder'), 'stay');
  signal.value = '   ';
  form.dispatch('submit');
  await settle();
  assert.match(form.classed('failure')[0].textContent, /Signal is needed\./);
  assert.deepEqual(client.batches, []);
});

test('a command that cannot be made says why and is not sent', async () => {
  const client = scripted();
  const { place, button } = offered(client, {
    fields: [{ name: 'count', label: 'Runs', value: '1' }],
    command: ({ count }) => {
      if (count !== '1') {
        throw new Error('Runs is a whole number from 1 to 100.');
      }
      return ['FLOW.FORK', 'o-1'];
    },
  });
  button.dispatch('click');
  const form = place.tags('form')[0];
  const [count] = form.tags('input');
  assert.equal(count.value, '1', 'a field opens with the value it was given');
  assert.equal(form.classed('command')[0].textContent, 'FLOW.FORK o-1');
  count.value = 'two';
  count.dispatch('input');
  assert.equal(form.classed('command')[0].textContent, 'Runs is a whole number from 1 to 100.');
  form.dispatch('submit');
  await settle();
  assert.match(form.classed('failure')[0].textContent, /Runs is a whole number from 1 to 100\./);
  assert.deepEqual(client.batches, []);
});

test('while the node is asked, confirming again sends nothing more', async () => {
  let answer = () => {};
  const client = {
    batches: [],
    user: () => 'default',
    one(command) {
      this.batches.push([command]);
      return new Promise((resolve) => {
        answer = resolve;
      });
    },
  };
  const { place, button, went } = offered(client);
  button.dispatch('click');
  const form = place.tags('form')[0];
  form.dispatch('submit');
  form.dispatch('submit');
  await settle();
  assert.equal(client.batches.length, 1);
  assert.equal(form.labelled('button', 'Cancel the Flow').hasAttribute('disabled'), true);
  // Escape does not walk away from a change that is on its way.
  form.dispatch('keydown', { key: 'Escape' });
  assert.equal(place.tags('form').length, 1);
  answer('OK');
  await settle();
  assert.equal(went.length, 1);
});

test('a node that did not answer leaves it unknown whether the change was made', async () => {
  const client = scripted(new ApiError(0, 'unreachable', 'the node did not answer'));
  const { place, button, went } = offered(client);
  button.dispatch('click');
  const form = place.tags('form')[0];
  form.dispatch('submit');
  await settle();
  assert.match(form.classed('failure')[0].textContent, /The node did not answer\./);
  assert.match(form.textContent, /may have been made/);
  assert.deepEqual(went, []);
  // A request the node refused whole was not run.
  const busy = offered(scripted(new ApiError(503, 'server_overloaded')));
  busy.button.dispatch('click');
  busy.place.tags('form')[0].dispatch('submit');
  await settle();
  assert.match(busy.place.textContent, /The node is busy/);
  assert.doesNotMatch(busy.place.textContent, /may have been made/);
});

test('a failure that does not say whether the change was made is not called undone', async () => {
  const unsure = [
    // The node failed after it may have run the batch.
    new ApiError(500, 'internal_error'),
    // An answer that is not the node's: something in between gave up.
    new ApiError(502, 'http_502'),
    new ApiError(503, 'http_503'),
    new ApiError(504, 'http_504'),
    new ApiError(200, 'malformed_answer', 'the answer is not one result for each command'),
    // The node could not see the command through.
    [refused('ERR flow store unavailable')],
  ];
  const notRun = [
    new ApiError(503, 'server_overloaded'),
    new ApiError(503, 'authentication_unavailable'),
    new ApiError(413, 'body_too_large'),
    new ApiError(403, 'forbidden', 'the node turns this client away'),
    new ApiError(0, 'signed_out', 'nobody is signed in'),
    [refused('BUSY flow shards are overloaded, retry later', 'busy')],
    [refused('ERR the request ran out of time', 'deadline_exceeded')],
    [refused('ERR flow not found')],
  ];
  for (const [answers, said] of [
    [unsure, true],
    [notRun, false],
  ]) {
    for (const answer of answers) {
      const what = answer instanceof ApiError ? answer.code : answer[0].error.message;
      const { place, button, went } = offered(scripted(answer));
      button.dispatch('click');
      place.tags('form')[0].dispatch('submit');
      await settle();
      assert.equal(place.classed('failure').length, 1, what);
      assert.equal(/The change may have been made: read the page again to see\./.test(place.textContent), said, what);
      assert.deepEqual(went, [], what);
    }
  }
});

test('a user the node signed out is not told about a question that is gone', async () => {
  const client = scripted(new ApiError(401, 'unauthenticated'));
  client.user = () => null;
  const { place, button } = offered(client);
  button.dispatch('click');
  const form = place.tags('form')[0];
  form.dispatch('submit');
  await settle();
  assert.equal(form.classed('failure').length, 0);
});
