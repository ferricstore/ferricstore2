// What the console can change: each action is one command, made from what
// a page read.
import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  cancelCommand,
  decideCommand,
  ended,
  forkCommand,
  forkable,
  isFork,
  restorable,
  retryEvent,
  rewindBlock,
  rewindCommand,
  scheduleCommand,
  signalCommand,
  written,
} from '../../src/console/assets/actions.mjs';
import { OPERATIONS, sent } from './view-kit.mjs';

const event = (id, name, state) => ({
  id,
  at: Number(id.split('-')[0]),
  event: name,
  changed: [],
  fields: { event: name, state },
});

test('a cancel names the fence and the lease the page saw', () => {
  const queued = { id: 'o-1', state: 'queued', fencing_token: 0, lease_token: null };
  assert.deepEqual(cancelCommand(queued, '', ''), ['FLOW.CANCEL', 'o-1', 'FENCING', '0']);
  assert.deepEqual(cancelCommand(queued, 'tenant-a', 'not needed'), [
    'FLOW.CANCEL',
    'o-1',
    'FENCING',
    '0',
    'REASON',
    'not needed',
    'PARTITION',
    'tenant-a',
  ]);
  // A Flow a worker holds is cancelled only by naming that worker's lease.
  const running = { id: 'o-2', state: 'running', fencing_token: 3, lease_token: 'w1:1797590503145:1' };
  assert.deepEqual(cancelCommand(running, 'tenant-a', ''), [
    'FLOW.CANCEL',
    'o-2',
    'FENCING',
    '3',
    'LEASE_TOKEN',
    'w1:1797590503145:1',
    'PARTITION',
    'tenant-a',
  ]);
  // A fence past what a number holds exactly is sent digit for digit.
  const old = { id: 'o-3', state: 'queued', fencing_token: 9007199254740993n, lease_token: null };
  assert.deepEqual(cancelCommand(old, '', '').slice(2), ['FENCING', '9007199254740993']);
});

test('a signal moves the Flow only when it is told where, and only from the state the page saw', () => {
  const record = { id: 'o-1', state: 'queued' };
  assert.deepEqual(signalCommand(record, '', 'customer-called', ''), ['FLOW.SIGNAL', 'o-1', 'SIGNAL', 'customer-called']);
  assert.deepEqual(signalCommand(record, 'tenant-a', 'hold', 'on_hold'), [
    'FLOW.SIGNAL',
    'o-1',
    'SIGNAL',
    'hold',
    'IF_STATE',
    'queued',
    'TRANSITION_TO',
    'on_hold',
    'PARTITION',
    'tenant-a',
  ]);
  // Under a key, the node takes a signal sent twice as one signal.
  assert.deepEqual(signalCommand(record, 'tenant-a', 'customer-called', '', 'k-1'), [
    'FLOW.SIGNAL',
    'o-1',
    'SIGNAL',
    'customer-called',
    'IDEMPOTENCY',
    'k-1',
    'PARTITION',
    'tenant-a',
  ]);
});

test('a rewind restores an event only while the Flow is in the state the page saw', () => {
  const record = { id: 'o-1', state: 'failed' };
  assert.deepEqual(rewindCommand(record, '', '1797590503120-1', ''), [
    'FLOW.REWIND',
    'o-1',
    'TO_EVENT',
    '1797590503120-1',
    'EXPECT_STATE',
    'failed',
  ]);
  assert.deepEqual(rewindCommand(record, 'tenant-a', '1797590503120-1', 'card fixed').slice(6), [
    'REASON',
    'card fixed',
    'PARTITION',
    'tenant-a',
  ]);
});

test('a fork copies an event into a number of runs of an arm in a group', () => {
  const record = { id: 'o-1', state: 'failed' };
  assert.deepEqual(forkCommand(record, 'tenant-a', '1797590503120-1', 'bench-1', 'new-code', '2'), [
    'FLOW.FORK',
    'o-1',
    'TO_EVENT',
    '1797590503120-1',
    'GROUP',
    'bench-1',
    'ARM',
    'new-code',
    'COUNT',
    '2',
    'PARTITION',
    'tenant-a',
  ]);
  // One run is what the node makes when it is told no number.
  for (const one of ['', '1']) {
    assert.equal(forkCommand(record, '', 'e', 'g', 'a', one).includes('COUNT'), false, JSON.stringify(one));
  }
  assert.deepEqual(forkCommand(record, '', 'e', 'g', 'a', '100').slice(8), ['COUNT', '100']);
  // The node makes 1 to 100 runs at once.
  for (const count of ['0', '101', '1.5', 'two', '-1', '1e2', '0x10']) {
    assert.throws(() => forkCommand(record, '', 'e', 'g', 'a', count), /Runs is a whole number from 1 to 100/, count);
  }
});

test('an approval is decided under the name of the user who is signed in', () => {
  assert.deepEqual(
    decideCommand(OPERATIONS, true, 'ap-1', 'dana', 'checked'),
    sent('FLOW.APPROVAL.APPROVE', { id: 'ap-1', approver: 'dana', reason: 'checked' }),
  );
  // No reason is no reason, not an empty one.
  assert.deepEqual(decideCommand(OPERATIONS, false, 'ap-1', 'dana', ''), sent('FLOW.APPROVAL.REJECT', { id: 'ap-1', approver: 'dana' }));
});

test('a schedule is paused and resumed by its id', () => {
  assert.deepEqual(scheduleCommand(OPERATIONS, true, 'nightly'), sent('FLOW.SCHEDULE.PAUSE', { id: 'nightly' }));
  assert.deepEqual(scheduleCommand(OPERATIONS, false, 'nightly'), sent('FLOW.SCHEDULE.RESUME', { id: 'nightly' }));
});

test('a Flow goes back to an event that is not a claim, and is copied from one where it waited', () => {
  assert.equal(ended('completed') && ended('failed') && ended('cancelled'), true);
  assert.equal(ended('queued') || ended('running') || ended('paid'), false);
  const created = event('1000-1', 'created', 'queued');
  const claimed = event('2000-2', 'claimed', 'running');
  const failed = event('3000-3', 'failed', 'failed');
  assert.deepEqual([created, claimed, failed].map(restorable), [true, false, true]);
  assert.deepEqual([created, claimed, failed].map(forkable), [true, false, false]);
  // An event that kept no state names nothing to go back to.
  assert.equal(restorable(event('4000-4', 'signaled', '')), false);
  assert.equal(restorable({ id: 'x', fields: {} }), false);
  assert.equal(forkable({ id: 'x', fields: {} }), false);
});

test('a retry goes back to the last event at which the Flow waited to run', () => {
  const created = event('1000-1', 'created', 'new');
  const first = event('2000-2', 'claimed', 'running');
  const waiting = event('3000-3', 'retry', 'queued');
  const second = event('4000-4', 'claimed', 'running');
  const failed = event('5000-5', 'failed', 'failed');
  const noted = event('6000-6', 'signaled', 'failed');
  // A history is read newest first.
  assert.equal(retryEvent([noted, failed, second, waiting, first, created]), waiting);
  assert.equal(retryEvent([failed, first, created]), created);
  // A Flow that never waited has nothing to go back to.
  assert.equal(retryEvent([failed]), undefined);
  assert.equal(retryEvent([]), undefined);
});

test('a Flow a worker holds, and one with a parent or children, cannot be rewound', () => {
  const free = { id: 'o-1', lease_token: null, parent_flow_id: null, child_groups: {} };
  assert.equal(rewindBlock(free), null);
  assert.equal(rewindBlock({ id: 'o-1' }), null);
  assert.match(rewindBlock({ ...free, lease_token: 'w1:1797590503145:1' }), /A worker holds this Flow/);
  assert.match(rewindBlock({ ...free, parent_flow_id: 'o-0' }), /a parent or children/);
  assert.match(rewindBlock({ ...free, child_groups: { g1: { expected: 2 } } }), /a parent or children/);
});

test('a run a fork made is known by its type', () => {
  assert.equal(isFork({ type: 'order#fork:bench-1:new-code' }), true);
  assert.equal(isFork({ type: 'order' }), false);
  assert.equal(isFork({ type: 'order#forked' }), false);
  assert.equal(isFork({}), false);
});

test('a command is written down as a person would send it', () => {
  assert.equal(
    written(['FLOW.CANCEL', 'o-1', 'FENCING', '0', 'REASON', 'not needed', 'PARTITION', 'tenant-a']),
    'FLOW.CANCEL o-1 FENCING 0 REASON "not needed" PARTITION tenant-a',
  );
  assert.equal(written(['FLOW.SIGNAL', 'o-1', 'SIGNAL', 'say "hi"']), 'FLOW.SIGNAL o-1 SIGNAL "say \\"hi\\""');
  assert.equal(written(['FLOW.SIGNAL', 'o-1', 'SIGNAL', '']), 'FLOW.SIGNAL o-1 SIGNAL ""');
  assert.equal(
    written(decideCommand(OPERATIONS, true, 'ap-1', 'dana', 'checked')),
    'FLOW.APPROVAL.APPROVE {"id":"ap-1","approver":"dana","reason":"checked"}',
  );
});
