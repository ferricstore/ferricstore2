// The governance page: approvals, budgets, limits and circuits.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { governance } from '../../src/console/assets/views/governance.mjs';
import { install, settle } from './fake-dom.mjs';
import { bare, kit, map, ok, refused, scripted, sent, told } from './view-kit.mjs';

const overview = ok(
  map({
    approvals: [
      map({ id: 'ap-2', flow_id: 'o-2', scope: 'refunds', reason: null, requested_by: 'dana', requested_at_ms: 1797585473518, expires_at_ms: null, status: 'pending', decided_by: null, decided_at_ms: null }),
      map({ id: 'ap-1', flow_id: 'o-1', scope: 'refunds', reason: 'over 500', requested_by: null, requested_at_ms: 1797585470000, expires_at_ms: null, status: 'approved', decided_by: 'lee', decided_at_ms: 1797585475000 }),
    ],
    budgets: [
      map({ scope: 'llm-tokens', limit: 10000, window_ms: 3600000, window_start_ms: 1797585470000, used: 1200, remaining: 8800, over_budget: false, reservations_count: 1 }),
    ],
    limits: [
      map({ scope: 'api-calls', limit: 10, free: 4, config_version: 0, epoch: 1, leases: map({ 1: map({ shard_id: 1, available: 6 }), 2: map({ shard_id: 2, available: 0 }) }) }),
    ],
    circuits: [
      map({ scope: 'payments', status: 'open', failures: 5, failure_threshold: 3, open_ms: 60000, opened_at_ms: 1797585474000, events: [map({ kind: 'opened' })] }),
    ],
    counts: map({ approvals: 2, pending_approvals: 1, budgets: 1, limits: 1, circuits: 1, open_circuits: 1, half_open_circuits: 0 }),
  }),
);

beforeEach(() => {
  install();
});

test('governance is read in one command and shown as counts and four tables', async () => {
  const client = scripted([overview]);
  const { app, root } = kit(client);
  await governance(app, root, {});
  assert.deepEqual(client.batches, [[bare('FLOW.GOVERNANCE.OVERVIEW')]]);
  assert.deepEqual(
    root.classed('tile').map((tile) => tile.textContent),
    ['1Pending approvals', '2Approvals', '1Open circuits', '0Half-open circuits', '1Budgets', '1Limits'],
  );
  assert.deepEqual(
    root.tags('h2').map((head) => head.textContent),
    ['Approvals', 'Budgets', 'Limits', 'Circuits'],
  );
  const tables = root.tags('table');
  const heads = (table) => table.tags('th').map((head) => head.textContent);
  const rows = (table) => table.tags('tbody')[0].children.map((row) => row.tags('td').map((cell) => cell.textContent));
  // The approvals end in what can be done to each; the other kinds are only read.
  assert.deepEqual(heads(tables[0]), ['id', 'status', 'scope', 'flow id', 'reason', 'requested by', 'requested at', 'expires at', 'decided by', 'decided at', '']);
  assert.deepEqual(rows(tables[0])[0], ['ap-2', 'pending', 'refunds', 'o-2', '—', 'dana', '2026-12-18 09:17:53.518Z', '—', '—', '—', 'Approve…Reject…']);
  assert.equal(rows(tables[0])[1].at(-1), '', 'an approval that was decided stays decided');
  assert.deepEqual(heads(tables[1]), ['scope', 'used', 'limit', 'remaining', 'over budget', 'window', 'window start', 'reservations count']);
  assert.deepEqual(rows(tables[1])[0], ['llm-tokens', '1200', '10000', '8800', 'false', '1 h', '2026-12-18 09:17:50.000Z', '1']);
  assert.deepEqual(heads(tables[2]), ['scope', 'limit', 'free', 'leases', 'epoch', 'config version']);
  assert.deepEqual(rows(tables[2])[0], ['api-calls', '10', '4', '2', '1', '0']);
  assert.deepEqual(heads(tables[3]), ['scope', 'status', 'failures', 'failure threshold', 'opened at', 'open']);
  assert.deepEqual(rows(tables[3])[0], ['payments', 'open', '5', '3', '2026-12-18 09:17:54.000Z', '1 min']);
  // An approval leads to the Flow it waits on.
  assert.deepEqual(
    tables[0].tags('a').map((link) => link.getAttribute('href')),
    ['#/flow?id=o-2', '#/flow?id=o-1'],
  );
  // Each kind can be read as it came.
  assert.equal(root.tags('details').length, 4);
});

test('a kind that holds nothing says so instead of an empty table', async () => {
  const empty = ok(map({ approvals: [], budgets: [], limits: [], circuits: [], counts: map({}) }));
  const { app, root } = kit(scripted([empty]));
  await governance(app, root, {});
  assert.equal(root.tags('table').length, 0);
  for (const said of ['No approvals.', 'No budgets.', 'No limits.', 'No circuits.']) {
    assert.ok(root.textContent.includes(said), said);
  }
});

test('governance the user may not read is said', async () => {
  const { app, root } = kit(scripted([refused("NOPERM this user has no permissions to run the 'flow.governance.overview' command", 'noperm')]));
  await governance(app, root, {});
  assert.match(root.classed('failure')[0].textContent, /flow\.governance\.overview/);
});

test('an approval that waits can be approved or rejected, under the name of who is signed in', async () => {
  const client = scripted([overview], [ok(map({ id: 'ap-2', status: 'rejected', decided_by: 'default' }))]);
  const { app, root, went } = kit(client);
  await governance(app, root, {});
  const card = root.classed('card')[0];
  card.labelled('button', 'Reject…').dispatch('click');
  const form = card.tags('form')[0];
  assert.equal(form.tags('h3')[0].textContent, 'Reject ap-2');
  // Who decides is who is signed in, and a decision is not taken back.
  assert.match(form.textContent, /as default/);
  assert.match(form.textContent, /final/);
  assert.equal(form.labelled('button', 'Reject').getAttribute('class'), 'danger');
  form.tags('input')[0].value = 'too much';
  form.dispatch('submit');
  await settle();
  assert.deepEqual(client.batches[1], [sent('FLOW.APPROVAL.REJECT', { id: 'ap-2', approver: 'default', reason: 'too much' })]);
  assert.equal(told(went[0][1]), 'Approval ap-2 was rejected.');

  const approving = kit(scripted([overview], [ok(map({ id: 'ap-2', status: 'approved' }))]));
  await governance(approving.app, approving.root, {});
  approving.root.labelled('button', 'Approve…').dispatch('click');
  const approve = approving.root.tags('form')[0];
  assert.equal(approve.labelled('button', 'Approve').getAttribute('class'), null);
  approve.dispatch('submit');
  await settle();
  assert.deepEqual(approving.app.client.batches[1], [sent('FLOW.APPROVAL.APPROVE', { id: 'ap-2', approver: 'default' })]);
  assert.equal(told(approving.went[0][1]), 'Approval ap-2 was approved.');
});
