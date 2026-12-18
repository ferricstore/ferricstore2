// The governance page (ADR-038): approvals, budgets, limits and circuits,
// read in one command.

import { CommandError, typed } from '../api.mjs';
import { fill, h } from '../dom.mjs';
import { hrefOf } from '../model.mjs';
import { failure, raw, table, tiles } from './parts.mjs';

/** The four kinds: the key each comes under, its columns, and its links. */
const KINDS = [
  {
    key: 'approvals',
    title: 'Approvals',
    columns: ['id', 'status', 'scope', 'flow_id', 'reason', 'requested_by', 'requested_at_ms', 'expires_at_ms', 'decided_by', 'decided_at_ms'],
    // An approval leads to the Flow that waits on it.
    link: (row, name) =>
      name === 'flow_id' && typeof row.flow_id === 'string' ? hrefOf('flow', { id: row.flow_id }) : null,
  },
  {
    key: 'budgets',
    title: 'Budgets',
    columns: ['scope', 'used', 'limit', 'remaining', 'over_budget', 'window_ms', 'window_start_ms', 'reservations_count'],
  },
  {
    key: 'limits',
    title: 'Limits',
    columns: ['scope', 'limit', 'free', 'leases', 'epoch', 'config_version'],
    // A limit's leases are counted here and written out below.
    row: (limit) => ({ ...limit, leases: Object.keys(limit.leases ?? {}).length }),
  },
  {
    key: 'circuits',
    title: 'Circuits',
    columns: ['scope', 'status', 'failures', 'failure_threshold', 'opened_at_ms', 'open_ms'],
  },
];

/** One kind's card: its table, and its records as they came. */
function kind(shape, held, now) {
  const all = (Array.isArray(held) ? held : []).filter((entry) => entry !== null && typeof entry === 'object');
  const heading = h('h2', {}, shape.title);
  if (all.length === 0) {
    return h('section', { class: 'card' }, heading, h('p', { class: 'muted' }, `No ${shape.title.toLowerCase()}.`));
  }
  return h(
    'section',
    { class: 'card' },
    heading,
    table(shape.columns, all.map(shape.row ?? ((row) => row)), now, shape.link),
    raw('As they came', all),
  );
}

/** Draws the governance page into `root`. */
export async function governance(app, root) {
  const title = h(
    'header',
    { class: 'title' },
    h('h1', {}, 'Governance'),
    h('button', { type: 'button', onclick: () => app.redraw() }, 'Refresh'),
  );
  fill(root, title, h('p', { class: 'muted' }, 'Loading…'));
  const [result] = await app.client.run([typed(app.operations, 'FLOW.GOVERNANCE.OVERVIEW', {})]);
  if (!result.ok) {
    fill(root, title, failure(new CommandError(result.error)));
    return;
  }
  const held = result.value ?? {};
  const counts = held.counts ?? {};
  const now = app.now();
  fill(
    root,
    title,
    tiles([
      ['Pending approvals', counts.pending_approvals, 'wait'],
      ['Approvals', counts.approvals],
      ['Open circuits', counts.open_circuits, 'bad'],
      ['Half-open circuits', counts.half_open_circuits, 'wait'],
      ['Budgets', counts.budgets],
      ['Limits', counts.limits],
    ]),
    KINDS.map((shape) => kind(shape, held[shape.key], now)),
  );
}
