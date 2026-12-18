// The Flow page (ADR-038): one Flow's record, the values stored for it,
// and its history, newest first, each event with what it changed; and
// beside them what can be done to the Flow (`flow-actions.mjs`).

import { CommandError } from '../api.mjs';
import { parse } from '../codec.mjs';
import { fill, h } from '../dom.mjs';
import { hex, json, label, size, time } from '../format.mjs';
import { loadWatch, saveWatch, watchWith } from '../memory.mjs';
import { flowCommands, flowScope, timeline } from '../model.mjs';
import { eventActions, flowActions, rewindNote } from './flow-actions.mjs';
import { badge, failure, fields, flowLink, shown } from './parts.mjs';

/** The values a full read carries beside the record. */
const STORED = ['payload', 'result', 'error'];
/** Bytes of a binary value the page writes out. */
const SHOWN_BYTES = 4096;

/** A stored value as text to read: JSON laid out, bytes as hex. */
function written(value) {
  if (value instanceof Uint8Array) {
    const shownBytes = value.subarray(0, SHOWN_BYTES);
    const pairs = hex(shownBytes).match(/../g) ?? [];
    const rest = value.length - shownBytes.length;
    return rest > 0 ? `${pairs.join(' ')}\n… and ${rest} more bytes` : pairs.join(' ');
  }
  if (typeof value !== 'string') {
    return json(value, 2);
  }
  const text = value.trim();
  if (text.startsWith('{') || text.startsWith('[')) {
    try {
      return json(parse(text), 2);
    } catch {
      return value;
    }
  }
  return value;
}

/** The block for the stored value `kind` of `record`; nothing without one. */
function stored(record, kind) {
  const omitted = record[`${kind}_omitted`] === true;
  if (record[kind] === undefined && !omitted) {
    return null;
  }
  const bytes = record[`${kind}_size`];
  return h(
    'section',
    { class: 'stored' },
    h(
      'h3',
      {},
      `${kind.charAt(0).toUpperCase()}${kind.slice(1)}`,
      ' ',
      typeof bytes === 'number' ? h('span', { class: 'muted' }, size(bytes)) : null,
    ),
    omitted
      ? h('p', { class: 'muted' }, 'This value is too large for a read to carry.')
      : h('pre', {}, written(record[kind])),
  );
}

/** Where `record` came from: its parent and its root, when it has them. */
function relations(record) {
  const links = [];
  if (typeof record.parent_flow_id === 'string' && record.parent_flow_id !== '') {
    const parent = flowScope({ partition_key: record.parent_partition_key });
    links.push(h('span', {}, 'Parent ', flowLink(record.parent_flow_id, parent)));
  }
  if (typeof record.root_flow_id === 'string' && record.root_flow_id !== '' && record.root_flow_id !== record.id) {
    links.push(h('span', {}, 'Root ', flowLink(record.root_flow_id, flowScope(record))));
  }
  return links.length === 0 ? null : h('p', { class: 'relations' }, links);
}

/** The button that watches the type of `record`; nothing when it is watched. */
function watching(app, record) {
  const type = record.type;
  const partition = flowScope(record);
  const watched = loadWatch(app.storage).some((entry) => entry.type === type && entry.partition === partition);
  if (typeof type !== 'string' || type === '' || watched) {
    return null;
  }
  const watch = () => {
    saveWatch(app.storage, watchWith(loadWatch(app.storage), type, partition, []));
    app.redraw();
  };
  const where = partition === '' ? '' : ` in ${partition}`;
  return h('button', { type: 'button', class: 'quiet', onclick: watch }, `Watch ${type}${where}`);
}

/**
 * The history of a Flow as a list of its events, `past`, newest first.
 * `acts` gives what can be done from an event, if anything.
 */
function events(result, past, now, acts) {
  if (!result.ok) {
    return failure(new CommandError(result.error));
  }
  if (past.length === 0) {
    return h('p', { class: 'muted' }, 'No history is kept for this Flow.');
  }
  return h(
    'ol',
    { class: 'events' },
    past.map((entry, index) =>
      h(
        'li',
        { class: 'event' },
        h(
          'p',
          {},
          h('strong', {}, entry.event ?? 'event'),
          ' ',
          typeof entry.fields.state === 'string' && entry.fields.state !== '' ? badge(entry.fields.state) : null,
          ' ',
          h('span', { class: 'muted', title: entry.id }, Number.isFinite(entry.at) ? time(entry.at) : entry.id),
        ),
        h(
          'ul',
          { class: 'changes' },
          entry.changed.map(([name, before, after]) =>
            h('li', {}, label(name), ' ', shown(name, before, now), ' → ', shown(name, after, now)),
          ),
        ),
        acts(entry, index === 0),
      ),
    ),
  );
}

/** Draws the Flow page into `root`: the Flow `params` name, if any. */
export async function flow(app, root, params) {
  const named = typeof params.id === 'string' && params.id !== '';
  const id = h('input', { name: 'id', required: true, autocomplete: 'off', value: params.id ?? '' });
  const partition = h('input', { name: 'partition', autocomplete: 'off', placeholder: 'none', value: params.partition ?? '' });
  const open = (event) => {
    event.preventDefault();
    if (id.value.trim() !== '') {
      app.go('flow', { id: id.value.trim(), partition: partition.value.trim() });
    }
  };
  const title = h(
    'header',
    { class: 'title' },
    h('h1', {}, 'Flow'),
    named ? h('button', { type: 'button', onclick: () => app.redraw() }, 'Refresh') : null,
  );
  const form = h(
    'form',
    { class: 'card inline', onsubmit: open },
    h('label', {}, 'Flow id', id),
    h('label', {}, 'Partition', partition),
    h('button', { type: 'submit' }, 'Open'),
  );
  if (!named) {
    fill(root, title, form, h('p', { class: 'muted' }, 'Name a Flow to read it. A Flow that was given a partition is read with it.'));
    return;
  }
  fill(root, title, form, h('p', { class: 'muted' }, 'Loading…'));
  const scope = params.partition ?? '';
  const [got, history] = await app.client.run(flowCommands(params.id, scope));
  if (!got.ok) {
    fill(root, title, form, failure(new CommandError(got.error)));
    return;
  }
  const record = got.value;
  if (record === null || typeof record !== 'object') {
    const where = scope === '' ? '' : ` in partition ${scope}`;
    fill(
      root,
      title,
      form,
      h('p', {}, `No Flow ${params.id} was found${where}.`),
      h('p', { class: 'muted' }, 'A Flow that was given a partition is read with it.'),
    );
    return;
  }
  const now = app.now();
  const past = history.ok ? timeline(history.value) : [];
  const skipped = STORED.flatMap((kind) => [kind, `${kind}_size`, `${kind}_omitted`]);
  fill(
    root,
    title,
    form,
    h(
      'section',
      { class: 'card' },
      h(
        'h2',
        {},
        String(record.id ?? params.id),
        ' ',
        typeof record.state === 'string' ? badge(record.state) : null,
        ' ',
        h('span', { class: 'muted' }, String(record.type ?? '')),
      ),
      relations(record),
      watching(app, record),
      flowActions(app, record, scope, past),
      fields(record, now, skipped),
      STORED.map((kind) => stored(record, kind)),
    ),
    h(
      'section',
      { class: 'card' },
      h('h2', {}, 'History'),
      past.length === 0 ? null : rewindNote(record),
      events(history, past, now, (entry, newest) => eventActions(app, record, scope, entry, newest)),
    ),
  );
}
