// What the console's pages show, worked out from the node's answers
// (ADR-038). Nothing here touches the page: each function takes values
// and gives values.

import { text, typed } from './api.mjs';

/** The states `FLOW.INFO` counts, in the node's order, and its leases. */
export const COUNTED = ['queued', 'running', 'completed', 'failed', 'cancelled', 'inflight'];

/** The console's pages. */
export const PAGES = ['overview', 'query', 'flow', 'schedules', 'governance'];

/** The parameters in `source`: one `name = value` a line. */
export function parseParams(source) {
  const params = [];
  source.split('\n').forEach((line, index) => {
    const trimmed = line.trim();
    if (trimmed === '' || trimmed.startsWith('#')) {
      return;
    }
    const equals = trimmed.indexOf('=');
    const name = equals < 0 ? '' : trimmed.slice(0, equals).trim().replace(/^@/, '');
    if (name === '') {
      throw new Error(`line ${index + 1}: a parameter is name = value`);
    }
    if (params.some(([seen]) => seen === name)) {
      throw new Error(`line ${index + 1}: ${name} is given twice`);
    }
    params.push([name, trimmed.slice(equals + 1).trim()]);
  });
  return params;
}

/** `query` with each quoted literal blanked, every other character in place. */
function bare(query) {
  return query.replace(/'(?:[^']|'')*'/g, (literal) => ' '.repeat(literal.length));
}

/** The parameter the `CURSOR` clause of `query` names; `null` without one. */
export function cursorName(query) {
  const found = /\bCURSOR\s+@([A-Za-z_][A-Za-z0-9_]*)/i.exec(bare(query));
  return found === null ? null : found[1];
}

/** The parameter the console names a cursor by when the query names none. */
const CURSOR = 'console_cursor';

/**
 * `query` as its next page is asked: with a `CURSOR` clause after its
 * `LIMIT`, and the parameter that clause names. `null` when the query has
 * no `LIMIT` to page by.
 */
export function withCursor(query) {
  const named = cursorName(query);
  if (named !== null) {
    return { query, name: named };
  }
  const limits = [...bare(query).matchAll(/\bLIMIT\s+(?:[0-9]+|@[A-Za-z_][A-Za-z0-9_]*)(?=\s+RETURN\b)/gi)];
  const last = limits.pop();
  if (last === undefined) {
    return null;
  }
  const at = last.index + last[0].length;
  return { query: `${query.slice(0, at)} CURSOR @${CURSOR}${query.slice(at)}`, name: CURSOR };
}

/**
 * What a query answered: its records and where the next page starts, its
 * count, or the answer as it came (a plan, say).
 */
export function queryAnswer(value) {
  const { quality, usage } = value ?? {};
  if (Array.isArray(value?.records)) {
    return {
      kind: 'records',
      // An event is its fields beside its id.
      records: value.records.map((record) =>
        typeof record?.event_id === 'string' && record.fields !== null && typeof record.fields === 'object'
          ? { event_id: record.event_id, ...record.fields }
          : record,
      ),
      cursor: value.page?.cursor ?? null,
      more: value.page?.has_more === true,
      quality,
      usage,
    };
  }
  if (value?.result?.kind === 'count') {
    return { kind: 'count', count: value.result.value, quality, usage };
  }
  return { kind: 'other', value };
}

/**
 * The command that runs FQL `query` with the parameters in `params`.
 * `cursor`, a name and the value a page gave, takes the place of that
 * parameter.
 */
export function queryCommand(query, params, cursor = null) {
  const given = parseParams(params).filter(([name]) => cursor === null || name !== cursor[0]);
  const all = cursor === null ? given : [...given, cursor];
  return text('FLOW.QUERY', 'FQL1', query.trim(), ...all.flat());
}

/**
 * The query that lists the Flows of `type` in `partition`, in `state` when
 * one is named, and its parameters, as a person would type them.
 */
export function recordsQuery(type, partition, state = null) {
  const filter = state === null ? '' : ' AND state = @state';
  const params = [`p = ${partition}`, `type = ${type}`];
  return {
    q: `FROM runs WHERE partition_key = @p AND type = @type${filter} ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS`,
    p: (state === null ? params : [...params, `state = ${state}`]).join('\n'),
  };
}

/** The keys a table opens with: what tells one record from the next. */
const LEADING = ['id', 'event_id', 'event', 'at', 'type', 'state', 'partition_key', 'updated_at_ms'];

/** A table's columns: the leading keys `records` have, then their others. */
export function columns(records) {
  const names = [];
  for (const record of records) {
    for (const name of Object.keys(record ?? {})) {
      if (!names.includes(name)) {
        names.push(name);
      }
    }
  }
  return [...LEADING.filter((name) => names.includes(name)), ...names.filter((name) => !LEADING.includes(name))];
}

/** The most schedules the node lists at once. */
export const LISTED = 1000;

/**
 * The command that lists the schedules in every state: left to itself the
 * node lists only the active ones.
 */
export function schedulesCommand(operations) {
  return typed(operations, 'FLOW.SCHEDULE.LIST', { state: 'all', count: LISTED });
}

/** The words that name `partition` to a command; none for no partition. */
export const scoped = (partition) => (partition === '' ? [] : ['PARTITION', partition]);

/** The commands that count `watch`: each type, then each of its other states. */
export function countCommands(watch) {
  return watch.flatMap(({ type, partition, states }) => [
    text('FLOW.INFO', type, ...scoped(partition)),
    ...states.map((state) => text('FLOW.STATS', type, 'STATE', state, ...scoped(partition))),
  ]);
}

/** A row of counts for each watched type, from what `countCommands` got. */
export function counts(watch, results) {
  let next = 0;
  return watch.map(({ type, partition, states }) => {
    const info = results[next];
    next += 1;
    const row = { type, partition };
    for (const name of COUNTED) {
      row[name] = info?.ok ? (info.value?.[name] ?? null) : null;
    }
    row.others = states.map((state) => {
      const stats = results[next];
      next += 1;
      return [state, stats?.ok ? (stats.value?.count ?? null) : null];
    });
    row.error = info?.ok ? null : (info?.error?.message ?? 'no answer');
    return row;
  });
}

/**
 * A Flow's history as its events, newest first. Each has the fields the
 * node kept for it and what they changed from the event before.
 */
export function timeline(history) {
  const events = [];
  let before = null;
  for (const entry of history ?? []) {
    const [id, fields] = entry;
    const changed = [];
    if (before !== null) {
      for (const name of Object.keys(fields).sort()) {
        const skipped = name === 'at' || name === 'event' || name === 'updated_at_ms';
        if (!skipped && fields[name] !== before[name]) {
          changed.push([name, before[name] ?? '', fields[name]]);
        }
      }
    }
    events.push({ id, at: Number(fields.at), event: fields.event, changed, fields });
    before = fields;
  }
  return events.reverse();
}

/** The partition to read `record` in: its own, or none for an auto bucket. */
export function flowScope(record) {
  const partition = record?.partition_key;
  return typeof partition === 'string' && !partition.startsWith('__flow_auto__:') ? partition : '';
}

/** The commands that read Flow `id` in `partition`, if one is named. */
export function flowCommands(id, partition) {
  const scope = scoped(partition);
  return [text('FLOW.GET', id, ...scope, 'FULL'), text('FLOW.HISTORY', id, ...scope)];
}

/** The page and its parameters that the address `hash` names. */
export function routeOf(hash) {
  const [path, query = ''] = hash.replace(/^#\/?/, '').split('?');
  const page = PAGES.includes(path) ? path : 'overview';
  const params = {};
  if (page === path) {
    for (const [name, value] of new URLSearchParams(query)) {
      params[name] = value;
    }
  }
  return { page, params };
}

/** The address of `page` with `params`; an empty one is left out. */
export function hrefOf(page, params) {
  const query = new URLSearchParams();
  for (const [name, value] of Object.entries(params)) {
    if (value !== '' && value !== null && value !== undefined) {
      query.set(name, value);
    }
  }
  const text = query.toString();
  return text === '' ? `#/${page}` : `#/${page}?${text}`;
}
