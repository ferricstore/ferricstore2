// The query page (ADR-038): FQL and its parameters in, and what the node
// answered out: records as a table that leads to each Flow, a count, or a
// plan as it came. The query lives in the address, so a page of results
// can be bookmarked and sent to someone else.

import { CommandError } from '../api.mjs';
import { fill, h } from '../dom.mjs';
import { json, label } from '../format.mjs';
import { columns, flowScope, hrefOf, parseParams, queryAnswer, queryCommand, withCursor } from '../model.mjs';
import { failure, raw, table } from './parts.mjs';

/** The shapes of query the node takes, each ready to fill in. */
const EXAMPLES = [
  {
    name: 'Records',
    q: 'FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 50 RETURN RECORDS',
    p: 'p = ',
  },
  { name: 'Count', q: 'FROM runs WHERE partition_key = @p RETURN COUNT', p: 'p = ' },
  { name: 'One Flow', q: 'FROM runs WHERE run_id = @id RETURN RECORD', p: 'id = ' },
  {
    name: 'Events of a Flow',
    q: 'FROM events WHERE run_id = @id ORDER BY event_id DESC LIMIT 100 RETURN RECORDS',
    p: 'id = ',
  },
];

/** Whether the parameters typed in `text` already name all of `needed`. */
function names(text, needed) {
  try {
    const given = parseParams(text).map(([name]) => name);
    return parseParams(needed).every(([name]) => given.includes(name));
  } catch {
    return false;
  }
}

/** What the node said about how well it answered. */
function quality(answer) {
  const said = answer.quality ?? {};
  return Object.keys(said).map((name) => `${label(name)} ${said[name]}`);
}

/** The address a record's id leads to; none for an event. */
function link(row, name) {
  const flow = name === 'id' && typeof row?.id === 'string' && row.event_id === undefined;
  return flow ? hrefOf('flow', { id: row.id, partition: flowScope(row) }) : null;
}

/**
 * Draws the pages of records read so far into `out`. `pages` holds the
 * records, the last answer and how to read the page after it.
 */
function drawRecords(app, out, pages) {
  const { records, last } = pages;
  const problem = h('div', {});
  const next = async (event) => {
    event.target.setAttribute('disabled', '');
    try {
      const following = await pages.read(last.cursor);
      if (following.kind !== 'records') {
        throw new Error('the next page is not records');
      }
      drawRecords(app, out, { ...pages, records: [...records, ...following.records], last: following });
    } catch (error) {
      event.target.removeAttribute('disabled');
      fill(problem, failure(error));
    }
  };
  const count = `${records.length} ${records.length === 1 ? 'record' : 'records'}`;
  fill(
    out,
    h('p', { class: 'muted' }, [count, ...quality(last)].join(' · ')),
    records.length === 0 ? h('p', {}, 'No records match.') : table(columns(records), records, app.now(), link),
    last.more && last.cursor !== null && pages.paged
      ? h('button', { type: 'button', onclick: next }, 'Next page')
      : null,
    problem,
    last.usage === undefined ? null : raw('How it ran', last.usage),
  );
}

/** Runs `q` with the parameters in `p` and draws its answer into `out`. */
async function ask(app, out, q, p) {
  const paged = withCursor(q);
  const read = async (cursor) => {
    const command =
      cursor === null ? queryCommand(q, p) : queryCommand(paged.query, p, [paged.name, cursor]);
    const [result] = await app.client.run([command]);
    if (!result.ok) {
      throw new CommandError(result.error);
    }
    return queryAnswer(result.value);
  };
  try {
    fill(out, h('p', { class: 'muted' }, 'Running…'));
    const answer = await read(null);
    if (answer.kind === 'records') {
      drawRecords(app, out, { records: answer.records, last: answer, read, paged: paged !== null });
    } else if (answer.kind === 'count') {
      fill(
        out,
        h('p', { class: 'answer-count' }, String(answer.count)),
        h('p', { class: 'muted' }, quality(answer).join(' · ')),
        answer.usage === undefined ? null : raw('How it ran', answer.usage),
      );
    } else {
      fill(out, h('pre', {}, json(answer.value, 2)));
    }
  } catch (error) {
    fill(out, failure(error));
  }
}

/** Draws the query page into `root`, and runs the query in `params`. */
export async function query(app, root, params) {
  const asked = typeof params.q === 'string' && params.q.trim() !== '';
  const run = () => app.go('query', { q: q.value, p: p.value });
  const keyed = (event) => {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      run();
    }
  };
  const q = h('textarea', {
    name: 'q',
    rows: 4,
    spellcheck: 'false',
    autocomplete: 'off',
    value: asked ? params.q : EXAMPLES[0].q,
    onkeydown: keyed,
  });
  const p = h('textarea', {
    name: 'p',
    rows: 3,
    spellcheck: 'false',
    autocomplete: 'off',
    value: asked ? (params.p ?? '') : EXAMPLES[0].p,
    onkeydown: keyed,
  });
  const example = (shape) => () => {
    q.value = shape.q;
    if (!names(p.value, shape.p)) {
      p.value = shape.p;
    }
  };
  const submit = (event) => {
    event.preventDefault();
    run();
  };
  const out = h('div', { class: 'answer' });
  fill(
    root,
    h('header', { class: 'title' }, h('h1', {}, 'Query')),
    h(
      'form',
      { class: 'card query', onsubmit: submit },
      h('label', {}, 'FQL', q),
      h('label', {}, 'Parameters, one name = value a line', p),
      h(
        'div',
        { class: 'row' },
        h('button', { type: 'submit' }, 'Run'),
        h('span', { class: 'muted' }, 'Start from:'),
        EXAMPLES.map((shape) => h('button', { type: 'button', class: 'quiet', onclick: example(shape) }, shape.name)),
      ),
    ),
    out,
  );
  if (asked) {
    await ask(app, out, params.q, params.p ?? '');
  }
}
