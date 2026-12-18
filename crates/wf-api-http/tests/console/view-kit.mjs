// What the tests of the console's pages share: a node that answers by
// script, and the things a page is handed.

import { CommandError } from '../../src/console/assets/api.mjs';
import { h } from '../../src/console/assets/dom.mjs';

/** The moment the pages are drawn at: 2026-12-18 09:18:00 UTC. */
export const NOW = 1797585480000;

/** The opcodes the pages' typed commands go by. */
export const OPERATIONS = {
  'FLOW.SCHEDULE.LIST': 553,
  'FLOW.SCHEDULE.PAUSE': 555,
  'FLOW.SCHEDULE.RESUME': 556,
  'FLOW.APPROVAL.APPROVE': 583,
  'FLOW.APPROVAL.REJECT': 584,
  'FLOW.GOVERNANCE.OVERVIEW': 596,
};

export const map = (entries) => Object.assign(Object.create(null), entries);
export const ok = (value) => ({ ok: true, value });
export const refused = (message, code = 'error') => ({ ok: false, error: map({ code, message }) });

/**
 * A client whose `run` answers each batch from `answers` in turn, an
 * error among them thrown, and keeps the batches it was given.
 */
export function scripted(...answers) {
  const batches = [];
  return {
    batches,
    user: () => 'default',
    async run(commands) {
      batches.push(commands);
      if (answers.length === 0) {
        throw new Error(`no answer was scripted for ${JSON.stringify(commands)}`);
      }
      const next = answers.shift();
      if (next instanceof Error) {
        throw next;
      }
      return next;
    },
    async one(command) {
      const [only] = await this.run([command]);
      if (!only.ok) {
        throw new CommandError(only.error);
      }
      return only.value;
    },
  };
}

/**
 * What a page is handed: the client, the opcodes, a store holding `kept`,
 * the time, and a record of where it asked to go and what it asked to be
 * drawn again with.
 */
export function kit(client, kept = {}) {
  const store = new Map(Object.entries(kept));
  const went = [];
  const app = {
    client,
    operations: OPERATIONS,
    storage: {
      getItem: (name) => (store.has(name) ? store.get(name) : null),
      setItem: (name, value) => store.set(name, String(value)),
    },
    now: () => NOW,
    go: (page, params) => went.push([page, params]),
    redraw: (said = null) => went.push(said === null ? ['redraw'] : ['redraw', said]),
  };
  return { app, store, went, root: h('section') };
}

/** The typed command `name` with `options`, as the pages send it. */
export const sent = (name, options = {}) => ({
  command: name,
  opcode: OPERATIONS[name],
  payload: { $ferricstore_map: Object.entries(options) },
});

/** The typed command `name` with no options. */
export const bare = (name) => sent(name);

/** The schedules in every state, as many as the node lists at once. */
export const SCHEDULES = sent('FLOW.SCHEDULE.LIST', { state: 'all', count: 1000 });

/** What a page asked to be said, as the words a person reads. */
export const told = (said) => h('p', {}, said).textContent;
