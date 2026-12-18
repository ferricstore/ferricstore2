// What the Flow page can do to its Flow (ADR-038): signal it, cancel it,
// send it back to an event of its history, or copy it from one. Each is
// offered only where the node would take it, and asked about first.

import {
  cancelCommand,
  ended,
  forkCommand,
  forkable,
  isFork,
  restorable,
  retryEvent,
  rewindBlock,
  rewindCommand,
  signalCommand,
} from '../actions.mjs';
import { h } from '../dom.mjs';
import { time } from '../format.mjs';
import { hrefOf, recordsQuery } from '../model.mjs';
import { asking } from './act.mjs';
import { flowLink } from './parts.mjs';

/** The runs a fork's answer links one by one; the rest are in its list. */
const LINKED = 3;
/** What a rewind's reason is kept as. */
const REASON = { name: 'reason', label: 'Reason, kept as the Flow’s error' };

/** `buttons` in a row over the place they ask in; nothing for no buttons. */
function offered(buttons, place) {
  const some = buttons.filter((button) => button !== null);
  return some.length === 0 ? null : h('div', {}, h('div', { class: 'actions' }, some), place);
}

/** When `entry` happened, for a sentence. */
const when = (entry) => (Number.isFinite(entry.at) ? time(entry.at) : entry.id);

function signal(record, scope) {
  return {
    label: 'Signal…',
    title: `Signal ${record.id}`,
    says: [
      'A signal is written to the Flow’s history under the name you give it.',
      `Name a state as well and the Flow moves to it, if it is still ${record.state}; a worker that holds the Flow loses it.`,
    ],
    fields: [
      { name: 'signal', label: 'Signal', required: true },
      { name: 'to', label: 'Move to state', placeholder: 'stay where it is' },
    ],
    confirm: 'Send the signal',
    // A signal is not its own guard, as a cancel or a rewind is: it goes
    // under the question's key, so the node takes it once.
    command: (values, key) => signalCommand(record, scope, values.signal, values.to, key),
    done: (_value, values) =>
      values.to === ''
        ? `${values.signal} was sent to ${record.id}.`
        : `${values.signal} was sent to ${record.id}, which moved to ${values.to}.`,
  };
}

function cancel(record, scope) {
  const held = typeof record.lease_owner === 'string' && record.lease_owner !== '';
  return {
    label: 'Cancel…',
    title: `Cancel ${record.id}`,
    says: [
      'The Flow ends as cancelled and runs no further.',
      held ? `Worker ${record.lease_owner} holds it now: the cancel takes it from that worker.` : null,
    ].filter((line) => line !== null),
    fields: [{ name: 'reason', label: 'Reason' }],
    confirm: 'Cancel the Flow',
    danger: true,
    command: (values) => cancelCommand(record, scope, values.reason),
    done: () => `${record.id} was cancelled.`,
  };
}

function retry(record, scope, entry) {
  const state = entry.fields.state;
  return {
    label: 'Retry…',
    title: `Retry ${record.id}`,
    says: [
      `The Flow goes back to where it last waited: ${entry.event ?? 'an event'}, ${state}, at ${when(entry)}. It has the attempts and the values it had then, and runs again from there.`,
      'The node calls this a rewind. What happened since stays in the history.',
    ],
    fields: [REASON],
    confirm: 'Retry the Flow',
    command: (values) => rewindCommand(record, scope, entry.id, values.reason),
    done: () => `${record.id} went back to ${state} and waits to run again.`,
  };
}

function rewind(record, scope, entry) {
  const state = entry.fields.state;
  return {
    label: 'Rewind to here…',
    title: `Rewind ${record.id} to ${entry.event ?? 'this event'}`,
    says: [
      `The Flow goes back to how it stood at this event: ${state}, with the attempts, the due time and the values it had then.`,
      `What happened since stays in the history. The node does this only while the Flow is still ${record.state}.`,
    ],
    fields: [REASON],
    confirm: 'Rewind the Flow',
    danger: true,
    command: (values) => rewindCommand(record, scope, entry.id, values.reason),
    done: () => `${record.id} went back to ${entry.event ?? 'the event'}: it is ${state} again.`,
  };
}

/** What a fork answered, as words that lead to its runs. */
function copied(record, value) {
  const ids = Array.isArray(value?.ids) ? value.ids : [];
  const partition = typeof value?.partition_key === 'string' ? value.partition_key : '';
  const links = ids.slice(0, LINKED).map((id, index) => [index === 0 ? '' : ', ', flowLink(String(id), partition)]);
  const rest = ids.length > LINKED ? ` and ${ids.length - LINKED} more` : '';
  const list =
    typeof value?.type === 'string'
      ? [' ', h('a', { href: hrefOf('query', recordsQuery(value.type, partition)) }, 'List them')]
      : [];
  return [`${record.id} was copied into ${ids.length} ${ids.length === 1 ? 'run' : 'runs'}: `, links, `${rest}.`, list];
}

function fork(record, scope, entry) {
  return {
    label: 'Fork from here…',
    title: `Fork ${record.id} from ${entry.event ?? 'this event'}`,
    says: [
      `The Flow as it stood at this event, ${entry.fields.state}, is copied into new runs of their own. The Flow itself is not changed.`,
      'The runs live in the group and the arm you name, apart from the Flow’s type: a worker takes them by claiming that group and arm.',
    ],
    fields: [
      { name: 'group', label: 'Group', required: true },
      { name: 'arm', label: 'Arm', required: true },
      { name: 'count', label: 'Runs', value: '1' },
    ],
    confirm: 'Fork the Flow',
    command: (values) => forkCommand(record, scope, entry.id, values.group, values.arm, values.count),
    done: (value) => copied(record, value),
  };
}

/**
 * What can be done to the Flow of `record`, read in `scope`, whose history
 * is `past`, newest first: nothing for a Flow that completed.
 */
export function flowActions(app, record, scope, past) {
  const place = h('div', { class: 'asked' });
  const ask = (spec) => asking(app, place, spec);
  if (typeof record.state !== 'string' || typeof record.id !== 'string') {
    return null;
  }
  if (!ended(record.state)) {
    return offered([ask(signal(record, scope)), ask(cancel(record, scope))], place);
  }
  const back = record.state === 'completed' || rewindBlock(record) !== null ? undefined : retryEvent(past);
  return offered([back === undefined ? null : ask(retry(record, scope, back))], place);
}

/**
 * What can be done from `entry` of the history of the Flow of `record`.
 * `newest` says the entry is where the Flow is now: nowhere to go back to.
 */
export function eventActions(app, record, scope, entry, newest) {
  const place = h('div', { class: 'asked' });
  const ask = (spec) => asking(app, place, spec);
  if (typeof record.state !== 'string' || typeof record.id !== 'string') {
    return null;
  }
  const rewinds = !newest && restorable(entry) && rewindBlock(record) === null;
  const forks = forkable(entry) && !isFork(record);
  return offered(
    [rewinds ? ask(rewind(record, scope, entry)) : null, forks ? ask(fork(record, scope, entry)) : null],
    place,
  );
}

/** Why the Flow of `record` offers no rewind, said once over its history. */
export function rewindNote(record) {
  const block = rewindBlock(record);
  return block === null ? null : h('p', { class: 'muted' }, block);
}
