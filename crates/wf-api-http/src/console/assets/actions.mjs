// What the console can change (ADR-038): each action is one command, made
// from what a page read. A command names the state, the fence or the lease
// the page saw, so one made from a page that is out of date is refused by
// the node. Nothing here touches the page: each function takes values and
// gives values.

import { text, typed } from './api.mjs';
import { decode } from './codec.mjs';
import { json } from './format.mjs';
import { scoped } from './model.mjs';

/** The states a Flow ends in. */
const ENDED = ['completed', 'failed', 'cancelled'];
/** The most runs one fork makes. */
const MOST_RUNS = 100;

/** Whether a Flow in `state` has ended. */
export function ended(state) {
  return ENDED.includes(state);
}

/** Whether `value` holds nothing: a field the node left empty. */
const none = (value) => value === null || value === undefined || value === '';

/** A word and its value when there is one to say. */
const said = (word, value) => (none(value) ? [] : [word, value]);

/**
 * The command that cancels the Flow of `record`, read in `partition`. It
 * names the Flow's fence and, for a Flow a worker holds, that worker's
 * lease, as the node asks of whoever cancels.
 */
export function cancelCommand(record, partition, reason) {
  return text(
    'FLOW.CANCEL',
    record.id,
    'FENCING',
    record.fencing_token ?? 0,
    ...said('LEASE_TOKEN', record.lease_token),
    ...said('REASON', reason),
    ...scoped(partition),
  );
}

/**
 * The command that signals the Flow of `record`. With a state `to`, the
 * Flow moves there, and only from the state the page saw. Under a `key`
 * the node takes the same signal sent twice as one.
 */
export function signalCommand(record, partition, signal, to, key = '') {
  const move = none(to) ? [] : ['IF_STATE', record.state, 'TRANSITION_TO', to];
  return text('FLOW.SIGNAL', record.id, 'SIGNAL', signal, ...move, ...said('IDEMPOTENCY', key), ...scoped(partition));
}

/**
 * The command that puts the Flow of `record` back as history event `event`
 * recorded it, while the Flow is in the state the page saw.
 */
export function rewindCommand(record, partition, event, reason) {
  return text(
    'FLOW.REWIND',
    record.id,
    'TO_EVENT',
    event,
    'EXPECT_STATE',
    record.state,
    ...said('REASON', reason),
    ...scoped(partition),
  );
}

/**
 * The command that copies the Flow of `record`, as history event `event`
 * recorded it, into `count` runs of `arm` in `group`. `count` is what a
 * person typed: nothing is one run.
 */
export function forkCommand(record, partition, event, group, arm, count) {
  const runs = /^[0-9]{1,3}$/.test(count) ? Number(count) : count === '' ? 1 : 0;
  if (runs < 1 || runs > MOST_RUNS) {
    throw new Error(`Runs is a whole number from 1 to ${MOST_RUNS}.`);
  }
  const many = runs === 1 ? [] : ['COUNT', runs];
  return text('FLOW.FORK', record.id, 'TO_EVENT', event, 'GROUP', group, 'ARM', arm, ...many, ...scoped(partition));
}

/**
 * The command that decides approval `id`, approved or rejected, under the
 * name of `user`.
 */
export function decideCommand(operations, approve, id, user, reason) {
  const name = approve ? 'FLOW.APPROVAL.APPROVE' : 'FLOW.APPROVAL.REJECT';
  return typed(operations, name, { id, approver: user, reason: none(reason) ? undefined : reason });
}

/** The command that pauses schedule `id`, or resumes it. */
export function scheduleCommand(operations, pause, id) {
  return typed(operations, pause ? 'FLOW.SCHEDULE.PAUSE' : 'FLOW.SCHEDULE.RESUME', { id });
}

/**
 * Whether a Flow can go back to history event `event`: it recorded a
 * state, and not a claim's, which only a worker enters.
 */
export function restorable(event) {
  const state = event?.fields?.state;
  return typeof state === 'string' && state !== '' && state !== 'running';
}

/**
 * Whether history event `event` can be copied into new runs: one a Flow
 * can go back to, at which it had not ended.
 */
export function forkable(event) {
  return restorable(event) && !ended(event.fields.state);
}

/**
 * The event a retry goes back to: the newest of `events`, newest first, at
 * which the Flow waited. `undefined` for a Flow that never did.
 */
export function retryEvent(events) {
  return events.find(forkable);
}

/** Why the Flow of `record` cannot be rewound; `null` when it can. */
export function rewindBlock(record) {
  if (!none(record.lease_token)) {
    return 'A worker holds this Flow, so it cannot be rewound until the worker lets it go.';
  }
  if (!none(record.parent_flow_id) || Object.keys(record.child_groups ?? {}).length > 0) {
    return 'A Flow with a parent or children cannot be rewound.';
  }
  return null;
}

/** Whether `record` is a run a fork made: those are not forked again. */
export function isFork(record) {
  return typeof record.type === 'string' && record.type.includes('#fork:');
}

/** One word of a text command as a person would type it. */
function word(arg) {
  if (typeof arg !== 'string') {
    return json(decode(arg));
  }
  return /^[^\s"']+$/.test(arg) ? arg : JSON.stringify(arg);
}

/** `command` written down: a text command's words, a typed one's options. */
export function written(command) {
  if (Array.isArray(command)) {
    return command.map(word).join(' ');
  }
  return `${command.command} ${json(decode(command.payload))}`;
}
