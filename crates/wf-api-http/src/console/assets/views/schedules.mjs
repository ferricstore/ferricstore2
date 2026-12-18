// The schedules page (ADR-038): every schedule as a row, and the one the
// address names in full. A schedule that runs can be paused from its row,
// and a paused one resumed.

import { scheduleCommand } from '../actions.mjs';
import { CommandError } from '../api.mjs';
import { fill, h } from '../dom.mjs';
import { span } from '../format.mjs';
import { LISTED, hrefOf, schedulesCommand } from '../model.mjs';
import { asking } from './act.mjs';
import { actsHead, badge, cut, failure, fields, shown } from './parts.mjs';

/** How often `schedule` runs, in words. */
function repeats(schedule) {
  if (typeof schedule.every_ms === 'number') {
    return `every ${span(schedule.every_ms)}`;
  }
  if (typeof schedule.cron === 'string' && schedule.cron !== '') {
    return typeof schedule.timezone === 'string' ? `${schedule.cron} ${schedule.timezone}` : schedule.cron;
  }
  return 'once';
}

/** The Flow `schedule` starts, in words. */
function starts(schedule) {
  const target = schedule.target ?? {};
  const named = typeof target.id === 'string' ? ` ${target.id}` : '';
  const where = typeof target.partition_key === 'string' ? ` in ${target.partition_key}` : '';
  return `${target.type ?? '—'}${named}${where}`;
}

/** The question that pauses `schedule`, or resumes it. */
function switching(app, schedule, pause) {
  return {
    label: pause ? 'Pause…' : 'Resume…',
    title: `${pause ? 'Pause' : 'Resume'} ${schedule.id}`,
    says: pause
      ? 'The schedule starts no more Flows until it is resumed. The Flows it has started are not touched.'
      : 'The schedule starts Flows again from its next run. If that time passed while it was paused, a run starts right away.',
    confirm: pause ? 'Pause the schedule' : 'Resume the schedule',
    command: () => scheduleCommand(app.operations, pause, schedule.id),
    done: () => (pause ? `Schedule ${schedule.id} is paused.` : `Schedule ${schedule.id} runs again.`),
  };
}

/** What can be done to `schedule`, asked about in `place`: nothing once it ended. */
function switched(app, schedule, place) {
  if (typeof schedule.id !== 'string' || (schedule.state !== 'active' && schedule.state !== 'paused')) {
    return null;
  }
  return asking(app, place, switching(app, schedule, schedule.state === 'active'));
}

/** The list as a table; what can be done to a row is asked about in `place`. */
function listed(app, all, now, place) {
  const heads = ['Schedule', 'State', 'Kind', 'Next run', 'Repeats', 'Fired', 'Last fired', 'Starts'];
  return h(
    'div',
    { class: 'scroll' },
    h(
      'table',
      {},
      h(
        'thead',
        {},
        h(
          'tr',
          {},
          heads.map((head) => h('th', head === 'Fired' ? { scope: 'col', class: 'number' } : { scope: 'col' }, head)),
          actsHead(),
        ),
      ),
      h(
        'tbody',
        {},
        all.map((schedule) =>
          h(
            'tr',
            {},
            h('td', {}, h('a', { href: hrefOf('schedules', { id: schedule.id }) }, String(schedule.id))),
            h('td', {}, typeof schedule.state === 'string' ? badge(schedule.state) : '—'),
            h('td', {}, String(schedule.kind ?? '—')),
            h('td', {}, shown('next_run_at_ms', schedule.next_run_at_ms, now)),
            h('td', {}, repeats(schedule)),
            h('td', { class: 'number' }, String(schedule.fire_count ?? '—')),
            h('td', {}, shown('last_fire_at_ms', schedule.last_fire_at_ms, now)),
            h('td', {}, starts(schedule)),
            h('td', { class: 'acts' }, switched(app, schedule, place)),
          ),
        ),
      ),
    ),
  );
}

/** The schedule named `id` in full, or that the list has none by that name. */
function opened(all, id, now) {
  const schedule = all.find((entry) => entry?.id === id);
  if (schedule === undefined) {
    return h('section', { class: 'card' }, h('p', {}, `No schedule ${id} is in the list.`));
  }
  return h(
    'section',
    { class: 'card' },
    h('h2', {}, String(schedule.id), ' ', typeof schedule.state === 'string' ? badge(schedule.state) : null),
    fields(schedule, now),
  );
}

/** Draws the schedules page into `root`. */
export async function schedules(app, root, params) {
  const title = h(
    'header',
    { class: 'title' },
    h('h1', {}, 'Schedules'),
    h('button', { type: 'button', onclick: () => app.redraw() }, 'Refresh'),
  );
  fill(root, title, h('p', { class: 'muted' }, 'Loading…'));
  const [result] = await app.client.run([schedulesCommand(app.operations)]);
  if (!result.ok) {
    fill(root, title, failure(new CommandError(result.error)));
    return;
  }
  const all = (Array.isArray(result.value) ? result.value : []).filter((entry) => entry !== null && typeof entry === 'object');
  if (all.length === 0) {
    fill(root, title, h('p', { class: 'muted' }, 'No schedules.'));
    return;
  }
  const now = app.now();
  const open = typeof params.id === 'string' && params.id !== '' ? opened(all, params.id, now) : null;
  const whole = all.length < LISTED ? null : cut(LISTED, 'schedules');
  const place = h('div', { class: 'asked' });
  fill(root, title, h('section', { class: 'card' }, listed(app, all, now, place), place, whole), open);
}
