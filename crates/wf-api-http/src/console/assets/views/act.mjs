// How the console changes anything (ADR-038): a button that asks first.
// Pressing it opens a question that says what will happen and shows the
// command as it will be sent; nothing goes to the node before the answer
// is yes, and only that one command goes then.

import { ApiError, CommandError } from '../api.mjs';
import { written } from '../actions.mjs';
import { fill, h } from '../dom.mjs';
import { hex } from '../format.mjs';
import { failure } from './parts.mjs';

/** A key no other question has: sixteen random bytes. */
function fresh() {
  return hex(crypto.getRandomValues(new Uint8Array(16)));
}

/**
 * The words by which the node refuses a command made from an old reading:
 * a fence, a lease or a state that is no longer the one the page saw.
 */
const OUTDATED = /stale|mismatch|wrong state|is terminal|terminal status|has expired|leased flow|is not active|is not paused/i;

/** The node's refusals of a whole request, as a server error, that ran nothing. */
const NOT_RUN = ['authentication_unavailable', 'server_overloaded'];

/**
 * Whether a change that failed may have been made all the same. No answer
 * came, or one that does not say: a server error that is not one of the
 * node's refusals (its own failure to answer, or that of something in
 * between), an answer that cannot be read, or the node's word that it
 * could not see the command through.
 */
function unsure(error) {
  if (error instanceof ApiError) {
    const failed = error.status >= 500 && !NOT_RUN.includes(error.code);
    return failed || error.code === 'unreachable' || error.code === 'malformed_answer';
  }
  return error instanceof CommandError && /flow store unavailable/i.test(error.message);
}

/** What to add to a failure, by what kind it is. */
function after(error) {
  if (unsure(error)) {
    return h('p', {}, 'The change may have been made: read the page again to see.');
  }
  if (error instanceof CommandError && OUTDATED.test(error.message)) {
    return h('p', { class: 'muted' }, 'This page may be out of date: read it again before trying once more.');
  }
  return null;
}

/**
 * The button that asks `spec` in `place` and, on a yes, runs its command.
 *
 * `spec` holds the button's `label`; the question's `title` and what it
 * `says` will happen; its `fields`, each a `name`, a `label` and optionally
 * a `value` to open with, a `placeholder` and `required`; the words of the
 * `confirm` button, which wears `danger` for a change that is not taken
 * back; `command(values, key)`, the command for what was typed, which may
 * throw to say why there is none; and `done(value, values)`, what to say
 * when the node has run it.
 *
 * `key` is the question's own for what is typed: a second yes to the same
 * answer carries the same key, so a command that takes one (a signal) is
 * not run twice when the first yes was run and its answer lost.
 */
export function asking(app, place, spec) {
  const opener = h('button', { type: 'button', class: 'quiet', onclick: open }, spec.label);

  function open() {
    const sends = h('code', { class: 'command' });
    const problem = h('div', {});
    const confirm = h('button', { type: 'submit', class: spec.danger === true ? 'danger' : null }, spec.confirm);
    const inputs = (spec.fields ?? []).map((field) => [
      field,
      h('input', {
        name: field.name,
        value: field.value ?? '',
        placeholder: field.placeholder,
        required: field.required === true,
        autocomplete: 'off',
        oninput: preview,
      }),
    ]);
    let sending = false;
    let keyed = { answer: null, key: '' };

    /** What was typed, by field. */
    const typed = () => Object.fromEntries(inputs.map(([field, input]) => [field.name, input.value.trim()]));

    /** The command for `values`, under the key of that answer. */
    function commandFor(values) {
      const answer = JSON.stringify(values);
      if (keyed.answer !== answer) {
        keyed = { answer, key: fresh() };
      }
      return spec.command(values, keyed.key);
    }

    /** Shows the command for what is typed so far, or why there is none. */
    function preview() {
      try {
        fill(sends, written(commandFor(typed())));
      } catch (error) {
        fill(sends, error instanceof Error ? error.message : String(error));
      }
    }

    function close() {
      if (!sending) {
        fill(place);
        opener.focus();
      }
    }

    async function submit(event) {
      event.preventDefault();
      if (sending) {
        return;
      }
      const values = typed();
      const missing = inputs.find(([field]) => field.required === true && values[field.name] === '');
      let command;
      try {
        if (missing !== undefined) {
          throw new Error(`${missing[0].label} is needed.`);
        }
        command = commandFor(values);
      } catch (error) {
        fill(problem, failure(error));
        return;
      }
      sending = true;
      confirm.toggleAttribute('disabled', true);
      fill(problem);
      let value;
      try {
        value = await app.client.one(command);
      } catch (error) {
        sending = false;
        confirm.toggleAttribute('disabled', false);
        // A user the node signed out is shown the sign-in form instead.
        if (app.client.user() !== null) {
          fill(problem, failure(error), after(error));
        }
        return;
      }
      sending = false;
      fill(place);
      app.redraw(spec.done(value, values));
    }

    fill(
      place,
      h(
        'form',
        {
          class: 'ask',
          onsubmit: submit,
          onkeydown: (event) => {
            if (event.key === 'Escape') {
              close();
            }
          },
        },
        h('h3', {}, spec.title),
        [spec.says].flat().map((line) => h('p', {}, line)),
        inputs.map(([field, input]) => h('label', {}, field.label, input)),
        h('p', { class: 'sends' }, 'Sends ', sends),
        h(
          'div',
          { class: 'row' },
          confirm,
          h('button', { type: 'button', class: 'quiet', onclick: close }, 'Never mind'),
        ),
        problem,
      ),
    );
    preview();
    (inputs[0]?.[1] ?? confirm).focus();
  }

  return opener;
}
