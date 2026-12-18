// The console as a whole (ADR-038): who is signed in, which page the
// address names, and the node's state beside them. `start` is handed the
// browser's surroundings, so the same code runs against a page or a test.

import { ApiError, createClient } from './api.mjs';
import { fill, h } from './dom.mjs';
import { hrefOf, routeOf } from './model.mjs';
import { flow } from './views/flow.mjs';
import { governance } from './views/governance.mjs';
import { overview } from './views/overview.mjs';
import { failure } from './views/parts.mjs';
import { query } from './views/query.mjs';
import { schedules } from './views/schedules.mjs';

/** The pages, in the order the bar lists them. */
const PAGES = [
  ['overview', 'Overview', overview],
  ['query', 'Query', query],
  ['flow', 'Flow', flow],
  ['schedules', 'Schedules', schedules],
  ['governance', 'Governance', governance],
];

/** The opcodes of the typed commands, from the file the node serves. */
async function loadOperations(fetch) {
  const failed = new ApiError(0, 'console_files', 'The console could not load its list of commands.');
  try {
    const response = await fetch('/console/operations.json', {
      method: 'GET',
      credentials: 'omit',
      redirect: 'error',
      referrerPolicy: 'no-referrer',
    });
    if (response.status !== 200) {
      throw failed;
    }
    return JSON.parse(await response.text());
  } catch {
    throw failed;
  }
}

/** The node's state as two chips. */
function chips(state) {
  const chip = (text, tone) => h('span', { class: `status chip tone-${tone}` }, text);
  const ready =
    state.ready === null ? chip('unreachable', 'bad') : state.ready ? chip('ready', 'good') : chip('not ready', 'bad');
  if (state.leader === null) {
    return [ready];
  }
  return [ready, state.leader ? chip('leader', 'plain') : chip('follower', 'plain')];
}

/**
 * Starts the console in `env`: `root` to draw in, the `location` whose
 * hash names the page, a `storage` for the watch list, `fetch`, `now`,
 * and `onNavigate` to hear the address change.
 */
export function start(env) {
  const operations = loadOperations(env.fetch);
  // A list that failed to load is told when someone signs in, not before.
  operations.catch(() => {});
  const main = h('main', {});
  const user = h('span', { class: 'user' });
  const state = h('span', { class: 'node' });
  const links = PAGES.map(([page, title]) => [page, h('a', { href: hrefOf(page, {}) }, title)]);
  let checked = 0;

  const client = createClient({
    fetch: env.fetch,
    onSignedOut: () => signedOut('The node no longer takes these credentials. Sign in again.'),
  });
  const app = {
    client,
    operations: {},
    storage: env.storage,
    now: env.now,
    go(page, params) {
      const href = hrefOf(page, params);
      if (env.location.hash === href) {
        draw();
      } else {
        env.location.hash = href;
      }
    },
    // A page that changed something is drawn again under what it did.
    redraw: (said = null) => draw(said),
  };

  /** Asks the node's probes and shows what they say. */
  async function check() {
    checked += 1;
    const asked = checked;
    const said = await client.status();
    if (asked === checked) {
      fill(state, chips(said));
    }
  }

  /**
   * Draws the page the address names, under `said` when there is something
   * to say: once, for the next drawing says nothing.
   */
  async function draw(said = null) {
    if (client.user() === null) {
      return;
    }
    const { page, params } = routeOf(env.location.hash);
    for (const [name, link] of links) {
      link.toggleAttribute('aria-current', false);
      if (name === page) {
        link.setAttribute('aria-current', 'page');
      }
    }
    // Each drawing has a place of its own: one that finishes late writes
    // where nobody looks.
    const place = h('section', { class: 'page' });
    fill(main, said === null ? null : h('p', { class: 'done', role: 'status' }, said), place);
    check();
    const [, , view] = PAGES.find(([name]) => name === page);
    try {
      await view(app, place, params);
    } catch (error) {
      if (client.user() !== null) {
        fill(place, failure(error));
      }
    }
  }

  /** Shows the pages to the user who signed in. */
  function signedIn() {
    fill(user, client.user());
    fill(
      env.root,
      h(
        'header',
        { class: 'bar' },
        h('a', { class: 'brand', href: hrefOf('overview', {}) }, 'FerricStore', h('span', {}, 'console')),
        h('nav', { 'aria-label': 'Pages' }, links.map(([, link]) => link)),
        h(
          'div',
          { class: 'session' },
          state,
          user,
          h('button', { type: 'button', class: 'quiet', onclick: signOut }, 'Sign out'),
        ),
      ),
      main,
    );
    draw();
  }

  /** Shows the sign-in form, with `why` when the node ended the session. */
  function signedOut(why) {
    // Nothing a page showed outlasts the session.
    fill(main);
    fill(state);
    const name = h('input', { name: 'user', value: 'default', required: true, autocomplete: 'username' });
    const password = h('input', { name: 'password', type: 'password', autocomplete: 'current-password' });
    const problem = h('div', {}, why === null ? null : h('p', { class: 'notice', role: 'status' }, why));
    const submit = async (event) => {
      event.preventDefault();
      try {
        app.operations = await operations;
        await client.signIn(name.value, password.value);
      } catch (error) {
        fill(problem, failure(error));
        return;
      }
      signedIn();
    };
    fill(
      env.root,
      h(
        'main',
        { class: 'signin' },
        h(
          'form',
          { class: 'card', onsubmit: submit },
          h('h1', {}, 'FerricStore console'),
          h('label', {}, 'User', name),
          h('label', {}, 'Password', password),
          h('button', { type: 'submit' }, 'Sign in'),
          problem,
          h(
            'p',
            { class: 'muted' },
            'The password is kept in this page only and is gone when the page is closed or loaded again.',
          ),
        ),
      ),
    );
    name.focus();
  }

  function signOut() {
    client.signOut();
    signedOut(null);
  }

  env.onNavigate(() => draw());
  signedOut(null);
}
