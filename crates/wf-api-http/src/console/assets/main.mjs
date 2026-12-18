// The console's entry (ADR-038): hands the browser's surroundings to the
// app.

import { start } from './app.mjs';

/** The browser's store, or none where it is switched off. */
function storage() {
  try {
    return window.localStorage;
  } catch {
    return null;
  }
}

start({
  root: document.getElementById('app'),
  location: window.location,
  storage: storage(),
  fetch: (url, options) => window.fetch(url, options),
  now: () => Date.now(),
  onNavigate: (listener) => window.addEventListener('hashchange', listener),
});
