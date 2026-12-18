// The console's elements (ADR-038), built from text and names. Nothing
// here reads markup, so a value the node sent is only ever shown as text;
// a link leads only to another page of the console; and no element loads
// anything or carries script or style of its own.

/** Attributes the console has no use for and never sets. */
const UNSET = ['style', 'src', 'srcdoc', 'action', 'formaction'];

/** `children` as what an element takes: elements, and text for the rest. */
function nodes(children) {
  return children
    .flat(Infinity)
    .filter((child) => child !== null && child !== undefined && child !== false)
    .map((child) => (typeof child === 'object' ? child : String(child)));
}

/** Sets attribute `name` of `element` from `value`. */
function set(element, name, value) {
  if (UNSET.includes(name)) {
    throw new Error(`${name} is not set by the console`);
  }
  if (name.startsWith('on')) {
    if (typeof value !== 'function') {
      throw new Error(`${name} takes a function`);
    }
    element.addEventListener(name.slice(2), value);
  } else if (name === 'value') {
    element.value = String(value);
  } else if (value === true) {
    element.setAttribute(name, '');
  } else if (value !== false && value !== null && value !== undefined) {
    if (name === 'href' && !String(value).startsWith('#')) {
      throw new Error('a link stays in the console');
    }
    element.setAttribute(name, String(value));
  }
}

/**
 * An element `tag` with `attrs` and `children`. An attribute named `on...`
 * is a listener and takes a function; `value` is what a control holds;
 * `true` is an attribute with no value, and `false`, `null` and
 * `undefined` leave it out. A child is an element or text; lists of them
 * flatten.
 */
export function h(tag, attrs = {}, ...children) {
  const element = document.createElement(tag);
  for (const [name, value] of Object.entries(attrs)) {
    set(element, name, value);
  }
  element.append(...nodes(children));
  return element;
}

/** `element`, holding `children` in place of what it held. */
export function fill(element, ...children) {
  element.replaceChildren(...nodes(children));
  return element;
}
