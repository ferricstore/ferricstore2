// A document small enough to read, for the tests of the console's pages:
// the calls those pages make and nothing else. It builds a tree from
// elements and text and never reads markup, as the pages never write any.

/** A run of text in the tree. */
export class FakeText {
  constructor(text) {
    this.data = String(text);
    this.parentNode = null;
  }

  get textContent() {
    return this.data;
  }
}

/** An element: its tag, attributes, listeners and children. */
export class FakeElement {
  constructor(tag) {
    this.tagName = String(tag).toUpperCase();
    this.childNodes = [];
    this.attributes = new Map();
    this.listeners = new Map();
    this.parentNode = null;
    this.value = '';
    this.focused = false;
  }

  get children() {
    return this.childNodes.filter((node) => node instanceof FakeElement);
  }

  append(...nodes) {
    for (const node of nodes) {
      const child = typeof node === 'string' ? new FakeText(node) : node;
      if (!(child instanceof FakeElement) && !(child instanceof FakeText)) {
        throw new TypeError(`append takes elements and text, not ${typeof node}`);
      }
      child.parentNode?.removeChild(child);
      child.parentNode = this;
      this.childNodes.push(child);
    }
  }

  removeChild(child) {
    this.childNodes = this.childNodes.filter((node) => node !== child);
    child.parentNode = null;
  }

  replaceChildren(...nodes) {
    for (const child of this.childNodes) {
      child.parentNode = null;
    }
    this.childNodes = [];
    this.append(...nodes);
  }

  setAttribute(name, value) {
    this.attributes.set(name, String(value));
  }

  getAttribute(name) {
    return this.attributes.has(name) ? this.attributes.get(name) : null;
  }

  hasAttribute(name) {
    return this.attributes.has(name);
  }

  removeAttribute(name) {
    this.attributes.delete(name);
  }

  toggleAttribute(name, force) {
    const on = force ?? !this.attributes.has(name);
    if (on) {
      this.attributes.set(name, '');
    } else {
      this.attributes.delete(name);
    }
    return on;
  }

  addEventListener(type, listener) {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }

  get textContent() {
    return this.childNodes.map((node) => node.textContent).join('');
  }

  set textContent(text) {
    this.replaceChildren(String(text));
  }

  focus() {
    this.focused = true;
  }

  // What follows is for the tests, not part of a real element.

  /** Tells the listeners of `type` that it happened: the event they got. */
  dispatch(type, fields = {}) {
    const event = {
      type,
      target: this,
      defaultPrevented: false,
      preventDefault() {
        this.defaultPrevented = true;
      },
      ...fields,
    };
    for (const listener of this.listeners.get(type) ?? []) {
      listener(event);
    }
    return event;
  }

  /** Every element under this one that `matches`, in document order. */
  all(matches) {
    const found = [];
    for (const child of this.children) {
      if (matches(child)) {
        found.push(child);
      }
      found.push(...child.all(matches));
    }
    return found;
  }

  /** Every element under this one with `tag`. */
  tags(tag) {
    return this.all((element) => element.tagName === tag.toUpperCase());
  }

  /** Every element under this one whose classes include `name`. */
  classed(name) {
    return this.all((element) => (element.getAttribute('class') ?? '').split(' ').includes(name));
  }

  /** The first element under this one with `tag` whose text is `text`. */
  labelled(tag, text) {
    const found = this.tags(tag).find((element) => element.textContent.trim() === text);
    if (found === undefined) {
      throw new Error(`no <${tag}> reads ${JSON.stringify(text)} in: ${this.textContent}`);
    }
    return found;
  }
}

/** A document that makes elements. */
export class FakeDocument {
  createElement(tag) {
    return new FakeElement(tag);
  }
}

/** Puts a new document where the pages look for one: the document. */
export function install() {
  const document = new FakeDocument();
  globalThis.document = document;
  return document;
}

/** Lets what the page started without waiting run to its end. */
export async function settle() {
  for (let turn = 0; turn < 20; turn += 1) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}
