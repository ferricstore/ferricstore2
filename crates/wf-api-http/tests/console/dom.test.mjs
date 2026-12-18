// How the console builds its elements: from text and names, never markup.
import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { fill, h } from '../../src/console/assets/dom.mjs';
import { install } from './fake-dom.mjs';

beforeEach(() => {
  install();
});

test('an element has its attributes and its children, text as text', () => {
  const link = h('a', { href: '#/flow?id=o-1', class: 'id', title: 'open' }, 'o-1');
  assert.equal(link.tagName, 'A');
  assert.equal(link.getAttribute('href'), '#/flow?id=o-1');
  assert.equal(link.getAttribute('class'), 'id');
  assert.equal(link.textContent, 'o-1');
  // Markup in a value is text like any other.
  const cell = h('td', {}, '<img src=x onerror=alert(1)>');
  assert.equal(cell.children.length, 0);
  assert.equal(cell.textContent, '<img src=x onerror=alert(1)>');
  // Children nest, lists flatten, numbers are text, and nothing is nothing.
  const row = h('tr', {}, [h('td', {}, 1), [h('td', {}, 'two')]], null, undefined, false, h('td', {}));
  assert.deepEqual(
    row.children.map((child) => child.textContent),
    ['1', 'two', ''],
  );
});

test('an attribute is left out, bare, or its text', () => {
  const input = h('input', { type: 'text', required: true, disabled: false, title: null, name: undefined, size: 20 });
  assert.equal(input.getAttribute('type'), 'text');
  assert.equal(input.getAttribute('required'), '');
  assert.equal(input.getAttribute('size'), '20');
  for (const absent of ['disabled', 'title', 'name']) {
    assert.equal(input.hasAttribute(absent), false, absent);
  }
  // A control's value is what it holds, not an attribute.
  const field = h('textarea', { value: 'FROM runs' });
  assert.equal(field.value, 'FROM runs');
  assert.equal(field.hasAttribute('value'), false);
});

test('a listener is a function, heard when its event happens', () => {
  const heard = [];
  const button = h('button', { type: 'button', onclick: (event) => heard.push(event.type) }, 'Run');
  assert.equal(button.hasAttribute('onclick'), false);
  button.dispatch('click');
  assert.deepEqual(heard, ['click']);
  // Script as text is never a listener.
  assert.throws(() => h('button', { onclick: 'alert(1)' }), /onclick takes a function/);
});

test('a link stays in the console and nothing loads from elsewhere', () => {
  for (const href of ['https://example.com/', '//example.com', 'javascript:alert(1)', '/v1/commands', '']) {
    assert.throws(() => h('a', { href }, 'x'), /a link stays in the console/, href);
  }
  for (const name of ['style', 'src', 'srcdoc', 'action', 'formaction']) {
    assert.throws(() => h('div', { [name]: 'x' }), /is not set by the console/, name);
  }
});

test('an element is filled with new children in place of the old', () => {
  const list = h('ul', {}, h('li', {}, 'old'));
  const same = fill(list, h('li', {}, 'a'), [h('li', {}, 'b')], null, 'c');
  assert.equal(same, list);
  assert.deepEqual(
    list.childNodes.map((node) => node.textContent),
    ['a', 'b', 'c'],
  );
  assert.equal(fill(list).childNodes.length, 0);
});
