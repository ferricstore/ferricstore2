// How the console writes values (ADR-038): times, spans, sizes, and a
// record's cells by what their keys say they hold.

const DASH = '—';
const ELLIPSIS = '…';
// A cell shows this much text and this many bytes; the rest is in its title.
const SHOWN_CHARS = 200;
const SHOWN_BYTES = 32;
// Milliseconds past which a number named `..._ms` is a moment, not a span:
// 1973 in milliseconds since 1970.
const MOMENT = 1e11;

const two = (number) => String(number).padStart(2, '0');

/** `value` as a number when it is one, a big integer or digits. */
function numeric(value) {
  if (typeof value === 'number') {
    return value;
  }
  if (typeof value === 'bigint' || (typeof value === 'string' && /^-?[0-9]+$/.test(value))) {
    return Number(value);
  }
  return null;
}

/** Milliseconds since 1970 as a UTC time; anything else as it is. */
export function time(value) {
  const ms = numeric(value);
  const date = ms === null ? null : new Date(ms);
  if (date === null || Number.isNaN(date.getTime())) {
    return String(value);
  }
  const day = `${date.getUTCFullYear()}-${two(date.getUTCMonth() + 1)}-${two(date.getUTCDate())}`;
  const clock = `${two(date.getUTCHours())}:${two(date.getUTCMinutes())}:${two(date.getUTCSeconds())}`;
  return `${day} ${clock}.${String(date.getUTCMilliseconds()).padStart(3, '0')}Z`;
}

/** Milliseconds as a span in its two largest units. */
export function span(ms) {
  if (ms < 0) {
    return `-${span(-ms)}`;
  }
  if (ms < 1000) {
    return `${ms} ms`;
  }
  if (ms < 60_000) {
    return `${Number((ms / 1000).toFixed(1))} s`;
  }
  const units = [
    ['d', 86_400_000],
    ['h', 3_600_000],
    ['min', 60_000],
    ['s', 1000],
  ];
  const first = units.findIndex(([, length]) => ms >= length);
  const [name, length] = units[first];
  const whole = Math.floor(ms / length);
  const next = units[first + 1];
  const rest = next === undefined ? 0 : Math.floor((ms - whole * length) / next[1]);
  return rest === 0 ? `${whole} ${name}` : `${whole} ${name} ${rest} ${next[0]}`;
}

/** How long before `now` the moment `ms` was, or how far after it. */
export function ago(ms, now) {
  const distance = now - ms;
  if (Math.abs(distance) < 1000) {
    return 'now';
  }
  return distance > 0 ? `${span(distance)} ago` : `in ${span(-distance)}`;
}

/** A count of bytes in binary units. */
export function size(bytes) {
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${Number(value.toFixed(1))} ${units[unit]}`;
}

/** `bytes` as hex digits. */
export function hex(bytes) {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
}

/**
 * `value` as JSON a person can read: a big integer as its digits, bytes
 * as `{"bytes": "<hex>"}`. `indent` spaces a level when given.
 */
export function json(value, indent = 0, depth = 0) {
  if (typeof value === 'bigint') {
    return String(value);
  }
  if (value instanceof Uint8Array) {
    return json({ bytes: hex(value) }, indent, depth);
  }
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value) ?? 'null';
  }
  const list = Array.isArray(value);
  const parts = list
    ? value.map((item) => json(item, indent, depth + 1))
    : Object.keys(value).map(
        (name) => `${JSON.stringify(name)}:${indent > 0 ? ' ' : ''}${json(value[name], indent, depth + 1)}`,
      );
  const [open, close] = list ? '[]' : '{}';
  if (parts.length === 0 || indent === 0) {
    return `${open}${parts.join(',')}${close}`;
  }
  const inner = ' '.repeat(indent * (depth + 1));
  return `${open}\n${inner}${parts.join(`,\n${inner}`)}\n${' '.repeat(indent * depth)}${close}`;
}

/** The name of a field as a person reads it: `next_run_at_ms` is "next run at". */
export function label(name) {
  return name.replace(/_ms$/, '').replaceAll('_', ' ');
}

/** `text`, cut where a cell shows it and whole in its title. */
function shown(text, kind) {
  if (text.length <= SHOWN_CHARS) {
    return { text, kind };
  }
  return { text: `${text.slice(0, SHOWN_CHARS)}${ELLIPSIS}`, kind, title: text };
}

/** A number under a key that names milliseconds: a moment or a span. */
function milliseconds(name, ms, now) {
  if (ms >= MOMENT) {
    return { text: time(ms), kind: 'time', title: ago(ms, now) };
  }
  if (ms === 0 && /(_at_ms|deadline_ms|until_ms)$/.test(name)) {
    return { text: DASH, kind: 'empty' };
  }
  return { text: span(ms), kind: 'span', title: `${ms} ms` };
}

/**
 * How the value under `name` is shown at the moment `now`: its text, its
 * kind, and a title when there is more to say.
 */
export function cell(name, value, now) {
  if (value === null || value === undefined || value === '') {
    return { text: DASH, kind: 'empty' };
  }
  if (value instanceof Uint8Array) {
    const cut = value.length > SHOWN_BYTES ? ELLIPSIS : '';
    return { text: `${value.length} bytes: ${hex(value.subarray(0, SHOWN_BYTES))}${cut}`, kind: 'bytes' };
  }
  if (typeof value === 'object') {
    return shown(json(value), 'json');
  }
  const number = numeric(value);
  if (number !== null && (name === 'at' || name.endsWith('_ms'))) {
    return milliseconds(name, number, now);
  }
  if (number !== null && /(_size|_bytes)$/.test(name)) {
    return { text: size(number), kind: 'number', title: `${number} bytes` };
  }
  if (typeof value === 'number' || typeof value === 'bigint') {
    return { text: String(value), kind: 'number' };
  }
  if (name === 'state' || name === 'run_state' || name === 'status') {
    return shown(String(value), 'state');
  }
  if (name === 'id' || name.endsWith('_flow_id')) {
    return shown(String(value), 'id');
  }
  return shown(String(value), 'text');
}
