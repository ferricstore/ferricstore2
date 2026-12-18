// The console's wire values (ADR-038): base64, and the
// `ferricstore-json-v1` markers read into what the page shows.
//
// A binary the node sends is text when it is UTF-8 and bytes
// (`Uint8Array`) when it is not. A map is an object without a prototype,
// so a key such as `__proto__` is an entry like any other. An integer
// past what a number holds exactly is a `BigInt`.

const ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
const BYTES = '$ferricstore_bytes';
const MAP = '$ferricstore_map';
// How `parse` marks an integer it could not leave to `JSON.parse`.
const BIG = '$console_integer';

const encoder = new TextEncoder();
const strict = new TextDecoder('utf-8', { fatal: true });

/** `text` as UTF-8 bytes. */
export function utf8(text) {
  return encoder.encode(text);
}

/** `bytes` as text when they are UTF-8; `null` when they are not. */
export function textOf(bytes) {
  try {
    return strict.decode(bytes);
  } catch {
    return null;
  }
}

/** `bytes` in standard base64 with padding. */
export function toBase64(bytes) {
  let out = '';
  for (let index = 0; index < bytes.length; index += 3) {
    const [first, second, third] = [bytes[index], bytes[index + 1], bytes[index + 2]];
    const word = (first << 16) | ((second ?? 0) << 8) | (third ?? 0);
    out += ALPHABET[word >> 18] + ALPHABET[(word >> 12) & 63];
    out += second === undefined ? '=' : ALPHABET[(word >> 6) & 63];
    out += third === undefined ? '=' : ALPHABET[word & 63];
  }
  return out;
}

/** The bytes of standard padded base64 `text`; anything else throws. */
export function fromBase64(text) {
  const refused = () => new Error('not standard padded base64');
  if (typeof text !== 'string' || text.length % 4 !== 0) {
    throw refused();
  }
  const padding = text.endsWith('==') ? 2 : text.endsWith('=') ? 1 : 0;
  const bytes = new Uint8Array((text.length / 4) * 3 - padding);
  let written = 0;
  for (let index = 0; index < text.length; index += 4) {
    const last = index + 4 === text.length;
    let word = 0;
    for (let offset = 0; offset < 4; offset += 1) {
      const padded = last && offset >= 4 - padding;
      const digit = padded ? 0 : ALPHABET.indexOf(text[index + offset]);
      if (digit < 0 || (padded && text[index + offset] !== '=')) {
        throw refused();
      }
      word = (word << 6) | digit;
    }
    // The bits padding leaves unused are zero in the node's base64.
    if (last && padding > 0 && (word & (padding === 2 ? 0xffff : 0xff)) !== 0) {
      throw refused();
    }
    for (const shift of [16, 8, 0]) {
      if (written < bytes.length) {
        bytes[written] = (word >> shift) & 255;
        written += 1;
      }
    }
  }
  return bytes;
}

/** A map's key as text. */
function key(value) {
  const decoded = decode(value);
  if (typeof decoded === 'string') {
    return decoded;
  }
  if (decoded instanceof Uint8Array) {
    return new TextDecoder().decode(decoded);
  }
  throw new Error('a marker map key is not text');
}

/** A map of `entries`, in order, without a prototype. */
function mapOf(entries) {
  const map = Object.create(null);
  for (const [name, value] of entries) {
    map[name] = value;
  }
  return map;
}

/** A parsed `ferricstore-json-v1` value as the page shows it. */
export function decode(value) {
  if (Array.isArray(value)) {
    return value.map(decode);
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  const keys = Object.keys(value);
  if (keys.length === 1 && keys[0] === BYTES) {
    if (typeof value[BYTES] !== 'string') {
      throw new Error('a bytes marker holds no text');
    }
    const bytes = fromBase64(value[BYTES]);
    return textOf(bytes) ?? bytes;
  }
  if (keys.length === 1 && keys[0] === MAP) {
    const pairs = value[MAP];
    if (!Array.isArray(pairs) || !pairs.every((pair) => Array.isArray(pair) && pair.length === 2)) {
      throw new Error('a map marker holds no pairs');
    }
    return mapOf(pairs.map(([name, entry]) => [key(name), decode(entry)]));
  }
  return mapOf(keys.map((name) => [name, decode(value[name])]));
}

/** `value` as the binary-safe envelope carries it. */
export function encode(value) {
  if (value instanceof Uint8Array) {
    return { [BYTES]: toBase64(value) };
  }
  if (Array.isArray(value)) {
    return value.map(encode);
  }
  if (value !== null && typeof value === 'object') {
    const pairs = Object.keys(value)
      .filter((name) => value[name] !== undefined)
      .map((name) => [name, encode(value[name])]);
    return { [MAP]: pairs };
  }
  return value;
}

/** Where the string that opens at `start` ends: the index past its quote. */
function pastString(text, start) {
  let index = start + 1;
  while (index < text.length && text[index] !== '"') {
    index += text[index] === '\\' ? 2 : 1;
  }
  return index + 1;
}

/**
 * JSON `text` parsed, with each integer past what a number holds exactly
 * as a `BigInt`: a record's counters and amounts are 64-bit.
 */
export function parse(text) {
  let marked = '';
  let copied = 0;
  let index = 0;
  while (index < text.length) {
    const char = text[index];
    if (char === '"') {
      index = pastString(text, index);
    } else if (char === '-' || (char >= '0' && char <= '9')) {
      let end = index + 1;
      while (end < text.length && /[0-9.eE+-]/.test(text[end])) {
        end += 1;
      }
      const token = text.slice(index, end);
      if (/^-?[0-9]+$/.test(token) && !Number.isSafeInteger(Number(token))) {
        marked += `${text.slice(copied, index)}{"${BIG}":"${token}"}`;
        copied = end;
      }
      index = end;
    } else {
      index += 1;
    }
  }
  marked += text.slice(copied);
  return JSON.parse(marked, (_name, value) => {
    const marker = value !== null && typeof value === 'object' && Object.keys(value).length === 1;
    const big = marker && typeof value[BIG] === 'string' && /^-?[0-9]+$/.test(value[BIG]);
    return big ? BigInt(value[BIG]) : value;
  });
}
