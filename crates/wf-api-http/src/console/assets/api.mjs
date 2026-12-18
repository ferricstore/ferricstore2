// The console's one call (ADR-038): `POST /v1/commands` as the signed-in
// user, in the binary-safe JSON envelope.
//
// The user and password stay in this module's memory and go out as
// `Authorization: Basic` on each call, with `credentials: 'omit'`: the
// browser neither keeps them nor adds any of its own, and reloading the
// page signs out.

import { decode, encode, parse, toBase64, utf8 } from './codec.mjs';

const ENCODING = 'ferricstore-json-v1';

/** A request refused whole, or one that never reached the node. */
export class ApiError extends Error {
  constructor(status, code, message) {
    super(message ?? code);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }
}

/** A command that answered an error in its place. */
export class CommandError extends Error {
  constructor(error) {
    super(error.message ?? error.code ?? 'the command failed');
    this.name = 'CommandError';
    this.code = error.code ?? 'error';
    this.details = error;
  }
}

/** The `Authorization` value of `user` and `password`. */
export function basic(user, password) {
  return `Basic ${toBase64(utf8(`${user}:${password}`))}`;
}

/** A text command: its name, then its arguments as the node reads them. */
export function text(name, ...args) {
  return [
    name,
    ...args.map((arg) => {
      if (typeof arg === 'string') {
        return arg;
      }
      if (typeof arg === 'number' || typeof arg === 'bigint') {
        return String(arg);
      }
      if (arg instanceof Uint8Array) {
        return encode(arg);
      }
      throw new Error(`${name}: an argument is text, a number or bytes`);
    }),
  ];
}

/** A typed command: its name, its opcode and its option map. */
export function typed(operations, name, options) {
  const opcode = operations[name];
  if (!Number.isInteger(opcode)) {
    throw new Error(`${name} has no opcode`);
  }
  return { command: name, opcode, payload: encode(options) };
}

/** One command's result as the page reads it. */
function result(entry) {
  if (entry !== null && typeof entry === 'object' && entry.status === 'ok') {
    return { ok: true, value: decode(entry.value) };
  }
  if (entry !== null && typeof entry === 'object' && entry.status === 'error') {
    return { ok: false, error: decode(entry.error ?? {}) };
  }
  throw new ApiError(200, 'malformed_answer', 'a result is neither ok nor an error');
}

/**
 * A client of the node behind `fetch`. `onSignedOut` hears why when the
 * node stops taking the credentials.
 */
export function createClient({ fetch, onSignedOut = () => {} }) {
  let authorization = null;
  let signedIn = null;

  async function post(commands, credentials) {
    let response;
    let body;
    try {
      response = await fetch('/v1/commands', {
        method: 'POST',
        credentials: 'omit',
        cache: 'no-store',
        redirect: 'error',
        referrerPolicy: 'no-referrer',
        headers: { 'content-type': 'application/json', authorization: credentials },
        body: JSON.stringify({ encoding: ENCODING, commands }),
      });
      body = await response.text();
    } catch {
      throw new ApiError(0, 'unreachable', 'the node did not answer');
    }
    let answer = null;
    try {
      answer = body === '' ? null : parse(body);
    } catch {
      answer = null;
    }
    if (response.status !== 200) {
      const error = answer?.error ?? {};
      throw new ApiError(response.status, error.code ?? `http_${response.status}`, error.message);
    }
    const results = answer?.results;
    if (!Array.isArray(results) || results.length !== commands.length) {
      throw new ApiError(200, 'malformed_answer', 'the answer is not one result for each command');
    }
    return results.map(result);
  }

  function forget() {
    authorization = null;
    signedIn = null;
  }

  return {
    /** The signed-in user's name; `null` when nobody is signed in. */
    user: () => signedIn,

    /**
     * Signs in: asks the node who the credentials are. A node that
     * answers took them, even when its answer is that this user may not
     * ask.
     */
    async signIn(user, password) {
      const credentials = basic(user, password);
      const [who] = await post([text('ACL', 'WHOAMI')], credentials);
      authorization = credentials;
      signedIn = who.ok && typeof who.value === 'string' ? who.value : user;
      return signedIn;
    },

    /**
     * Whether the node is ready and whether it leads, as its probes say;
     * `null` for a probe that did not answer. A probe takes no credentials.
     */
    async status() {
      const probe = async (path) => {
        try {
          const response = await fetch(path, {
            method: 'GET',
            credentials: 'omit',
            cache: 'no-store',
            redirect: 'error',
            referrerPolicy: 'no-referrer',
          });
          return response.status === 200;
        } catch {
          return null;
        }
      };
      const [ready, leader] = await Promise.all([probe('/ready'), probe('/leader')]);
      return { ready, leader };
    },

    /** Forgets the credentials. */
    signOut: forget,

    /** Runs `commands` in order: one result for each. */
    async run(commands) {
      if (authorization === null) {
        throw new ApiError(0, 'signed_out', 'nobody is signed in');
      }
      try {
        return await post(commands, authorization);
      } catch (error) {
        if (error instanceof ApiError && error.status === 401) {
          forget();
          onSignedOut(error.code);
        }
        throw error;
      }
    },

    /** Runs one command: its value, or its error thrown. */
    async one(command) {
      const [only] = await this.run([command]);
      if (!only.ok) {
        throw new CommandError(only.error);
      }
      return only.value;
    },
  };
}
