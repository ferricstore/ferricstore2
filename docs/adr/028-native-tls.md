# ADR-028: TLS on the native port

Status: accepted (2026-12-04). Solo decision on the user's request ("i
want tls and auth"); no independent review is claimed.

## Context

Elixir serves its native protocol over TLS on a second port
(`FerricstoreServer.Native.TlsListener`): the node's certificate and key,
TLS 1.3 and 1.2, an optional CA whose certificates clients must hold
(`verify_peer`, `fail_if_no_peer_cert`), `FERRICSTORE_REQUIRE_TLS` to turn
plaintext clients away with an error frame (lane 0, opcode 0, request 0:
"ERR TLS required: plaintext connections are not permitted"), and each
member's TLS port in the route metadata (`native_tls_port`), which the
SDKs' `ferrics://` clients connect to. The node served plaintext only; the
test audit of 25 Nov had set TLS aside as a surface it does not serve.

## Decision

- **A second listener**, under Elixir's settings:
  `FERRICSTORE_NATIVE_TLS_PORT`, `_TLS_CERT_FILE`, `_TLS_KEY_FILE` (PEM),
  `_TLS_CA_CERT_FILE` (client certificates required),
  `FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT` and `FERRICSTORE_REQUIRE_TLS`.
  Both listeners share the connection limit and the node's byte limits
  (ADR-017); each TLS handshake runs in its connection's task, within the
  frame deadline.
- **rustls 0.23** with the **ring** provider, through **tokio-rustls**;
  PEM files read with **rustls-pki-types**. TLS 1.3 and 1.2, rustls'
  default cipher suites. ring builds from Rust and C sources with no
  CMake or Go, which aws-lc-rs needs. The versions are pinned at least two
  weeks after release (rustls 0.23.46, not the day-old 0.23.48).
- **No silent plaintext.** TLS asked for in part (a port without a
  certificate and key, files without a port, TLS required without a TLS
  port) refuses to start, and the certificate and key load before the
  node opens, so a bad file stops the start at once. Elixir started no
  TLS listener in those cases.
- **The connection is generic** over its read and write halves: a TCP
  socket's own halves, without a lock, or a TLS stream's
  (`tokio::io::split`).
- **Every member advertises the same TLS port** in the slot table: a
  group's members are given the same settings (deploy/README.md).
- **Licences:** ISC (ring, rustls-webpki, untrusted) and BSD-3-Clause
  (subtle) join the allowed licences, both permissive and OSI-approved;
  ring's getrandom 0.2 and windows-sys 0.52 are allowed duplicates.

## Consequences

The SDK's queue benchmark over `ferrics://` against the node with TLS
required completed 20,000 Flows; a `ferric://` client was refused. A TLS
connection costs a handshake and record encryption; the node's numbers so
far are plaintext. A node with TLS and no `FERRICSTORE_REQUIRE_TLS` still
serves plaintext on its plain port, as Elixir's does.

Not decided here: TLS between group members (the peer port), which
Elixir leaves to distribution's own TLS settings, and authentication,
which ADR-030 takes up.
