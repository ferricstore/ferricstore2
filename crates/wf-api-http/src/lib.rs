//! The HTTP API (ADR-038): `ferricstore-http`'s `POST /v1/commands` over
//! the command runner every transport shares, and the probes a balancer
//! asks.
//!
//! [`server`] is the listener: HTTP/1.1 through hyper, plain or TLS.
//! [`request`] reads a body as a batch of commands, [`response`] writes
//! its answer, and [`error`] lists the requests refused whole. JSON and
//! `MessagePack` are read and written in `codec`; `middleware` decides who
//! a request runs as and where it may come from. `console` is the page
//! the listener serves when it is told to.
//!
//! Client adapters cannot import raw effect ports:
//! ```compile_fail,E0432
//! use wf_ports::consensus;
//! ```
//!

#![forbid(unsafe_code)]

mod codec;
mod console;
pub mod error;
mod middleware;
pub mod request;
pub mod response;
pub mod server;
