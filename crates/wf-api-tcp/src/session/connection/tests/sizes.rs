//! What a connection that waits for a request holds (ADR-039): its
//! state, once, and a task of a few words to drive it.

use std::future::Future;
use std::mem::size_of;

use tokio::net::TcpStream;
use tokio::sync::watch;

use super::super::super::dispatch::Context;
use super::super::super::push::Registry;
use super::super::super::stop::Stop;
use super::super::tls::DuplexConn;
use super::super::writer::Lanes;
use super::super::{Orders, run_plain};

fn future_size<A, F: Future>(_: impl FnOnce(A) -> F) -> usize {
    size_of::<F>()
}

type PlainArgs = (TcpStream, Context, Option<watch::Receiver<u64>>);

#[test]
fn per_connection_structs_and_futures_stay_compact() {
    let (orders, lanes, reg) = (
        size_of::<Orders>(),
        size_of::<Lanes>(),
        size_of::<Registry>(),
    );
    assert!(orders <= 24, "Orders = {orders}");
    assert!(lanes <= 64, "Lanes = {lanes}");
    assert!(reg <= 48, "Registry = {reg}");
    let plain_size = future_size(|(s, c, aw): PlainArgs| run_plain(s, c, aw));
    let conn_size = size_of::<DuplexConn<TcpStream>>();
    // The state is held once, boxed, within the allocator's 768-byte
    // size class.
    assert!(conn_size <= 768, "DuplexConn<TcpStream> = {conn_size}");
    // The task's future is the pointer to it. Tokio keeps a task in 128
    // bytes while its future is at most 24, and in 256 past that.
    assert!(plain_size <= 24, "connection::run_plain = {plain_size}");
}

/// A connection looks at its server's stop through a handle of two words:
/// it keeps no future of its own to be told of it.
#[test]
fn a_connection_keeps_no_future_to_hear_of_its_server_s_stop() {
    let stop = size_of::<Stop>();
    assert!(stop <= 16, "Stop = {stop}");
}
