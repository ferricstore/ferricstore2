//! The simulated network (ADR-041). A connection keeps its order both ways
//! and delivers each write after a delay the seed draws. A cut holds what is
//! sent across it, dials included, until it heals, so timeouts fire as they
//! would; a crash resets every connection of the start that crashed and
//! closes its address until the member listens there again.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::{Future, poll_fn};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};
use wf_consensus::group::{Listening, Transport};

use super::draws::Draws;

/// One start of a member: its id, and which of its starts it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Start {
    pub(crate) member: u64,
    pub(crate) count: u64,
}

/// Bytes on their way, readable from `due`; no bytes end the stream.
struct Segment {
    due: Instant,
    bytes: Vec<u8>,
    read: usize,
}

/// One direction of a connection.
#[derive(Default)]
struct Pipe {
    segments: VecDeque<Segment>,
    last_due: Option<Instant>,
    closed: bool,
    reader: Option<Waker>,
}

impl Pipe {
    /// Sends `bytes`, due at `at` but never before what was sent before.
    fn push(&mut self, bytes: Vec<u8>, at: Instant) {
        let due = self.last_due.map_or(at, |last| last.max(at));
        self.last_due = Some(due);
        self.segments.push_back(Segment {
            due,
            bytes,
            read: 0,
        });
        if let Some(reader) = self.reader.take() {
            reader.wake();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    Dialer,
    Listener,
}

struct Connection {
    dialer: Start,
    listener: Start,
    to_listener: Pipe,
    to_dialer: Pipe,
    reset: bool,
}

impl Connection {
    const fn own(&self, end: End) -> Start {
        match end {
            End::Dialer => self.dialer,
            End::Listener => self.listener,
        }
    }

    const fn other(&self, end: End) -> Start {
        match end {
            End::Dialer => self.listener,
            End::Listener => self.dialer,
        }
    }

    const fn sending(&mut self, end: End) -> &mut Pipe {
        match end {
            End::Dialer => &mut self.to_listener,
            End::Listener => &mut self.to_dialer,
        }
    }

    const fn receiving(&mut self, end: End) -> &mut Pipe {
        match end {
            End::Dialer => &mut self.to_dialer,
            End::Listener => &mut self.to_listener,
        }
    }

    fn break_off(&mut self) {
        self.reset = true;
        for pipe in [&mut self.to_listener, &mut self.to_dialer] {
            if let Some(reader) = pipe.reader.take() {
                reader.wake();
            }
        }
    }
}

/// An address a start listens on: the connections not yet taken, and the
/// task waiting to take one.
struct Port {
    start: Start,
    waiting: VecDeque<usize>,
    taker: Option<Waker>,
}

struct State {
    draws: Draws,
    /// Microseconds a write takes to arrive.
    delay: std::ops::Range<u64>,
    members: BTreeMap<String, u64>,
    alive: BTreeSet<Start>,
    ports: BTreeMap<String, Port>,
    connections: Vec<Connection>,
    /// Directions nothing crosses, as (from, to) member pairs.
    cut: BTreeSet<(u64, u64)>,
    /// Tasks waiting for a cut to heal.
    held: Vec<Waker>,
}

impl State {
    fn delay(&mut self) -> Duration {
        Duration::from_micros(self.draws.within(self.delay.clone()))
    }
}

/// The members' network; clones share it.
#[derive(Clone)]
pub(crate) struct Network {
    state: Arc<Mutex<State>>,
}

enum Reading {
    Done(io::Result<()>),
    Waiting,
    Until(Instant),
}

fn reset() -> io::Error {
    io::Error::from(io::ErrorKind::ConnectionReset)
}

fn refused() -> io::Error {
    io::Error::from(io::ErrorKind::ConnectionRefused)
}

fn after(delay: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(delay).unwrap_or(now)
}

fn hold(held: &mut Vec<Waker>, cx: &Context<'_>) {
    if !held.iter().any(|waker| waker.will_wake(cx.waker())) {
        held.push(cx.waker().clone());
    }
}

impl Network {
    /// The network between `addresses`, its delays drawn from `seed`.
    pub(crate) fn new(seed: u64, addresses: &BTreeMap<u64, String>) -> Self {
        let members = addresses
            .iter()
            .map(|(member, address)| (address.clone(), *member))
            .collect();
        Self {
            state: Arc::new(Mutex::new(State {
                draws: Draws::new(seed),
                delay: 100..2_000,
                members,
                alive: BTreeSet::new(),
                ports: BTreeMap::new(),
                connections: Vec::new(),
                cut: BTreeSet::new(),
                held: Vec::new(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Binds `address` for `start`: connections wait there from now on.
    pub(crate) fn listen(&self, start: Start, address: &str) -> Bound {
        let mut state = self.lock();
        state.alive.insert(start);
        let port = Port {
            start,
            waiting: VecDeque::new(),
            taker: None,
        };
        let waiting = state
            .ports
            .insert(address.to_owned(), port)
            .map(|old| old.waiting)
            .unwrap_or_default();
        for index in waiting {
            if let Some(connection) = state.connections.get_mut(index) {
                connection.break_off();
            }
        }
        Bound {
            endpoint: Endpoint {
                network: self.clone(),
                own: start,
            },
            listener: Listener {
                network: self.clone(),
                address: address.to_owned(),
                start,
            },
        }
    }

    /// `start` crashed: its connections reset and its address closes.
    pub(crate) fn crash(&self, start: Start) {
        let mut state = self.lock();
        state.alive.remove(&start);
        state.ports.retain(|_, port| port.start != start);
        for connection in &mut state.connections {
            if connection.dialer == start || connection.listener == start {
                connection.break_off();
            }
        }
    }

    /// Cuts `member` off from every other member, both ways.
    pub(crate) fn isolate(&self, member: u64) {
        let mut state = self.lock();
        let others: Vec<u64> = state
            .members
            .values()
            .copied()
            .filter(|other| *other != member)
            .collect();
        for other in others {
            state.cut.insert((member, other));
            state.cut.insert((other, member));
        }
    }

    /// Heals every cut; what it held moves on.
    pub(crate) fn heal(&self) {
        let mut state = self.lock();
        state.cut.clear();
        for waker in state.held.drain(..) {
            waker.wake();
        }
    }

    fn answer(&self, from: Start, address: &str, cx: &Context<'_>) -> Poll<io::Result<usize>> {
        let mut state = self.lock();
        let State {
            members,
            alive,
            ports,
            connections,
            cut,
            held,
            ..
        } = &mut *state;
        if !alive.contains(&from) {
            return Poll::Ready(Err(reset()));
        }
        let Some(&to) = members.get(address) else {
            return Poll::Ready(Err(refused()));
        };
        if cut.contains(&(from.member, to)) || cut.contains(&(to, from.member)) {
            hold(held, cx);
            return Poll::Pending;
        }
        let Some(port) = ports.get_mut(address) else {
            return Poll::Ready(Err(refused()));
        };
        let index = connections.len();
        connections.push(Connection {
            dialer: from,
            listener: port.start,
            to_listener: Pipe::default(),
            to_dialer: Pipe::default(),
            reset: false,
        });
        port.waiting.push_back(index);
        if let Some(taker) = port.taker.take() {
            taker.wake();
        }
        Poll::Ready(Ok(index))
    }

    async fn dial(&self, from: Start, address: &str) -> io::Result<Stream> {
        let delay = self.lock().delay();
        tokio::time::sleep(delay).await;
        let index = poll_fn(|cx| self.answer(from, address, cx)).await?;
        Ok(Stream::new(self.clone(), index, End::Dialer))
    }

    fn take(&self, address: &str, start: Start, cx: &Context<'_>) -> Poll<usize> {
        let mut state = self.lock();
        match state.ports.get_mut(address) {
            Some(port) if port.start == start => {
                if let Some(index) = port.waiting.pop_front() {
                    return Poll::Ready(index);
                }
                port.taker = Some(cx.waker().clone());
                Poll::Pending
            }
            // The start crashed: it takes nothing more.
            _ => Poll::Pending,
        }
    }

    fn read(&self, index: usize, end: End, cx: &Context<'_>, buf: &mut ReadBuf<'_>) -> Reading {
        let mut state = self.lock();
        let State {
            connections,
            cut,
            held,
            ..
        } = &mut *state;
        let Some(connection) = connections.get_mut(index) else {
            return Reading::Done(Err(reset()));
        };
        if connection.reset {
            return Reading::Done(Err(reset()));
        }
        let route = (connection.other(end).member, connection.own(end).member);
        let pipe = connection.receiving(end);
        pipe.reader = Some(cx.waker().clone());
        let Some(segment) = pipe.segments.front_mut() else {
            return Reading::Waiting;
        };
        if cut.contains(&route) {
            hold(held, cx);
            return Reading::Waiting;
        }
        if segment.due > Instant::now() {
            return Reading::Until(segment.due);
        }
        let rest = segment.bytes.get(segment.read..).unwrap_or_default();
        // A segment without bytes ends the stream: nothing is read.
        let taken = rest.len().min(buf.remaining());
        buf.put_slice(rest.get(..taken).unwrap_or_default());
        segment.read = segment.read.saturating_add(taken);
        if !rest.is_empty() && segment.read >= segment.bytes.len() {
            pipe.segments.pop_front();
        }
        Reading::Done(Ok(()))
    }

    fn send(&self, index: usize, end: End, bytes: &[u8]) -> io::Result<()> {
        let mut state = self.lock();
        let delay = state.delay();
        let Some(connection) = state.connections.get_mut(index) else {
            return Err(reset());
        };
        if connection.reset {
            return Err(reset());
        }
        let pipe = connection.sending(end);
        if pipe.closed {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe));
        }
        if !bytes.is_empty() {
            pipe.push(bytes.to_vec(), after(delay));
        }
        Ok(())
    }

    fn close(&self, index: usize, end: End) {
        let mut state = self.lock();
        let delay = state.delay();
        if let Some(connection) = state.connections.get_mut(index) {
            let pipe = connection.sending(end);
            if !pipe.closed {
                pipe.closed = true;
                pipe.push(Vec::new(), after(delay));
            }
        }
    }
}

/// One end of a connection.
pub(crate) struct Stream {
    network: Network,
    index: usize,
    end: End,
    timer: Option<Pin<Box<Sleep>>>,
}

impl Stream {
    const fn new(network: Network, index: usize, end: End) -> Self {
        Self {
            network,
            index,
            end,
            timer: None,
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            let due = match self.network.read(self.index, self.end, cx, buf) {
                Reading::Done(read) => return Poll::Ready(read),
                Reading::Waiting => return Poll::Pending,
                Reading::Until(due) => due,
            };
            let timer = self
                .timer
                .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(due)));
            timer.as_mut().reset(due);
            if timer.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(
            self.network
                .send(self.index, self.end, bytes)
                .map(|()| bytes.len()),
        )
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.network.close(self.index, self.end);
        Poll::Ready(Ok(()))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.network.close(self.index, self.end);
    }
}

/// How a start dials the others.
#[derive(Clone)]
pub(crate) struct Endpoint {
    network: Network,
    own: Start,
}

/// Where a start takes the others' connections.
pub(crate) struct Listener {
    network: Network,
    address: String,
    start: Start,
}

impl Listener {
    async fn take(&mut self) -> Stream {
        let index = poll_fn(|cx| self.network.take(&self.address, self.start, cx)).await;
        Stream::new(self.network.clone(), index, End::Listener)
    }
}

impl Transport for Endpoint {
    type Stream = Stream;
    type Listener = Listener;

    fn connect(&self, address: &str) -> impl Future<Output = io::Result<Stream>> + Send {
        self.network.dial(self.own, address)
    }

    async fn accept(listener: &mut Listener) -> io::Result<Stream> {
        Ok(listener.take().await)
    }
}

/// A bound address, as a member's config takes it.
pub(crate) struct Bound {
    endpoint: Endpoint,
    listener: Listener,
}

impl Listening for Bound {
    type Transport = Endpoint;

    fn ready(self) -> io::Result<(Endpoint, Listener)> {
        Ok((self.endpoint, self.listener))
    }
}
