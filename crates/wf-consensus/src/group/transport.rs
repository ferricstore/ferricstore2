//! How members reach each other (ADR-041). A node dials and listens over
//! TCP; a simulation gives its own transport, so the member's code runs
//! unchanged over a simulated network. The member's network types take the
//! transport as a type parameter, TCP by default, so a node compiles TCP's
//! code alone.

use std::future::Future;
use std::io;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};

/// How a member dials the others and takes their connections.
pub trait Transport: Clone + Send + Sync + 'static {
    /// One connection between two members.
    type Stream: AsyncRead + AsyncWrite + Unpin + Send + Sync + 'static;
    /// Where a member takes the others' connections.
    type Listener: Send + 'static;

    /// Connects to the member at `address`.
    ///
    /// # Errors
    /// The member cannot be reached.
    fn connect(&self, address: &str) -> impl Future<Output = io::Result<Self::Stream>> + Send;

    /// Takes the next connection `listener` holds.
    ///
    /// # Errors
    /// None can be taken now, as while the node may open no more files.
    fn accept(
        listener: &mut Self::Listener,
    ) -> impl Future<Output = io::Result<Self::Stream>> + Send;
}

/// A bound listener as a member's config holds it: readied on the runtime
/// the member runs on, it gives the member's transport and its listener.
pub trait Listening: Send + 'static {
    /// The transport the member dials with.
    type Transport: Transport;

    /// Readies the listener on the runtime this is called on.
    ///
    /// # Errors
    /// The listener cannot join the runtime.
    fn ready(self) -> io::Result<(Self::Transport, <Self::Transport as Transport>::Listener)>;
}

/// A node's transport: TCP, without Nagle's delay.
#[derive(Clone, Copy, Debug, Default)]
pub struct Tcp;

impl Transport for Tcp {
    type Stream = TcpStream;
    type Listener = TcpListener;

    async fn connect(&self, address: &str) -> io::Result<TcpStream> {
        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        Ok(stream)
    }

    async fn accept(listener: &mut TcpListener) -> io::Result<TcpStream> {
        loop {
            let (stream, _peer) = listener.accept().await?;
            // One that keeps Nagle's delay is dropped, and the next taken.
            if stream.set_nodelay(true).is_ok() {
                return Ok(stream);
            }
        }
    }
}

impl Listening for std::net::TcpListener {
    type Transport = Tcp;

    fn ready(self) -> io::Result<(Tcp, TcpListener)> {
        self.set_nonblocking(true)?;
        Ok((Tcp, TcpListener::from_std(self)?))
    }
}
