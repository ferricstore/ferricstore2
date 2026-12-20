//! A snapshot's bytes from or into a store that never blocks (ADR-041) are
//! read and written on the task that sends or receives them: the test
//! store refuses work done on another thread, as work handed to a blocking
//! thread would be.

use std::io::{Read, Write};
use std::sync::Arc;

use wf_ports::consensus::log::SnapshotStore;

use super::super::super::testing::Nonblocking;
use super::{LIMIT, MISFRAMED, TestResult, frame, runtime, sent};

/// Frames of at most this many bytes, so the snapshot spans several.
const SMALL: u32 = 64;

/// A snapshot of 150 bytes goes in frames of 64 and lands in the store as
/// sent, and the connection reads on in step; an empty frame or one past
/// the announced length is refused and leaves nothing finished.
#[test]
fn a_store_that_never_blocks_has_snapshot_bytes_moved_where_asked() -> TestResult {
    let store: Arc<dyn SnapshotStore> = Arc::new(Nonblocking::new());
    let mut sink = store.create(1)?;
    sink.write_all(&[7; 150])?;
    sink.finish()?;
    runtime()?.block_on(async {
        let (mut sending, mut receiving) = tokio::io::duplex(1024);
        let source = store.open(1)?;
        let length = source.length();
        // The sending end closes as this ends, so a send that fails leaves
        // the receiver an ended stream rather than one it waits on.
        let outgoing = async move {
            frame::send_source(&mut sending, source, SMALL, false).await?;
            frame::write_frame(&mut sending, b"next").await
        };
        let incoming = frame::receive_into(&mut receiving, store.create(2)?, length, SMALL, false);
        let (went, landed) = futures_util::future::join(outgoing, incoming).await;
        went?;
        assert_eq!(landed?, 150);
        assert_eq!(frame::read_frame(&mut receiving, SMALL).await?, b"next");
        let mut body = Vec::new();
        store.open(2)?.read_to_end(&mut body)?;
        assert_eq!(body, [7; 150]);
        for (id, frames) in (3..).zip(MISFRAMED) {
            let mut receiving = sent(frames).await?;
            let sink = store.create(id)?;
            let refused = frame::receive_into(&mut receiving, sink, 10, LIMIT, false).await;
            assert!(refused.is_err());
            assert!(store.open(id).is_err());
        }
        Ok(())
    })
}
