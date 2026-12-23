//! What a connection gives back once it has nothing to write (ADR-039).

use std::future::poll_fn;
use std::task::Poll;

use tokio::io::{AsyncReadExt, duplex};

use super::super::super::super::budget::{ConnBudget, Node};
use super::super::super::super::stop::Stop;
use super::super::super::super::{Connections, InFlight};
use super::super::super::{Orders, Outgoing, ReplyFrame, outbox};
use super::super::out::{OutResult, TlsOut};
use super::TestResult;

/// A 30-byte frame on `lane`, in `order`, holding a request's permits.
fn frame(budget: &std::sync::Arc<ConnBudget>, lane: u32, order: u64) -> TestResult<Outgoing> {
    let held = budget
        .try_admit(16)
        .and_then(|permits| permits.charge(30))
        .ok_or("no room for a reply")?;
    Ok(Outgoing {
        lane,
        order,
        unsolicited: false,
        frame: ReplyFrame::from_vec(vec![7_u8; 30]),
        held,
    })
}

#[test]
fn a_writer_with_nothing_to_write_gives_its_memory_back() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let (mut client, mut server) = duplex(64 * 1024);
        let guards = Connections::default();
        let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
        let (sender, replies) = outbox::channel();
        let mut orders = Orders::default();
        let mut out = TlsOut::new(replies, guards.send_timeout, Stop::never());
        assert_eq!(out.held_bytes(), 0, "a new writer set memory aside");
        assert!(!out.has_idle_cap());

        // Replies on two lanes, so they are written as one batch.
        for order in 0..6 {
            for lane in [0, 1] {
                sender
                    .send(frame(&budget, lane, order)?)
                    .map_err(|_| "the writer is gone")?;
            }
        }
        let driven =
            poll_fn(
                |cx| match out.poll_drive(&mut server, &budget, &mut orders, false, cx) {
                    Poll::Pending => Poll::Ready(true),
                    Poll::Ready(OutResult::Finished | OutResult::Broken) => Poll::Ready(false),
                },
            )
            .await;
        assert!(driven, "the writer stopped with its senders still there");
        let mut written = vec![0_u8; 12 * 30];
        client.read_exact(&mut written).await?;
        assert!(budget.idle(), "written replies kept their permits");

        assert!(out.held_bytes() > 0, "the batch grew nothing");
        assert!(out.has_idle_cap(), "nothing to give back after a batch");
        out.shrink_idle();
        assert_eq!(out.held_bytes(), 0, "kept while it has nothing to write");
        assert!(!out.has_idle_cap());

        // It writes the next reply as before.
        sender
            .send(frame(&budget, 0, 6)?)
            .map_err(|_| "the writer is gone")?;
        let driven =
            poll_fn(
                |cx| match out.poll_drive(&mut server, &budget, &mut orders, false, cx) {
                    Poll::Pending => Poll::Ready(true),
                    Poll::Ready(OutResult::Finished | OutResult::Broken) => Poll::Ready(false),
                },
            )
            .await;
        assert!(driven);
        let mut next = [0_u8; 30];
        client.read_exact(&mut next).await?;
        assert_eq!(next, [7_u8; 30]);
        Ok(())
    })
}
