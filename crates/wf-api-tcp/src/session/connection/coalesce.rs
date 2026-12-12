//! Coalesced dispatch of consecutive buffered pipelined frames (`CreateMany`,
//! `CompleteMany`, `CompleteAndClaim`, compact `MutateMany`, and plain
//! `FLOW.GET`) so each touched shard is unparked once per buffered burst.

use std::sync::Arc;

use tokio::io::AsyncRead;
use tokio::sync::mpsc::UnboundedSender;
use wf_application::commands::flow::EncodedGetReply;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::queue::BatchOp;

use crate::frame::Header;

use super::super::budget::ConnBudget;
use super::super::dispatch::{self, Context, Negotiated};
use super::super::generic;
use super::{
    FrameReader, MAX_COALESCED_FRAMES, MAX_COALESCED_GETS, Orders, Outgoing, ReplyTo,
    dispatch_frame, reader, session_allows,
};

/// Coalesces consecutive buffered compact write batches (`CreateMany` /
/// `CompleteMany` / `CompleteAndClaim` / compact `MutateMany`) into one
/// `dispatch_batch` call so each touched shard is unparked once across the
/// whole buffered burst.
pub(super) fn dispatch_coalesced_burst<R: AsyncRead + Unpin>(
    context: &mut Context,
    negotiated: Negotiated,
    frames: &mut FrameReader<R>,
    (budget, outgoing, orders): (&Arc<ConnBudget>, &UnboundedSender<Outgoing>, &mut Orders),
    first: (Header, reader::BodyRef, ReplyTo),
    ops: &mut Vec<BatchOp>,
) {
    if ops.capacity() == 0 {
        ops.reserve(MAX_COALESCED_FRAMES);
    }
    let (header, body_ref, reply) = first;
    dispatch::push_batchable(
        context,
        negotiated,
        &header,
        frames.body_slice(&body_ref),
        reply,
        ops,
    );
    frames.release_body(body_ref);
    let mut taken = 1_usize;
    while taken < MAX_COALESCED_FRAMES && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !dispatch::is_batchable_write(&next_header) || !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        dispatch::push_batchable(
            context,
            negotiated,
            &next_header,
            frames.body_slice(&next_body),
            next_reply,
            ops,
        );
        frames.release_body(next_body);
        taken = taken.saturating_add(1);
    }
    if !ops.is_empty() {
        context.service.dispatch_batch(ops);
    }
}

/// Coalesces consecutive buffered plain `FLOW.GET` frames into one
/// `get_encoded_batch` call so each touched shard wakes once across the burst.
pub(super) fn dispatch_coalesced_gets<R: AsyncRead + Unpin>(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameReader<R>,
    (budget, outgoing, orders): (&Arc<ConnBudget>, &UnboundedSender<Outgoing>, &mut Orders),
    first: (Header, reader::BodyRef, ReplyTo),
) {
    let (header, body_ref, reply) = first;
    let first_item = match generic::try_prepare_fast_get(
        context,
        *negotiated,
        frames.body_slice(&body_ref),
        reply,
    ) {
        Ok(item) => {
            frames.release_body(body_ref);
            item
        }
        Err(reply) => {
            let _ = dispatch_frame(
                context,
                negotiated,
                frames,
                (outgoing, budget),
                (&header, body_ref, reply),
            );
            return;
        }
    };
    let mut batch: Vec<(GetFlow, EncodedGetReply)> = Vec::with_capacity(MAX_COALESCED_GETS);
    batch.push(first_item);
    while batch.len() < MAX_COALESCED_GETS && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !generic::is_coalesceable_get(&next_header) || !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        match generic::try_prepare_fast_get(
            context,
            *negotiated,
            frames.body_slice(&next_body),
            next_reply,
        ) {
            Ok(item) => {
                frames.release_body(next_body);
                batch.push(item);
            }
            Err(next_reply) => {
                context
                    .service
                    .get_encoded_batch(std::mem::take(&mut batch));
                let _ = dispatch_frame(
                    context,
                    negotiated,
                    frames,
                    (outgoing, budget),
                    (&next_header, next_body, next_reply),
                );
                return;
            }
        }
    }
    if !batch.is_empty() {
        context.service.get_encoded_batch(batch);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
    use wf_application::authorization::{AccessService, Session};
    use wf_application::commands::flow::get::GetFlow;
    use wf_application::commands::flow::{EncodedGetReply, FlowCommand, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome,
        QueueService, Reply,
    };

    use crate::frame::Opcode;
    use crate::session::auth::Limiter;
    use crate::session::budget::Node;
    use crate::session::connection::run;
    use crate::session::dispatch::Context;
    use crate::session::stop::Stop;
    use crate::session::{ClientRules, Connections, InFlight, ServerInfo};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    struct CountingGets {
        batches: Arc<AtomicUsize>,
        items: Arc<AtomicUsize>,
    }

    impl QueueService for CountingGets {
        fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
            reply(Ok(Vec::new()));
        }

        fn claim(&self, _: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
            reply(Ok(Vec::new()));
        }

        fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
            reply(Ok(Vec::new()));
        }
    }

    impl FlowService for CountingGets {
        fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
            reply(Ok(Term::Nil));
        }

        fn get_encoded_batch(&self, gets: Vec<(GetFlow, EncodedGetReply)>) {
            self.batches.fetch_add(1, Ordering::Relaxed);
            self.items.fetch_add(gets.len(), Ordering::Relaxed);
            for (_, reply) in gets {
                reply(Ok(None));
            }
        }
    }

    impl AccessService for CountingGets {}

    #[test]
    fn pipelined_flow_gets_coalesce_into_get_encoded_batch() -> TestResult {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        rt.block_on(async {
            let batches = Arc::new(AtomicUsize::new(0));
            let items = Arc::new(AtomicUsize::new(0));
            let svc = Arc::new(CountingGets {
                batches: Arc::clone(&batches),
                items: Arc::clone(&items),
            });
            let guards = Connections::default();
            let context = Context {
                service: svc,
                info: Arc::new(ServerInfo {
                    node: "test".into(),
                    host: "127.0.0.1".into(),
                    port: 0,
                    shard_count: 1,
                    client_clock: false,
                    in_flight: InFlight::default(),
                    members: BTreeMap::new(),
                    connections: guards,
                    health: false,
                    tls_port: None,
                    clients: ClientRules::default(),
                }),
                client_id: 1,
                closed: Cancellation::new(),
                node: Node::new(&guards),
                session: Session::default(),
                peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
                limiter: Arc::new(Limiter::default()),
                stop: Stop::never(),
                subscriptions: None,
            };
            let (mut client, server) = duplex(64 * 1024);
            let (server_read, server_write) = tokio::io::split(server);
            let conn = tokio::spawn(run(server_read, server_write, context, None));

            let mut burst = Vec::new();
            for i in 1_u64..=4 {
                let id = format!("f{i}");
                let mut body = vec![6, 0, 0, 0, 1, 0, 0, 0, 2, b'i', b'd', 4];
                body.extend_from_slice(&u32::try_from(id.len())?.to_be_bytes());
                body.extend_from_slice(id.as_bytes());
                burst.extend_from_slice(b"FSNP");
                burst.extend_from_slice(&[0x01, 0]);
                burst.extend_from_slice(&0_u32.to_be_bytes());
                burst.extend_from_slice(&Opcode::Flow("FLOW.GET").code().to_be_bytes());
                burst.extend_from_slice(&i.to_be_bytes());
                burst.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
                burst.extend_from_slice(&body);
            }
            client.write_all(&burst).await?;
            for expected_id in 1_u64..=4 {
                let mut hdr = [0_u8; 24];
                client.read_exact(&mut hdr).await?;
                let got_id = u64::from_be_bytes(hdr.get(12..20).ok_or("short id")?.try_into()?);
                let len = usize::try_from(u32::from_be_bytes(
                    hdr.get(20..24).ok_or("short len")?.try_into()?,
                ))?;
                let mut body = vec![0_u8; len];
                client.read_exact(&mut body).await?;
                assert_eq!(got_id, expected_id);
                assert_eq!(body, [0, 0, 0]);
            }
            drop(client);
            tokio::time::timeout(Duration::from_secs(2), conn)
                .await
                .map_err(|_| "connection did not exit")??;
            assert_eq!(batches.load(Ordering::Relaxed), 1);
            assert_eq!(items.load(Ordering::Relaxed), 4);
            Ok(())
        })
    }
}
