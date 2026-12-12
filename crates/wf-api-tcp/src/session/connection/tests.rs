use std::collections::BTreeMap;
use std::future::Future;
use std::mem::size_of;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use wf_application::authorization::{AccessService, Session};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService,
    Reply,
};

use crate::frame::{FLAG_CUSTOM_PAYLOAD, Header, Opcode};

use super::super::auth::Limiter;
use super::super::budget::{ConnBudget, Node};
use super::super::dispatch::{self, Context, Negotiated};
use super::super::push::Registry;
use super::super::stop::Stop;
use super::super::{ClientRules, Connections, InFlight, ServerInfo};
use super::writer::{Lanes, push_ordered, shrink_idle_writer_vecs, write_loop};
use super::{Orders, Outgoing, ReplyTo, run};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

async fn watch_cancel(cancel: Cancellation, flag: Arc<AtomicBool>) {
    while !cancel.is_cancelled() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    flag.store(true, Ordering::Release);
}

struct TrackingService {
    cancelled: Arc<AtomicBool>,
}

impl QueueService for TrackingService {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        if let Some(cancel) = request.cancellation {
            tokio::spawn(watch_cancel(cancel, Arc::clone(&self.cancelled)));
        }
        reply(Ok(Vec::new()));
    }

    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for TrackingService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for TrackingService {}

fn make_context(service: Arc<TrackingService>) -> Context {
    let guards = Connections::default();
    Context {
        service,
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
    }
}

fn make_budget() -> Arc<ConnBudget> {
    let guards = Connections::default();
    ConnBudget::new(InFlight::default(), guards, Node::new(&guards))
}

fn encode_frame(lane: u32, opcode: u16, flags: u8, id: u64, body: &[u8]) -> TestResult<Vec<u8>> {
    let mut frame = Vec::with_capacity(24_usize.saturating_add(body.len()));
    frame.extend_from_slice(b"FSNP");
    frame.extend_from_slice(&[0x01, flags]);
    frame.extend_from_slice(&lane.to_be_bytes());
    frame.extend_from_slice(&opcode.to_be_bytes());
    frame.extend_from_slice(&id.to_be_bytes());
    frame.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
    frame.extend_from_slice(body);
    Ok(frame)
}

fn encode_subscribe_body(sub_id: u64, initial_credits: u32, max_batch: u32) -> TestResult<Vec<u8>> {
    let mut body = vec![0xA1];
    body.extend_from_slice(&sub_id.to_be_bytes());
    body.extend_from_slice(&initial_credits.to_be_bytes());
    body.extend_from_slice(&max_batch.to_be_bytes());
    body.push(0x91);
    for slice in [b"jobs".as_slice(), b"queued", b"worker"] {
        body.extend_from_slice(&u32::try_from(slice.len())?.to_be_bytes());
        body.extend_from_slice(slice);
    }
    body.extend_from_slice(&30_000_i64.to_be_bytes());
    body.extend_from_slice(&i64::from(max_batch).to_be_bytes());
    body.extend_from_slice(&(-1_i64).to_be_bytes());
    body.push(0);
    body.extend_from_slice(&0_i64.to_be_bytes());
    body.extend_from_slice(&i64::MIN.to_be_bytes());
    body.extend_from_slice(&[1, 0]);
    Ok(body)
}

fn dispatch_one(
    ctx: &mut Context,
    neg: &mut Negotiated,
    (outgoing, budget): (&UnboundedSender<Outgoing>, &Arc<ConnBudget>),
    (opcode, flags, id): (u16, u8, u64),
    body: &[u8],
) -> TestResult {
    let header = Header {
        flags,
        lane: 0,
        opcode,
        request_id: id,
        body_len: u32::try_from(body.len())?,
    };
    let permits = budget.try_admit(1).ok_or("admit failed")?;
    let reply = ReplyTo {
        outgoing: outgoing.clone(),
        header,
        order: 0,
        permits,
    };
    dispatch::handle(ctx, neg, (outgoing, budget), &header, body, reply);
    Ok(())
}

fn future_size<A, F: Future>(_: impl FnOnce(A) -> F) -> usize {
    size_of::<F>()
}

type RunArgs = (
    OwnedReadHalf,
    OwnedWriteHalf,
    Context,
    Option<tokio::sync::watch::Receiver<u64>>,
);
type WriteArgs = (
    OwnedWriteHalf,
    tokio::sync::mpsc::UnboundedReceiver<Outgoing>,
    Duration,
    Arc<ConnBudget>,
    Stop,
);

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
    let run_size = future_size(|(r, w, c, aw): RunArgs| run(r, w, c, aw));
    let write_size = future_size(|(w, rx, t, b, s): WriteArgs| write_loop(w, rx, (t, b), s));
    assert!(run_size <= 1024, "connection::run = {run_size}");
    assert!(write_size <= 512, "writer::write_loop = {write_size}");
}

#[test]
fn orders_keeps_lane_zero_inline_and_orders_extra_and_overflow_lanes() {
    let mut orders = Orders::default();
    assert_eq!([orders.next(0), orders.next(0), orders.next(0)], [0, 1, 2]);
    assert!(!orders.has_extra(), "lane 0 must not allocate ExtraOrders");

    for lane in 1_u32..=16 {
        assert_eq!([orders.next(lane), orders.next(lane)], [0, 1]);
    }
    assert!(orders.has_extra());
    assert_eq!(orders.next(0), 3);

    for lane in [17_u32, 100, u32::MAX] {
        assert_eq!([orders.next(lane), orders.next(lane)], [0, 1]);
    }
    assert_eq!(
        [orders.next(1), orders.next(16), orders.next(100)],
        [2, 2, 2]
    );
}

struct LaneHarness {
    budget: Arc<ConnBudget>,
    lanes: Lanes,
    frames: Vec<Vec<u8>>,
    written: Vec<super::super::budget::Held>,
}

impl LaneHarness {
    fn push(&mut self, lane: u32, order: u64, unsolicited: bool, tag: &[u8]) -> TestResult {
        let held = self.budget.charge_outbound(1).ok_or("charge failed")?;
        let out = Outgoing {
            lane,
            order,
            unsolicited,
            frame: tag.to_vec(),
            held,
        };
        push_ordered(&mut self.lanes, out, &mut self.frames, &mut self.written);
        Ok(())
    }

    fn clear(&mut self) {
        self.frames.clear();
        self.written.clear();
    }
}

#[test]
fn writer_lanes_keeps_lane_zero_inline_and_orders_multi_lane_replies() -> TestResult {
    let mut h = LaneHarness {
        budget: make_budget(),
        lanes: Lanes::default(),
        frames: Vec::new(),
        written: Vec::new(),
    };

    // Lane 0 out-of-order + unsolicited stays strictly inline (no ExtraLanes).
    h.push(0, 1, false, b"l0-1")?;
    assert_eq!(h.frames.len(), 0);
    h.push(0, 99, true, b"push")?;
    assert_eq!(h.frames, [b"push".as_slice()]);
    h.push(0, 0, false, b"l0-0")?;
    assert_eq!(h.frames, [b"push".as_slice(), b"l0-0", b"l0-1"]);
    assert!(!h.lanes.has_extra(), "lane 0 must not allocate ExtraLanes");

    h.clear();
    for (lane, t1, t0) in [
        (1_u32, b"l1-1".as_slice(), b"l1-0".as_slice()),
        (16, b"l16-1", b"l16-0"),
        (100, b"l100-1", b"l100-0"),
    ] {
        h.push(lane, 1, false, t1)?;
        assert_eq!(h.frames.len(), 0, "lane {lane} emitted out-of-order");
        h.push(lane, 0, false, t0)?;
        assert_eq!(h.frames, [t0, t1]);
        h.clear();
    }
    assert!(h.lanes.has_extra());
    Ok(())
}

#[test]
fn writer_idle_shrink_releases_oversized_buffers_and_keeps_small_ones() {
    let mut frames: Vec<Vec<u8>> = Vec::with_capacity(64);
    let mut coalesce: Vec<u8> = Vec::with_capacity(8192);
    coalesce.extend_from_slice(&[1_u8; 64]);
    let mut written = Vec::with_capacity(64);
    shrink_idle_writer_vecs(&mut frames, &mut coalesce, &mut written);
    assert_eq!(
        (frames.capacity(), coalesce.capacity(), written.capacity()),
        (0, 0, 0)
    );

    let (mut sf, mut sc, mut sw) = (
        Vec::with_capacity(8),
        Vec::with_capacity(512),
        Vec::with_capacity(8),
    );
    shrink_idle_writer_vecs(&mut sf, &mut sc, &mut sw);
    assert_eq!((sf.capacity(), sc.capacity(), sw.capacity()), (8, 512, 8));
}

fn rt() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?)
}

#[test]
fn push_registry_is_lazy_until_valid_subscribe() -> TestResult {
    rt()?.block_on(async {
        let svc = Arc::new(TrackingService {
            cancelled: Arc::new(AtomicBool::new(false)),
        });
        let (mut ctx, budget) = (make_context(svc), make_budget());
        let (outgoing, mut rx) = unbounded_channel();
        let mut neg = Negotiated::default();

        // Non-push, unknown credit, and invalid subscribe never allocate Registry.
        let mut credit = vec![0xA2];
        credit.extend_from_slice(&1_u64.to_be_bytes());
        credit.extend_from_slice(&4_u32.to_be_bytes());
        let bad_sub = encode_subscribe_body(0, 1, 1)?;
        let cases = [
            (Opcode::Ping, 0, &[][..]),
            (
                Opcode::FlowPushCredit,
                FLAG_CUSTOM_PAYLOAD,
                credit.as_slice(),
            ),
            (
                Opcode::FlowPushSubscribe,
                FLAG_CUSTOM_PAYLOAD,
                bad_sub.as_slice(),
            ),
        ];
        for (i, (op, flags, body)) in cases.into_iter().enumerate() {
            let target = (&outgoing, &budget);
            dispatch_one(
                &mut ctx,
                &mut neg,
                target,
                (op.code(), flags, u64::try_from(i)?),
                body,
            )?;
            assert!(ctx.subscriptions.is_none());
        }

        // First valid subscribe allocates Registry lazily; cancel_all drains cleanly.
        let ok_sub = encode_subscribe_body(7, 0, 2)?;
        let ok_meta = (Opcode::FlowPushSubscribe.code(), FLAG_CUSTOM_PAYLOAD, 4);
        dispatch_one(&mut ctx, &mut neg, (&outgoing, &budget), ok_meta, &ok_sub)?;
        let reg = ctx.subscriptions.as_ref().ok_or("expected lazy Registry")?;
        assert_eq!(reg.len(), 1);
        assert!(!budget.idle());

        reg.cancel_all();
        assert_eq!(reg.len(), 0);
        ctx.subscriptions = None;
        while rx.try_recv().is_ok() {}
        assert!(budget.idle());
        Ok(())
    })
}

#[test]
fn connection_disconnect_cancels_active_push_subscriptions() -> TestResult {
    rt()?.block_on(async {
        let cancelled = Arc::new(AtomicBool::new(false));
        let svc = Arc::new(TrackingService {
            cancelled: Arc::clone(&cancelled),
        });
        let (mut client, server) = duplex(16 * 1024);
        let (server_read, server_write) = tokio::io::split(server);
        let conn = tokio::spawn(run(server_read, server_write, make_context(svc), None));

        let body = encode_subscribe_body(11, 2, 2)?;
        let sub = encode_frame(
            0,
            Opcode::FlowPushSubscribe.code(),
            FLAG_CUSTOM_PAYLOAD,
            10,
            &body,
        )?;
        client.write_all(&sub).await?;
        let mut hdr = [0_u8; 24];
        client.read_exact(&mut hdr).await?;
        let body_len = u32::from_be_bytes(hdr.get(20..24).ok_or("short header")?.try_into()?);
        let mut reply_body = vec![0_u8; usize::try_from(body_len)?];
        client.read_exact(&mut reply_body).await?;
        assert_eq!(reply_body.get(..2), Some([0_u8, 0_u8].as_slice()));

        drop(client);
        tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .map_err(|_| "connection::run did not exit on disconnect")??;
        tokio::time::timeout(Duration::from_secs(1), async {
            while !cancelled.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|_| "push subscription was not cancelled on disconnect")?;
        Ok(())
    })
}
