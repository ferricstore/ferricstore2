use std::sync::Arc;

use super::super::ClaimedFlow;
use super::{
    ByteSpan, CompleteFlow, CreateFlows, NewFlow, PackedClaimedFlows, PackedCompleteFlows,
    PackedCompleteItem, PackedCreateFlows, PackedCreateItem,
};
use crate::authorization::keys;

#[test]
fn packed_create_flows_round_trips_and_extracts_acl_keys() {
    let data: Arc<[u8]> = Arc::from(b"orderqueuedbatch-p1id-1item-p2pay-1id-2".as_slice());
    let packed = PackedCreateFlows {
        data,
        flow_type: ByteSpan::new(0, 5),
        state: ByteSpan::new(5, 6),
        partition: Some(ByteSpan::new(11, 8)),
        run_at_ms: Some(42),
        priority: 1,
        items: vec![
            PackedCreateItem {
                id: ByteSpan::new(19, 4),
                partition: Some(ByteSpan::new(23, 7)),
                payload: Some(ByteSpan::new(30, 5)),
            },
            PackedCreateItem {
                id: ByteSpan::new(35, 4),
                partition: None,
                payload: None,
            },
        ],
    };
    assert_eq!(
        keys::created_packed(&packed),
        vec![b"item-p2".as_slice(), b"batch-p1".as_slice()]
    );
    let unpacked = packed.into_unpacked();
    assert_eq!(
        unpacked,
        CreateFlows {
            flow_type: b"order".to_vec(),
            state: b"queued".to_vec(),
            run_at_ms: Some(42),
            priority: 1,
            flows: vec![
                NewFlow {
                    id: b"id-1".to_vec(),
                    partition: Some(b"item-p2".to_vec()),
                    payload: Some(b"pay-1".to_vec()),
                },
                NewFlow {
                    id: b"id-2".to_vec(),
                    partition: Some(b"batch-p1".to_vec()),
                    payload: None,
                },
            ],
        }
    );
}

#[test]
fn packed_complete_flows_round_trips_and_extracts_acl_keys() {
    let data: Arc<[u8]> = Arc::from(b"batch-pid-1tok-1id-2own-ptok-2res-2".as_slice());
    let packed = PackedCompleteFlows {
        data,
        partition: Some(ByteSpan::new(0, 7)),
        items: vec![
            PackedCompleteItem {
                id: ByteSpan::new(7, 4),
                partition: None,
                lease_token: ByteSpan::new(11, 5),
                fence: 3,
                result: None,
            },
            PackedCompleteItem {
                id: ByteSpan::new(16, 4),
                partition: Some(ByteSpan::new(20, 5)),
                lease_token: ByteSpan::new(25, 5),
                fence: 7,
                result: Some(ByteSpan::new(30, 5)),
            },
        ],
    };
    assert_eq!(
        keys::completed_packed(&packed),
        vec![b"batch-p".as_slice(), b"own-p".as_slice()]
    );
    let unpacked = packed.into_unpacked();
    assert_eq!(
        unpacked,
        vec![
            CompleteFlow {
                id: b"id-1".to_vec(),
                partition: Some(b"batch-p".to_vec()),
                lease_token: b"tok-1".to_vec(),
                fence: 3,
                result: None,
            },
            CompleteFlow {
                id: b"id-2".to_vec(),
                partition: Some(b"own-p".to_vec()),
                lease_token: b"tok-2".to_vec(),
                fence: 7,
                result: Some(b"res-2".to_vec()),
            },
        ]
    );
}

#[test]
fn packed_claimed_flows_push_append_and_round_trip() {
    let mut first = PackedClaimedFlows::new();
    assert!(
        first
            .push(b"f1", b"p1", b"t1", 1, (b"queued", 0, false))
            .is_some()
    );
    let mut second = PackedClaimedFlows::with_capacity(1, 32);
    assert!(
        second
            .push(b"f2", b"p2", b"t2", 2, (b"retry", 2, true))
            .is_some()
    );
    assert!(first.append(&second).is_some());
    assert_eq!(first.len(), 2);
    let unpacked = first.into_unpacked();
    assert_eq!(
        unpacked,
        vec![
            ClaimedFlow {
                id: b"f1".to_vec(),
                partition: b"p1".to_vec(),
                lease_token: b"t1".to_vec(),
                fence: 1,
                run_state: b"queued".to_vec(),
                priority: 0,
                reclaimed: false,
                record: None,
            },
            ClaimedFlow {
                id: b"f2".to_vec(),
                partition: b"p2".to_vec(),
                lease_token: b"t2".to_vec(),
                fence: 2,
                run_state: b"retry".to_vec(),
                priority: 2,
                reclaimed: true,
                record: None,
            },
        ]
    );
    let repacked = PackedClaimedFlows::from_unpacked(&unpacked);
    assert_eq!(repacked.into_unpacked(), unpacked);
}
