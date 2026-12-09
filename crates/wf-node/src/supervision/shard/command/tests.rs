//! A change's record is encoded into a buffer of its exact size, so a big
//! value waiting to be written takes its own bytes and no more (ADR-032),
//! and still reads back as the change.

use wf_application::commands::kv::{Change, Value};
use wf_application::commands::queue::Partition;

use super::super::sink;
use super::Logged;

const BIG: usize = 2 * 1024 * 1024;

fn partition() -> Partition {
    Partition::parse(b"tenant")
}

fn big() -> Vec<u8> {
    vec![7_u8; BIG]
}

fn create() -> Logged {
    Logged::Create {
        now: 1,
        partition: partition(),
        id: b"flow-1".to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"ready".to_vec(),
        run_at: Some(5),
        payload: Some(big()),
        priority: 2,
    }
}

fn put() -> Logged {
    Logged::Put {
        partition: partition(),
        image: big(),
    }
}

/// One change of each kind, every value field big.
fn changes() -> Vec<Logged> {
    vec![
        create(),
        Logged::Claim {
            now: 2,
            partition: partition(),
            id: b"flow-1".to_vec(),
            expected_state: b"ready".to_vec(),
            worker: b"worker-1".to_vec(),
            token: b"token-1".to_vec(),
            lease_ms: 30_000,
            reclaim: true,
        },
        Logged::Complete {
            now: 3,
            partition: partition(),
            id: b"flow-1".to_vec(),
            token: b"token-1".to_vec(),
            fence: 4,
            result: Some(big()),
        },
        Logged::Expire {
            now: 4,
            keys: vec![(partition(), b"flow-1".to_vec())],
        },
        Logged::Marker {
            snapshot: 5,
            shard: 2,
        },
        put(),
        Logged::Group(vec![put(), create(), Logged::Group(vec![put()])]),
        Logged::Policy {
            flow_type: b"jobs".to_vec(),
            generation: 3,
            policy: big(),
        },
        Logged::Shared {
            partition: partition(),
            reference: b"ref-1".to_vec(),
            bytes: big(),
            expires_at: Some(9),
        },
        Logged::Governance {
            partition: partition(),
            kind: 1,
            name: b"name".to_vec(),
            value: Some(big()),
        },
        Logged::Key(Change::Set {
            key: b"user:{7}".to_vec(),
            value: Value::bytes(big()),
            expires_at: Some(11),
        }),
        Logged::Key(Change::Set {
            key: b"term".to_vec(),
            value: Value {
                bytes: b"encoded".to_vec(),
                term: true,
            },
            expires_at: None,
        }),
        Logged::Group(vec![
            Logged::Key(Change::Remove {
                key: b"gone".to_vec(),
            }),
            Logged::Key(Change::Expiry {
                key: b"ttl".to_vec(),
                expires_at: None,
            }),
            Logged::Key(Change::Expiry {
                key: b"ttl".to_vec(),
                expires_at: Some(12),
            }),
        ]),
    ]
}

/// A key record with an empty key, a term flag other than 0 or 1, or bytes
/// after it does not read back (ADR-036).
#[test]
fn a_malformed_key_record_is_refused() -> Result<(), String> {
    let set = Logged::Key(Change::Set {
        key: b"k".to_vec(),
        value: Value::bytes(b"v".to_vec()),
        expires_at: None,
    });
    let mut encoded = set.encode().ok_or("not encoded")?;
    let flag = 1 + 4 + 1;
    let mut bad_flag = encoded.clone();
    *bad_flag.get_mut(flag).ok_or("short")? = 2;
    let empty = Logged::Key(Change::Remove { key: Vec::new() })
        .encode()
        .ok_or("not encoded")?;
    encoded.push(0);
    for (name, record) in [("flag", bad_flag), ("empty", empty), ("trailing", encoded)] {
        if Logged::decode(&record).is_some() {
            return Err(format!("{name} record read back"));
        }
    }
    Ok(())
}

#[test]
fn every_change_is_encoded_into_a_buffer_of_its_exact_size() -> Result<(), String> {
    for (kind, change) in changes().into_iter().enumerate() {
        let encoded = change.encode().ok_or("not encoded")?;
        if encoded.capacity() != encoded.len() {
            return Err(format!(
                "change {kind}: {} bytes held in a buffer of {}",
                encoded.len(),
                encoded.capacity()
            ));
        }
        if Logged::decode(&encoded).as_ref() != Some(&change) {
            return Err(format!("change {kind} does not read back"));
        }
    }
    Ok(())
}

#[test]
fn a_rounds_proposal_is_encoded_into_a_buffer_of_its_exact_size() -> Result<(), String> {
    let round = changes();
    let body = sink::proposal(&round).ok_or("not encoded")?;
    if body.capacity() != body.len() {
        return Err(format!(
            "{} bytes held in a buffer of {}",
            body.len(),
            body.capacity()
        ));
    }
    let records = sink::records(&body).ok_or("no records")?;
    let decoded: Option<Vec<Logged>> = records
        .iter()
        .map(|record| Logged::decode(record))
        .collect();
    if decoded != Some(round) {
        return Err("the proposal does not read back as the round".into());
    }
    Ok(())
}
