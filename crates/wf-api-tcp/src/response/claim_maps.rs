//! Direct wire encoder for typed-map `FLOW.CLAIM_DUE` / `FLOW.RECLAIM` replies
//! with `return: "jobs"` directly from [`PackedClaimedFlows`], matching
//! `claim::reply(ClaimReturn::Jobs, ...)` byte-for-byte without building
//! intermediate `View` / `Term::Map` trees.

use wf_application::commands::queue::{PackedClaimedFlows, PackedClaimedItem};

use crate::codec::{put_bin, put_len};

use super::{ReplyTooLong, STATUS_OK};

const RUNNING: &[u8] = b"running";

fn put_map_bin(key: &[u8], value: &[u8], out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(4);
    put_bin(value, out)?;
    Ok(())
}

fn put_map_int(key: &[u8], value: i64, out: &mut Vec<u8>) -> Result<(), ReplyTooLong> {
    put_bin(key, out)?;
    out.push(3);
    out.extend_from_slice(&value.to_be_bytes());
    Ok(())
}

fn write_job_map(
    flow_type: &[u8],
    flows: &PackedClaimedFlows,
    item: &PackedClaimedItem,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    out.push(6);
    put_len(7, out)?;
    put_map_bin(b"id", flows.item_id(item), out)?;
    put_map_bin(b"type", flow_type, out)?;
    put_map_bin(b"state", RUNNING, out)?;
    put_map_bin(b"run_state", flows.item_run_state(item), out)?;
    put_map_bin(b"partition_key", flows.item_partition(item), out)?;
    put_map_bin(b"lease_token", flows.item_lease_token(item), out)?;
    put_map_int(
        b"fencing_token",
        i64::try_from(item.fence).unwrap_or(i64::MAX),
        out,
    )?;
    Ok(())
}

/// Appends a typed `return: "jobs"` claim reply directly from
/// [`PackedClaimedFlows`] into `out`.
pub(super) fn encode_typed_claim_job_maps(
    flow_type: &[u8],
    flows: &PackedClaimedFlows,
    out: &mut Vec<u8>,
) -> Result<(), ReplyTooLong> {
    let per_item_overhead = 128_usize.saturating_add(flow_type.len());
    let total = flows
        .data
        .len()
        .saturating_add(flows.items.len().saturating_mul(per_item_overhead))
        .saturating_add(8);
    out.reserve(total);
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(5);
    put_len(flows.items.len(), out)?;
    for item in &flows.items {
        write_job_map(flow_type, flows, item, out)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow::Term;
    use wf_application::commands::flow::claim::{ClaimReturn, reply};
    use wf_application::commands::queue::{ClaimedFlow, PackedClaimedFlows};

    use crate::response;

    #[test]
    fn typed_claim_job_maps_matches_generic_claim_reply_byte_for_byte() -> Result<(), String> {
        let mut packed = PackedClaimedFlows::new();
        packed
            .push(b"f1", b"p0", b"tok-1", 4, (b"queued", 0, false))
            .ok_or("push f1")?;
        packed
            .push(b"f2", b"p1", b"tok-2", 9, (b"step_2", 0, false))
            .ok_or("push f2")?;

        let make_record = |id: &str, part: &str, tok: &str, fence: i64, run_state: &str| {
            Term::Map(
                vec![
                    ("id", Term::text(id)),
                    ("type", Term::text("jobs")),
                    ("state", Term::text("running")),
                    ("run_state", Term::text(run_state)),
                    ("partition_key", Term::text(part)),
                    ("lease_token", Term::text(tok)),
                    ("fencing_token", Term::Int(fence)),
                    ("attempts", Term::Int(1)),
                ]
                .into_iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), v))
                .collect(),
            )
        };
        let unpacked = vec![
            ClaimedFlow {
                id: b"f1".to_vec(),
                partition: b"p0".to_vec(),
                lease_token: b"tok-1".to_vec(),
                fence: 4,
                run_state: b"queued".to_vec(),
                priority: 0,
                reclaimed: false,
                record: Some(make_record("f1", "p0", "tok-1", 4, "queued")),
            },
            ClaimedFlow {
                id: b"f2".to_vec(),
                partition: b"p1".to_vec(),
                lease_token: b"tok-2".to_vec(),
                fence: 9,
                run_state: b"step_2".to_vec(),
                priority: 0,
                reclaimed: false,
                record: Some(make_record("f2", "p1", "tok-2", 9, "step_2")),
            },
        ];

        let mut fast = Vec::new();
        response::typed_claim_job_maps_into(b"jobs", &packed, &mut fast)
            .map_err(|_| "encode fast failed".to_owned())?;
        let generic = response::term(&reply(ClaimReturn::Jobs, unpacked))
            .map_err(|_| "encode generic failed".to_owned())?;
        assert_eq!(fast, generic);
        Ok(())
    }
}
