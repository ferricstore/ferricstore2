//! How a Flow's effects, their ledger, its refusals and its limit credit
//! changed: `0` when it has none of them now, or `1`, the effects that are
//! others by key, how many of the oldest ledger events are gone, the events
//! added, the count of refusals and the credit; or `2` and all of it, as
//! [`Governance::encode`] writes it.

use wf_application::commands::flow::effect::store::{Effect, Event, Kind};
use wf_application::commands::flow::effect::{Credit, Governance, Status};

use super::super::super::command::{Malformed, Reader, bin, optional_bin, optional_u64};
use super::{count, decode_map, encode_map};

const STATUSES: [Status; 4] = [
    Status::Reserved,
    Status::Confirmed,
    Status::Failed,
    Status::Compensated,
];

/// The code of a refusal, after those of the statuses.
const DENIED: u8 = 4;

const fn status_code(status: Status) -> u8 {
    match status {
        Status::Reserved => 0,
        Status::Confirmed => 1,
        Status::Failed => 2,
        Status::Compensated => 3,
    }
}

fn status_of(code: u8) -> Result<Status, Malformed> {
    STATUSES.get(usize::from(code)).copied().ok_or(Malformed)
}

fn encode_effect(out: &mut Vec<u8>, effect: &Effect, _: Option<&Effect>) -> Option<()> {
    out.extend_from_slice(&[1, status_code(effect.status)]);
    for field in [
        &effect.effect_type,
        &effect.flow_type,
        &effect.state,
        &effect.operation_digest,
        &effect.policy_hash,
    ] {
        bin(out, field)?;
    }
    for time in [effect.created_at_ms, effect.updated_at_ms] {
        out.extend_from_slice(&time.to_be_bytes());
    }
    for field in [
        &effect.idempotency_key,
        &effect.external_id,
        &effect.error,
        &effect.reason,
    ] {
        optional_bin(out, field.as_deref())?;
    }
    optional_u64(out, effect.latency_ms);
    Some(())
}

fn decode_effect(
    reader: &mut Reader<'_>,
    mark: u8,
    _: Option<&Effect>,
) -> Result<Effect, Malformed> {
    (mark == 1).then_some(()).ok_or(Malformed)?;
    let status = status_of(reader.u8()?)?;
    let [effect_type, flow_type, state, operation_digest, policy_hash] = texts(reader)?;
    Ok(Effect {
        effect_type,
        flow_type,
        state,
        status,
        operation_digest,
        policy_hash,
        created_at_ms: reader.u64()?,
        updated_at_ms: reader.u64()?,
        idempotency_key: reader.optional_bin()?,
        external_id: reader.optional_bin()?,
        error: reader.optional_bin()?,
        reason: reader.optional_bin()?,
        latency_ms: reader.optional_u64()?,
    })
}

/// The next `N` binaries.
fn texts<const N: usize>(reader: &mut Reader<'_>) -> Result<[Vec<u8>; N], Malformed> {
    let mut texts = [const { Vec::new() }; N];
    for text in &mut texts {
        *text = reader.bin()?.to_vec();
    }
    Ok(texts)
}

fn encode_event(out: &mut Vec<u8>, event: &Event) -> Option<()> {
    out.push(match event.kind {
        Kind::Effect(status) => status_code(status),
        Kind::EffectDenied => DENIED,
    });
    out.extend_from_slice(&event.at_ms.to_be_bytes());
    for field in [
        &event.id,
        &event.effect_key,
        &event.effect_type,
        &event.policy_hash,
    ] {
        bin(out, field)?;
    }
    out.push(u8::from(event.denial.is_some()));
    for part in event.denial.iter().flatten() {
        bin(out, part)?;
    }
    Some(())
}

fn decode_event(reader: &mut Reader<'_>) -> Result<Event, Malformed> {
    let kind = match reader.u8()? {
        DENIED => Kind::EffectDenied,
        code => Kind::Effect(status_of(code)?),
    };
    let at_ms = reader.u64()?;
    let [id, effect_key, effect_type, policy_hash] = texts(reader)?;
    Ok(Event {
        id,
        kind,
        at_ms,
        effect_key,
        effect_type,
        policy_hash,
        denial: match reader.u8()? {
            0 => None,
            1 => Some(texts(reader)?),
            _ => return Err(Malformed),
        },
    })
}

fn encode_credit(out: &mut Vec<u8>, credit: Option<&Credit>) -> Option<()> {
    let Some(credit) = credit else {
        out.push(0);
        return Some(());
    };
    out.push(1);
    bin(out, &credit.scope)?;
    out.extend_from_slice(&credit.shard_id.to_be_bytes());
    bin(out, &credit.reservation_id)
}

fn decode_credit(reader: &mut Reader<'_>) -> Result<Option<Credit>, Malformed> {
    Ok(match reader.u8()? {
        0 => None,
        1 => Some(Credit {
            scope: reader.bin()?.to_vec(),
            shard_id: reader.u64()?,
            reservation_id: reader.bin()?.to_vec(),
        }),
        _ => return Err(Malformed),
    })
}

/// Writes how `now` differs from `was`.
pub(super) fn encode(out: &mut Vec<u8>, [now, was]: [Option<&Governance>; 2]) -> Option<()> {
    let Some(now) = now else {
        out.push(0);
        return Some(());
    };
    let none = Governance::default();
    let was = was.unwrap_or(&none);
    let Some(ledger) = now.ledger.changes(&was.ledger) else {
        out.push(2);
        return bin(out, &now.encode()?);
    };
    out.push(1);
    encode_map(out, (&now.effects, &was.effects), encode_effect)?;
    count(out, ledger.dropped)?;
    count(out, ledger.added.len())?;
    for event in ledger.added {
        encode_event(out, event)?;
    }
    out.extend_from_slice(&now.denials.to_be_bytes());
    encode_credit(out, now.credit.as_ref())
}

/// Reads what [`encode`] wrote, against what the Flow has.
pub(super) fn decode(
    reader: &mut Reader<'_>,
    was: Option<&Governance>,
) -> Result<Option<Governance>, Malformed> {
    match reader.u8()? {
        0 => return Ok(None),
        1 => {}
        2 => return Governance::decode(reader.bin()?).map(Some).ok_or(Malformed),
        _ => return Err(Malformed),
    }
    let mut now = was.cloned().unwrap_or_default();
    decode_map(reader, &mut now.effects, decode_effect)?;
    for _ in 0..u32::from_be_bytes(reader.array()?) {
        now.ledger.drop_oldest().ok_or(Malformed)?;
    }
    for _ in 0..u32::from_be_bytes(reader.array()?) {
        now.ledger.push(decode_event(reader)?);
    }
    now.denials = reader.u64()?;
    now.credit = decode_credit(reader)?;
    Ok(Some(now))
}
