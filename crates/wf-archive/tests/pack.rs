//! What goes into a pack comes out of it, and damage is told.

use wf_archive::pack::{Filter, Index, PackError, Packed, Packer, Taken, flow_at, flows};

mod rest;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A small xorshift: the same seeds make the same packs everywhere.
struct Draws(u64);

impl Draws {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.checked_rem(limit).unwrap_or(0)
    }

    fn bytes(&mut self, length: u64) -> Vec<u8> {
        let byte = |draws: &mut Self| u8::try_from(draws.below(256)).unwrap_or(0);
        (0..length).map(|_| byte(self)).collect()
    }
}

/// Flows of three types, some empty and some larger than a block.
fn flows_of(seed: u64, count: u64) -> Vec<Taken> {
    let mut draws = Draws(seed);
    let each = (0..count).map(|number| {
        let length = match draws.below(20) {
            0 => 0,
            1 => 70_000 + draws.below(70_000),
            _ => draws.below(3_000),
        };
        Taken {
            partition: draws.below(5).to_string().into_bytes(),
            id: format!("flow-{number}").into_bytes(),
            flow_type: format!("type-{}", draws.below(3)).into_bytes(),
            state: [&b"completed"[..], b"failed"][usize::from(draws.below(9) == 0)].to_vec(),
            created_at_ms: number,
            finished_at_ms: 1_000 + draws.below(500),
            version: 1 + draws.below(9),
            body: draws.bytes(length),
        }
    });
    each.collect()
}

fn pack(flows: &[Taken]) -> TestResult<Packed> {
    let mut packer = Packer::new();
    for flow in flows {
        packer.add(&flow.flow())?;
    }
    assert_eq!(packer.flows(), flows.len());
    Ok(packer.finish()?)
}

/// The Flow of this key, as a reader of the two objects finds it.
fn find(packed: &Packed, partition: &[u8], id: &[u8]) -> TestResult<Option<Taken>> {
    let index = Index::read(&packed.index)?;
    let Some(entry) = index.find(partition, id) else {
        return Ok(None);
    };
    let place = index.place(entry).ok_or("no block")?;
    let block = packed.data.get(place.range()).ok_or("no bytes")?;
    Ok(Some(flow_at(block, entry)?))
}

#[test]
fn each_flow_is_found_by_its_key_and_is_what_it_was() -> TestResult {
    for seed in 1..=6 {
        let all = flows_of(seed, 120);
        let packed = pack(&all)?;
        let filter = Filter::read(&packed.index)?;
        for flow in &all {
            assert!(filter.may_have(&flow.partition, &flow.id));
            let found = find(&packed, &flow.partition, &flow.id)?;
            assert_eq!(found.as_ref(), Some(flow), "seed {seed}");
        }
        assert_eq!(find(&packed, b"9", b"flow-1")?, None);
        assert_eq!(find(&packed, b"", b"")?, None);
    }
    Ok(())
}

/// What an index says of each Flow is what a list of them tells.
#[test]
fn an_index_tells_what_each_flow_is() -> TestResult {
    let all = flows_of(7, 200);
    let packed = pack(&all)?;
    let index = Index::read(&packed.index)?;
    assert_eq!(index.entries().len(), all.len());
    for entry in index.entries() {
        let flow = all.iter().find(|flow| flow.id == entry.id).ok_or("which")?;
        let told = (index.flow_type(entry), index.state(entry));
        assert_eq!(told, (flow.flow_type.as_slice(), flow.state.as_slice()));
        let times = (entry.created_at_ms, entry.finished_at_ms, entry.version);
        assert_eq!(
            times,
            (flow.created_at_ms, flow.finished_at_ms, flow.version)
        );
    }
    Ok(())
}

#[test]
fn the_summary_says_how_much_there_is_and_from_when() -> TestResult {
    let all = flows_of(8, 90);
    let packed = pack(&all)?;
    let summary = &packed.summary;
    assert_eq!(summary.flows, 90);
    assert_eq!(summary.data_bytes, u64::try_from(packed.data.len())?);
    assert_eq!(summary.index_bytes, u64::try_from(packed.index.len())?);
    let times = || all.iter().map(|flow| flow.finished_at_ms);
    let expected = (times().min(), times().max());
    assert_eq!(
        (Some(summary.finished_ms.0), Some(summary.finished_ms.1)),
        expected
    );
    let mut types = summary.types.clone();
    types.sort();
    assert_eq!(types, [b"type-0", b"type-1", b"type-2"]);
    // The filter is read without the rest.
    let front = usize::try_from(summary.filter_bytes)?;
    let front = packed.index.get(..front).ok_or("short")?;
    assert_eq!(Filter::read(front)?, Filter::read(&packed.index)?);
    Ok(())
}

/// A Flow that changed while a pack was filled is in it twice, and one that was
/// put back and archived again is in two packs: the newest is the one.
#[test]
fn of_two_with_one_key_the_newest_is_found() -> TestResult {
    let mut all = flows_of(9, 3);
    let mut again = all.first().ok_or("none")?.clone();
    again.finished_at_ms += 1_000;
    again.body = b"changed".to_vec();
    all.insert(0, again.clone());
    let packed = pack(&all)?;
    let index = Index::read(&packed.index)?;
    let both = index.of(&again.partition, &again.id).iter();
    let both: Vec<u64> = both.map(|entry| entry.finished_at_ms).collect();
    assert_eq!(both.len(), 2);
    assert!(both.is_sorted(), "{both:?}");
    let found = find(&packed, &again.partition, &again.id)?;
    assert_eq!(found, Some(again));
    Ok(())
}

#[test]
fn flows_of_a_kind_take_less_room_together() -> TestResult {
    let all: Vec<Taken> = (0..500)
        .map(|number| Taken {
            body: format!("to: customer {number}, subject: your order {number}").into_bytes(),
            ..flows_of(1, 1).remove(0)
        })
        .collect();
    let summary = pack(&all)?.summary;
    assert!(summary.data_bytes * 5 < summary.raw_bytes, "{summary:?}");
    Ok(())
}

/// The index can be made again from the Flows alone.
#[test]
fn a_pack_can_be_read_without_its_index() -> TestResult {
    let all = flows_of(10, 150);
    let packed = pack(&all)?;
    let mut read = Vec::new();
    flows(&packed.data, |flow| read.push(flow))?;
    assert_eq!(read, all);
    assert_eq!(pack(&read)?, packed);
    Ok(())
}

#[test]
fn a_filter_says_yes_for_few_that_are_not_there() -> TestResult {
    let all = flows_of(11, 2_000);
    let filter = Filter::read(&pack(&all)?.index)?;
    let absent = (0..10_000).filter(|number| {
        let id = format!("other-{number}");
        filter.may_have(b"1", id.as_bytes())
    });
    let wrong = absent.count();
    assert!(wrong < 200, "{wrong} of 10,000");
    // A partition's end is not an id's start.
    let filter = Filter::of(1, [(&b"ab"[..], &b"c"[..])]);
    assert!(filter.may_have(b"ab", b"c") && !filter.may_have(b"a", b"bc"));
    Ok(())
}

/// Every byte counts: a changed one is told, wherever it is.
#[test]
fn a_changed_byte_is_told() -> TestResult {
    let mut all = flows_of(12, 40);
    for flow in &mut all {
        flow.body.truncate(200);
    }
    let packed = pack(&all)?;
    for at in 0..packed.index.len() {
        let mut index = packed.index.clone();
        *index.get_mut(at).ok_or("short")? ^= 0x10;
        let read = Filter::read(&index).and(Index::read(&index));
        assert!(read.is_err(), "byte {at} of the index");
    }
    for at in 0..packed.data.len() {
        let mut data = packed.data.clone();
        *data.get_mut(at).ok_or("short")? ^= 0x10;
        assert!(flows(&data, drop).is_err(), "byte {at} of the Flows");
    }
    Ok(())
}

#[test]
fn an_object_that_is_cut_short_is_told() -> TestResult {
    let packed = pack(&flows_of(13, 5))?;
    for length in 0..packed.index.len() {
        let short = packed.index.get(..length).ok_or("short")?;
        assert!(Index::read(short).is_err(), "{length}");
    }
    let front = packed.data.get(..packed.data.len() - 1).ok_or("short")?;
    assert_eq!(flows(front, drop), Err(PackError::Damaged));
    assert_eq!(Index::read(b"FS2PIDX\x02"), Err(PackError::Form));
    assert_eq!(flows(b"FS2PACK\x02", drop), Err(PackError::Form));
    assert_eq!(Packer::new().finish().err(), Some(PackError::Full));
    Ok(())
}

/// Packs are kept for years: one of the first form, byte for byte, is read by
/// every release after.
#[test]
fn a_pack_of_the_first_form_is_read() -> TestResult {
    let data = include_bytes!("fixtures/first.fpk");
    let index = include_bytes!("fixtures/first.fpi");
    let mut read = Vec::new();
    flows(data, |flow| read.push(flow))?;
    let mut expected = flows_of(14, 12);
    for flow in &mut expected {
        flow.body.truncate(90);
    }
    assert_eq!(read, expected);
    let filter = Filter::read(index)?;
    let index = Index::read(index)?;
    for flow in &expected {
        assert!(filter.may_have(&flow.partition, &flow.id));
        let entry = index.find(&flow.partition, &flow.id).ok_or("not found")?;
        let place = index.place(entry).ok_or("no block")?;
        let block = data.get(place.range()).ok_or("no bytes")?;
        assert_eq!(&flow_at(block, entry)?, flow);
    }
    Ok(())
}
