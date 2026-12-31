//! A pack that is written again has every other Flow as it was.

use wf_archive::pack::{Filter, Index, PackError, Rest, Taken, index_without, without};

use super::{TestResult, find, flows_of, pack};

const COUNT: u64 = 120;

/// Whether `flow` is one of partition `3`.
fn out(flow: &Taken) -> bool {
    flow.partition == b"3"
}

#[test]
fn a_pack_is_written_again_without_some_of_its_flows() -> TestResult {
    for seed in 1..=4 {
        let all = flows_of(seed, COUNT);
        let Rest { packed, gone } = without(&pack(&all)?.data, COUNT, out)?;
        let packed = packed.ok_or("there are others")?;
        let (left_out, others): (Vec<_>, Vec<_>) = all.into_iter().partition(out);
        assert_eq!(gone, u64::try_from(left_out.len())?);
        // As if they had never been in it.
        assert_eq!(packed, pack(&others)?, "seed {seed}");
        for flow in &left_out {
            assert_eq!(find(&packed, &flow.partition, &flow.id)?, None);
        }
    }
    Ok(())
}

#[test]
fn a_pack_that_has_nothing_else_has_no_rest() -> TestResult {
    let all = flows_of(5, COUNT);
    let packed = pack(&all)?;
    let rest = Rest {
        packed: None,
        gone: COUNT,
    };
    assert_eq!(without(&packed.data, COUNT, |_| true)?, rest);
    assert_eq!(index_without(Index::read(&packed.index)?, |_| true)?, rest);
    Ok(())
}

/// One that lost its last blocks reads well as far as it goes: written again it
/// would have fewer Flows than anybody was told.
#[test]
fn a_pack_that_has_fewer_flows_than_it_had_is_damaged() -> TestResult {
    let packed = pack(&flows_of(6, COUNT))?;
    let index = Index::read(&packed.index)?;
    let places = index
        .entries()
        .iter()
        .filter_map(|entry| index.place(entry));
    let last = places.map(|place| place.from).max().ok_or("no block")?;
    let cut = packed.data.get(..usize::try_from(last)?).ok_or("short")?;
    assert_eq!(without(cut, COUNT, out), Err(PackError::Damaged));
    assert_eq!(
        without(&packed.data, COUNT + 1, out),
        Err(PackError::Damaged)
    );
    let mut changed = packed.data.clone();
    if let Some(byte) = changed.last_mut() {
        *byte ^= 1;
    }
    assert_eq!(without(&changed, COUNT, out), Err(PackError::Damaged));
    Ok(())
}

/// Where the Flows were is the same, for whoever puts them back.
#[test]
fn an_index_is_written_again_when_the_flows_themselves_are_gone() -> TestResult {
    let all = flows_of(7, COUNT);
    let whole = pack(&all)?;
    let index = Index::read(&whole.index)?;
    let Rest { packed, gone } = index_without(index.clone(), |entry| entry.partition == b"3")?;
    let packed = packed.ok_or("there are others")?;
    let others: Vec<_> = all.into_iter().filter(|flow| !out(flow)).collect();
    assert_eq!(gone + u64::try_from(others.len())?, COUNT);
    let read = Index::read(&packed.index)?;
    let kept = index.entries().iter().filter(|e| e.partition != b"3");
    assert_eq!(read.entries(), kept.cloned().collect::<Vec<_>>());
    let filter = Filter::read(&packed.index)?;
    for flow in &others {
        assert!(filter.may_have(&flow.partition, &flow.id));
        let entry = read.find(&flow.partition, &flow.id).ok_or("not there")?;
        assert_eq!(read.place(entry), index.place(entry));
        assert_eq!(read.flow_type(entry), flow.flow_type);
    }
    let same = pack(&others)?.summary;
    let told = &packed.summary;
    assert_eq!(packed.data.len(), 0);
    assert_eq!((told.flows, told.data_bytes), (same.flows, 0));
    assert_eq!(told.raw_bytes, same.raw_bytes);
    assert_eq!(told.finished_ms, same.finished_ms);
    assert_eq!(told.index_bytes, u64::try_from(packed.index.len())?);
    assert_eq!(told.filter_bytes, same.filter_bytes);
    Ok(())
}
