use super::{Slab, SlotId};

/// A slab that grows leaves the Flows it has where they are and sets aside
/// one block at most (ADR-054): one array that doubles copies them all, so
/// that it held three times their bytes at once, on every shard at about the
/// same count, while their requests waited.
#[test]
fn a_growing_slab_moves_nothing_and_sets_one_block_aside() {
    let mut slab = Slab::default();
    let at = |slab: &Slab<u32>, id: SlotId| slab.get(id).map(std::ptr::from_ref);
    let mut early = None;
    for number in 0..100_000_u32 {
        let id = slab.insert(number);
        if number == 5_000 {
            early = Some((id, at(&slab, id)));
        }
        let (capacity, held) = (slab.capacity(), slab.len());
        assert!(
            capacity <= (2 * held).max(4).min(held + 4_096),
            "{capacity} slots for {held} Flows"
        );
    }
    let still = early.map(|(id, _)| (id, at(&slab, id)));
    assert_eq!(still, early, "a Flow moved");
    assert!(
        slab.iter().copied().eq(0..100_000),
        "in the order they came"
    );
}

/// A slab whose last Flows left gives back the blocks they were in, and the
/// next ones find room again.
#[test]
fn a_trimmed_slab_gives_its_empty_blocks_back() {
    let mut slab = Slab::default();
    let ids: Vec<SlotId> = (0..20_000_u32).map(|number| slab.insert(number)).collect();
    for id in ids.iter().skip(4_100) {
        assert!(slab.discard(*id));
    }
    slab.trim_trailing();
    assert_eq!((slab.capacity(), slab.free_len()), (8_192, 0));
    for id in ids.iter().take(4_100).skip(10) {
        assert!(slab.discard(*id));
    }
    slab.trim_trailing();
    assert!(slab.capacity() < 64, "{}", slab.capacity());
    for number in 10..20_000 {
        slab.insert(number);
    }
    assert!(slab.iter().copied().eq(0..20_000));
}
