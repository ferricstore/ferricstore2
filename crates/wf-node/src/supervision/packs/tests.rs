//! What the node shows of a pack that was written again (ADR-068, decision 16).

use super::*;

const A: &str = "0192e1a0-1234-7fff-bfff-ffffffffffff";
/// The same, written again and once more.
const A2: &str = "0192e1a0-1234-7fff-bfff-fffffffffff0";
const A3: &str = "0192e1a0-1234-7fff-bfff-ffffffffff00";
const B: &str = "0192e1a0-1235-7000-8000-000000000000";

fn pack(class: &str, stored: bool) -> Vec<u8> {
    let pack = Pack {
        stored: stored.then(Stored::default),
        given_up: !stored,
        ..Pack::begin(class, 7)
    };
    pack.encode()
}

fn stored(packs: &Packs) -> Vec<String> {
    let stored = packs.stored(|_, _| true);
    stored.into_iter().map(|(name, _)| name).collect()
}

#[test]
fn of_a_pack_that_is_written_again_one_is_shown_at_any_time() {
    let packs = Packs::default();
    for name in [A, B] {
        packs.show(name.as_bytes(), Some(&pack("audit", true)));
    }
    assert_eq!(stored(&packs), [B, A]);
    // The new one, then the end of the old one: one change of the log.
    packs.show(A2.as_bytes(), Some(&pack("audit", true)));
    assert_eq!(stored(&packs), [B, A2]);
    packs.show(A.as_bytes(), Some(&pack("audit", false)));
    assert_eq!(stored(&packs), [B, A2]);
    packs.show(A3.as_bytes(), Some(&pack("audit", true)));
    packs.show(A2.as_bytes(), Some(&pack("audit", false)));
    assert_eq!(stored(&packs), [B, A3]);
    let shown = [A, A2, A3, B].map(|name| packs.is_stored(name));
    assert_eq!(shown, [false, false, true, true]);
}

/// A Flow that came back remembers the name its pack had then.
#[test]
fn a_pack_is_known_by_every_name_it_had() {
    let packs = Packs::default();
    let has = |class: &str| [A, A2, A3, B].map(|name| packs.has(name.as_bytes(), class));
    assert_eq!(has("audit"), [false; 4]);
    packs.show(A2.as_bytes(), Some(&pack("audit", true)));
    packs.show(A.as_bytes(), Some(&pack("audit", false)));
    assert_eq!(has("audit"), [true, true, true, false]);
    assert_eq!(has("cold"), [false; 4]);
    // One that is given up or only begun has nothing.
    packs.show(A2.as_bytes(), Some(&pack("audit", false)));
    assert_eq!(has("audit"), [false; 4]);
    for none in [&b""[..], b"0192e1a0", b"\xff"] {
        assert!(!packs.has(none, "audit"));
    }
}
