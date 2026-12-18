use wf_application::commands::flow::{Term, term};

use super::{decode, room, write};

/// `value` packed; nothing when it cannot be written.
fn packed(value: &Term) -> Vec<u8> {
    let mut out = Vec::new();
    if write(&mut out, value).is_none() {
        out.clear();
    }
    out
}

fn bin(text: &str) -> Term {
    Term::text(text)
}

#[test]
fn scalars_take_the_smallest_form_as_msgpax_packs_them() {
    for (value, bytes) in [
        (Term::Nil, vec![0xc0]),
        (Term::Bool(false), vec![0xc2]),
        (Term::Bool(true), vec![0xc3]),
        (Term::Int(0), vec![0x00]),
        (Term::Int(127), vec![0x7f]),
        (Term::Int(128), vec![0xcc, 0x80]),
        (Term::Int(255), vec![0xcc, 0xff]),
        (Term::Int(256), vec![0xcd, 0x01, 0x00]),
        (Term::Int(65_535), vec![0xcd, 0xff, 0xff]),
        (Term::Int(65_536), vec![0xce, 0x00, 0x01, 0x00, 0x00]),
        (Term::Int(4_294_967_296), vec![0xcf, 0, 0, 0, 1, 0, 0, 0, 0]),
        (
            Term::Int(i64::MAX),
            vec![0xcf, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        ),
        (Term::Int(-1), vec![0xff]),
        (Term::Int(-32), vec![0xe0]),
        (Term::Int(-33), vec![0xd0, 0xdf]),
        (Term::Int(-128), vec![0xd0, 0x80]),
        (Term::Int(-129), vec![0xd1, 0xff, 0x7f]),
        (Term::Int(-32_769), vec![0xd2, 0xff, 0xff, 0x7f, 0xff]),
        (Term::Int(i64::MIN), vec![0xd3, 0x80, 0, 0, 0, 0, 0, 0, 0]),
        (Term::Float(1.5), vec![0xcb, 0x3f, 0xf8, 0, 0, 0, 0, 0, 0]),
    ] {
        assert_eq!(packed(&value), bytes, "{value:?}");
        assert_eq!(decode(&bytes), Some(value));
    }
}

#[test]
fn text_is_a_string_and_other_bytes_are_binary() {
    assert_eq!(packed(&bin("")), vec![0xa0]);
    assert_eq!(packed(&bin("ok")), vec![0xa2, b'o', b'k']);
    let long = "x".repeat(32);
    let mut expected = vec![0xd9, 32];
    expected.extend_from_slice(long.as_bytes());
    assert_eq!(packed(&bin(&long)), expected);
    let longer = "y".repeat(256);
    assert_eq!(
        packed(&bin(&longer)).get(..3),
        Some(&[0xda, 0x01, 0x00][..])
    );
    let longest = "z".repeat(65_536);
    assert_eq!(
        packed(&bin(&longest)).get(..5),
        Some(&[0xdb, 0, 1, 0, 0][..])
    );
    // Bytes that are not UTF-8 go as binary, as `messagepack_safe` sends them.
    assert_eq!(
        packed(&Term::Bin(vec![0xff, 0xfe])),
        vec![0xc4, 2, 0xff, 0xfe]
    );
    assert_eq!(
        packed(&Term::Bin(vec![0xff; 256])).get(..3),
        Some(&[0xc5, 0x01, 0x00][..])
    );
    assert_eq!(
        packed(&Term::Bin(vec![0xff; 65_536])).get(..5),
        Some(&[0xc6, 0, 1, 0, 0][..])
    );
}

#[test]
fn lists_and_maps_carry_their_counts() {
    let list = Term::List(vec![Term::Int(1), bin("a")]);
    assert_eq!(packed(&list), vec![0x92, 0x01, 0xa1, b'a']);
    let map = term::map(vec![("k", Term::Nil)]);
    assert_eq!(packed(&map), vec![0x81, 0xa1, b'k', 0xc0]);
    let many = Term::List(vec![Term::Nil; 16]);
    assert_eq!(packed(&many).get(..3), Some(&[0xdc, 0x00, 0x10][..]));
    let entries: Vec<(Vec<u8>, Term)> = (0..16_u8).map(|n| (vec![b'a', n], Term::Nil)).collect();
    assert_eq!(
        packed(&Term::Map(entries)).get(..3),
        Some(&[0xde, 0x00, 0x10][..])
    );
    let key = Term::Map(vec![(vec![0xff], Term::Int(1))]);
    assert_eq!(packed(&key), vec![0x81, 0xc4, 1, 0xff, 0x01]);
}

#[test]
fn every_value_round_trips() {
    let value = term::map(vec![
        ("encoding", bin("ferricstore-msgpack-v1")),
        (
            "commands",
            Term::List(vec![
                Term::List(vec![bin("PING")]),
                term::map(vec![
                    ("command", bin("FLOW.CREATE")),
                    ("opcode", Term::Int(0x0201)),
                    (
                        "payload",
                        term::map(vec![
                            ("id", Term::Bin(vec![0, 159, 146, 150])),
                            ("priority", Term::Int(-7)),
                            ("ratio", Term::Float(-0.25)),
                            ("tags", Term::List(vec![Term::Nil, Term::Bool(true)])),
                        ]),
                    ),
                ]),
            ]),
        ),
    ]);
    assert_eq!(decode(&packed(&value)), Some(value));
}

#[test]
fn every_integer_and_float_width_is_read() {
    for (bytes, value) in [
        (vec![0xcc, 0x05], Term::Int(5)),
        (vec![0xcd, 0x00, 0x05], Term::Int(5)),
        (vec![0xce, 0, 0, 0, 5], Term::Int(5)),
        (vec![0xcf, 0, 0, 0, 0, 0, 0, 0, 5], Term::Int(5)),
        (vec![0xd0, 0xfb], Term::Int(-5)),
        (vec![0xd1, 0xff, 0xfb], Term::Int(-5)),
        (vec![0xd2, 0xff, 0xff, 0xff, 0xfb], Term::Int(-5)),
        (
            vec![0xd3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfb],
            Term::Int(-5),
        ),
        (vec![0xca, 0x3f, 0xc0, 0, 0], Term::Float(1.5)),
        (vec![0xd9, 1, b'a'], bin("a")),
        (vec![0xda, 0, 1, b'a'], bin("a")),
        (vec![0xdb, 0, 0, 0, 1, b'a'], bin("a")),
        (vec![0xc4, 1, b'a'], bin("a")),
        (vec![0xc5, 0, 1, b'a'], bin("a")),
        (vec![0xc6, 0, 0, 0, 1, b'a'], bin("a")),
        (vec![0xdc, 0, 1, 0xc0], Term::List(vec![Term::Nil])),
        (vec![0xdd, 0, 0, 0, 1, 0xc0], Term::List(vec![Term::Nil])),
        (
            vec![0xde, 0, 1, 0xa1, b'k', 0xc0],
            term::map(vec![("k", Term::Nil)]),
        ),
        (
            vec![0xdf, 0, 0, 0, 1, 0xc4, 1, b'k', 0xc0],
            term::map(vec![("k", Term::Nil)]),
        ),
    ] {
        assert_eq!(decode(&bytes), Some(value), "{bytes:02x?}");
    }
}

#[test]
fn what_is_not_one_whole_value_of_these_kinds_is_refused() {
    for bad in [
        vec![],                                                           // nothing
        vec![0xc0, 0xc0],                                                 // a second value
        vec![0xc1],                                                       // the unused tag
        vec![0xa2, b'o'],                                                 // a short string
        vec![0xcd, 0x01],                                                 // a short integer
        vec![0x92, 0x01],                                                 // a short list
        vec![0x81, 0xa1, b'k'],                                           // a map without its value
        vec![0x81, 0x01, 0xc0],                                           // an integer key
        vec![0x81, 0xc0, 0xc0],                                           // a nil key
        vec![0xcf, 0x80, 0, 0, 0, 0, 0, 0, 0],                            // past i64
        vec![0xd4, 0x01, 0x00],                                           // fixext 1
        vec![0xd5, 0x01, 0, 0],                                           // fixext 2
        vec![0xd6, 0x01, 0, 0, 0, 0],                                     // fixext 4
        vec![0xd7, 0x01, 0, 0, 0, 0, 0, 0, 0, 0],                         // fixext 8
        vec![0xd8, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], // fixext 16
        vec![0xc7, 0x01, 0x01, 0x00],                                     // ext 8
        vec![0xc8, 0x00, 0x01, 0x01, 0x00],                               // ext 16
        vec![0xc9, 0, 0, 0, 1, 1, 0],                                     // ext 32
        vec![0xdd, 0xff, 0xff, 0xff, 0xff],                               // a list of 4 billion
        vec![0xdf, 0xff, 0xff, 0xff, 0xff],                               // a map of 4 billion
        vec![0xdb, 0xff, 0xff, 0xff, 0xff, b'a'],                         // a string of 4 GiB
    ] {
        assert_eq!(decode(&bad), None, "{bad:02x?}");
    }
}

#[test]
fn nesting_past_the_limit_is_refused() {
    let nested = |depth: usize| {
        let mut bytes = vec![0x91; depth];
        bytes.push(0xc0);
        bytes
    };
    assert!(decode(&nested(super::MAX_DEPTH.saturating_sub(1))).is_some());
    assert_eq!(decode(&nested(super::MAX_DEPTH)), None);
    assert_eq!(decode(&nested(100_000)), None);
}

/// A list may say it holds as many values as the document has bytes left,
/// and so may each list inside it: room made for all of them at once would
/// be many times the document, for values that never come.
#[test]
fn room_is_made_ahead_for_few_values_only() {
    for count in [0, 1, 100, 1_000_000] {
        let held = room::<Term>(count).capacity();
        assert!(
            held <= 256,
            "room for {held} values made for a count of {count}"
        );
        let held = room::<(Vec<u8>, Term)>(count).capacity();
        assert!(
            held <= 256,
            "room for {held} entries made for a count of {count}"
        );
    }
}

#[test]
fn a_list_longer_than_the_room_made_ahead_is_read_whole() {
    let items: Vec<Term> = (0..5_000).map(Term::Int).collect();
    let list = Term::List(items);
    assert_eq!(decode(&packed(&list)), Some(list));
    let entries: Vec<(Vec<u8>, Term)> = (0..5_000_i64)
        .map(|index| (index.to_string().into_bytes(), Term::Int(index)))
        .collect();
    let map = Term::Map(entries);
    assert_eq!(decode(&packed(&map)), Some(map));
}
