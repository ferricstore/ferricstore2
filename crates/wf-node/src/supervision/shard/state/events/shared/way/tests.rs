//! What two texts have in common is found byte for byte, wherever they differ.

use super::{same_end, same_start};

fn text(length: usize) -> Vec<u8> {
    (0..length)
        .map(|at| u8::try_from(at % 251).unwrap_or(0))
        .collect()
}

#[test]
fn what_is_the_same_at_each_end_is_found_to_the_byte() {
    for length in [0, 1, 63, 64, 65, 127, 128, 200, 321] {
        let left = text(length);
        assert_eq!(
            (same_start(&left, &left), same_end(&left, &left)),
            (length, length)
        );
        for at in 0..length {
            let mut right = left.clone();
            if let Some(byte) = right.get_mut(at) {
                *byte ^= 0x80;
            }
            assert_eq!(same_start(&left, &right), at, "{at} of {length}");
            assert_eq!(same_end(&left, &right), length - at - 1, "{at} of {length}");
            // One of them shorter at the other end.
            let start = right.get(..at).unwrap_or_default();
            let end = right.get(at + 1..).unwrap_or_default();
            assert_eq!(same_start(&left, start), at, "{at} of {length}");
            assert_eq!(same_end(&left, end), length - at - 1, "{at} of {length}");
        }
    }
}
