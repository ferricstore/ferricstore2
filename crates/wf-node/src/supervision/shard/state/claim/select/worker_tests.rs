//! The worker's name as a claim sees it: `worker_text` is `String::from_utf8_lossy`, byte for byte,
//! and borrows the bytes it was given when they are text.

use std::borrow::Cow;

use super::worker_text;

type TestResult = Result<(), String>;

/// Names of every kind the lossy conversion treats differently: text, a character cut at the end,
/// bytes that start no character, a surrogate, an overlong form, a character above the last one.
fn names() -> Vec<Vec<u8>> {
    let mut names: Vec<Vec<u8>> = [
        &b""[..],
        b"worker-1",
        b"worker-\xC3\xA9",
        b"\xE2\x82\xAC",
        b"\xF0\x9F\x98\x80",
        b"abc\xF0\x9F\x98",
        b"abc\xF0\x9F",
        b"abc\xF0",
        b"abc\xE2\x82",
        b"\xFF",
        b"a\xFFb",
        b"\x80",
        b"\xC0\xAF",
        b"\xED\xA0\x80",
        b"\xF4\x90\x80\x80",
        b"\xC3",
        b"ok\xC3(",
        b"\xF0\x9F\x98\x80\xF0\x9F\x98",
    ]
    .iter()
    .map(|name| name.to_vec())
    .collect();
    for first in 0..=u8::MAX {
        names.push(vec![first]);
        for second in 0..=u8::MAX {
            names.push(vec![first, second]);
        }
    }
    for lead in 0xE0..=0xEF_u8 {
        for second in 0x80..=0xBF_u8 {
            for third in (0x80..=0xBF_u8).step_by(3) {
                names.push(vec![lead, second, third]);
                names.push(vec![b'w', lead, second, third, b'!']);
            }
        }
    }
    for lead in 0xF0..=0xF4_u8 {
        for second in (0x80..=0xBF_u8).step_by(5) {
            for third in (0x80..=0xBF_u8).step_by(7) {
                names.push(vec![lead, second, third]);
                names.push(vec![lead, second, third, 0x80]);
                names.push(vec![lead, second, third, 0xBF]);
            }
        }
    }
    names
}

#[test]
fn a_worker_name_is_what_the_lossy_conversion_makes_of_it() -> TestResult {
    for name in names() {
        let lossy = String::from_utf8_lossy(&name);
        let text = worker_text(&name);
        if text.as_ref() != lossy.as_bytes() {
            return Err(format!(
                "{name:?}: {text:?}, the lossy conversion {lossy:?}"
            ));
        }
        let valid = std::str::from_utf8(&name).is_ok();
        if matches!(text, Cow::Borrowed(_)) != valid {
            return Err(format!("{name:?}: borrowed is not {valid}"));
        }
        if valid && text.as_ptr() != name.as_ptr() {
            return Err(format!("{name:?}: text was copied"));
        }
    }
    Ok(())
}
