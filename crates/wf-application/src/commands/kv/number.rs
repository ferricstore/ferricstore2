//! Numbers in string values and arguments, read and written as Elixir does
//! (ADR-036): integers in strict decimal within 64 bits; floats as Elixir's
//! `Float.parse` takes them whole, finite only, and written as the shortest
//! digits that read back as the same float, in plain decimal notation.

/// A strict decimal 64-bit integer: an optional `-` or `+`, then digits.
pub(super) fn integer(text: &[u8]) -> Option<i64> {
    let text = std::str::from_utf8(text).ok()?;
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// A finite float as Elixir's `Float.parse` reads a whole argument: an
/// optional sign, digits, an optional fraction with digits, and an optional
/// exponent with digits. `inf`, `nan`, `.5` and `5.` are refused.
pub(super) fn float(text: &[u8]) -> Option<f64> {
    let unsigned = text.strip_prefix(b"-").or_else(|| text.strip_prefix(b"+"));
    let mut rest = unsigned.unwrap_or(text);
    rest = digits(rest)?;
    if let Some(fraction) = rest.strip_prefix(b".") {
        rest = digits(fraction)?;
    }
    if let Some(exponent) = rest.strip_prefix(b"e").or_else(|| rest.strip_prefix(b"E")) {
        let exponent = exponent
            .strip_prefix(b"-")
            .or_else(|| exponent.strip_prefix(b"+"))
            .unwrap_or(exponent);
        rest = digits(exponent)?;
    }
    if !rest.is_empty() {
        return None;
    }
    let value: f64 = std::str::from_utf8(text).ok()?.parse().ok()?;
    value.is_finite().then_some(value)
}

/// What follows at least one leading digit.
fn digits(text: &[u8]) -> Option<&[u8]> {
    let count = text.iter().take_while(|byte| byte.is_ascii_digit()).count();
    (count > 0).then(|| text.get(count..)).flatten()
}

/// The shortest digits that read back as `value`, in plain decimal with no
/// exponent and no trailing `.0`; negative zero is `0`, as Elixir writes an
/// `INCRBYFLOAT` result.
pub(super) fn format_float(value: f64) -> String {
    let text = format!("{value}");
    if text == "-0" { "0".to_owned() } else { text }
}

#[cfg(test)]
mod tests {
    use super::{float, format_float, integer};

    #[test]
    fn integers_are_strict_decimal_in_64_bits() {
        assert_eq!(integer(b"10"), Some(10));
        assert_eq!(integer(b"-10"), Some(-10));
        assert_eq!(integer(b"+7"), Some(7));
        assert_eq!(integer(b"9223372036854775807"), Some(i64::MAX));
        assert_eq!(integer(b"-9223372036854775808"), Some(i64::MIN));
        for bad in [
            &b""[..],
            b"-",
            b" 1",
            b"1 ",
            b"1.0",
            b"1e3",
            b"9223372036854775808",
            b"abc",
            b"0x10",
        ] {
            assert_eq!(integer(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn floats_are_read_whole_and_finite() {
        assert_eq!(float(b"10.5"), Some(10.5));
        assert_eq!(float(b"-1.5e2"), Some(-150.0));
        assert_eq!(float(b"3"), Some(3.0));
        assert_eq!(float(b"+2.5"), Some(2.5));
        assert_eq!(float(b"1E3"), Some(1000.0));
        for bad in [
            &b""[..],
            b"inf",
            b"-inf",
            b"nan",
            b".5",
            b"5.",
            b"1e",
            b"1.5x",
            b"1e400",
        ] {
            assert_eq!(float(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn floats_are_written_plain_and_shortest() {
        assert_eq!(format_float(10.6), "10.6");
        assert_eq!(format_float(3.0), "3");
        assert_eq!(format_float(5200.0), "5200");
        assert_eq!(format_float(1.5e-7), "0.00000015");
        assert_eq!(format_float(1e20), "100000000000000000000");
        assert_eq!(format_float(-0.0), "0");
        assert_eq!(format_float(-2.5), "-2.5");
    }
}
