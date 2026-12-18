//! Standard base64 with padding (RFC 4648 section 4), as the
//! `ferricstore-json-v1` envelope carries binaries.

#[cfg(test)]
mod tests;

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Appends `bytes` as padded base64.
pub(crate) fn encode(bytes: &[u8], out: &mut Vec<u8>) {
    out.reserve(bytes.len().div_ceil(3).saturating_mul(4));
    for chunk in bytes.chunks(3) {
        let [a, b, c] = [0, 1, 2].map(|at| chunk.get(at).copied().unwrap_or(0));
        let bits = u32::from(a) << 16 | u32::from(b) << 8 | u32::from(c);
        for (index, shift) in [18_u32, 12, 6, 0].into_iter().enumerate() {
            if index <= chunk.len() {
                let six = usize::try_from(bits >> shift & 0x3F).unwrap_or(0);
                out.push(ALPHABET.get(six).copied().unwrap_or(b'A'));
            } else {
                out.push(b'=');
            }
        }
    }
}

/// The six bits a letter stands for.
fn six(letter: u8) -> Option<u32> {
    let value = match letter {
        b'A'..=b'Z' => letter.wrapping_sub(b'A'),
        b'a'..=b'z' => letter.wrapping_sub(b'a').wrapping_add(26),
        b'0'..=b'9' => letter.wrapping_sub(b'0').wrapping_add(52),
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    };
    Some(u32::from(value))
}

/// Padded base64 read back, as Elixir's `Base.decode64/1` reads it: whole
/// groups of four letters, padding only at the end. `None` for anything
/// else.
pub(crate) fn decode(text: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len().saturating_mul(3) / 4);
    let (groups, rest) = text.as_chunks::<4>();
    if !rest.is_empty() {
        return None;
    }
    let count = groups.len();
    for (index, &[a, b, c, d]) in groups.iter().enumerate() {
        let last = index.saturating_add(1) == count;
        let padding = match (c, d) {
            (b'=', b'=') if last => 2,
            (_, b'=') if last => 1,
            _ => 0,
        };
        let c = if padding == 2 { b'A' } else { c };
        let d = if padding >= 1 { b'A' } else { d };
        let bits = six(a)? << 18 | six(b)? << 12 | six(c)? << 6 | six(d)?;
        let [_, first, second, third] = bits.to_be_bytes();
        out.push(first);
        if padding < 2 {
            out.push(second);
        }
        if padding < 1 {
            out.push(third);
        }
    }
    Some(out)
}
