//! Partition naming and slot routing identical to the Elixir server
//! (ADR-011).
//!
//! A Flow created without a partition gets the auto bucket `crc32(id) & 0xFF`,
//! named `__flow_auto__:<bucket>`. A partition's hash tag is `fa:<bucket>`
//! for an auto bucket and `f:` plus the URL-safe base64 of the first 16 bytes
//! of `sha256(name)` otherwise (the data format 2 of a fresh Elixir node,
//! ADR-014); its slot is `crc32(tag) & 1023`, as for any key carrying that
//! tag between braces. Slots map to shards in contiguous ranges, the first
//! `1024 % shards` shards taking one extra slot.

use std::sync::OnceLock;

use sha2::{Digest, Sha256};

/// Number of routing slots.
pub const SLOTS: u16 = 1024;
const AUTO_PREFIX: &[u8] = b"__flow_auto__:";
const BASE64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// The 256 auto buckets' names and slots, built once: every record a shard
/// logs or snapshots and every claim it answers names its partition, and
/// formatting the bucket each time was 3% of busy CPU (ADR-015).
struct AutoBuckets {
    names: [Vec<u8>; 256],
    tags: [String; 256],
    slots: [u16; 256],
}

fn auto_buckets() -> &'static AutoBuckets {
    static BUCKETS: OnceLock<AutoBuckets> = OnceLock::new();
    BUCKETS.get_or_init(|| {
        let bucket = |index: usize| u8::try_from(index).unwrap_or(u8::MAX);
        let tags: [String; 256] = std::array::from_fn(|index| format!("fa:{}", bucket(index)));
        let slots = std::array::from_fn(|index| {
            tags.get(index)
                .map_or(0, |tag| slot_for_tag(tag.as_bytes()))
        });
        AutoBuckets {
            names: std::array::from_fn(|index| {
                let mut name = AUTO_PREFIX.to_vec();
                name.extend_from_slice(bucket(index).to_string().as_bytes());
                name
            }),
            tags,
            slots,
        }
    })
}

fn b64_char(index: u8) -> u8 {
    BASE64URL
        .get(usize::from(index & 0x3F))
        .copied()
        .unwrap_or(b'A')
}

fn b64_triple(a: u8, b: u8, c: u8) -> [u8; 4] {
    [
        b64_char(a.wrapping_shr(2)),
        b64_char((a & 0x03).wrapping_shl(4) | b.wrapping_shr(4)),
        b64_char((b & 0x0F).wrapping_shl(2) | c.wrapping_shr(6)),
        b64_char(c & 0x3F),
    ]
}

/// Number of lock-free direct-mapped named-partition cache slots.
const NAMED_CACHE_SLOTS: usize = 1024;
/// Maximum named-partition length cached (keeps process-wide cache <= ~128 KiB).
const NAMED_CACHE_MAX_LEN: usize = 128;

struct CachedNamed {
    name: Box<[u8]>,
    tag: [u8; 24],
    slot: u16,
}

fn named_cache() -> &'static [OnceLock<CachedNamed>] {
    static CACHE: OnceLock<Box<[OnceLock<CachedNamed>; NAMED_CACHE_SLOTS]>> = OnceLock::new();
    CACHE
        .get_or_init(|| Box::new(std::array::from_fn(|_| OnceLock::new())))
        .as_slice()
}

fn fnv1a_cache_slot(name: &[u8]) -> usize {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in name {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    usize::try_from((hash ^ hash.wrapping_shr(16)) & 0x3FF).unwrap_or(0)
}

/// Computes (or hits the lock-free direct-mapped cache for) the 24-byte hash
/// tag and 10-bit routing slot of a named partition using a single Acquire load
/// on cache hit with zero mutexes and zero atomic writes.
fn named_tag_and_slot(name: &[u8]) -> ([u8; 24], u16) {
    if name.len() > NAMED_CACHE_MAX_LEN {
        let tag = compute_named_tag_bytes(name);
        return (tag, slot_for_tag(&tag));
    }
    if let Some(cell) = named_cache().get(fnv1a_cache_slot(name)) {
        if let Some(entry) = cell.get() {
            if entry.name.as_ref() == name {
                return (entry.tag, entry.slot);
            }
            let tag = compute_named_tag_bytes(name);
            return (tag, slot_for_tag(&tag));
        }
        let tag = compute_named_tag_bytes(name);
        let slot = slot_for_tag(&tag);
        let _raced = cell.set(CachedNamed {
            name: Box::from(name),
            tag,
            slot,
        });
        return (tag, slot);
    }
    let tag = compute_named_tag_bytes(name);
    (tag, slot_for_tag(&tag))
}

/// The 24-byte hash tag `f:<22-char base64url(sha256(name)[..16])>` on the
/// stack, without heap allocation.
fn compute_named_tag_bytes(name: &[u8]) -> [u8; 24] {
    let digest = Sha256::digest(name);
    let head: [u8; 16] = digest
        .get(..16)
        .and_then(|slice| slice.try_into().ok())
        .unwrap_or([0; 16]);
    let [
        b0,
        b1,
        b2,
        b3,
        b4,
        b5,
        b6,
        b7,
        b8,
        b9,
        b10,
        b11,
        b12,
        b13,
        b14,
        b15,
    ] = head;
    let [c0, c1, c2, c3] = b64_triple(b0, b1, b2);
    let [c4, c5, c6, c7] = b64_triple(b3, b4, b5);
    let [c8, c9, c10, c11] = b64_triple(b6, b7, b8);
    let [c12, c13, c14, c15] = b64_triple(b9, b10, b11);
    let [c16, c17, c18, c19] = b64_triple(b12, b13, b14);
    let c20 = b64_char(b15.wrapping_shr(2));
    let c21 = b64_char((b15 & 0x03).wrapping_shl(4));
    [
        b'f', b':', c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17,
        c18, c19, c20, c21,
    ]
}

/// Where a Flow lives. Ordered so per-partition sets can hold whole keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Partition {
    /// A hidden auto bucket for Flows created without a partition.
    Auto(u8),
    /// A client-named partition.
    Named(Vec<u8>),
}

impl Partition {
    /// The partition of a new Flow: the explicit one, or its auto bucket.
    #[must_use]
    pub fn for_new_flow(id: &[u8], explicit: Option<&[u8]>) -> Self {
        explicit.map_or_else(
            || {
                let [bucket, ..] = crc32(id).to_le_bytes();
                Self::Auto(bucket)
            },
            Self::parse,
        )
    }

    /// Recognises canonical auto bucket names (`__flow_auto__:` and 0..=255
    /// without leading zeros) without allocating.
    #[must_use]
    pub fn auto_bucket(name: &[u8]) -> Option<u8> {
        name.strip_prefix(AUTO_PREFIX).and_then(parse_bucket)
    }

    /// Reads a client-supplied partition, recognising canonical auto bucket
    /// names (`__flow_auto__:` and 0 through 255 without leading zeros).
    #[must_use]
    pub fn parse(name: &[u8]) -> Self {
        Self::auto_bucket(name).map_or_else(|| Self::Named(name.to_vec()), Self::Auto)
    }

    /// The name clients see.
    #[must_use]
    pub fn name(&self) -> &[u8] {
        match self {
            Self::Auto(bucket) => auto_buckets()
                .names
                .get(usize::from(*bucket))
                .map_or(&[], Vec::as_slice),
            Self::Named(name) => name,
        }
    }

    /// Appends the hash tag of the partition's keys (without braces) to `out`.
    pub fn write_tag(&self, out: &mut Vec<u8>) {
        match self {
            Self::Auto(bucket) => {
                if let Some(tag) = auto_buckets().tags.get(usize::from(*bucket)) {
                    out.extend_from_slice(tag.as_bytes());
                }
            }
            Self::Named(name) => out.extend_from_slice(&named_tag_and_slot(name).0),
        }
    }

    /// The hash tag of the partition's keys, without the braces.
    #[must_use]
    pub fn tag(&self) -> String {
        match self {
            Self::Auto(bucket) => auto_buckets()
                .tags
                .get(usize::from(*bucket))
                .cloned()
                .unwrap_or_else(|| format!("fa:{bucket}")),
            Self::Named(name) => {
                String::from_utf8(named_tag_and_slot(name).0.to_vec()).unwrap_or_default()
            }
        }
    }

    /// The routing slot, 0 through 1023.
    #[must_use]
    pub fn slot(&self) -> u16 {
        match self {
            Self::Auto(bucket) => auto_buckets()
                .slots
                .get(usize::from(*bucket))
                .copied()
                .unwrap_or_else(|| slot_for_tag(self.tag().as_bytes())),
            Self::Named(name) => named_tag_and_slot(name).1,
        }
    }

    /// The routing slot for a raw partition name without allocating.
    #[must_use]
    pub fn slot_of_bytes(name: &[u8]) -> u16 {
        if let Some(bucket) = Self::auto_bucket(name) {
            Self::Auto(bucket).slot()
        } else {
            named_tag_and_slot(name).1
        }
    }
}

/// The slot of a key whose hash tag is `tag`.
#[must_use]
pub fn slot_for_tag(tag: &[u8]) -> u16 {
    let [low, high, _, _] = (crc32(tag) & 0x3FF).to_le_bytes();
    u16::from_le_bytes([low, high])
}

/// The shard owning `slot` when the slots are split over `shards` shards;
/// `None` for an out-of-range slot or a shard count of 0 or above 1024.
#[must_use]
pub fn shard_for_slot(slot: u16, shards: u16) -> Option<u16> {
    if shards == 0 || shards > SLOTS || slot >= SLOTS {
        return None;
    }
    let per = SLOTS.checked_div(shards)?;
    let extra = SLOTS.checked_rem(shards)?;
    let wide_width = per.checked_add(1)?;
    let wide = extra.checked_mul(wide_width)?;
    if slot < wide {
        slot.checked_div(wide_width)
    } else {
        extra.checked_add(slot.checked_sub(wide)?.checked_div(per)?)
    }
}

/// Canonical decimal 0 through 255 without leading zeros.
fn parse_bucket(digits: &[u8]) -> Option<u8> {
    if digits.is_empty() || digits.len() > 3 || (digits.len() > 1 && digits.first() == Some(&b'0'))
    {
        return None;
    }
    digits.iter().try_fold(0_u8, |value, digit| {
        let digit = digit.is_ascii_digit().then(|| digit.wrapping_sub(b'0'))?;
        value.checked_mul(10)?.checked_add(digit)
    })
}

/// CRC-32 (IEEE, as zlib and Erlang's `crc32/1`), hardware-accelerated
/// (ADR-015; the bit-by-bit loop it replaces was 2% of busy CPU).
fn crc32(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

const fn decode_base64url_byte(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte.wrapping_sub(b'A')),
        b'a'..=b'z' => Some(byte.wrapping_sub(b'a').wrapping_add(26)),
        b'0'..=b'9' => Some(byte.wrapping_sub(b'0').wrapping_add(52)),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    }
}

/// Whether `text` is valid URL-safe base64 without padding (exact match with
/// `base64url_decode(text).is_some()` without heap allocation).
pub(crate) fn base64url_valid(text: &[u8]) -> bool {
    // The bits of the last character that belong to no byte.
    let spare = match text.len().checked_rem(4) {
        Some(0) => 0,
        Some(2) => 0b1111,
        Some(3) => 0b11,
        _ => return false,
    };
    let mut last = 0;
    text.iter().all(|&character| {
        decode_base64url_byte(character).is_some_and(|value| {
            last = value;
            true
        })
    }) && last & spare == 0
}

/// Decodes base64 with the URL-safe alphabet and no padding; `None` for
/// other characters, a dangling sextet, or bits after the last byte: each
/// text of bytes has one form.
pub(crate) fn base64url_decode(text: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len().saturating_mul(3) / 4);
    let mut buffer = 0_u32;
    let mut bits = 0_u32;
    for &character in text {
        let value = decode_base64url_byte(character)?;
        buffer = buffer.wrapping_shl(6) | u32::from(value);
        bits = bits.saturating_add(6);
        if bits >= 8 {
            bits = bits.saturating_sub(8);
            let [byte, ..] = buffer.wrapping_shr(bits).to_le_bytes();
            out.push(byte);
        }
    }
    let spare = buffer & 1_u32.wrapping_shl(bits).wrapping_sub(1);
    (bits < 6 && spare == 0).then_some(out)
}

/// Appends URL-safe unpadded base64 of `bytes` directly into `out`.
pub(crate) fn write_base64url_nopad(bytes: &[u8], out: &mut Vec<u8>) {
    out.reserve(bytes.len().div_ceil(3).saturating_mul(4));
    let (whole, rest) = bytes.as_chunks::<3>();
    for &[first, second, third] in whole {
        out.extend_from_slice(&b64_triple(first, second, third));
    }
    match *rest {
        [first] => {
            let [one, two, _, _] = b64_triple(first, 0, 0);
            out.extend_from_slice(&[one, two]);
        }
        [first, second] => {
            let [one, two, three, _] = b64_triple(first, second, 0);
            out.extend_from_slice(&[one, two, three]);
        }
        _ => {}
    }
}

/// Base64 with the URL-safe alphabet and no padding.
pub(crate) fn base64url_nopad(bytes: &[u8]) -> String {
    let capacity = bytes
        .len()
        .saturating_mul(4)
        .saturating_add(2)
        .checked_div(3)
        .unwrap_or(0);
    let mut out = Vec::with_capacity(capacity);
    write_base64url_nopad(bytes, &mut out);
    String::from_utf8(out).unwrap_or_default()
}

#[cfg(test)]
mod tests;
