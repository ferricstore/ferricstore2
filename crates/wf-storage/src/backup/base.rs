//! A base's list: what a snapshot needs, a line for each, closed by the
//! SHA-256 of the lines before it.

use std::fmt::Write as _;
use std::path::{Component, Path};

use sha2::{Digest, Sha256};

use super::hex;

const FIRST: &str = "ferricstore2-base 1";
/// A member's (ADR-052).
const MEMBERS_FIRST: &str = "ferricstore2-base 2";

/// One file of a base.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BaseFile {
    /// The SHA-256 of its bytes, in hexadecimal: its name in the backup.
    pub digest: String,
    /// How many bytes of it the base needs.
    pub length: u64,
    /// When it was last written, in nanoseconds since 1970: with its path and
    /// length, how the next base knows a file it holds already.
    pub modified: u64,
    /// Its path in the data directory.
    pub path: String,
}

/// What a base of a group's member holds (ADR-052).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemberBase {
    /// The member's id.
    pub id: u64,
    /// The last entry its snapshot holds; 0 without a snapshot.
    pub entry: u64,
}

/// A snapshot and everything a node needs to open from it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Base {
    /// The data directory's id.
    pub id: String,
    /// The release that wrote it.
    pub release: String,
    /// Which member wrote it; `None` for a lone node's.
    pub member: Option<MemberBase>,
    /// When it was complete, in milliseconds since 1970.
    pub taken: u64,
    /// The node's shard count.
    pub shards: u16,
    /// The snapshot's id; a member's bases are counted instead, as it may
    /// back one snapshot up twice.
    pub snapshot: u64,
    /// The segment its log starts at.
    pub segment: u64,
    /// The segment and length its log has to reach: the snapshot's markers
    /// are before it.
    pub ready: (u64, u64),
    /// Its files.
    pub files: Vec<BaseFile>,
}

/// Whether `path` names a file inside the data directory and fits a line.
fn stays_inside(path: &str) -> bool {
    !path.is_empty()
        && !path.contains('\n')
        && Path::new(path)
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

fn field<'a>(lines: &mut std::str::Lines<'a>, name: &str) -> Option<&'a str> {
    lines.next()?.strip_prefix(name)?.strip_prefix(' ')
}

/// Two numbers with a space between them.
fn pair(text: &str) -> Option<(u64, u64)> {
    let (one, other) = text.split_once(' ')?;
    Some((one.parse().ok()?, other.parse().ok()?))
}

fn file(line: &str) -> Option<BaseFile> {
    let mut parts = line.strip_prefix("file ")?.splitn(4, ' ');
    let digest = parts.next().filter(|digest| {
        digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
    })?;
    let length = parts.next()?.parse().ok()?;
    let modified = parts.next()?.parse().ok()?;
    let path = parts.next().filter(|path| stays_inside(path))?;
    Some(BaseFile {
        digest: digest.to_owned(),
        length,
        modified,
        path: path.to_owned(),
    })
}

impl Base {
    /// The list's text; `None` when a file's path leaves the data directory.
    pub(super) fn encode(&self) -> Option<String> {
        let (segment, length) = self.ready;
        let (first, member) = self.member.map_or((FIRST, String::new()), |member| {
            let line = format!("member {} {}\n", member.id, member.entry);
            (MEMBERS_FIRST, line)
        });
        let mut text = format!(
            "{first}\nid {}\nrelease {}\n{member}taken {}\nshards {}\nsnapshot {}\nsegment {}\n\
             ready {segment} {length}\n",
            self.id, self.release, self.taken, self.shards, self.snapshot, self.segment
        );
        for file in &self.files {
            if !stays_inside(&file.path) {
                return None;
            }
            // Writing to a string does not fail.
            let _written = write!(
                text,
                "file {} {} {} {}",
                file.digest, file.length, file.modified, file.path
            );
            text.push('\n');
        }
        let sum = hex(&Sha256::digest(&text));
        let _written = write!(text, "sum {sum}");
        text.push('\n');
        Some(text)
    }

    /// A list from its text; `None` when it is not whole or not one this
    /// release reads.
    pub(super) fn parse(text: &str) -> Option<Self> {
        let (body, sum) = text.strip_suffix('\n')?.rsplit_once("\nsum ")?;
        let signed = text.get(..body.len().checked_add(1)?)?;
        if hex(&Sha256::digest(signed)) != sum {
            return None;
        }
        let mut lines = body.lines();
        let members = match lines.next()? {
            FIRST => false,
            MEMBERS_FIRST => true,
            _ => return None,
        };
        let id = field(&mut lines, "id")?.to_owned();
        let release = field(&mut lines, "release")?.to_owned();
        let member = if members {
            let (id, entry) = pair(field(&mut lines, "member")?)?;
            Some(MemberBase { id, entry })
        } else {
            None
        };
        let taken = field(&mut lines, "taken")?.parse().ok()?;
        let shards = field(&mut lines, "shards")?.parse().ok()?;
        let snapshot = field(&mut lines, "snapshot")?.parse().ok()?;
        let segment = field(&mut lines, "segment")?.parse().ok()?;
        let ready = pair(field(&mut lines, "ready")?)?;
        Some(Self {
            id,
            release,
            member,
            taken,
            shards,
            snapshot,
            segment,
            ready,
            files: lines.map(file).collect::<Option<_>>()?,
        })
    }
}
