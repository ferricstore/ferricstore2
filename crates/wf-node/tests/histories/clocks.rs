//! The members' wall clocks, when they run in containers (ADR-045, step 4).
//! Each node runs with libfaketime preloaded, which adds an offset to the
//! wall clock the node reads and leaves its monotonic clock alone. The
//! offset is in a file of the member's, in a directory beside its data
//! directory that its container mounts read-only, and the node reads the
//! file again at most a second or two after it last did. A shift writes the
//! new offset beside the file and renames it into place, so the node never
//! reads half of one; the file outlives the node, so a member started again
//! keeps its clock.
//!
//! The members run in an image made from theirs with Ubuntu's libfaketime
//! package, at a pinned version, built once on each machine.

use std::fs;
use std::path::PathBuf;

use crate::TestResult;
use crate::draws::Draws;
use crate::group::Member;

/// The most seconds a shift moves a member's clock: two hours, far from the
/// seven days a finished Flow is kept for.
pub(crate) const MOST: u64 = 7_200;

/// The version of Ubuntu 24.04's libfaketime package the image installs.
const VERSION: &str = "0.9.10-2.1";

/// libfaketime, where the image links it for the nodes to preload.
const LIBRARY: &str = "/usr/local/lib/libfaketime.so.1";

/// Where a member's container mounts its clock's directory.
const MOUNTED: &str = "/clock";

/// An offset for a shift, in seconds from the host's clock: on the host's
/// clock again a quarter of the time; else ahead or behind by seconds (a
/// lease is two), by minutes, or by one to two hours, which takes a
/// member's clock into another hour, the unit its cold files are sealed by.
pub(crate) fn drawn(draws: &mut Draws) -> i64 {
    let (low, high) = match draws.below(4) {
        0 => return 0,
        1 => (1, 10),
        2 => (60, 600),
        _ => (3_600, MOST),
    };
    let span = high.saturating_sub(low).saturating_add(1);
    let size = i64::try_from(low.saturating_add(draws.below(span))).unwrap_or(0);
    if draws.below(2) == 0 { size } else { -size }
}

/// The clock image's name, which names `base`, the members' image, and the
/// package: a new one of either is a new image.
pub(crate) fn image(base: &str) -> String {
    let digest = base.rsplit(':').next().unwrap_or(base);
    let short: String = digest.chars().take(12).collect();
    format!("wf-histories-clock:{short}-libfaketime-{VERSION}")
}

/// What the clock image is built from: `base` and libfaketime, linked
/// where the nodes preload it.
pub(crate) fn recipe(base: &str) -> String {
    format!(
        "FROM {base}\n\
         RUN apt-get update \\\n\
         && apt-get install --yes --no-install-recommends libfaketime={VERSION} \\\n\
         && rm -rf /var/lib/apt/lists/* \\\n\
         && ln -s \"$(dpkg -L libfaketime | grep '/libfaketime.so.1$')\" {LIBRARY}\n"
    )
}

/// The mount of `member`'s clock's directory in its container.
pub(crate) fn mount(member: &Member) -> String {
    format!(
        "type=bind,source={},target={MOUNTED},readonly",
        dir(member).display()
    )
}

/// The words before the node's own that run it on its member's clock:
/// libfaketime preloaded, the offset's file, read again at most a second
/// after it last was, and the monotonic clock left as it is.
pub(crate) fn preload() -> [String; 5] {
    [
        "env".to_owned(),
        format!("LD_PRELOAD={LIBRARY}"),
        format!("FAKETIME_TIMESTAMP_FILE={MOUNTED}/offset"),
        "FAKETIME_CACHE_DURATION=1".to_owned(),
        "FAKETIME_DONT_FAKE_MONOTONIC=1".to_owned(),
    ]
}

/// The directory of `member`'s clock, beside its data directory.
pub(crate) fn dir(member: &Member) -> PathBuf {
    member.dir.with_file_name(format!("m{}-clock", member.id))
}

/// Makes `member`'s clock's directory, with its clock on the host's.
pub(crate) fn prepare(member: &Member) -> TestResult {
    fs::create_dir_all(dir(member))?;
    set(member, 0)
}

/// Sets `member`'s clock `offset` seconds from the host's.
pub(crate) fn set(member: &Member, offset: i64) -> TestResult {
    let dir = dir(member);
    let next = dir.join("offset.next");
    fs::write(&next, format!("{offset:+}\n"))?;
    fs::rename(next, dir.join("offset"))?;
    Ok(())
}
