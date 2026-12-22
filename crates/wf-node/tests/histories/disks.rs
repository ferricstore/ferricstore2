//! The members' disks, when they run in containers (ADR-045, step 10). Each
//! member's data directory is a file system of its own, ext4 as most Linux
//! hosts have, on an image file its container keeps between starts. A power
//! cut freezes the member's node, shuts the file system down as it is, with
//! nothing more written, and kills the node: what the node wrote and did not
//! sync is lost, new names and new lengths with it, as when a machine loses
//! its power. A kill alone keeps it all, as the kernel still writes it.
//!
//! The container's first process is root's, with the right to mount: it
//! makes the file system if there is none, mounts it, which replays its
//! journal, and becomes the node's own first process as the host's user,
//! with no right left. A disk is named by a number the host keeps in the
//! member's directory; a new number is a new, empty disk.

use std::fs;

use crate::TestResult;
use crate::containers::docker;
use crate::group::Member;
use crate::image;

/// Where a member's container mounts its directory, which names its disk.
const MACHINE: &str = "/machine";

/// What starts a container, before the node's own words: `$0` is the
/// node's user, `uid:gid`, and `$@` those words.
///
/// The kernel unmounts a stopped container's file system after it stopped,
/// so the last start may still hold the image: a second mount beside it
/// would write over it. The mount leaves out the two habits by which ext4
/// writes early what a program renamed or cut without a sync, which other
/// file systems lack, and commits its journal by itself once a minute.
const BOOT: &str = r#"set -e
for loop in $(seq 0 63); do
    [ -b "/dev/loop$loop" ] || mknod "/dev/loop$loop" b 7 "$loop"
done
disk="/disk/$(cat /machine/disk).img"
if [ ! -e "$disk" ]; then
    rm -f /disk/*
    truncate --size 2G /disk/new
    mkfs.ext4 -q -F /disk/new
    mv /disk/new "$disk"
fi
for try in $(seq 1000); do
    [ -z "$(losetup --associated "$disk")" ] && break
    sleep 0.01
done
[ -z "$(losetup --associated "$disk")" ] || { echo "the disk is still held" >&2; exit 1; }
mkdir -p /data
mount -t ext4 -o loop,noauto_da_alloc,commit=60 "$disk" /data
chown "$0" /data
exec setpriv --reuid "${0%:*}" --regid "${0#*:}" --clear-groups --inh-caps=-all \
    --bounding-set=-all --no-new-privs "$@"
"#;

/// Cuts the power, as the container's root: stops every process but the
/// container's first, which only waits; shuts the file system down without
/// writing its journal out (`FS_IOC_SHUTDOWN`, `NOLOGFLUSH`); says so
/// (`OFF`); then kills what it stopped, which so never saw a write fail. A
/// container just started is given ten seconds to have mounted its disk and
/// run its node.
pub(crate) const CUT: &str = r#"
use Fcntl;
my $root = (stat "/")[0];
for (1 .. 1000) {
    last if ((stat "/data")[0] // $root) != $root && kill(0, -1);
    select(undef, undef, undef, 0.01);
}
sysopen(my $data, "/data", O_RDONLY) or die "open: $!";
kill("STOP", -1) or die "stop: $!";
my $how = pack("I", 2);
ioctl($data, 0x8004587d, $how) or die "shut down: $!";
syswrite(STDOUT, "off\n");
kill("KILL", -1) or die "kill: $!";
"#;

/// What `CUT` prints once the power is off.
pub(crate) const OFF: &str = "off";

/// What `docker create` needs for `member`'s disk: the right to mount and
/// the loop devices, which its first process alone holds.
pub(crate) fn options(member: &Member) -> Vec<String> {
    let mut options: Vec<String> = [
        "--cap-add",
        "SYS_ADMIN",
        "--security-opt",
        "apparmor=unconfined",
        "--device",
        "/dev/loop-control",
        "--device-cgroup-rule",
        "b 7:* rmw",
        "--volume",
        "/disk",
        "--mount",
    ]
    .map(String::from)
    .to_vec();
    options.push(format!(
        "type=bind,source={},target={MACHINE},readonly",
        member.dir.display()
    ));
    options
}

/// The words before the node's own that mount its disk and run it as
/// `user`, `uid:gid`.
pub(crate) fn boot(user: &str) -> [String; 4] {
    ["bash", "-c", BOOT, user].map(String::from)
}

/// Copies the disk of `member`, whose container `name` does not run, to
/// `disk.tar.gz` in its directory, for whoever looks into a failed run.
pub(crate) fn keep(member: &Member, name: &str) -> TestResult {
    let into = format!("type=bind,source={},target={MACHINE}", member.dir.display());
    let archive = format!("{MACHINE}/disk.tar.gz");
    docker(&[
        "run",
        "--rm",
        "--volumes-from",
        name,
        "--mount",
        &into,
        &image::name(),
        "tar",
        "--create",
        "--gzip",
        "--sparse",
        "--file",
        &archive,
        "--directory",
        "/disk",
        ".",
    ])
    .map(drop)
}

/// Gives `member` a new, empty disk, which its next start makes.
pub(crate) fn replace(member: &Member) -> TestResult {
    let named = member.dir.join("disk");
    let last: u64 = match fs::read_to_string(&named) {
        Ok(text) => text.trim().parse()?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => return Err(error.into()),
    };
    fs::write(&named, format!("{}\n", last.saturating_add(1)))?;
    Ok(())
}
