//! A node killed with its disk lost comes back from its backup (ADR-049),
//! with the binary's own commands: list, verify, restore, a look at it on
//! hold, and then to work again.

use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;
use sha2::{Digest, Sha256};
use wf_storage::backup::Backups;

use super::http::{DEFAULT, http_port, post};
use super::{TestResult, data_dir, ready, stop};

/// Runs the binary with `arguments`: whether it succeeded, and what it said.
fn run(arguments: &[&str]) -> TestResult<(bool, String)> {
    let Output {
        status,
        stdout,
        stderr,
    } = Command::new(env!("CARGO_BIN_EXE_ferricstore2"))
        .args(arguments)
        .stdin(Stdio::null())
        .output()?;
    let said = [stdout, stderr].concat();
    Ok((status.success(), String::from_utf8(said)?))
}

/// Runs the binary, which succeeds.
pub(super) fn done(arguments: &[&str]) -> TestResult<String> {
    let (done, said) = run(arguments)?;
    if !done {
        return Err(format!("{arguments:?}: {said}").into());
    }
    Ok(said)
}

/// Runs the binary, which refuses.
fn refused(arguments: &[&str]) -> TestResult<String> {
    let (done, said) = run(arguments)?;
    if done {
        return Err(format!("{arguments:?} was done: {said}").into());
    }
    Ok(said)
}

/// A node on `dir` that serves HTTP, with its port.
pub(super) fn node(dir: &Path, settings: &[(&str, &str)]) -> TestResult<(Child, u16)> {
    let mut given = vec![
        ("FERRICSTORE_HTTP_ENABLED", "true"),
        ("FERRICSTORE_HTTP_PORT", "0"),
    ];
    given.extend_from_slice(settings);
    let (child, line) = ready(dir, true, &given)?;
    Ok((child, http_port(&line).ok_or("no HTTP port")?))
}

/// One command's result over HTTP.
pub(super) fn ask(port: u16, command: &str) -> TestResult<Value> {
    let body = format!(r#"{{"commands":[{command}]}}"#);
    let (status, answer) = post(port, Some(DEFAULT), &body)?;
    assert_eq!(status, 200, "{answer}");
    let value = serde_json::from_str::<Value>(&answer)?["results"][0]
        .get("value")
        .cloned();
    value.ok_or_else(|| format!("{command}: {answer}").into())
}

pub(super) fn create(port: u16, id: &str) -> TestResult<Value> {
    ask(
        port,
        &format!(r#"["FLOW.CREATE","{id}","TYPE","jobs","STATE","queued"]"#),
    )
}

/// The ids of the Flows a claim gets.
pub(super) fn claimed(port: u16) -> TestResult<String> {
    let claim = r#"["FLOW.CLAIM_DUE","jobs","STATE","queued","WORKER","w","LIMIT","10"]"#;
    Ok(ask(port, claim)?.to_string())
}

/// Lists the backup until a line has `text`.
pub(super) fn listed(backups: &str, text: &str) -> TestResult<String> {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let (_, said) = run(&["backup", "list", "--from", backups])?;
        if said.contains(text) {
            return Ok(said);
        }
        if Instant::now() > until {
            return Err(format!("never listed {text}: {said}").into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// How far the only backup in `backups` holds what its node wrote.
fn moment(backups: &str) -> TestResult<(u64, u64)> {
    Ok(Backups::open(Path::new(backups))?
        .only(None)?
        .moment(None)?
        .until)
}

/// Waits until the backup's newest moment advances strictly past `before`.
fn synced_after(backups: &str, before: (u64, u64)) -> TestResult {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        if moment(backups).is_ok_and(|until| until > before) {
            return Ok(());
        }
        if Instant::now() > until {
            return Err(format!("backup never advanced past {before:?}").into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_lost_node_comes_back_from_its_backup_and_is_looked_at_first() -> TestResult {
    let root = data_dir("backup")?;
    let path = |name: &str| root.join(name).to_string_lossy().into_owned();
    let (data, backups, new, scratch) =
        (path("data"), path("backups"), path("new"), path("scratch"));
    std::fs::create_dir(&backups)?;
    let backed_up = [
        ("FERRICSTORE_BACKUP_DIR", backups.as_str()),
        ("FERRICSTORE_BACKUP_SYNC_MS", "20"),
    ];
    let (child, port) = node(Path::new(&data), &backed_up)?;
    listed(&backups, "any moment from ")?;
    let initial = moment(&backups)?;
    create(port, "kept")?;
    synced_after(&backups, initial)?;
    let moments = listed(&backups, "any moment from ")?;
    assert!(moments.contains(env!("CARGO_PKG_VERSION")), "{moments}");
    // Killed at once, and its disk is gone.
    stop(child)?;
    std::fs::remove_dir_all(&data)?;

    let verify = [
        "backup",
        "verify",
        "--from",
        &backups,
        "--scratch",
        &scratch,
    ];
    let verified = done(&verify)?;
    assert!(verified.contains("1 Flow waiting"), "{verified}");
    assert!(!Path::new(&scratch).exists(), "the scratch copy is left");

    let restore = ["restore", "--from", &backups, "--data-dir", &new];
    let early = refused(&[&restore[..], &["--at", "2001-01-01T00:00:00Z"]].concat())?;
    assert!(early.contains("the first is 20"), "{early}");
    assert!(!Path::new(&new).exists());
    done(&restore)?;
    // What is there is never written over, nor removed by a check.
    assert!(refused(&restore)?.contains("not empty"));
    let onto = ["backup", "verify", "--from", &backups, "--scratch", &new];
    assert!(refused(&onto)?.contains("not empty"));

    let (held, port) = node(Path::new(&new), &[("FERRICSTORE_HOLD", "true")])?;
    assert_eq!(claimed(port)?, "[]");
    create(port, "added")?;
    stop(held)?;
    let (back, port) = node(Path::new(&new), &backed_up)?;
    let jobs = claimed(port)?;
    assert!(jobs.contains("kept") && jobs.contains("added"), "{jobs}");
    // It backs itself up beside the first, so a restore has to say which.
    listed(&backups, "2 data directories")?;
    stop(back)?;
    let which = refused(&["restore", "--from", &backups, "--data-dir", &data])?;
    assert!(which.contains("name one"), "{which}");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_damaged_backup_fails_its_check_and_leaves_nothing_behind() -> TestResult {
    let root = data_dir("backup-damaged")?;
    let path = |name: &str| root.join(name).to_string_lossy().into_owned();
    let (data, backups, scratch) = (path("data"), path("backups"), path("scratch"));
    std::fs::create_dir(&backups)?;
    let (child, port) = node(
        Path::new(&data),
        &[
            ("FERRICSTORE_BACKUP_DIR", &backups),
            ("FERRICSTORE_BACKUP_SYNC_MS", "20"),
        ],
    )?;
    create(port, "kept")?;
    listed(&backups, "any moment from ")?;
    stop(child)?;
    let id = std::fs::read_dir(&backups)?.next().ok_or("no backup")??;
    for file in std::fs::read_dir(id.path().join("files"))? {
        std::fs::write(file?.path(), b"not what was written")?;
    }
    let verify = [
        "backup",
        "verify",
        "--from",
        &backups,
        "--scratch",
        &scratch,
    ];
    let said = refused(&verify)?;
    assert!(said.contains("damaged"), "{said}");
    assert!(!Path::new(&scratch).exists(), "the scratch copy is left");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn hex_digest(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        let _written = write!(out, "{byte:02x}");
    }
    out
}

enum ColdLine {
    Other,
    Dropped,
    Replaced(String),
}

fn first_base_manifest(backups: &Path) -> TestResult<(std::path::PathBuf, std::path::PathBuf)> {
    let id = Backups::open(backups)?
        .ids()
        .first()
        .cloned()
        .ok_or("no backup id")?;
    let dir = backups.join(&id);
    let base_path = std::fs::read_dir(dir.join("bases"))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|ext| ext.to_str()) == Some("base"))
        .ok_or("no base file")?;
    Ok((dir, base_path))
}

fn rewrite_cold_line(dir: &Path, line: &str, drop_cold: bool) -> TestResult<ColdLine> {
    let Some(rest) = line.strip_prefix("file ") else {
        return Ok(ColdLine::Other);
    };
    let mut parts = rest.splitn(4, ' ');
    let old_digest = parts.next().ok_or("missing digest")?;
    let length = parts.next().ok_or("missing length")?;
    let modified = parts.next().ok_or("missing modified")?;
    let rel_path = parts.next().ok_or("missing path")?;
    if !rel_path.starts_with("cold/") {
        return Ok(ColdLine::Other);
    }
    if drop_cold {
        return Ok(ColdLine::Dropped);
    }
    let mut bytes = std::fs::read(dir.join("files").join(old_digest))?;
    if let Some(last) = bytes.last_mut() {
        *last ^= 0xff;
    }
    let new_digest = hex_digest(&bytes);
    std::fs::write(dir.join("files").join(&new_digest), &bytes)?;
    Ok(ColdLine::Replaced(format!(
        "file {new_digest} {length} {modified} {rel_path}"
    )))
}

/// Rewrites the first base manifest of the single backup in `backups` so its
/// cold files are either corrupted (with updated SHA-256 so restore passes and
/// cold CRC verification catches it) or dropped (missing cold file).
fn tamper_cold_in_base(backups: &Path, drop_cold: bool) -> TestResult {
    use std::fmt::Write as _;

    let (dir, base_path) = first_base_manifest(backups)?;
    let text = std::fs::read_to_string(&base_path)?;
    let (body, _) = text
        .strip_suffix('\n')
        .and_then(|rest| rest.rsplit_once("\nsum "))
        .ok_or("malformed base manifest")?;
    let mut rebuilt = String::new();
    let mut touched = false;
    for line in body.lines() {
        match rewrite_cold_line(&dir, line, drop_cold)? {
            ColdLine::Other => {
                let _written = writeln!(rebuilt, "{line}");
            }
            ColdLine::Dropped => touched = true,
            ColdLine::Replaced(updated) => {
                let _written = writeln!(rebuilt, "{updated}");
                touched = true;
            }
        }
    }
    assert!(touched, "base manifest had no cold/ file");
    let sum = hex_digest(rebuilt.as_bytes());
    let _written = writeln!(rebuilt, "sum {sum}");
    std::fs::write(&base_path, rebuilt)?;
    Ok(())
}

#[test]
fn backup_verify_fails_when_a_referenced_cold_file_is_corrupted_or_missing() -> TestResult {
    let root = data_dir("backup-cold-verify")?;
    let path = |name: &str| root.join(name).to_string_lossy().into_owned();
    let (data, backups, scratch) = (path("data"), path("backups"), path("scratch"));
    std::fs::create_dir(&backups)?;

    // Finish a Flow first, then reopen with backup so startup settles it into
    // a cold file before the first base is taken.
    {
        let (child, port) = node(Path::new(&data), &[])?;
        create(port, "done-1")?;
        let cancelled = ask(port, r#"["FLOW.CANCEL","done-1","FENCING","0"]"#)?;
        assert_eq!(cancelled, "OK", "{cancelled}");
        stop(child)?;
    }
    {
        let (child, _port) = node(
            Path::new(&data),
            &[
                ("FERRICSTORE_BACKUP_DIR", &backups),
                ("FERRICSTORE_BACKUP_SYNC_MS", "20"),
            ],
        )?;
        listed(&backups, "any moment from ")?;
        stop(child)?;
    }

    let verify = [
        "backup",
        "verify",
        "--from",
        &backups,
        "--scratch",
        &scratch,
    ];
    let ok = done(&verify)?;
    assert!(ok.contains("1 finished"), "{ok}");
    assert!(!Path::new(&scratch).exists(), "the scratch copy is left");

    // Corrupted cold record (with valid backup SHA-256) fails verify_cold.
    tamper_cold_in_base(Path::new(&backups), false)?;
    let corrupt_said = refused(&verify)?;
    assert!(corrupt_said.contains("cold files"), "{corrupt_said}");
    assert!(!Path::new(&scratch).exists(), "the scratch copy is left");

    // Missing cold file fails verify_cold too.
    tamper_cold_in_base(Path::new(&backups), true)?;
    let missing_said = refused(&verify)?;
    assert!(missing_said.contains("cold files"), "{missing_said}");
    assert!(!Path::new(&scratch).exists(), "the scratch copy is left");

    std::fs::remove_dir_all(root)?;
    Ok(())
}
