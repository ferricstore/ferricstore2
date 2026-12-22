//! A node killed with its disk lost comes back from its backup (ADR-049),
//! with the binary's own commands: list, verify, restore, a look at it on
//! hold, and then to work again.

use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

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
fn done(arguments: &[&str]) -> TestResult<String> {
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
fn node(dir: &Path, settings: &[(&str, &str)]) -> TestResult<(Child, u16)> {
    let mut given = vec![
        ("FERRICSTORE_HTTP_ENABLED", "true"),
        ("FERRICSTORE_HTTP_PORT", "0"),
    ];
    given.extend_from_slice(settings);
    let (child, line) = ready(dir, true, &given)?;
    Ok((child, http_port(&line).ok_or("no HTTP port")?))
}

/// One command's result over HTTP.
fn ask(port: u16, command: &str) -> TestResult<Value> {
    let body = format!(r#"{{"commands":[{command}]}}"#);
    let (status, answer) = post(port, Some(DEFAULT), &body)?;
    assert_eq!(status, 200, "{answer}");
    Ok(serde_json::from_str::<Value>(&answer)?["results"][0]["value"].take())
}

fn create(port: u16, id: &str) -> TestResult<Value> {
    ask(
        port,
        &format!(r#"["FLOW.CREATE","{id}","TYPE","jobs","STATE","queued"]"#),
    )
}

/// The ids of the Flows a claim gets.
fn claimed(port: u16) -> TestResult<String> {
    let claim = r#"["FLOW.CLAIM_DUE","jobs","STATE","queued","WORKER","w","LIMIT","10"]"#;
    Ok(ask(port, claim)?.to_string())
}

/// Lists the backup until a line has `text`.
fn listed(backups: &str, text: &str) -> TestResult<String> {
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
    create(port, "kept")?;
    let moments = listed(&backups, "any moment from ")?;
    assert!(moments.contains(env!("CARGO_PKG_VERSION")), "{moments}");
    std::thread::sleep(Duration::from_millis(500));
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
