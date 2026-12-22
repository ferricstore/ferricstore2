use super::super::{Asked, command_line};
use super::{At, Verb};

fn line(arguments: &str) -> Result<Asked, String> {
    let arguments: Vec<String> = arguments.split_whitespace().map(str::to_owned).collect();
    command_line(&arguments)
}

#[test]
fn what_is_asked_of_a_backup_is_read() {
    let restore = Verb::Restore {
        from: "/b".into(),
        data_dir: "/new".into(),
        at: None,
        node: None,
    };
    assert_eq!(
        line("restore --from /b --data-dir /new"),
        Ok(Asked::Do(restore))
    );
    let restore = Verb::Restore {
        from: "/b".into(),
        data_dir: "/new".into(),
        at: Some(At(1_766_397_600_250)),
        node: Some("0193e1a0".into()),
    };
    for at in [
        "2025-12-22T10:00:00.25Z",
        "2025-12-22T12:00:00.25+02:00",
        "1766397600250",
    ] {
        assert_eq!(
            line(&format!(
                "restore --at {at} --node 0193e1a0 --data-dir /new --from /b"
            )),
            Ok(Asked::Do(restore.clone())),
            "{at}"
        );
    }
    let list = Verb::List { from: "/b".into() };
    assert_eq!(line("backup list --from /b"), Ok(Asked::Do(list)));
    let verify = Verb::Verify {
        from: "/b".into(),
        scratch: "/tmp/s".into(),
        at: None,
        node: None,
    };
    assert_eq!(
        line("backup verify --from /b --scratch /tmp/s"),
        Ok(Asked::Do(verify))
    );
}

#[test]
fn what_cannot_be_done_names_what_is_wrong() {
    for (arguments, why) in [
        ("restore", "--from"),
        ("restore --from /b", "--data-dir"),
        ("restore --from", "--from needs a value"),
        ("restore --from /b --data-dir /n --scratch /s", "--scratch"),
        ("restore --from /b --from /c --data-dir /n", "--from"),
        // A time without its offset could be any of a day's.
        (
            "restore --from /b --data-dir /n --at 2025-12-22T10:00:00",
            "--at",
        ),
        ("restore --from /b --data-dir /n --at yesterday", "--at"),
        ("restore --from /b --data-dir /n --at -5", "--at"),
        ("backup", "list or verify"),
        ("backup make --from /b", "list or verify"),
        ("backup verify --from /b", "--scratch"),
        ("reststore --from /b", "reststore"),
    ] {
        let refused = line(arguments).err().unwrap_or_default();
        assert!(refused.contains(why), "{arguments}: {refused:?}");
    }
}

#[test]
fn a_time_is_printed_as_it_is_read() {
    assert_eq!(At(1_766_397_600_250).to_string(), "2025-12-22T10:00:00.25Z");
    // Past any calendar: a clock that was never set.
    assert_eq!(At(u64::MAX).to_string(), "18446744073709551615");
}

#[test]
fn the_usage_names_the_commands() -> Result<(), String> {
    for arguments in ["--help", "restore --help", "backup -h"] {
        let Asked::Print(usage) = line(arguments)? else {
            return Err(format!("{arguments} prints nothing"));
        };
        for command in [
            "restore --from",
            "backup list --from",
            "backup verify --from",
        ] {
            assert!(usage.contains(command), "{arguments} misses {command}");
        }
    }
    Ok(())
}
