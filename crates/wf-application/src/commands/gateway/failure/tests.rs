//! Each failure's status and map, as the native port sends them.

use crate::commands::flow::{Term, term};
use crate::commands::queue::ServiceError;

use super::{Status, of};

fn field<'a>(details: &'a Term, key: &str) -> Option<&'a Term> {
    details.get(key.as_bytes())
}

#[test]
fn a_failed_command_answers_the_native_ports_map() {
    let plain = of(&ServiceError::rejected("ERR flow not found".to_owned()));
    assert_eq!(plain.status, Status::Error);
    assert_eq!(
        plain.details,
        term::map(vec![
            ("code", Term::text("error")),
            ("message", Term::text("ERR flow not found")),
            ("retry_after_ms", Term::Int(0)),
            ("retryable", Term::Bool(false)),
            ("safe_to_retry", Term::Bool(false)),
        ])
    );
    let busy = of(&ServiceError::Busy);
    assert_eq!(
        (busy.status, busy.status.code(), busy.status.name()),
        (Status::Busy, 4, "busy")
    );
    assert_eq!(field(&busy.details, "code"), Some(&Term::text("busy")));
    assert_eq!(
        field(&busy.details, "retry_after_ms"),
        Some(&Term::Int(100))
    );
    assert_eq!(field(&busy.details, "retryable"), Some(&Term::Bool(true)));
    assert_eq!(
        field(&busy.details, "safe_to_retry"),
        Some(&Term::Bool(true))
    );
    let reroute = of(&ServiceError::Reroute);
    assert_eq!(
        (reroute.status.code(), reroute.status.name()),
        (5, "reroute")
    );
    assert_eq!(
        field(&reroute.details, "reason"),
        Some(&Term::text("not_leader"))
    );
    assert_eq!(
        field(&reroute.details, "safe_to_retry"),
        Some(&Term::Bool(true))
    );
    let statuses = [
        (
            ServiceError::NoAuth("NOAUTH Authentication required.".to_owned()),
            2,
            "auth",
            "error",
        ),
        (
            ServiceError::NoPerm("NOPERM no".to_owned()),
            3,
            "noperm",
            "error",
        ),
        (
            ServiceError::BadRequest("ERR bad".to_owned()),
            6,
            "bad_request",
            "bad_request",
        ),
        (ServiceError::Unavailable, 1, "error", "error"),
        (ServiceError::InvalidId, 1, "error", "error"),
    ];
    for (error, number, name, code) in statuses {
        let failed = of(&error);
        assert_eq!((failed.status.code(), failed.status.name()), (number, name));
        assert_eq!(field(&failed.details, "code"), Some(&Term::text(code)));
        assert_eq!(
            field(&failed.details, "message"),
            Some(&Term::Bin(error.to_string().into_bytes()))
        );
    }
}
