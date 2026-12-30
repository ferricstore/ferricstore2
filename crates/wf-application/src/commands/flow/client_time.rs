//! A request without its client's clock reading (ADR-015).

use super::term::Term;

/// The options without the client's clock reading: `now_ms` at the top
/// level and in batch items and children. A node that decides with its own
/// clock drops it before reading a client's command (ADR-015).
#[must_use]
pub fn without_client_time(args: &Term) -> Term {
    let mut owned = args.clone();
    strip_client_time(&mut owned);
    owned
}

/// Removes `now_ms` from `args` (and from `items` and `children` lists) in
/// place without cloning the term tree (ADR-015).
pub fn strip_client_time(args: &mut Term) {
    let Term::Map(entries) = args else {
        return;
    };
    entries.retain(|(key, _)| key.as_slice() != b"now_ms");
    for (key, value) in entries {
        if matches!(key.as_slice(), b"items" | b"children")
            && let Term::List(items) = value
        {
            for item in items {
                strip_client_time(item);
            }
        }
    }
}
