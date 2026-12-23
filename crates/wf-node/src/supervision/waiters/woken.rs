//! What a waiting claim is told of the arrival it is woken for, so that no
//! Flow is left beside a claim that can take it (ADR-013).

use std::sync::Arc;

use super::model::Arrival;

/// One waiter is woken for each Flow of an arrival. A claim that ends without
/// having taken one like it passes the wake on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Woken {
    pub(crate) arrival: Arc<Arrival>,
}

impl Woken {
    /// Whether a claim that ends with the Flows `taken` leaves the arrived one
    /// to others, given the partition, state and priority of each. When the
    /// claims for its type are not `mixed`, whoever was woken for the Flow this
    /// one took can take the arrived one. A Flow reclaimed, whose state is
    /// `running`, may have woken nobody yet. A claim that ends with none may not
    /// have looked, or the Flow may not be due yet.
    pub(super) fn left_by<'a>(
        &self,
        taken: impl IntoIterator<Item = (&'a [u8], &'a [u8], u8)>,
        mixed: impl FnOnce() -> bool,
    ) -> bool {
        let arrival = &self.arrival;
        let (mut reclaimed, mut unlike) = (true, true);
        for (partition, state, priority) in taken {
            reclaimed &= state == b"running";
            unlike &= priority != arrival.priority
                || state != arrival.state
                || !arrival.partition.matches(partition);
        }
        unlike && (reclaimed || mixed())
    }
}
