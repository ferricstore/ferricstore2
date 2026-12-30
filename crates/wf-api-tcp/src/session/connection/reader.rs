//! Buffered FSNP frame buffer and idle-wait state for the duplex connection driver.

mod buf;
mod idle;
#[cfg(test)]
mod tests;
mod waits;

#[cfg(test)]
use buf::ACTIVE_READ_BUF_BYTES;
use buf::IDLE_READ_BUF_BYTES;
pub(super) use buf::{BodyRef, FillNow, FrameBuf, MAX_READ_BUF_BYTES};
pub(super) use waits::{Login, Spare, Waits};
