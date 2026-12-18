//! What stands before a request's commands (ADR-038): the credentials it
//! carries, the sessions kept for them, and the site it came from.

pub(crate) mod basic;
pub(crate) mod gate;
pub(crate) mod origin;
pub(crate) mod sessions;
