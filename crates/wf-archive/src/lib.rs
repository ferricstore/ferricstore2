//! Finished Flows in an object store (ADR-068): the form of a pack, and the
//! store that keeps packs.
//!
//! A pack is an object of Flows and an object with its index. What a Flow's
//! body is, only the node knows.

#![forbid(unsafe_code)]

pub mod pack;
pub mod store;
