//! Proven twins of consensus rules, for tests only (ADR-040).
//!
//! Each module copies one rule of `wf-consensus` as plain code inside
//! `verus!`, with what it must do written beside it. Verus proves the copy
//! does it (`scripts/check.sh` runs Verus on this crate). Outside Verus the
//! proofs are erased and the copy builds as ordinary Rust, so the tests of
//! `wf-consensus` run the real rule and its twin on the same inputs and
//! require the same results. No production crate depends on this one: the
//! architecture policy lets a runtime crate name it as a dev-dependency only.

#![forbid(unsafe_code)]

pub mod ballot;
pub mod contiguity;
