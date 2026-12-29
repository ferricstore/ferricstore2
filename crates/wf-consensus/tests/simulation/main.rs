//! ADR-041: replicated groups in a deterministic simulation. Every member of
//! a group runs on one current-thread runtime whose clock is paused, over a
//! simulated network and simulated disks, so a run follows from its seed
//! alone; the scenarios cut the network, crash members and wipe one's disk,
//! and check what Raft promises.

#![forbid(unsafe_code)]

mod checks;
mod disk;
mod draws;
mod machine;
mod network;
mod scenarios;
mod shelf;
mod space;
mod world;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
