//! How soon the allocator gives the system what is free (ADR-056). The node
//! goes by the memory it holds, and what was freed counts until it is given
//! back: mimalloc waits a second for that, in which a busy node can take
//! as much again, and a full one was ended by its system while it emptied.
//!
//! mimalloc reads the setting once, before `main`, from the environment.
//! Setting it later takes `unsafe` code, so the binary starts itself again
//! with it set, in the same process.

use std::os::unix::process::CommandExt;
use std::process::Command;

use wf_storage::usage::Resident;

use super::pressure::Guard;

/// mimalloc's name for how long it keeps what is free, in milliseconds.
const DELAY: &str = "MIMALLOC_PURGE_DELAY";
/// How long a node with a memory limit has it do so. It costs no more CPU
/// than the second it waits by itself; 10 ms made the slowest requests
/// several times slower.
const SOON: &str = "100";

/// Has the allocator of a node that keeps to the memory of `guard` give back
/// soon what is free. Call it before anything is opened, printed or started:
/// it does not return when it starts the binary again. It does nothing when
/// the environment holds the setting already, as it does after that, or when
/// the system does not tell what the process holds.
///
/// # Errors
/// Why the binary could not be started again. The node is then as it was.
///
/// ```no_run
/// use wf_node::supervision::{allocator, pressure::Guard};
///
/// // `main`, once its settings are read:
/// if let Err(reason) = allocator::give_back_soon(&Guard::default()) {
///     println!("freed memory is given back after a second: {reason}");
/// }
/// ```
pub fn give_back_soon(guard: &Guard) -> Result<(), String> {
    if guard.memory.is_none() || std::env::var_os(DELAY).is_some() || Resident::open().is_none() {
        return Ok(());
    }
    let binary = std::env::current_exe().map_err(|error| error.to_string())?;
    let mut arguments = std::env::args_os();
    let mut again = Command::new(&binary);
    if let Some(name) = arguments.next() {
        again.arg0(name);
    }
    let failed = again.args(arguments).env(DELAY, SOON).exec();
    Err(format!("{}: {failed}", binary.display()))
}
