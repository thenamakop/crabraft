//! Deterministic simulator, fault injection and invariants.

pub mod network;
pub mod rng;
pub mod settings;
mod sim;
pub mod sweep;
pub mod trace;
pub mod trace_file;

use settings::{Settings, TICK};
pub use sim::{Failure, MAX_EVENTS, Plant, Sent, Sim};

/// What happened in a run that did not fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// At some moment a node was leader.
    pub leader_elected: bool,
}

/// The run of one seed: its settings, the creation of the nodes, and all events up to the end
/// of the faulty period.
///
/// # Errors
/// Why the run failed.
pub fn run(seed: u64) -> Result<Outcome, Failure> {
    run_into(seed, &mut None)
}

/// Like `run`, but the simulator stays with the caller, so that its trace can be read, also
/// after a panic.
///
/// # Errors
/// Why the run failed.
pub fn run_into(seed: u64, slot: &mut Option<Sim>) -> Result<Outcome, Failure> {
    let settings = Settings::draw(seed);
    let end = settings.faulty_ticks * TICK;
    let sim = slot.insert(Sim::new(seed, settings)?);
    let leader_elected = sim.run_until(end, |sim| sim.leader().is_some())?;
    sim.run_until(end, |_| false)?;
    Ok(Outcome { leader_elected })
}
