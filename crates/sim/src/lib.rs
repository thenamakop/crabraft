//! Deterministic simulator, fault injection and invariants.

pub mod checks;
pub mod counts;
pub mod faults;
pub mod network;
pub mod record;
pub mod report;
pub mod rng;
pub mod schedule;
pub mod settings;
mod sim;
pub mod sweep;
pub mod trace;
pub mod trace_file;
pub mod view;
pub mod watched;

use settings::Settings;
pub use sim::{Failure, Limit, MAX_EVENTS, MAX_TRACE_EVENTS, Plant, Sent, Sim};

/// What happened in a run that did not fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Outcome {
    /// At some moment a node was leader.
    pub leader_elected: bool,
}

/// The run of one seed: its settings, its schedule, the creation of the nodes, and all events
/// up to the end of the faulty period.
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
    let schedule = schedule::draw(seed, &settings);
    let mut sim = Sim::with_schedule(seed, settings, schedule)?;
    sim.seed_commands();
    slot.insert(sim).play()
}
