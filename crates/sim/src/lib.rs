//! Deterministic simulator, fault injection and invariants.

pub mod network;
pub mod rng;
pub mod settings;
mod sim;
pub mod trace;

use settings::{Settings, TICK};
pub use sim::{Failure, MAX_EVENTS, Sent, Sim};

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
    let settings = Settings::draw(seed);
    let end = settings.faulty_ticks * TICK;
    let mut sim = Sim::new(seed, settings)?;
    let leader_elected = sim.run_until(end, |sim| sim.leader().is_some())?;
    sim.run_until(end, |_| false)?;
    Ok(Outcome { leader_elected })
}
