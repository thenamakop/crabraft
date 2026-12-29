//! Many seeds, and what a failing one prints (Sim 13.1, 14.1, 14.2).

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Once;

use crate::counts::{self, Counts, PROMISED};
use crate::{Failure, Outcome, Sim, report, run_into, trace_file};

/// The number of seeds of the sweep, as Sim 14.1 sizes it: half of what the slower system of CI
/// runs in 5 minutes, rounded down to a multiple of 1,000. The commit that sets it has the
/// measurement.
pub const N: u64 = 12_000;
/// The sweep is split into this many tests, so that they use several cores.
pub const PARTS: u64 = 4;
/// So many failing seeds are printed in full.
const SHOWN: usize = 10;

/// What the environment says about a sweep.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Env {
    /// `CRAB_SEED`: replay this seed and nothing else.
    pub seed: Option<u64>,
    /// `CI`: a sweep must really be a sweep.
    pub ci: bool,
    /// `CRAB_HASHES`: write hash data to files in this folder.
    pub hashes: Option<String>,
    /// `CRAB_FIRST`: first seed of the nightly sweep, inclusive.
    pub first: Option<u64>,
    /// `CRAB_SEEDS`: number of seeds in the nightly sweep.
    pub seeds: Option<u64>,
}

impl Env {
    /// # Panics
    /// If `CRAB_SEED` is set and isn't a number.
    #[must_use]
    pub fn read() -> Self {
        let seed = std::env::var("CRAB_SEED")
            .ok()
            .map(|seed| seed.parse().expect("CRAB_SEED is a number"));
        let ci = std::env::var_os("CI").is_some();
        let hashes = std::env::var("CRAB_HASHES").ok();
        let first = std::env::var("CRAB_FIRST")
            .ok()
            .map(|first| first.parse().expect("CRAB_FIRST is a number"));
        let seeds = std::env::var("CRAB_SEEDS")
            .ok()
            .map(|seeds| seeds.parse().expect("CRAB_SEEDS is a number"));
        Self {
            seed,
            ci,
            hashes,
            first,
            seeds,
        }
    }
}

#[derive(Debug, Default)]
pub struct Report {
    pub part: u64,
    /// The seeds that this part has to run.
    pub expected: u64,
    pub runs: u64,
    pub with_leader: u64,
    /// The sum over the runs.
    pub counts: Counts,
    /// The names whose count must not be 0.
    pub promised: &'static [&'static str],
    pub failures: Vec<(u64, Failure)>,
    /// The full report of a failing seed that broke a property.
    pub reports: BTreeMap<u64, Vec<String>>,
    /// The seed and the queue events of the run with the most queue events.
    pub most_queue_events: Option<(u64, u64)>,
    /// The seed and the trace events of the run with the most trace events.
    pub most_trace_events: Option<(u64, u64)>,
    /// The seed of the run that used the largest share of its limit in the healed period, and
    /// that share in per cent, rounded up.
    pub largest_share: Option<(u64, u64)>,
    /// Set for a replay.
    pub replay: Option<Env>,
    /// The file of the readable trace of a replay.
    pub trace_file: Option<String>,
}

impl Report {
    /// A replay in CI would pass for a sweep, so it fails.
    fn replay_in_ci(&self) -> bool {
        self.replay.as_ref().is_some_and(|env| env.ci)
    }

    #[must_use]
    pub fn passed(&self) -> bool {
        self.failures.is_empty()
            && self.runs == self.expected
            && !self.replay_in_ci()
            && self.missing().is_empty()
    }

    /// The promised counts that are 0. A replay promises nothing.
    fn missing(&self) -> Vec<&'static str> {
        let promised = self.promised.iter().copied();
        promised
            .filter(|name| self.replay.is_none() && self.counts.get(name).is_none_or(|&n| n == 0))
            .collect()
    }

    /// What the sweep prints.
    #[must_use]
    pub fn lines(&self) -> Vec<String> {
        let part = self.part;
        let mut lines = Vec::new();
        for (seed, failure) in self.failures.iter().take(SHOWN) {
            lines.push(format!("seed {seed}: {failure}"));
            match self.reports.get(seed) {
                Some(report) => lines.extend_from_slice(report),
                None => lines.extend(replay_lines(*seed)),
            }
        }
        if let Some(more) = self.failures.len().checked_sub(SHOWN + 1) {
            lines.push(format!("and {} more failing seeds", more + 1));
        }
        if self.runs != self.expected {
            let (runs, expected) = (self.runs, self.expected);
            lines.push(format!("sweep_{part}: {runs} runs, but {expected} seeds"));
        }
        if self.replay_in_ci() {
            lines.push("CRAB_SEED is set while CI is set: a sweep must run all seeds".to_owned());
        }
        if self.replay.is_none() {
            let counts = self.counts.iter();
            let counts: Vec<String> = counts.map(|(name, n)| format!("{name} {n}")).collect();
            if !counts.is_empty() {
                lines.push(format!("sweep_{part}: {}", counts.join(", ")));
            }
            for name in self.missing() {
                lines.push(format!("sweep_{part}: the count of {name} is 0"));
            }
            let (runs, with_leader) = (self.runs, self.with_leader);
            lines.push(format!(
                "sweep_{part}: {runs} runs, {with_leader} with a leader"
            ));
            if let Some((seed, events)) = self.most_queue_events {
                lines.push(format!(
                    "sweep_{part}: the most queue events of one run: {events} of seed {seed}"
                ));
            }
            if let Some((seed, events)) = self.most_trace_events {
                lines.push(format!(
                    "sweep_{part}: the most trace events of one run: {events} of seed {seed}"
                ));
            }
            if let Some((seed, percent)) = self.largest_share {
                lines.push(format!(
                    "sweep_{part}: the largest share of L of one run: {percent} % of seed {seed}"
                ));
            }
        } else {
            if let Some(path) = &self.trace_file {
                lines.push(format!("trace written to {path}"));
            }
            lines.push("1 seed replayed, no sweep".to_owned());
        }
        lines
    }
}

/// The line that repeats a seed, for a POSIX shell and for `PowerShell`.
pub(crate) fn replay_lines(seed: u64) -> [String; 2] {
    let command = format!(
        "cargo nextest run -p crabraft-sim --locked -E 'test(=sweep_{})'",
        seed % PARTS
    );
    [
        format!("CRAB_SEED={seed} {command}"),
        format!("$env:CRAB_SEED={seed}; {command}"),
    ]
}

thread_local! {
    /// Where the last panic of this thread was, with `/` on every system.
    static PANICKED_AT: RefCell<String> = const { RefCell::new(String::new()) };
}

/// Runs `run` and turns a panic into a failure.
fn caught(run: impl FnOnce() -> Result<Outcome, Failure>) -> Result<Outcome, Failure> {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let before = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let at = info.location().map_or_else(String::new, |location| {
                let file = location.file().replace('\\', "/");
                format!("{file}:{}", location.line())
            });
            PANICKED_AT.set(at);
            before(info);
        }));
    });
    catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<&str>()
            .map(|text| (*text).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        let at = PANICKED_AT.take();
        Err(Failure::Panic(format!("{message} at {at}")))
    })
}

/// One part of the sweep over the seeds from 0 to `N`.
#[must_use]
pub fn sweep(part: u64) -> Report {
    sweep_with(part, N, &Env::read(), PROMISED, run_into)
}

/// The sweep with the number of seeds, the environment and the run given. With a seed in the
/// environment it runs that seed only, whatever the part, and writes its trace.
///
/// # Panics
/// If `CRAB_HASHES` is set and the output file cannot be written.
pub fn sweep_with(
    part: u64,
    seeds: u64,
    env: &Env,
    promised: &'static [&'static str],
    run: impl Fn(u64, &mut Option<Sim>) -> Result<Outcome, Failure>,
) -> Report {
    let chosen: Vec<u64> = match (env.seed, env.first, env.seeds) {
        (Some(seed), None, None) => vec![seed],
        (None, Some(first), Some(seeds)) => {
            // Validate that seeds >= N
            assert!(seeds >= N, "CRAB_SEEDS must be at least N ({N})");
            (first..first + seeds)
                .filter(|seed| seed % PARTS == part)
                .collect()
        }
        (None, None, None) => (0..seeds).filter(|seed| seed % PARTS == part).collect(),
        _ => panic!("CRAB_FIRST and CRAB_SEEDS must be set together, or neither"),
    };
    let mut report = Report {
        part,
        expected: match (env.seed, env.first, env.seeds) {
            (Some(_), None, None) => 1,
            (None, Some(_), Some(seeds)) => {
                assert!(seeds >= N, "CRAB_SEEDS must be at least N ({N})");
                (seeds + PARTS - 1 - part) / PARTS
            }
            (None, None, None) => (seeds + PARTS - 1 - part) / PARTS,
            _ => panic!("CRAB_FIRST and CRAB_SEEDS must be set together, or neither"),
        },
        replay: env.seed.map(|_| env.clone()),
        promised,
        ..Report::default()
    };

    let mut hash_lines = Vec::new();

    for seed in chosen {
        let mut sim = None;
        let result = caught(|| run(seed, &mut sim));
        report.runs += 1;
        if let Some(sim) = &sim {
            counts::add(&mut report.counts, &sim.counts());
            let queue_events = sim.queue_events();
            if report
                .most_queue_events
                .is_none_or(|(_, most)| queue_events > most)
            {
                report.most_queue_events = Some((seed, queue_events));
            }
            let trace_events = u64::try_from(sim.trace().events().len()).unwrap_or(0);
            if report
                .most_trace_events
                .is_none_or(|(_, most)| trace_events > most)
            {
                report.most_trace_events = Some((seed, trace_events));
            }
            if let Some((used, limit)) = sim.progress() {
                let percent = (used * 100).div_ceil(limit);
                if report.largest_share.is_none_or(|(_, most)| percent > most) {
                    report.largest_share = Some((seed, percent));
                }
            }
        }
        match result {
            Ok(outcome) => {
                report.with_leader += u64::from(outcome.leader_elected);
            }
            Err(failure) => {
                // Only for the seeds that are printed: each report writes a file.
                if let Failure::Violation {
                    violation,
                    time,
                    start,
                } = &failure
                    && let Some(sim) = &sim
                    && report.failures.len() < SHOWN
                {
                    let lines = report::lines(violation, *time, *start, sim);
                    report.reports.insert(seed, lines);
                }
                report.failures.push((seed, failure));
            }
        }
        if env.hashes.is_some()
            && let Some(sim) = &sim
        {
            hash_lines.push(format!("{seed} 0x{:016x} none 0", sim.trace().hash()));
        }
        if let (Some(_), Some(sim)) = (env.seed, &sim) {
            let name = format!("seed-{seed}.txt");
            match trace_file::write(&name, &sim.trace().text()) {
                Ok(path) => report.trace_file = Some(path),
                Err(error) => {
                    let message = format!("the trace was not written: {error}");
                    report.failures.push((seed, Failure::Panic(message)));
                }
            }
        }
    }

    if let Some(folder) = &env.hashes {
        let path = format!("{folder}/sweep_{part}.txt");
        let _ = trace_file::write(&path, &hash_lines.join("\n"))
            .expect("the hash file of CRAB_HASHES could not be written");
    }

    report
}
