//! What really happened in a run, read from its trace (Sim 8.4). A sweep adds it up.

use std::collections::{BTreeMap, BTreeSet};

use crabraft_core::{NodeId, Role};

use crate::schedule::{Entry, Fault, Shape};
use crate::trace::{Event, StartResult, Summary, Trace, Way};
use crabraft_storage::Operation;

/// By name. A run lists every name, also with 0.
pub type Counts = BTreeMap<&'static str, u64>;

/// What a sweep promises: none of these may be 0.
pub const PROMISED: &[&str] = &[
    "runs with the switch on",
    "runs with the switch off",
    "runs with the switch mixed",
    "elections",
    "elections without a winner",
    "leaders that stepped down",
    "commits",
    "replaced entries",
    "replaced entries that were synced",
    "entries of an older term on a majority",
    "crash",
    "killed",
    "power failure",
    "pause",
    "slow disk",
    "tick rate",
    "halves",
    "alone",
    "majority",
    "bridge",
    "one way",
    "weather",
    "hold all",
    "hold copies",
    "messages cut",
    "messages lost",
    "messages doubled",
    "messages held",
    "storage error",
    "storage error at a sync of a file",
    "storage error at a sync of a folder",
    "storage error at a write or a new length",
    "storage error at a creation",
    "second end: killed",
    "second end: power failure",
    "second end: storage error",
    "rollovers",
    "split Readys",
    "power failures that lost bytes",
    "power failures that kept a later piece and lost an earlier one",
    "power failures that removed a file",
    "power failures that showed zeros",
    "torn records",
    "tails cut",
    "leftover segments removed",
    "last records written again with an effect",
];

/// Counted and printed, and a sweep fails for none of them: no node deletes a file before
/// Phase 8, and a crash between two parts has a script of its own (Sim 8.4).
pub const REPORTED: &[&str] = &[
    "storage error at a deletion",
    "crashes between two parts that raise the term",
];

const RUNS: [&str; 3] = [
    "runs with the switch on",
    "runs with the switch off",
    "runs with the switch mixed",
];

/// Printed beside the runs, so that the switch's effect on elections can be seen.
const ELECTIONS: [&str; 3] = [
    "elections with the switch on",
    "elections with the switch off",
    "elections with the switch mixed",
];

/// The place of a run's switches in `RUNS` and `ELECTIONS`.
fn mode_of(switch: &[bool]) -> usize {
    if switch.iter().all(|&on| on) {
        0
    } else if switch.iter().any(|&on| on) {
        2
    } else {
        1
    }
}

/// The counts of one run that its trace gives. A fault is counted at its first effect, never
/// where its entry begins. The counts of the record are 0 here: `Sim::counts` has them.
#[must_use]
pub fn counts(trace: &Trace) -> Counts {
    let names = PROMISED.iter().chain(REPORTED).chain(&ELECTIONS);
    let mut counts: Counts = names.map(|&name| (name, 0)).collect();
    let mut mode = None;
    let mut raft = Raft::default();
    let mut schedule: &[Entry] = &[];
    let mut disk = Disk::default();
    for traced in trace.events() {
        disk.see(&traced.event, &mut counts);
        match &traced.event {
            Event::Begin {
                schedule: all,
                settings,
                ..
            } => {
                schedule = all;
                mode = Some(mode_of(&settings.switch));
            }
            Event::Start { node, result, .. } => {
                raft.leading.remove(node);
                if let StartResult::Started(summary) = result {
                    raft.see(*node, summary);
                }
            }
            Event::Feed { node, summary, .. } | Event::Advance { node, summary } => {
                raft.see(*node, summary);
            }
            Event::FirstEffect { entry } => {
                let entry = schedule.iter().find(|one| one.number == *entry);
                for name in entry.into_iter().flat_map(|entry| names_of(&entry.fault)) {
                    *counts.entry(name).or_default() += 1;
                }
            }
            Event::Send {
                way, copy_arrival, ..
            } => {
                let name = match way {
                    Way::Cut => Some("messages cut"),
                    Way::Lost => Some("messages lost"),
                    Way::Held => Some("messages held"),
                    Way::OnItsWay => None,
                };
                let doubled = copy_arrival.map(|_| "messages doubled");
                for name in name.into_iter().chain(doubled) {
                    *counts.entry(name).or_default() += 1;
                }
            }
            _ => {}
        }
    }
    let without = raft.candidates.iter().map(|&(term, _)| term);
    let without: BTreeSet<u64> = without.filter(|term| !raft.won.contains(term)).collect();
    if let Some(mode) = mode {
        counts.insert(RUNS[mode], 1);
        counts.insert(ELECTIONS[mode], raft.candidates.len() as u64);
    }
    counts.insert("elections", raft.candidates.len() as u64);
    counts.insert("elections without a winner", without.len() as u64);
    counts.insert("leaders that stepped down", raft.stepped_down);
    counts.insert("commits", raft.commit);
    counts
}

/// What the events of the disk have shown so far.
#[derive(Default)]
struct Disk {
    /// The segment of each node's last record.
    segments: BTreeMap<NodeId, u64>,
    /// The nodes whose last event was a record, so that another one is a part of its `Ready`.
    storing: BTreeSet<NodeId>,
}

impl Disk {
    fn see(&mut self, event: &Event, counts: &mut Counts) {
        let mut add = |name| *counts.entry(name).or_default() += 1;
        match event {
            Event::Store { node, segment, .. } => {
                let before = self.segments.insert(*node, *segment);
                if before.is_some_and(|before| before < *segment) {
                    add("rollovers");
                }
                if !self.storing.insert(*node) {
                    add("split Readys");
                }
            }
            // Between two records of one `Ready` there is none of these.
            Event::Start { node, .. }
            | Event::Apply { node, .. }
            | Event::Answer { node, .. }
            | Event::Advance { node, .. }
            | Event::Ended { node, .. } => {
                self.storing.remove(node);
            }
            Event::Send { message, .. } => {
                self.storing.remove(&message.from);
            }
            Event::Crash {
                node,
                power,
                second,
                ..
            } => {
                self.storing.remove(node);
                if *second {
                    add(if *power {
                        "second end: power failure"
                    } else {
                        "second end: killed"
                    });
                }
            }
            Event::StorageError {
                second, operation, ..
            } => {
                add(match operation.1 {
                    Operation::Sync => "storage error at a sync of a file",
                    Operation::SyncFolder | Operation::SyncParent => {
                        "storage error at a sync of a folder"
                    }
                    Operation::Write | Operation::SetLen => {
                        "storage error at a write or a new length"
                    }
                    Operation::Create | Operation::MakeFolder => "storage error at a creation",
                    Operation::Delete => "storage error at a deletion",
                    // No error is injected into a message or an answer.
                    Operation::Message | Operation::Answer => return,
                });
                if *second {
                    add("second end: storage error");
                }
            }
            _ => {}
        }
    }
}

/// What the summaries of a run have shown so far.
#[derive(Default)]
struct Raft {
    /// By term and node.
    candidates: BTreeSet<(u64, NodeId)>,
    /// The terms with a leader.
    won: BTreeSet<u64>,
    /// The nodes that lead in their current start.
    leading: BTreeSet<NodeId>,
    stepped_down: u64,
    /// The highest commit index of any node.
    commit: u64,
}

impl Raft {
    fn see(&mut self, node: NodeId, summary: &Summary) {
        self.commit = self.commit.max(summary.commit.0);
        if summary.role == Role::Candidate {
            self.candidates.insert((summary.term.0, node));
        }
        if summary.role == Role::Leader {
            self.won.insert(summary.term.0);
            self.leading.insert(node);
        } else if self.leading.remove(&node) {
            self.stepped_down += 1;
        }
    }
}

/// The counts that one fault adds to.
fn names_of(fault: &Fault) -> Vec<&'static str> {
    let name = match fault {
        Fault::Crash { power: true, .. } => return vec!["crash", "power failure"],
        Fault::Crash { power: false, .. } => return vec!["crash", "killed"],
        Fault::StorageError { .. } => "storage error",
        Fault::Pause { .. } => "pause",
        Fault::SlowDisk { .. } => "slow disk",
        Fault::TickRate { .. } => "tick rate",
        Fault::Partition { shape, .. } => match shape {
            Shape::Halves => "halves",
            Shape::Alone => "alone",
            Shape::Majority => "majority",
            Shape::Bridge => "bridge",
            Shape::OneWay => "one way",
        },
        Fault::Weather { .. } => "weather",
        Fault::Hold { all: true, .. } => "hold all",
        Fault::Hold { all: false, .. } => "hold copies",
    };
    vec![name]
}

/// Adds the counts of a run to a sum.
pub fn add(sum: &mut Counts, run: &Counts) {
    for (name, count) in run {
        *sum.entry(name).or_default() += count;
    }
}

#[cfg(test)]
mod tests {
    use crabraft_core::{LogIndex, NodeId, Role, Term};

    use super::*;
    use crate::settings::Settings;
    use crate::trace::{Event, StartResult, Summary};

    fn summary(role: Role, term: u64, commit: u64) -> Summary {
        Summary {
            role,
            term: Term(term),
            vote: None,
            commit: LogIndex(commit),
            applied: LogIndex(0),
            persisted: LogIndex(0),
            last: LogIndex(commit),
        }
    }

    fn start(node: u64) -> Event {
        Event::Start {
            node: NodeId(node),
            start: 1,
            result: StartResult::Started(summary(Role::Follower, 0, 0)),
        }
    }

    fn advance(node: u64, role: Role, term: u64, commit: u64) -> Event {
        Event::Advance {
            node: NodeId(node),
            summary: summary(role, term, commit),
        }
    }

    fn of(events: impl IntoIterator<Item = Event>) -> Counts {
        let mut trace = Trace::default();
        for event in events {
            trace.push(0, event);
        }
        counts(&trace)
    }

    #[test]
    fn elections_winners_and_leaders_that_step_down() {
        let counts = of([
            start(1),
            start(2),
            // Term 1 has two candidates and no leader.
            advance(1, Role::Candidate, 1, 0),
            advance(2, Role::Candidate, 1, 0),
            advance(2, Role::Candidate, 1, 0),
            // Term 2 has one candidate, which wins, commits and then follows.
            advance(1, Role::Candidate, 2, 0),
            advance(1, Role::Leader, 2, 3),
            advance(1, Role::Leader, 2, 3),
            advance(1, Role::Follower, 3, 3),
            // A leader that ends has not stepped down.
            advance(2, Role::Leader, 3, 2),
            start(2),
        ]);
        assert_eq!(counts["elections"], 3);
        assert_eq!(counts["elections without a winner"], 1);
        assert_eq!(counts["leaders that stepped down"], 1);
        assert_eq!(counts["commits"], 3);
    }

    #[test]
    fn runs_and_elections_are_counted_by_the_switch() {
        for (switch, mode) in [
            (vec![true, true, true], "on"),
            (vec![false, false, false], "off"),
            (vec![true, false, true], "mixed"),
        ] {
            let mut settings = Settings::script(3);
            settings.switch = switch;
            let begin = Event::Begin {
                seed: 1,
                settings: Box::new(settings),
                schedule: Vec::new(),
            };
            let counts = of([begin, start(1), advance(1, Role::Candidate, 1, 0)]);
            for other in ["on", "off", "mixed"] {
                let expected = u64::from(other == mode);
                let runs = counts[format!("runs with the switch {other}").as_str()];
                let elections = counts[format!("elections with the switch {other}").as_str()];
                assert_eq!((runs, elections), (expected, expected), "{mode} {other}");
            }
        }
    }

    #[test]
    fn a_run_lists_every_promised_name() {
        let counts = of([]);
        for name in PROMISED {
            assert_eq!(counts.get(name), Some(&0), "{name}");
        }
    }
}
