//! The schedule of a run: what breaks, and when (Sim 6). It is made before the run.

use std::collections::BTreeSet;

use crabraft_core::NodeId;

use crate::rng::{SCHEDULE, below, stream};
use crate::settings::{Settings, TICK};

/// The node that an entry names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// The running node with the role leader and the highest term, chosen when the entry begins.
    Leader,
    Node(NodeId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// The first half of the order against the rest.
    Halves,
    /// The target against all others.
    Alone,
    /// The first majority of the order against the rest, with the leader on a chosen side.
    Majority,
    /// The first node of the order talks to both halves of the rest.
    Bridge,
    /// The target can send but not receive, or the reverse.
    OneWay,
}

/// How a process is ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndKind {
    /// The process is killed. Nothing on the disk changes.
    Killed,
    PowerFailure,
    /// A file operation fails, and the node has to end by itself.
    StorageError,
}

/// A second end, during the recovery that follows the first one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Second {
    pub kind: EndKind,
    /// The operation of the recovery at which it comes, from 1.
    pub k: u64,
}

/// What an entry does. Every duration is in units of virtual time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    Crash {
        target: Target,
        /// A power failure, and not only a killed process.
        power: bool,
        /// The operation of the node at which the process ends. 0 is at once.
        k: u64,
        restart_after: u64,
        second: Option<Second>,
    },
    StorageError {
        target: Target,
        /// The first file operation from this one on fails, `k` at least 1.
        k: u64,
        restart_after: u64,
        second: Option<Second>,
    },
    Pause {
        target: Target,
        duration: u64,
    },
    SlowDisk {
        target: Target,
        duration: u64,
        sync_time: u64,
    },
    TickRate {
        target: Target,
        duration: u64,
        period: u64,
    },
    Partition {
        shape: Shape,
        /// `Majority`: the leader is on the majority side. `OneWay`: the target sends and
        /// doesn't receive.
        flag: bool,
        /// Every node once. The shape cuts this order into its sides.
        order: Vec<NodeId>,
        target: Target,
        duration: u64,
    },
    Weather {
        /// `None` is every link.
        link: Option<(NodeId, NodeId)>,
        duration: u64,
        /// Chances in thousandths.
        loss: u64,
        doubling: u64,
        delay_max: u64,
    },
    Hold {
        from: NodeId,
        to: NodeId,
        duration: u64,
        /// The messages themselves wait, and not only a copy of each.
        all: bool,
    },
}

impl Fault {
    /// How long it is active. A crash or an error isn't: it ends a process once.
    #[must_use]
    pub fn duration(&self) -> Option<u64> {
        match self {
            Self::Crash { .. } | Self::StorageError { .. } => None,
            Self::Pause { duration, .. }
            | Self::SlowDisk { duration, .. }
            | Self::TickRate { duration, .. }
            | Self::Partition { duration, .. }
            | Self::Weather { duration, .. }
            | Self::Hold { duration, .. } => Some(*duration),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// Given once by the generator. It chooses the stream for the details of the entry.
    pub number: u64,
    /// The time at which the entry begins.
    pub at: u64,
    pub fault: Fault,
}

/// The kinds in the order of Sim 6.2. Operation has no entries yet.
const KINDS: [Option<Kind>; 9] = [
    Some(Kind::Crash),
    Some(Kind::StorageError),
    Some(Kind::Pause),
    Some(Kind::SlowDisk),
    Some(Kind::TickRate),
    Some(Kind::Partition),
    Some(Kind::Weather),
    Some(Kind::Hold),
    None,
];

#[derive(Clone, Copy)]
enum Kind {
    Crash,
    StorageError,
    Pause,
    SlowDisk,
    TickRate,
    Partition,
    Weather,
    Hold,
}

/// The entries of a run, sorted by time and then by number.
///
/// Every draw takes one number of stream 2, and every field of an entry is drawn, used or not.
/// The kinds that come later have their coin here and will draw their entries after all others,
/// so that building them moves no earlier draw and no number of an entry (Sim 6.4).
#[must_use]
pub fn draw(seed: u64, settings: &Settings) -> Vec<Entry> {
    let mut rng = stream(seed, SCHEDULE);
    let mut draw = Draw(|n| below(&mut rng, n));
    let chosen = KINDS.map(|kind| (draw.coin(), kind));
    let used = chosen
        .into_iter()
        .filter_map(|(used, kind)| kind.filter(|_| used));
    // The storage errors came later, so their entries come behind all others.
    let mut used: Vec<Kind> = used.collect();
    used.sort_by_key(|&kind| matches!(kind, Kind::StorageError));
    let mut entries = Vec::new();
    for kind in used {
        for _ in 0..draw.range(1, 6) {
            let at = draw.0(settings.faulty_ticks * TICK);
            let fault = draw.fault(kind, settings.nodes);
            let number = entries.len() as u64;
            entries.push(Entry { number, at, fault });
        }
    }
    entries.sort_by_key(|entry| (entry.at, entry.number));
    entries
}

/// Draws from the schedule stream: a number below the given one.
struct Draw<F>(F);

impl<F: FnMut(u64) -> u64> Draw<F> {
    fn range(&mut self, low: u64, high: u64) -> u64 {
        low + self.0(high - low + 1)
    }

    fn ticks(&mut self, low: u64, high: u64) -> u64 {
        self.range(low, high) * TICK
    }

    fn coin(&mut self) -> bool {
        self.0(2) == 1
    }

    fn node(&mut self, nodes: u64) -> NodeId {
        NodeId(self.range(1, nodes))
    }

    /// The leader, or one of the nodes.
    fn target(&mut self, nodes: u64) -> Target {
        match self.0(nodes + 1) {
            0 => Target::Leader,
            node => Target::Node(NodeId(node)),
        }
    }

    /// Two different nodes, if there are two.
    fn link(&mut self, nodes: u64) -> (NodeId, NodeId) {
        let from = self.node(nodes);
        let other = 1 + self.0(nodes.saturating_sub(1).max(1));
        let to = match nodes {
            1 => from,
            _ if other >= from.0 => NodeId(other + 1),
            _ => NodeId(other),
        };
        (from, to)
    }

    /// Every node once, in a random order.
    fn order(&mut self, nodes: u64) -> Vec<NodeId> {
        let mut order: Vec<NodeId> = (1..=nodes).map(NodeId).collect();
        for last in (1..order.len()).rev() {
            let other = self.0(last as u64 + 1);
            order.swap(last, usize::try_from(other).unwrap_or(last));
        }
        order
    }

    /// Whether there is a second end, at which operation of the recovery, and of which kind.
    fn second(&mut self) -> Option<Second> {
        let [whether, k, kind] = [4, 10, 3].map(|n| self.0(n));
        let kind = match kind {
            0 => EndKind::Killed,
            1 => EndKind::PowerFailure,
            _ => EndKind::StorageError,
        };
        (whether == 0).then_some(Second { kind, k: k + 1 })
    }

    fn fault(&mut self, kind: Kind, nodes: u64) -> Fault {
        match kind {
            Kind::Crash => {
                let target = self.target(nodes);
                let at_once = self.0(4) == 0;
                let k = self.range(1, 30);
                let power = self.coin();
                let restart_after = self.ticks(1, 50);
                Fault::Crash {
                    target,
                    power,
                    k: if at_once { 0 } else { k },
                    restart_after,
                    second: self.second(),
                }
            }
            Kind::StorageError => Fault::StorageError {
                target: self.target(nodes),
                k: self.range(1, 30),
                restart_after: self.ticks(1, 50),
                second: self.second(),
            },
            Kind::Pause => Fault::Pause {
                target: self.target(nodes),
                duration: self.ticks(1, 100),
            },
            Kind::SlowDisk => Fault::SlowDisk {
                target: self.target(nodes),
                duration: self.ticks(10, 100),
                sync_time: self.range(500, 5000),
            },
            Kind::TickRate => Fault::TickRate {
                target: self.target(nodes),
                duration: self.ticks(20, 200),
                period: self.range(500, 2000),
            },
            Kind::Partition => {
                let shape = match self.0(5) {
                    0 => Shape::Halves,
                    1 => Shape::Alone,
                    2 => Shape::Majority,
                    3 => Shape::Bridge,
                    _ => Shape::OneWay,
                };
                Fault::Partition {
                    shape,
                    order: self.order(nodes),
                    target: self.target(nodes),
                    flag: self.coin(),
                    duration: self.ticks(10, 150),
                }
            }
            Kind::Weather => {
                let all = self.coin();
                let link = self.link(nodes);
                Fault::Weather {
                    link: (!all).then_some(link),
                    duration: self.ticks(10, 150),
                    loss: self.range(0, 300),
                    doubling: self.range(0, 300),
                    delay_max: self.range(500, 10_000),
                }
            }
            Kind::Hold => {
                let (from, to) = self.link(nodes);
                Fault::Hold {
                    from,
                    to,
                    duration: self.ticks(5, 100),
                    all: self.coin(),
                }
            }
        }
    }
}

/// A schedule that no generator and no shortening of one can give.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Invalid {
    #[error("entry {0} of the schedule is out of order or has a number of another entry")]
    Order(u64),
    #[error("entry {0} of the schedule names a node or a value that can't be")]
    Value(u64),
}

/// Sorted, numbered once, and every node and value one that can be. Ranges aren't checked: a
/// script writes its own.
///
/// # Errors
/// The first entry that isn't valid for a cluster of `nodes`.
pub fn check(entries: &[Entry], nodes: u64) -> Result<(), Invalid> {
    let mut numbers = BTreeSet::new();
    let mut before = None;
    for entry in entries {
        let place = (entry.at, entry.number);
        if before.is_some_and(|before| before > place) || !numbers.insert(entry.number) {
            return Err(Invalid::Order(entry.number));
        }
        before = Some(place);
        if !possible(&entry.fault, nodes) {
            return Err(Invalid::Value(entry.number));
        }
    }
    Ok(())
}

fn possible(fault: &Fault, nodes: u64) -> bool {
    let node = |node: &NodeId| (1..=nodes).contains(&node.0);
    let target = |target: &Target| match target {
        Target::Leader => true,
        Target::Node(one) => node(one),
    };
    let link = |from: &NodeId, to: &NodeId| node(from) && node(to) && (from != to || nodes == 1);
    let later = |second: &Option<Second>| second.is_none_or(|second| second.k > 0);
    match fault {
        Fault::Crash {
            target: one,
            restart_after,
            second,
            ..
        } => target(one) && *restart_after > 0 && later(second),
        Fault::StorageError {
            target: one,
            k,
            restart_after,
            second,
        } => target(one) && *k > 0 && *restart_after > 0 && later(second),
        Fault::Pause {
            target: one,
            duration,
        } => target(one) && *duration > 0,
        Fault::SlowDisk {
            target: one,
            duration,
            sync_time,
        } => target(one) && *duration > 0 && *sync_time > 0,
        Fault::TickRate {
            target: one,
            duration,
            period,
        } => target(one) && *duration > 0 && *period > 0,
        Fault::Partition {
            order,
            target: one,
            duration,
            ..
        } => {
            let each: BTreeSet<&NodeId> = order.iter().filter(|one| node(one)).collect();
            let all = each.len() as u64 == nodes && order.len() == each.len();
            all && target(one) && *duration > 0
        }
        Fault::Weather {
            link: one,
            duration,
            delay_max,
            ..
        } => {
            one.as_ref().is_none_or(|(from, to)| link(from, to)) && *duration > 0 && *delay_max > 0
        }
        Fault::Hold {
            from, to, duration, ..
        } => link(from, to) && *duration > 0,
    }
}
