//! The faults of the schedule that are active now, and which of them counts (Sim 6.2, 6.3).

use std::collections::BTreeSet;

use crabraft_core::NodeId;

use crate::schedule::{Fault, Shape, Target};

/// One direction between two nodes.
pub type Link = (NodeId, NodeId);

/// The chances and the range of delays of a link. Chances are in thousandths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Weather {
    pub loss: u64,
    pub doubling: u64,
    pub delay_max: u64,
}

/// What one entry does while it is active, with its node chosen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Active {
    Pause(NodeId),
    /// With the sync time.
    SlowDisk(NodeId, u64),
    /// With the units between two ticks.
    TickRate(NodeId, u64),
    Cut(BTreeSet<Link>),
    Weather {
        /// `None` is every link.
        link: Option<Link>,
        weather: Weather,
    },
    Hold {
        link: Link,
        all: bool,
    },
}

/// The links that a partition cuts. `node` is its target, or for `Majority` the leader.
/// `None` if the shape needs a node and has none.
#[must_use]
pub fn cut_links(
    shape: Shape,
    flag: bool,
    order: &[NodeId],
    node: Option<NodeId>,
) -> Option<BTreeSet<Link>> {
    let half = order.len() / 2;
    // The two sides that can't talk to each other.
    let (one, other): (Vec<NodeId>, Vec<NodeId>) = match shape {
        Shape::Halves => (order[..half].to_vec(), order[half..].to_vec()),
        Shape::Bridge => {
            let rest = order.get(1..).unwrap_or_default();
            let middle = rest.len() / 2;
            (rest[..middle].to_vec(), rest[middle..].to_vec())
        }
        Shape::Majority => {
            let leader = node?;
            let majority = order.len() / 2 + 1;
            let mut order = order.to_vec();
            let at = order.iter().position(|&one| one == leader)?;
            if (at < majority) != flag && majority < order.len() {
                // It changes places with the node on the other side of the border.
                let other = if flag { majority - 1 } else { majority };
                order.swap(at, other);
            }
            (order[..majority].to_vec(), order[majority..].to_vec())
        }
        Shape::Alone | Shape::OneWay => {
            let node = node?;
            let rest = order.iter().copied().filter(|&one| one != node);
            (vec![node], rest.collect())
        }
    };
    let links = one.iter().flat_map(|&a| {
        other.iter().flat_map(move |&b| match (shape, flag) {
            // It sends and doesn't receive.
            (Shape::OneWay, true) => vec![(b, a)],
            (Shape::OneWay, false) => vec![(a, b)],
            _ => vec![(a, b), (b, a)],
        })
    });
    Some(links.collect())
}

/// What an entry does from now on, and the node that it chose. `leader` is the leader at this
/// moment. A crash is not active for a time, and so has nothing here.
#[must_use]
pub fn resolve(fault: &Fault, leader: Option<NodeId>) -> (Option<NodeId>, Option<Active>) {
    let chosen = |target: Target| match target {
        Target::Leader => leader,
        Target::Node(node) => Some(node),
    };
    match fault {
        Fault::Crash { target, .. } | Fault::StorageError { target, .. } => (chosen(*target), None),
        Fault::Pause { target, .. } => {
            let node = chosen(*target);
            (node, node.map(Active::Pause))
        }
        Fault::SlowDisk {
            target, sync_time, ..
        } => {
            let node = chosen(*target);
            (node, node.map(|node| Active::SlowDisk(node, *sync_time)))
        }
        Fault::TickRate { target, period, .. } => {
            let node = chosen(*target);
            (node, node.map(|node| Active::TickRate(node, *period)))
        }
        Fault::Partition {
            shape,
            flag,
            order,
            target,
            ..
        } => {
            let node = match shape {
                Shape::Halves | Shape::Bridge => None,
                Shape::Majority => leader,
                Shape::Alone | Shape::OneWay => chosen(*target),
            };
            (node, cut_links(*shape, *flag, order, node).map(Active::Cut))
        }
        Fault::Weather {
            link,
            loss,
            doubling,
            delay_max,
            ..
        } => {
            let weather = Weather {
                loss: *loss,
                doubling: *doubling,
                delay_max: *delay_max,
            };
            (
                None,
                Some(Active::Weather {
                    link: *link,
                    weather,
                }),
            )
        }
        Fault::Hold { from, to, all, .. } => (
            None,
            Some(Active::Hold {
                link: (*from, *to),
                all: *all,
            }),
        ),
    }
}

#[derive(Debug, Default)]
pub struct Faults {
    /// In the order in which they began: of two values, the later one counts.
    active: Vec<(u64, Active)>,
    /// The entries that have had their first effect.
    shown: BTreeSet<u64>,
}

impl Faults {
    pub fn begin(&mut self, number: u64, active: Active) {
        self.active.push((number, active));
    }

    pub fn end(&mut self, number: u64) {
        self.active.retain(|(one, _)| *one != number);
    }

    /// Ends every entry, and says which were active.
    pub fn end_all(&mut self) -> Vec<u64> {
        self.active.drain(..).map(|(number, _)| number).collect()
    }

    /// What the entry that began last says, of those that `of` picks.
    fn latest<T>(&self, of: impl Fn(&Active) -> Option<T>) -> Option<(u64, T)> {
        let mut newest_first = self.active.iter().rev();
        newest_first.find_map(|(number, active)| Some((*number, of(active)?)))
    }

    /// The pause that holds a node, if one does.
    #[must_use]
    pub fn paused(&self, node: NodeId) -> Option<u64> {
        let of = |active: &Active| (*active == Active::Pause(node)).then_some(());
        self.latest(of).map(|(number, ())| number)
    }

    /// The entry and its sync time, if one holds for the node.
    #[must_use]
    pub fn sync_time(&self, node: NodeId) -> Option<(u64, u64)> {
        self.latest(|active| match active {
            Active::SlowDisk(one, time) if *one == node => Some(*time),
            _ => None,
        })
    }

    /// The entry and its tick period, if one holds for the node.
    #[must_use]
    pub fn tick_period(&self, node: NodeId) -> Option<(u64, u64)> {
        self.latest(|active| match active {
            Active::TickRate(one, period) if *one == node => Some(*period),
            _ => None,
        })
    }

    /// The weather entry that counts for a link.
    #[must_use]
    pub fn weather(&self, link: Link) -> Option<(u64, Weather)> {
        self.latest(|active| match active {
            Active::Weather { link: one, weather } if one.is_none_or(|one| one == link) => {
                Some(*weather)
            }
            _ => None,
        })
    }

    /// The hold of this form that counts for a link.
    #[must_use]
    pub fn hold(&self, link: Link, all: bool) -> Option<u64> {
        let of = |active: &Active| (*active == Active::Hold { link, all }).then_some(());
        self.latest(of).map(|(number, ())| number)
    }

    /// Every entry that cuts a link.
    #[must_use]
    pub fn cutting(&self, link: Link) -> Vec<u64> {
        let active = self.active.iter();
        active
            .filter(|(_, active)| matches!(active, Active::Cut(links) if links.contains(&link)))
            .map(|(number, _)| *number)
            .collect()
    }

    /// Says whether this is the first effect of the entry.
    pub fn first_effect(&mut self, number: u64) -> bool {
        self.shown.insert(number)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(value: u64) -> NodeId {
        NodeId(value)
    }

    /// Both directions between each node of one side and each node of the other.
    fn both(one: &[u64], other: &[u64]) -> BTreeSet<Link> {
        one.iter()
            .flat_map(|&a| {
                other
                    .iter()
                    .flat_map(move |&b| [(n(a), n(b)), (n(b), n(a))])
            })
            .collect()
    }

    #[test]
    fn each_partition_shape_cuts_these_links() {
        let order: Vec<NodeId> = [3, 1, 4, 5, 2].map(n).to_vec();
        let cut = |shape, flag, node: Option<u64>| cut_links(shape, flag, &order, node.map(n));
        assert_eq!(
            cut(Shape::Halves, false, None),
            Some(both(&[3, 1], &[4, 5, 2]))
        );
        assert_eq!(
            cut(Shape::Alone, false, Some(4)),
            Some(both(&[4], &[1, 2, 3, 5]))
        );
        // The leader is in the minority of the order and has to be on the majority side.
        assert_eq!(
            cut(Shape::Majority, true, Some(2)),
            Some(both(&[3, 1, 2], &[5, 4]))
        );
        // The leader is in the majority and has to be in the minority.
        assert_eq!(
            cut(Shape::Majority, false, Some(1)),
            Some(both(&[3, 5, 4], &[1, 2]))
        );
        // Already on its side.
        assert_eq!(
            cut(Shape::Majority, true, Some(3)),
            Some(both(&[3, 1, 4], &[5, 2]))
        );
        assert_eq!(
            cut(Shape::Bridge, false, None),
            Some(both(&[1, 4], &[5, 2]))
        );
        let to_4 = [1, 2, 3, 5].map(|a| (n(a), n(4))).into_iter().collect();
        assert_eq!(cut(Shape::OneWay, true, Some(4)), Some(to_4));
        let from_4 = [1, 2, 3, 5].map(|a| (n(4), n(a))).into_iter().collect();
        assert_eq!(cut(Shape::OneWay, false, Some(4)), Some(from_4));
        for shape in [Shape::Alone, Shape::Majority, Shape::OneWay] {
            assert_eq!(cut(shape, true, None), None, "{shape:?} needs a node");
        }
        for nodes in [1, 3, 4] {
            let order: Vec<NodeId> = (1..=nodes).map(n).collect();
            for shape in [Shape::Halves, Shape::Bridge] {
                let links = cut_links(shape, false, &order, None).unwrap();
                assert!(links.iter().all(|(a, b)| a != b), "{shape:?} {nodes}");
            }
        }
    }

    #[test]
    fn a_partition_takes_the_node_that_it_needs() {
        let fault = |shape, target| Fault::Partition {
            shape,
            flag: true,
            order: [1, 2, 3].map(n).to_vec(),
            target,
            duration: 1,
        };
        let (node, active) = resolve(&fault(Shape::Alone, Target::Node(n(2))), Some(n(3)));
        assert_eq!((node, active.is_some()), (Some(n(2)), true));
        let (node, _) = resolve(&fault(Shape::Alone, Target::Leader), Some(n(3)));
        assert_eq!(node, Some(n(3)));
        // A majority is made around the leader, whatever the target says.
        let (node, _) = resolve(&fault(Shape::Majority, Target::Node(n(2))), Some(n(3)));
        assert_eq!(node, Some(n(3)));
        let without = resolve(&fault(Shape::Majority, Target::Node(n(2))), None);
        assert_eq!(without, (None, None));
        let (node, active) = resolve(&fault(Shape::Halves, Target::Leader), None);
        assert_eq!((node, active.is_some()), (None, true));
    }

    #[test]
    fn the_entry_that_began_last_decides() {
        let mut faults = Faults::default();
        let link = (n(1), n(2));
        let weather = |loss| Weather {
            loss,
            doubling: 0,
            delay_max: 500,
        };
        let entries = [
            Active::SlowDisk(n(1), 3000),
            Active::TickRate(n(1), 2000),
            Active::Weather {
                link: None,
                weather: weather(10),
            },
            Active::SlowDisk(n(1), 1000),
            Active::TickRate(n(1), 600),
            Active::Weather {
                link: Some(link),
                weather: weather(20),
            },
            Active::Pause(n(1)),
            Active::Pause(n(1)),
        ];
        for (number, active) in (0..).zip(entries) {
            faults.begin(number, active);
        }
        assert_eq!(faults.sync_time(n(1)), Some((3, 1000)));
        assert_eq!(faults.tick_period(n(1)), Some((4, 600)));
        assert_eq!(faults.weather(link), Some((5, weather(20))));
        assert_eq!(faults.weather((n(2), n(1))), Some((2, weather(10))));
        assert_eq!(faults.paused(n(1)), Some(7));
        assert_eq!(faults.sync_time(n(2)), None);
        // The later ones end, and the earlier ones hold again.
        for number in [3, 4, 5, 7] {
            faults.end(number);
        }
        assert_eq!(faults.sync_time(n(1)), Some((0, 3000)));
        assert_eq!(faults.tick_period(n(1)), Some((1, 2000)));
        assert_eq!(faults.weather(link), Some((2, weather(10))));
        assert_eq!(faults.paused(n(1)), Some(6));
    }
}
