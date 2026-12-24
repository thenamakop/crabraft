//! The way of a message (Sim 5.1). The weather is calm: a message arrives after a delay.

use std::collections::BTreeMap;

use crabraft_core::NodeId;

use crate::rng::{Draws, PLACES, draws, scale};

/// A mistake of the simulator, not of Raft.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Internal {
    #[error("more than 2^20 messages from node {from} to node {to} at time {time}")]
    PlacesFull { from: u64, to: u64, time: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fate {
    pub draws: Draws,
    /// The virtual time at which the message arrives.
    pub arrival: u64,
}

#[derive(Debug)]
pub struct Network {
    seed: u64,
    calm_delay: u64,
    /// For each link, the last time of sending and the next free place at that time.
    pub(crate) places: BTreeMap<(NodeId, NodeId), (u64, u64)>,
}

impl Network {
    #[must_use]
    pub fn new(seed: u64, calm_delay: u64) -> Self {
        Self {
            seed,
            calm_delay,
            places: BTreeMap::new(),
        }
    }

    /// The fate of a message that `from` sends to `to` now.
    ///
    /// # Errors
    /// If the link has no place left at this time.
    pub fn send(&mut self, from: NodeId, to: NodeId, now: u64) -> Result<Fate, Internal> {
        let (time, next) = self.places.entry((from, to)).or_insert((now, 0));
        if *time != now {
            (*time, *next) = (now, 0);
        }
        if *next >= PLACES {
            return Err(Internal::PlacesFull {
                from: from.0,
                to: to.0,
                time: now,
            });
        }
        let draws = draws(self.seed, from, to, now, *next);
        *next += 1;
        // At least one unit, at most the largest calm delay.
        let arrival = now + 1 + scale(draws.delay, self.calm_delay);
        Ok(Fate { draws, arrival })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn a_hundred_replies_at_one_time_get_a_hundred_fates() {
        let mut network = Network::new(1, 500);
        let fates: Vec<Fate> = (0..100)
            .map(|_| network.send(NodeId(2), NodeId(1), 7000).unwrap())
            .collect();
        let draws: BTreeSet<u64> = fates.iter().map(|fate| fate.draws.delay).collect();
        assert_eq!(draws.len(), 100);
        assert!(fates.iter().all(|f| (7001..=7500).contains(&f.arrival)));
    }

    #[test]
    fn each_link_and_time_counts_its_places_from_0() {
        let mut network = Network::new(1, 500);
        let first = network.send(NodeId(2), NodeId(1), 7000).unwrap();
        let other_link = network.send(NodeId(3), NodeId(1), 7000).unwrap();
        let later = network.send(NodeId(2), NodeId(1), 7001).unwrap();
        let mut fresh = Network::new(1, 500);
        assert_eq!(fresh.send(NodeId(2), NodeId(1), 7001).unwrap(), later);
        assert_ne!(first.draws, other_link.draws);
    }

    #[test]
    fn a_link_has_two_to_the_twentieth_places_at_one_time() {
        let mut network = Network::new(1, 500);
        network
            .places
            .insert((NodeId(2), NodeId(1)), (7000, PLACES - 1));
        assert!(network.send(NodeId(2), NodeId(1), 7000).is_ok());
        let full = Internal::PlacesFull {
            from: 2,
            to: 1,
            time: 7000,
        };
        assert_eq!(network.send(NodeId(2), NodeId(1), 7000), Err(full));
    }
}
