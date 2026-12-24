//! The fate of a message (Sim 5.1): lost or not, when it arrives, and whether twice.

use std::collections::BTreeMap;

use crabraft_core::NodeId;

use crate::faults::Weather;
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
    pub lost: bool,
    /// The units from the sending to the arrival.
    pub delay: u64,
    /// The units up to the arrival of a second copy, if the message is doubled.
    pub copy: Option<u64>,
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

    /// At least one unit, at most the largest calm delay.
    #[must_use]
    pub fn calm(&self, x: u64) -> u64 {
        1 + scale(x, self.calm_delay)
    }

    /// The fate of a message that `from` sends to `to` now, in this weather. `None` is calm.
    ///
    /// # Errors
    /// If the link has no place left at this time.
    pub fn send(
        &mut self,
        from: NodeId,
        to: NodeId,
        now: u64,
        weather: Option<Weather>,
    ) -> Result<Fate, Internal> {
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
        let weather = weather.unwrap_or(Weather {
            loss: 0,
            doubling: 0,
            delay_max: self.calm_delay,
        });
        let delay = |x| 1 + scale(x, weather.delay_max);
        let doubled = scale(draws.doubled, 1000) < weather.doubling;
        Ok(Fate {
            draws,
            lost: scale(draws.lost, 1000) < weather.loss,
            delay: delay(draws.delay),
            copy: doubled.then(|| delay(draws.copy_delay)),
        })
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
            .map(|_| network.send(NodeId(2), NodeId(1), 7000, None).unwrap())
            .collect();
        let draws: BTreeSet<u64> = fates.iter().map(|fate| fate.draws.delay).collect();
        assert_eq!(draws.len(), 100);
        assert!(fates.iter().all(|f| (1..=500).contains(&f.delay)));
    }

    #[test]
    fn each_link_and_time_counts_its_places_from_0() {
        let mut network = Network::new(1, 500);
        let first = network.send(NodeId(2), NodeId(1), 7000, None).unwrap();
        let other_link = network.send(NodeId(3), NodeId(1), 7000, None).unwrap();
        let later = network.send(NodeId(2), NodeId(1), 7001, None).unwrap();
        let mut fresh = Network::new(1, 500);
        assert_eq!(fresh.send(NodeId(2), NodeId(1), 7001, None).unwrap(), later);
        assert_ne!(first.draws, other_link.draws);
    }

    #[test]
    fn a_link_has_two_to_the_twentieth_places_at_one_time() {
        let mut network = Network::new(1, 500);
        network
            .places
            .insert((NodeId(2), NodeId(1)), (7000, PLACES - 1));
        assert!(network.send(NodeId(2), NodeId(1), 7000, None).is_ok());
        let full = Internal::PlacesFull {
            from: 2,
            to: 1,
            time: 7000,
        };
        assert_eq!(network.send(NodeId(2), NodeId(1), 7000, None), Err(full));
    }
}
