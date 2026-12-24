//! The settings of one run (Sim 6.4). All of them are drawn from the start, also those that a
//! later part of the simulator uses, so that adding it changes no other draw.

use crate::rng::{SETTINGS, below, stream};

/// Units of virtual time in a normal tick (Sim 4.1).
pub const TICK: u64 = 1000;
/// The largest `record_bytes`: what one log record holds beside its envelope (Raft design 4).
pub const MAX_RECORD_BYTES: u64 = (4 << 20) - crabraft_core::ENVELOPE_OVERHEAD;
const MOST_NODES: usize = 5;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    pub nodes: u64,
    /// `PreVote` and `CheckQuorum`, one value for each node.
    pub switch: Vec<bool>,
    pub heartbeat_ticks: u64,
    pub election_ticks: u64,
    pub max_batch_entries: u64,
    pub segment_bytes: u64,
    pub record_bytes: u64,
    pub snapshot_after: u64,
    pub transfer_ticks: u64,
    pub faulty_ticks: u64,
    pub clients: u64,
    pub keys: u64,
    pub operations_per_key: u64,
    pub max_sessions: u64,
    /// The client's waiting time for one try, in ticks.
    pub client_wait_ticks: u64,
    /// The client's deadline for one operation, in ticks.
    pub client_deadline_ticks: u64,
    /// The largest delay of a message in calm weather, in units. The smallest is 1.
    pub calm_delay: u64,
    /// The sync time, in units.
    pub sync_time: u64,
    /// The first tick of each node, in units after its first start.
    pub first_ticks: Vec<u64>,
}

/// Which of the two conditions of a stable leader the settings break (Sim 8.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("a leader can step down: election_ticks is not above heartbeat_ticks + 2D + 3S")]
    LeaderStepsDown,
    #[error("a follower can time out: election_ticks is below heartbeat_ticks + 1 + D + 2S")]
    FollowersTimeOut,
}

impl Settings {
    /// Fixed settings for a script, which sets what it needs: calm, no switch, every first
    /// tick after one period.
    #[must_use]
    pub fn script(nodes: u64) -> Self {
        let count = usize::try_from(nodes).unwrap_or(MOST_NODES);
        Self {
            nodes,
            switch: vec![false; count],
            heartbeat_ticks: 1,
            election_ticks: 8,
            max_batch_entries: 64,
            segment_bytes: 4096,
            record_bytes: MAX_RECORD_BYTES,
            snapshot_after: 50,
            transfer_ticks: 1,
            faulty_ticks: 200,
            clients: 1,
            keys: 1,
            operations_per_key: 10,
            max_sessions: 1024,
            client_wait_ticks: 8,
            client_deadline_ticks: 2 * 8 + nodes * 8,
            calm_delay: 500,
            sync_time: 250,
            first_ticks: vec![TICK; count],
        }
    }

    /// The settings of a run, in the order of the table in Sim 6.4. Every draw takes one
    /// number, and the values per node are drawn five times, so the number of nodes moves no
    /// later draw.
    #[must_use]
    pub fn draw(seed: u64) -> Self {
        let mut rng = stream(seed, SETTINGS);
        let mut draw = |n| below(&mut rng, n);
        let nodes = [1, 3, 3, 3, 3, 4, 5, 5, 5, 5][index(draw(10))];
        let mode = draw(3);
        let coins: [bool; MOST_NODES] = std::array::from_fn(|_| draw(2) == 1);
        let switch = coins.map(|coin| match mode {
            0 => true,
            1 => false,
            _ => coin,
        });
        let heartbeat_ticks = 1 + draw(4);
        let election_ticks = 2 * heartbeat_ticks + 1 + draw(6 * heartbeat_ticks);
        let max_batch_entries = [1, 2, 3, 8, 64][index(draw(5))];
        let segment_bytes = 1 + draw(4096);
        let record_bytes = [200, 500, MAX_RECORD_BYTES][index(draw(3))];
        let snapshot_after = 5 + draw(46);
        let transfer_ticks = 1 + draw(20);
        let faulty_ticks = 200 + draw(401);
        let clients = 1 + draw(5);
        let keys = 1 + draw(4);
        let operations_per_key = 10 + draw(31);
        let small = draw(4) == 0;
        let few = 2 + draw(3);
        let first: [u64; MOST_NODES] = std::array::from_fn(|_| 1 + draw(TICK));
        let count = index(nodes);
        Self {
            nodes,
            switch: switch[..count].to_vec(),
            heartbeat_ticks,
            election_ticks,
            max_batch_entries,
            segment_bytes,
            record_bytes,
            snapshot_after,
            transfer_ticks,
            faulty_ticks,
            clients,
            keys,
            operations_per_key,
            max_sessions: if small { few } else { 1024 },
            client_wait_ticks: 8,
            client_deadline_ticks: 2 * election_ticks + nodes * 8,
            calm_delay: 500,
            sync_time: 250,
            first_ticks: first[..count].to_vec(),
        }
    }

    /// Whether a cluster without a mistake can keep a leader: the two conditions of Sim 8.3,
    /// compared in units.
    ///
    /// # Errors
    /// The condition that the settings break.
    pub fn check(&self) -> Result<(), Refused> {
        let election = self.election_ticks * TICK;
        let heartbeat = self.heartbeat_ticks * TICK;
        let (delay, sync) = (self.calm_delay, self.sync_time);
        if election <= heartbeat + 2 * delay + 3 * sync {
            return Err(Refused::LeaderStepsDown);
        }
        if election < heartbeat + TICK + delay + 2 * sync {
            return Err(Refused::FollowersTimeOut);
        }
        Ok(())
    }
}

fn index(value: u64) -> usize {
    usize::try_from(value).expect("a small value")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn the_settings_of_a_seed_are_these() {
        let expected = Settings {
            nodes: 3,
            switch: vec![true, false, false],
            heartbeat_ticks: 1,
            election_ticks: 8,
            max_batch_entries: 64,
            segment_bytes: 640,
            record_bytes: 200,
            snapshot_after: 11,
            transfer_ticks: 1,
            faulty_ticks: 327,
            clients: 3,
            keys: 2,
            operations_per_key: 20,
            max_sessions: 4,
            client_wait_ticks: 8,
            client_deadline_ticks: 2 * 8 + 3 * 8,
            calm_delay: 500,
            sync_time: 250,
            first_ticks: vec![871, 65, 81],
        };
        assert_eq!(Settings::draw(1), expected);
    }

    #[test]
    fn every_setting_is_in_its_range() {
        let all: Vec<Settings> = (0..1000).map(Settings::draw).collect();
        for s in &all {
            let nodes = usize::try_from(s.nodes).unwrap();
            assert!([1, 3, 4, 5].contains(&s.nodes), "{s:?}");
            assert_eq!(s.switch.len(), nodes);
            assert_eq!(s.first_ticks.len(), nodes);
            assert!((1..=4).contains(&s.heartbeat_ticks), "{s:?}");
            let election = 2 * s.heartbeat_ticks + 1..=8 * s.heartbeat_ticks;
            assert!(election.contains(&s.election_ticks), "{s:?}");
            assert!([1, 2, 3, 8, 64].contains(&s.max_batch_entries), "{s:?}");
            assert!((1..=4096).contains(&s.segment_bytes), "{s:?}");
            assert!(
                [200, 500, MAX_RECORD_BYTES].contains(&s.record_bytes),
                "{s:?}"
            );
            assert!((5..=50).contains(&s.snapshot_after), "{s:?}");
            assert!((1..=20).contains(&s.transfer_ticks), "{s:?}");
            assert!((200..=600).contains(&s.faulty_ticks), "{s:?}");
            assert!((1..=5).contains(&s.clients), "{s:?}");
            assert!((1..=4).contains(&s.keys), "{s:?}");
            assert!((10..=40).contains(&s.operations_per_key), "{s:?}");
            assert!([2, 3, 4, 1024].contains(&s.max_sessions), "{s:?}");
            assert_eq!(s.client_wait_ticks, 8);
            assert_eq!(s.client_deadline_ticks, 2 * s.election_ticks + s.nodes * 8);
            assert_eq!((s.calm_delay, s.sync_time), (500, 250));
            assert_eq!(s.check(), Ok(()), "{s:?}");
        }
        let values = |f: fn(&Settings) -> u64| all.iter().map(f).collect::<BTreeSet<_>>();
        assert_eq!(values(|s| s.nodes).len(), 4);
        assert_eq!(values(|s| s.heartbeat_ticks).len(), 4);
        assert_eq!(values(|s| s.max_batch_entries).len(), 5);
        assert_eq!(values(|s| s.record_bytes).len(), 3);
        assert_eq!(values(|s| s.max_sessions).len(), 4);
        // Both bounds of election_ticks, on, off and mixed switches.
        assert!(
            all.iter()
                .any(|s| s.election_ticks == 2 * s.heartbeat_ticks + 1)
        );
        assert!(
            all.iter()
                .any(|s| s.election_ticks == 8 * s.heartbeat_ticks)
        );
        assert!(
            all.iter()
                .any(|s| s.nodes > 1 && s.switch.iter().all(|&on| on))
        );
        assert!(
            all.iter()
                .any(|s| s.nodes > 1 && s.switch.iter().all(|&on| !on))
        );
        assert!(
            all.iter()
                .any(|s| s.switch.contains(&true) && s.switch.contains(&false))
        );
    }

    #[test]
    fn first_ticks_are_in_range_and_mostly_differ() {
        let (mut runs, mut differ) = (0, 0);
        for s in (0..1000).map(Settings::draw) {
            assert!(
                s.first_ticks.iter().all(|t| (1..=TICK).contains(t)),
                "{s:?}"
            );
            if s.nodes > 1 {
                runs += 1;
                let different: BTreeSet<_> = s.first_ticks.iter().collect();
                differ += u32::from(different.len() > 1);
            }
        }
        assert!(runs > 800 && differ * 10 > runs * 9, "{differ} of {runs}");
    }

    #[test]
    fn a_script_starts_every_tick_at_one_period() {
        let s = Settings::script(5);
        assert_eq!(s.first_ticks, vec![TICK; 5]);
        assert_eq!(s.switch, vec![false; 5]);
        assert_eq!((s.nodes, s.check()), (5, Ok(())));
    }

    /// `heartbeat_ticks` = 1, with *D* and *S* in units.
    fn timing(election_ticks: u64, calm_delay: u64, sync_time: u64) -> Result<(), Refused> {
        let mut settings = Settings::script(3);
        settings.heartbeat_ticks = 1;
        settings.election_ticks = election_ticks;
        settings.calm_delay = calm_delay;
        settings.sync_time = sync_time;
        settings.check()
    }

    #[test]
    fn a_leader_that_can_step_down_is_refused() {
        assert_eq!(timing(4, 900, 500), Err(Refused::LeaderStepsDown));
    }

    #[test]
    fn a_follower_that_can_time_out_is_refused() {
        assert_eq!(timing(2, 100, 100), Err(Refused::FollowersTimeOut));
    }

    #[test]
    fn e_3_with_heartbeat_1_passes() {
        assert_eq!(timing(3, 500, 250), Ok(()));
    }
}
