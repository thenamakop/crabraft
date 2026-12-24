//! All randomness of a run, from its seed (Sim 4.3, D1).

use crabraft_core::NodeId;
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};

/// The stream of the settings. One stream for each purpose, so that one draw moves no other.
pub const SETTINGS: u64 = 1;
/// The stream of the schedule.
pub const SCHEDULE: u64 = 2;
const CORE_SEEDS: u64 = 3;
const ENTRIES: u64 = 1 << 63;
const NETWORK: u64 = 1 << 62;
/// The blocks that one link has for one time (Sim 5.1).
pub const PLACES: u64 = 1 << 20;

/// What the network looks up for one message. The unused ones keep their words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Draws {
    pub lost: u64,
    pub delay: u64,
    pub doubled: u64,
    pub copy_delay: u64,
    pub held_delay: u64,
}

/// The stream `number` of the generator of `seed`. We build the key ourselves, so that no
/// library decides how a small seed is stretched.
#[must_use]
pub fn stream(seed: u64, number: u64) -> ChaCha8Rng {
    let mut key = [0; 32];
    key[..8].copy_from_slice(&seed.to_le_bytes());
    let mut rng = ChaCha8Rng::from_seed(key);
    rng.set_stream(number);
    rng
}

/// A number below `n`: the upper 64 bits of a random `u64` times `n`. It always takes exactly
/// one `u64`.
pub fn below(rng: &mut ChaCha8Rng, n: u64) -> u64 {
    scale(rng.next_u64(), n)
}

/// The value below `n` that the random `x` stands for.
pub(crate) fn scale(x: u64, n: u64) -> u64 {
    let product = u128::from(x) * u128::from(n);
    (product >> 64) as u64
}

/// The stream `number` of `seed` from its `u64` number `index` on.
fn at(seed: u64, number: u64, index: u64) -> ChaCha8Rng {
    let mut rng = stream(seed, number);
    rng.set_word_pos(u128::from(index) * 2);
    rng
}

/// The seed of a node's core at its first start: the `u64` number `id` of its stream.
#[must_use]
pub fn core_seed(seed: u64, node: NodeId) -> u64 {
    at(seed, CORE_SEEDS, node.0).next_u64()
}

/// The stream of one entry of the schedule: the core seeds for the restart that the entry
/// causes and for a second one, and then the generator for its details. Both seeds are always
/// drawn, so that the details never move.
#[must_use]
pub fn entry_stream(seed: u64, entry: u64) -> (u64, u64, ChaCha8Rng) {
    let mut rng = stream(seed, ENTRIES + entry);
    let first = rng.next_u64();
    let second = rng.next_u64();
    (first, second, rng)
}

/// The fate of the message number `place` that `from` sends to `to` at `time`. Looked up, so
/// that removing one message changes no other. `place` must be below [`PLACES`].
#[must_use]
pub fn draws(seed: u64, from: NodeId, to: NodeId, time: u64, place: u64) -> Draws {
    let block = time * PLACES + place;
    // A block is 16 words, and a `u64` is two of them.
    let mut rng = at(seed, NETWORK + (from.0 << 16) + to.0, block * 8);
    Draws {
        lost: rng.next_u64(),
        delay: rng.next_u64(),
        doubled: rng.next_u64(),
        copy_delay: rng.next_u64(),
        held_delay: rng.next_u64(),
    }
}

#[cfg(test)]
mod tests {
    //! The expected values come from a second `ChaCha8`, not from this code.
    use super::*;

    const SEED: u64 = 4821;

    #[test]
    fn below_gives_these_values() {
        let mut rng = stream(SEED, SETTINGS);
        assert_eq!(below(&mut rng, 10), 2);
        assert_eq!(below(&mut rng, 1000), 335);
        assert_eq!(below(&mut rng, u64::MAX), 4_990_518_351_288_809_281);
    }

    #[test]
    fn the_settings_and_schedule_streams_have_fixed_values() {
        assert_eq!(stream(SEED, SETTINGS).next_u64(), 0x44f2_c101_bb83_7162);
        assert_eq!(stream(SEED, SCHEDULE).next_u64(), 0x9296_e370_79f9_3df5);
    }

    #[test]
    fn a_core_seed_is_looked_up_at_the_id_of_the_node() {
        assert_eq!(core_seed(SEED, NodeId(3)), 0x44bb_1560_51b1_ef88);
        assert_eq!(core_seed(SEED, NodeId(9)), 0xbd79_f571_2041_c54f);
    }

    #[test]
    fn an_entry_stream_gives_two_core_seeds_first() {
        let (first, second, mut details) = entry_stream(SEED, 5);
        assert_eq!(first, 0xa4dd_fcc5_3302_7578);
        assert_eq!(second, 0x7ef7_ec8f_3c25_a8e3);
        assert_eq!(details.next_u64(), 0x13ec_1d58_e59b_6cd1);
    }

    #[test]
    fn the_draws_of_a_message_are_looked_up_by_link_time_and_place() {
        let first = Draws {
            lost: 0xaa1b_7066_2909_7877,
            delay: 0x52ac_aa43_12ed_8f57,
            doubled: 0x26ee_87e7_9e53_869e,
            copy_delay: 0xf6bf_610b_4513_e7ba,
            held_delay: 0xf90b_11be_c83b_106a,
        };
        let second = Draws {
            lost: 0x59e2_f139_67d4_4dcf,
            delay: 0x849e_812a_354b_ac9f,
            doubled: 0xf747_8935_e76e_54ce,
            copy_delay: 0x4831_2b1e_d101_3d0b,
            held_delay: 0x6de4_ba34_22a7_7b79,
        };
        assert_eq!(draws(SEED, NodeId(2), NodeId(3), 1000, 0), first);
        assert_eq!(draws(SEED, NodeId(2), NodeId(3), 1000, 1), second);
    }
}
