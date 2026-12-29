//! The commands of a run: in a calm run, every command is applied on every node, with the
//! same checksum at the same index.

use std::collections::BTreeMap;

use crabraft_node::Input;
use crabraft_sim::Sim;
use crabraft_sim::settings::{Settings, TICK};
use crabraft_sim::trace::Event;

/// The checksum of an empty test machine.
const FRESH: u64 = 0xcbf2_9ce4_8422_2325;
/// The command moments of the script settings: every 5,000 units up to 200,000.
const SCHEDULED: u64 = 40;
/// The moment of 5,000 comes before any leader exists, so without a leader nothing happens
/// and no number is used: of the 40 moments, 39 give a command. The healed period gives one
/// more, its last.
const GIVEN: u64 = 39 + 1;

fn run() -> Sim {
    let mut sim = Sim::with_schedule(7, Settings::script(3), Vec::new()).unwrap();
    sim.seed_commands();
    let outcome = sim.play().unwrap();
    assert!(outcome.leader_elected);
    // The run ends when the cluster is stable; one more period, so that the command of the
    // last moment is applied on every node.
    sim.run_until(400 * TICK, |_| false).unwrap();
    sim
}

/// For each node: every index it applied, and the checksum of its machine there.
fn applied(sim: &Sim) -> BTreeMap<u64, BTreeMap<u64, u64>> {
    let mut by_node: BTreeMap<u64, BTreeMap<u64, u64>> = [1, 2, 3]
        .iter()
        .map(|node| (*node, BTreeMap::new()))
        .collect();
    for traced in sim.trace().events() {
        if let Event::Apply {
            node,
            index,
            checksum,
            ..
        } = &traced.event
        {
            by_node
                .get_mut(&node.0)
                .expect("a node of the run")
                .insert(index.0, *checksum);
        }
    }
    by_node
}

/// The commands a run actually gives: a propose reaches only the node that leads.
fn given(sim: &Sim) -> u64 {
    sim.trace()
        .events()
        .iter()
        .filter(|traced| {
            matches!(
                &traced.event,
                Event::Feed {
                    input: Some(Input::Propose { .. }),
                    ..
                }
            )
        })
        .count() as u64
}

/// How many times the checksum moved as the entries were applied: one per command, not one
/// per entry, because an entry without a command moves the applied index without the
/// checksum.
fn moved(table: &BTreeMap<u64, u64>) -> u64 {
    let mut moved = 0u64;
    let mut last = FRESH;
    for checksum in table.values() {
        if *checksum != last {
            moved += 1;
            last = *checksum;
        }
    }
    moved
}

#[test]
fn in_a_calm_run_every_command_is_applied_on_every_node() {
    let sim = run();
    let by_node = applied(&sim);

    // The command moments and what they gave.
    assert_eq!((SCHEDULED, given(&sim)), (40, GIVEN));

    // All the nodes applied the same entries, with the same checksum at the same index.
    let mut first: Option<&BTreeMap<u64, u64>> = None;
    for (node, table) in &by_node {
        assert!(!table.is_empty(), "no entry applied on {node}");
        match first {
            Some(shared) => assert_eq!(table, shared, "a different set of entries on {node}"),
            None => first = Some(table),
        }
    }

    // Every command is applied on every node: the checksum moves once per command. A run
    // without commands, or a node that lost some, moves fewer times.
    let moves: Vec<u64> = by_node.values().map(moved).collect();
    assert_eq!(
        moves,
        vec![GIVEN; 3],
        "how many commands were given: {moves:?}"
    );
}
