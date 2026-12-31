//! The schedule that a seed gives (Sim 6.1, 6.4).

use std::collections::{BTreeMap, BTreeSet};

use crabraft_core::NodeId;
use crabraft_sim::Sim;
use crabraft_sim::schedule::{Entry, Fault, Invalid, Second, Target, check, draw};
use crabraft_sim::settings::{Settings, TICK};

fn kind(fault: &Fault) -> &'static str {
    match fault {
        Fault::Crash { .. } => "crash",
        Fault::StorageError { .. } => "storage error",
        Fault::Pause { .. } => "pause",
        Fault::SlowDisk { .. } => "slow disk",
        Fault::TickRate { .. } => "tick rate",
        Fault::Partition { .. } => "partition",
        Fault::Weather { .. } => "weather",
        Fault::Hold { .. } => "hold",
    }
}

fn second_in_range(second: Option<Second>, entry: &Entry) {
    if let Some(second) = second {
        assert!((1..=10).contains(&second.k), "{entry:?}");
    }
}

/// Every value of one entry against its range in Sim 6.4.
fn in_range(entry: &Entry, settings: &Settings) {
    let nodes: BTreeSet<NodeId> = (1..=settings.nodes).map(NodeId).collect();
    let ticks = |duration: u64, low: u64, high: u64| {
        assert_eq!(duration % TICK, 0, "{entry:?}");
        assert!((low..=high).contains(&(duration / TICK)), "{entry:?}");
    };
    let target = |target: Target| match target {
        Target::Leader => {}
        Target::Node(node) => assert!(nodes.contains(&node), "{entry:?}"),
    };
    let link = |from: NodeId, to: NodeId| {
        assert!(nodes.contains(&from) && nodes.contains(&to), "{entry:?}");
        assert!(from != to || settings.nodes == 1, "{entry:?}");
    };
    assert!(entry.at < settings.faulty_ticks * TICK, "{entry:?}");
    match &entry.fault {
        Fault::Crash {
            target: node,
            k,
            restart_after,
            second,
            ..
        } => {
            target(*node);
            assert!(*k <= 30, "{entry:?}");
            ticks(*restart_after, 1, 50);
            second_in_range(*second, entry);
        }
        Fault::StorageError {
            target: node,
            k,
            restart_after,
            second,
        } => {
            target(*node);
            assert!((1..=30).contains(k), "{entry:?}");
            ticks(*restart_after, 1, 50);
            second_in_range(*second, entry);
        }
        Fault::Pause {
            target: node,
            duration,
        } => {
            target(*node);
            ticks(*duration, 1, 100);
        }
        Fault::SlowDisk {
            target: node,
            duration,
            sync_time,
        } => {
            target(*node);
            ticks(*duration, 10, 100);
            assert!((500..=5000).contains(sync_time), "{entry:?}");
        }
        Fault::TickRate {
            target: node,
            duration,
            period,
        } => {
            target(*node);
            ticks(*duration, 20, 200);
            assert!((500..=2000).contains(period), "{entry:?}");
        }
        Fault::Partition {
            order,
            target: node,
            duration,
            ..
        } => {
            target(*node);
            assert_eq!(order.iter().copied().collect::<BTreeSet<_>>(), nodes);
            assert_eq!(order.len(), nodes.len(), "{entry:?}");
            ticks(*duration, 10, 150);
        }
        Fault::Weather {
            link: one,
            duration,
            loss,
            doubling,
            delay_max,
        } => {
            if let Some((from, to)) = *one {
                link(from, to);
            }
            ticks(*duration, 10, 150);
            assert!(*loss <= 300 && *doubling <= 300, "{entry:?}");
            assert!((500..=10_000).contains(delay_max), "{entry:?}");
        }
        Fault::Hold {
            from, to, duration, ..
        } => {
            link(*from, *to);
            ticks(*duration, 5, 100);
        }
    }
}

#[test]
fn every_drawn_value_is_in_its_range() {
    // In how many seeds each kind occurs.
    let mut seeds_with: BTreeMap<&str, u64> = BTreeMap::new();
    let mut calm = 0;
    let (mut shapes, mut flags) = (BTreeSet::new(), BTreeSet::new());
    let (mut leader, mut zero, mut all_links, mut held_all) = (0, 0, 0, BTreeSet::new());
    let (mut ends, mut second_kinds) = (0_u64, BTreeMap::<String, u64>::new());
    for seed in 0..1000 {
        let settings = Settings::draw(seed);
        let entries = draw(seed, &settings);
        assert_eq!(check(&entries, settings.nodes), Ok(()), "seed {seed}");
        assert_eq!(draw(seed, &settings), entries);
        let mut numbers: Vec<u64> = entries.iter().map(|entry| entry.number).collect();
        numbers.sort_unstable();
        assert_eq!(numbers, (0..entries.len() as u64).collect::<Vec<_>>());
        assert!(entries.is_sorted_by_key(|entry| (entry.at, entry.number)));
        let mut per_kind: BTreeMap<&str, u64> = BTreeMap::new();
        for entry in &entries {
            in_range(entry, &settings);
            *per_kind.entry(kind(&entry.fault)).or_default() += 1;
            match &entry.fault {
                Fault::Crash {
                    target, k, second, ..
                } => {
                    ends += 1;
                    if let Some(second) = second {
                        *second_kinds
                            .entry(format!("{:?}", second.kind))
                            .or_default() += 1;
                    }
                    leader += u32::from(*target == Target::Leader);
                    zero += u32::from(*k == 0);
                }
                Fault::Partition { shape, flag, .. } => {
                    shapes.insert(format!("{shape:?}"));
                    flags.insert((format!("{shape:?}"), *flag));
                }
                Fault::Weather { link, .. } => all_links += u32::from(link.is_none()),
                Fault::Hold { all, .. } => {
                    held_all.insert(*all);
                }
                Fault::StorageError { second, .. } => {
                    ends += 1;
                    if let Some(second) = second {
                        *second_kinds
                            .entry(format!("{:?}", second.kind))
                            .or_default() += 1;
                    }
                }
                _ => {}
            }
        }
        assert!(per_kind.values().all(|&n| n <= 6), "seed {seed}");
        calm += u32::from(entries.is_empty());
        for name in per_kind.keys() {
            *seeds_with.entry(name).or_default() += 1;
        }
    }
    // Each kind with a chance of one half, and a few runs without faults.
    assert_eq!(seeds_with.len(), 8, "{seeds_with:?}");
    assert!(
        seeds_with.values().all(|&n| (400..=600).contains(&n)),
        "{seeds_with:?}"
    );
    assert!((1..50).contains(&calm), "{calm}");
    assert_eq!(shapes.len(), 5);
    for shape in ["Majority", "OneWay"] {
        for flag in [true, false] {
            assert!(flags.contains(&(shape.to_owned(), flag)), "{shape} {flag}");
        }
    }
    assert!(leader > 0 && zero > 0 && all_links > 0);
    assert_eq!(held_all.len(), 2);
    // A quarter of the crashes and storage errors, and each kind of second end.
    assert_eq!(second_kinds.len(), 3, "{second_kinds:?}");
    assert!(
        second_kinds.values().all(|&n| n * 4 > ends / 5),
        "{second_kinds:?} of {ends}"
    );
    let seconds: u64 = second_kinds.values().sum();
    assert!(
        (ends / 5..ends / 3).contains(&seconds),
        "{seconds} of {ends}"
    );
}

#[test]
fn a_schedule_that_is_not_valid_is_named() {
    let pause = |number, at, node| Entry {
        number,
        at,
        fault: Fault::Pause {
            target: Target::Node(NodeId(node)),
            duration: TICK,
        },
    };
    assert_eq!(check(&[pause(0, 5, 1), pause(1, 5, 2)], 3), Ok(()));
    let late_first = [pause(1, 9, 1), pause(0, 5, 1)];
    assert_eq!(check(&late_first, 3), Err(Invalid::Order(0)));
    let twice = [pause(0, 5, 1), pause(0, 9, 1)];
    assert_eq!(check(&twice, 3), Err(Invalid::Order(0)));
    assert_eq!(check(&[pause(0, 5, 4)], 3), Err(Invalid::Value(0)));
}

#[test]
fn removing_any_entry_leaves_a_valid_schedule() {
    let mut removed = 0;
    for seed in 0..16 {
        let settings = Settings::draw(seed);
        let whole = draw(seed, &settings);
        for out in 0..whole.len() {
            let mut shorter = whole.clone();
            shorter.remove(out);
            assert_eq!(check(&shorter, settings.nodes), Ok(()), "seed {seed}");
            let mut sim = Sim::with_schedule(seed, settings.clone(), shorter).unwrap();
            if let Err(failure) = sim.play() {
                panic!("seed {seed} without entry {out}: {failure}");
            }
            removed += 1;
        }
    }
    assert!(removed > 100, "{removed}");
}
