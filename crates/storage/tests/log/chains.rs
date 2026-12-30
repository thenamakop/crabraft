//! Seeded chains of faults on the real storage code, so that the second and third fault meet
//! what the first left behind (Raft design 14). And the two scripts for K4 and K8.
//!
//! `CRAB_CHAINS=<number>[,<first seed>]` runs other chains. A seed gives the same chain every
//! time.
// TODO: Phase 8 adds snapshots and deleted segments to the chains. F11 then joins the refusals
// that the Windows rules allow.

use std::collections::{BTreeMap, BTreeSet};

use crabraft_core::{Entry, HardState, LogIndex, NodeId, Payload, Restored, Term};
use crabraft_storage::disk::{Disk, Rules};
use crabraft_storage::format::{Content, MOST_ENTRY_BYTES, content, frame};
use crabraft_storage::{
    Cause, CreateError, Files, Log, LogSettings, OpenError, Operation, Planned, StorageFailed,
    create,
};
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};

use crate::folders::{agrees_with_creation, command, entry, identity, segment, state};
use crate::writing::{base, large, open, settings, small};

const CHAINS: u64 = 3_000;

/// What a chain must have met, over all seeds. None of the counts may be 0.
const PROMISED: [&str; 14] = [
    "kills",
    "power failures",
    "failed syncs",
    "rollovers",
    "tails cut",
    "leftover segments removed",
    "last records written again with an effect",
    "faults during recovery",
    "old bytes behind a valid link",
    "records with entries of an older term",
    "no-op entries",
    "whole logs of more than three entries replaced",
    "stores refused after an error",
    "chains that reach their last round",
];
/// Only under the Windows rules, where a node may refuse to start.
const REFUSED: &str = "chains that end with a refusal";

type Counts = BTreeMap<&'static str, u64>;

fn count(counts: &mut Counts, name: &'static str) {
    *counts.entry(name).or_default() += 1;
}

/// Whether the second write of the last record (rule K3) had an effect. It has if the first
/// sync of the record failed, the process was only killed, a start kept the record and so
/// wrote it again, and it was still there after a later power failure: a failed sync leaves a
/// write that no later sync covers, so without the second write that power failure could have
/// dropped it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Rewrite {
    No,
    SyncFailed,
    Kept,
    PowerFailed,
}

/// The scripted rounds that lead to old bytes behind a link, which chance rarely finds: a torn
/// record, a cut whose sync fails, then a rollover and a power failure.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Steer {
    No,
    Tear,
    FailTheCut,
    RollOver,
    /// The last start of a chain, without a fault: it checks what the last round left.
    Check,
}

/// How a round goes on: the chain ends only with a refusal.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Next {
    Round,
    End,
}

/// What one record would add to the state.
type InProgress = (HardState, Vec<Entry>);

/// The state that a record gives, by rule 13.4: it replaces everything from its first entry on.
/// Nothing of the storage crate is asked, so that it can't agree with its own mistakes.
fn apply(to: &mut Restored, (hard_state, entries): &InProgress) {
    to.term = hard_state.term;
    to.vote = hard_state.vote;
    if let Some(first) = entries.first() {
        let kept = usize::try_from(first.index.0 - 1).unwrap();
        to.entries.truncate(kept);
        to.entries.extend_from_slice(entries);
    }
}

/// How many entries one record takes (rule K4).
fn fit(entries: &[Entry], record_bytes: u64) -> usize {
    let mut bytes = 0;
    let fitting = entries.iter().take_while(|entry| {
        bytes += entry.counted_bytes();
        bytes <= record_bytes
    });
    fitting.count().max(1).min(entries.len())
}

fn lengths(disk: &Disk) -> BTreeMap<String, u64> {
    let listed = disk.list().unwrap_or_default().into_iter();
    let segments = listed.filter(|file| file.name.starts_with("segment-"));
    segments.map(|file| (file.name, file.len)).collect()
}

/// Whether bytes stand behind the link of some segment. Only counted, never expected.
fn bytes_behind_a_link(disk: &Disk) -> bool {
    lengths(disk).keys().any(|name| {
        let id = u64::from_str_radix(&name["segment-".len()..name.len() - ".wal".len()], 16);
        let (id, file) = (id.unwrap(), disk.read(name).unwrap());
        let mut at = 0;
        while let Ok(found) = frame(&file, at, id, None) {
            let linked = matches!(content(&found), Ok((_, Content::Link { .. })));
            at += found.len;
            if linked {
                return at < file.len() as u64;
            }
        }
        false
    })
}

struct Chain<'a> {
    seed: u64,
    rng: ChaCha8Rng,
    rules: Rules,
    disk: Disk,
    round: u32,
    /// What the node may have promised: what creation reported or a start gave, with every
    /// record stored since. `None` until one of the two.
    promised: Option<Restored>,
    /// The record whose store didn't succeed. A start may give it or not.
    in_progress: Option<InProgress>,
    rewrite: Rewrite,
    /// Makes every command different, so that two states never look alike.
    commands: u64,
    /// Under the Windows rules: every name of the creation survived a power failure.
    names_kept: bool,
    counts: &'a mut Counts,
}

impl Chain<'_> {
    fn below(&mut self, n: u64) -> u64 {
        self.rng.next_u64() % n
    }

    fn at(&self) -> String {
        format!(
            "seed {}, {:?} rules, round {}",
            self.seed, self.rules, self.round
        )
    }

    /// Kills the process or cuts the power, one as often as the other.
    fn end_the_process(&mut self) {
        if self.below(2) == 0 {
            self.kill();
        } else {
            self.power_failure();
        }
    }

    fn kill(&mut self) {
        count(self.counts, "kills");
        self.disk.kill();
    }

    fn power_failure(&mut self) {
        count(self.counts, "power failures");
        let rng = &mut self.rng;
        self.disk.power_failure(&mut |n| rng.next_u64() % n);
        self.rewrite = match self.rewrite {
            Rewrite::Kept | Rewrite::PowerFailed => Rewrite::PowerFailed,
            Rewrite::SyncFailed | Rewrite::No => Rewrite::No,
        };
    }

    /// At most one crash or error, at one of the next `operations`, in most cases.
    fn plan_a_fault(&mut self, operations: u64) {
        if self.below(3) == 0 {
            return;
        }
        let k = 1 + self.below(operations);
        let part = match self.below(4) {
            0 => 0,
            1 => u64::MAX,
            _ => self.rng.next_u64(),
        };
        let planned = Planned { tag: 0, part };
        if self.below(2) == 0 {
            self.disk.process().plan(k, planned);
        } else {
            self.disk.process().plan_error(k, planned);
        }
    }

    /// Creates the node, under faults, and follows what the command says until it reports
    /// success or says that the folder holds data.
    fn create(&mut self) {
        loop {
            // A creation has nine operations.
            self.plan_a_fault(12);
            let result = create(&mut self.disk, &identity());
            // A process that ended says nothing, so there is nothing to follow but to run the
            // command again.
            let ended = self.disk.process().crashed().is_some();
            self.count_the_faults(false);
            self.end_the_process();
            match result {
                Ok(_) => {
                    self.promised = Some(Restored::default());
                    return;
                }
                Err(CreateError::Used { .. }) => return,
                Err(CreateError::NotDurable(_)) if !ended => self.disk = Disk::new(self.rules),
                Err(CreateError::Failed(_) | CreateError::NotDurable(_)) => {}
                Err(error) => panic!("{}: creation gave {error}", self.at()),
            }
        }
    }

    /// Creates the node without a fault, and a power failure loses nothing. Only the name of a
    /// later segment can get lost after that, so most of these chains go on for long.
    fn create_durably(&mut self) {
        create(&mut self.disk, &identity()).unwrap();
        count(self.counts, "power failures");
        self.disk.power_failure(&mut |n| n - 1);
        self.names_kept = true;
        self.promised = Some(Restored::default());
    }

    /// Whether a start may refuse for this reason, once the node may have promised something.
    fn may_refuse(&self, code: &str) -> bool {
        match self.rules {
            Rules::Posix => false,
            Rules::Windows if self.names_kept => code == "F7",
            Rules::Windows => matches!(code, "F1" | "F2" | "F4" | "F7"),
        }
    }

    /// Checks what a start gave, which from now on is promised.
    fn check(&mut self, found: &Restored) {
        let before = self.promised.clone().unwrap_or_default();
        let mut with = before.clone();
        if let Some(record) = &self.in_progress {
            apply(&mut with, record);
        }
        assert!(
            *found == before || *found == with,
            "{}: a start gave another state.\nexpected {before:?}\nor {with:?}\nfound {found:?}",
            self.at()
        );
        self.rewrite = match self.rewrite {
            Rewrite::SyncFailed if *found == with && with != before => Rewrite::Kept,
            Rewrite::SyncFailed => Rewrite::No,
            Rewrite::PowerFailed => {
                count(self.counts, "last records written again with an effect");
                Rewrite::No
            }
            other => other,
        };
        self.promised = Some(found.clone());
        self.in_progress = None;
    }

    /// New terms and votes, new entries, and entries that replace a tail.
    fn ready(&mut self) -> InProgress {
        let state = self.promised.clone().unwrap();
        let (mut term, mut vote) = (state.term.0, state.vote);
        let member = NodeId(1 + self.below(3));
        if term == 0 || self.below(4) == 0 {
            term += 1;
            vote = (self.below(2) == 0).then_some(member);
        } else if vote.is_none() && self.below(3) == 0 {
            vote = Some(member);
        }
        let last = state.entries.len() as u64;
        let mut first = last + 1;
        if last > 0 && self.below(4) == 0 {
            first = if self.below(4) == 0 {
                1
            } else {
                last - self.below(last.min(3))
            };
        }
        // A follower also gets entries of older terms, but their terms never go down.
        let kept = state.entries.iter().rev().find(|e| e.index.0 < first);
        let mut entry_term = kept.map_or(1, |entry| entry.term.0);
        let entries = (first..first + self.below(4))
            .map(|index| {
                entry_term += self.below(term - entry_term + 1);
                if self.below(4) == 0 {
                    return entry(index, entry_term);
                }
                self.commands += 1;
                let mut bytes = self.commands.to_le_bytes().to_vec();
                bytes.resize(8 + usize::try_from(self.below(100)).unwrap(), 7);
                command(index, entry_term, bytes)
            })
            .collect();
        let hard_state = HardState {
            term: Term(term),
            vote,
        };
        (hard_state, entries)
    }

    /// Counts what a record that was stored adds to the kinds of records.
    fn count_the_record(&mut self, (hard_state, entries): &InProgress) {
        if entries.iter().any(|entry| entry.term < hard_state.term) {
            count(self.counts, "records with entries of an older term");
        }
        for _ in entries.iter().filter(|e| e.payload == Payload::Noop) {
            count(self.counts, "no-op entries");
        }
        let before = self.promised.as_ref().unwrap().entries.len();
        if before > 3 && entries.first().is_some_and(|e| e.index == LogIndex(1)) {
            count(
                self.counts,
                "whole logs of more than three entries replaced",
            );
        }
    }

    /// Stores one `Ready`, record by record. Says whether all of it was stored.
    fn store(&mut self, log: &mut Log<Disk>, record_bytes: u64, ready: &InProgress) -> bool {
        let (hard_state, entries) = ready;
        let mut rest = &entries[..];
        loop {
            let expected = fit(rest, record_bytes);
            let record = (*hard_state, rest[..expected].to_vec());
            let segments = lengths(log.files_mut()).len();
            match log.store(*hard_state, rest) {
                Ok(taken) => {
                    assert_eq!(taken, expected, "{}: rule K4", self.at());
                    self.count_the_record(&record);
                    apply(self.promised.as_mut().unwrap(), &record);
                    if lengths(log.files_mut()).len() > segments {
                        count(self.counts, "rollovers");
                    }
                    rest = &rest[taken..];
                    if rest.is_empty() {
                        return true;
                    }
                }
                Err(error) => {
                    // Rule K2. After a crash the disk does nothing, so only an injected error
                    // shows whether an operation was tried.
                    let again = log.store(*hard_state, rest);
                    assert_eq!(again, Err(error.clone()), "{}: rule K2", self.at());
                    if let Some(failed) = log.files_mut().process().failed() {
                        assert!(!failed.after.files, "{}: rule K2", self.at());
                        count(self.counts, "stores refused after an error");
                        if matches!(error.cause, Cause::Operation(Operation::Sync, _)) {
                            self.rewrite = Rewrite::SyncFailed;
                        }
                    }
                    self.in_progress = Some(record);
                    return false;
                }
            }
        }
    }

    /// Counts what the plan of this start of the process did to it.
    fn count_the_faults(&mut self, recovery: bool) {
        let process = self.disk.process();
        let failed = process.failed().map(|failed| failed.kind);
        if recovery && (failed.is_some() || process.crashed().is_some()) {
            count(self.counts, "faults during recovery");
        }
        if matches!(
            failed,
            Some(Operation::Sync | Operation::SyncFolder | Operation::SyncParent)
        ) {
            count(self.counts, "failed syncs");
        }
    }

    /// What a start has removed and cut.
    fn count_the_repairs(&mut self, before: &BTreeMap<String, u64>, after: &Disk) {
        let after_lengths = lengths(after);
        for (name, len) in before {
            match after_lengths.get(name) {
                None => count(self.counts, "leftover segments removed"),
                Some(now) if now < len => count(self.counts, "tails cut"),
                Some(_) => {}
            }
        }
        if bytes_behind_a_link(after) {
            count(self.counts, "old bytes behind a valid link");
        }
    }

    /// A start with new sizes, some `Ready`s, and a killed process or a power failure.
    fn round(&mut self, steer: Steer) -> Next {
        let segment_bytes = match steer {
            Steer::Tear => u64::MAX,
            Steer::RollOver => 1,
            _ => match self.below(3) {
                0 => 1,
                1 => 200 + self.below(600),
                _ => u64::MAX,
            },
        };
        let record_bytes = match self.below(3) {
            _ if steer == Steer::Tear => MOST_ENTRY_BYTES,
            0 => 0,
            1 => 50 + self.below(200),
            _ => MOST_ENTRY_BYTES,
        };
        let log_settings = LogSettings::new(segment_bytes, record_bytes).unwrap();
        match steer {
            Steer::No => self.plan_a_fault(16),
            // The cut, the write of the last record, and the sync.
            Steer::FailTheCut => {
                let planned = Planned { tag: 0, part: 0 };
                self.disk.process().plan_error(3, planned);
            }
            Steer::Tear | Steer::RollOver | Steer::Check => {}
        }

        let before = lengths(&self.disk);
        let unchanged = self.disk.clone();
        match Log::open(self.disk.clone(), &identity(), log_settings) {
            Ok((mut log, found)) => {
                self.check(&found);
                self.count_the_repairs(&before, log.files_mut());
                if steer == Steer::Tear {
                    // Most of the next write, and then the process ends.
                    let part = u64::MAX - u64::MAX / 8;
                    log.files_mut().process().plan(1, Planned { tag: 0, part });
                }
                let readys = match steer {
                    Steer::No => self.below(5),
                    Steer::Tear | Steer::RollOver => 1,
                    Steer::FailTheCut | Steer::Check => 0,
                };
                for _ in 0..readys {
                    let mut ready = self.ready();
                    if steer == Steer::Tear {
                        let last = self.promised.as_ref().unwrap().entries.len() as u64;
                        ready.1 = vec![command(last + 1, ready.0.term.0, vec![7; 120])];
                    }
                    if !self.store(&mut log, record_bytes, &ready) {
                        break;
                    }
                }
                self.disk = log.into_files();
                self.count_the_faults(false);
            }
            Err((OpenError::Failed(_), disk)) => {
                self.disk = disk;
                self.count_the_faults(true);
            }
            Err((OpenError::Refused(refusal), disk)) => {
                self.disk = disk;
                agrees_with_creation(&unchanged, &refusal);
                let run_it = refusal.first_line("node").contains("run it");
                let create_again = self.promised.is_none() && run_it;
                assert!(
                    create_again || self.may_refuse(refusal.reason.code()),
                    "{}: expected a start with {:?}, found {}",
                    self.at(),
                    self.promised,
                    refusal.report("node")
                );
                if create_again {
                    self.create();
                    return Next::Round;
                }
                count(self.counts, REFUSED);
                count(self.counts, refusal.reason.code());
                return Next::End;
            }
        }
        match steer {
            Steer::No => self.end_the_process(),
            Steer::RollOver => self.power_failure(),
            Steer::Tear | Steer::FailTheCut => self.kill(),
            Steer::Check => {}
        }
        Next::Round
    }

    fn run(&mut self) {
        if self.rules == Rules::Windows && self.below(2) == 0 {
            self.create_durably();
        } else {
            self.create();
        }
        let rounds = 4 + self.below(9);
        // Every eighth chain is steered, from some round on.
        let steered_from = self.seed.is_multiple_of(8).then(|| 1 + self.below(3));
        for round in 0..rounds {
            self.round += 1;
            let step = steered_from.and_then(|from| round.checked_sub(from));
            let steer = match step {
                _ if self.promised.is_none() => Steer::No,
                Some(0) => Steer::Tear,
                Some(1) => Steer::FailTheCut,
                Some(2) => Steer::RollOver,
                _ => Steer::No,
            };
            if self.round(steer) == Next::End {
                return;
            }
        }
        count(self.counts, "chains that reach their last round");
        self.round(Steer::Check);
    }
}

/// Which chains run: `CRAB_CHAINS`, or the default.
fn seeds() -> std::ops::Range<u64> {
    let Ok(value) = std::env::var("CRAB_CHAINS") else {
        return 0..CHAINS;
    };
    let number = |text: &str| -> u64 { text.parse().expect("CRAB_CHAINS=<number>[,<first>]") };
    let (chains, first) = value.split_once(',').unwrap_or((&value, "0"));
    number(first)..number(first) + number(chains)
}

fn chains(rules: Rules) {
    let mut counts = Counts::new();
    let seeds = seeds();
    for seed in seeds.clone() {
        let mut chain = Chain {
            seed,
            rng: ChaCha8Rng::seed_from_u64(seed),
            rules,
            disk: Disk::new(rules),
            round: 0,
            promised: None,
            in_progress: None,
            rewrite: Rewrite::No,
            commands: 0,
            names_kept: false,
            counts: &mut counts,
        };
        chain.run();
    }
    let refused = (rules == Rules::Windows).then_some(REFUSED);
    let names: BTreeSet<&str> = PROMISED.into_iter().chain(refused).collect();
    println!("{rules:?} rules, seeds {seeds:?}");
    // And the reasons of the refusals.
    let reasons = counts.keys().filter(|name| !names.contains(*name));
    for &name in names.iter().chain(reasons) {
        println!("  {name}: {}", counts.get(name).copied().unwrap_or(0));
    }
    let never: Vec<&&str> = names
        .iter()
        .filter(|&&name| !counts.contains_key(name))
        .collect();
    assert!(never.is_empty(), "never happened: {never:?}");
}

#[test]
fn random_chains_under_the_posix_rules() {
    chains(Rules::Posix);
}

#[test]
fn random_chains_under_the_windows_rules() {
    chains(Rules::Windows);
}

/// The base of the other tests (entries 1:1 and 2:1 in term 1, vote 1), and these records.
fn base_with(records: &[InProgress]) -> Restored {
    let mut found = Restored::default();
    let first = (state(1, Some(1)), vec![entry(1, 1), entry(2, 1)]);
    for record in std::iter::once(&first).chain(records) {
        apply(&mut found, record);
    }
    found
}

/// A record with one entry of this size at this index, in term 2.
fn record_at(index: u64, bytes: usize) -> InProgress {
    (state(2, Some(3)), vec![command(index, 2, vec![7; bytes])])
}

fn store(log: &mut Log<Disk>, (hard_state, entries): &InProgress) -> Result<usize, StorageFailed> {
    log.store(*hard_state, entries)
}

/// K8: a rollover leaves the header of segment 2 without a link. `segment_bytes` is raised, so
/// that segment 1 gets more records. The next rollover loses the power before its header is
/// synced, and the new file shows the old header, whose number is lower than the last record's.
/// The disk has no old blocks, so the old header is put there by hand.
#[test]
fn k8_an_old_header_with_a_lower_number_behind_a_raised_segment_bytes() {
    let mut log = open(base().disk(), small());
    // Create, write and sync segment 2, sync the folder, write the link.
    log.files_mut()
        .process()
        .plan(5, Planned { tag: 0, part: 0 });
    store(&mut log, &record_at(3, 40)).unwrap_err();
    let mut disk = log.into_files();
    disk.kill();
    let old = disk.read(&segment(2)).unwrap();

    let records: Vec<InProgress> = (3..7).map(|index| record_at(index, 40)).collect();
    let mut log = open(disk, large());
    for record in &records {
        store(&mut log, record).unwrap();
    }
    let mut log = open(log.into_files(), small());
    // Create and write segment 2, then its sync.
    log.files_mut()
        .process()
        .plan(3, Planned { tag: 0, part: 0 });
    store(&mut log, &record_at(7, 40)).unwrap_err();
    let mut disk = log.into_files();
    disk.kill();
    let number = |header: &[u8]| frame(header, 0, 2, None).unwrap().sequence;
    assert!(number(&old) < number(&disk.read(&segment(2)).unwrap()));
    disk.set_len(&segment(2), 0).unwrap();
    disk.write(&segment(2), 0, &old).unwrap();

    let (_, restored) = Log::open(disk, &identity(), small()).unwrap();
    assert_eq!(restored, base_with(&records), "lost record");
}

/// K4: the log has a record above the new `record_bytes`, and the node starts with all of it.
#[test]
fn k4_a_start_with_a_smaller_record_bytes_keeps_larger_records() {
    let entries = (3..6).map(|i| command(i, 2, vec![7; 100])).collect();
    let large_record: InProgress = (state(2, Some(3)), entries);
    let mut log = open(base().disk(), large());
    assert_eq!(store(&mut log, &large_record), Ok(3));

    let smaller = settings(u64::MAX, 0);
    let (mut log, restored) = Log::open(log.into_files(), &identity(), smaller).unwrap();
    assert_eq!(restored, base_with(std::slice::from_ref(&large_record)));
    // And it goes on with the new value.
    let next = record_at(6, 100);
    assert_eq!(store(&mut log, &next), Ok(1));
    let (_, restored) = Log::open(log.into_files(), &identity(), smaller).unwrap();
    assert_eq!(restored, base_with(&[large_record, next]));
    assert_eq!(restored.entries.last().unwrap().index, LogIndex(6));
}
