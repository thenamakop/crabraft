//! The report of a broken property (Sim 9.3).

use std::collections::BTreeSet;

use crabraft_core::NodeId;

use crate::Sim;
use crate::checks::Violation;
use crate::sweep::replay_lines;
use crate::trace::{Event, Traced};
use crate::trace_file;

/// So many events of each node that is named.
const LAST: usize = 30;

/// The seven parts, in their order. It writes the complete trace to a file.
#[must_use]
pub fn lines(violation: &Violation, time: u64, start: u64, sim: &Sim) -> Vec<String> {
    let mut lines = vec![format!("{} is broken", violation.property)];
    lines.extend(replay_lines(sim.seed()));
    lines.push(format!(
        "event {}, time {time}, node {}, start {start}, step {:?}",
        violation.event, violation.node.0, violation.row
    ));
    lines.push(format!("expected: {}", violation.expected));
    lines.push(format!("found: {}", violation.found));
    lines.push(format!("settings: {:?}", sim.settings()));
    // Of the schedule, only the entries that had begun can have played a part.
    let events = sim.trace().events().iter();
    let begun: BTreeSet<u64> = events
        .filter_map(|traced| match traced.event {
            Event::EntryBegins { entry, .. } => Some(entry),
            _ => None,
        })
        .collect();
    let begun = sim.schedule().iter().filter(|e| begun.contains(&e.number));
    let listed: Vec<String> = begun.map(|entry| format!("  {entry:?}")).collect();
    if listed.is_empty() {
        lines.push("schedule: no entries had begun".to_owned());
    } else {
        lines.push("schedule:".to_owned());
        lines.extend(listed);
    }
    let other = violation
        .recorded
        .map(|origin| origin.node)
        .filter(|&node| node != violation.node);
    for node in std::iter::once(violation.node).chain(other) {
        lines.push(format!("last events of node {}:", node.0));
        let events = sim.trace().events();
        let own: Vec<&Traced> = events
            .iter()
            .filter(|traced| node_of(&traced.event, sim) == Some(node))
            .collect();
        let last = &own[own.len().saturating_sub(LAST)..];
        lines.extend(
            last.iter()
                .map(|t| format!("  {} {} {:?}", t.number, t.time, t.event)),
        );
    }
    let name = format!("seed-{}.txt", sim.seed());
    lines.push(match trace_file::write(&name, &sim.trace().text()) {
        Ok(path) => format!("full trace: {path}"),
        Err(error) => format!("full trace: not written, {error}"),
    });
    lines
}

/// The node that an event happened to.
fn node_of(event: &Event, sim: &Sim) -> Option<NodeId> {
    match event {
        Event::Start { node, .. }
        | Event::Feed { node, .. }
        | Event::Store { node, .. }
        | Event::Apply { node, .. }
        | Event::Answer { node, .. }
        | Event::Advance { node, .. }
        | Event::Ended { node, .. }
        | Event::Crash { node, .. }
        | Event::StorageError { node, .. } => Some(*node),
        Event::Send { message, .. } => Some(message.from),
        Event::Arrive { number, .. } => {
            let sent = sim.sent().get(usize::try_from(*number).ok()?)?;
            Some(sent.message.to)
        }
        Event::EntryBegins { node, .. } => *node,
        Event::Begin { .. }
        | Event::End { .. }
        | Event::EntryEnds { .. }
        | Event::Part { .. }
        | Event::FirstEffect { .. } => None,
    }
}
