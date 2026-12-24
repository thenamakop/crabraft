//! The sweep: the seeds from 0 to `N`, in four parts.

use crabraft_sim::sweep::sweep;

fn part(part: u64) {
    let report = sweep(part);
    for line in report.lines() {
        println!("{line}");
    }
    assert!(report.passed(), "sweep_{part} failed, see the lines above");
}

#[test]
fn sweep_0() {
    part(0);
}

#[test]
fn sweep_1() {
    part(1);
}

#[test]
fn sweep_2() {
    part(2);
}

#[test]
fn sweep_3() {
    part(3);
}
