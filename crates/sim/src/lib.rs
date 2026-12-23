//! Deterministic simulator, fault injection and invariants.

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(env!("CARGO_PKG_NAME"), "crabraft-sim");
    }
}
