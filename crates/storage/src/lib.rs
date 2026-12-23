//! Write-ahead log, hard state and snapshots.

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(env!("CARGO_PKG_NAME"), "crabraft-storage");
    }
}
