//! Write-ahead log, recovery and snapshots.

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(env!("CARGO_PKG_NAME"), "crabraft-storage");
    }
}
