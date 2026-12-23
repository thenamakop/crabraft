//! Sans-IO Raft consensus core.

#![no_std]

extern crate alloc;

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(env!("CARGO_PKG_NAME"), "crabraft-core");
    }
}
