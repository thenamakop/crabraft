//! Adapter for Jepsen Maelstrom lin-kv.

fn main() {}

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(env!("CARGO_PKG_NAME"), "crabraft-maelstrom");
    }
}
