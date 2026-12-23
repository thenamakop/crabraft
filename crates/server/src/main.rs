//! Server binary: runtime, TCP transport and configuration.

fn main() {}

#[cfg(test)]
mod tests {
    #[test]
    fn smoke() {
        assert_eq!(env!("CARGO_PKG_NAME"), "crabraft-server");
    }
}
