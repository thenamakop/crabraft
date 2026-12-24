/// Why the core stopped for good.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StopReason {
    /// A term or an index can't grow any further.
    #[error("a term or an index overflowed")]
    Overflow,
}

/// Why a call to the core failed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// An input arrived between `ready` and `advance`. Nothing changed.
    #[error("an input arrived between ready and advance")]
    ReadyOutstanding,
    /// The core has stopped for good. Every later call returns the same.
    #[error("the core has stopped: {0}")]
    Stopped(StopReason),
}
