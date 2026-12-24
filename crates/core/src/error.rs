/// Why a call to the core failed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// An input arrived between `ready` and `advance`. Nothing changed.
    #[error("an input arrived between ready and advance")]
    ReadyOutstanding,
}
