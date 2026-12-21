//! The failure mode of an extension instance.

/// What a hook error does to the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailureMode {
    /// A hook error fails the request.
    #[default]
    Closed,
    /// A hook error is logged and the request continues.
    Open,
}
