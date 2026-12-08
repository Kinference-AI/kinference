//! The config stream's error type.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// A gateway name that is not `{namespace}/{name}`.
    GatewayName(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GatewayName(name) => write!(
                f,
                "gateway name must be '{{namespace}}/{{name}}', got {name:?}"
            ),
        }
    }
}

impl std::error::Error for Error {}
