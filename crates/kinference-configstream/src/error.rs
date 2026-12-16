//! The config stream's error type.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// A `secret_namespaces` entry that is empty or repeats.
    SecretNamespace(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SecretNamespace(ns) => write!(
                f,
                "secret_namespaces entries must be non-empty and unique, got {ns:?}"
            ),
        }
    }
}

impl std::error::Error for Error {}
