use thiserror::Error;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("router start: {0}")]
    Router(#[from] kinference_router::Error),
}
