#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod client;
mod models;
mod transport;

pub use models::*;
pub use transport::Client;

/// Errors returned by the client.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("invalid FlameDB input: {0}")]
    InvalidInput(&'static str),
    #[error("FlameDB authentication failed: {0}")]
    Authentication(String),
    #[error("FlameDB rejected the command: {0}")]
    Server(String),
    #[error("FlameDB I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("FlameDB operation timed out")]
    Timeout,
    #[error("FlameDB connection is closed")]
    Disconnected,
    #[error("FlameDB response exceeds 8 MiB")]
    ResponseTooLarge,
    #[error("invalid FlameDB JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid FlameDB response: {0}")]
    InvalidResponse(&'static str),
}

pub type Result<T> = std::result::Result<T, Error>;
