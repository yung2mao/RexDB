use thiserror::Error;

pub type Result<T> = std::result::Result<T, RexError>;

#[derive(Debug, Error)]
pub enum RexError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Invalid file format: {0}")]
    InvalidFormat(String),

    #[error("Checksum mismatch: expected {expected:#010x}, actual {actual:#010x}")]
    ChecksumMismatch { expected: u32, actual: u32 },

    #[error("Encoding error: {0}")]
    Encoding(String),

    #[error("Decoding error: {0}")]
    Decoding(String),

    #[error("Memory limit exceeded in pool {pool}: requested {requested} bytes, available {available} bytes")]
    MemoryLimitExceeded {
        pool: String,
        requested: usize,
        available: usize,
    },

    #[error("Schema mismatch: {0}")]
    SchemaMismatch(String),

    #[error("Invalid argument: {0}")]
    InvalidArgument(String),
}
