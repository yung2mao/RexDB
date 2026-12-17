use rexdb_common::{Result, RexError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompressionType {
    None = 0,
    Lz4 = 1,
}

impl CompressionType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::None),
            1 => Some(Self::Lz4),
            _ => None,
        }
    }
}

pub fn compress_block(data: &[u8], kind: CompressionType) -> Vec<u8> {
    match kind {
        CompressionType::None => data.to_vec(),
        CompressionType::Lz4 => lz4_flex::compress_prepend_size(data),
    }
}

pub fn decompress_block(data: &[u8], kind: CompressionType) -> Result<Vec<u8>> {
    match kind {
        CompressionType::None => Ok(data.to_vec()),
        CompressionType::Lz4 => lz4_flex::decompress_size_prepended(data)
            .map_err(|e| RexError::Decoding(format!("LZ4 decompression failed: {e}"))),
    }
}
