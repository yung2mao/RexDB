pub mod alp;
pub mod bitpack;
pub mod boolean;
pub mod compress;
pub mod dictionary;
pub mod integer;
pub mod timestamp;

pub use compress::{compress_block, decompress_block, CompressionType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum EncodingType {
    Plain = 0,
    DeltaBitPack = 1,
    Rle = 2,
    Alp = 3,
    ForBitPack = 4,
    Dictionary = 5,
    BoolBitPack = 6,
}

impl EncodingType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Plain),
            1 => Some(Self::DeltaBitPack),
            2 => Some(Self::Rle),
            3 => Some(Self::Alp),
            4 => Some(Self::ForBitPack),
            5 => Some(Self::Dictionary),
            6 => Some(Self::BoolBitPack),
            _ => None,
        }
    }
}
