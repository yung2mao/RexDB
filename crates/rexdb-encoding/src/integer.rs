use rexdb_common::{Result, RexError};

use crate::bitpack::{bits_required_u64, pack_u64, unpack_u64};

const BLOCK_SIZE: usize = 128;

/// Frame-of-Reference (FOR) + 128-value BitPacking for `i64`.
pub fn encode_i64_for(values: &[i64], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    let mut deltas = [0u64; BLOCK_SIZE];

    for chunk in values.chunks(BLOCK_SIZE) {
        let mut min_v = i64::MAX;
        let mut max_v = i64::MIN;
        for &v in chunk {
            if v < min_v {
                min_v = v;
            }
            if v > max_v {
                max_v = v;
            }
        }
        let range = (max_v as i128 - min_v as i128) as u64;
        let bw = bits_required_u64(range);
        for (i, &v) in chunk.iter().enumerate() {
            deltas[i] = v.wrapping_sub(min_v) as u64;
        }
        out.extend_from_slice(&min_v.to_le_bytes());
        out.push(bw);
        pack_u64(&deltas[..chunk.len()], bw, out);
    }
}

pub fn decode_i64_for(src: &[u8]) -> Result<Vec<i64>> {
    if src.len() < 4 {
        return Err(RexError::Decoding("Truncated FOR i64 header".into()));
    }
    let count = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(count);
    let mut pos = 4usize;
    let mut remaining = count;
    let mut unpacked = Vec::with_capacity(BLOCK_SIZE);

    while remaining > 0 {
        let chunk_len = remaining.min(BLOCK_SIZE);
        if pos + 9 > src.len() {
            return Err(RexError::Decoding("Truncated FOR i64 block".into()));
        }
        let min_v = i64::from_le_bytes(src[pos..pos + 8].try_into().unwrap());
        let bw = src[pos + 8];
        pos += 9;

        unpacked.clear();
        let consumed = unpack_u64(&src[pos..], chunk_len, bw, &mut unpacked)?;
        pos += consumed;
        for &d in &unpacked {
            out.push(min_v.wrapping_add(d as i64));
        }
        remaining -= chunk_len;
    }

    Ok(out)
}

pub fn encode_i32_for(values: &[i32], out: &mut Vec<u8>) {
    let widened: Vec<i64> = values.iter().map(|&v| v as i64).collect();
    encode_i64_for(&widened, out);
}

pub fn decode_i32_for(src: &[u8]) -> Result<Vec<i32>> {
    let decoded = decode_i64_for(src)?;
    Ok(decoded.into_iter().map(|v| v as i32).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_for_i64_roundtrip() {
        let vals: Vec<i64> = (0..500).map(|i| -10_000 + (i % 16) * 3).collect();
        let mut buf = Vec::new();
        encode_i64_for(&vals, &mut buf);
        assert!(buf.len() < 500);
        assert_eq!(decode_i64_for(&buf).unwrap(), vals);
    }
}
