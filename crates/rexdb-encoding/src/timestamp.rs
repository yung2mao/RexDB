use rexdb_common::{Result, RexError};

use crate::bitpack::{bits_required_u64, pack_u64, unpack_u64, zigzag_decode_i64, zigzag_encode_i64};

const BLOCK_SIZE: usize = 128;

/// Encodes `i64` timestamps using Delta-of-Delta + ZigZag + 128-value BitPacking.
/// For regular sampling intervals (e.g. 1s / 5s / 15s), every block has `bit_width == 0`,
/// achieving 100x-500x compression.
pub fn encode_timestamps(ts: &[i64], out: &mut Vec<u8>) {
    out.extend_from_slice(&(ts.len() as u32).to_le_bytes());
    if ts.is_empty() {
        return;
    }
    out.extend_from_slice(&ts[0].to_le_bytes());
    if ts.len() == 1 {
        return;
    }

    let first_delta = ts[1].wrapping_sub(ts[0]);
    out.extend_from_slice(&first_delta.to_le_bytes());
    if ts.len() == 2 {
        return;
    }

    let mut prev_ts = ts[1];
    let mut prev_delta = first_delta;
    let mut zz_buf = [0u64; BLOCK_SIZE];

    let rest = &ts[2..];
    for chunk in rest.chunks(BLOCK_SIZE) {
        let mut max_zz = 0u64;
        for (i, &t) in chunk.iter().enumerate() {
            let delta = t.wrapping_sub(prev_ts);
            let dod = delta.wrapping_sub(prev_delta);
            let zz = zigzag_encode_i64(dod);
            zz_buf[i] = zz;
            if zz > max_zz {
                max_zz = zz;
            }
            prev_ts = t;
            prev_delta = delta;
        }
        let bw = bits_required_u64(max_zz);
        out.push(bw);
        pack_u64(&zz_buf[..chunk.len()], bw, out);
    }
}

pub fn decode_timestamps(src: &[u8]) -> Result<Vec<i64>> {
    if src.len() < 4 {
        return Err(RexError::Decoding("Truncated timestamp header".into()));
    }
    let count = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(count);
    if count == 0 {
        return Ok(out);
    }
    if src.len() < 12 {
        return Err(RexError::Decoding("Truncated first timestamp".into()));
    }
    let t0 = i64::from_le_bytes(src[4..12].try_into().unwrap());
    out.push(t0);
    if count == 1 {
        return Ok(out);
    }
    if src.len() < 20 {
        return Err(RexError::Decoding("Truncated first delta".into()));
    }
    let first_delta = i64::from_le_bytes(src[12..20].try_into().unwrap());
    let mut prev_ts = t0.wrapping_add(first_delta);
    let mut prev_delta = first_delta;
    out.push(prev_ts);
    if count == 2 {
        return Ok(out);
    }

    let mut pos = 20usize;
    let mut remaining = count - 2;
    let mut unpacked = Vec::with_capacity(BLOCK_SIZE);

    while remaining > 0 {
        let chunk_len = remaining.min(BLOCK_SIZE);
        if pos >= src.len() {
            return Err(RexError::Decoding("Truncated timestamp block header".into()));
        }
        let bw = src[pos];
        pos += 1;
        unpacked.clear();
        let consumed = unpack_u64(&src[pos..], chunk_len, bw, &mut unpacked)?;
        pos += consumed;

        for &zz in &unpacked {
            let dod = zigzag_decode_i64(zz);
            let delta = prev_delta.wrapping_add(dod);
            let t = prev_ts.wrapping_add(delta);
            out.push(t);
            prev_ts = t;
            prev_delta = delta;
        }
        remaining -= chunk_len;
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_regular_and_jittered_timestamps() {
        // 4096 regular 5-second timestamps
        let regular: Vec<i64> = (0..4096).map(|i| 1_765_000_000_000 + i * 5000).collect();
        let mut buf = Vec::new();
        encode_timestamps(&regular, &mut buf);
        // 4096 * 8 = 32768 bytes -> should compress to < 60 bytes!
        assert!(buf.len() < 64, "expected tiny regular ts, got {}", buf.len());
        assert_eq!(decode_timestamps(&buf).unwrap(), regular);

        // Jittered timestamps (±25ms)
        let jittered: Vec<i64> = (0..4096)
            .map(|i| 1_765_000_000_000 + i * 5000 + ((i * 17) % 50) - 25)
            .collect();
        buf.clear();
        encode_timestamps(&jittered, &mut buf);
        assert!(buf.len() < 4500, "jittered ts size: {}", buf.len());
        assert_eq!(decode_timestamps(&buf).unwrap(), jittered);
    }
}
