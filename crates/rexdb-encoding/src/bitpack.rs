use rexdb_common::{Result, RexError};

/// Returns minimum bit width needed to represent `max_val` (0..=64).
#[inline]
pub fn bits_required_u64(max_val: u64) -> u8 {
    if max_val == 0 {
        0
    } else {
        (64 - max_val.leading_zeros()) as u8
    }
}

#[inline]
pub fn zigzag_encode_i64(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub fn zigzag_decode_i64(v: u64) -> i64 {
    ((v >> 1) as i64) ^ (-((v & 1) as i64))
}

/// Pack `values` using `bit_width` bits per value into `out`.
/// Format: does NOT write bit_width or count; caller stores them in block header.
pub fn pack_u64(values: &[u64], bit_width: u8, out: &mut Vec<u8>) {
    if bit_width == 0 || values.is_empty() {
        return;
    }
    if bit_width == 64 {
        out.reserve(values.len() * 8);
        for &v in values {
            out.extend_from_slice(&v.to_le_bytes());
        }
        return;
    }

    let total_bits = values.len() * (bit_width as usize);
    let total_bytes = (total_bits + 7) / 8;
    out.reserve(total_bytes);

    let mut acc: u128 = 0;
    let mut acc_bits: u32 = 0;
    let bw = bit_width as u32;
    let mask: u64 = (1u64 << bw) - 1;

    for &v in values {
        acc |= ((v & mask) as u128) << acc_bits;
        acc_bits += bw;
        while acc_bits >= 8 {
            out.push((acc & 0xFF) as u8);
            acc >>= 8;
            acc_bits -= 8;
        }
    }
    if acc_bits > 0 {
        out.push((acc & 0xFF) as u8);
    }
}

/// Unpack `count` values of `bit_width` bits each from `src`. Returns bytes consumed.
pub fn unpack_u64(src: &[u8], count: usize, bit_width: u8, out: &mut Vec<u64>) -> Result<usize> {
    out.reserve(count);
    if bit_width == 0 {
        out.resize(out.len() + count, 0);
        return Ok(0);
    }
    if bit_width > 64 {
        return Err(RexError::Decoding(format!("Invalid bit_width: {bit_width}")));
    }
    if bit_width == 64 {
        let needed = count * 8;
        if src.len() < needed {
            return Err(RexError::Decoding("Truncated 64-bit packed block".into()));
        }
        for chunk in src[..needed].chunks_exact(8) {
            out.push(u64::from_le_bytes(chunk.try_into().unwrap()));
        }
        return Ok(needed);
    }

    let total_bits = count * (bit_width as usize);
    let needed_bytes = (total_bits + 7) / 8;
    if src.len() < needed_bytes {
        return Err(RexError::Decoding(format!(
            "Truncated bitpacked block: need {needed_bytes} bytes, got {}",
            src.len()
        )));
    }

    let bw = bit_width as u32;
    let mask: u128 = (1u128 << bw) - 1;
    let mut acc: u128 = 0;
    let mut acc_bits: u32 = 0;
    let mut byte_idx = 0usize;

    for _ in 0..count {
        while acc_bits < bw && byte_idx < needed_bytes {
            acc |= (src[byte_idx] as u128) << acc_bits;
            acc_bits += 8;
            byte_idx += 1;
        }
        out.push((acc & mask) as u64);
        acc >>= bw;
        acc_bits -= bw;
    }

    Ok(needed_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bitpack_roundtrip_all_widths() {
        for bw in [0u8, 1, 3, 7, 8, 13, 16, 25, 32, 47, 63, 64] {
            let max_v = if bw == 0 {
                0
            } else if bw == 64 {
                u64::MAX
            } else {
                (1u64 << bw) - 1
            };
            let vals: Vec<u64> = (0..131)
                .map(|i| {
                    if bw == 0 {
                        0
                    } else {
                        ((i as u64).wrapping_mul(2654435761)) & max_v
                    }
                })
                .collect();
            let mut buf = Vec::new();
            pack_u64(&vals, bw, &mut buf);
            let mut decoded = Vec::new();
            let consumed = unpack_u64(&buf, vals.len(), bw, &mut decoded).unwrap();
            assert_eq!(consumed, buf.len());
            assert_eq!(vals, decoded);
        }
    }

    #[test]
    fn test_zigzag() {
        for v in [0i64, 1, -1, 2, -2, i64::MAX, i64::MIN, -123456789, 987654321] {
            assert_eq!(zigzag_decode_i64(zigzag_encode_i64(v)), v);
        }
    }
}
