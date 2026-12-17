use rexdb_common::{Result, RexError};

use crate::bitpack::{bits_required_u64, pack_u64, unpack_u64};

const BLOCK_SIZE: usize = 128;

// Exact powers of 10 representable in f64 (10^0 .. 10^15).
const POW10_F64: [f64; 16] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
];

// Magic rounding constant for fast exact IEEE-754 rounding (2^52 + 2^51).
const FAST_ROUND_MAGIC: f64 = 6755399441055744.0;
const MAX_ALP_INT: f64 = 4_503_599_627_370_496.0; // 2^52

const MODE_PLAIN: u8 = 0;
const MODE_RLE_CONST: u8 = 1;
const MODE_ALP: u8 = 2;

#[inline]
fn fast_round(v: f64) -> f64 {
    (v + FAST_ROUND_MAGIC) - FAST_ROUND_MAGIC
}

#[inline]
fn try_alp_encode_one(v: f64, exp: u8) -> Option<i64> {
    if !v.is_finite() {
        return None;
    }
    let scaled = v * POW10_F64[exp as usize];
    if scaled.abs() >= MAX_ALP_INT {
        return None;
    }
    let rounded = fast_round(scaled);
    let reconstructed = rounded / POW10_F64[exp as usize];
    // Bit-exact check preserves -0.0 vs +0.0 and guarantees 100% lossless round-trip!
    if reconstructed.to_bits() == v.to_bits() {
        Some(rounded as i64)
    } else {
        None
    }
}

/// Samples a slice of f64 values to pick the smallest exponent `e` (0..=10)
/// that maximizes exact integer representations.
fn choose_best_exponent(values: &[f64]) -> (u8, usize) {
    let step = (values.len() / 32).max(1);
    let mut best_exp = 0u8;
    let mut best_hits = 0usize;
    let mut sample_count = 0usize;

    for e in 0u8..=10 {
        let mut hits = 0usize;
        sample_count = 0;
        let mut idx = 0;
        while idx < values.len() {
            sample_count += 1;
            if try_alp_encode_one(values[idx], e).is_some() {
                hits += 1;
            }
            idx += step;
        }
        if hits > best_hits {
            best_hits = hits;
            best_exp = e;
            if hits == sample_count {
                // Found smallest exact exponent (minimizes integer magnitude & bit width)
                break;
            }
        }
    }
    (best_exp, if sample_count == 0 { 0 } else { (best_hits * 100) / sample_count })
}

/// Adaptive Lossless floating-Point (ALP) encoder for `f64`.
/// Automatically uses:
/// - `MODE_RLE_CONST` for constant blocks (e.g. night-time PV 0.0 power),
/// - `MODE_ALP` (decimal-to-int + FOR + BitPacking + exceptions) for energy/sensor floats,
/// - `MODE_PLAIN` fallback for high-entropy uncompressible floats.
pub fn encode_f64_alp(values: &[f64], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    if values.is_empty() {
        return;
    }

    let mut ints = [0i64; BLOCK_SIZE];
    let mut deltas = [0u64; BLOCK_SIZE];
    let mut exceptions: Vec<(u8, u64)> = Vec::new();

    for chunk in values.chunks(BLOCK_SIZE) {
        // Fast-path: check if entire chunk has identical bits (e.g., all 0.0 at night)
        let first_bits = chunk[0].to_bits();
        if chunk.iter().all(|v| v.to_bits() == first_bits) {
            out.push(MODE_RLE_CONST);
            out.extend_from_slice(&first_bits.to_le_bytes());
            continue;
        }

        let (exp, hit_pct) = choose_best_exponent(chunk);
        if hit_pct < 60 {
            out.push(MODE_PLAIN);
            for &v in chunk {
                out.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            continue;
        }

        exceptions.clear();
        let mut min_int = i64::MAX;
        let mut max_int = i64::MIN;
        let mut first_valid: Option<i64> = None;

        for (i, &v) in chunk.iter().enumerate() {
            if let Some(iv) = try_alp_encode_one(v, exp) {
                ints[i] = iv;
                if first_valid.is_none() {
                    first_valid = Some(iv);
                }
                if iv < min_int {
                    min_int = iv;
                }
                if iv > max_int {
                    max_int = iv;
                }
            } else {
                exceptions.push((i as u8, v.to_bits()));
                ints[i] = 0; // patched below with min_int
            }
        }

        let Some(_) = first_valid else {
            out.push(MODE_PLAIN);
            for &v in chunk {
                out.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            continue;
        };

        // Patch exception slots with `min_int` so they don't inflate FOR bit-width
        for &(idx, _) in &exceptions {
            ints[idx as usize] = min_int;
        }

        let range = (max_int as i128 - min_int as i128) as u64;
        let bw = bits_required_u64(range);

        // Estimate compressed size vs plain (chunk.len() * 8)
        let est_alp_bytes = 1 + 1 + 8 + 1 + ((chunk.len() * bw as usize + 7) / 8) + 1 + exceptions.len() * 9;
        if est_alp_bytes >= chunk.len() * 8 {
            out.push(MODE_PLAIN);
            for &v in chunk {
                out.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            continue;
        }

        for i in 0..chunk.len() {
            deltas[i] = ints[i].wrapping_sub(min_int) as u64;
        }

        out.push(MODE_ALP);
        out.push(exp);
        out.extend_from_slice(&min_int.to_le_bytes());
        out.push(bw);
        pack_u64(&deltas[..chunk.len()], bw, out);
        out.push(exceptions.len() as u8);
        for &(idx, raw_bits) in &exceptions {
            out.push(idx);
            out.extend_from_slice(&raw_bits.to_le_bytes());
        }
    }
}

pub fn decode_f64_alp(src: &[u8]) -> Result<Vec<f64>> {
    if src.len() < 4 {
        return Err(RexError::Decoding("Truncated ALP f64 header".into()));
    }
    let count = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(count);
    let mut pos = 4usize;
    let mut remaining = count;
    let mut unpacked = Vec::with_capacity(BLOCK_SIZE);

    while remaining > 0 {
        let chunk_len = remaining.min(BLOCK_SIZE);
        if pos >= src.len() {
            return Err(RexError::Decoding("Truncated ALP block mode".into()));
        }
        let mode = src[pos];
        pos += 1;

        match mode {
            MODE_RLE_CONST => {
                if pos + 8 > src.len() {
                    return Err(RexError::Decoding("Truncated ALP RLE value".into()));
                }
                let val = f64::from_bits(u64::from_le_bytes(src[pos..pos + 8].try_into().unwrap()));
                pos += 8;
                out.resize(out.len() + chunk_len, val);
            }
            MODE_PLAIN => {
                let needed = chunk_len * 8;
                if pos + needed > src.len() {
                    return Err(RexError::Decoding("Truncated ALP plain block".into()));
                }
                for b in src[pos..pos + needed].chunks_exact(8) {
                    out.push(f64::from_bits(u64::from_le_bytes(b.try_into().unwrap())));
                }
                pos += needed;
            }
            MODE_ALP => {
                if pos + 10 > src.len() {
                    return Err(RexError::Decoding("Truncated ALP metadata".into()));
                }
                let exp = src[pos] as usize;
                if exp >= POW10_F64.len() {
                    return Err(RexError::Decoding(format!("Invalid ALP exponent: {exp}")));
                }
                let min_int = i64::from_le_bytes(src[pos + 1..pos + 9].try_into().unwrap());
                let bw = src[pos + 9];
                pos += 10;

                unpacked.clear();
                let consumed = unpack_u64(&src[pos..], chunk_len, bw, &mut unpacked)?;
                pos += consumed;

                let base_idx = out.len();
                let div = POW10_F64[exp];
                for &d in &unpacked {
                    let iv = min_int.wrapping_add(d as i64);
                    out.push((iv as f64) / div);
                }

                if pos >= src.len() {
                    return Err(RexError::Decoding("Truncated ALP exception count".into()));
                }
                let exc_count = src[pos] as usize;
                pos += 1;
                if pos + exc_count * 9 > src.len() {
                    return Err(RexError::Decoding("Truncated ALP exceptions".into()));
                }
                for _ in 0..exc_count {
                    let rel_idx = src[pos] as usize;
                    let raw_bits = u64::from_le_bytes(src[pos + 1..pos + 9].try_into().unwrap());
                    pos += 9;
                    if rel_idx >= chunk_len {
                        return Err(RexError::Decoding("ALP exception index out of bounds".into()));
                    }
                    out[base_idx + rel_idx] = f64::from_bits(raw_bits);
                }
            }
            _ => return Err(RexError::Decoding(format!("Unknown ALP mode: {mode}"))),
        }

        remaining -= chunk_len;
    }

    Ok(out)
}

/// Lossless f32 wrapper via f64 ALP (or exact bit preservation).
pub fn encode_f32_alp(values: &[f32], out: &mut Vec<u8>) {
    let promoted: Vec<f64> = values.iter().map(|&v| v as f64).collect();
    encode_f64_alp(&promoted, out);
}

pub fn decode_f32_alp(src: &[u8]) -> Result<Vec<f32>> {
    let decoded = decode_f64_alp(src)?;
    Ok(decoded.into_iter().map(|v| v as f32).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_alp_energy_sensor_floats() {
        // Simulated voltage around 220.00V - 225.99V with 2 decimal places
        let voltages: Vec<f64> = (0..4096)
            .map(|i| ((22000 + ((i * 7) % 600)) as f64) / 100.0)
            .collect();
        let mut buf = Vec::new();
        encode_f64_alp(&voltages, &mut buf);
        let ratio = (voltages.len() * 8) as f64 / buf.len() as f64;
        assert!(ratio > 5.0, "Expected >5x ratio on voltage, got {ratio:.2}x");
        let decoded = decode_f64_alp(&buf).unwrap();
        for (a, b) in voltages.iter().zip(decoded.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }

    #[test]
    fn test_alp_edge_cases_bit_exact() {
        let edge = vec![
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e-12,
            1e25,
            3.141592653589793,
            220.45,
            220.46,
            -40.125,
        ];
        let mut buf = Vec::new();
        encode_f64_alp(&edge, &mut buf);
        let decoded = decode_f64_alp(&buf).unwrap();
        assert_eq!(edge.len(), decoded.len());
        for (a, b) in edge.iter().zip(decoded.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
    }
}
