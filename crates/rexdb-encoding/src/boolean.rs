use rexdb_common::{Result, RexError};

/// Encodes booleans using RLE (run-length encoding) for high-ratio telemetry flags.
pub fn encode_booleans(values: &[bool], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    if values.is_empty() {
        return;
    }
    let mut current = values[0];
    let mut run_len: u32 = 1;
    for &v in &values[1..] {
        if v == current && run_len < u32::MAX {
            run_len += 1;
        } else {
            out.push(current as u8);
            out.extend_from_slice(&run_len.to_le_bytes());
            current = v;
            run_len = 1;
        }
    }
    out.push(current as u8);
    out.extend_from_slice(&run_len.to_le_bytes());
}

pub fn decode_booleans(src: &[u8]) -> Result<Vec<bool>> {
    if src.len() < 4 {
        return Err(RexError::Decoding("Truncated boolean header".into()));
    }
    let count = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    let mut out = Vec::with_capacity(count);
    let mut pos = 4usize;
    while out.len() < count {
        if pos + 5 > src.len() {
            return Err(RexError::Decoding("Truncated boolean RLE run".into()));
        }
        let val = src[pos] != 0;
        let run = u32::from_le_bytes(src[pos + 1..pos + 5].try_into().unwrap()) as usize;
        pos += 5;
        if out.len() + run > count {
            return Err(RexError::Decoding("Boolean RLE exceeds expected count".into()));
        }
        out.resize(out.len() + run, val);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_boolean_rle_roundtrip() {
        let mut vals = vec![true; 3000];
        vals.extend(vec![false; 50]);
        vals.extend(vec![true; 1046]);
        let mut buf = Vec::new();
        encode_booleans(&vals, &mut buf);
        assert_eq!(buf.len(), 4 + 3 * 5);
        assert_eq!(decode_booleans(&buf).unwrap(), vals);
    }
}
