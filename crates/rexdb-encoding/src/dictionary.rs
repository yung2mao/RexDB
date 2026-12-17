use std::collections::HashMap;

use rexdb_common::{Result, RexError};

use crate::bitpack::{bits_required_u64, pack_u64, unpack_u64};

/// Dictionary + BitPacking encoder for low-cardinality string/enum columns
/// (e.g., inverter operating state, alarm codes).
pub fn encode_strings_dict(values: &[String], out: &mut Vec<u8>) {
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    if values.is_empty() {
        return;
    }

    let mut dict: Vec<&str> = Vec::new();
    let mut map: HashMap<&str, u64> = HashMap::new();
    let mut ids: Vec<u64> = Vec::with_capacity(values.len());

    for s in values {
        let id = match map.get(s.as_str()) {
            Some(&id) => id,
            None => {
                let id = dict.len() as u64;
                dict.push(s.as_str());
                map.insert(s.as_str(), id);
                id
            }
        };
        ids.push(id);
    }

    out.extend_from_slice(&(dict.len() as u32).to_le_bytes());
    for entry in &dict {
        let b = entry.as_bytes();
        out.extend_from_slice(&(b.len() as u32).to_le_bytes());
        out.extend_from_slice(b);
    }

    let bw = bits_required_u64(dict.len().saturating_sub(1) as u64);
    out.push(bw);
    pack_u64(&ids, bw, out);
}

pub fn decode_strings_dict(src: &[u8]) -> Result<Vec<String>> {
    if src.len() < 4 {
        return Err(RexError::Decoding("Truncated dictionary header".into()));
    }
    let count = u32::from_le_bytes(src[0..4].try_into().unwrap()) as usize;
    if count == 0 {
        return Ok(Vec::new());
    }
    if src.len() < 8 {
        return Err(RexError::Decoding("Truncated dictionary size".into()));
    }
    let dict_len = u32::from_le_bytes(src[4..8].try_into().unwrap()) as usize;
    let mut pos = 8usize;
    let mut dict = Vec::with_capacity(dict_len);

    for _ in 0..dict_len {
        if pos + 4 > src.len() {
            return Err(RexError::Decoding("Truncated dictionary entry len".into()));
        }
        let len = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + len > src.len() {
            return Err(RexError::Decoding("Truncated dictionary entry bytes".into()));
        }
        let s = std::str::from_utf8(&src[pos..pos + len])
            .map_err(|e| RexError::Decoding(format!("Invalid UTF-8 in dictionary: {e}")))?;
        dict.push(s.to_string());
        pos += len;
    }

    if pos >= src.len() {
        return Err(RexError::Decoding("Truncated dictionary bit_width".into()));
    }
    let bw = src[pos];
    pos += 1;
    let mut ids = Vec::with_capacity(count);
    unpack_u64(&src[pos..], count, bw, &mut ids)?;

    let mut out = Vec::with_capacity(count);
    for id in ids {
        let entry = dict
            .get(id as usize)
            .ok_or_else(|| RexError::Decoding(format!("Dictionary id {id} out of range")))?;
        out.push(entry.clone());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dict_strings_roundtrip() {
        let states = ["RUNNING", "STANDBY", "FAULT_OV", "NIGHT_SLEEP"];
        let vals: Vec<String> = (0..2000).map(|i| states[(i / 100) % states.len()].to_string()).collect();
        let mut buf = Vec::new();
        encode_strings_dict(&vals, &mut buf);
        assert!(buf.len() < 600);
        assert_eq!(decode_strings_dict(&buf).unwrap(), vals);
    }
}
