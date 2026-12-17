use rexdb_common::{ColumnId, ColumnSchema, DataType, Result, RexError};

pub type TemplateId = u32;

/// Reusable device measurement schema (Device Template).
/// Millions of identical energy devices (e.g. PV inverters) share one template in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceTemplate {
    pub id: TemplateId,
    pub name: String,
    pub columns: Vec<ColumnSchema>,
}

impl DeviceTemplate {
    pub fn new(id: TemplateId, name: impl Into<String>, columns: Vec<ColumnSchema>) -> Self {
        Self {
            id,
            name: name.into(),
            columns,
        }
    }

    pub fn column_by_id(&self, col_id: ColumnId) -> Option<&ColumnSchema> {
        self.columns.iter().find(|c| c.id == col_id)
    }

    pub fn column_by_name(&self, name: &str) -> Option<&ColumnSchema> {
        self.columns.iter().find(|c| c.name == name)
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.to_le_bytes());
        let name_b = self.name.as_bytes();
        out.extend_from_slice(&(name_b.len() as u16).to_le_bytes());
        out.extend_from_slice(name_b);
        out.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        for c in &self.columns {
            out.extend_from_slice(&c.id.to_le_bytes());
            out.push(c.data_type as u8);
            let cb = c.name.as_bytes();
            out.extend_from_slice(&(cb.len() as u16).to_le_bytes());
            out.extend_from_slice(cb);
        }
    }

    pub fn decode(src: &[u8]) -> Result<Self> {
        let mut pos = 0usize;
        if src.len() < 6 {
            return Err(RexError::InvalidFormat("DeviceTemplate truncated".into()));
        }
        let id = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap());
        pos += 4;
        let name_len = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if pos + name_len + 2 > src.len() {
            return Err(RexError::InvalidFormat("DeviceTemplate name truncated".into()));
        }
        let name = std::str::from_utf8(&src[pos..pos + name_len])
            .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in template name: {e}")))?
            .to_string();
        pos += name_len;
        let col_count = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;

        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            if pos + 5 > src.len() {
                return Err(RexError::InvalidFormat("DeviceTemplate column truncated".into()));
            }
            let col_id = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap());
            let dt = DataType::from_u8(src[pos + 2])
                .ok_or_else(|| RexError::InvalidFormat("Invalid DataType in template".into()))?;
            let cname_len = u16::from_le_bytes(src[pos + 3..pos + 5].try_into().unwrap()) as usize;
            pos += 5;
            if pos + cname_len > src.len() {
                return Err(RexError::InvalidFormat("Column name truncated".into()));
            }
            let cname = std::str::from_utf8(&src[pos..pos + cname_len])
                .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in col name: {e}")))?
                .to_string();
            pos += cname_len;
            columns.push(ColumnSchema::new(col_id, cname, dt));
        }

        Ok(Self { id, name, columns })
    }
}
