use rexdb_common::{ColumnId, DataType, DeviceId, Timestamp};

/// Typed columnar array for a single measurement column (zero per-row boxing).
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnData {
    Bool(Vec<bool>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Float32(Vec<f32>),
    Float64(Vec<f64>),
    String(Vec<String>),
}

impl ColumnData {
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Bool(_) => DataType::Boolean,
            Self::Int32(_) => DataType::Int32,
            Self::Int64(_) => DataType::Int64,
            Self::Float32(_) => DataType::Float32,
            Self::Float64(_) => DataType::Float64,
            Self::String(_) => DataType::String,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Bool(v) => v.len(),
            Self::Int32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float32(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::String(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn raw_byte_size(&self) -> usize {
        match self {
            Self::Bool(v) => v.len(),
            Self::Int32(v) => v.len() * 4,
            Self::Int64(v) => v.len() * 8,
            Self::Float32(v) => v.len() * 4,
            Self::Float64(v) => v.len() * 8,
            Self::String(v) => v.iter().map(|s| 4 + s.len()).sum(),
        }
    }

    pub fn slice(&self, start: usize, end: usize) -> Self {
        match self {
            Self::Bool(v) => Self::Bool(v[start..end].to_vec()),
            Self::Int32(v) => Self::Int32(v[start..end].to_vec()),
            Self::Int64(v) => Self::Int64(v[start..end].to_vec()),
            Self::Float32(v) => Self::Float32(v[start..end].to_vec()),
            Self::Float64(v) => Self::Float64(v[start..end].to_vec()),
            Self::String(v) => Self::String(v[start..end].to_vec()),
        }
    }

    pub fn extend_from(&mut self, other: Self) {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.extend(b),
            (Self::Int32(a), Self::Int32(b)) => a.extend(b),
            (Self::Int64(a), Self::Int64(b)) => a.extend(b),
            (Self::Float32(a), Self::Float32(b)) => a.extend(b),
            (Self::Float64(a), Self::Float64(b)) => a.extend(b),
            (Self::String(a), Self::String(b)) => a.extend(b),
            _ => panic!("Mismatched ColumnData variants during extend_from"),
        }
    }

    pub fn empty_of(dt: DataType) -> Self {
        match dt {
            DataType::Boolean => Self::Bool(Vec::new()),
            DataType::Int32 => Self::Int32(Vec::new()),
            DataType::Int64 => Self::Int64(Vec::new()),
            DataType::Float32 => Self::Float32(Vec::new()),
            DataType::Float64 => Self::Float64(Vec::new()),
            DataType::String => Self::String(Vec::new()),
        }
    }

    pub fn numeric_at(&self, idx: usize) -> Option<f64> {
        match self {
            Self::Int32(v) => Some(v[idx] as f64),
            Self::Int64(v) => Some(v[idx] as f64),
            Self::Float32(v) => Some(v[idx] as f64),
            Self::Float64(v) => Some(v[idx]),
            _ => None,
        }
    }

    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            Self::Int32(_) | Self::Int64(_) | Self::Float32(_) | Self::Float64(_)
        )
    }
}

/// Aligned batch of measurements for a single device sharing one timestamp column.
#[derive(Debug, Clone)]
pub struct DeviceBatch {
    pub device_id: DeviceId,
    pub timestamps: Vec<Timestamp>,
    pub columns: Vec<(ColumnId, ColumnData)>,
}

impl DeviceBatch {
    pub fn raw_byte_size(&self) -> usize {
        let ts_bytes = self.timestamps.len() * 8;
        let col_bytes: usize = self.columns.iter().map(|(_, c)| c.raw_byte_size()).sum();
        ts_bytes + col_bytes
    }
}
