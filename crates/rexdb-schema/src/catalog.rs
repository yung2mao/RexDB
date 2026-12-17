use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use rexdb_common::{ColumnSchema, DeviceId, Result, RexError, TableId};

use crate::template::{DeviceTemplate, TemplateId};

const REC_REGISTER_TEMPLATE: u8 = 1;
const REC_REGISTER_DEVICE: u8 = 2;
const REC_REGISTER_TABLE: u8 = 3;

#[derive(Debug, Clone)]
pub struct SchemaConfig {
    /// Cardinality guardrail: max registered devices in this instance.
    pub max_devices: usize,
    /// Cardinality guardrail: max columns per device template.
    pub max_columns_per_template: usize,
    /// Bounded hot device LRU cache capacity.
    pub lru_cache_capacity: usize,
}

impl Default for SchemaConfig {
    fn default() -> Self {
        Self {
            max_devices: 1_000_000,
            max_columns_per_template: 2048,
            lru_cache_capacity: 65_536,
        }
    }
}

/// Table-model definition (TAG identifier columns + FIELD measurement template).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDef {
    pub table_id: TableId,
    pub name: String,
    pub tag_columns: Vec<String>,
    pub template_id: TemplateId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceEntry {
    pub device_id: DeviceId,
    pub table_id: TableId,
    pub template_id: TemplateId,
    pub path: String,
}

/// Persistent dual-model (Tree path + Table TAG/FIELD) schema catalog backed by
/// CRC32-protected `schema.wal` with cardinality guardrails and a bounded LRU index.
pub struct SchemaCatalog {
    wal_path: PathBuf,
    wal_file: File,
    config: SchemaConfig,
    next_template_id: TemplateId,
    next_table_id: TableId,
    next_device_id: DeviceId,
    templates: HashMap<TemplateId, DeviceTemplate>,
    template_by_name: HashMap<String, TemplateId>,
    tables: HashMap<TableId, TableDef>,
    table_by_name: HashMap<String, TableId>,
    devices_by_path: HashMap<String, DeviceEntry>,
    devices_by_id: HashMap<DeviceId, String>,
    lru_order: VecDeque<String>,
}

impl SchemaCatalog {
    /// Opens or creates `schema.wal` inside `data_dir` and replays all committed schema records.
    pub fn open(data_dir: impl AsRef<Path>, config: SchemaConfig) -> Result<Self> {
        let dir = data_dir.as_ref();
        fs::create_dir_all(dir)?;
        let wal_path = dir.join("schema.wal");

        let mut catalog = Self {
            wal_path: wal_path.clone(),
            wal_file: OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(&wal_path)?,
            config,
            next_template_id: 1,
            next_table_id: 1,
            next_device_id: 1,
            templates: HashMap::new(),
            template_by_name: HashMap::new(),
            tables: HashMap::new(),
            table_by_name: HashMap::new(),
            devices_by_path: HashMap::new(),
            devices_by_id: HashMap::new(),
            lru_order: VecDeque::new(),
        };

        catalog.replay_wal()?;
        Ok(catalog)
    }

    fn replay_wal(&mut self) -> Result<()> {
        let mut raw = Vec::new();
        let mut reader = File::open(&self.wal_path)?;
        reader.read_to_end(&mut raw)?;

        let mut pos = 0usize;
        let mut valid_end = 0usize;
        while pos < raw.len() {
            if pos + 9 > raw.len() {
                break;
            }
            let payload_len = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap()) as usize;
            let expected_crc = u32::from_le_bytes(raw[pos + 4..pos + 8].try_into().unwrap());
            let rec_type = raw[pos + 8];
            let rec_end = pos + 9 + payload_len;
            if rec_end > raw.len() {
                break;
            }
            let payload = &raw[pos + 9..rec_end];
            let actual_crc = crc32fast::hash(payload);
            if expected_crc != actual_crc {
                if rec_end == raw.len() {
                    break;
                }
                return Err(RexError::ChecksumMismatch {
                    expected: expected_crc,
                    actual: actual_crc,
                });
            }

            match rec_type {
                REC_REGISTER_TEMPLATE => {
                    let tpl = DeviceTemplate::decode(payload)?;
                    self.next_template_id = self.next_template_id.max(tpl.id + 1);
                    self.template_by_name.insert(tpl.name.clone(), tpl.id);
                    self.templates.insert(tpl.id, tpl);
                }
                REC_REGISTER_DEVICE => {
                    let entry = decode_device_entry(payload)?;
                    self.next_device_id = self.next_device_id.max(entry.device_id + 1);
                    self.devices_by_id
                        .insert(entry.device_id, entry.path.clone());
                    self.touch_lru(&entry.path);
                    self.devices_by_path.insert(entry.path.clone(), entry);
                }
                REC_REGISTER_TABLE => {
                    let tbl = decode_table_def(payload)?;
                    self.next_table_id = self.next_table_id.max(tbl.table_id + 1);
                    self.table_by_name.insert(tbl.name.clone(), tbl.table_id);
                    self.tables.insert(tbl.table_id, tbl);
                }
                _ => {
                    return Err(RexError::InvalidFormat(format!(
                        "Unknown schema WAL record type: {rec_type}"
                    )));
                }
            }

            pos = rec_end;
            valid_end = pos;
        }

        if valid_end < raw.len() {
            let f = OpenOptions::new().write(true).open(&self.wal_path)?;
            f.set_len(valid_end as u64)?;
            f.sync_all()?;
        }
        Ok(())
    }

    fn append_wal(&mut self, rec_type: u8, payload: &[u8]) -> Result<()> {
        let crc = crc32fast::hash(payload);
        let mut hdr = [0u8; 9];
        hdr[0..4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        hdr[4..8].copy_from_slice(&crc.to_le_bytes());
        hdr[8] = rec_type;
        self.wal_file.write_all(&hdr)?;
        self.wal_file.write_all(payload)?;
        self.wal_file.sync_all()?;
        Ok(())
    }

    /// Registers a new DeviceTemplate (idempotent if name already exists).
    pub fn register_template(
        &mut self,
        name: impl Into<String>,
        columns: Vec<ColumnSchema>,
    ) -> Result<TemplateId> {
        let name = name.into();
        if let Some(&existing_id) = self.template_by_name.get(&name) {
            return Ok(existing_id);
        }
        if columns.len() > self.config.max_columns_per_template {
            return Err(RexError::InvalidArgument(format!(
                "Template '{}' column count {} exceeds limit {}",
                name,
                columns.len(),
                self.config.max_columns_per_template
            )));
        }

        let id = self.next_template_id;
        let tpl = DeviceTemplate::new(id, name.clone(), columns);
        let mut payload = Vec::new();
        tpl.encode(&mut payload);
        self.append_wal(REC_REGISTER_TEMPLATE, &payload)?;

        self.next_template_id += 1;
        self.template_by_name.insert(name, id);
        self.templates.insert(id, tpl);
        Ok(id)
    }

    /// Registers a Table Model definition with TAG identifier columns and FIELD measurement columns.
    pub fn register_table(
        &mut self,
        name: impl Into<String>,
        tag_columns: Vec<String>,
        field_columns: Vec<ColumnSchema>,
    ) -> Result<TableId> {
        let name = name.into();
        if let Some(&existing_id) = self.table_by_name.get(&name) {
            return Ok(existing_id);
        }
        if tag_columns.is_empty() {
            return Err(RexError::InvalidArgument(
                "Table must define at least one TAG column".into(),
            ));
        }

        let tpl_name = format!("__tbl_{name}");
        let template_id = self.register_template(tpl_name, field_columns)?;
        let table_id = self.next_table_id;
        let def = TableDef {
            table_id,
            name: name.clone(),
            tag_columns,
            template_id,
        };
        let payload = encode_table_def(&def);
        self.append_wal(REC_REGISTER_TABLE, &payload)?;

        self.next_table_id += 1;
        self.table_by_name.insert(name, table_id);
        self.tables.insert(table_id, def);
        Ok(table_id)
    }

    /// Registers (or looks up) a device under a Table Model using `(tag_key, tag_val)` pairs.
    pub fn register_table_device(
        &mut self,
        table_name: &str,
        tags: &[(&str, &str)],
    ) -> Result<DeviceEntry> {
        let tbl = self
            .get_table(table_name)
            .ok_or_else(|| RexError::SchemaMismatch(format!("Table '{table_name}' not found")))?
            .clone();

        let tag_map: HashMap<&str, &str> = tags.iter().copied().collect();
        let mut path = format!("tbl::{table_name}");
        for col in &tbl.tag_columns {
            let val = tag_map.get(col.as_str()).ok_or_else(|| {
                RexError::SchemaMismatch(format!(
                    "Missing required TAG column '{col}' for table '{table_name}'"
                ))
            })?;
            path.push('/');
            path.push_str(col);
            path.push('=');
            path.push_str(val);
        }

        self.register_device(tbl.table_id, tbl.template_id, path)
    }

    /// Finds all registered devices in `table_name` matching `tag_key = tag_val`.
    pub fn query_devices_by_tag(
        &self,
        table_name: &str,
        tag_key: &str,
        tag_val: &str,
    ) -> Vec<DeviceEntry> {
        let Some(tbl) = self.get_table(table_name) else {
            return Vec::new();
        };
        let needle = format!("/{tag_key}={tag_val}");
        self.devices_by_path
            .values()
            .filter(|e| {
                e.table_id == tbl.table_id
                    && (e.path.ends_with(&needle) || e.path.contains(&format!("{needle}/")))
            })
            .cloned()
            .collect()
    }

    /// Registers a tree-model device path (e.g. `root.station1.inv01`) bound to a template.
    pub fn register_device(
        &mut self,
        table_id: TableId,
        template_id: TemplateId,
        path: impl Into<String>,
    ) -> Result<DeviceEntry> {
        let path = path.into();
        if let Some(existing) = self.devices_by_path.get(&path) {
            return Ok(existing.clone());
        }
        if !self.templates.contains_key(&template_id) {
            return Err(RexError::SchemaMismatch(format!(
                "Template {template_id} not found"
            )));
        }
        if self.devices_by_path.len() >= self.config.max_devices {
            return Err(RexError::InvalidArgument(format!(
                "Device cardinality limit {} reached",
                self.config.max_devices
            )));
        }

        let entry = DeviceEntry {
            device_id: self.next_device_id,
            table_id,
            template_id,
            path: path.clone(),
        };
        let payload = encode_device_entry(&entry);
        self.append_wal(REC_REGISTER_DEVICE, &payload)?;

        self.next_device_id += 1;
        self.devices_by_id.insert(entry.device_id, path.clone());
        self.devices_by_path.insert(path.clone(), entry.clone());
        self.touch_lru(&path);
        Ok(entry)
    }

    pub fn get_table(&self, name: &str) -> Option<&TableDef> {
        let id = self.table_by_name.get(name)?;
        self.tables.get(id)
    }

    pub fn get_device(&self, path: &str) -> Option<&DeviceEntry> {
        self.devices_by_path.get(path)
    }

    pub fn get_device_by_id(&self, device_id: DeviceId) -> Option<&DeviceEntry> {
        let path = self.devices_by_id.get(&device_id)?;
        self.devices_by_path.get(path)
    }

    pub fn get_template(&self, template_id: TemplateId) -> Option<&DeviceTemplate> {
        self.templates.get(&template_id)
    }

    pub fn device_count(&self) -> usize {
        self.devices_by_path.len()
    }

    pub fn all_devices(&self) -> Vec<DeviceEntry> {
        let mut out: Vec<DeviceEntry> = self.devices_by_path.values().cloned().collect();
        out.sort_by_key(|d| d.device_id);
        out
    }

    pub fn all_templates(&self) -> Vec<DeviceTemplate> {
        let mut out: Vec<DeviceTemplate> = self.templates.values().cloned().collect();
        out.sort_by_key(|t| t.id);
        out
    }

    pub fn all_tables(&self) -> Vec<TableDef> {
        let mut out: Vec<TableDef> = self.tables.values().cloned().collect();
        out.sort_by_key(|t| t.table_id);
        out
    }

    fn touch_lru(&mut self, path: &str) {
        if self.lru_order.len() >= self.config.lru_cache_capacity {
            self.lru_order.pop_front();
        }
        self.lru_order.push_back(path.to_string());
    }
}

fn encode_device_entry(e: &DeviceEntry) -> Vec<u8> {
    let pb = e.path.as_bytes();
    let mut out = Vec::with_capacity(18 + pb.len());
    out.extend_from_slice(&e.device_id.to_le_bytes());
    out.extend_from_slice(&e.table_id.to_le_bytes());
    out.extend_from_slice(&e.template_id.to_le_bytes());
    out.extend_from_slice(&(pb.len() as u16).to_le_bytes());
    out.extend_from_slice(pb);
    out
}

fn decode_device_entry(src: &[u8]) -> Result<DeviceEntry> {
    if src.len() < 18 {
        return Err(RexError::InvalidFormat("DeviceEntry truncated".into()));
    }
    let device_id = u64::from_le_bytes(src[0..8].try_into().unwrap());
    let table_id = u32::from_le_bytes(src[8..12].try_into().unwrap());
    let template_id = u32::from_le_bytes(src[12..16].try_into().unwrap());
    let plen = u16::from_le_bytes(src[16..18].try_into().unwrap()) as usize;
    if 18 + plen > src.len() {
        return Err(RexError::InvalidFormat("DeviceEntry path truncated".into()));
    }
    let path = std::str::from_utf8(&src[18..18 + plen])
        .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in device path: {e}")))?
        .to_string();
    Ok(DeviceEntry {
        device_id,
        table_id,
        template_id,
        path,
    })
}

fn encode_table_def(t: &TableDef) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&t.table_id.to_le_bytes());
    out.extend_from_slice(&t.template_id.to_le_bytes());
    let nb = t.name.as_bytes();
    out.extend_from_slice(&(nb.len() as u16).to_le_bytes());
    out.extend_from_slice(nb);
    out.extend_from_slice(&(t.tag_columns.len() as u16).to_le_bytes());
    for tc in &t.tag_columns {
        let tb = tc.as_bytes();
        out.extend_from_slice(&(tb.len() as u16).to_le_bytes());
        out.extend_from_slice(tb);
    }
    out
}

fn decode_table_def(src: &[u8]) -> Result<TableDef> {
    let mut pos = 0usize;
    if src.len() < 12 {
        return Err(RexError::InvalidFormat("TableDef truncated".into()));
    }
    let table_id = u32::from_le_bytes(src[pos..pos + 4].try_into().unwrap());
    let template_id = u32::from_le_bytes(src[pos + 4..pos + 8].try_into().unwrap());
    let nlen = u16::from_le_bytes(src[pos + 8..pos + 10].try_into().unwrap()) as usize;
    pos += 10;
    if pos + nlen + 2 > src.len() {
        return Err(RexError::InvalidFormat("TableDef name truncated".into()));
    }
    let name = std::str::from_utf8(&src[pos..pos + nlen])
        .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in table name: {e}")))?
        .to_string();
    pos += nlen;
    let tag_count = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;

    let mut tag_columns = Vec::with_capacity(tag_count);
    for _ in 0..tag_count {
        if pos + 2 > src.len() {
            return Err(RexError::InvalidFormat("TableDef tag len truncated".into()));
        }
        let tlen = u16::from_le_bytes(src[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if pos + tlen > src.len() {
            return Err(RexError::InvalidFormat("TableDef tag bytes truncated".into()));
        }
        let tname = std::str::from_utf8(&src[pos..pos + tlen])
            .map_err(|e| RexError::InvalidFormat(format!("Invalid UTF-8 in tag name: {e}")))?
            .to_string();
        pos += tlen;
        tag_columns.push(tname);
    }

    Ok(TableDef {
        table_id,
        name,
        tag_columns,
        template_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rexdb_common::DataType;

    #[test]
    fn test_schema_persistence_and_cardinality_limit() {
        let dir = std::env::temp_dir().join("rexdb_test_schema_catalog");
        let _ = fs::remove_dir_all(&dir);

        let cfg = SchemaConfig {
            max_devices: 2,
            max_columns_per_template: 16,
            lru_cache_capacity: 100,
        };

        {
            let mut cat = SchemaCatalog::open(&dir, cfg.clone()).unwrap();
            let tpl = cat
                .register_template(
                    "pv_inverter",
                    vec![
                        ColumnSchema::new(0, "power_kw", DataType::Float64),
                        ColumnSchema::new(1, "total_kwh", DataType::Float64),
                    ],
                )
                .unwrap();

            let d1 = cat.register_device(1, tpl, "root.st1.inv01").unwrap();
            let d2 = cat.register_device(1, tpl, "root.st1.inv02").unwrap();
            assert_eq!(d1.device_id, 1);
            assert_eq!(d2.device_id, 2);
            assert!(cat.register_device(1, tpl, "root.st1.inv03").is_err());
        }

        let reopened = SchemaCatalog::open(&dir, cfg).unwrap();
        assert_eq!(reopened.device_count(), 2);
        let d1 = reopened.get_device("root.st1.inv01").unwrap();
        assert_eq!(d1.device_id, 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_table_model_tags_and_recovery() {
        let dir = std::env::temp_dir().join("rexdb_test_table_model");
        let _ = fs::remove_dir_all(&dir);

        {
            let mut cat = SchemaCatalog::open(&dir, SchemaConfig::default()).unwrap();
            cat.register_table(
                "pv_metrics",
                vec!["station".into(), "inverter".into()],
                vec![
                    ColumnSchema::new(0, "power_kw", DataType::Float64),
                    ColumnSchema::new(1, "voltage_v", DataType::Float64),
                ],
            )
            .unwrap();

            let e1 = cat
                .register_table_device("pv_metrics", &[("station", "st_north"), ("inverter", "inv01")])
                .unwrap();
            let e2 = cat
                .register_table_device("pv_metrics", &[("station", "st_north"), ("inverter", "inv02")])
                .unwrap();
            let _e3 = cat
                .register_table_device("pv_metrics", &[("station", "st_south"), ("inverter", "inv01")])
                .unwrap();
            assert_ne!(e1.device_id, e2.device_id);
            assert_eq!(e1.path, "tbl::pv_metrics/station=st_north/inverter=inv01");
        }

        let reopened = SchemaCatalog::open(&dir, SchemaConfig::default()).unwrap();
        let tbl = reopened.get_table("pv_metrics").unwrap();
        assert_eq!(tbl.tag_columns, vec!["station", "inverter"]);
        let north_devs = reopened.query_devices_by_tag("pv_metrics", "station", "st_north");
        assert_eq!(north_devs.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }
}
