//! Compact record reader: extract a scalar field from a Compact `Data`.
//!
//! Layout (all big-endian), payload = `Data[DATA_OFFSET..]`:
//!   [schemaId i64][dataLength i32 (only if the schema has var-size fields)][data][var offset table]
//! - fixed field  → `data_start + fd.offset`
//! - boolean      → bit `fd.bit` of byte `data_start + fd.offset`
//! - var (string) → offset table entry `fd.index` gives `off`; data at
//!   `data_start + off` is `[i32 len][utf8 bytes]`.

use crate::schema::{SchemaService, BOOLEAN, FLOAT64, INT32, INT64, STRING};
use crate::DATA_OFFSET;
use std::cmp::Ordering;

#[derive(Clone, Debug)]
pub enum FieldValue {
    Null,
    Bool(bool),
    I32(i32),
    I64(i64),
    F64(f64),
    Str(String),
}

impl PartialEq for FieldValue {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for FieldValue {}

impl PartialOrd for FieldValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FieldValue {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use FieldValue::*;
        match (self, other) {
            (Null, Null) => Ordering::Equal,
            (Null, _) => Ordering::Less,
            (_, Null) => Ordering::Greater,
            (Bool(a), Bool(b)) => a.cmp(b),
            (Bool(_), _) => Ordering::Less,
            (_, Bool(_)) => Ordering::Greater,
            (I32(a), I32(b)) => a.cmp(b),
            (I64(a), I64(b)) => a.cmp(b),
            (I32(a), I64(b)) => (*a as i64).cmp(b),
            (I64(a), I32(b)) => a.cmp(&(*b as i64)),
            (I32(_), _) | (I64(_), _) => Ordering::Less,
            (_, I32(_)) | (_, I64(_)) => Ordering::Greater,
            (F64(a), F64(b)) => a.total_cmp(b),
            (F64(_), _) => Ordering::Less,
            (_, F64(_)) => Ordering::Greater,
            (Str(a), Str(b)) => a.cmp(b),
        }
    }
}

impl FieldValue {
    pub fn compare(&self, other: &FieldValue) -> Option<Ordering> {
        use FieldValue::*;
        match (self, other) {
            (I32(a), I32(b)) => a.partial_cmp(b),
            (I64(a), I64(b)) => a.partial_cmp(b),
            (I32(a), I64(b)) => (*a as i64).partial_cmp(b),
            (I64(a), I32(b)) => a.partial_cmp(&(*b as i64)),
            (F64(a), F64(b)) => a.partial_cmp(b),
            (Str(a), Str(b)) => a.partial_cmp(b),
            (Bool(a), Bool(b)) => a.partial_cmp(b),
            _ => None,
        }
    }
    pub fn equals(&self, other: &FieldValue) -> bool {
        self.compare(other) == Some(Ordering::Equal)
    }
}

impl std::hash::Hash for FieldValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        use FieldValue::*;
        match self {
            Null => 0u8.hash(state),
            Bool(v) => (1u8, v).hash(state),
            I32(v) => (2u8, *v as i64).hash(state),
            I64(v) => (2u8, *v).hash(state),
            F64(v) => (4u8, v.to_bits()).hash(state),
            Str(v) => (5u8, v).hash(state),
        }
    }
}

pub trait FieldExtractor {
    fn extract(&self, value: &[u8], schemas: &SchemaService, field: &str) -> FieldValue;
}

pub struct CompactExtractor;

pub struct PortableExtractor;

pub struct AutoExtractor;

impl FieldExtractor for AutoExtractor {
    fn extract(&self, value: &[u8], schemas: &SchemaService, field: &str) -> FieldValue {
        if value.len() < 8 {
            return FieldValue::Null;
        }
        let type_id = i32::from_be_bytes(value[4..8].try_into().unwrap());
        if type_id == -1 {
            PortableExtractor.extract(value, schemas, field)
        } else {
            CompactExtractor.extract(value, schemas, field)
        }
    }
}

pub const MAX_PORTABLE_FIELDS: usize = 65_536;

impl FieldExtractor for PortableExtractor {
    fn extract(&self, value: &[u8], _schemas: &SchemaService, field: &str) -> FieldValue {
        if value.len() < DATA_OFFSET + 20 {
            return FieldValue::Null;
        }
        let type_id = i32::from_be_bytes(value[4..8].try_into().unwrap());
        if type_id != -1 {
            return FieldValue::Null;
        }

        let payload = &value[DATA_OFFSET..];
        let field_count = match be_i32(payload, 16) {
            Some(v) if (0..=MAX_PORTABLE_FIELDS as i32).contains(&v) => v as usize,
            _ => return FieldValue::Null,
        };
        let Some(table_end) = field_count
            .checked_mul(4)
            .and_then(|n| 20usize.checked_add(n))
        else {
            return FieldValue::Null;
        };
        if table_end > payload.len() {
            return FieldValue::Null;
        }

        for i in 0..field_count {
            let offset_pos = 20 + i * 4;
            let pos = match be_i32(payload, offset_pos) {
                Some(v) if v >= 0 => v as usize,
                _ => continue,
            };
            let Some(name_start) = pos.checked_add(2) else {
                continue;
            };
            let Some(len_slice) = payload.get(pos..name_start) else {
                continue;
            };
            let len = u16::from_be_bytes(len_slice.try_into().unwrap()) as usize;
            let Some(type_id_pos) = name_start.checked_add(len) else {
                continue;
            };
            let Some(name_bytes) = payload.get(name_start..type_id_pos) else {
                continue;
            };
            let name = String::from_utf8_lossy(name_bytes);
            if name == field {
                let Some(&field_type_id) = payload.get(type_id_pos) else {
                    return FieldValue::Null;
                };
                let Some(val_start) = type_id_pos.checked_add(1) else {
                    return FieldValue::Null;
                };

                return match field_type_id {
                    1 => {
                        // BYTE
                        payload
                            .get(val_start)
                            .map_or(FieldValue::Null, |&b| FieldValue::I32(b as i32))
                    }
                    2 => {
                        // BOOLEAN
                        payload
                            .get(val_start)
                            .map_or(FieldValue::Null, |&b| FieldValue::Bool(b != 0))
                    }
                    3 => {
                        // CHAR
                        val_start
                            .checked_add(2)
                            .and_then(|end| payload.get(val_start..end))
                            .map_or(FieldValue::Null, |s| {
                                FieldValue::I32(u16::from_be_bytes(s.try_into().unwrap()) as i32)
                            })
                    }
                    4 => {
                        // SHORT
                        val_start
                            .checked_add(2)
                            .and_then(|end| payload.get(val_start..end))
                            .map_or(FieldValue::Null, |s| {
                                FieldValue::I32(i16::from_be_bytes(s.try_into().unwrap()) as i32)
                            })
                    }
                    5 => {
                        // INT
                        be_i32(payload, val_start).map_or(FieldValue::Null, FieldValue::I32)
                    }
                    6 => {
                        // LONG
                        be_i64(payload, val_start).map_or(FieldValue::Null, FieldValue::I64)
                    }
                    7 => {
                        // FLOAT
                        val_start
                            .checked_add(4)
                            .and_then(|end| payload.get(val_start..end))
                            .map_or(FieldValue::Null, |s| {
                                let f = f32::from_be_bytes(s.try_into().unwrap());
                                FieldValue::F64(f as f64)
                            })
                    }
                    8 => {
                        // DOUBLE
                        val_start
                            .checked_add(8)
                            .and_then(|end| payload.get(val_start..end))
                            .map_or(FieldValue::Null, |s| {
                                FieldValue::F64(f64::from_be_bytes(s.try_into().unwrap()))
                            })
                    }
                    9 => {
                        // UTF (String)
                        let Some(str_len) = be_i32(payload, val_start) else {
                            return FieldValue::Null;
                        };
                        if str_len < 0 {
                            FieldValue::Null
                        } else {
                            let Some(str_start) = val_start.checked_add(4) else {
                                return FieldValue::Null;
                            };
                            let Some(str_end) = str_start.checked_add(str_len as usize) else {
                                return FieldValue::Null;
                            };
                            match payload.get(str_start..str_end) {
                                Some(s) => FieldValue::Str(String::from_utf8_lossy(s).into_owned()),
                                None => FieldValue::Null,
                            }
                        }
                    }
                    _ => FieldValue::Null,
                };
            }
        }
        FieldValue::Null
    }
}

fn be_i32(b: &[u8], p: usize) -> Option<i32> {
    let end = p.checked_add(4)?;
    b.get(p..end)
        .map(|s| i32::from_be_bytes(s.try_into().unwrap()))
}
fn be_i64(b: &[u8], p: usize) -> Option<i64> {
    let end = p.checked_add(8)?;
    b.get(p..end)
        .map(|s| i64::from_be_bytes(s.try_into().unwrap()))
}

/// Read the var-size offset for `index` from the offset table; -1 == null.
fn var_offset(payload: &[u8], table: usize, index: i32, data_len: usize) -> i32 {
    if index < 0 {
        return -1;
    }
    let i = index as usize;
    if data_len < 255 {
        let Some(pos) = table.checked_add(i) else {
            return -1;
        };
        match payload.get(pos) {
            Some(&b) if b as i8 == -1 => -1,
            Some(&b) => b as i32,
            None => -1,
        }
    } else if data_len < 65535 {
        let Some(start) = i.checked_mul(2).and_then(|off| table.checked_add(off)) else {
            return -1;
        };
        let Some(end) = start.checked_add(2) else {
            return -1;
        };
        match payload.get(start..end) {
            Some(s) => {
                let v = i16::from_be_bytes(s.try_into().unwrap());
                if v == -1 {
                    -1
                } else {
                    (v as u16) as i32
                }
            }
            None => -1,
        }
    } else {
        let Some(pos) = i.checked_mul(4).and_then(|off| table.checked_add(off)) else {
            return -1;
        };
        be_i32(payload, pos).unwrap_or(-1)
    }
}

impl FieldExtractor for CompactExtractor {
    fn extract(&self, value: &[u8], schemas: &SchemaService, field: &str) -> FieldValue {
        if value.len() < DATA_OFFSET + 8 {
            return FieldValue::Null;
        }
        let payload = &value[DATA_OFFSET..];
        let schema_id = match be_i64(payload, 0) {
            Some(v) => v,
            None => return FieldValue::Null,
        };
        let Some(schema) = schemas.get(schema_id) else {
            return FieldValue::Null;
        };
        let Some(fd) = schema.field(field) else {
            return FieldValue::Null;
        };

        let (data_start, var_table, data_len): (usize, usize, usize) = if schema.var_field_count > 0
        {
            let dl = match be_i32(payload, 8) {
                Some(v) if v >= 0 => v as usize,
                _ => return FieldValue::Null,
            };
            let Some(var_table) = 12usize.checked_add(dl) else {
                return FieldValue::Null;
            };
            if var_table > payload.len() {
                return FieldValue::Null;
            }
            (12, var_table, dl)
        } else {
            (8, 0, 0)
        };

        let fd_off = match usize::try_from(fd.offset) {
            Ok(o) => o,
            Err(_) => {
                // Variable-size fields have offset == -1; fixed/boolean fields must have offset >= 0.
                if fd.kind != STRING {
                    return FieldValue::Null;
                }
                0
            }
        };
        let Some(off) = data_start.checked_add(fd_off) else {
            return FieldValue::Null;
        };
        match fd.kind {
            INT32 => be_i32(payload, off).map_or(FieldValue::Null, FieldValue::I32),
            INT64 => be_i64(payload, off).map_or(FieldValue::Null, FieldValue::I64),
            FLOAT64 => be_i64(payload, off).map_or(FieldValue::Null, |b| {
                FieldValue::F64(f64::from_bits(b as u64))
            }),
            BOOLEAN => {
                if !(0..8).contains(&fd.bit) {
                    return FieldValue::Null;
                }
                payload.get(off).map_or(FieldValue::Null, |&byte| {
                    FieldValue::Bool((byte >> fd.bit) & 1 == 1)
                })
            }
            STRING => {
                let o = var_offset(payload, var_table, fd.index, data_len);
                if o < 0 {
                    return FieldValue::Null;
                }
                let Some(pos) = data_start.checked_add(o as usize) else {
                    return FieldValue::Null;
                };
                let len = match be_i32(payload, pos) {
                    Some(v) if v >= 0 => v as usize,
                    _ => return FieldValue::Null,
                };
                let Some(str_start) = pos.checked_add(4) else {
                    return FieldValue::Null;
                };
                let Some(str_end) = str_start.checked_add(len) else {
                    return FieldValue::Null;
                };
                match payload.get(str_start..str_end) {
                    Some(s) => FieldValue::Str(String::from_utf8_lossy(s).into_owned()),
                    None => FieldValue::Null,
                }
            }
            _ => FieldValue::Null,
        }
    }
}

pub fn encode_scalar(v: &FieldValue) -> Vec<u8> {
    let mut payload = Vec::new();
    let type_id: i32 = match v {
        FieldValue::Null => 0,
        FieldValue::Bool(_) => -4,
        FieldValue::I32(_) => -7,
        FieldValue::I64(_) => -8,
        FieldValue::F64(_) => -10,
        FieldValue::Str(_) => -11,
    };
    match v {
        FieldValue::Null => {}
        FieldValue::Bool(b) => {
            payload.push(if *b { 1 } else { 0 });
        }
        FieldValue::I32(i) => {
            payload.extend_from_slice(&i.to_be_bytes());
        }
        FieldValue::I64(i) => {
            payload.extend_from_slice(&i.to_be_bytes());
        }
        FieldValue::F64(f) => {
            payload.extend_from_slice(&f.to_bits().to_be_bytes());
        }
        FieldValue::Str(s) => {
            payload.extend_from_slice(&(s.len() as i32).to_be_bytes());
            payload.extend_from_slice(s.as_bytes());
        }
    }
    let mut out = vec![0u8; 8];
    out[0..4].copy_from_slice(&0i32.to_be_bytes());
    out[4..8].copy_from_slice(&type_id.to_be_bytes());
    out.extend_from_slice(&payload);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{FieldDescriptor, Schema};

    /// The real Person{name:"alice", age:35} Compact payload captured from a
    /// stock client (after the 8-byte Data header).
    fn person_value() -> Vec<u8> {
        let payload = hex("eac7fcf34f8f1c720000000d0000002300000005616c69636504");
        let mut v = vec![0u8; DATA_OFFSET]; // partitionHash + type header (ignored)
        v.extend_from_slice(&payload);
        v
    }
    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn extracts_int_and_string_from_real_record() {
        let schemas = SchemaService::new();
        schemas.put(Schema::new(
            "person".into(),
            vec![
                FieldDescriptor::new("name".into(), STRING),
                FieldDescriptor::new("age".into(), INT32),
            ],
        ));
        let v = person_value();
        let ex = CompactExtractor;
        assert_eq!(ex.extract(&v, &schemas, "age"), FieldValue::I32(35));
        assert_eq!(
            ex.extract(&v, &schemas, "name"),
            FieldValue::Str("alice".into())
        );
        assert_eq!(ex.extract(&v, &schemas, "missing"), FieldValue::Null);
    }

    #[test]
    fn unknown_schema_is_null() {
        let schemas = SchemaService::new(); // empty
        assert_eq!(
            CompactExtractor.extract(&person_value(), &schemas, "age"),
            FieldValue::Null
        );
    }

    #[test]
    fn field_value_compare() {
        assert!(FieldValue::I32(35).compare(&FieldValue::I32(30)) == Some(Ordering::Greater));
        assert!(FieldValue::I32(35).compare(&FieldValue::I64(35)) == Some(Ordering::Equal));
        assert!(FieldValue::Str("a".into()).equals(&FieldValue::Str("a".into())));
        assert_eq!(
            FieldValue::I32(1).compare(&FieldValue::Str("x".into())),
            None
        );
    }

    #[test]
    fn extracts_from_portable_record() {
        let v = hex("00000000ffffffff0000000100000002000000030000003a00000002000000200000002a0000003a0003616765050000002300046e616d650900000005616c696365");
        let schemas = SchemaService::new();
        let ex = PortableExtractor;
        assert_eq!(ex.extract(&v, &schemas, "age"), FieldValue::I32(35));
        assert_eq!(
            ex.extract(&v, &schemas, "name"),
            FieldValue::Str("alice".into())
        );
        assert_eq!(ex.extract(&v, &schemas, "missing"), FieldValue::Null);

        let auto = AutoExtractor;
        assert_eq!(auto.extract(&v, &schemas, "age"), FieldValue::I32(35));
        assert_eq!(
            auto.extract(&v, &schemas, "name"),
            FieldValue::Str("alice".into())
        );
    }

    #[test]
    fn field_value_eq_ord_hash_are_canonical_for_nan_and_ints() {
        use std::collections::hash_map::DefaultHasher;
        use std::collections::{BTreeSet, HashSet};
        use std::hash::{Hash, Hasher};

        let hash_of = |v: &FieldValue| {
            let mut h = DefaultHasher::new();
            v.hash(&mut h);
            h.finish()
        };

        let nan1 = FieldValue::F64(f64::NAN);
        let nan2 = FieldValue::F64(f64::NAN);
        assert_eq!(nan1, nan2);
        assert_eq!(nan1.cmp(&nan2), Ordering::Equal);
        assert_eq!(hash_of(&nan1), hash_of(&nan2));

        let qnan_a = FieldValue::F64(f64::from_bits(0x7ff8_0000_0000_0001));
        let qnan_b = FieldValue::F64(f64::from_bits(0x7ff8_0000_0000_0002));
        let neg_nan = FieldValue::F64(-f64::NAN);
        let i32_5 = FieldValue::I32(5);
        let i64_5 = FieldValue::I64(5);
        assert_eq!(i32_5, i64_5);
        assert_eq!(i32_5.cmp(&i64_5), Ordering::Equal);
        assert_eq!(hash_of(&i32_5), hash_of(&i64_5));

        let mut vals = [
            FieldValue::Str("z".into()),
            FieldValue::F64(f64::NAN),
            qnan_a,
            qnan_b,
            neg_nan,
            FieldValue::I64(10),
            FieldValue::Null,
            FieldValue::F64(-0.0),
            FieldValue::F64(0.0),
            FieldValue::I32(-3),
            FieldValue::Bool(true),
        ];
        // Pairwise Eq/Ord/Hash consistency across all variants including NaN bit-patterns.
        for a in &vals {
            for b in &vals {
                assert_eq!(a == b, a.cmp(b) == Ordering::Equal);
                if a == b {
                    assert_eq!(hash_of(a), hash_of(b));
                }
            }
        }
        vals.sort();
        let btree: BTreeSet<_> = vals.iter().cloned().collect();
        let hset: HashSet<_> = vals.iter().cloned().collect();
        assert_eq!(btree.len(), hset.len());
    }

    #[test]
    fn compact_extractor_rejects_negative_and_overflow_lengths() {
        let schemas = SchemaService::new();
        let schema = Schema::new(
            "person".into(),
            vec![
                FieldDescriptor::new("name".into(), STRING),
                FieldDescriptor::new("age".into(), INT32),
            ],
        );
        let sid = schemas.put(schema);

        for bad_dl in [-1i32, i32::MIN, i32::MAX] {
            let mut blob = vec![0u8; DATA_OFFSET];
            blob[4..8].copy_from_slice(&(-55i32).to_be_bytes());
            blob.extend_from_slice(&sid.to_be_bytes());
            blob.extend_from_slice(&bad_dl.to_be_bytes());
            blob.extend_from_slice(&[0u8; 32]);
            assert_eq!(
                CompactExtractor.extract(&blob, &schemas, "name"),
                FieldValue::Null
            );
            assert_eq!(
                CompactExtractor.extract(&blob, &schemas, "age"),
                FieldValue::Null
            );
        }
    }

    #[test]
    fn portable_extractor_rejects_huge_or_negative_field_count() {
        let schemas = SchemaService::new();
        for bad_fc in [-1i32, i32::MIN, i32::MAX, (MAX_PORTABLE_FIELDS as i32) + 1] {
            let mut blob = vec![0u8; DATA_OFFSET + 20];
            blob[4..8].copy_from_slice(&(-1i32).to_be_bytes());
            // payload[16..20] = field_count
            blob[DATA_OFFSET + 16..DATA_OFFSET + 20].copy_from_slice(&bad_fc.to_be_bytes());
            assert_eq!(
                PortableExtractor.extract(&blob, &schemas, "age"),
                FieldValue::Null
            );
        }
    }
}
