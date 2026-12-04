//! Local-only oplog compression. The sync protocol still carries ordinary JSON.
use alloc::{collections::BTreeMap, rc::Rc, string::String, vec, vec::Vec};
use core::cell::RefCell;

use powersync_sqlite_nostd::Destructor;
use zstd_safe::{CCtx, CDict, DCtx, DDict};

use crate::{
    error::{PowerSyncError, Result},
    utils::database::Database,
};

use super::line::{DataLine, OpType, OplogData};

const MAX_DICTIONARY_SIZE: usize = 8 * 1024;
const MIN_DICTIONARY_SIZE: usize = 256;
const MIN_SAMPLES: usize = 8;
// Keep the dictionary small relative to its training set.
const TRAINING_RATIO: usize = 16;
const COMPRESSION_LEVEL: i32 = 6;

pub struct Dictionary {
    pub id: i64,
    compression: CDict<'static>,
    decompression: DDict<'static>,
}

/// Cache prepared dictionaries by contents, so rollback (and reuse of a dictionary row id) cannot
/// leave a stale dictionary in the connection cache. No eviction is needed for this POC.
#[derive(Default)]
pub struct DictionaryCache(RefCell<BTreeMap<Vec<u8>, Rc<Dictionary>>>);

impl DictionaryCache {
    fn prepare(&self, id: i64, bytes: &[u8]) -> Rc<Dictionary> {
        let mut cache = self.0.borrow_mut();
        if let Some(dict) = cache.get(bytes) {
            // A rolled-back dictionary can be recreated with the same bytes but another row id.
            if dict.id == id {
                return dict.clone();
            }
        }
        let dictionary = Rc::new(Dictionary {
            id,
            compression: CDict::create(bytes, COMPRESSION_LEVEL),
            decompression: DDict::create(bytes),
        });
        cache.insert(bytes.to_vec(), dictionary.clone());
        dictionary
    }

    pub fn load(&self, db: Database, id: i64) -> Result<Rc<Dictionary>> {
        let stmt = db.prepare_v2("SELECT data FROM ps_oplog_dictionaries WHERE id = ?")?;
        stmt.bind_int64(1, id)?;
        if !stmt.step()? {
            return Err(PowerSyncError::state_error("Missing oplog dictionary"));
        }
        Ok(self.prepare(id, stmt.column_blob(0)?))
    }

    /// Reuse a persisted bucket dictionary, or train on PUT data from this chunk only. Small
    /// chunks (and samples rejected by zstd's trainer) stay as uncompressed JSON until a later chunk.
    pub fn for_chunk(&self, db: Database, chunk: &DataLine<'_>) -> Result<Option<Rc<Dictionary>>> {
        let existing = db.prepare_v2(
            "SELECT id, data FROM ps_oplog_dictionaries WHERE bucket = ? ORDER BY id DESC LIMIT 1",
        )?;
        existing.bind_text(1, &chunk.bucket, Destructor::STATIC)?;
        if existing.step()? {
            return Ok(Some(
                self.prepare(existing.column_int64(0), existing.column_blob(1)?),
            ));
        }

        let samples: Vec<&[u8]> = chunk
            .data
            .iter()
            .filter_map(|op| {
                if op.op != OpType::PUT {
                    return None;
                }
                match &op.data {
                    Some(OplogData::Json { data }) if !data.is_empty() => Some(data.as_bytes()),
                    _ => None,
                }
            })
            .collect();
        let total: usize = samples.iter().map(|s| s.len()).sum();
        if samples.len() < MIN_SAMPLES || total < MIN_DICTIONARY_SIZE * TRAINING_RATIO {
            return Ok(None);
        }
        let sizes: Vec<usize> = samples.iter().map(|s| s.len()).collect();
        let samples = samples.concat();
        let mut bytes = vec![0; (total / TRAINING_RATIO).min(MAX_DICTIONARY_SIZE)];
        let Ok(size) = zstd_safe::train_from_buffer(&mut bytes[..], &samples, &sizes) else {
            return Ok(None);
        };
        bytes.truncate(size);

        let insert = db.prepare_v2(
            "INSERT INTO ps_oplog_dictionaries(bucket, data) VALUES (?, ?) RETURNING id",
        )?;
        insert.bind_text(1, &chunk.bucket, Destructor::STATIC)?;
        insert.bind_blob(2, &bytes, Destructor::STATIC)?;
        if !insert.step()? {
            return Err(PowerSyncError::unknown_internal());
        }
        let id = insert.column_int64(0);
        insert.exec()?;
        Ok(Some(self.prepare(id, &bytes)))
    }
}

impl Dictionary {
    pub fn compress(&self, context: &mut CCtx<'_>, data: &str) -> Result<Vec<u8>> {
        let mut bytes = vec![0; zstd_safe::compress_bound(data.len())];
        let size = context
            .compress_using_cdict(&mut bytes[..], data.as_bytes(), &self.compression)
            .map_err(zstd_error)?;
        bytes.truncate(size);
        Ok(bytes)
    }

    pub fn decompress(&self, context: &mut DCtx<'_>, data: &[u8]) -> Result<String> {
        let size = zstd_safe::get_frame_content_size(data)
            .ok()
            .flatten()
            .and_then(|s| usize::try_from(s).ok())
            .ok_or_else(|| PowerSyncError::state_error("Invalid compressed oplog frame size"))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|_| PowerSyncError::state_error("Oplog data too large"))?;
        bytes.resize(size, 0);
        let actual = context
            .decompress_using_ddict(&mut bytes[..], data, &self.decompression)
            .map_err(zstd_error)?;
        bytes.truncate(actual);
        String::from_utf8(bytes)
            .map_err(|_| PowerSyncError::state_error("Invalid UTF-8 in compressed oplog data"))
    }
}

fn zstd_error(code: usize) -> PowerSyncError {
    PowerSyncError::argument_error(alloc::format!(
        "Oplog zstd error: {}",
        zstd_safe::get_error_name(code)
    ))
}
