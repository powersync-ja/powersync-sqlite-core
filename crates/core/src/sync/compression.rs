//! Server-provided dictionaries and decompression of persisted oplog data.
use super::line::DictionaryId;
use crate::{
    error::{PowerSyncError, Result},
    utils::database::Database,
};
use alloc::{collections::BTreeMap, rc::Rc, string::String, vec::Vec};
use powersync_sqlite_nostd::Destructor;
use zstd_safe::{DCtx, DDict, InBuffer, OutBuffer};

/// Scoped to a single sync connection. An id must be announced again after reconnecting.
#[derive(Default)]
pub struct ConnectionDictionaries(pub BTreeMap<DictionaryId, Vec<u8>>);

impl ConnectionDictionaries {
    pub fn validate(&self, id: DictionaryId) -> Result<()> {
        if !self.0.contains_key(&id) {
            return Err(PowerSyncError::argument_error(
                "Dictionary was not received on this connection",
            ));
        }
        Ok(())
    }

    pub fn persist(&self, db: Database, bucket: i64, id: DictionaryId) -> Result<i64> {
        self.validate(id)?;
        let contents = &self.0[&id];
        // Never cache local row ids: transactions may roll back, reusing ids for other dictionaries.
        let existing = db.prepare_v2(
            "SELECT id, contents FROM ps_dictionaries WHERE bucket_id = ? AND server_id = ?",
        )?;
        existing.bind_int64(1, bucket)?;
        existing.bind_blob(2, &id.0, Destructor::STATIC)?;
        if existing.step()? {
            if existing.column_blob(1)? != contents {
                return Err(PowerSyncError::argument_error(
                    "Dictionary id reused with different contents",
                ));
            }
            return Ok(existing.column_int64(0));
        }
        let insert = db.prepare_v2("INSERT INTO ps_dictionaries(bucket_id, server_id, ref_count, contents) VALUES (?, ?, 0, ?) RETURNING id")?;
        insert.bind_int64(1, bucket)?;
        insert.bind_blob(2, &id.0, Destructor::STATIC)?;
        insert.bind_blob(3, contents, Destructor::STATIC)?;
        if !insert.step()? {
            return Err(PowerSyncError::unknown_internal());
        }
        let result = insert.column_int64(0);
        insert.exec()?;
        Ok(result)
    }
}

pub fn load_dictionary(db: Database, id: i64) -> Result<Option<Rc<DDict<'static>>>> {
    let stmt = db.prepare_v2("SELECT contents FROM ps_dictionaries WHERE id = ?")?;
    stmt.bind_int64(1, id)?;
    if !stmt.step()? {
        return Ok(None);
    }
    Ok(DDict::try_create(stmt.column_blob(0)?).map(Rc::new))
}

/// Streaming decoding supports concatenated frames and frames without a declared content size.
/// Bound the decoder window and grow output in small increments instead of trusting frame sizes.
pub fn decompress(data: &[u8], dictionary: Option<&DDict<'_>>) -> Result<String> {
    let mut context = DCtx::create();
    context
        .set_parameter(zstd_safe::DParameter::WindowLogMax(27))
        .map_err(zstd_error)?;
    if let Some(dictionary) = dictionary {
        context.ref_ddict(dictionary).map_err(zstd_error)?;
    }
    let mut input = InBuffer { src: data, pos: 0 };
    let mut bytes = Vec::new();
    loop {
        let mut buffer = [0; 8192];
        let mut output = OutBuffer::around(&mut buffer[..]);
        let before = input.pos;
        let remaining = context
            .decompress_stream(&mut output, &mut input)
            .map_err(zstd_error)?;
        let written = output.pos();
        bytes
            .try_reserve(written)
            .map_err(|_| PowerSyncError::state_error("Oplog data too large"))?;
        bytes.extend_from_slice(&buffer[..written]);
        if remaining == 0 && input.pos == data.len() {
            break;
        }
        if before == input.pos && written == 0 {
            return Err(PowerSyncError::state_error(
                "Incomplete compressed oplog data",
            ));
        }
    }
    String::from_utf8(bytes)
        .map_err(|_| PowerSyncError::state_error("Invalid UTF-8 in compressed oplog data"))
}

pub fn cleanup(db: Database) -> Result<()> {
    db.exec_safe(c"DELETE FROM ps_dictionaries WHERE ref_count = 0")
}

fn zstd_error(code: usize) -> PowerSyncError {
    PowerSyncError::argument_error(alloc::format!(
        "Oplog zstd error: {}",
        zstd_safe::get_error_name(code)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    const PLAIN: &[u8] = include_bytes!("../../tests/fixtures/plain.zstd");
    const ROW: &[u8] = include_bytes!("../../tests/fixtures/row1.zstd");
    const DICTIONARY: &[u8] = include_bytes!("../../tests/fixtures/dictionary1.bin");

    #[test]
    fn decode_frames_with_and_without_dictionaries() {
        assert_eq!(
            decompress(PLAIN, None).unwrap(),
            r#"{"col":"no dictionary"}"#
        );
        let dictionary = DDict::create(DICTIONARY);
        assert_eq!(
            decompress(ROW, Some(&dictionary)).unwrap(),
            r#"{"col":"compressed 1 café 世界"}"#
        );
        assert!(decompress(ROW, None).is_err());
    }

    #[test]
    fn decode_unknown_sizes_and_concatenated_frames() {
        let unknown = include_bytes!("../../tests/fixtures/unknown-size.zstd");
        assert_eq!(
            decompress(unknown, None).unwrap(),
            r#"{"col":"no dictionary"}"#
        );
        assert_eq!(
            decompress(&[PLAIN, PLAIN].concat(), None).unwrap(),
            [r#"{"col":"no dictionary"}"#, r#"{"col":"no dictionary"}"#].concat()
        );
    }

    #[test]
    fn decode_protocol_feature_matrix() {
        extern crate std;

        let root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/zstd_features");
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/zstd_features/cases.json"
        ))
        .unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let frame = std::fs::read(root.join(case["file"].as_str().unwrap())).unwrap();
            let dictionary = case["dictionary"].as_u64().map(|number| {
                let contents =
                    std::fs::read(root.join(alloc::format!("../dictionary{number}.bin"))).unwrap();
                DDict::create(&contents)
            });
            let decoded = decompress(&frame, dictionary.as_ref());
            if case["valid"].as_bool().unwrap() {
                let expected =
                    std::fs::read_to_string(root.join(case["expected"].as_str().unwrap())).unwrap();
                assert_eq!(decoded.unwrap(), expected, "{name}");
            } else {
                assert!(decoded.is_err(), "{name} unexpectedly decoded successfully");
            }
        }
    }

    #[test]
    fn reject_empty_truncated_and_corrupt_frames() {
        assert!(decompress(&[], None).is_err());
        assert!(decompress(&PLAIN[..PLAIN.len() - 1], None).is_err());
        assert!(decompress(b"not zstd", None).is_err());
        let wrong = DDict::create(include_bytes!("../../tests/fixtures/dictionary2.bin"));
        // The protocol chooses the dictionary. The dictionaries deliberately share numeric ids.
        assert_ne!(
            decompress(ROW, Some(&wrong)).ok(),
            decompress(ROW, Some(&DDict::create(DICTIONARY))).ok()
        );
    }
}
