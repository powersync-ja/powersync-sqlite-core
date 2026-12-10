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
    fn decode_frame_without_dictionary() {
        assert_eq!(
            decompress(PLAIN, None).unwrap(),
            r#"{"col":"no dictionary"}"#
        );
    }

    #[test]
    fn decode_frame_without_content_size() {
        let unknown = include_bytes!("../../tests/fixtures/unknown-size.zstd");
        assert_eq!(
            decompress(unknown, None).unwrap(),
            r#"{"col":"no dictionary"}"#
        );
    }

    #[test]
    fn decode_all_frames_before_converting_to_utf8() {
        // The frames split a UTF-8 character: decoding each frame as a String would fail.
        let frames = include_bytes!("../../tests/fixtures/concatenated.zstd");
        assert_eq!(
            decompress(frames, None).unwrap(),
            r#"{"col":"compressed 1 café 世界"}"#
        );
    }

    #[test]
    fn drain_output_across_multiple_buffer_fills() {
        let frame = include_bytes!("../../tests/fixtures/large.zstd");
        let expected = include_str!("../../tests/fixtures/large.json");
        assert!(expected.len() > 8192);
        assert_eq!(decompress(frame, None).unwrap(), expected);
    }

    #[test]
    fn use_the_supplied_dictionary() {
        let dictionary = DDict::create(DICTIONARY);
        assert_eq!(
            decompress(ROW, Some(&dictionary)).unwrap(),
            r#"{"col":"compressed 1 café 世界"}"#
        );
        assert!(decompress(ROW, None).is_err());
        let wrong = DDict::create(include_bytes!("../../tests/fixtures/dictionary2.bin"));
        // The protocol chooses the dictionary. The dictionaries deliberately share numeric ids.
        assert_ne!(
            decompress(ROW, Some(&wrong)).ok(),
            decompress(ROW, Some(&dictionary)).ok()
        );
    }

    #[test]
    fn reject_incomplete_and_corrupt_input_without_returning_partial_output() {
        assert!(decompress(&[], None).is_err());
        assert!(decompress(&PLAIN[..PLAIN.len() - 1], None).is_err());
        assert!(decompress(b"not zstd", None).is_err());
        // The first frame is complete and valid; it must not hide an incomplete second frame.
        let frames = [PLAIN, &PLAIN[..PLAIN.len() - 1]].concat();
        assert!(decompress(&frames, None).is_err());
    }

    #[test]
    fn reject_invalid_utf8() {
        let frame = include_bytes!("../../tests/fixtures/invalid-utf8.zstd");
        assert!(decompress(frame, None).is_err());
    }
}
