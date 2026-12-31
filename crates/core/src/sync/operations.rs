use alloc::format;
use alloc::string::String;
use num_traits::Zero;
use powersync_sqlite_nostd::{self as sqlite};

use crate::error::Result;

use super::Checksum;
use super::line::OplogData;
use super::{
    line::{DataLine, OpType},
    storage_adapter::{BucketInfo, StorageAdapter},
};

/// If known, `size` should be the size of the buffer from which data has been decoded in bytes.
pub fn insert_bucket_operations(
    adapter: &StorageAdapter,
    data: &mut DataLine,
    size: usize,
    dictionaries: &super::compression::ConnectionDictionaries,
) -> Result<()> {
    // Validate all references before changing bucket state, including unused chunk defaults.
    if let Some(id) = data.dict {
        dictionaries.validate(id)?;
    }
    for entry in &mut data.data {
        if entry.data.is_some() && (entry.c.is_some() || entry.dict.is_some()) {
            return Err(crate::error::PowerSyncError::argument_error(
                "Compressed and plaintext data are mutually exclusive",
            ));
        }
        if entry.dict.is_some() && entry.c.is_none() {
            return Err(crate::error::PowerSyncError::argument_error(
                "Dictionary without compressed data",
            ));
        }
        if let Some(id) = entry.dict {
            dictionaries.validate(id)?;
        }
        if entry.op == OpType::PUT {
            if let Some(row) = &mut entry.data {
                row.remove_id()?;
            }
        }
    }

    let db = adapter.db;
    let BucketInfo {
        id: bucket_id,
        last_applied_op,
    } = adapter.lookup_bucket(&*data.bucket)?;

    let mut persisted = alloc::collections::BTreeMap::new();
    let mut reference_changes = alloc::collections::BTreeMap::<i64, i64>::new();

    // This is an optimization for initial sync - we can avoid persisting individual REMOVE
    // operations when last_applied_op = 0.
    // We do still need to do the "supersede_statement" step for this case, since a REMOVE
    // operation can supersede another PUT operation we're syncing at the same time.
    let mut is_empty = last_applied_op == 0;

    // Statement to supersede (replace) operations with the same key.
    // language=SQLite
    let supersede_statement = db.prepare_v2(
        "\
DELETE FROM ps_oplog
    WHERE unlikely(ps_oplog.bucket = ?1)
    AND ps_oplog.key = ?2
RETURNING op_id, hash, dictionary_id",
    )?;
    supersede_statement.bind_int64(1, bucket_id)?;

    // language=SQLite
    let insert_statement = db.prepare_v2("\
INSERT INTO ps_oplog(bucket, op_id, key, row_type, row_id, data, hash, dictionary_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")?;
    insert_statement.bind_int64(1, bucket_id)?;

    let updated_row_statement = db.prepare_v2(
        "\
INSERT OR IGNORE INTO ps_updated_rows(row_type, row_id) VALUES(?1, ?2)",
    )?;

    let mut last_op: Option<i64> = None;
    let mut add_checksum = Checksum::zero();
    let mut op_checksum = Checksum::zero();
    let mut added_ops: i32 = 0;

    for line in &data.data {
        let op_id = line.op_id;
        let op = line.op;
        let object_type = line.object_type.as_ref();
        let object_id = line.object_id.as_ref();
        let checksum = line.checksum;
        let op_data = line.data.as_ref();

        last_op = Some(op_id);
        added_ops += 1;

        if op == OpType::PUT || op == OpType::REMOVE {
            let key: String;
            if let (Some(object_type), Some(object_id)) = (object_type, object_id) {
                let subkey = line.subkey.as_ref().map(|i| &**i).unwrap_or("null");
                key = format!("{}/{}/{}", &object_type, &object_id, subkey);
            } else {
                key = String::from("");
            }

            supersede_statement.bind_text(2, &key, sqlite::Destructor::STATIC)?;

            let mut superseded = false;

            while supersede_statement.step()? {
                if let Some(dictionary) = supersede_statement
                    .column_nullable(2, || Ok(supersede_statement.column_int64(2)))?
                {
                    *reference_changes.entry(dictionary).or_default() -= 1;
                }
                // Superseded (deleted) a previous operation, add the checksum
                let supersede_checksum = Checksum::from_i32(supersede_statement.column_int(1));
                add_checksum += supersede_checksum;
                op_checksum -= supersede_checksum;

                // Superseded an operation, only skip if the bucket was empty
                // Previously this checked "superseded_op <= last_applied_op".
                // However, that would not account for a case where a previous
                // PUT operation superseded the original PUT operation in this
                // same batch, in which case superseded_op is not accurate for this.
                if !is_empty {
                    superseded = true;
                }
            }
            supersede_statement.reset()?;

            if op == OpType::REMOVE {
                let should_skip_remove = !superseded;

                add_checksum += checksum;

                if !should_skip_remove {
                    if let (Some(object_type), Some(object_id)) = (object_type, object_id) {
                        updated_row_statement.bind_text(
                            1,
                            object_type,
                            sqlite::Destructor::STATIC,
                        )?;
                        updated_row_statement.bind_text(
                            2,
                            object_id,
                            sqlite::Destructor::STATIC,
                        )?;
                        updated_row_statement.exec()?;
                    }
                }

                continue;
            }

            insert_statement.bind_int64(2, op_id)?;
            if key != "" {
                insert_statement.bind_text(3, &key, sqlite::Destructor::STATIC)?;
            } else {
                insert_statement.bind_null(3)?;
            }

            if let (Some(object_type), Some(object_id)) = (object_type, object_id) {
                insert_statement.bind_text(4, object_type, sqlite::Destructor::STATIC)?;
                insert_statement.bind_text(5, object_id, sqlite::Destructor::STATIC)?;
            } else {
                insert_statement.bind_null(4)?;
                insert_statement.bind_null(5)?;
            }
            if let Some(compressed) = line.c {
                insert_statement.bind_blob(6, compressed, sqlite::Destructor::STATIC)?;
                if let Some(id) = line.dict.or(data.dict) {
                    let local = match persisted.entry(id) {
                        alloc::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                        alloc::collections::btree_map::Entry::Vacant(entry) => {
                            *entry.insert(dictionaries.persist(db, bucket_id, id)?)
                        }
                    };
                    insert_statement.bind_int64(8, local)?;
                    *reference_changes.entry(local).or_default() += 1;
                } else {
                    insert_statement.bind_null(8)?;
                }
            } else if let Some(OplogData::Json { data }) = op_data {
                insert_statement.bind_text(6, data, sqlite::Destructor::STATIC)?;
                insert_statement.bind_null(8)?;
            } else {
                insert_statement.bind_null(6)?;
                insert_statement.bind_null(8)?;
            }

            insert_statement.bind_int(7, checksum.bitcast_i32())?;
            insert_statement.exec()?;

            op_checksum += checksum;
        } else if op == OpType::MOVE {
            add_checksum += checksum;
        } else if op == OpType::CLEAR {
            // Any remaining PUT operations should get an implicit REMOVE
            // language=SQLite
            let clear_statement1 = db.prepare_v2(
                "INSERT OR IGNORE INTO ps_updated_rows(row_type, row_id)
SELECT row_type, row_id
FROM ps_oplog
WHERE bucket = ?1",
            )?;
            clear_statement1.bind_int64(1, bucket_id)?;
            clear_statement1.exec()?;

            // Account for all remaining references, including rows inserted earlier in this batch.
            let references = db.prepare_v2("SELECT dictionary_id, count(*) FROM ps_oplog WHERE bucket = ? AND dictionary_id IS NOT NULL GROUP BY dictionary_id")?;
            references.bind_int64(1, bucket_id)?;
            while references.step()? {
                *reference_changes
                    .entry(references.column_int64(0))
                    .or_default() -= references.column_int64(1);
            }
            let clear_statement2 = db.prepare_v2("DELETE FROM ps_oplog WHERE bucket = ?1")?;
            clear_statement2.bind_int64(1, bucket_id)?;
            clear_statement2.exec()?;

            // And we need to re-apply all of those.
            // We also replace the checksum with the checksum of the CLEAR op.
            // language=SQLite
            let clear_statement2 = db.prepare_v2(
                "UPDATE ps_buckets SET last_applied_op = 0, add_checksum = ?1, op_checksum = 0 WHERE id = ?2",
            )?;
            clear_statement2.bind_int64(2, bucket_id)?;
            clear_statement2.bind_int(1, checksum.bitcast_i32())?;
            clear_statement2.exec()?;

            add_checksum = Checksum::zero();
            is_empty = true;
            op_checksum = Checksum::zero();
        }
    }

    if let Some(last_op) = &last_op {
        // language=SQLite
        let statement = db.prepare_v2(
            "UPDATE ps_buckets
                SET last_op = ?2,
                    add_checksum = (add_checksum + ?3) & 0xffffffff,
                    op_checksum = (op_checksum + ?4) & 0xffffffff,
                    count_since_last = count_since_last + ?5,
                    downloaded_size = downloaded_size + ?6
            WHERE id = ?1",
        )?;
        statement.bind_int64(1, bucket_id)?;
        statement.bind_int64(2, *last_op)?;
        statement.bind_int(3, add_checksum.bitcast_i32())?;
        statement.bind_int(4, op_checksum.bitcast_i32())?;
        statement.bind_int(5, added_ops)?;
        statement.bind_int64(6, size as i64)?;

        statement.exec()?;
    }

    // Apply net changes once per dictionary per chunk, rather than scanning the entire oplog.
    let update_reference =
        db.prepare_v2("UPDATE ps_dictionaries SET ref_count = ref_count + ? WHERE id = ?")?;
    for (dictionary, change) in reference_changes {
        if change != 0 {
            update_reference.bind_int64(1, change)?;
            update_reference.bind_int64(2, dictionary)?;
            update_reference.exec()?;
        }
    }
    Ok(())
}
