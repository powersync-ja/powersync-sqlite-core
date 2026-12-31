extern crate alloc;

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use powersync_sqlite_nostd::{self as sqlite, Destructor};
use serde::Serialize;
use serde_json::json;
use sqlite::ResultCode;

use crate::error::{PowerSyncError, Result};
use crate::fix_data::apply_v035_fix;
use crate::schema::inspection::{ExistingTable, ExistingView};
use crate::sync::BucketPriority;
use crate::utils::database::Database;
use crate::utils::verify_in_transaction;

pub const LATEST_VERSION: i32 = 15;

pub fn initialize_database(db: Database) -> Result<()> {
    verify_in_transaction(db)?;
    powersync_migrate(db, LATEST_VERSION)
}

pub fn powersync_migrate(local_db: Database, target_version: i32) -> Result<()> {
    // language=SQLite
    local_db.exec_safe(
        c"\
CREATE TABLE IF NOT EXISTS ps_migration(id INTEGER PRIMARY KEY, down_migrations TEXT)",
    )?;

    // language=SQLite
    let current_version_stmt =
        local_db.prepare_v2("SELECT ifnull(max(id), 0) as version FROM ps_migration")?;
    if !current_version_stmt.step()? {
        return Err(PowerSyncError::unknown_internal());
    }

    let mut current_version = current_version_stmt.column_int(0);

    while current_version > target_version {
        // Run down migrations.
        // This is rare, we don't worry about optimizing this.

        current_version_stmt.reset()?;

        let down_migrations_stmt = local_db.prepare_v2("select e.value ->> 'sql' as sql from (select id, down_migrations from ps_migration where id > ?1 order by id desc limit 1) m, json_each(m.down_migrations) e")?;
        down_migrations_stmt.bind_int(1, target_version)?;

        let mut down_sql: Vec<String> = alloc::vec![];

        while down_migrations_stmt.step()? {
            let sql = down_migrations_stmt.column_text(0)?;
            down_sql.push(sql.to_string());
        }

        for sql in down_sql {
            local_db
                .exec_safe_str(&sql)
                .map_err(|e| e.context(format!("Down migration failed from {current_version}")))?;
        }

        // Refresh the version
        current_version_stmt.reset()?;
        if !current_version_stmt.step()? {
            return Err(current_version_stmt
                .map_error(ResultCode::DONE)
                .context("Down migration failed - could not get version".to_string()));
        }
        let new_version = current_version_stmt.column_int(0);
        if new_version >= current_version {
            // Database down from version $currentVersion to $version failed - version not updated after down migration
            return Err(PowerSyncError::down_migration_did_not_update_version(
                current_version,
            ));
        }
        current_version = new_version;
    }
    current_version_stmt.reset()?;

    if current_version < 1 {
        // language=SQLite
        local_db.exec_safe(
            c"
CREATE TABLE ps_oplog(
bucket TEXT NOT NULL,
op_id INTEGER NOT NULL,
op INTEGER NOT NULL,
row_type TEXT,
row_id TEXT,
key TEXT,
data TEXT,
hash INTEGER NOT NULL,
superseded INTEGER NOT NULL);

CREATE INDEX ps_oplog_by_row ON ps_oplog (row_type, row_id) WHERE superseded = 0;
CREATE INDEX ps_oplog_by_opid ON ps_oplog (bucket, op_id);
CREATE INDEX ps_oplog_by_key ON ps_oplog (bucket, key) WHERE superseded = 0;

CREATE TABLE ps_buckets(
name TEXT PRIMARY KEY,
last_applied_op INTEGER NOT NULL DEFAULT 0,
last_op INTEGER NOT NULL DEFAULT 0,
target_op INTEGER NOT NULL DEFAULT 0,
add_checksum INTEGER NOT NULL DEFAULT 0,
pending_delete INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE ps_untyped(type TEXT NOT NULL, id TEXT NOT NULL, data TEXT, PRIMARY KEY (type, id));

CREATE TABLE ps_crud (id INTEGER PRIMARY KEY AUTOINCREMENT, data TEXT);

INSERT INTO ps_migration(id, down_migrations) VALUES(1, NULL);
",
        )?;
    }

    if current_version < 2 && target_version >= 2 {
        // language=SQLite
        local_db.exec_safe(c"\
CREATE TABLE ps_tx(id INTEGER PRIMARY KEY NOT NULL, current_tx INTEGER, next_tx INTEGER);
INSERT INTO ps_tx(id, current_tx, next_tx) VALUES(1, NULL, 1);

ALTER TABLE ps_crud ADD COLUMN tx_id INTEGER;

INSERT INTO ps_migration(id, down_migrations) VALUES(2, json_array(json_object('sql', 'DELETE FROM ps_migration WHERE id >= 2', 'params', json_array()), json_object('sql', 'DROP TABLE ps_tx', 'params', json_array()), json_object('sql', 'ALTER TABLE ps_crud DROP COLUMN tx_id', 'params', json_array())));
")?;
    }

    if current_version < 3 && target_version >= 3 {
        // language=SQLite
        local_db.exec_safe(c"\
CREATE TABLE ps_kv(key TEXT PRIMARY KEY NOT NULL, value BLOB);
INSERT INTO ps_kv(key, value) values('client_id', uuid());

INSERT INTO ps_migration(id, down_migrations) VALUES(3, json_array(json_object('sql', 'DELETE FROM ps_migration WHERE id >= 3'), json_object('sql', 'DROP TABLE ps_kv')));
  ")?;
    }

    if current_version < 4 && target_version >= 4 {
        // language=SQLite
        local_db.exec_safe(c"\
ALTER TABLE ps_buckets ADD COLUMN op_checksum INTEGER NOT NULL DEFAULT 0;
ALTER TABLE ps_buckets ADD COLUMN remove_operations INTEGER NOT NULL DEFAULT 0;

UPDATE ps_buckets SET op_checksum = (
SELECT IFNULL(SUM(ps_oplog.hash), 0) & 0xffffffff FROM ps_oplog WHERE ps_oplog.bucket = ps_buckets.name
);

INSERT INTO ps_migration(id, down_migrations)
VALUES(4,
  json_array(
    json_object('sql', 'DELETE FROM ps_migration WHERE id >= 4'),
    json_object('sql', 'ALTER TABLE ps_buckets DROP COLUMN op_checksum'),
    json_object('sql', 'ALTER TABLE ps_buckets DROP COLUMN remove_operations')
  ));
  ")?;
    }

    if current_version < 5 && target_version >= 5 {
        // Start by dropping all triggers on views (but not views tables).
        // This is because the triggers are restructured in this version, and
        // need to be re-created from scratch. Not dropping them can make it
        // refer to tables or columns not existing anymore, which can case
        // issues later on.
        //
        // Similarly, dropping the views themselves can cause issues with
        // user-defined triggers that refer to them.
        //
        // The same applies for the down migration, except there we do drop
        // the views, since we cannot use the `powersync_views` view.
        // Down migrations are less common, so we're okay about that breaking
        // in some cases.

        let tables = ExistingTable::list(local_db)?;
        for mut view in ExistingView::list(local_db, &tables)? {
            view.delete_trigger_sql = String::default();
            view.update_trigger_sql = String::default();
            view.insert_trigger_sql = String::default();

            // This drops everything, but immediately re-creates the CREATE VIEW statement.
            view.create(local_db)?;
        }

        // language=SQLite
        local_db
          .exec_safe(
              c"\
ALTER TABLE ps_buckets RENAME TO ps_buckets_old;
ALTER TABLE ps_oplog RENAME TO ps_oplog_old;

CREATE TABLE ps_buckets(
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  last_applied_op INTEGER NOT NULL DEFAULT 0,
  last_op INTEGER NOT NULL DEFAULT 0,
  target_op INTEGER NOT NULL DEFAULT 0,
  add_checksum INTEGER NOT NULL DEFAULT 0,
  op_checksum INTEGER NOT NULL DEFAULT 0,
  pending_delete INTEGER NOT NULL DEFAULT 0
) STRICT;

CREATE UNIQUE INDEX ps_buckets_name ON ps_buckets (name);

CREATE TABLE ps_oplog(
  bucket INTEGER NOT NULL,
  op_id INTEGER NOT NULL,
  row_type TEXT,
  row_id TEXT,
  key TEXT,
  data TEXT,
  hash INTEGER NOT NULL) STRICT;

CREATE INDEX ps_oplog_row ON ps_oplog (row_type, row_id);
CREATE INDEX ps_oplog_opid ON ps_oplog (bucket, op_id);
CREATE INDEX ps_oplog_key ON ps_oplog (bucket, key);

CREATE TABLE ps_updated_rows(
  row_type TEXT,
  row_id TEXT,
  PRIMARY KEY(row_type, row_id)) STRICT, WITHOUT ROWID;

INSERT INTO ps_buckets(name, last_applied_op, last_op, target_op, add_checksum, op_checksum, pending_delete)
SELECT name, last_applied_op, last_op, target_op, add_checksum, op_checksum, pending_delete FROM ps_buckets_old;

DROP TABLE ps_buckets_old;

INSERT INTO ps_oplog(bucket, op_id, row_type, row_id, key, data, hash)
SELECT ps_buckets.id, oplog.op_id, oplog.row_type, oplog.row_id, oplog.key, oplog.data, oplog.hash
  FROM ps_oplog_old oplog
  JOIN ps_buckets
    ON ps_buckets.name = oplog.bucket
    WHERE oplog.superseded = 0 AND oplog.op = 3
    ORDER BY oplog.bucket, oplog.op_id;

INSERT OR IGNORE INTO ps_updated_rows(row_type, row_id)
SELECT row_type, row_id
 FROM ps_oplog_old oplog
 WHERE oplog.op != 3;

UPDATE ps_buckets SET add_checksum = 0xffffffff & (add_checksum + (
SELECT IFNULL(SUM(oplog.hash), 0)
  FROM ps_oplog_old oplog
  WHERE oplog.bucket = ps_buckets.name
    AND (oplog.superseded = 1 OR oplog.op != 3)
));

UPDATE ps_buckets SET op_checksum = 0xffffffff & (op_checksum - (
  SELECT IFNULL(SUM(oplog.hash), 0)
    FROM ps_oplog_old oplog
    WHERE oplog.bucket = ps_buckets.name
      AND (oplog.superseded = 1 OR oplog.op != 3)
));

DROP TABLE ps_oplog_old;

INSERT INTO ps_migration(id, down_migrations)
VALUES(5,
  json_array(
    -- Drop existing views and triggers if any
    json_object('sql', 'SELECT powersync_drop_view(view.name)\n  FROM sqlite_master view\n  WHERE view.type = ''view''\n    AND view.sql GLOB  ''*-- powersync-auto-generated'''),

    json_object('sql', 'ALTER TABLE ps_buckets RENAME TO ps_buckets_5'),
    json_object('sql', 'ALTER TABLE ps_oplog RENAME TO ps_oplog_5'),
    json_object('sql', 'CREATE TABLE ps_buckets(\n  name TEXT PRIMARY KEY,\n  last_applied_op INTEGER NOT NULL DEFAULT 0,\n  last_op INTEGER NOT NULL DEFAULT 0,\n  target_op INTEGER NOT NULL DEFAULT 0,\n  add_checksum INTEGER NOT NULL DEFAULT 0,\n  pending_delete INTEGER NOT NULL DEFAULT 0\n, op_checksum INTEGER NOT NULL DEFAULT 0, remove_operations INTEGER NOT NULL DEFAULT 0)'),
    json_object('sql', 'INSERT INTO ps_buckets(name, last_applied_op, last_op, target_op, add_checksum, op_checksum, pending_delete)\n    SELECT name, last_applied_op, last_op, target_op, add_checksum, op_checksum, pending_delete FROM ps_buckets_5'),
    json_object('sql', 'CREATE TABLE ps_oplog(\n  bucket TEXT NOT NULL,\n  op_id INTEGER NOT NULL,\n  op INTEGER NOT NULL,\n  row_type TEXT,\n  row_id TEXT,\n  key TEXT,\n  data TEXT,\n  hash INTEGER NOT NULL,\n  superseded INTEGER NOT NULL)'),
    json_object('sql', 'CREATE INDEX ps_oplog_by_row ON ps_oplog (row_type, row_id) WHERE superseded = 0'),
    json_object('sql', 'CREATE INDEX ps_oplog_by_opid ON ps_oplog (bucket, op_id)'),
    json_object('sql', 'CREATE INDEX ps_oplog_by_key ON ps_oplog (bucket, key) WHERE superseded = 0'),
    json_object('sql', 'INSERT INTO ps_oplog(bucket, op_id, op, row_type, row_id, key, data, hash, superseded)\n    SELECT ps_buckets_5.name, oplog.op_id, 3, oplog.row_type, oplog.row_id, oplog.key, oplog.data, oplog.hash, 0\n    FROM ps_oplog_5 oplog\n    JOIN ps_buckets_5\n        ON ps_buckets_5.id = oplog.bucket'),
    json_object('sql', 'DROP TABLE ps_oplog_5'),
    json_object('sql', 'DROP TABLE ps_buckets_5'),
    json_object('sql', 'INSERT INTO ps_oplog(bucket, op_id, op, row_type, row_id, hash, superseded)\n    SELECT ''$local'', 1, 4, r.row_type, r.row_id, 0, 0\n    FROM ps_updated_rows r'),
    json_object('sql', 'INSERT OR REPLACE INTO ps_buckets(name, pending_delete, last_op, target_op) VALUES(''$local'', 1, 0, 9223372036854775807)'),
    json_object('sql', 'DROP TABLE ps_updated_rows'),

    json_object('sql', 'DELETE FROM ps_migration WHERE id >= 5')
  ));
  ",
          )?;
    }

    if current_version < 6 && target_version >= 6 {
        if current_version != 0 {
            // Remove dangling rows, but skip if the database is created from scratch.
            apply_v035_fix(local_db)?;
        }

        local_db.exec_safe(
            c"\
INSERT INTO ps_migration(id, down_migrations)
VALUES(6,
json_array(
  json_object('sql', 'DELETE FROM ps_migration WHERE id >= 6')
));
",
        )?;
    }

    if current_version < 7 && target_version >= 7 {
        const SENTINEL_PRIORITY: i32 = BucketPriority::SENTINEL.number;
        let stmt = format!("\
CREATE TABLE ps_sync_state (
  priority INTEGER NOT NULL,
  last_synced_at TEXT NOT NULL
) STRICT;
INSERT OR IGNORE INTO ps_sync_state (priority, last_synced_at)
  SELECT {}, value from ps_kv where key = 'last_synced_at';

INSERT INTO ps_migration(id, down_migrations)
VALUES(7,
json_array(
json_object('sql', 'INSERT OR REPLACE INTO ps_kv(key, value) SELECT ''last_synced_at'', last_synced_at FROM ps_sync_state WHERE priority = {}'),
json_object('sql', 'DROP TABLE ps_sync_state'),
json_object('sql', 'DELETE FROM ps_migration WHERE id >= 7')
));
", SENTINEL_PRIORITY, SENTINEL_PRIORITY);

        local_db.exec_safe_str(&stmt)?;
    }

    if current_version < 8 && target_version >= 8 {
        let stmt = c"\
ALTER TABLE ps_sync_state RENAME TO ps_sync_state_old;
CREATE TABLE ps_sync_state (
  priority INTEGER NOT NULL PRIMARY KEY,
  last_synced_at TEXT NOT NULL
) STRICT;
INSERT INTO ps_sync_state (priority, last_synced_at)
  SELECT priority, MAX(last_synced_at) FROM ps_sync_state_old GROUP BY priority;
DROP TABLE ps_sync_state_old;
INSERT INTO ps_migration(id, down_migrations) VALUES(8, json_array(
json_object('sql', 'ALTER TABLE ps_sync_state RENAME TO ps_sync_state_new'),
json_object('sql', 'CREATE TABLE ps_sync_state (\n  priority INTEGER NOT NULL,\n  last_synced_at TEXT NOT NULL\n) STRICT'),
json_object('sql', 'INSERT INTO ps_sync_state SELECT * FROM ps_sync_state_new'),
json_object('sql', 'DROP TABLE ps_sync_state_new'),
json_object('sql', 'DELETE FROM ps_migration WHERE id >= 8')
));
";
        local_db.exec_safe(&stmt)?;
    }

    if current_version < 9 && target_version >= 9 {
        let stmt = c"\
ALTER TABLE ps_buckets ADD COLUMN count_at_last INTEGER NOT NULL DEFAULT 0;
ALTER TABLE ps_buckets ADD COLUMN count_since_last INTEGER NOT NULL DEFAULT 0;
INSERT INTO ps_migration(id, down_migrations) VALUES(9, json_array(
json_object('sql', 'ALTER TABLE ps_buckets DROP COLUMN count_at_last'),
json_object('sql', 'ALTER TABLE ps_buckets DROP COLUMN count_since_last'),
json_object('sql', 'DELETE FROM ps_migration WHERE id >= 9')
));
";

        local_db.exec_safe(stmt)?;
    }

    if current_version < 10 && target_version >= 10 {
        // We want to re-create views and triggers because their definition at version 10 and above
        // might reference vtabs that don't exist on older versions. These views will be re-created
        // by applying the PowerSync user schema after these internal migrations finish.
        local_db
            .exec_safe(
                c"\
INSERT INTO ps_migration(id, down_migrations) VALUES (10, json_array(
  json_object('sql', 'SELECT powersync_drop_view(view.name)\n  FROM sqlite_master view\n  WHERE view.type = ''view''\n    AND view.sql GLOB  ''*-- powersync-auto-generated'''),
  json_object('sql', 'DELETE FROM ps_migration WHERE id >= 10')
));
        ",
            )?;
    }

    if current_version < 11 && target_version >= 11 {
        let stmt = c"\
CREATE TABLE ps_stream_subscriptions (
  id INTEGER NOT NULL PRIMARY KEY,
  stream_name TEXT NOT NULL,
  active INTEGER NOT NULL DEFAULT FALSE,
  is_default INTEGER NOT NULL DEFAULT FALSE,
  local_priority INTEGER,
  local_params TEXT NOT NULL DEFAULT 'null',
  ttl INTEGER,
  expires_at INTEGER,
  last_synced_at INTEGER,
  UNIQUE (stream_name, local_params)
) STRICT;

INSERT INTO ps_migration(id, down_migrations) VALUES(11, json_array(
json_object('sql', 'DROP TABLE ps_stream_subscriptions'),
json_object('sql', 'DELETE FROM ps_migration WHERE id >= 11')
));
";
        local_db.exec_safe(stmt)?;
    }

    if current_version < 12 && target_version >= 12 {
        let stmt = c"\
ALTER TABLE ps_buckets ADD COLUMN downloaded_size INTEGER NOT NULL DEFAULT 0;
INSERT INTO ps_migration(id, down_migrations) VALUES(12, json_array(
json_object('sql', 'ALTER TABLE ps_buckets DROP COLUMN downloaded_size'),
json_object('sql', 'DELETE FROM ps_migration WHERE id >= 12')
));
";
        local_db.exec_safe(stmt)?;
    }

    if current_version < 13 && target_version >= 13 {
        let up = c"\
UPDATE ps_stream_subscriptions SET expires_at = expires_at * 1000000, last_synced_at = last_synced_at * 1000000;
ALTER TABLE ps_sync_state RENAME TO ps_sync_state_old;
CREATE TABLE ps_sync_state (
  priority INTEGER NOT NULL PRIMARY KEY,
  last_synced_at INTEGER NOT NULL
) STRICT;
INSERT INTO ps_sync_state (priority, last_synced_at)
  SELECT priority, unixepoch(last_synced_at) * 1000000 FROM ps_sync_state_old;
DROP TABLE ps_sync_state_old;
";
        local_db.exec_safe(up)?;

        const DOWN_STATEMENTS: &[&str] = &[
            "UPDATE ps_stream_subscriptions SET expires_at = expires_at / 1000000, last_synced_at = last_synced_at / 1000000",
            "ALTER TABLE ps_sync_state RENAME TO ps_sync_state_new",
            "CREATE TABLE ps_sync_state (
  priority INTEGER NOT NULL PRIMARY KEY,
  last_synced_at TEXT NOT NULL
) STRICT;",
            "INSERT INTO ps_sync_state (priority, last_synced_at) SELECT priority, datetime(last_synced_at / 1000000, 'unixepoch') FROM ps_sync_state_new",
            "DROP TABLE ps_sync_state_new",
            "DELETE FROM ps_migration WHERE id >= 13",
        ];
        let down = serialize_down_statements(DOWN_STATEMENTS)?;
        let track_migration =
            local_db.prepare_v2("INSERT INTO ps_migration(id, down_migrations) VALUES (?, ?)")?;
        track_migration.bind_int(1, 13)?;
        track_migration.bind_text(2, &down, Destructor::STATIC)?;
        track_migration.exec()?;
    }

    if current_version < 14 && target_version >= 14 {
        // Move the legacy `$local` checkpoint bookkeeping into ps_kv.
        //
        // In older databases, `$local.last_applied_op` represented the latest legacy write
        // checkpoint that was actually applied, so it becomes the last applied checkpoint request.
        // `$local.last_op` represented the latest legacy write checkpoint seen in the sync stream,
        // so it becomes the last seen checkpoint request.
        //
        // `$local.target_op` can either be a concrete legacy write checkpoint id or a sentinel such
        // as i64::MAX while local writes are pending. Store it separately as `target_checkpoint_request_id`.
        // Seeding `last_requested_checkpoint_request_id` from a concrete target would be possible,
        // but should be redundant because SDKs reconcile the request counter with service state on
        // connect before advancing it through `next_checkpoint_request_id`.
        //
        // An absent local target can safely start client-created checkpoint requests from 1. The
        // ambiguous case is an existing max-op local target without a concrete requested id:
        // pending local writes may already be associated with legacy service-created write
        // checkpoints, so SDKs should bridge once through the legacy endpoint before starting
        // client-created checkpoint requests.
        //
        // This migration can also run on a database that was previously on version 14 and then
        // downgraded: the down migration rebuilds the `$local` row from ps_kv but keeps the ps_kv
        // keys around, and an older SDK may have advanced `$local` since. Clear the keys first so
        // the `$local` row is the source of truth and the inserts below can't conflict.
        //
        // After copying, the `$local` row is deleted: version 14 tracks this state exclusively in
        // ps_kv, so ps_buckets only contains real sync buckets. The down migration recreates the
        // row from ps_kv when needed.
        //
        // DROP COLUMN requires SQLite 3.35+; the extension already refuses to load below
        // MIN_SQLITE_VERSION_NUMBER (3.44), so this is safe in the up path.
        let up = c"\
DELETE FROM ps_kv
 WHERE key IN (
   'last_applied_checkpoint_request_id',
   'last_seen_checkpoint_request_id',
   'target_checkpoint_request_id'
 );

INSERT INTO ps_kv(key, value)
SELECT 'last_applied_checkpoint_request_id', last_applied_op
  FROM ps_buckets
 WHERE name = '$local'
   AND last_applied_op > 0;

INSERT INTO ps_kv(key, value)
SELECT 'last_seen_checkpoint_request_id', last_op
  FROM ps_buckets
 WHERE name = '$local'
   AND last_op > 0;

INSERT INTO ps_kv(key, value)
SELECT 'target_checkpoint_request_id', target_op
  FROM ps_buckets
 WHERE name = '$local'
   AND target_op > 0;

DELETE FROM ps_buckets WHERE name = '$local';

ALTER TABLE ps_buckets DROP COLUMN target_op;
";
        local_db.exec_safe(up)?;

        // Downgrading needs to rebuild the old `$local` row from the new ps_kv state so older SDKs
        // can keep using their target-op based blocking behavior. In that model, `$local.last_op`
        // tracked the latest seen legacy write checkpoint and was compared with `$local.target_op`
        // to decide whether downloaded changes could be applied. The `$local.last_applied_op`
        // value represented the checkpoint that had actually been applied locally.
        // `$local.pending_delete = 1` marked this as a synthetic local-only bucket instead of a
        // normal service bucket. Restore each old progress column from its matching ps_kv key.
        // The 0 defaults cover a local target that exists before any checkpoint has been seen or
        // applied. If `target_checkpoint_request_id` is absent, don't create a `$local` row: the old
        // implementation also didn't have a `$local` bucket unless there was local target state to
        // track.
        const DOWN_STATEMENTS: &[&str] = &[
            "ALTER TABLE ps_buckets RENAME TO ps_buckets_14",
            "DROP INDEX ps_buckets_name",
            "CREATE TABLE ps_buckets(
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  last_applied_op INTEGER NOT NULL DEFAULT 0,
  last_op INTEGER NOT NULL DEFAULT 0,
  target_op INTEGER NOT NULL DEFAULT 0,
  add_checksum INTEGER NOT NULL DEFAULT 0,
  op_checksum INTEGER NOT NULL DEFAULT 0,
  pending_delete INTEGER NOT NULL DEFAULT 0
) STRICT",
            "CREATE UNIQUE INDEX ps_buckets_name ON ps_buckets (name)",
            "ALTER TABLE ps_buckets ADD COLUMN count_at_last INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE ps_buckets ADD COLUMN count_since_last INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE ps_buckets ADD COLUMN downloaded_size INTEGER NOT NULL DEFAULT 0",
            "INSERT INTO ps_buckets(
  id,
  name,
  last_applied_op,
  last_op,
  add_checksum,
  op_checksum,
  pending_delete,
  count_at_last,
  count_since_last,
  downloaded_size
)
SELECT
  id,
  name,
  last_applied_op,
  last_op,
  add_checksum,
  op_checksum,
  pending_delete,
  count_at_last,
  count_since_last,
  downloaded_size
FROM ps_buckets_14",
            "DROP TABLE ps_buckets_14",
            "INSERT INTO ps_buckets(name, pending_delete, last_op, last_applied_op, target_op)
SELECT '$local', 1, seen, applied, target
  FROM (
    SELECT
      IFNULL((SELECT CAST(value AS INTEGER) FROM ps_kv WHERE key = 'last_seen_checkpoint_request_id'), 0) AS seen,
      IFNULL((SELECT CAST(value AS INTEGER) FROM ps_kv WHERE key = 'last_applied_checkpoint_request_id'), 0) AS applied,
      (SELECT CAST(value AS INTEGER) FROM ps_kv WHERE key = 'target_checkpoint_request_id') AS target
  )
 WHERE EXISTS (
    SELECT 1 FROM ps_kv WHERE key = 'target_checkpoint_request_id'
 )
ON CONFLICT(name) DO UPDATE SET
  pending_delete = excluded.pending_delete,
  last_op = excluded.last_op,
  last_applied_op = excluded.last_applied_op,
  target_op = excluded.target_op",
            "DELETE FROM ps_migration WHERE id >= 14",
        ];
        let down = serialize_down_statements(DOWN_STATEMENTS)?;
        let track_migration =
            local_db.prepare_v2("INSERT INTO ps_migration(id, down_migrations) VALUES (?, ?)")?;
        track_migration.bind_int(1, 14)?;
        track_migration.bind_text(2, &down, Destructor::STATIC)?;
        track_migration.exec()?;
    }

    if current_version < 15 && target_version >= 15 {
        local_db.exec_safe(
            c"\
CREATE TABLE ps_dictionaries (
  id INTEGER PRIMARY KEY,
  bucket_id INTEGER NOT NULL,
  server_id BLOB NOT NULL,
  ref_count INTEGER NOT NULL,
  contents BLOB NOT NULL
) STRICT;
CREATE UNIQUE INDEX ps_dictionaries_bucket ON ps_dictionaries(bucket_id, server_id);
ALTER TABLE ps_oplog RENAME TO ps_oplog_14;
DROP INDEX ps_oplog_row;
DROP INDEX ps_oplog_opid;
DROP INDEX ps_oplog_key;
CREATE TABLE ps_oplog(
  bucket INTEGER NOT NULL,
  op_id INTEGER NOT NULL,
  row_type TEXT,
  row_id TEXT,
  key TEXT,
  data ANY,
  hash INTEGER NOT NULL,
  dictionary_id INTEGER REFERENCES ps_dictionaries(id)) STRICT;
INSERT INTO ps_oplog(bucket, op_id, row_type, row_id, key, data, hash)
  SELECT bucket, op_id, row_type, row_id, key, data, hash FROM ps_oplog_14;
DROP TABLE ps_oplog_14;
CREATE INDEX ps_oplog_row ON ps_oplog (row_type, row_id);
CREATE INDEX ps_oplog_opid ON ps_oplog (bucket, op_id);
CREATE INDEX ps_oplog_key ON ps_oplog (bucket, key);
",
        )?;
        // Older extensions cannot decompress these frames. A downgrade forces a redownload of
        // affected buckets, preserving plaintext-only buckets and tracking rows for reconciliation.
        // These statements intentionally require no functions introduced by this migration.
        const DOWN_STATEMENTS: &[&str] = &[
            "INSERT OR IGNORE INTO ps_updated_rows(row_type, row_id) SELECT row_type, row_id FROM ps_oplog WHERE bucket IN (SELECT bucket FROM ps_oplog WHERE typeof(data) = 'blob')",
            "UPDATE ps_buckets SET last_op = 0, last_applied_op = 0, add_checksum = 0, op_checksum = 0, count_at_last = 0, count_since_last = 0, downloaded_size = 0 WHERE id IN (SELECT bucket FROM ps_oplog WHERE typeof(data) = 'blob')",
            "DELETE FROM ps_oplog WHERE bucket IN (SELECT bucket FROM ps_oplog WHERE typeof(data) = 'blob')",
            "ALTER TABLE ps_oplog RENAME TO ps_oplog_15",
            "DROP INDEX ps_oplog_row",
            "DROP INDEX ps_oplog_opid",
            "DROP INDEX ps_oplog_key",
            "CREATE TABLE ps_oplog(\n  bucket INTEGER NOT NULL,\n  op_id INTEGER NOT NULL,\n  row_type TEXT,\n  row_id TEXT,\n  key TEXT,\n  data TEXT,\n  hash INTEGER NOT NULL) STRICT",
            "INSERT INTO ps_oplog(bucket, op_id, row_type, row_id, key, data, hash) SELECT bucket, op_id, row_type, row_id, key, data, hash FROM ps_oplog_15",
            "DROP TABLE ps_oplog_15",
            "CREATE INDEX ps_oplog_row ON ps_oplog (row_type, row_id)",
            "CREATE INDEX ps_oplog_opid ON ps_oplog (bucket, op_id)",
            "CREATE INDEX ps_oplog_key ON ps_oplog (bucket, key)",
            "DROP TABLE ps_dictionaries",
            "DELETE FROM ps_migration WHERE id >= 15",
        ];
        let down = serialize_down_statements(DOWN_STATEMENTS)?;
        let stmt =
            local_db.prepare_v2("INSERT INTO ps_migration(id, down_migrations) VALUES (15, ?)")?;
        stmt.bind_text(1, &down, Destructor::STATIC)?;
        stmt.exec()?;
    }

    Ok(())
}

fn serialize_down_statements(statements: &[&'static str]) -> Result<String> {
    struct DownStatements<'a>(&'a [&'static str]);

    impl<'a> Serialize for DownStatements<'a> {
        fn serialize<S>(&self, serializer: S) -> core::result::Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            serializer.collect_seq(self.0.iter().map(|s| json!({"sql": s})).into_iter())
        }
    }

    serde_json::to_string(&DownStatements(statements)).map_err(PowerSyncError::internal)
}
