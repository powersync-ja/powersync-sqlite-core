use alloc::rc::Rc;
use powersync_sqlite_nostd::{self as sqlite, ResultCode};

mod bucket_priority;
pub mod checkpoint;
mod checksum;
pub(crate) mod compression;
mod diagnostics;
mod interface;
pub mod line;
pub mod operations;
pub mod storage_adapter;
mod streaming_sync;
mod subscriptions;
mod sync_local;
mod sync_status;

pub use bucket_priority::BucketPriority;
pub use checksum::Checksum;

use crate::state::DatabaseState;
pub use streaming_sync::SyncClient;
pub use sync_local::PreparedPendingStatement;

pub fn register(db: *mut sqlite::sqlite3, state: Rc<DatabaseState>) -> Result<(), ResultCode> {
    interface::register(db, state)
}
