use crate::db;
use crate::error::{StorageError, StorageResult};
use crate::storage::StorageTx;

pub(in crate::storage::oracle) struct OracleStorageTx {
    pub(in crate::storage::oracle) conn: oracledb::Connection,
}

impl StorageTx for OracleStorageTx {
    fn commit(&mut self) -> StorageResult<()> {
        commit_connection(&self.conn, "storage transaction")
    }
}

pub(in crate::storage::oracle) fn begin_storage_tx(
    config: &crate::config::OracleConfig,
) -> StorageResult<OracleStorageTx> {
    Ok(OracleStorageTx {
        conn: db::connect(config)?,
    })
}

pub(in crate::storage::oracle) fn commit_connection(
    conn: &oracledb::Connection,
    operation: &'static str,
) -> StorageResult<()> {
    conn.commit().map_err(|source| StorageError::Commit {
        operation,
        source: Box::new(source),
    })
}

pub(in crate::storage::oracle) fn rollback_connection(
    conn: &oracledb::Connection,
    operation: impl Into<String>,
) -> StorageResult<()> {
    conn.rollback().map_err(|source| StorageError::Rollback {
        operation: operation.into(),
        source: Box::new(source),
    })
}

pub(super) fn in_transaction<T>(
    config: &crate::config::OracleConfig,
    operation: &'static str,
    write: impl FnOnce(&oracledb::Connection) -> StorageResult<T>,
) -> StorageResult<T> {
    let tx = begin_storage_tx(config)?;
    let result = write(&tx.conn).and_then(|value| {
        commit_connection(&tx.conn, operation)?;
        Ok(value)
    });
    if result.is_err() {
        if let Err(error) = rollback_connection(&tx.conn, operation) {
            log::error!("{error:#}");
        }
    }
    result
}
