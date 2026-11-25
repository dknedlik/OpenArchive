pub mod artifact;
pub mod artifact_link;
pub mod derivation;
pub mod import;
pub mod imported_note;
pub mod job;
pub mod segment;

mod artifact_read_store;
mod embedding;
mod import_write_store;
mod job_store;
mod metadata_store;
mod operator_store;
mod retrieval;
mod retrieval_store;
mod review;
mod tx;
mod writeback;

pub use artifact_read_store::OracleArtifactReadStore;
pub use embedding::OracleDerivedObjectEmbeddingStore;
pub use import_write_store::OracleImportWriteStore;
pub use job_store::OracleEnrichmentJobStore;
pub use metadata_store::OracleDerivedMetadataStore;
pub use operator_store::OracleOperatorStore;
pub use retrieval::OracleRetrievalReadStore;
pub use retrieval_store::OracleArchiveRetrievalStore;
pub use review::OracleReviewStore;
pub use writeback::OracleWritebackStore;

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use oracledb::{Connection, ErrorKind, Row, Statement, ToDbValue};

use crate::error::{StorageError, StorageResult};

fn read_statement(conn: &Connection, sql: &str) -> Result<Statement, oracledb::Error> {
    // The pinned thin driver can raise ORA-01002 when reusing a read cursor
    // for binds that return no rows.
    conn.statement(sql)?.exclude_from_cache().build()
}

fn optional_row(
    conn: &Connection,
    sql: &str,
    binds: &[&dyn ToDbValue],
    operation: &'static str,
) -> StorageResult<Option<Row>> {
    match read_statement(conn, sql).and_then(|statement| statement.query_row(binds)) {
        Ok(row) => Ok(Some(row)),
        Err(source) if matches!(source.kind(), ErrorKind::NoDataFound) => Ok(None),
        Err(source) => Err(derivation::derivation_db_error(operation, source)),
    }
}

fn invalid_write(detail: impl Into<String>) -> StorageError {
    StorageError::InvalidDerivationWrite {
        detail: detail.into(),
    }
}

fn new_id(prefix: &str) -> String {
    static ID_COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let counter = ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}-{nanos:x}-{counter:x}")
}
