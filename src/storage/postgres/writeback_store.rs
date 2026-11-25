use crate::config::PostgresConfig;
use crate::error::StorageResult;
use crate::postgres_db::SharedPostgresClient;
use crate::storage::writeback_store::{
    NewArchiveLink, ResolvedAgentEntity, ResolvedAgentMemory, UpdateObjectStatus, WritebackOptions,
    WritebackResult, WritebackStore,
};

use super::writeback;

pub struct PostgresWritebackStore {
    client: SharedPostgresClient,
}

impl PostgresWritebackStore {
    pub fn new(config: PostgresConfig) -> Self {
        Self {
            client: SharedPostgresClient::new(config),
        }
    }
}

impl WritebackStore for PostgresWritebackStore {
    fn store_agent_memory(
        &self,
        memory: &ResolvedAgentMemory,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult> {
        self.client.with_client(|client| {
            writeback::store_agent_memory(client, self.client.connection_string(), memory, options)
        })
    }

    fn store_agent_entity(
        &self,
        entity: &ResolvedAgentEntity,
        options: WritebackOptions,
    ) -> StorageResult<WritebackResult> {
        self.client.with_client(|client| {
            writeback::store_agent_entity(client, self.client.connection_string(), entity, options)
        })
    }

    fn store_archive_link(&self, link: &NewArchiveLink) -> StorageResult<String> {
        self.client.with_client(|client| {
            writeback::store_archive_link(client, self.client.connection_string(), link)
        })
    }

    fn invalidate_archive_link(&self, archive_link_id: &str) -> StorageResult<()> {
        self.client.with_client(|client| {
            writeback::invalidate_archive_link(
                client,
                self.client.connection_string(),
                archive_link_id,
            )
        })
    }

    fn update_object_status(&self, update: &UpdateObjectStatus) -> StorageResult<()> {
        self.client.with_client(|client| {
            writeback::update_object_status(client, self.client.connection_string(), update)
        })
    }
}
