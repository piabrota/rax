//! The public session and its private harness cursor are committed with each event.

use async_trait::async_trait;
use rax_api::v1alpha1::{Event, Session};

use crate::{Result, StoreError};

#[derive(Clone)]
pub struct SessionRecord {
    pub session: Session,
    pub version: i64,
    pub state: Vec<u8>,
}

impl SessionRecord {
    pub(crate) fn append(&mut self, event: &mut Option<Event>) -> Result<()> {
        self.version = self
            .version
            .checked_add(1)
            .ok_or_else(|| StoreError::Backend("session version overflow".into()))?;
        if let Some(event) = event {
            self.session.last_seq = self
                .session
                .last_seq
                .checked_add(1)
                .ok_or_else(|| StoreError::Backend("session event sequence overflow".into()))?;
            event.seq = self.session.last_seq;
        }
        Ok(())
    }
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn create_session(&self, record: &SessionRecord) -> Result<()>;
    async fn get_session(&self, space: &str, id: &str) -> Result<SessionRecord>;
    /// Returns keys of sessions that need to be considered during recovery.
    async fn list_sessions(&self) -> Result<Vec<(String, String)>>;
    /// Compares the previous version and atomically updates the record and event log.
    async fn save_session(&self, record: &mut SessionRecord, event: Option<Event>) -> Result<()>;
    async fn session_events(&self, space: &str, id: &str, since: i64) -> Result<Vec<Event>>;
    async fn delete_session(&self, space: &str, id: &str) -> Result<()>;
}
