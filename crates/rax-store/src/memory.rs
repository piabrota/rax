//! An in-process store for tests and local runs. It orders lists like the
//! PostgreSQL store: most recently saved first.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use rax_api::v1alpha1::{Event, Gateway, Model, Task, TaskStatus, Workspace, WorkspaceStatus};

use crate::{
    ResourceStore, Result, SessionRecord, SessionStore, StoreError, TaskBinding, TaskStore,
    all_atespaces, default_atespace, meta_key, page_limit, prepare_gateway, prepare_model,
    prepare_task, prepare_workspace,
};

type Key = (String, String);

/// One kind of resource, each stored with the sequence number of its last
/// save.
struct Table<T> {
    rows: HashMap<Key, (u64, T)>,
}

impl<T> Default for Table<T> {
    fn default() -> Self {
        Self {
            rows: HashMap::new(),
        }
    }
}

impl<T: Clone> Table<T> {
    fn get(&self, atespace: &str, name: &str) -> Result<T> {
        self.rows
            .get(&(default_atespace(atespace).to_owned(), name.to_owned()))
            .map(|(_, v)| v.clone())
            .ok_or(StoreError::NotFound)
    }

    fn list(&self, atespace: &str, limit: i64, offset: i64) -> Vec<T> {
        let mut rows: Vec<_> = self
            .rows
            .iter()
            .filter(|((a, _), _)| all_atespaces(atespace) || a == atespace)
            .collect();
        rows.sort_by(|(ka, (sa, _)), (kb, (sb, _))| sb.cmp(sa).then_with(|| ka.cmp(kb)));
        let rows = rows
            .into_iter()
            .skip(offset.max(0) as usize)
            .map(|(_, (_, v))| v.clone());
        if limit > 0 {
            rows.take(limit as usize).collect()
        } else {
            rows.collect()
        }
    }

    /// Removes a row, reporting whether it was there.
    fn delete(&mut self, atespace: &str, name: &str) -> bool {
        self.rows
            .remove(&(default_atespace(atespace).to_owned(), name.to_owned()))
            .is_some()
    }
}

#[derive(Default)]
struct State {
    seq: u64,
    sessions: HashMap<Key, (SessionRecord, Vec<Event>)>,
    tasks: Table<Task>,
    workspaces: Table<Workspace>,
    gateways: Table<Gateway>,
    models: Table<Model>,
}

impl State {
    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }
}

/// An in-memory store. Clones of a resource are handed out, so callers never
/// share state with the store.
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<State>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        f(&mut self.state.lock().unwrap())
    }
}

#[async_trait]
impl TaskStore for MemoryStore {
    async fn save_task(&self, task: &mut Task) -> Result<()> {
        prepare_task(task)?;
        let key = meta_key(&task.metadata);
        self.with(|s| {
            // Tasks are immutable, and a replaced task keeps its place in lists.
            let existing = s.tasks.rows.get(&key).map(|(seq, _)| *seq);
            let seq = existing.unwrap_or_else(|| s.next_seq());
            s.tasks.rows.insert(key, (seq, task.clone()));
        });
        Ok(())
    }

    async fn get_task(&self, atespace: &str, name: &str) -> Result<Task> {
        self.with(|s| s.tasks.get(atespace, name))
    }

    async fn list_tasks(&self, atespace: &str, limit: i64, offset: i64) -> Result<Vec<Task>> {
        Ok(self.with(|s| s.tasks.list(atespace, page_limit(limit), offset)))
    }

    async fn find_bound_task(
        &self,
        binding: TaskBinding,
        atespace: &str,
        name: &str,
    ) -> Result<Option<String>> {
        Ok(self.with(|state| {
            state
                .tasks
                .rows
                .iter()
                .filter_map(|((space, task_name), (seq, task))| {
                    let spec = task.spec.as_ref()?;
                    let reference = match binding {
                        TaskBinding::Workspace => &spec.workspace.as_ref()?.name,
                        TaskBinding::Gateway => &spec.gateway.as_ref()?.name,
                    };
                    (space == default_atespace(atespace) && reference == name)
                        .then_some((seq, task_name))
                })
                .max_by(|(a_seq, a_name), (b_seq, b_name)| {
                    a_seq.cmp(b_seq).then_with(|| b_name.cmp(a_name))
                })
                .map(|(_, task_name)| task_name.clone())
        }))
    }

    async fn update_task_status(
        &self,
        atespace: &str,
        name: &str,
        status: TaskStatus,
    ) -> Result<()> {
        self.with(|s| {
            let key = (default_atespace(atespace).to_owned(), name.to_owned());
            let (_, task) = s.tasks.rows.get_mut(&key).ok_or(StoreError::NotFound)?;
            task.status = Some(status);
            Ok(())
        })
    }

    async fn delete_task(&self, atespace: &str, name: &str) -> Result<()> {
        self.with(|s| s.tasks.delete(atespace, name));
        Ok(())
    }
}

#[async_trait]
impl ResourceStore for MemoryStore {
    async fn save_workspace(&self, ws: &mut Workspace) -> Result<()> {
        prepare_workspace(ws)?;
        let key = meta_key(&ws.metadata);
        self.with(|s| {
            let seq = s.next_seq();
            s.workspaces.rows.insert(key, (seq, ws.clone()));
        });
        Ok(())
    }

    async fn get_workspace(&self, atespace: &str, name: &str) -> Result<Workspace> {
        self.with(|s| s.workspaces.get(atespace, name))
    }

    async fn list_workspaces(
        &self,
        atespace: &str,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<Workspace>> {
        Ok(self.with(|s| s.workspaces.list(atespace, page_limit(limit), offset)))
    }

    async fn update_workspace_status(
        &self,
        atespace: &str,
        name: &str,
        status: WorkspaceStatus,
    ) -> Result<()> {
        self.with(|s| {
            let key = (default_atespace(atespace).to_owned(), name.to_owned());
            let (_, ws) = s
                .workspaces
                .rows
                .get_mut(&key)
                .ok_or(StoreError::NotFound)?;
            ws.status = Some(status);
            Ok(())
        })
    }

    async fn delete_workspace(&self, atespace: &str, name: &str) -> Result<()> {
        self.with(|s| s.workspaces.delete(atespace, name));
        Ok(())
    }

    async fn save_gateway(&self, gw: &mut Gateway) -> Result<()> {
        prepare_gateway(gw)?;
        let key = meta_key(&gw.metadata);
        self.with(|s| {
            let seq = s.next_seq();
            s.gateways.rows.insert(key, (seq, gw.clone()));
        });
        Ok(())
    }

    async fn get_gateway(&self, atespace: &str, name: &str) -> Result<Gateway> {
        self.with(|s| s.gateways.get(atespace, name))
    }

    async fn list_gateways(&self, atespace: &str) -> Result<Vec<Gateway>> {
        Ok(self.with(|s| s.gateways.list(atespace, 0, 0)))
    }

    async fn delete_gateway(&self, atespace: &str, name: &str) -> Result<()> {
        self.with(|s| s.gateways.delete(atespace, name));
        Ok(())
    }

    async fn save_model(&self, model: &mut Model) -> Result<()> {
        prepare_model(model)?;
        let key = meta_key(&model.metadata);
        self.with(|s| {
            let seq = s.next_seq();
            s.models.rows.insert(key, (seq, model.clone()));
        });
        Ok(())
    }

    async fn get_model(&self, atespace: &str, name: &str) -> Result<Model> {
        self.with(|s| s.models.get(atespace, name))
    }

    async fn list_models(&self, atespace: &str) -> Result<Vec<Model>> {
        Ok(self.with(|s| s.models.list(atespace, 0, 0)))
    }

    async fn delete_model(&self, atespace: &str, name: &str) -> Result<()> {
        self.with(|s| {
            if s.models.delete(atespace, name) {
                Ok(())
            } else {
                Err(StoreError::NotFound)
            }
        })
    }
}

#[async_trait]
impl SessionStore for MemoryStore {
    async fn create_session(&self, record: &SessionRecord) -> Result<()> {
        let key = (record.session.atespace.clone(), record.session.id.clone());
        self.with(|s| match s.sessions.entry(key) {
            std::collections::hash_map::Entry::Occupied(_) => Err(StoreError::Conflict),
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((record.clone(), Vec::new()));
                Ok(())
            }
        })
    }

    async fn get_session(&self, space: &str, id: &str) -> Result<SessionRecord> {
        self.with(|s| {
            s.sessions
                .get(&(space.into(), id.into()))
                .map(|(record, _)| record.clone())
                .ok_or(StoreError::NotFound)
        })
    }

    async fn list_sessions(&self) -> Result<Vec<(String, String)>> {
        Ok(self.with(|s| s.sessions.keys().cloned().collect()))
    }

    async fn save_session(
        &self,
        record: &mut SessionRecord,
        mut event: Option<Event>,
    ) -> Result<()> {
        let key = (record.session.atespace.clone(), record.session.id.clone());
        self.with(|s| {
            let (stored, events) = s.sessions.get_mut(&key).ok_or(StoreError::NotFound)?;
            if stored.version != record.version {
                return Err(StoreError::Conflict);
            }
            record.append(&mut event)?;
            *stored = record.clone();
            events.extend(event);
            Ok(())
        })
    }

    async fn session_events(&self, space: &str, id: &str, since: i64) -> Result<Vec<Event>> {
        Ok(self.with(|s| {
            s.sessions
                .get(&(space.into(), id.into()))
                .map(|(_, events)| {
                    let start = events.partition_point(|event| event.seq <= since);
                    events[start..].iter().take(256).cloned().collect()
                })
                .unwrap_or_default()
        }))
    }

    async fn delete_session(&self, space: &str, id: &str) -> Result<()> {
        self.with(|s| s.sessions.remove(&(space.into(), id.into())));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn conformance() {
        crate::testing::conformance(&super::MemoryStore::new()).await;
    }
}
