use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

pub const STATE_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Active,
    Suspended,
    Superseded,
    Closed,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    RejectedHypothesis,
    NextAction,
    PendingQuestion,
    VerifiedResult,
    ActiveConstraint,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RedactionClass {
    MetadataOnly,
    Redacted,
    ExplicitSensitive,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Provenance {
    pub event_source_id: String,
    pub producer: String,
    pub task_scope: String,
    pub timestamp: String,
    pub redaction_class: RedactionClass,
    #[serde(default)]
    pub parent_ids: Vec<String>,
    pub transformation: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub id: String,
    pub kind: EntryKind,
    pub value: serde_json::Value,
    pub provenance: Provenance,
    pub revision: u64,
    pub bytes: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub title: String,
    pub status: TaskStatus,
    pub contract_revision: String,
    pub host_authority: String,
    pub max_entries: usize,
    pub max_bytes: usize,
    #[serde(default)]
    pub entries: Vec<Entry>,
    pub revision: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoreState {
    pub version: u32,
    pub active_task: Option<String>,
    #[serde(default)]
    pub tasks: BTreeMap<String, Task>,
    pub next_revision: u64,
}

impl Default for StoreState {
    fn default() -> Self {
        Self {
            version: STATE_VERSION,
            active_task: None,
            tasks: BTreeMap::new(),
            next_revision: 1,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Operation {
    Activate {
        task: Task,
    },
    Suspend {
        task_id: String,
        reason: String,
    },
    Resume {
        task_id: String,
        authority: String,
    },
    Supersede {
        task_id: String,
        successor: String,
        authority: String,
    },
    Close {
        task_id: String,
        authority: String,
    },
    Add {
        task_id: String,
        authority: String,
        entry: Entry,
        #[serde(default)]
        evicted_entry_ids: Vec<String>,
    },
    Remove {
        task_id: String,
        authority: String,
        entry_id: String,
        reason: String,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Event {
    pub revision: u64,
    pub timestamp: String,
    pub operation: Operation,
    #[serde(default)]
    pub explanation: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub admitted: bool,
    pub revision: u64,
    pub task_id: String,
    pub explanation: String,
    #[serde(default)]
    pub evicted: Vec<Eviction>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Eviction {
    pub entry_id: String,
    pub kind: EntryKind,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayRequest {
    pub task_id: String,
    pub revision: u64,
    pub contract_revision: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayReport {
    pub admitted: bool,
    pub task_id: String,
    pub expected_revision: u64,
    pub expected_contract_revision: String,
    pub drift: Vec<String>,
    pub explanation: String,
}

pub struct Store {
    root: PathBuf,
}

impl Store {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, String> {
        let root = root.into();
        fs::create_dir_all(&root).map_err(|e| format!("create state directory: {e}"))?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn state(&self) -> Result<StoreState, String> {
        let lock = self.lock()?;
        let result = self.reload();
        drop(lock);
        result
    }

    pub fn events(&self) -> Result<Vec<Event>, String> {
        let lock = self.lock()?;
        let result = self.read_events();
        drop(lock);
        result
    }

    pub fn transact(
        &self,
        authority: &str,
        timestamp: &str,
        operation: Operation,
    ) -> Result<Receipt, String> {
        require_nonempty(authority, "authority")?;
        let lock = self.lock()?;
        let mut state = self.reload()?;
        let mut receipt = self.apply(&mut state, authority, operation)?;
        let revision = state.next_revision;
        state.next_revision += 1;
        receipt.revision = revision;
        let event_operation = self.take_prepared_operation();
        let event = Event {
            revision,
            timestamp: timestamp.to_owned(),
            operation: event_operation,
            explanation: receipt.explanation.clone(),
        };
        self.append_event(&event)?;
        self.write_snapshot(&self.reload()?)?;
        drop(lock);
        Ok(receipt)
    }

    pub fn activate(
        &self,
        task: Task,
        timestamp: &str,
        suspended_reason: Option<&str>,
    ) -> Result<Receipt, String> {
        require_nonempty(&task.host_authority, "authority")?;
        if suspended_reason.unwrap_or("").len() > 256 {
            return Err("suspend reason is too long".into());
        }
        self.transact(
            &task.host_authority.clone(),
            timestamp,
            Operation::Activate { task },
        )
    }

    pub fn run(
        &self,
        authority: &str,
        timestamp: &str,
        operation: Operation,
    ) -> Result<Receipt, String> {
        self.transact(authority, timestamp, operation)
    }

    pub fn inspect_task(
        &self,
        task_id: &str,
        requesting_task: Option<&str>,
        allow_cross_task: bool,
    ) -> Result<serde_json::Value, String> {
        let state = self.state()?;
        if requesting_task != Some(task_id) && !allow_cross_task {
            return Err(
                "cross-task retrieval denied; explicit --allow-cross-task is required".into(),
            );
        }
        let task = state
            .tasks
            .get(task_id)
            .ok_or_else(|| format!("unknown task {task_id:?}"))?;
        Ok(serde_json::json!({
            "task": task,
            "admission": if task.status == TaskStatus::Active {
                "active mutations admitted with matching host authority and pinned task"
            } else {
                "mutations fail closed until this task is explicitly resumed"
            },
            "used_bytes": task.entries.iter().map(|e| e.bytes).sum::<usize>(),
            "entry_count": task.entries.len()
        }))
    }

    pub fn admit_replay(
        &self,
        request: &ReplayRequest,
        deny: bool,
    ) -> Result<ReplayReport, String> {
        let state = self.state()?;
        let mut drift = Vec::new();
        let task = state.tasks.get(&request.task_id);
        if task.is_none() {
            drift.push("task_not_found".into());
        }
        if state.active_task.as_deref() != Some(request.task_id.as_str()) {
            drift.push("task_not_active".into());
        }
        if let Some(task) = task {
            if task.revision != request.revision {
                drift.push("task_revision_drift".into());
            }
            if task.contract_revision != request.contract_revision {
                drift.push("contract_revision_drift".into());
            }
        }
        if deny {
            drift.push("explicit_host_deny".into());
        }
        let admitted = drift.is_empty();
        Ok(ReplayReport {
            admitted,
            task_id: request.task_id.clone(),
            expected_revision: task.map(|task| task.revision).unwrap_or(0),
            expected_contract_revision: task
                .map(|task| task.contract_revision.clone())
                .unwrap_or_default(),
            explanation: if admitted {
                "pinned replay admitted; this runtime does not execute or arbitrate it".into()
            } else {
                "replay denied; inspect drift before taking a separate explicit action".into()
            },
            drift,
        })
    }

    fn lock(&self) -> Result<LockedFile, String> {
        let path = self.root.join("store.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|e| format!("open lock: {e}"))?;
        file.lock()
            .map_err(|e| format!("acquire state lock: {e}"))?;
        Ok(LockedFile(file))
    }

    fn reload(&self) -> Result<StoreState, String> {
        let mut state = StoreState::default();
        for event in self.read_events()? {
            if event.revision < state.next_revision {
                continue;
            }
            self.apply_event(&mut state, &event)?;
            state.next_revision = event.revision.saturating_add(1);
        }
        Ok(state)
    }

    fn read_events(&self) -> Result<Vec<Event>, String> {
        let path = self.root.join("events.ndjson");
        if !path.exists() {
            return Ok(Vec::new());
        }
        let text = fs::read_to_string(path).map_err(|e| format!("read event ledger: {e}"))?;
        let mut events = Vec::new();
        for (index, line) in text.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let event: Event = serde_json::from_str(line)
                .map_err(|e| format!("event ledger line {} is invalid: {e}", index + 1))?;
            events.push(event);
        }
        Ok(events)
    }

    fn apply(
        &self,
        state: &mut StoreState,
        authority: &str,
        operation: Operation,
    ) -> Result<Receipt, String> {
        match &operation {
            Operation::Activate { task } => {
                if task.host_authority != authority {
                    return Err("task authority does not match host authority".into());
                }
                if task.id.trim().is_empty()
                    || task.title.trim().is_empty()
                    || task.contract_revision.trim().is_empty()
                {
                    return Err("task id, title, and contract revision are required".into());
                }
                if state.tasks.contains_key(&task.id) {
                    return Err("task already exists; resume or supersede it explicitly".into());
                }
                if let Some(active_id) = &state.active_task
                    && let Some(active) = state.tasks.get_mut(active_id)
                {
                    active.status = TaskStatus::Suspended;
                }
                let id = task.id.clone();
                let mut task = task.clone();
                task.host_authority = authority_marker(&task.host_authority);
                task.status = TaskStatus::Active;
                task.revision = state.next_revision;
                task.entries.clear();
                state.tasks.insert(id.clone(), task);
                state.active_task = Some(id.clone());
                let mut persisted = operation.clone();
                if let Operation::Activate { task } = &mut persisted {
                    task.entries.clear();
                }
                self.remember_operation(persisted);
                Ok(Receipt {
                    admitted: true,
                    revision: state.next_revision,
                    task_id: id,
                    explanation: "task activated; any prior active task was suspended".into(),
                    evicted: Vec::new(),
                })
            }
            Operation::Suspend { task_id, reason } => {
                self.authorize(state, task_id, authority)?;
                let task = state.tasks.get_mut(task_id).expect("authorized task");
                if task.status != TaskStatus::Active {
                    return Err("only the active task can be suspended".into());
                }
                if reason.trim().is_empty() {
                    return Err("suspend reason is required".into());
                }
                task.status = TaskStatus::Suspended;
                state.active_task = None;
                task.revision = state.next_revision;
                self.remember_operation(operation.clone());
                Ok(Receipt {
                    admitted: true,
                    revision: task.revision,
                    task_id: task_id.clone(),
                    explanation: format!("task suspended: {reason}"),
                    evicted: Vec::new(),
                })
            }
            Operation::Resume {
                task_id,
                authority: operation_authority,
            } => {
                if operation_authority != authority {
                    return Err("operation authority does not match host authority".into());
                }
                self.authorize_status(state, task_id, authority, TaskStatus::Suspended)?;
                if let Some(active_id) = &state.active_task
                    && active_id != task_id
                    && let Some(active) = state.tasks.get_mut(active_id)
                {
                    active.status = TaskStatus::Suspended;
                }
                let task = state.tasks.get_mut(task_id).expect("authorized task");
                task.status = TaskStatus::Active;
                task.revision = state.next_revision;
                state.active_task = Some(task_id.clone());
                self.remember_operation(operation.clone());
                Ok(Receipt {
                    admitted: true,
                    revision: task.revision,
                    task_id: task_id.clone(),
                    explanation: "suspended task resumed and selected as active".into(),
                    evicted: Vec::new(),
                })
            }
            Operation::Supersede {
                task_id,
                successor,
                authority: operation_authority,
            } => {
                if operation_authority != authority {
                    return Err("operation authority does not match host authority".into());
                }
                self.authorize_active(state, task_id, authority)?;
                if successor == task_id || successor.trim().is_empty() {
                    return Err("supersede requires a different successor task ID".into());
                }
                let task = state.tasks.get_mut(task_id).expect("authorized task");
                task.status = TaskStatus::Superseded;
                task.revision = state.next_revision;
                if state.active_task.as_deref() == Some(task_id) {
                    state.active_task = None;
                }
                self.remember_operation(operation.clone());
                Ok(Receipt {
                    admitted: true,
                    revision: task.revision,
                    task_id: task_id.clone(),
                    explanation: format!("task superseded by {successor}"),
                    evicted: Vec::new(),
                })
            }
            Operation::Close {
                task_id,
                authority: operation_authority,
            } => {
                if operation_authority != authority {
                    return Err("operation authority does not match host authority".into());
                }
                self.authorize_active(state, task_id, authority)?;
                let task = state.tasks.get_mut(task_id).expect("authorized task");
                task.status = TaskStatus::Closed;
                task.revision = state.next_revision;
                if state.active_task.as_deref() == Some(task_id) {
                    state.active_task = None;
                }
                self.remember_operation(operation.clone());
                Ok(Receipt {
                    admitted: true,
                    revision: task.revision,
                    task_id: task_id.clone(),
                    explanation: "task closed; later actions fail closed".into(),
                    evicted: Vec::new(),
                })
            }
            Operation::Add {
                task_id,
                authority: operation_authority,
                entry,
                evicted_entry_ids: _,
            } => {
                self.authorize_active(state, task_id, authority)?;
                if operation_authority != authority {
                    return Err("operation authority does not match host authority".into());
                }
                validate_entry(entry, task_id)?;
                let mut entry = entry.clone();
                entry.revision = state.next_revision;
                let task = state
                    .tasks
                    .get_mut(task_id)
                    .expect("authorized active task");
                if task.entries.iter().any(|existing| existing.id == entry.id) {
                    return Err(format!("duplicate entry ID {:?}", entry.id));
                }
                let mut evicted = Vec::new();
                if entry.bytes > task.max_bytes {
                    return Err(
                        "buffer cannot fit this entry; active constraints were not evicted".into(),
                    );
                }
                while task.entries.len() + 1 > task.max_entries
                    || task.entries.iter().map(|e| e.bytes).sum::<usize>() + entry.bytes
                        > task.max_bytes
                {
                    let candidate = task
                        .entries
                        .iter()
                        .filter(|candidate| candidate.kind != EntryKind::ActiveConstraint)
                        .min_by_key(|candidate| {
                            (candidate.kind, candidate.revision, candidate.id.as_str())
                        })
                        .map(|candidate| candidate.id.clone())
                        .ok_or_else(|| {
                            "buffer cannot fit; protected active constraints block eviction"
                                .to_owned()
                        })?;
                    let position = task
                        .entries
                        .iter()
                        .position(|item| item.id == candidate)
                        .expect("candidate exists");
                    let removed = task.entries.remove(position);
                    evicted.push(Eviction {
                        entry_id: removed.id,
                        kind: removed.kind,
                        reason:
                            "deterministic bounded-buffer eviction: lowest priority, oldest first"
                                .into(),
                    });
                }
                task.entries.push(entry);
                task.revision = state.next_revision;
                let mut persisted = operation.clone();
                if let Operation::Add {
                    evicted_entry_ids, ..
                } = &mut persisted
                {
                    *evicted_entry_ids = evicted.iter().map(|item| item.entry_id.clone()).collect();
                }
                self.remember_operation(persisted);
                Ok(Receipt {
                    admitted: true,
                    revision: task.revision,
                    task_id: task_id.clone(),
                    explanation: format!(
                        "{} entry admitted; {} lower-priority entries evicted",
                        task.entries.last().expect("entry").kind_name(),
                        evicted.len()
                    ),
                    evicted,
                })
            }
            Operation::Remove {
                task_id,
                authority: operation_authority,
                entry_id,
                reason,
            } => {
                self.authorize_active(state, task_id, authority)?;
                if operation_authority != authority {
                    return Err("operation authority does not match host authority".into());
                }
                if reason.trim().is_empty() {
                    return Err("removal reason is required".into());
                }
                let task = state
                    .tasks
                    .get_mut(task_id)
                    .expect("authorized active task");
                let position = task
                    .entries
                    .iter()
                    .position(|item| item.id == *entry_id)
                    .ok_or_else(|| format!("unknown entry {entry_id:?}"))?;
                task.entries.remove(position);
                task.revision = state.next_revision;
                self.remember_operation(operation.clone());
                Ok(Receipt {
                    admitted: true,
                    revision: task.revision,
                    task_id: task_id.clone(),
                    explanation: format!("entry removed: {reason}"),
                    evicted: Vec::new(),
                })
            }
        }
    }

    fn apply_event(&self, state: &mut StoreState, event: &Event) -> Result<(), String> {
        match &event.operation {
            Operation::Activate { task } => {
                if let Some(active_id) = &state.active_task
                    && let Some(active) = state.tasks.get_mut(active_id)
                {
                    active.status = TaskStatus::Suspended;
                }
                let mut task = task.clone();
                task.status = TaskStatus::Active;
                task.revision = event.revision;
                task.entries.clear();
                state.tasks.insert(task.id.clone(), task);
                state.active_task = Some(
                    state
                        .tasks
                        .keys()
                        .find(|id| state.tasks[*id].status == TaskStatus::Active)
                        .expect("new task inserted")
                        .clone(),
                );
            }
            Operation::Suspend { task_id, .. }
            | Operation::Close { task_id, .. }
            | Operation::Supersede { task_id, .. } => {
                let task = state
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| "ledger references missing task".to_owned())?;
                task.status = match event.operation {
                    Operation::Suspend { .. } => TaskStatus::Suspended,
                    Operation::Close { .. } => TaskStatus::Closed,
                    _ => TaskStatus::Superseded,
                };
                task.revision = event.revision;
                if state.active_task.as_deref() == Some(task_id) {
                    state.active_task = None;
                }
            }
            Operation::Resume { task_id, .. } => {
                if let Some(active_id) = &state.active_task
                    && let Some(active) = state.tasks.get_mut(active_id)
                {
                    active.status = TaskStatus::Suspended;
                }
                let task = state
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| "ledger references missing task".to_owned())?;
                task.status = TaskStatus::Active;
                task.revision = event.revision;
                state.active_task = Some(task_id.clone());
            }
            Operation::Add {
                task_id,
                entry,
                evicted_entry_ids,
                ..
            } => {
                let task = state
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| "ledger references missing task".to_owned())?;
                task.entries
                    .retain(|existing| !evicted_entry_ids.contains(&existing.id));
                let mut entry = entry.clone();
                entry.revision = event.revision;
                task.entries.push(entry);
                task.revision = event.revision;
            }
            Operation::Remove {
                task_id, entry_id, ..
            } => {
                let task = state
                    .tasks
                    .get_mut(task_id)
                    .ok_or_else(|| "ledger references missing task".to_owned())?;
                if let Some(position) = task.entries.iter().position(|e| e.id == *entry_id) {
                    task.entries.remove(position);
                }
                task.revision = event.revision;
            }
        }
        Ok(())
    }

    fn authorize(&self, state: &StoreState, task_id: &str, authority: &str) -> Result<(), String> {
        let task = state
            .tasks
            .get(task_id)
            .ok_or_else(|| format!("unknown task {task_id:?}"))?;
        if task.host_authority != authority_marker(authority) {
            return Err("host authority mismatch; mutation denied".into());
        }
        Ok(())
    }

    fn authorize_status(
        &self,
        state: &StoreState,
        task_id: &str,
        authority: &str,
        expected: TaskStatus,
    ) -> Result<(), String> {
        self.authorize(state, task_id, authority)?;
        if state.tasks[task_id].status != expected {
            return Err(format!("task is not {expected:?}; mutation denied"));
        }
        Ok(())
    }

    fn authorize_active(
        &self,
        state: &StoreState,
        task_id: &str,
        authority: &str,
    ) -> Result<(), String> {
        self.authorize_status(state, task_id, authority, TaskStatus::Active)?;
        if state.active_task.as_deref() != Some(task_id) {
            return Err("pinned task is not the host-selected active task; action denied".into());
        }
        Ok(())
    }

    fn append_event(&self, event: &Event) -> Result<(), String> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root.join("events.ndjson"))
            .map_err(|e| format!("open event ledger: {e}"))?;
        serde_json::to_writer(&mut file, event).map_err(|e| format!("encode event: {e}"))?;
        file.write_all(b"\n")
            .map_err(|e| format!("append event: {e}"))?;
        file.sync_all()
            .map_err(|e| format!("sync event ledger: {e}"))
    }

    fn write_snapshot(&self, state: &StoreState) -> Result<(), String> {
        let bytes = serde_json::to_vec_pretty(state).map_err(|e| format!("encode state: {e}"))?;
        atomic_replace(&self.root.join("state.json"), &bytes)
    }

    fn remember_operation(&self, operation: Operation) {
        LAST_OPERATION.with(|slot| *slot.borrow_mut() = Some(scrub_authority(operation)));
    }

    fn take_prepared_operation(&self) -> Operation {
        LAST_OPERATION
            .with(|slot| slot.borrow_mut().take())
            .expect("operation was prepared")
    }
}

thread_local! {
    static LAST_OPERATION: std::cell::RefCell<Option<Operation>> = const { std::cell::RefCell::new(None) };
}

impl Entry {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: String,
        kind: EntryKind,
        value: serde_json::Value,
        event_source_id: String,
        producer: String,
        task_scope: String,
        timestamp: String,
        redaction_class: RedactionClass,
        parent_ids: Vec<String>,
        transformation: String,
    ) -> Result<Self, String> {
        require_nonempty(&id, "entry id")?;
        require_nonempty(&event_source_id, "event/source id")?;
        require_nonempty(&producer, "producer")?;
        require_nonempty(&task_scope, "task scope")?;
        require_nonempty(&timestamp, "timestamp")?;
        require_nonempty(&transformation, "transformation")?;
        let bytes = serde_json::to_vec(&value)
            .map_err(|e| format!("encode entry value: {e}"))?
            .len();
        Ok(Self {
            id,
            kind,
            value,
            provenance: Provenance {
                event_source_id,
                producer,
                task_scope,
                timestamp,
                redaction_class,
                parent_ids,
                transformation,
            },
            revision: 0,
            bytes,
        })
    }

    fn kind_name(&self) -> &'static str {
        match self.kind {
            EntryKind::ActiveConstraint => "active_constraint",
            EntryKind::PendingQuestion => "pending_question",
            EntryKind::VerifiedResult => "verified_result",
            EntryKind::RejectedHypothesis => "rejected_hypothesis",
            EntryKind::NextAction => "next_action",
        }
    }
}

fn validate_entry(entry: &Entry, task_id: &str) -> Result<(), String> {
    require_nonempty(&entry.id, "entry id")?;
    require_nonempty(&entry.provenance.event_source_id, "event/source id")?;
    require_nonempty(&entry.provenance.producer, "producer")?;
    require_nonempty(&entry.provenance.timestamp, "timestamp")?;
    require_nonempty(&entry.provenance.transformation, "transformation")?;
    if entry.provenance.task_scope != task_id {
        return Err("entry task scope does not match pinned task".into());
    }
    let actual_bytes = serde_json::to_vec(&entry.value)
        .map_err(|e| format!("encode entry value: {e}"))?
        .len();
    if entry.bytes != actual_bytes {
        return Err("entry byte count does not match canonical value".into());
    }

    if matches!(
        entry.provenance.redaction_class,
        RedactionClass::ExplicitSensitive
    ) && !entry
        .value
        .get("retention_label")
        .is_some_and(|v| v == "explicit-sensitive")
    {
        return Err(
            "raw sensitive retention requires retention_label=explicit-sensitive; raw input was not stored"
                .into(),
        );
    }
    Ok(())
}

fn authority_marker(authority: &str) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in authority.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("authority-fnv1a-{hash:016x}")
}

fn scrub_authority(mut operation: Operation) -> Operation {
    match &mut operation {
        Operation::Activate { task } => {
            task.host_authority = authority_marker(&task.host_authority);
        }
        Operation::Resume { authority, .. }
        | Operation::Supersede { authority, .. }
        | Operation::Close { authority, .. }
        | Operation::Add { authority, .. }
        | Operation::Remove { authority, .. } => {
            *authority = authority_marker(authority);
        }
        Operation::Suspend { .. } => {}
    }
    operation
}

fn require_nonempty(value: &str, name: &str) -> Result<(), String> {
    if value.trim().is_empty() {
        Err(format!("{name} is required"))
    } else {
        Ok(())
    }
}

fn atomic_replace(path: &Path, bytes: &[u8]) -> Result<(), String> {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let serial = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let temp = path.with_extension(format!("tmp-{}-{}", std::process::id(), serial));
    fs::write(&temp, bytes).map_err(|e| format!("write temporary state: {e}"))?;
    if path.exists() {
        #[cfg(windows)]
        {
            let backup = path.with_extension("previous");
            if backup.exists() {
                fs::remove_file(&backup).map_err(|e| format!("remove stale state backup: {e}"))?;
            }
            fs::rename(path, &backup).map_err(|e| format!("stage previous state: {e}"))?;
            if let Err(error) = fs::rename(&temp, path) {
                let _ = fs::rename(&backup, path);
                return Err(format!("install state snapshot: {error}"));
            }
            fs::remove_file(&backup).map_err(|e| format!("remove state backup: {e}"))?;
        }
        #[cfg(not(windows))]
        fs::rename(temp, path).map_err(|e| format!("install state snapshot: {e}"))?;
    } else {
        fs::rename(temp, path).map_err(|e| format!("install state snapshot: {e}"))?;
    }
    OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.sync_all())
        .map_err(|e| format!("sync state snapshot: {e}"))
}

struct LockedFile(File);

impl Drop for LockedFile {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
