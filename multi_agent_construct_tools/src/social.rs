use crate::workflow::{WorkflowPosition, WorkflowTemplate};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

pub const STORE_SCHEMA_VERSION: &str = "iws.multi_agent_construct.workspace.v1";
pub const MAX_STORE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_GOALS: usize = 2_000;
pub const MAX_TASKS_PER_GOAL: usize = 1_000;
pub const MAX_GOAL_HISTORY: usize = 2_000;
pub const MAX_AGENT_MEMORY: usize = 500;
pub const MAX_TEAM_TEMPLATES: usize = 200;
pub const MAX_TITLE_BYTES: usize = 240;
pub const MAX_DESCRIPTION_BYTES: usize = 16 * 1024;
pub const MAX_NOTE_BYTES: usize = 4 * 1024;
pub const MAX_VCL_ENTRIES: usize = 100;

const AGENT_ROSTER: [(&str, &str, &str); 20] = [
    ("Codex_01_Alice", "Alice", "Coordinator"),
    ("Codex_02_Catherine", "Catherine", "Research"),
    ("Codex_03_Elena", "Elena", "Analysis"),
    ("Codex_04_Fiona", "Fiona", "Review"),
    ("Codex_05_Grace", "Grace", "Writing"),
    ("Codex_06_Helen", "Helen", "Planning"),
    ("Codex_07_Iris", "Iris", "Design"),
    ("Codex_08_Julia", "Julia", "Research"),
    ("Codex_09_Kate", "Kate", "Synthesis"),
    ("Codex_10_Lily", "Lily", "Evidence"),
    ("Codex_11_Mia", "Mia", "Implementation"),
    ("Codex_12_Nora", "Nora", "Quality"),
    ("Codex_13_Olivia", "Olivia", "Risk"),
    ("Codex_14_Penny", "Penny", "Documentation"),
    ("Codex_15_Quinn", "Quinn", "Testing"),
    ("Codex_16_Ruby", "Ruby", "Operations"),
    ("Codex_17_Sophie", "Sophie", "Analysis"),
    ("Codex_18_Tessa", "Tessa", "Review"),
    ("Codex_19_Ursula", "Ursula", "Integration"),
    ("Codex_20_Vivian", "Vivian", "Facilitation"),
];

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentCard {
    pub agent_id: String,
    pub name: String,
    pub role: String,
    pub bio: String,
    pub social_capacity: u8,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum GoalStatus {
    Open,
    Archived,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct GoalHistoryEvent {
    pub seq: u64,
    pub kind: String,
    pub agent_id: String,
    pub task_id: Option<String>,
    pub text: String,
    pub timestamp_unix_ms: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct GoalRecord {
    pub goal_id: String,
    pub title: String,
    pub description: String,
    pub owner_agent_id: String,
    pub status: GoalStatus,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    pub tasks: BTreeMap<String, TaskRecord>,
    pub history: Vec<GoalHistoryEvent>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Submitted,
    Processing,
    NeedsInput,
    Completed,
    Failed,
    Canceled,
}

impl TaskStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }

    fn can_transition_to(&self, next: &Self) -> bool {
        if self == next {
            return true;
        }
        match self {
            Self::Submitted => matches!(next, Self::Processing | Self::Failed | Self::Canceled),
            Self::Processing => matches!(
                next,
                Self::NeedsInput | Self::Completed | Self::Failed | Self::Canceled
            ),
            Self::NeedsInput => matches!(
                next,
                Self::Processing | Self::Completed | Self::Failed | Self::Canceled
            ),
            Self::Completed | Self::Failed | Self::Canceled => false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct TaskRecord {
    pub task_id: String,
    pub goal_id: String,
    pub title: String,
    pub description: String,
    pub status: TaskStatus,
    pub assignee_agent_id: String,
    pub author_agent_id: String,
    pub depends_on: Vec<String>,
    pub notes: Vec<String>,
    pub vcl: Vec<String>,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentMemoryEntry {
    pub kind: String,
    pub goal_id: Option<String>,
    pub task_id: Option<String>,
    pub text: String,
    pub timestamp_unix_ms: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AppSettings {
    pub max_concurrent: usize,
    pub social_responder: bool,
    pub max_reply_rounds: u8,
    pub max_broadcast_responders: usize,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            max_concurrent: 4,
            social_responder: true,
            max_reply_rounds: 2,
            max_broadcast_responders: 4,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Default, PartialEq)]
pub struct SettingsUpdate {
    pub max_concurrent: Option<usize>,
    pub social_responder: Option<bool>,
    pub max_reply_rounds: Option<u8>,
    pub max_broadcast_responders: Option<usize>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct StoreDocument {
    pub schema_version: String,
    pub agents: BTreeMap<String, AgentCard>,
    pub teams: BTreeMap<String, WorkflowTemplate>,
    pub goals: BTreeMap<String, GoalRecord>,
    pub agent_memory: BTreeMap<String, Vec<AgentMemoryEntry>>,
    pub inbox_read_cursors: BTreeMap<String, u64>,
    pub resolved_agent_ids: BTreeSet<String>,
    pub active_agent_ids: Vec<String>,
    pub active_team_id: Option<String>,
    pub settings: AppSettings,
    pub next_goal_seq: u64,
    pub next_task_seq: u64,
}

impl Default for StoreDocument {
    fn default() -> Self {
        let agents = default_agents();
        let resolved_agent_ids = agents.keys().cloned().collect();
        let teams = default_teams(&agents);
        Self {
            schema_version: STORE_SCHEMA_VERSION.to_owned(),
            agents,
            teams,
            goals: BTreeMap::new(),
            agent_memory: BTreeMap::new(),
            inbox_read_cursors: BTreeMap::new(),
            resolved_agent_ids,
            active_agent_ids: Vec::new(),
            active_team_id: None,
            settings: AppSettings::default(),
            next_goal_seq: 1,
            next_task_seq: 1,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct GoalSummary {
    pub goal_id: String,
    pub title: String,
    pub description: String,
    pub owner_agent_id: String,
    pub status: GoalStatus,
    pub task_count: usize,
    pub created_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct TaskUpdate {
    pub status: Option<TaskStatus>,
    pub assignee_agent_id: Option<String>,
    pub note: Option<String>,
    pub author_agent_id: String,
}

#[derive(Debug)]
pub struct AppError {
    pub status: u16,
    pub code: String,
    pub message: String,
}

impl AppError {
    pub fn new(status: u16, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(400, "bad_request", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(404, "not_found", message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(409, "conflict", message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(500, "internal_error", message)
    }

    pub fn storage(message: impl Into<String>) -> Self {
        Self::new(500, "storage_error", message)
    }

    pub fn capacity(message: impl Into<String>) -> Self {
        Self::new(413, "capacity_exceeded", message)
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for AppError {}

pub struct AppStore {
    path: PathBuf,
    document: Mutex<StoreDocument>,
}

impl AppStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, AppError> {
        let root = root.as_ref();
        fs::create_dir_all(root)
            .map_err(|error| AppError::storage(format!("cannot create data directory: {error}")))?;
        let path = root.join("workspace.json");
        let mut document = if path.exists() {
            let metadata = fs::metadata(&path)
                .map_err(|error| AppError::storage(format!("cannot inspect workspace: {error}")))?;
            if metadata.len() > MAX_STORE_BYTES as u64 {
                return Err(AppError::capacity("workspace file exceeds 16 MiB"));
            }
            let mut source = String::new();
            OpenOptions::new()
                .read(true)
                .open(&path)
                .and_then(|mut file| file.read_to_string(&mut source))
                .map_err(|error| AppError::storage(format!("cannot read workspace: {error}")))?;
            serde_json::from_str::<StoreDocument>(&source)
                .map_err(|error| AppError::storage(format!("workspace JSON is invalid: {error}")))?
        } else {
            StoreDocument::default()
        };
        if document.schema_version != STORE_SCHEMA_VERSION {
            return Err(AppError::storage(format!(
                "unsupported workspace schema {}",
                document.schema_version
            )));
        }
        if document.agents.is_empty() {
            document.agents = default_agents();
        }
        if !document.teams.contains_key("parallel") {
            let default = StoreDocument::default();
            document
                .teams
                .insert("parallel".to_owned(), default.teams["parallel"].clone());
        }
        let store = Self {
            path,
            document: Mutex::new(document),
        };
        if !store.path.exists() {
            let document = store.snapshot()?;
            store.persist(&document)?;
        }
        Ok(store)
    }

    pub fn snapshot(&self) -> Result<StoreDocument, AppError> {
        self.document
            .lock()
            .map(|document| document.clone())
            .map_err(|_| AppError::internal("workspace lock is poisoned"))
    }

    pub fn transaction<T>(
        &self,
        operation: impl FnOnce(&mut StoreDocument) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
        let mut document = self
            .document
            .lock()
            .map_err(|_| AppError::internal("workspace lock is poisoned"))?;
        let previous = document.clone();
        let output = match operation(&mut document) {
            Ok(output) => output,
            Err(error) => {
                *document = previous;
                return Err(error);
            }
        };
        if let Err(error) = self.persist(&document) {
            *document = previous;
            return Err(error);
        }
        Ok(output)
    }

    fn persist(&self, document: &StoreDocument) -> Result<(), AppError> {
        let bytes = serde_json::to_vec_pretty(document)
            .map_err(|error| AppError::storage(format!("workspace JSON encode failed: {error}")))?;
        if bytes.len() > MAX_STORE_BYTES {
            return Err(AppError::capacity("workspace file exceeds 16 MiB"));
        }
        let temporary = self.path.with_extension("json.tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| {
                AppError::storage(format!("cannot create workspace temp file: {error}"))
            })?;
        if let Err(error) = file.write_all(&bytes).and_then(|()| file.sync_all()) {
            let _ = fs::remove_file(&temporary);
            return Err(AppError::storage(format!(
                "cannot write workspace: {error}"
            )));
        }
        drop(file);
        if let Err(error) = fs::rename(&temporary, &self.path) {
            let _ = fs::remove_file(&temporary);
            return Err(AppError::storage(format!(
                "cannot commit workspace: {error}"
            )));
        }
        Ok(())
    }
}

impl StoreDocument {
    pub fn default_team(&self) -> &WorkflowTemplate {
        self.teams
            .get("parallel")
            .expect("default team is inserted when the store is opened")
    }

    pub fn agent_id_set(&self) -> HashSet<String> {
        self.agents.keys().cloned().collect()
    }

    pub fn goal_summaries(&self) -> Vec<GoalSummary> {
        self.goals
            .values()
            .map(|goal| GoalSummary {
                goal_id: goal.goal_id.clone(),
                title: goal.title.clone(),
                description: goal.description.clone(),
                owner_agent_id: goal.owner_agent_id.clone(),
                status: goal.status,
                task_count: goal.tasks.len(),
                created_at_unix_ms: goal.created_at_unix_ms,
                updated_at_unix_ms: goal.updated_at_unix_ms,
            })
            .collect()
    }
}

pub fn default_agents() -> BTreeMap<String, AgentCard> {
    AGENT_ROSTER
        .iter()
        .map(|(agent_id, name, role)| {
            let id = (*agent_id).to_owned();
            (
                id.clone(),
                AgentCard {
                    agent_id: id,
                    name: (*name).to_owned(),
                    role: (*role).to_owned(),
                    bio: "Local coordination profile. No LLM backend is bound in this standalone arsenal.".to_owned(),
                    social_capacity: 40,
                },
            )
        })
        .collect()
}

pub fn create_goal(
    document: &mut StoreDocument,
    title: &str,
    description: &str,
    owner_agent_id: &str,
    requested_id: Option<&str>,
) -> Result<GoalRecord, AppError> {
    let title = normalize_text(title, "goal title", MAX_TITLE_BYTES)?;
    validate_text(description, "goal description", MAX_DESCRIPTION_BYTES)?;
    let description = description.to_owned();
    if document.goals.len() >= MAX_GOALS {
        return Err(AppError::capacity("goal limit reached"));
    }
    if !owner_agent_id.is_empty()
        && owner_agent_id != "user"
        && owner_agent_id != "portal"
        && !document.agents.contains_key(owner_agent_id)
    {
        return Err(AppError::bad_request(
            "goal owner is not a registered agent",
        ));
    }
    let goal_id = match requested_id {
        Some(id) => {
            let id = validate_slug(id)?;
            if document.goals.contains_key(&id) {
                return Err(AppError::conflict(format!("goal {id} already exists")));
            }
            id
        }
        None => {
            let base = slugify(&title, "goal");
            let mut candidate = base.clone();
            while document.goals.contains_key(&candidate) {
                candidate = format!("{base}-{}", document.next_goal_seq);
                document.next_goal_seq = document.next_goal_seq.saturating_add(1);
            }
            candidate
        }
    };
    let now = now_unix_ms()?;
    let mut goal = GoalRecord {
        goal_id: goal_id.clone(),
        title,
        description,
        owner_agent_id: owner_agent_id.to_owned(),
        status: GoalStatus::Open,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        tasks: BTreeMap::new(),
        history: Vec::new(),
    };
    let event_text = goal.title.clone();
    append_goal_event(
        &mut goal,
        "goal_created",
        if owner_agent_id.is_empty() {
            "user"
        } else {
            owner_agent_id
        },
        None,
        event_text,
    )?;
    document.goals.insert(goal_id, goal.clone());
    Ok(goal)
}

pub fn create_task(
    document: &mut StoreDocument,
    goal_id: &str,
    title: &str,
    description: &str,
    assignee_agent_id: &str,
    author_agent_id: &str,
    depends_on: Vec<String>,
) -> Result<TaskRecord, AppError> {
    let title = normalize_text(title, "task title", MAX_TITLE_BYTES)?;
    validate_text(description, "task description", MAX_DESCRIPTION_BYTES)?;
    let description = description.to_owned();
    let author = if author_agent_id.is_empty() {
        "user"
    } else {
        author_agent_id
    };
    if author != "user" && author != "portal" && !document.agents.contains_key(author) {
        return Err(AppError::bad_request("task author is not registered"));
    }
    if !assignee_agent_id.is_empty() && !document.agents.contains_key(assignee_agent_id) {
        return Err(AppError::bad_request("task assignee is not registered"));
    }
    let goal = document
        .goals
        .get_mut(goal_id)
        .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
    if goal.status != GoalStatus::Open {
        return Err(AppError::conflict("cannot add tasks to an archived goal"));
    }
    if goal.tasks.len() >= MAX_TASKS_PER_GOAL {
        return Err(AppError::capacity("task limit for this goal reached"));
    }
    let dependency_set: HashSet<_> = depends_on.iter().cloned().collect();
    if dependency_set.len() != depends_on.len() {
        return Err(AppError::bad_request(
            "task dependencies contain duplicates",
        ));
    }
    if depends_on
        .iter()
        .any(|dependency| !goal.tasks.contains_key(dependency))
    {
        return Err(AppError::bad_request(
            "task dependencies must reference existing tasks in this goal",
        ));
    }
    let task_id = format!("task-{:06}", document.next_task_seq);
    document.next_task_seq = document.next_task_seq.saturating_add(1);
    let now = now_unix_ms()?;
    let task = TaskRecord {
        task_id: task_id.clone(),
        goal_id: goal_id.to_owned(),
        title,
        description,
        status: TaskStatus::Submitted,
        assignee_agent_id: assignee_agent_id.to_owned(),
        author_agent_id: author.to_owned(),
        depends_on,
        notes: Vec::new(),
        vcl: vec![format!("{now}: created by {author}")],
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
    };
    let event_text = task.title.clone();
    goal.tasks.insert(task_id.clone(), task.clone());
    goal.updated_at_unix_ms = now;
    append_goal_event(goal, "task_created", author, Some(task_id), event_text)?;
    Ok(task)
}

pub fn update_task(
    document: &mut StoreDocument,
    goal_id: &str,
    task_id: &str,
    update: TaskUpdate,
) -> Result<TaskRecord, AppError> {
    if update.author_agent_id != "user"
        && update.author_agent_id != "portal"
        && !document.agents.contains_key(&update.author_agent_id)
    {
        return Err(AppError::bad_request(
            "task update author is not registered",
        ));
    }
    if let Some(assignee) = update.assignee_agent_id.as_deref() {
        if !assignee.is_empty() && !document.agents.contains_key(assignee) {
            return Err(AppError::bad_request("task assignee is not registered"));
        }
    }
    if let Some(note) = update.note.as_deref() {
        validate_text(note, "task note", MAX_NOTE_BYTES)?;
    }
    let goal = document
        .goals
        .get_mut(goal_id)
        .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
    let task = goal
        .tasks
        .get_mut(task_id)
        .ok_or_else(|| AppError::not_found(format!("task {task_id} was not found")))?;
    if let Some(next) = update.status.as_ref() {
        if !task.status.can_transition_to(next) {
            return Err(AppError::conflict(format!(
                "task cannot transition from {:?} to {:?}",
                task.status, next
            )));
        }
    }
    if let Some(next) = update.status.clone() {
        task.status = next;
    }
    if let Some(assignee) = update.assignee_agent_id {
        task.assignee_agent_id = assignee;
    }
    let now = now_unix_ms()?;
    task.updated_at_unix_ms = now;
    let mut vcl = format!("{now}: {}", update.author_agent_id);
    if let Some(note) = update.note {
        if !note.is_empty() {
            task.notes
                .push(format!("{now} ({}): {note}", update.author_agent_id));
            vcl.push_str(&format!(" — note: {note}"));
        }
    }
    if let Some(status) = update.status {
        vcl.push_str(&format!(" → status {status:?}"));
    }
    if !task.assignee_agent_id.is_empty() {
        vcl.push_str(&format!(" → assignee {}", task.assignee_agent_id));
    }
    task.vcl.push(vcl);
    trim_oldest(&mut task.vcl, MAX_VCL_ENTRIES);
    let updated = task.clone();
    let event_text = format!("Task {} updated to {:?}", updated.title, updated.status);
    goal.updated_at_unix_ms = now;
    append_goal_event(
        goal,
        "task_updated",
        &update.author_agent_id,
        Some(task_id.to_owned()),
        event_text,
    )?;
    Ok(updated)
}

pub fn append_goal_event(
    goal: &mut GoalRecord,
    kind: &str,
    agent_id: &str,
    task_id: Option<String>,
    text: String,
) -> Result<(), AppError> {
    if kind.trim().is_empty() {
        return Err(AppError::bad_request("goal history event kind is required"));
    }
    let seq = goal
        .history
        .last()
        .map_or(1, |event| event.seq.saturating_add(1));
    goal.history.push(GoalHistoryEvent {
        seq,
        kind: kind.to_owned(),
        agent_id: agent_id.to_owned(),
        task_id,
        text: text.chars().take(2_000).collect(),
        timestamp_unix_ms: now_unix_ms()?,
    });
    trim_oldest(&mut goal.history, MAX_GOAL_HISTORY);
    goal.updated_at_unix_ms = now_unix_ms()?;
    Ok(())
}

fn default_team(agents: &BTreeMap<String, AgentCard>) -> WorkflowTemplate {
    WorkflowTemplate {
        version: 1,
        id: "parallel".to_owned(),
        name: "Parallel (all 20 agents)".to_owned(),
        agents: agents.keys().cloned().collect(),
        edges: Vec::new(),
        positions: BTreeMap::<String, WorkflowPosition>::new(),
    }
}

fn default_teams(agents: &BTreeMap<String, AgentCard>) -> BTreeMap<String, WorkflowTemplate> {
    BTreeMap::from([("parallel".to_owned(), default_team(agents))])
}

pub(crate) fn now_unix_ms() -> Result<u64, AppError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| AppError::internal("system clock is before the Unix epoch"))?
        .as_millis()
        .try_into()
        .map_err(|_| AppError::internal("system timestamp exceeds its storage range"))
}

fn normalize_text(value: &str, field: &str, max_bytes: usize) -> Result<String, AppError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(AppError::bad_request(format!("{field} is required")));
    }
    validate_text(value, field, max_bytes)?;
    Ok(value.to_owned())
}

fn validate_text(value: &str, field: &str, max_bytes: usize) -> Result<(), AppError> {
    if value.len() > max_bytes {
        return Err(AppError::capacity(format!(
            "{field} exceeds {max_bytes} bytes"
        )));
    }
    if value.chars().any(|character| character == '\0') {
        return Err(AppError::bad_request(format!(
            "{field} contains a NUL character"
        )));
    }
    Ok(())
}

fn validate_slug(value: &str) -> Result<String, AppError> {
    let valid = !value.is_empty()
        && value.len() <= 64
        && value.as_bytes()[0].is_ascii_lowercase()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"_-".contains(&byte)
        });
    if !valid {
        return Err(AppError::bad_request(
            "ID must be a lowercase slug (1-64 characters)",
        ));
    }
    Ok(value.to_owned())
}

fn slugify(value: &str, fallback: &str) -> String {
    let mut output = String::new();
    let mut previous_separator = false;
    for character in value.chars() {
        if character.is_ascii_alphanumeric() {
            output.push(character.to_ascii_lowercase());
            previous_separator = false;
        } else if !previous_separator && !output.is_empty() {
            output.push('-');
            previous_separator = true;
        }
    }
    let output = output.trim_matches('-');
    let output = if output.is_empty() { fallback } else { output };
    output.chars().take(64).collect()
}

fn trim_oldest<T>(items: &mut Vec<T>, max: usize) {
    if items.len() > max {
        items.drain(..items.len() - max);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(1);

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!(
                "iws-workspace-test-{}-{}",
                std::process::id(),
                NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed)
            )))
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn workspace_persists_goal_task_assignment_and_history() {
        let directory = TestDirectory::new();
        let store = AppStore::open(&directory.0).expect("workspace should open");
        let goal = store
            .transaction(|document| {
                create_goal(
                    document,
                    "Policy comparison",
                    "Compare two local options.",
                    "user",
                    None,
                )
            })
            .expect("goal should be created");
        let task = store
            .transaction(|document| {
                create_task(
                    document,
                    &goal.goal_id,
                    "Review evidence",
                    "Check the supplied references.",
                    "Codex_01_Alice",
                    "user",
                    Vec::new(),
                )
            })
            .expect("task should be assigned");
        store
            .transaction(|document| {
                update_task(
                    document,
                    &goal.goal_id,
                    &task.task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::Processing),
                        assignee_agent_id: None,
                        note: Some("Dispatched locally.".to_owned()),
                        author_agent_id: "portal".to_owned(),
                    },
                )?;
                update_task(
                    document,
                    &goal.goal_id,
                    &task.task_id,
                    TaskUpdate {
                        status: Some(TaskStatus::NeedsInput),
                        assignee_agent_id: None,
                        note: Some("Awaiting operator review.".to_owned()),
                        author_agent_id: "Codex_01_Alice".to_owned(),
                    },
                )?;
                Ok(())
            })
            .expect("task status transitions should persist");
        drop(store);

        let reopened = AppStore::open(&directory.0).expect("workspace should reopen");
        let persisted = reopened.snapshot().expect("workspace should load");
        let persisted_goal = persisted
            .goals
            .get(&goal.goal_id)
            .expect("goal should remain available");
        let persisted_task = persisted_goal
            .tasks
            .get(&task.task_id)
            .expect("task should remain available");
        assert_eq!(persisted_task.assignee_agent_id, "Codex_01_Alice");
        assert_eq!(persisted_task.status, TaskStatus::NeedsInput);
        assert_eq!(persisted_task.notes.len(), 2);
        assert!(persisted_goal.history.len() >= 4);
    }

    #[test]
    fn task_status_transitions_reject_terminal_reopening() {
        let mut document = StoreDocument::default();
        let goal = create_goal(&mut document, "A goal", "", "user", Some("a-goal"))
            .expect("goal should be created");
        let task = create_task(
            &mut document,
            &goal.goal_id,
            "A task",
            "",
            "Codex_01_Alice",
            "user",
            Vec::new(),
        )
        .expect("task should be created");
        update_task(
            &mut document,
            &goal.goal_id,
            &task.task_id,
            TaskUpdate {
                status: Some(TaskStatus::Processing),
                assignee_agent_id: None,
                note: None,
                author_agent_id: "user".to_owned(),
            },
        )
        .expect("submitted task may enter processing");
        update_task(
            &mut document,
            &goal.goal_id,
            &task.task_id,
            TaskUpdate {
                status: Some(TaskStatus::Completed),
                assignee_agent_id: None,
                note: None,
                author_agent_id: "user".to_owned(),
            },
        )
        .expect("processing task may be marked complete");
        let error = update_task(
            &mut document,
            &goal.goal_id,
            &task.task_id,
            TaskUpdate {
                status: Some(TaskStatus::Processing),
                assignee_agent_id: None,
                note: None,
                author_agent_id: "user".to_owned(),
            },
        )
        .expect_err("terminal tasks must not be reopened");
        assert_eq!(error.status, 409);
    }
}
