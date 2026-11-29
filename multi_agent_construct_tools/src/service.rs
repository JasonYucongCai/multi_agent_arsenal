use crate::bus::{DEFAULT_EVENT_HISTORY, EventBus};
use crate::message::{
    AgentMessage, DEFAULT_MESSAGE_HISTORY, MessageClearScope, MessageDestination, MessageError,
    MessageHub, MessageKind, ReplyGuard, ReplyPolicy,
};
use crate::runtime::{
    AgentAddress, AgentBinding, AgentCompletion, AgentContext, AgentFault, AgentHandler, AgentPool,
    AgentTask, ResolvedTopology,
};
use crate::social::{
    AgentCard, AgentMemoryEntry, AppError, AppSettings, AppStore, GoalHistoryEvent, GoalRecord,
    GoalStatus, GoalSummary, MAX_AGENT_MEMORY, MAX_DESCRIPTION_BYTES, MAX_TEAM_TEMPLATES,
    SettingsUpdate, StoreDocument, TaskRecord, TaskStatus, TaskUpdate, append_goal_event,
    create_goal, create_task, now_unix_ms, update_task,
};
use crate::workflow::{
    StepState, WorkflowCoordinator, WorkflowTemplate, WorkflowValidationReport,
    validate_template_report, validate_template_value,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub const DEFAULT_QUEUE_CAPACITY: usize = 8;
pub const MAX_POLL_LIMIT: usize = 500;
pub const MAX_WORKFLOW_RUNS: usize = 100;
pub const RECURSIVE_GENERATION_SCHEMA: &str = "iws.multi_agent_construct.recursive_generation.v1";
const DEFAULT_RECURSIVE_GENERATION_TASK: &str = "Prepare a local Rust and IPP v0.3.0 scaffold for agent_a2. Do not claim autonomous execution or deployment; mark it for human review.";
const MAX_RECURSIVE_SCAFFOLDS: usize = 100;
const MAX_RECURSIVE_AUDIT_BYTES: u64 = 8 * 1024 * 1024;
const RECURSIVE_SCAFFOLD_REASON: &str = "This action writes a local Rust scaffold and IPP declaration only. It does not run an agent, call an LLM, construct or deploy a recursive engine, or claim autonomous self-improvement.";
const RECURSIVE_INSTRUCTION_UNAVAILABLE: &str = "Live or offline recursive-agent instructions are unavailable because this standalone Arsenal has no recursive agent runtime or LLM binding. Use the local scaffold generator to create a reviewable Rust/IPP draft.";
const RECURSIVE_IPP_TEMPLATE: &str =
    include_str!("../../multi_agent_construct_methodologies/examples/multi_agent_node.ipp.json");

static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentSummary {
    pub agent_id: String,
    pub name: String,
    pub role: String,
    pub bio: String,
    pub social_capacity: u8,
    pub status: String,
    pub pending: usize,
    pub runs_completed: usize,
    pub last_activity: String,
    pub current_task: String,
    pub in_topology: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SwarmStatus {
    pub running: usize,
    pub done: usize,
    pub error: usize,
    pub idle: usize,
    pub needs_input: usize,
    pub total: usize,
    pub agents: Vec<AgentSummary>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ActiveTeam {
    pub team_id: Option<String>,
    pub agent_ids: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct StartRequest {
    pub goal: String,
    pub instructions: String,
    pub goal_id: Option<String>,
    pub team_id: Option<String>,
    pub agent_ids: Option<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct StartResult {
    pub ok: bool,
    pub run_id: String,
    pub goal_id: String,
    pub agents: Vec<String>,
    pub initial_agents: Vec<String>,
    pub template_id: Option<String>,
    pub started: Vec<String>,
    pub rejected: Vec<Value>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct RecursiveScaffoldManifest {
    pub schema_version: String,
    pub agent_id: String,
    pub parent_agent_id: String,
    pub level: u32,
    pub status: String,
    pub task: String,
    pub ipp_node_id: String,
    pub created_at_unix_ms: u64,
    pub ipp_validation_status: String,
    pub ipp_digest_sha256: Option<String>,
    pub scaffold_digest_sha256: String,
    pub files: Vec<String>,
}

#[derive(Clone, Debug)]
enum ReplyDelivery {
    Agent(String),
    Board,
}

#[derive(Clone, Debug)]
struct TaskReference {
    goal_id: Option<String>,
    task_id: Option<String>,
    agent_id: String,
    run_id: Option<String>,
    reply_to: Option<ReplyDelivery>,
    reply_depth: u8,
}

struct ActiveRun {
    goal_id: String,
    instructions: String,
    template_id: Option<String>,
    template: Option<WorkflowTemplate>,
    coordinator: Option<WorkflowCoordinator>,
    task_by_agent: BTreeMap<String, String>,
    pending_agents: HashSet<String>,
    stopping: bool,
    logged_skips: HashSet<String>,
}

struct ServiceControl {
    active_runs: BTreeMap<String, ActiveRun>,
    requests: HashMap<String, TaskReference>,
    inflight: BTreeMap<String, usize>,
    reply_guard: ReplyGuard,
    responder_cursors: BTreeMap<String, u64>,
    responder_paused: bool,
}

pub struct MultiAgentService {
    store: AppStore,
    messages: MessageHub,
    bus: EventBus,
    pool: AgentPool,
    control: Mutex<ServiceControl>,
    recursive_generation_lock: Mutex<()>,
    instance_id: String,
    data_dir: PathBuf,
    recursive_output_dir: PathBuf,
}

struct LocalAgentHandler {
    profile: AgentCard,
}

impl AgentHandler for LocalAgentHandler {
    fn handle(&self, task: &AgentTask, context: &AgentContext) -> Result<String, AgentFault> {
        context
            .emit(
                "local_agent_received",
                Some(task.request_id.clone()),
                json!({"task_id": task.task_id, "role": self.profile.role}),
            )
            .map_err(|error| AgentFault::new("audit_failed", error.to_string()))?;
        Ok(format!(
            "{} ({}) recorded this coordination task: {}. This is a local acknowledgement only; no LLM backend is attached, and substantive work requires human review.",
            self.profile.name,
            self.profile.role,
            truncate(&task.text, 500)
        ))
    }
}

impl MultiAgentService {
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, AppError> {
        Self::open_with_recursive_output(
            data_dir,
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("runtime")
                .join("recursive_agents"),
        )
    }

    pub(crate) fn open_with_recursive_output(
        data_dir: impl AsRef<Path>,
        recursive_output_dir: impl AsRef<Path>,
    ) -> Result<Self, AppError> {
        let data_dir = data_dir.as_ref().to_path_buf();
        let recursive_output_dir = recursive_output_dir.as_ref().to_path_buf();
        let store = AppStore::open(&data_dir)?;
        let document = store.snapshot()?;
        let agent_ids = document.agents.keys().cloned().collect::<Vec<_>>();
        let messages = MessageHub::open(
            agent_ids.clone(),
            DEFAULT_MESSAGE_HISTORY,
            data_dir.join("chat").join("board.jsonl"),
        )
        .map_err(|error| AppError::storage(error.to_string()))?;
        let bus = EventBus::with_capacity(DEFAULT_EVENT_HISTORY)
            .map_err(|error| AppError::internal(error.to_string()))?;

        let addresses: BTreeMap<String, AgentAddress> = document
            .agents
            .keys()
            .map(|agent_id| {
                (
                    agent_id.clone(),
                    AgentAddress {
                        node_id: format!("iws.local.{agent_id}"),
                        channel_id: "chat_stream".to_owned(),
                    },
                )
            })
            .collect();
        for agent_id in &document.resolved_agent_ids {
            if !addresses.contains_key(agent_id) {
                return Err(AppError::internal(format!(
                    "saved topology references unknown agent {agent_id}"
                )));
            }
        }
        let bindings = document
            .agents
            .values()
            .map(|profile| {
                AgentBinding::new(
                    profile.agent_id.clone(),
                    addresses
                        .get(&profile.agent_id)
                        .cloned()
                        .expect("address map is built from the agent registry"),
                    Arc::new(LocalAgentHandler {
                        profile: profile.clone(),
                    }),
                )
            })
            .collect();
        let topology = ResolvedTopology::new(
            document
                .resolved_agent_ids
                .iter()
                .filter_map(|agent_id| addresses.get(agent_id).cloned()),
        );
        let pool = AgentPool::new(
            bindings,
            topology,
            document.settings.max_concurrent,
            DEFAULT_QUEUE_CAPACITY,
            bus.clone(),
            messages.clone(),
        )
        .map_err(|error| AppError::internal(error.to_string()))?;
        let reply_guard = ReplyGuard::new(ReplyPolicy {
            max_reply_rounds: document.settings.max_reply_rounds,
            max_broadcast_responders: document.settings.max_broadcast_responders,
            max_tracked_messages: 2_000,
        })
        .map_err(|error| AppError::internal(error.to_string()))?;
        let last_message_id = messages
            .last_message_id()
            .map_err(|error| AppError::internal(error.to_string()))?;
        let responder_cursors = agent_ids
            .into_iter()
            .map(|agent_id| (agent_id, last_message_id))
            .collect();
        let instance_id = format!("{}-{}", std::process::id(), now_unix_ms()?);
        let service = Self {
            store,
            messages,
            bus,
            pool,
            control: Mutex::new(ServiceControl {
                active_runs: BTreeMap::new(),
                requests: HashMap::new(),
                inflight: BTreeMap::new(),
                reply_guard,
                responder_cursors,
                responder_paused: false,
            }),
            recursive_generation_lock: Mutex::new(()),
            instance_id,
            data_dir,
            recursive_output_dir,
        };
        service.emit("service_started", "portal", None, json!({"mode": "local"}))?;
        Ok(service)
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn health(&self) -> Value {
        json!({
            "ok": true,
            "service": "iws-multi-agent-construct",
            "ipp_version": "0.3.0",
            "instance_id": self.instance_id,
            "mode": "standalone-local",
            "agentic_backend": "none",
            "agent_count": self.pool.agent_ids().len()
        })
    }

    pub fn recursive_generation_status(&self) -> Result<Value, AppError> {
        let _guard = self
            .recursive_generation_lock
            .lock()
            .map_err(|_| AppError::internal("recursive generation lock is poisoned"))?;
        let chain = self.read_recursive_scaffolds()?;
        let parent_agent_id = chain
            .last()
            .map_or_else(|| "agent_a1".to_owned(), |agent| agent.agent_id.clone());
        let target_agent_id = next_recursive_agent_id(&parent_agent_id)?;
        let default_task = if target_agent_id == "agent_a2" {
            DEFAULT_RECURSIVE_GENERATION_TASK.to_owned()
        } else {
            format!(
                "Prepare a local Rust and IPP v0.3.0 scaffold for {target_agent_id}. Do not claim autonomous execution or deployment; mark it for human review."
            )
        };
        Ok(json!({
            "schema_version": RECURSIVE_GENERATION_SCHEMA,
            "feature": "recursive_agent_generation",
            "status": "local_scaffold_only",
            "available": true,
            "generator": "deterministic_rust_scaffold",
            "agentic_backend": "none",
            "autonomous_self_improvement": false,
            "runtime_executable": false,
            "chain": chain,
            "count": chain.len(),
            "default_parent_agent_id": parent_agent_id,
            "default_target_agent_id": target_agent_id,
            "default_task": default_task,
            "stages": [
                {"name": "plan", "status": "local"},
                {"name": "generate", "status": "local_scaffold"},
                {"name": "construct", "status": "manual_review_required"},
                {"name": "evaluate", "status": "not_run"},
                {"name": "test", "status": "not_run"},
                {"name": "improve", "status": "not_supported"},
                {"name": "deploy", "status": "not_supported"}
            ],
            "reason": RECURSIVE_SCAFFOLD_REASON,
            "output_area": self.recursive_output_display()
        }))
    }

    pub fn recursive_chain(&self) -> Result<Value, AppError> {
        let _guard = self
            .recursive_generation_lock
            .lock()
            .map_err(|_| AppError::internal("recursive generation lock is poisoned"))?;
        let agents = self.read_recursive_scaffolds()?;
        Ok(json!({
            "ok": true,
            "available": true,
            "agent_runtime_available": false,
            "mode": "local_scaffold_only",
            "agents": agents,
            "count": agents.len(),
            "reason": RECURSIVE_SCAFFOLD_REASON
        }))
    }

    pub fn recursive_generation_audit(&self) -> Result<Value, AppError> {
        let _guard = self
            .recursive_generation_lock
            .lock()
            .map_err(|_| AppError::internal("recursive generation lock is poisoned"))?;
        let Some(output_root) = self.resolve_recursive_output_dir(false)? else {
            return Ok(json!({"records": [], "count": 0}));
        };
        let records = read_recursive_generation_audit(&output_root)?;
        Ok(json!({"records": records, "count": records.len()}))
    }

    pub fn verify_recursive_scaffold(&self, agent_id: &str) -> Result<Value, AppError> {
        recursive_agent_level(agent_id)?;
        let _guard = self
            .recursive_generation_lock
            .lock()
            .map_err(|_| AppError::internal("recursive generation lock is poisoned"))?;
        let chain = self.read_recursive_scaffolds()?;
        let manifest = chain
            .iter()
            .find(|agent| agent.agent_id == agent_id)
            .ok_or_else(|| AppError::not_found(format!("scaffold {agent_id} was not found")))?;
        let output_root = self.resolve_recursive_output_dir(false)?.ok_or_else(|| {
            AppError::not_found("recursive scaffold output directory was not found")
        })?;
        let files = read_recursive_scaffold_files(&output_root, manifest)?;
        let scaffold_digest = digest_scaffold_files(&files);
        let ipp_source = std::str::from_utf8(
            files
                .get(&format!("{agent_id}.ipp.json"))
                .ok_or_else(|| AppError::storage("scaffold IPP file is missing"))?,
        )
        .map_err(|error| AppError::storage(format!("scaffold IPP is not UTF-8: {error}")))?;
        let ipp_report = crate::ipp::validate_ipp_document(ipp_source).map_err(|error| {
            AppError::storage(format!("scaffold IPP cannot be validated: {error}"))
        })?;
        let audit_records = read_recursive_generation_audit(&output_root)?;
        let task_digest = format!("{:x}", Sha256::digest(manifest.task.as_bytes()));
        let audited = audit_records.iter().any(|record| {
            record.get("agent_id").and_then(Value::as_str) == Some(agent_id)
                && record.get("parent_agent_id").and_then(Value::as_str)
                    == Some(manifest.parent_agent_id.as_str())
                && record.get("task_sha256").and_then(Value::as_str) == Some(task_digest.as_str())
                && record.get("scaffold_digest_sha256").and_then(Value::as_str)
                    == Some(scaffold_digest.as_str())
        });
        let digest_valid = scaffold_digest == manifest.scaffold_digest_sha256;
        let ipp_valid = ipp_report.status == crate::ipp::ConstructionStatus::Conditional;
        Ok(json!({
            "schema_version": RECURSIVE_GENERATION_SCHEMA,
            "agent_id": agent_id,
            "status": if digest_valid && ipp_valid && audited { "conditional" } else { "rejected" },
            "activated": false,
            "runtime_registered": false,
            "checks": [
                {"name": "source_file_manifest", "status": "satisfied"},
                {"name": "scaffold_sha256", "status": if digest_valid { "satisfied" } else { "rejected" }},
                {"name": "ipp_v0_3_0", "status": if ipp_valid { "conditional" } else { "rejected" }},
                {"name": "generation_audit", "status": if audited { "satisfied" } else { "rejected" }}
            ],
            "ipp_validation_status": ipp_report.status,
            "ipp_digest_sha256": ipp_report.digest_sha256,
            "scaffold_digest_sha256": scaffold_digest,
            "reason": "Static scaffold checks only; no agent runtime, LLM execution, or deployment is verified."
        }))
    }

    pub fn diff_recursive_scaffolds(
        &self,
        agent_a: &str,
        agent_b: &str,
    ) -> Result<Value, AppError> {
        recursive_agent_level(agent_a)?;
        recursive_agent_level(agent_b)?;
        if agent_a == agent_b {
            return Err(AppError::bad_request(
                "choose two different recursive scaffold IDs",
            ));
        }
        let _guard = self
            .recursive_generation_lock
            .lock()
            .map_err(|_| AppError::internal("recursive generation lock is poisoned"))?;
        let chain = self.read_recursive_scaffolds()?;
        let manifest_a = chain
            .iter()
            .find(|agent| agent.agent_id == agent_a)
            .ok_or_else(|| AppError::not_found(format!("scaffold {agent_a} was not found")))?;
        let manifest_b = chain
            .iter()
            .find(|agent| agent.agent_id == agent_b)
            .ok_or_else(|| AppError::not_found(format!("scaffold {agent_b} was not found")))?;
        let output_root = self.resolve_recursive_output_dir(false)?.ok_or_else(|| {
            AppError::not_found("recursive scaffold output directory was not found")
        })?;
        let raw_files_a = read_recursive_scaffold_files(&output_root, manifest_a)?;
        let raw_files_b = read_recursive_scaffold_files(&output_root, manifest_b)?;
        let files_a = normalize_recursive_diff_files(manifest_a, raw_files_a);
        let files_b = normalize_recursive_diff_files(manifest_b, raw_files_b);
        let files = files_a
            .keys()
            .chain(files_b.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        let comparisons = files
            .into_iter()
            .map(|path| {
                let left = files_a.get(&path);
                let right = files_b.get(&path);
                let identical = left.is_some() && left == right;
                json!({
                    "path": path,
                    "status": if identical { "identical" } else if left.is_none() { "only_in_b" } else if right.is_none() { "only_in_a" } else { "different" },
                    "sha256_a": left.map(|bytes| format!("{:x}", Sha256::digest(bytes))),
                    "sha256_b": right.map(|bytes| format!("{:x}", Sha256::digest(bytes)))
                })
            })
            .collect::<Vec<_>>();
        let different_count = comparisons
            .iter()
            .filter(|item| item["status"] != "identical")
            .count();
        Ok(json!({
            "agent_a": agent_a,
            "agent_b": agent_b,
            "identical": comparisons.len() - different_count,
            "different": different_count,
            "files": comparisons,
            "runtime_comparison": false,
            "reason": "Compares generated scaffold artifacts only; neither scaffold is an active agent."
        }))
    }

    fn recursive_output_display(&self) -> String {
        self.recursive_output_dir
            .strip_prefix(Path::new(env!("CARGO_MANIFEST_DIR")))
            .unwrap_or(&self.recursive_output_dir)
            .display()
            .to_string()
    }

    pub fn request_recursive_generation(
        &self,
        parent_agent_id: &str,
        task: &str,
    ) -> Result<Value, AppError> {
        let parent_level = recursive_agent_level(parent_agent_id)?;
        validate_recursive_task(task)?;
        if parent_level >= MAX_RECURSIVE_SCAFFOLDS as u32 {
            return Err(AppError::capacity(
                "recursive scaffold level exceeds the configured limit",
            ));
        }
        let target_level = parent_level + 1;
        let target_agent_id = format!("agent_a{target_level}");
        let _guard = self
            .recursive_generation_lock
            .lock()
            .map_err(|_| AppError::internal("recursive generation lock is poisoned"))?;
        let chain = self.read_recursive_scaffolds()?;
        if chain.len() >= MAX_RECURSIVE_SCAFFOLDS {
            return Err(AppError::capacity(
                "recursive scaffold limit reached; review or archive generated scaffolds",
            ));
        }
        if parent_level > 1 && !chain.iter().any(|agent| agent.agent_id == parent_agent_id) {
            return Err(AppError::not_found(format!(
                "parent scaffold {parent_agent_id} was not found"
            )));
        }
        let output_root = self.resolve_recursive_output_dir(true)?.ok_or_else(|| {
            AppError::internal("recursive scaffold output directory was not created")
        })?;
        self.generate_recursive_scaffold(&output_root, parent_agent_id, &target_agent_id, task)
    }

    pub fn request_recursive_instruction(
        &self,
        agent_id: &str,
        task: &str,
    ) -> Result<Value, AppError> {
        recursive_agent_level(agent_id)?;
        validate_recursive_task(task)?;
        Err(AppError::new(
            501,
            "recursive_instruction_unavailable",
            RECURSIVE_INSTRUCTION_UNAVAILABLE,
        ))
    }

    fn resolve_recursive_output_dir(&self, create: bool) -> Result<Option<PathBuf>, AppError> {
        let arsenal_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .canonicalize()
            .map_err(|error| AppError::storage(format!("cannot resolve Arsenal root: {error}")))?;
        if !self
            .recursive_output_dir
            .starts_with(Path::new(env!("CARGO_MANIFEST_DIR")))
        {
            return Err(AppError::internal(
                "recursive output path is outside the configured Arsenal",
            ));
        }
        let relative = self
            .recursive_output_dir
            .strip_prefix(Path::new(env!("CARGO_MANIFEST_DIR")))
            .map_err(|_| AppError::internal("recursive output path escaped the Arsenal"))?;
        let mut current = arsenal_root.clone();
        for component in relative.components() {
            current.push(component.as_os_str());
            match fs::symlink_metadata(&current) {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(AppError::storage(format!(
                        "recursive output path contains a symbolic link: {}",
                        current.display()
                    )));
                }
                Ok(metadata) if metadata.is_dir() => {}
                Ok(_) => {
                    return Err(AppError::storage(format!(
                        "recursive output path component is not a directory: {}",
                        current.display()
                    )));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound && create => {
                    fs::create_dir(&current).map_err(|create_error| {
                        AppError::storage(format!(
                            "cannot create recursive output directory {}: {create_error}",
                            current.display()
                        ))
                    })?;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => {
                    return Err(AppError::storage(format!(
                        "cannot inspect recursive output path {}: {error}",
                        current.display()
                    )));
                }
            }
            current = current.canonicalize().map_err(|error| {
                AppError::storage(format!(
                    "cannot resolve recursive output path {}: {error}",
                    current.display()
                ))
            })?;
            if !current.starts_with(&arsenal_root) {
                return Err(AppError::internal(
                    "recursive output path resolves outside the configured Arsenal",
                ));
            }
        }
        Ok(Some(current))
    }

    fn read_recursive_scaffolds(&self) -> Result<Vec<RecursiveScaffoldManifest>, AppError> {
        let Some(output_root) = self.resolve_recursive_output_dir(false)? else {
            return Ok(Vec::new());
        };
        let entries = fs::read_dir(&output_root).map_err(|error| {
            AppError::storage(format!(
                "cannot read recursive scaffold output directory: {error}"
            ))
        })?;
        let mut scaffolds = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| {
                AppError::storage(format!("cannot read recursive output entry: {error}"))
            })?;
            let file_type = entry.file_type().map_err(|error| {
                AppError::storage(format!("cannot inspect recursive output entry: {error}"))
            })?;
            if file_type.is_symlink() {
                return Err(AppError::storage(format!(
                    "recursive output contains a symbolic link: {}",
                    entry.path().display()
                )));
            }
            if !file_type.is_dir() {
                continue;
            }
            let Some(agent_id) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if recursive_agent_level(&agent_id).is_err() {
                continue;
            }
            let manifest_path = entry.path().join("agent.json");
            let metadata = match fs::metadata(&manifest_path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(AppError::storage(format!(
                        "recursive output {agent_id} is incomplete (agent.json is missing)"
                    )));
                }
                Err(error) => {
                    return Err(AppError::storage(format!(
                        "cannot inspect recursive output {agent_id}: {error}"
                    )));
                }
            };
            if metadata.len() > 64 * 1024 {
                return Err(AppError::capacity(format!(
                    "recursive output manifest for {agent_id} exceeds 64 KiB"
                )));
            }
            let manifest_bytes = fs::read(&manifest_path).map_err(|error| {
                AppError::storage(format!(
                    "cannot read recursive output manifest for {agent_id}: {error}"
                ))
            })?;
            let manifest: RecursiveScaffoldManifest = serde_json::from_slice(&manifest_bytes)
                .map_err(|error| {
                    AppError::storage(format!(
                        "recursive output manifest for {agent_id} is invalid: {error}"
                    ))
                })?;
            if manifest.agent_id != agent_id
                || manifest.status != "scaffold_only"
                || manifest.level != recursive_agent_level(&agent_id)?
                || recursive_agent_level(&manifest.parent_agent_id)?.checked_add(1)
                    != Some(manifest.level)
                || manifest.ipp_node_id != format!("iws.recursive.{agent_id}")
                || manifest.ipp_validation_status != "conditional"
                || manifest.ipp_digest_sha256.is_none()
            {
                return Err(AppError::storage(format!(
                    "recursive output manifest identity/status does not match {agent_id}"
                )));
            }
            let expected_files = recursive_scaffold_file_names(&agent_id);
            if manifest.files != expected_files
                || expected_files
                    .iter()
                    .any(|file| !entry.path().join(file).is_file())
            {
                return Err(AppError::storage(format!(
                    "recursive output {agent_id} is incomplete or has an invalid file manifest"
                )));
            }
            let ipp_path = entry.path().join(format!("{agent_id}.ipp.json"));
            let ipp_source = fs::read_to_string(&ipp_path).map_err(|error| {
                AppError::storage(format!("cannot read {agent_id} IPP declaration: {error}"))
            })?;
            if crate::ipp::validate_ipp_document(&ipp_source)
                .map_err(|error| {
                    AppError::storage(format!("{agent_id} IPP declaration is invalid: {error}"))
                })?
                .status
                == crate::ipp::ConstructionStatus::Rejected
            {
                return Err(AppError::storage(format!(
                    "{agent_id} IPP declaration failed validation"
                )));
            }
            scaffolds.push(manifest);
        }
        scaffolds.sort_by_key(|agent| agent.level);
        if scaffolds.len() > MAX_RECURSIVE_SCAFFOLDS {
            return Err(AppError::capacity(
                "recursive scaffold output exceeds the configured chain limit",
            ));
        }
        Ok(scaffolds)
    }

    fn generate_recursive_scaffold(
        &self,
        output_root: &Path,
        parent_agent_id: &str,
        target_agent_id: &str,
        task: &str,
    ) -> Result<Value, AppError> {
        let level = recursive_agent_level(target_agent_id)?;
        let agent_directory = output_root.join(target_agent_id);
        if agent_directory.exists() {
            return Err(AppError::conflict(format!(
                "recursive scaffold {target_agent_id} already exists"
            )));
        }
        let generated_at_unix_ms = now_unix_ms()?;
        let (files, ipp_digest_sha256, scaffold_digest_sha256) =
            build_recursive_scaffold_files(parent_agent_id, target_agent_id, level)?;
        let file_names = recursive_scaffold_file_names(target_agent_id);
        let temporary_directory = output_root.join(format!(
            ".{target_agent_id}.tmp-{}-{generated_at_unix_ms}",
            std::process::id()
        ));
        fs::create_dir(&temporary_directory).map_err(|error| {
            AppError::storage(format!(
                "cannot create temporary recursive scaffold directory: {error}"
            ))
        })?;
        if let Err(error) = write_recursive_scaffold_files(&temporary_directory, &files) {
            let cleanup = fs::remove_dir_all(&temporary_directory);
            if let Err(cleanup_error) = cleanup {
                return Err(AppError::storage(format!(
                    "recursive scaffold write failed ({}) and temporary cleanup failed ({cleanup_error})",
                    error.message
                )));
            }
            return Err(error);
        }

        let manifest = RecursiveScaffoldManifest {
            schema_version: RECURSIVE_GENERATION_SCHEMA.to_owned(),
            agent_id: target_agent_id.to_owned(),
            parent_agent_id: parent_agent_id.to_owned(),
            level,
            status: "scaffold_only".to_owned(),
            task: task.to_owned(),
            ipp_node_id: format!("iws.recursive.{target_agent_id}"),
            created_at_unix_ms: generated_at_unix_ms,
            ipp_validation_status: "conditional".to_owned(),
            ipp_digest_sha256: Some(ipp_digest_sha256.clone()),
            scaffold_digest_sha256: scaffold_digest_sha256.clone(),
            files: file_names.clone(),
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|error| AppError::internal(format!("manifest encode failed: {error}")))?;
        if let Err(error) = write_new_file(&temporary_directory.join("agent.json"), &manifest_bytes)
        {
            let cleanup = fs::remove_dir_all(&temporary_directory);
            if let Err(cleanup_error) = cleanup {
                return Err(AppError::storage(format!(
                    "recursive manifest write failed ({}) and temporary cleanup failed ({cleanup_error})",
                    error.message
                )));
            }
            return Err(error);
        }
        if let Err(error) = fs::rename(&temporary_directory, &agent_directory) {
            let cleanup = fs::remove_dir_all(&temporary_directory);
            if let Err(cleanup_error) = cleanup {
                return Err(AppError::storage(format!(
                    "recursive scaffold commit failed ({error}) and temporary cleanup failed ({cleanup_error})"
                )));
            }
            return Err(AppError::storage(format!(
                "cannot commit recursive scaffold {target_agent_id}: {error}"
            )));
        }

        let output_directory = self.recursive_output_display();
        let audit_record = json!({
            "event": "recursive_scaffold_generated",
            "agent_id": target_agent_id,
            "parent_agent_id": parent_agent_id,
            "level": level,
            "status": "scaffold_only",
            "autonomous_agent_created": false,
            "created_at_unix_ms": generated_at_unix_ms,
            "task_sha256": format!("{:x}", Sha256::digest(task.as_bytes())),
            "ipp_digest_sha256": ipp_digest_sha256,
            "scaffold_digest_sha256": scaffold_digest_sha256,
            "output_directory": format!("{}\\{target_agent_id}", output_directory),
            "files": file_names
        });
        if let Err(error) =
            append_recursive_generation_audit(output_root, &audit_record, target_agent_id)
        {
            let cleanup = fs::remove_dir_all(&agent_directory);
            if let Err(cleanup_error) = cleanup {
                return Err(AppError::storage(format!(
                    "generation audit failed ({}) and committed scaffold cleanup failed ({cleanup_error})",
                    error.message
                )));
            }
            return Err(error);
        }

        Ok(json!({
            "ok": true,
            "status": "scaffold_generated_needs_review",
            "autonomous_agent_created": false,
            "agent_id": target_agent_id,
            "parent_agent_id": parent_agent_id,
            "level": level,
            "ipp_validation_status": "conditional",
            "ipp_digest_sha256": ipp_digest_sha256,
            "scaffold_digest_sha256": scaffold_digest_sha256,
            "output_directory": format!("{}\\{target_agent_id}", output_directory),
            "files": file_names,
            "next_step": "Review the generated Rust scaffold and conditional IPP declaration, then compile it manually. It is not registered or executable as a recursive agent."
        }))
    }

    pub fn list_agents(&self) -> Result<Vec<AgentSummary>, AppError> {
        self.refresh()?;
        let document = self.store.snapshot()?;
        let inflight = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?
            .inflight
            .clone();
        let mut agents = Vec::with_capacity(document.agents.len());
        for profile in document.agents.values() {
            let tasks: Vec<_> = document
                .goals
                .values()
                .flat_map(|goal| goal.tasks.values())
                .filter(|task| task.assignee_agent_id == profile.agent_id)
                .collect();
            let latest = tasks
                .iter()
                .max_by_key(|task| task.updated_at_unix_ms)
                .copied();
            let active_task = tasks
                .iter()
                .find(|task| matches!(task.status, TaskStatus::Submitted | TaskStatus::Processing));
            let awaiting_task = tasks
                .iter()
                .find(|task| task.status == TaskStatus::NeedsInput);
            let pending = inflight.get(&profile.agent_id).copied().unwrap_or_default();
            let status = if pending > 0 || active_task.is_some() {
                "running"
            } else if awaiting_task.is_some() {
                "needs_input"
            } else if latest.is_some_and(|task| task.status == TaskStatus::Completed) {
                "done"
            } else if latest.is_some_and(|task| task.status == TaskStatus::Failed) {
                "error"
            } else {
                "idle"
            };
            agents.push(AgentSummary {
                agent_id: profile.agent_id.clone(),
                name: profile.name.clone(),
                role: profile.role.clone(),
                bio: profile.bio.clone(),
                social_capacity: profile.social_capacity,
                status: status.to_owned(),
                pending,
                runs_completed: tasks
                    .iter()
                    .filter(|task| task.status == TaskStatus::Completed)
                    .count(),
                last_activity: latest.map_or_else(
                    || "idle — ready".to_owned(),
                    |task| format!("{} · {:?}", task.title, task.status),
                ),
                current_task: active_task.map_or_else(String::new, |task| task.title.clone()),
                in_topology: document.resolved_agent_ids.contains(&profile.agent_id),
            });
        }
        Ok(agents)
    }

    pub fn list_teams(&self) -> Result<Vec<WorkflowTemplate>, AppError> {
        Ok(self.store.snapshot()?.teams.into_values().collect())
    }

    pub fn save_team(&self, value: &Value) -> Result<WorkflowTemplate, AppError> {
        let document = self.store.snapshot()?;
        let available = document.agent_id_set();
        let plan = validate_template_value(value, &available)
            .map_err(|errors| AppError::bad_request(errors.join("; ")))?;
        let team = plan.template;
        if team.id == "parallel" {
            return Err(AppError::conflict(
                "the built-in parallel team is read-only",
            ));
        }
        self.store.transaction(|document| {
            if !document.teams.contains_key(&team.id) && document.teams.len() >= MAX_TEAM_TEMPLATES
            {
                return Err(AppError::capacity("team template limit reached"));
            }
            document.teams.insert(team.id.clone(), team.clone());
            if document.active_team_id.as_deref() == Some(team.id.as_str()) {
                document.active_team_id = None;
                document.active_agent_ids.clear();
            }
            Ok(())
        })?;
        self.emit(
            "team_saved",
            "user",
            None,
            json!({"team_id": team.id, "name": team.name}),
        )?;
        Ok(team)
    }

    pub fn validate_team(&self, value: &Value) -> Result<WorkflowValidationReport, AppError> {
        let document = self.store.snapshot()?;
        validate_template_report(value, &document.agent_id_set()).map_err(AppError::internal)
    }

    pub fn delete_team(&self, team_id: &str) -> Result<(), AppError> {
        if team_id == "parallel" {
            return Err(AppError::conflict(
                "the built-in parallel team is read-only",
            ));
        }
        self.store.transaction(|document| {
            document
                .teams
                .remove(team_id)
                .ok_or_else(|| AppError::not_found(format!("team {team_id} was not found")))?;
            if document.active_team_id.as_deref() == Some(team_id) {
                document.active_team_id = None;
                document.active_agent_ids.clear();
            }
            Ok(())
        })?;
        self.emit("team_deleted", "user", None, json!({"team_id": team_id}))?;
        Ok(())
    }

    pub fn active_team(&self) -> Result<ActiveTeam, AppError> {
        let document = self.store.snapshot()?;
        Ok(ActiveTeam {
            team_id: document.active_team_id,
            agent_ids: document.active_agent_ids,
        })
    }

    pub fn activate_team(
        &self,
        team_id: Option<&str>,
        explicit_agent_ids: Option<Vec<String>>,
    ) -> Result<ActiveTeam, AppError> {
        let document = self.store.snapshot()?;
        let (resolved_team_id, agent_ids) = if let Some(team_id) = team_id {
            let team = document
                .teams
                .get(team_id)
                .ok_or_else(|| AppError::not_found(format!("team {team_id} was not found")))?;
            if explicit_agent_ids.as_ref().is_some_and(|ids| {
                ids.iter().collect::<HashSet<_>>() != team.agents.iter().collect::<HashSet<_>>()
            }) {
                return Err(AppError::conflict(
                    "explicit member selection does not match the saved team",
                ));
            }
            (Some(team_id.to_owned()), team.agents.clone())
        } else {
            (
                None,
                explicit_agent_ids
                    .ok_or_else(|| AppError::bad_request("select one or more agents explicitly"))?,
            )
        };
        let selected = validate_agent_selection(&document, &agent_ids, true)?;
        self.store.transaction(|document| {
            document.active_team_id = resolved_team_id.clone();
            document.active_agent_ids = selected.clone();
            Ok(())
        })?;
        self.emit(
            "team_activated",
            "user",
            None,
            json!({"team_id": resolved_team_id, "agents": selected}),
        )?;
        Ok(ActiveTeam {
            team_id: resolved_team_id,
            agent_ids: selected,
        })
    }

    pub fn topology(&self) -> Result<Value, AppError> {
        let document = self.store.snapshot()?;
        Ok(json!({
            "resolved_agent_ids": document.resolved_agent_ids,
            "agents": document.agents.keys().map(|id| json!({
                "agent_id": id,
                "in_topology": document.resolved_agent_ids.contains(id)
            })).collect::<Vec<_>>(),
            "zero_external_edges_allowed": true
        }))
    }

    pub fn set_topology(&self, agent_ids: Vec<String>) -> Result<Value, AppError> {
        let document = self.store.snapshot()?;
        let selected = validate_agent_selection(&document, &agent_ids, false)?;
        let endpoints = selected.iter().map(|agent_id| AgentAddress {
            node_id: format!("iws.local.{agent_id}"),
            channel_id: "chat_stream".to_owned(),
        });
        self.pool
            .set_resolved_topology(ResolvedTopology::new(endpoints))
            .map_err(|error| AppError::bad_request(error.to_string()))?;
        if let Err(error) = self.store.transaction(|document| {
            document.resolved_agent_ids = selected.iter().cloned().collect();
            if document
                .active_agent_ids
                .iter()
                .any(|agent_id| !document.resolved_agent_ids.contains(agent_id))
            {
                document.active_agent_ids.clear();
                document.active_team_id = None;
            }
            Ok(())
        }) {
            let previous = document.resolved_agent_ids.iter().filter_map(|agent_id| {
                document.agents.get(agent_id).map(|_| AgentAddress {
                    node_id: format!("iws.local.{agent_id}"),
                    channel_id: "chat_stream".to_owned(),
                })
            });
            let _ = self
                .pool
                .set_resolved_topology(ResolvedTopology::new(previous));
            return Err(error);
        }
        self.emit(
            "topology_reconfigured",
            "constructor",
            None,
            json!({"resolved_agent_ids": selected}),
        )?;
        self.topology()
    }

    pub fn goals(&self) -> Result<Vec<GoalSummary>, AppError> {
        self.refresh()?;
        Ok(self.store.snapshot()?.goal_summaries())
    }

    pub fn goal(&self, goal_id: &str) -> Result<GoalRecord, AppError> {
        self.refresh()?;
        self.store
            .snapshot()?
            .goals
            .get(goal_id)
            .cloned()
            .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))
    }

    pub fn create_goal(&self, title: &str, description: &str) -> Result<GoalRecord, AppError> {
        let goal = self
            .store
            .transaction(|document| create_goal(document, title, description, "user", None))?;
        self.emit(
            "goal_created",
            "user",
            None,
            json!({"goal_id": goal.goal_id, "title": goal.title}),
        )?;
        Ok(goal)
    }

    pub fn archive_goal(&self, goal_id: &str) -> Result<GoalRecord, AppError> {
        if self.goal_is_active(goal_id)? {
            return Err(AppError::conflict(
                "stop the active run before archiving its goal",
            ));
        }
        let goal = self.store.transaction(|document| {
            let goal = document
                .goals
                .get_mut(goal_id)
                .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
            goal.status = GoalStatus::Archived;
            goal.updated_at_unix_ms = now_unix_ms()?;
            Ok(goal.clone())
        })?;
        self.emit("goal_archived", "user", None, json!({"goal_id": goal_id}))?;
        Ok(goal)
    }

    pub fn delete_goal(&self, goal_id: &str) -> Result<(), AppError> {
        if self.goal_is_active(goal_id)? {
            return Err(AppError::conflict(
                "stop the active run before deleting its goal",
            ));
        }
        self.store.transaction(|document| {
            document
                .goals
                .remove(goal_id)
                .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
            Ok(())
        })?;
        self.emit("goal_deleted", "user", None, json!({"goal_id": goal_id}))?;
        Ok(())
    }

    pub fn create_task(
        &self,
        goal_id: &str,
        title: &str,
        description: &str,
        assignee_agent_id: &str,
        depends_on: Vec<String>,
    ) -> Result<TaskRecord, AppError> {
        let task = self.store.transaction(|document| {
            create_task(
                document,
                goal_id,
                title,
                description,
                assignee_agent_id,
                "user",
                depends_on,
            )
        })?;
        self.emit(
            "task_created",
            "user",
            None,
            json!({"goal_id": goal_id, "task_id": task.task_id, "status": task.status}),
        )?;
        Ok(task)
    }

    pub fn update_task(
        &self,
        goal_id: &str,
        task_id: &str,
        update: TaskUpdate,
    ) -> Result<TaskRecord, AppError> {
        let task = self
            .store
            .transaction(|document| update_task(document, goal_id, task_id, update))?;
        self.emit(
            "task_updated",
            &task.author_agent_id,
            None,
            json!({
                "goal_id": goal_id,
                "task_id": task.task_id,
                "status": task.status,
                "assignee_agent_id": task.assignee_agent_id
            }),
        )?;
        if matches!(
            task.status,
            TaskStatus::Completed | TaskStatus::Failed | TaskStatus::Canceled
        ) {
            if let Some(run_id) = self.find_run_for_task(goal_id, task_id)? {
                let ready = self.advance_run(
                    &run_id,
                    &task.assignee_agent_id,
                    task.status == TaskStatus::Completed,
                )?;
                for agent_id in ready {
                    if let Err(error) = self.schedule_run_agent(&run_id, &agent_id) {
                        self.emit(
                            "workflow_step_error",
                            &agent_id,
                            None,
                            json!({"run_id": run_id, "error": error.message}),
                        )?;
                    }
                }
            }
        }
        Ok(task)
    }

    pub fn goal_history(&self, goal_id: &str) -> Result<Vec<GoalHistoryEvent>, AppError> {
        self.refresh()?;
        let document = self.store.snapshot()?;
        let goal = document
            .goals
            .get(goal_id)
            .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
        Ok(goal.history.clone())
    }

    pub fn agent_memory(
        &self,
        agent_id: &str,
        goal_id: Option<&str>,
    ) -> Result<Vec<AgentMemoryEntry>, AppError> {
        self.refresh()?;
        let document = self.store.snapshot()?;
        if !document.agents.contains_key(agent_id) {
            return Err(AppError::not_found(format!(
                "agent {agent_id} was not found"
            )));
        }
        let entries = document
            .agent_memory
            .get(agent_id)
            .cloned()
            .unwrap_or_default();
        Ok(match goal_id {
            Some(goal_id) => entries
                .into_iter()
                .filter(|entry| entry.goal_id.as_deref() == Some(goal_id))
                .collect(),
            None => entries,
        })
    }

    pub fn chat_recent(&self, limit: usize) -> Result<Vec<AgentMessage>, AppError> {
        self.refresh()?;
        let limit = limit.clamp(1, MAX_POLL_LIMIT);
        self.messages
            .recent_messages(limit)
            .map_err(|error| AppError::internal(error.to_string()))
    }

    pub fn chat_after(
        &self,
        after_message_id: u64,
        limit: usize,
    ) -> Result<Vec<AgentMessage>, AppError> {
        self.refresh()?;
        let limit = limit.clamp(1, MAX_POLL_LIMIT);
        self.messages
            .history(after_message_id, limit)
            .map_err(message_error)
    }

    pub fn post_chat(
        &self,
        to_agent_id: &str,
        text: String,
        goal_id: Option<String>,
        tags: Vec<String>,
    ) -> Result<AgentMessage, AppError> {
        self.drain_completions()?;
        if let Some(goal_id) = goal_id.as_deref() {
            let document = self.store.snapshot()?;
            if !document.goals.contains_key(goal_id) {
                return Err(AppError::not_found(format!("goal {goal_id} was not found")));
            }
        }
        let destination = match to_agent_id {
            "" | "chat_board" => MessageDestination::Board,
            "agents" => MessageDestination::Agents,
            agent_id => MessageDestination::Agent(agent_id.to_owned()),
        };
        let message = self
            .messages
            .post_user_message(destination, goal_id.clone(), text, tags)
            .map_err(message_error)?;
        if let Some(goal_id) = goal_id.as_deref() {
            let message_copy = message.clone();
            self.store.transaction(|document| {
                let goal = document
                    .goals
                    .get_mut(goal_id)
                    .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
                append_goal_event(
                    goal,
                    "message",
                    "user",
                    None,
                    format!(
                        "Message {} posted to {}: {}",
                        message_copy.message_id,
                        message_copy.to_agent_id,
                        truncate(&message_copy.text, 300)
                    ),
                )?;
                Ok(())
            })?;
        }
        self.emit(
            "message_posted",
            "user",
            None,
            json!({
                "message_id": message.message_id,
                "to_agent_id": message.to_agent_id,
                "goal_id": message.goal_id,
                "text_bytes": message.text.len()
            }),
        )?;
        self.process_responder()?;
        Ok(message)
    }

    pub fn clear_chat(&self, scope: &str) -> Result<usize, AppError> {
        let scope = match scope {
            "inter" => MessageClearScope::AgentMessages,
            "all" | "board" => MessageClearScope::All,
            _ => return Err(AppError::bad_request("scope must be inter or all")),
        };
        let cleared = self.messages.clear_history(scope).map_err(message_error)?;
        self.emit(
            "chat_cleared",
            "user",
            None,
            json!({"scope": scope, "cleared": cleared}),
        )?;
        Ok(cleared)
    }

    pub fn inbox(
        &self,
        agent_id: &str,
        after_message_id: Option<u64>,
        limit: usize,
    ) -> Result<Value, AppError> {
        self.refresh()?;
        let document = self.store.snapshot()?;
        if !document.agents.contains_key(agent_id) {
            return Err(AppError::not_found(format!(
                "agent {agent_id} was not found"
            )));
        }
        let read_cursor = document
            .inbox_read_cursors
            .get(agent_id)
            .copied()
            .unwrap_or_default();
        let requested_cursor = after_message_id.unwrap_or(read_cursor);
        let (cursor, messages, cursor_reset) =
            match self
                .messages
                .inbox(agent_id, requested_cursor, limit.clamp(1, MAX_POLL_LIMIT))
            {
                Ok(messages) => (requested_cursor, messages, false),
                Err(MessageError::CursorExpired {
                    oldest_available_id,
                }) => {
                    let cursor = oldest_available_id.saturating_sub(1);
                    (
                        cursor,
                        self.messages
                            .inbox(agent_id, cursor, limit.clamp(1, MAX_POLL_LIMIT))
                            .map_err(message_error)?,
                        true,
                    )
                }
                Err(error) => return Err(message_error(error)),
            };
        let unread = match self.messages.inbox(agent_id, read_cursor, MAX_POLL_LIMIT) {
            Ok(messages) => messages,
            Err(MessageError::CursorExpired {
                oldest_available_id,
            }) => self
                .messages
                .inbox(
                    agent_id,
                    oldest_available_id.saturating_sub(1),
                    MAX_POLL_LIMIT,
                )
                .map_err(message_error)?,
            Err(error) => return Err(message_error(error)),
        };
        Ok(json!({
            "agent_id": agent_id,
            "after_message_id": cursor,
            "last_read_message_id": read_cursor,
            "cursor_reset": cursor_reset,
            "unread_count": unread.len(),
            "messages": messages
        }))
    }

    pub fn mark_inbox_read(
        &self,
        agent_id: &str,
        through_message_id: u64,
    ) -> Result<u64, AppError> {
        let last_id = self.messages.last_message_id().map_err(message_error)?;
        if through_message_id > last_id {
            return Err(AppError::bad_request(
                "read cursor cannot exceed the latest message ID",
            ));
        }
        self.store.transaction(|document| {
            if !document.agents.contains_key(agent_id) {
                return Err(AppError::not_found(format!(
                    "agent {agent_id} was not found"
                )));
            }
            let cursor = document
                .inbox_read_cursors
                .entry(agent_id.to_owned())
                .or_default();
            *cursor = (*cursor).max(through_message_id);
            Ok(*cursor)
        })
    }

    pub fn settings(&self) -> Result<AppSettings, AppError> {
        Ok(self.store.snapshot()?.settings)
    }

    pub fn update_settings(&self, update: SettingsUpdate) -> Result<AppSettings, AppError> {
        let count = self.store.snapshot()?.agents.len();
        let settings = self.store.transaction(|document| {
            let mut next = document.settings.clone();
            if let Some(max_concurrent) = update.max_concurrent {
                if max_concurrent == 0 || max_concurrent > count {
                    return Err(AppError::bad_request(format!(
                        "max_concurrent must be from 1 to {count}"
                    )));
                }
                next.max_concurrent = max_concurrent;
            }
            if let Some(enabled) = update.social_responder {
                next.social_responder = enabled;
            }
            if let Some(rounds) = update.max_reply_rounds {
                if rounds > 5 {
                    return Err(AppError::bad_request(
                        "max_reply_rounds must be from 0 to 5",
                    ));
                }
                next.max_reply_rounds = rounds;
            }
            if let Some(cap) = update.max_broadcast_responders {
                if cap > count {
                    return Err(AppError::bad_request(format!(
                        "max_broadcast_responders must be from 0 to {count}"
                    )));
                }
                next.max_broadcast_responders = cap;
            }
            document.settings = next.clone();
            Ok(next)
        })?;
        self.pool
            .set_max_concurrent(settings.max_concurrent)
            .map_err(|error| AppError::internal(error.to_string()))?;
        let mut control = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?;
        control.reply_guard = ReplyGuard::new(ReplyPolicy {
            max_reply_rounds: settings.max_reply_rounds,
            max_broadcast_responders: settings.max_broadcast_responders,
            max_tracked_messages: 2_000,
        })
        .map_err(|error| AppError::internal(error.to_string()))?;
        drop(control);
        self.emit("settings_updated", "user", None, json!(settings))?;
        Ok(settings)
    }

    pub fn events_after(&self, cursor: u64, limit: usize) -> Result<Value, AppError> {
        self.refresh()?;
        match self
            .bus
            .events_after(cursor, limit.clamp(1, MAX_POLL_LIMIT))
        {
            Ok(events) => Ok(json!({
                "events": events,
                "cursor": self.bus.last_seq().map_err(|error| AppError::internal(error.to_string()))?
            })),
            Err(crate::bus::BusError::CursorExpired {
                oldest_available_seq,
            }) => Err(AppError::new(
                410,
                "cursor_expired",
                format!(
                    "event cursor expired; oldest available sequence is {oldest_available_seq}"
                ),
            )),
            Err(error) => Err(AppError::internal(error.to_string())),
        }
    }

    fn goal_is_active(&self, goal_id: &str) -> Result<bool, AppError> {
        let control = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?;
        Ok(control
            .active_runs
            .values()
            .any(|run| run.goal_id == goal_id && !run.stopping))
    }

    fn emit(
        &self,
        event_type: &str,
        agent_id: &str,
        request_id: Option<String>,
        data: Value,
    ) -> Result<u64, AppError> {
        self.bus
            .emit(event_type, agent_id, request_id, data)
            .map(|event| event.seq)
            .map_err(|error| AppError::new(500, "audit_error", error.to_string()))
    }

    pub fn start_swarm(&self, request: StartRequest) -> Result<StartResult, AppError> {
        self.refresh()?;
        if request.instructions.trim().is_empty() {
            return Err(AppError::bad_request("instructions are required"));
        }
        if request.instructions.len() > MAX_DESCRIPTION_BYTES {
            return Err(AppError::capacity(format!(
                "instructions exceed the {MAX_DESCRIPTION_BYTES}-byte task-description limit"
            )));
        }
        let document = self.store.snapshot()?;
        let (template_id, template, agent_ids) =
            resolve_team_selection(&document, request.team_id.as_deref(), request.agent_ids)?;
        let agent_ids = validate_agent_selection(&document, &agent_ids, true)?;
        let goal = match request.goal_id.as_deref() {
            Some(goal_id) => {
                let goal = document
                    .goals
                    .get(goal_id)
                    .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
                if goal.status != GoalStatus::Open {
                    return Err(AppError::conflict("cannot start an archived goal"));
                }
                goal.clone()
            }
            None => self.store.transaction(|document| {
                create_goal(document, &request.goal, &request.instructions, "user", None)
            })?,
        };
        let run_id = next_run_id()?;
        let coordinator = match template.as_ref() {
            Some(template) => {
                let available = document.agent_id_set();
                Some(
                    WorkflowCoordinator::new(template.clone(), &available)
                        .map_err(|errors| AppError::bad_request(errors.join("; ")))?,
                )
            }
            None => None,
        };
        let initial_agents = if let Some(coordinator) = coordinator.as_ref() {
            coordinator
                .states()
                .iter()
                .filter(|(_, state)| **state == StepState::Ready)
                .map(|(agent_id, _)| agent_id.clone())
                .collect::<Vec<_>>()
        } else {
            agent_ids.clone()
        };
        if initial_agents.is_empty() {
            return Err(AppError::bad_request("selected team has no ready agents"));
        }
        {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            if control.active_runs.len() >= MAX_WORKFLOW_RUNS {
                return Err(AppError::capacity("active workflow run limit reached"));
            }
            control.responder_paused = false;
            control.active_runs.insert(
                run_id.clone(),
                ActiveRun {
                    goal_id: goal.goal_id.clone(),
                    instructions: request.instructions.clone(),
                    template_id: template_id.clone(),
                    template,
                    coordinator,
                    task_by_agent: BTreeMap::new(),
                    pending_agents: HashSet::new(),
                    stopping: false,
                    logged_skips: HashSet::new(),
                },
            );
        }

        let mut started: Vec<String> = Vec::new();
        let mut rejected: Vec<Value> = Vec::new();
        for agent_id in &initial_agents {
            match self.schedule_run_agent(&run_id, agent_id) {
                Ok(()) => started.push(agent_id.clone()),
                Err(error) => rejected.push(json!({
                    "agent_id": agent_id,
                    "error": error.message
                })),
            }
        }
        self.remove_run_if_idle(&run_id)?;
        self.emit(
            "swarm_started",
            "portal",
            Some(run_id.clone()),
            json!({
                "run_id": run_id,
                "goal_id": goal.goal_id,
                "goal": goal.title,
                "agents": started,
                "rejected": rejected
            }),
        )?;
        self.process_responder()?;
        Ok(StartResult {
            ok: !started.is_empty(),
            run_id,
            goal_id: goal.goal_id,
            agents: agent_ids,
            initial_agents,
            template_id,
            started,
            rejected,
        })
    }

    fn schedule_run_agent(&self, run_id: &str, agent_id: &str) -> Result<(), AppError> {
        let (goal_id, instructions, dependencies) = {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            let run = control
                .active_runs
                .get_mut(run_id)
                .ok_or_else(|| AppError::not_found(format!("run {run_id} was not found")))?;
            if run.stopping {
                return Err(AppError::conflict("run is stopping"));
            }
            if let Some(coordinator) = run.coordinator.as_mut() {
                coordinator
                    .start(agent_id)
                    .map_err(|error| AppError::conflict(error.to_string()))?;
            }
            let dependencies: Vec<String> = run
                .template
                .as_ref()
                .map(|template| {
                    template
                        .edges
                        .iter()
                        .filter(|edge| edge.to_agent == agent_id)
                        .filter_map(|edge| run.task_by_agent.get(&edge.from_agent).cloned())
                        .collect()
                })
                .unwrap_or_default();
            (run.goal_id.clone(), run.instructions.clone(), dependencies)
        };
        let task_instructions =
            match self.build_task_instructions(&goal_id, &instructions, &dependencies) {
                Ok(instructions) => instructions,
                Err(error) => {
                    self.schedule_after_run_step(run_id, agent_id, false)?;
                    return Err(error);
                }
            };
        let task = match self.create_processing_task(
            &goal_id,
            &format!("{agent_id}: coordination task"),
            &task_instructions,
            agent_id,
            "portal",
            dependencies,
        ) {
            Ok(task) => task,
            Err(error) => {
                self.schedule_after_run_step(run_id, agent_id, false)?;
                return Err(error);
            }
        };
        let request_id = format!("{run_id}:{agent_id}:{}", task.task_id);
        {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            let run = control
                .active_runs
                .get_mut(run_id)
                .ok_or_else(|| AppError::not_found(format!("run {run_id} was not found")))?;
            run.task_by_agent
                .insert(agent_id.to_owned(), task.task_id.clone());
            run.pending_agents.insert(agent_id.to_owned());
        }
        let envelope = AgentTask {
            task_id: task.task_id.clone(),
            request_id: request_id.clone(),
            agent_id: agent_id.to_owned(),
            goal_id: Some(goal_id.clone()),
            text: task_instructions,
        };
        let reference = TaskReference {
            goal_id: Some(goal_id.clone()),
            task_id: Some(task.task_id.clone()),
            agent_id: agent_id.to_owned(),
            run_id: Some(run_id.to_owned()),
            reply_to: None,
            reply_depth: 0,
        };
        if let Err(error) = self.enqueue_agent_task(envelope, reference) {
            self.mark_task_dispatch_failed(&goal_id, &task.task_id, &error.message)?;
            self.schedule_after_run_step(run_id, agent_id, false)?;
            return Err(error);
        }
        Ok(())
    }

    fn build_task_instructions(
        &self,
        goal_id: &str,
        instructions: &str,
        dependencies: &[String],
    ) -> Result<String, AppError> {
        if dependencies.is_empty() {
            return Ok(instructions.to_owned());
        }
        let document = self.store.snapshot()?;
        let goal = document
            .goals
            .get(goal_id)
            .ok_or_else(|| AppError::not_found(format!("goal {goal_id} was not found")))?;
        let mut enriched = instructions.to_owned();
        enriched.push_str("\n\nPredecessor task notes (local receipts; workflow status was settled by an operator):");
        for task_id in dependencies {
            let task = goal.tasks.get(task_id).ok_or_else(|| {
                AppError::not_found(format!("dependency task {task_id} was not found"))
            })?;
            let receipt = task
                .notes
                .iter()
                .rev()
                .find(|note| {
                    note.contains("Local handler receipt") || note.contains("Local handler failed")
                })
                .or_else(|| task.notes.last())
                .map_or("No task note was recorded.", String::as_str);
            let entry = format!(
                "\n- {} ({:?}): {}",
                task.title,
                task.status,
                truncate(receipt, 512)
            );
            if enriched.len().saturating_add(entry.len()) > MAX_DESCRIPTION_BYTES {
                return Err(AppError::capacity(
                    "workflow predecessor notes exceed the task-description limit",
                ));
            }
            enriched.push_str(&entry);
        }
        Ok(enriched)
    }

    fn create_processing_task(
        &self,
        goal_id: &str,
        title: &str,
        description: &str,
        assignee_agent_id: &str,
        author_agent_id: &str,
        depends_on: Vec<String>,
    ) -> Result<TaskRecord, AppError> {
        self.store.transaction(|document| {
            let created = create_task(
                document,
                goal_id,
                title,
                description,
                assignee_agent_id,
                author_agent_id,
                depends_on,
            )?;
            update_task(
                document,
                goal_id,
                &created.task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Processing),
                    assignee_agent_id: None,
                    note: Some("Dispatched to the standalone local handler.".to_owned()),
                    author_agent_id: author_agent_id.to_owned(),
                },
            )
        })
    }

    fn enqueue_agent_task(
        &self,
        task: AgentTask,
        reference: TaskReference,
    ) -> Result<(), AppError> {
        let request_id = task.request_id.clone();
        let agent_id = task.agent_id.clone();
        {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            if control.requests.contains_key(&request_id) {
                return Err(AppError::conflict("request ID is already active"));
            }
            control.requests.insert(request_id.clone(), reference);
            *control.inflight.entry(agent_id.clone()).or_default() += 1;
        }
        if let Err(error) = self.pool.dispatch(task) {
            let reference = {
                let mut control = self
                    .control
                    .lock()
                    .map_err(|_| AppError::internal("service control lock is poisoned"))?;
                let reference = control.requests.remove(&request_id);
                decrement_inflight(&mut control.inflight, &agent_id);
                reference
            };
            if let Some(reference) = reference {
                if let (Some(goal_id), Some(task_id)) = (reference.goal_id, reference.task_id) {
                    self.mark_task_dispatch_failed(&goal_id, &task_id, &error.to_string())?;
                }
            }
            return Err(AppError::new(503, "dispatch_failed", error.to_string()));
        }
        Ok(())
    }

    fn mark_task_dispatch_failed(
        &self,
        goal_id: &str,
        task_id: &str,
        reason: &str,
    ) -> Result<(), AppError> {
        self.store.transaction(|document| {
            let task = document
                .goals
                .get(goal_id)
                .and_then(|goal| goal.tasks.get(task_id))
                .ok_or_else(|| AppError::not_found(format!("task {task_id} was not found")))?;
            if task.status.is_terminal() {
                return Ok(());
            }
            update_task(
                document,
                goal_id,
                task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Failed),
                    assignee_agent_id: None,
                    note: Some(format!("Dispatch failed: {}", truncate(reason, 1000))),
                    author_agent_id: "portal".to_owned(),
                },
            )?;
            Ok(())
        })
    }

    pub fn dispatch_task(&self, goal_id: &str, task_id: &str) -> Result<Value, AppError> {
        self.refresh()?;
        let document = self.store.snapshot()?;
        let task = document
            .goals
            .get(goal_id)
            .and_then(|goal| goal.tasks.get(task_id))
            .cloned()
            .ok_or_else(|| AppError::not_found(format!("task {task_id} was not found")))?;
        if !matches!(task.status, TaskStatus::Submitted | TaskStatus::NeedsInput) {
            return Err(AppError::conflict(format!(
                "task cannot be dispatched from {:?}",
                task.status
            )));
        }
        if task.assignee_agent_id.is_empty() {
            return Err(AppError::bad_request(
                "task must have an assignee before dispatch",
            ));
        }
        validate_agent_selection(&document, &[task.assignee_agent_id.clone()], true)?;
        let task = self.store.transaction(|document| {
            update_task(
                document,
                goal_id,
                task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Processing),
                    assignee_agent_id: None,
                    note: Some("Dispatched to the standalone local handler.".to_owned()),
                    author_agent_id: "portal".to_owned(),
                },
            )
        })?;
        let request_id = next_request_id(task_id);
        self.enqueue_agent_task(
            AgentTask {
                task_id: task.task_id.clone(),
                request_id: request_id.clone(),
                agent_id: task.assignee_agent_id.clone(),
                goal_id: Some(goal_id.to_owned()),
                text: if task.description.is_empty() {
                    task.title.clone()
                } else {
                    task.description.clone()
                },
            },
            TaskReference {
                goal_id: Some(goal_id.to_owned()),
                task_id: Some(task.task_id.clone()),
                agent_id: task.assignee_agent_id.clone(),
                run_id: None,
                reply_to: None,
                reply_depth: 0,
            },
        )?;
        Ok(json!({
            "ok": true,
            "task_id": task.task_id,
            "goal_id": goal_id,
            "agent_id": task.assignee_agent_id,
            "request_id": request_id
        }))
    }

    pub fn instruct(
        &self,
        agent_id: &str,
        instruction: &str,
        goal_id: Option<&str>,
    ) -> Result<Value, AppError> {
        self.refresh()?;
        let document = self.store.snapshot()?;
        validate_agent_selection(&document, &[agent_id.to_owned()], true)?;
        let goal = match goal_id {
            Some(goal_id) => document
                .goals
                .get(goal_id)
                .filter(|goal| goal.status == GoalStatus::Open)
                .cloned()
                .ok_or_else(|| AppError::not_found(format!("open goal {goal_id} was not found")))?,
            None => match document.goals.get("portal-instructions") {
                Some(goal) => goal.clone(),
                None => self.store.transaction(|document| {
                    create_goal(
                        document,
                        "Portal instructions",
                        "Direct instructions submitted from the multi-agent portal.",
                        "user",
                        Some("portal-instructions"),
                    )
                })?,
            },
        };
        let instruction = instruction.trim();
        if instruction.is_empty() {
            return Err(AppError::bad_request("instruction text is required"));
        }
        let message = self
            .messages
            .post_user_message(
                MessageDestination::Agent(agent_id.to_owned()),
                Some(goal.goal_id.clone()),
                instruction.to_owned(),
                vec!["instruction".to_owned(), "system".to_owned()],
            )
            .map_err(message_error)?;
        let task = self.create_processing_task(
            &goal.goal_id,
            &format!("{agent_id}: instruction"),
            instruction,
            agent_id,
            "user",
            Vec::new(),
        )?;
        let request_id = next_request_id(&task.task_id);
        self.enqueue_agent_task(
            AgentTask {
                task_id: task.task_id.clone(),
                request_id: request_id.clone(),
                agent_id: agent_id.to_owned(),
                goal_id: Some(goal.goal_id.clone()),
                text: instruction.to_owned(),
            },
            TaskReference {
                goal_id: Some(goal.goal_id.clone()),
                task_id: Some(task.task_id.clone()),
                agent_id: agent_id.to_owned(),
                run_id: None,
                reply_to: Some(ReplyDelivery::Board),
                reply_depth: 0,
            },
        )?;
        self.emit(
            "agent_instructed",
            agent_id,
            Some(request_id.clone()),
            json!({"goal_id": goal.goal_id, "task_id": task.task_id}),
        )?;
        self.process_responder()?;
        Ok(json!({
            "ok": true,
            "goal_id": goal.goal_id,
            "task_id": task.task_id,
            "agent_id": agent_id,
            "message_id": message.message_id,
            "request_id": request_id
        }))
    }

    pub fn stop_swarm(&self) -> Result<Value, AppError> {
        let generation = self
            .pool
            .cancel_pending()
            .map_err(|error| AppError::internal(error.to_string()))?;
        let last_message_id = self.messages.last_message_id().map_err(message_error)?;
        let task_refs: Vec<_> = {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            control.responder_paused = true;
            let mut task_refs = Vec::new();
            let mut seen = HashSet::new();
            for run in control.active_runs.values_mut() {
                run.stopping = true;
                for (agent_id, task_id) in &run.task_by_agent {
                    if seen.insert((run.goal_id.clone(), task_id.clone())) {
                        task_refs.push(TaskReference {
                            goal_id: Some(run.goal_id.clone()),
                            task_id: Some(task_id.clone()),
                            agent_id: agent_id.clone(),
                            run_id: None,
                            reply_to: None,
                            reply_depth: 0,
                        });
                    }
                }
            }
            for reference in control.requests.values() {
                if let (Some(goal_id), Some(task_id)) =
                    (reference.goal_id.as_deref(), reference.task_id.as_deref())
                {
                    if seen.insert((goal_id.to_owned(), task_id.to_owned())) {
                        task_refs.push(reference.clone());
                    }
                }
            }
            control.active_runs.clear();
            for cursor in control.responder_cursors.values_mut() {
                *cursor = (*cursor).max(last_message_id);
            }
            task_refs
        };
        let mut canceled = 0;
        for reference in task_refs {
            if let (Some(goal_id), Some(task_id)) =
                (reference.goal_id.as_deref(), reference.task_id.as_deref())
            {
                let current = self
                    .store
                    .snapshot()?
                    .goals
                    .get(goal_id)
                    .and_then(|goal| goal.tasks.get(task_id))
                    .map(|task| task.status.clone());
                if matches!(
                    current,
                    Some(TaskStatus::Submitted | TaskStatus::Processing | TaskStatus::NeedsInput)
                ) {
                    self.store.transaction(|document| {
                        update_task(
                            document,
                            goal_id,
                            task_id,
                            TaskUpdate {
                                status: Some(TaskStatus::Canceled),
                                assignee_agent_id: None,
                                note: Some("Canceled by stop team.".to_owned()),
                                author_agent_id: "portal".to_owned(),
                            },
                        )?;
                        Ok(())
                    })?;
                    canceled += 1;
                }
            }
        }
        self.emit(
            "swarm_stopped",
            "portal",
            None,
            json!({"generation": generation, "tasks_canceled": canceled}),
        )?;
        Ok(json!({"ok": true, "generation": generation, "tasks_canceled": canceled}))
    }

    pub fn swarm_status(&self) -> Result<SwarmStatus, AppError> {
        let agents = self.list_agents()?;
        let running = agents
            .iter()
            .filter(|agent| agent.status == "running")
            .count();
        let done = agents.iter().filter(|agent| agent.status == "done").count();
        let error = agents
            .iter()
            .filter(|agent| agent.status == "error")
            .count();
        let needs_input = agents
            .iter()
            .filter(|agent| agent.status == "needs_input")
            .count();
        let idle = agents.iter().filter(|agent| agent.status == "idle").count();
        Ok(SwarmStatus {
            running,
            done,
            error,
            idle,
            needs_input,
            total: agents.len(),
            agents,
        })
    }

    pub fn runs(&self) -> Result<Value, AppError> {
        self.refresh()?;
        let control = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?;
        let runs = control
            .active_runs
            .iter()
            .map(|(run_id, run)| {
                json!({
                    "run_id": run_id,
                    "goal_id": run.goal_id,
                    "template_id": run.template_id,
                    "stopping": run.stopping,
                    "agents_pending": run.pending_agents,
                    "task_by_agent": run.task_by_agent,
                    "workflow_states": run.coordinator.as_ref().map(|coordinator| coordinator.states())
                })
            })
            .collect::<Vec<_>>();
        Ok(json!({"runs": runs}))
    }

    pub fn refresh(&self) -> Result<(), AppError> {
        self.drain_completions()?;
        self.process_responder()
    }

    pub fn drain_completions(&self) -> Result<usize, AppError> {
        let mut count = 0;
        loop {
            match self
                .pool
                .try_recv_completion()
                .map_err(|error| AppError::internal(error.to_string()))?
            {
                Some(completion) => {
                    self.handle_completion(completion)?;
                    count += 1;
                }
                None => break,
            }
        }
        Ok(count)
    }

    fn handle_completion(&self, completion: AgentCompletion) -> Result<(), AppError> {
        let reference = {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            let reference = control.requests.remove(&completion.request_id);
            decrement_inflight(&mut control.inflight, &completion.agent_id);
            reference
        };
        let Some(reference) = reference else {
            self.emit(
                "orphan_completion",
                &completion.agent_id,
                Some(completion.request_id),
                json!({"task_id": completion.task_id}),
            )?;
            return Ok(());
        };
        if reference.agent_id != completion.agent_id {
            return Err(AppError::internal(
                "completion agent does not match the admitted request",
            ));
        }
        let (output, fault) = match completion.outcome {
            Ok(output) => (Some(output), None),
            Err(fault) => (None, Some(fault)),
        };
        let succeeded = output.is_some();
        let mut canceled_already = false;
        if let (Some(goal_id), Some(task_id)) =
            (reference.goal_id.as_deref(), reference.task_id.as_deref())
        {
            let status = if succeeded {
                TaskStatus::NeedsInput
            } else if fault
                .as_ref()
                .is_some_and(|fault| fault.code == "cancelled")
            {
                TaskStatus::Canceled
            } else {
                TaskStatus::Failed
            };
            let note = output.as_ref().map_or_else(
                || {
                    format!(
                        "Local handler failed: {}",
                        fault
                            .as_ref()
                            .map(|fault| fault.message.as_str())
                            .unwrap_or("unknown failure")
                    )
                },
                |output| {
                    format!(
                        "Local handler receipt; awaiting human review: {}",
                        truncate(output, 1000)
                    )
                },
            );
            canceled_already = self.store.transaction(|document| {
                let current = document
                    .goals
                    .get(goal_id)
                    .and_then(|goal| goal.tasks.get(task_id))
                    .ok_or_else(|| AppError::not_found(format!("task {task_id} was not found")))?;
                if current.status.is_terminal() {
                    return Ok(current.status == TaskStatus::Canceled);
                }
                update_task(
                    document,
                    goal_id,
                    task_id,
                    TaskUpdate {
                        status: Some(status.clone()),
                        assignee_agent_id: None,
                        note: Some(note.clone()),
                        author_agent_id: completion.agent_id.clone(),
                    },
                )?;
                append_agent_memory(
                    document,
                    &completion.agent_id,
                    if succeeded {
                        "task_needs_input"
                    } else {
                        "task_failed"
                    },
                    Some(goal_id),
                    Some(task_id),
                    note.clone(),
                )?;
                Ok(status == TaskStatus::Canceled)
            })?;
        } else if let Some(output) = output.as_ref() {
            self.store.transaction(|document| {
                append_agent_memory(
                    document,
                    &completion.agent_id,
                    "reply",
                    reference.goal_id.as_deref(),
                    None,
                    output.clone(),
                )
            })?;
        }

        if !canceled_already {
            if let Some(output) = output.as_deref() {
                if let Some(reply_to) = reference.reply_to.as_ref() {
                    let destination = match reply_to {
                        ReplyDelivery::Agent(agent_id) => {
                            MessageDestination::Agent(agent_id.clone())
                        }
                        ReplyDelivery::Board => MessageDestination::Board,
                    };
                    let tags = match reply_to {
                        ReplyDelivery::Agent(_) => vec![
                            "reply".to_owned(),
                            format!("reply-depth:{}", reference.reply_depth),
                        ],
                        ReplyDelivery::Board => {
                            vec!["reply".to_owned(), "system".to_owned()]
                        }
                    };
                    self.publish_agent_message(
                        &completion.agent_id,
                        destination,
                        reference.goal_id.clone(),
                        output,
                        tags,
                    )?;
                } else if reference.task_id.is_some() {
                    let goal_label = reference.goal_id.as_deref().unwrap_or("local");
                    self.publish_agent_message(
                        &completion.agent_id,
                        MessageDestination::Agents,
                        reference.goal_id.clone(),
                        &format!("[{goal_label}] {}", truncate(output, 1000)),
                        vec!["swarm".to_owned(), "local-runtime".to_owned()],
                    )?;
                }
            } else if let Some(fault) = fault.as_ref() {
                if reference.task_id.is_some() {
                    self.publish_agent_message(
                        &completion.agent_id,
                        MessageDestination::Agents,
                        reference.goal_id.clone(),
                        &format!(
                            "Task {} failed: {}",
                            completion.task_id,
                            truncate(&fault.message, 500)
                        ),
                        vec!["swarm".to_owned(), "system".to_owned()],
                    )?;
                }
            }
        }

        self.emit(
            if succeeded {
                "task_needs_input"
            } else {
                "task_execution_failed"
            },
            &completion.agent_id,
            Some(completion.request_id.clone()),
            json!({
                "task_id": completion.task_id,
                "goal_id": reference.goal_id,
                "status": if succeeded { "needs_input" } else if canceled_already { "canceled" } else { "failed" }
            }),
        )?;

        if let Some(run_id) = reference.run_id.as_deref() {
            let has_workflow = !self.run_has_no_workflow(run_id)?;
            if !succeeded || canceled_already {
                self.schedule_after_run_step(run_id, &completion.agent_id, false)?;
            } else if !has_workflow {
                self.schedule_after_run_step(run_id, &completion.agent_id, true)?;
            }
        }
        Ok(())
    }

    fn publish_agent_message(
        &self,
        agent_id: &str,
        destination: MessageDestination,
        goal_id: Option<String>,
        text: &str,
        tags: Vec<String>,
    ) -> Result<AgentMessage, AppError> {
        let message = self
            .messages
            .post(
                agent_id,
                destination,
                goal_id.clone(),
                text.to_owned(),
                tags,
            )
            .map_err(message_error)?;
        if let Some(goal_id) = goal_id.as_deref() {
            self.store.transaction(|document| {
                if let Some(goal) = document.goals.get_mut(goal_id) {
                    append_goal_event(goal, "message", agent_id, None, truncate(text, 300))?;
                }
                append_agent_memory(
                    document,
                    agent_id,
                    "message",
                    Some(goal_id),
                    None,
                    truncate(text, 300),
                )
            })?;
        } else {
            self.store.transaction(|document| {
                append_agent_memory(
                    document,
                    agent_id,
                    "message",
                    None,
                    None,
                    truncate(text, 300),
                )
            })?;
        }
        self.emit(
            "message_posted",
            agent_id,
            None,
            json!({
                "message_id": message.message_id,
                "to_agent_id": message.to_agent_id,
                "goal_id": message.goal_id,
                "text_bytes": message.text.len()
            }),
        )?;
        Ok(message)
    }

    fn process_responder(&self) -> Result<(), AppError> {
        let document = self.store.snapshot()?;
        let paused = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?
            .responder_paused;
        if !document.settings.social_responder || paused {
            let last_message_id = self.messages.last_message_id().map_err(message_error)?;
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            for agent_id in document.agents.keys() {
                control
                    .responder_cursors
                    .insert(agent_id.clone(), last_message_id);
            }
            return Ok(());
        }
        let inflight = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?
            .inflight
            .clone();
        for (agent_id, profile) in &document.agents {
            if inflight.get(agent_id).copied().unwrap_or_default() > 0 {
                continue;
            }
            let cursor = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?
                .responder_cursors
                .get(agent_id)
                .copied()
                .unwrap_or_default();
            let notes = match self.messages.inbox(agent_id, cursor, MAX_POLL_LIMIT) {
                Ok(notes) => notes,
                Err(MessageError::CursorExpired {
                    oldest_available_id,
                }) => self
                    .messages
                    .inbox(
                        agent_id,
                        oldest_available_id.saturating_sub(1),
                        MAX_POLL_LIMIT,
                    )
                    .map_err(message_error)?,
                Err(error) => return Err(message_error(error)),
            };
            let mut newest = cursor;
            let mut scheduled = false;
            for note in notes {
                if scheduled {
                    break;
                }
                newest = newest.max(note.message_id);
                if !should_social_reply(
                    agent_id,
                    note.message_id,
                    profile.social_capacity,
                    note.kind,
                ) {
                    continue;
                }
                let allowed = self
                    .control
                    .lock()
                    .map_err(|_| AppError::internal("service control lock is poisoned"))?
                    .reply_guard
                    .claim_reply(agent_id, &note, true);
                if allowed {
                    if let Err(error) = self.schedule_responder_reply(agent_id, &note) {
                        self.emit(
                            "agent_reply_rejected",
                            agent_id,
                            None,
                            json!({"message_id": note.message_id, "error": error.message}),
                        )?;
                    }
                    scheduled = true;
                }
            }
            self.control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?
                .responder_cursors
                .insert(agent_id.clone(), newest);
        }
        Ok(())
    }

    fn schedule_responder_reply(
        &self,
        agent_id: &str,
        message: &AgentMessage,
    ) -> Result<(), AppError> {
        let reply_to = match message.kind {
            crate::message::MessageKind::DirectMessage | crate::message::MessageKind::Broadcast => {
                if message.author_agent_id == "user" || message.author_agent_id == "portal" {
                    ReplyDelivery::Board
                } else {
                    ReplyDelivery::Agent(message.author_agent_id.clone())
                }
            }
            crate::message::MessageKind::BoardBroadcast => ReplyDelivery::Board,
        };
        let reply_depth = message.reply_depth().saturating_add(1);
        let task_id = format!("reply-{}-{agent_id}", message.message_id);
        let request_id = next_request_id(&task_id);
        let text = format!(
            "[local social reply] {} sent: {}. This standalone runtime has no LLM backend; an operator may provide the substantive reply.",
            message.author_agent_id,
            truncate(&message.text, 500)
        );
        self.enqueue_agent_task(
            AgentTask {
                task_id,
                request_id,
                agent_id: agent_id.to_owned(),
                goal_id: message.goal_id.clone(),
                text,
            },
            TaskReference {
                goal_id: message.goal_id.clone(),
                task_id: None,
                agent_id: agent_id.to_owned(),
                run_id: None,
                reply_to: Some(reply_to),
                reply_depth,
            },
        )
    }

    fn schedule_after_run_step(
        &self,
        run_id: &str,
        agent_id: &str,
        succeeded: bool,
    ) -> Result<(), AppError> {
        let ready = self.advance_run(run_id, agent_id, succeeded)?;
        for next_agent in ready {
            if let Err(error) = self.schedule_run_agent(run_id, &next_agent) {
                self.emit(
                    "workflow_step_error",
                    &next_agent,
                    None,
                    json!({"run_id": run_id, "error": error.message}),
                )?;
            }
        }
        Ok(())
    }

    fn advance_run(
        &self,
        run_id: &str,
        agent_id: &str,
        succeeded: bool,
    ) -> Result<Vec<String>, AppError> {
        let (ready, skipped, remove) = {
            let mut control = self
                .control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?;
            let Some(run) = control.active_runs.get_mut(run_id) else {
                return Ok(Vec::new());
            };
            if run.stopping {
                return Ok(Vec::new());
            }
            run.pending_agents.remove(agent_id);
            let ready = if let Some(coordinator) = run.coordinator.as_mut() {
                coordinator
                    .complete(agent_id, succeeded)
                    .map_err(|error| AppError::conflict(error.to_string()))?
            } else {
                Vec::new()
            };
            let mut skipped = Vec::new();
            if let Some(coordinator) = run.coordinator.as_ref() {
                for (id, state) in coordinator.states() {
                    if *state == StepState::Skipped && run.logged_skips.insert(id.clone()) {
                        skipped.push(id.clone());
                    }
                }
            }
            let finished = run.pending_agents.is_empty()
                && run.coordinator.as_ref().is_none_or(|coordinator| {
                    coordinator.states().values().all(|state| {
                        matches!(
                            state,
                            StepState::Succeeded | StepState::Failed | StepState::Skipped
                        )
                    })
                });
            (ready, skipped, finished)
        };
        for skipped_agent in skipped {
            self.emit(
                "workflow_step",
                &skipped_agent,
                None,
                json!({"run_id": run_id, "status": "skipped"}),
            )?;
        }
        if remove {
            self.control
                .lock()
                .map_err(|_| AppError::internal("service control lock is poisoned"))?
                .active_runs
                .remove(run_id);
        }
        Ok(ready)
    }

    fn run_has_no_workflow(&self, run_id: &str) -> Result<bool, AppError> {
        let control = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?;
        Ok(control
            .active_runs
            .get(run_id)
            .is_some_and(|run| run.coordinator.is_none()))
    }

    fn remove_run_if_idle(&self, run_id: &str) -> Result<(), AppError> {
        let mut control = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?;
        if control
            .active_runs
            .get(run_id)
            .is_some_and(|run| run.pending_agents.is_empty())
        {
            control.active_runs.remove(run_id);
        }
        Ok(())
    }

    fn find_run_for_task(&self, goal_id: &str, task_id: &str) -> Result<Option<String>, AppError> {
        let control = self
            .control
            .lock()
            .map_err(|_| AppError::internal("service control lock is poisoned"))?;
        Ok(control
            .active_runs
            .iter()
            .find(|(_, run)| {
                run.goal_id == goal_id
                    && run
                        .task_by_agent
                        .values()
                        .any(|candidate| candidate == task_id)
            })
            .map(|(run_id, _)| run_id.clone()))
    }
}

fn next_recursive_agent_id(parent_agent_id: &str) -> Result<String, AppError> {
    let level = recursive_agent_level(parent_agent_id)?;
    let next = level
        .checked_add(1)
        .filter(|next| *next <= MAX_RECURSIVE_SCAFFOLDS as u32)
        .ok_or_else(|| AppError::capacity("recursive scaffold level limit reached"))?;
    Ok(format!("agent_a{next}"))
}

fn recursive_scaffold_file_names(agent_id: &str) -> Vec<String> {
    vec![
        "Cargo.toml".to_owned(),
        "README.md".to_owned(),
        "agent.json".to_owned(),
        format!("{agent_id}.ipp.json"),
        "src/lib.rs".to_owned(),
    ]
}

fn build_recursive_scaffold_files(
    parent_agent_id: &str,
    agent_id: &str,
    level: u32,
) -> Result<(BTreeMap<String, Vec<u8>>, String, String), AppError> {
    let mut ipp: Value = serde_json::from_str(RECURSIVE_IPP_TEMPLATE).map_err(|error| {
        AppError::internal(format!("IPP scaffold template is invalid: {error}"))
    })?;
    let node_id = format!("iws.recursive.{agent_id}");
    ipp["node_id"] = Value::String(node_id.clone());
    if let Some(channels) = ipp.get_mut("channels").and_then(Value::as_array_mut) {
        for channel in channels {
            let Some(channel_id) = channel
                .get("channel_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
            else {
                continue;
            };
            if let Some(log_endpoint) = channel.pointer_mut("/ipp_executor/provenance/log_endpoint")
            {
                *log_endpoint =
                    Value::String(format!("local://audit/recursive/{agent_id}/{channel_id}"));
            }
        }
    }
    let ipp_report = crate::ipp::validate_ipp_value(&ipp);
    if ipp_report.status == crate::ipp::ConstructionStatus::Rejected {
        return Err(AppError::internal(format!(
            "generated recursive IPP declaration did not validate: {}",
            ipp_report.errors.join("; ")
        )));
    }
    let ipp_digest = ipp_report
        .digest_sha256
        .clone()
        .ok_or_else(|| AppError::internal("IPP validation report has no digest"))?;
    let ipp_bytes = serde_json::to_vec_pretty(&ipp)
        .map_err(|error| AppError::internal(format!("IPP scaffold encode failed: {error}")))?;

    let package_name = format!("iws_recursive_{}", agent_id.replace('-', "_"));
    let cargo_toml = format!(
        "[package]\nname = \"{package_name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\ndescription = \"Local, review-required Rust scaffold for {agent_id}\"\n\n[workspace]\nresolver = \"3\"\n\n[lints.rust]\nunsafe_code = \"forbid\"\n"
    );
    let rust_source = format!(
        r#"#![forbid(unsafe_code)]

pub const AGENT_ID: &str = "{agent_id}";
pub const PARENT_AGENT_ID: &str = "{parent_agent_id}";
pub const AGENT_LEVEL: u32 = {level};
pub const IPP_NODE_ID: &str = "{node_id}";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalReceipt {{
    pub agent_id: &'static str,
    pub task_id: String,
    pub status: &'static str,
    pub note: String,
}}

pub fn record_for_human_review(task_id: impl Into<String>, note: impl Into<String>) -> LocalReceipt {{
    LocalReceipt {{
        agent_id: AGENT_ID,
        task_id: task_id.into(),
        status: "needs_input",
        note: note.into(),
    }}
}}
"#
    );
    let readme = format!(
        "# {agent_id} Local Rust Scaffold\n\n\
         This directory was created by the IWS Multi-Agent Construct local scaffold generator.\n\n\
         - Parent: `{parent_agent_id}`\n\
         - Level: `{level}`\n\
         - IPP declaration: `{agent_id}.ipp.json` (IPP v0.3.0, conditional and not activated)\n\
         - Task specification: `agent.json`\n\n\
         This is a reviewable source scaffold, not an executable recursive agent. It has no LLM, \
         tool engine, constructor registration, autonomous code generation, or deployment binding. \
         Its sample receipt is marked `needs_input` for human review.\n"
    );
    let mut files = BTreeMap::new();
    files.insert("Cargo.toml".to_owned(), cargo_toml.into_bytes());
    files.insert("README.md".to_owned(), readme.into_bytes());
    files.insert(format!("{agent_id}.ipp.json"), ipp_bytes);
    files.insert("src/lib.rs".to_owned(), rust_source.into_bytes());

    let scaffold_digest = digest_scaffold_files(&files);
    Ok((files, ipp_digest, scaffold_digest))
}

fn write_recursive_scaffold_files(
    root: &Path,
    files: &BTreeMap<String, Vec<u8>>,
) -> Result<(), AppError> {
    for (relative, bytes) in files {
        let relative_path = Path::new(relative);
        if relative_path.is_absolute()
            || relative_path
                .components()
                .any(|component| !matches!(component, std::path::Component::Normal(_)))
        {
            return Err(AppError::internal(
                "recursive scaffold contains an unsafe relative file path",
            ));
        }
        let path = root.join(relative_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                AppError::storage(format!("cannot create scaffold directory: {error}"))
            })?;
        }
        write_new_file(&path, bytes)?;
    }
    Ok(())
}

fn write_new_file(path: &Path, bytes: &[u8]) -> Result<(), AppError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| {
            AppError::storage(format!(
                "cannot create generated file {}: {error}",
                path.display()
            ))
        })?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|error| {
            AppError::storage(format!(
                "cannot persist generated file {}: {error}",
                path.display()
            ))
        })
}

fn append_recursive_generation_audit(
    output_root: &Path,
    record: &Value,
    agent_id: &str,
) -> Result<(), AppError> {
    let path = output_root.join("generation_history.jsonl");
    let existing = match fs::metadata(&path) {
        Ok(metadata) if metadata.len() > MAX_RECURSIVE_AUDIT_BYTES => {
            return Err(AppError::capacity(
                "recursive generation audit history exceeds 8 MiB",
            ));
        }
        Ok(_) => fs::read(&path).map_err(|error| {
            AppError::storage(format!("cannot read recursive generation history: {error}"))
        })?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => {
            return Err(AppError::storage(format!(
                "cannot inspect recursive generation history: {error}"
            )));
        }
    };
    let mut encoded_record = serde_json::to_vec(record)
        .map_err(|error| AppError::internal(format!("generation audit encode failed: {error}")))?;
    encoded_record.push(b'\n');
    let total_size = existing
        .len()
        .saturating_add(encoded_record.len())
        .saturating_add(usize::from(
            !existing.is_empty() && !existing.ends_with(b"\n"),
        ));
    if total_size as u64 > MAX_RECURSIVE_AUDIT_BYTES {
        return Err(AppError::capacity(
            "recursive generation audit history exceeds 8 MiB",
        ));
    }
    let mut bytes = existing;
    if !bytes.is_empty() && !bytes.ends_with(b"\n") {
        bytes.push(b'\n');
    }
    bytes.extend_from_slice(&encoded_record);
    let temporary = output_root.join(format!(
        ".generation-history-{agent_id}-{}-{}.tmp",
        std::process::id(),
        now_unix_ms()?
    ));
    write_new_file(&temporary, &bytes)?;
    if let Err(error) = fs::rename(&temporary, &path) {
        let cleanup = fs::remove_file(&temporary);
        if let Err(cleanup_error) = cleanup {
            return Err(AppError::storage(format!(
                "cannot commit generation audit ({error}) and temporary cleanup failed ({cleanup_error})"
            )));
        }
        return Err(AppError::storage(format!(
            "cannot commit recursive generation audit: {error}"
        )));
    }
    Ok(())
}

fn read_recursive_scaffold_files(
    output_root: &Path,
    manifest: &RecursiveScaffoldManifest,
) -> Result<BTreeMap<String, Vec<u8>>, AppError> {
    let agent_directory = output_root.join(&manifest.agent_id);
    let mut files = BTreeMap::new();
    for name in recursive_scaffold_file_names(&manifest.agent_id) {
        let path = agent_directory.join(&name);
        let metadata = fs::metadata(&path).map_err(|error| {
            AppError::storage(format!(
                "cannot inspect scaffold file {}: {error}",
                path.display()
            ))
        })?;
        if metadata.len() > crate::ipp::MAX_IPP_BYTES as u64 {
            return Err(AppError::capacity(format!(
                "recursive scaffold file {} exceeds the 1 MiB verification limit",
                path.display()
            )));
        }
        let bytes = fs::read(&path).map_err(|error| {
            AppError::storage(format!(
                "cannot read scaffold file {}: {error}",
                path.display()
            ))
        })?;
        files.insert(name, bytes);
    }
    Ok(files)
}

fn normalize_recursive_diff_files(
    manifest: &RecursiveScaffoldManifest,
    files: BTreeMap<String, Vec<u8>>,
) -> BTreeMap<String, Vec<u8>> {
    let ipp_name = format!("{}.ipp.json", manifest.agent_id);
    files
        .into_iter()
        .map(|(name, bytes)| {
            (
                if name == ipp_name {
                    "agent.ipp.json".to_owned()
                } else {
                    name
                },
                bytes,
            )
        })
        .collect()
}

fn digest_scaffold_files(files: &BTreeMap<String, Vec<u8>>) -> String {
    let mut hasher = Sha256::new();
    for (name, bytes) in files {
        if name == "agent.json" {
            continue;
        }
        hasher.update(name.as_bytes());
        hasher.update([0]);
        hasher.update(bytes);
        hasher.update([0]);
    }
    format!("{:x}", hasher.finalize())
}

fn read_recursive_generation_audit(output_root: &Path) -> Result<Vec<Value>, AppError> {
    let path = output_root.join("generation_history.jsonl");
    let metadata = match fs::metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(AppError::storage(format!(
                "cannot inspect recursive generation audit: {error}"
            )));
        }
    };
    if metadata.len() > MAX_RECURSIVE_AUDIT_BYTES {
        return Err(AppError::capacity(
            "recursive generation audit history exceeds 8 MiB",
        ));
    }
    let source = fs::read_to_string(path)
        .map_err(|error| AppError::storage(format!("cannot read generation audit: {error}")))?;
    source
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty())
        .map(|(index, line)| {
            serde_json::from_str::<Value>(line).map_err(|error| {
                AppError::storage(format!(
                    "recursive generation audit line {} is invalid: {error}",
                    index + 1
                ))
            })
        })
        .collect()
}

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

fn recursive_agent_level(agent_id: &str) -> Result<u32, AppError> {
    let suffix = agent_id
        .strip_prefix("agent_a")
        .ok_or_else(|| AppError::bad_request("recursive agent ID must use the agent_aN format"))?;
    let level = suffix
        .parse::<u32>()
        .map_err(|_| AppError::bad_request("recursive agent ID must use the agent_aN format"))?;
    if level == 0 || format!("agent_a{level}") != agent_id {
        return Err(AppError::bad_request(
            "recursive agent ID must use a positive canonical agent_aN level",
        ));
    }
    Ok(level)
}

fn validate_recursive_task(task: &str) -> Result<(), AppError> {
    if task.trim().is_empty() {
        return Err(AppError::bad_request(
            "recursive generation task is required",
        ));
    }
    if task.len() > MAX_DESCRIPTION_BYTES {
        return Err(AppError::capacity(format!(
            "recursive generation task exceeds the {MAX_DESCRIPTION_BYTES}-byte limit"
        )));
    }
    if task.chars().any(|character| character == '\0') {
        return Err(AppError::bad_request(
            "recursive generation task contains a NUL character",
        ));
    }
    Ok(())
}

fn next_run_id() -> Result<String, AppError> {
    let sequence = NEXT_RUN_ID
        .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            current.checked_add(1)
        })
        .map_err(|_| AppError::capacity("run ID sequence is exhausted"))?;
    Ok(format!("run-{}-{sequence}", now_unix_ms()?))
}

fn next_request_id(seed: &str) -> String {
    let sequence = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
    format!("{}-{sequence}", truncate(seed, 96))
}

fn decrement_inflight(inflight: &mut BTreeMap<String, usize>, agent_id: &str) {
    if let Some(count) = inflight.get_mut(agent_id) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            inflight.remove(agent_id);
        }
    }
}

fn append_agent_memory(
    document: &mut StoreDocument,
    agent_id: &str,
    kind: &str,
    goal_id: Option<&str>,
    task_id: Option<&str>,
    text: String,
) -> Result<(), AppError> {
    if !document.agents.contains_key(agent_id) {
        return Err(AppError::not_found(format!(
            "agent {agent_id} was not found"
        )));
    }
    let entry = AgentMemoryEntry {
        kind: kind.to_owned(),
        goal_id: goal_id.map(str::to_owned),
        task_id: task_id.map(str::to_owned),
        text: truncate(&text, 4_000),
        timestamp_unix_ms: now_unix_ms()?,
    };
    let entries = document
        .agent_memory
        .entry(agent_id.to_owned())
        .or_default();
    entries.push(entry);
    if entries.len() > MAX_AGENT_MEMORY {
        let excess = entries.len() - MAX_AGENT_MEMORY;
        entries.drain(..excess);
    }
    Ok(())
}

fn validate_agent_selection(
    document: &StoreDocument,
    agent_ids: &[String],
    require_topology: bool,
) -> Result<Vec<String>, AppError> {
    if require_topology && agent_ids.is_empty() {
        return Err(AppError::bad_request(
            "select one or more agents explicitly",
        ));
    }
    if agent_ids.len() > document.agents.len() {
        return Err(AppError::capacity(
            "agent selection exceeds the registered roster",
        ));
    }
    let mut seen = HashSet::with_capacity(agent_ids.len());
    for agent_id in agent_ids {
        if !seen.insert(agent_id.as_str()) {
            return Err(AppError::bad_request(format!(
                "agent selection contains a duplicate: {agent_id}"
            )));
        }
        if !document.agents.contains_key(agent_id) {
            return Err(AppError::not_found(format!(
                "agent {agent_id} is not registered"
            )));
        }
        if require_topology && !document.resolved_agent_ids.contains(agent_id) {
            return Err(AppError::conflict(format!(
                "agent {agent_id} is outside the resolved IPP topology"
            )));
        }
    }
    Ok(agent_ids.to_vec())
}

fn resolve_team_selection(
    document: &StoreDocument,
    requested_team_id: Option<&str>,
    explicit_agent_ids: Option<Vec<String>>,
) -> Result<(Option<String>, Option<WorkflowTemplate>, Vec<String>), AppError> {
    if let Some(team_id) = requested_team_id {
        let team = document
            .teams
            .get(team_id)
            .ok_or_else(|| AppError::not_found(format!("team {team_id} was not found")))?;
        if let Some(explicit_agent_ids) = explicit_agent_ids {
            let selected = validate_agent_selection(document, &explicit_agent_ids, false)?;
            if !same_members(&selected, &team.agents) {
                return Err(AppError::conflict(
                    "explicit member selection does not match the saved team",
                ));
            }
        }
        return Ok((
            Some(team_id.to_owned()),
            Some(team.clone()),
            team.agents.clone(),
        ));
    }

    let selected = explicit_agent_ids.unwrap_or_else(|| document.active_agent_ids.clone());
    if selected.is_empty() {
        return Err(AppError::bad_request(
            "commit a team or explicit agent selection before starting",
        ));
    }
    let selected = validate_agent_selection(document, &selected, false)?;
    if let Some(team_id) = document.active_team_id.as_deref()
        && let Some(team) = document.teams.get(team_id)
        && same_members(&selected, &team.agents)
    {
        return Ok((Some(team_id.to_owned()), Some(team.clone()), selected));
    }
    Ok((None, None, selected))
}

fn same_members(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left.iter().collect::<HashSet<_>>() == right.iter().collect::<HashSet<_>>()
}

fn should_social_reply(
    agent_id: &str,
    message_id: u64,
    social_capacity: u8,
    kind: MessageKind,
) -> bool {
    if kind == MessageKind::DirectMessage {
        return true;
    }
    if social_capacity == 0 {
        return false;
    }
    let hash = agent_id.bytes().fold(message_id, |state, byte| {
        state.wrapping_mul(31).wrapping_add(u64::from(byte))
    });
    hash % 100 < u64::from(social_capacity.min(100))
}

fn truncate(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_owned();
    }
    let mut end = max_bytes.min(value.len());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}

fn message_error(error: MessageError) -> AppError {
    match error {
        MessageError::UnknownAgent(agent_id) => {
            AppError::not_found(format!("agent {agent_id} was not found"))
        }
        MessageError::CursorExpired {
            oldest_available_id,
        } => AppError::new(
            410,
            "cursor_expired",
            format!("message cursor expired; oldest available ID is {oldest_available_id}"),
        ),
        error @ (MessageError::CapacityExceeded
        | MessageError::TooManyAgents { .. }
        | MessageError::MessageTooLarge { .. }
        | MessageError::TooManyTags { .. }) => AppError::capacity(error.to_string()),
        error @ (MessageError::InvalidAgentId
        | MessageError::DuplicateAgentId(_)
        | MessageError::EmptyText
        | MessageError::InvalidMetadata(_)
        | MessageError::InvalidPolicy(_)
        | MessageError::InvalidLimit) => AppError::bad_request(error.to_string()),
        MessageError::Persistence(message) => AppError::storage(message),
        error => AppError::internal(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(1);

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!(
                "iws-service-test-{}-{}",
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

    struct TestRecursiveOutput(PathBuf);

    impl TestRecursiveOutput {
        fn new() -> Self {
            Self(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("target")
                    .join(format!(
                        "recursive-scaffold-test-{}-{}",
                        std::process::id(),
                        NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed)
                    )),
            )
        }
    }

    impl Drop for TestRecursiveOutput {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn wait_for_task_status(
        service: &MultiAgentService,
        goal_id: &str,
        task_id: &str,
        expected: TaskStatus,
    ) -> TaskRecord {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            service.refresh().expect("service refresh should succeed");
            let goal = service.goal(goal_id).expect("goal should be readable");
            let task = goal
                .tasks
                .get(task_id)
                .expect("task should remain in its goal")
                .clone();
            if task.status == expected {
                return task;
            }
            assert!(
                Instant::now() < deadline,
                "task {task_id} did not reach {expected:?}; reached {:?}",
                task.status
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn task_for_agent(goal: &GoalRecord, agent_id: &str) -> TaskRecord {
        goal.tasks
            .values()
            .find(|task| task.assignee_agent_id == agent_id)
            .cloned()
            .unwrap_or_else(|| panic!("no task is assigned to {agent_id}"))
    }

    #[test]
    fn recursive_generation_creates_audited_rust_and_valid_ipp_scaffolds() {
        let directory = TestDirectory::new();
        let output = TestRecursiveOutput::new();
        let service = MultiAgentService::open_with_recursive_output(&directory.0, &output.0)
            .expect("service should open");
        let before = service.store.snapshot().expect("workspace should load");
        let status = service
            .recursive_generation_status()
            .expect("recursive capability should load");
        assert_eq!(status["available"], true);
        assert_eq!(status["status"], "local_scaffold_only");
        assert_eq!(status["default_parent_agent_id"], "agent_a1");
        assert_eq!(status["default_target_agent_id"], "agent_a2");
        assert_eq!(status["chain"].as_array().map(Vec::len), Some(0));

        let task = "Create the next agent for local receipt review.";
        let result = service
            .request_recursive_generation("agent_a1", task)
            .expect("local scaffold generation should succeed");
        assert_eq!(result["agent_id"], "agent_a2");
        assert_eq!(result["parent_agent_id"], "agent_a1");
        assert_eq!(result["status"], "scaffold_generated_needs_review");
        assert_eq!(result["autonomous_agent_created"], false);
        assert_eq!(result["ipp_validation_status"], "conditional");
        let agent_a2 = output.0.join("agent_a2");
        assert!(agent_a2.join("Cargo.toml").is_file());
        assert!(agent_a2.join("src").join("lib.rs").is_file());
        assert!(agent_a2.join("agent_a2.ipp.json").is_file());
        assert!(
            fs::read_to_string(agent_a2.join("Cargo.toml"))
                .expect("generated crate manifest should be readable")
                .contains("[workspace]")
        );
        let manifest: RecursiveScaffoldManifest = serde_json::from_slice(
            &fs::read(agent_a2.join("agent.json")).expect("manifest should be written"),
        )
        .expect("manifest should be valid JSON");
        assert_eq!(manifest.task, task);
        assert_eq!(manifest.status, "scaffold_only");
        let ipp: Value = serde_json::from_slice(
            &fs::read(agent_a2.join("agent_a2.ipp.json")).expect("IPP should be written"),
        )
        .expect("IPP should be valid JSON");
        assert_eq!(
            crate::ipp::validate_ipp_value(&ipp).status,
            crate::ipp::ConstructionStatus::Conditional
        );
        let generated_source = fs::read_to_string(agent_a2.join("src").join("lib.rs"))
            .expect("generated source should be readable");
        assert!(generated_source.contains("pub const AGENT_ID: &str = \"agent_a2\";"));
        assert!(!generated_source.contains(task));

        let result = service
            .request_recursive_generation("agent_a2", "Build the third scaffold.")
            .expect("parent chain should derive the next child ID");
        assert_eq!(result["agent_id"], "agent_a3");
        let verification = service
            .verify_recursive_scaffold("agent_a2")
            .expect("static scaffold verification should run");
        assert_eq!(verification["status"], "conditional");
        assert_eq!(verification["activated"], false);
        assert_eq!(verification["checks"].as_array().map(Vec::len), Some(4));
        let diff = service
            .diff_recursive_scaffolds("agent_a2", "agent_a3")
            .expect("generated scaffolds should be comparable");
        assert_eq!(diff["agent_a"], "agent_a2");
        assert_eq!(diff["agent_b"], "agent_a3");
        assert_eq!(diff["files"].as_array().map(Vec::len), Some(5));
        assert!(diff["different"].as_u64().unwrap_or_default() > 0);
        let source_path = output.0.join("agent_a2").join("src").join("lib.rs");
        let mut tampered_source =
            fs::read(&source_path).expect("generated source should be readable");
        tampered_source.extend_from_slice(b"\n// changed after generation\n");
        fs::write(&source_path, tampered_source).expect("tamper fixture should be written");
        let tampered = service
            .verify_recursive_scaffold("agent_a2")
            .expect("static verification should report tampering");
        assert_eq!(tampered["status"], "rejected");
        assert!(
            tampered["checks"]
                .as_array()
                .expect("verification checks should be listed")
                .iter()
                .any(|check| {
                    check["name"] == "scaffold_sha256" && check["status"] == "rejected"
                })
        );
        let chain = service
            .recursive_chain()
            .expect("generated chain should load");
        assert_eq!(chain["count"], 2);
        let audit = fs::read_to_string(output.0.join("generation_history.jsonl"))
            .expect("audit log should be appended");
        assert_eq!(audit.lines().count(), 2);
        assert!(audit.contains("recursive_scaffold_generated"));

        let after = service
            .store
            .snapshot()
            .expect("workspace should remain readable");
        assert_eq!(before.goals, after.goals);
        assert_eq!(before.teams, after.teams);
        assert_eq!(before.next_goal_seq, after.next_goal_seq);

        let duplicate = service
            .request_recursive_generation("agent_a1", "Try to overwrite agent_a2.")
            .expect_err("existing scaffolds must not be overwritten");
        assert_eq!(duplicate.status, 409);
        let invalid = service
            .request_recursive_generation("agent_a1", " ")
            .expect_err("task spec must not be empty");
        assert_eq!(invalid.status, 400);
        let instruction = service
            .request_recursive_instruction("agent_a2", "Run autonomously.")
            .expect_err("live recursive instructions require an agent runtime");
        assert_eq!(instruction.status, 501);
        assert_eq!(instruction.code, "recursive_instruction_unavailable");
    }

    #[test]
    fn swarm_requires_committed_selection_and_receipts_wait_for_human_review() {
        let directory = TestDirectory::new();
        let service = MultiAgentService::open(&directory.0).expect("service should open");
        let empty_start = service
            .start_swarm(StartRequest {
                goal: "Must not use the whole roster".to_owned(),
                instructions: "Do bounded work.".to_owned(),
                goal_id: None,
                team_id: None,
                agent_ids: None,
            })
            .expect_err("an empty selection must not start every agent");
        assert_eq!(empty_start.status, 400);

        let agent_id = "Codex_01_Alice".to_owned();
        service
            .activate_team(None, Some(vec![agent_id.clone()]))
            .expect("one explicit agent should be committable");
        let started = service
            .start_swarm(StartRequest {
                goal: "Review one policy".to_owned(),
                instructions: "Review the supplied policy notes.".to_owned(),
                goal_id: None,
                team_id: None,
                agent_ids: None,
            })
            .expect("committed selection should start");
        assert_eq!(started.agents, vec![agent_id.clone()]);
        assert_eq!(started.started, vec![agent_id.clone()]);

        let goal = service.goal(&started.goal_id).expect("goal should exist");
        let task = task_for_agent(&goal, &agent_id);
        let task = wait_for_task_status(
            &service,
            &started.goal_id,
            &task.task_id,
            TaskStatus::NeedsInput,
        );
        assert!(
            task.notes
                .last()
                .is_some_and(|note| note.contains("awaiting human review"))
        );
        assert!(
            service
                .chat_recent(100)
                .expect("chat history should be available")
                .iter()
                .any(|message| {
                    message.author_agent_id == agent_id
                        && message.tags.iter().any(|tag| tag == "swarm")
                })
        );

        service
            .update_task(
                &started.goal_id,
                &task.task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    assignee_agent_id: None,
                    note: Some("Reviewed by the operator.".to_owned()),
                    author_agent_id: "user".to_owned(),
                },
            )
            .expect("operator may settle the local receipt");
        assert_eq!(
            service.list_agents().expect("roster should read")[0].status,
            "done"
        );
    }

    #[test]
    fn editing_a_committed_team_requires_a_new_explicit_commit() {
        let directory = TestDirectory::new();
        let service = MultiAgentService::open(&directory.0).expect("service should open");
        let team_id = "review-team";
        let agent_ids = vec!["Codex_01_Alice".to_owned()];
        let team = json!({
            "version": 1,
            "id": team_id,
            "name": "Review team",
            "agents": agent_ids.clone(),
            "edges": [],
            "positions": {}
        });
        service.save_team(&team).expect("team should validate");
        service
            .activate_team(Some(team_id), Some(vec!["Codex_01_Alice".to_owned()]))
            .expect("team should be explicitly committed");
        service
            .save_team(&json!({
                "version": 1,
                "id": team_id,
                "name": "Edited review team",
                "agents": ["Codex_01_Alice"],
                "edges": [],
                "positions": {}
            }))
            .expect("updated team should validate");
        let active = service
            .active_team()
            .expect("active selection should be readable");
        assert!(active.team_id.is_none());
        assert!(active.agent_ids.is_empty());
    }

    #[test]
    fn workflow_success_trigger_waits_for_human_settlement_before_advancing() {
        let directory = TestDirectory::new();
        let service = MultiAgentService::open(&directory.0).expect("service should open");
        let alice = "Codex_01_Alice".to_owned();
        let catherine = "Codex_02_Catherine".to_owned();
        let team_id = "alice-to-catherine";
        service
            .save_team(&json!({
                "version": 1,
                "id": team_id,
                "name": "Alice then Catherine",
                "agents": [alice, catherine],
                "edges": [
                    {"from": "Codex_01_Alice", "to": "Codex_02_Catherine", "trigger": "success"}
                ],
                "positions": {}
            }))
            .expect("workflow team should validate");
        service
            .activate_team(
                Some(team_id),
                Some(vec![
                    "Codex_01_Alice".to_owned(),
                    "Codex_02_Catherine".to_owned(),
                ]),
            )
            .expect("workflow team should be committed");
        let started = service
            .start_swarm(StartRequest {
                goal: "Review a source".to_owned(),
                instructions: "Review the source and pass the result onward.".to_owned(),
                goal_id: None,
                team_id: Some(team_id.to_owned()),
                agent_ids: Some(vec![
                    "Codex_01_Alice".to_owned(),
                    "Codex_02_Catherine".to_owned(),
                ]),
            })
            .expect("workflow should start");
        assert_eq!(started.initial_agents, vec!["Codex_01_Alice"]);

        let first_goal = service.goal(&started.goal_id).expect("goal should exist");
        let first_task = task_for_agent(&first_goal, "Codex_01_Alice");
        let first_task = wait_for_task_status(
            &service,
            &started.goal_id,
            &first_task.task_id,
            TaskStatus::NeedsInput,
        );
        assert!(
            service
                .goal(&started.goal_id)
                .expect("goal should still exist")
                .tasks
                .values()
                .all(|task| task.assignee_agent_id != "Codex_02_Catherine")
        );
        service
            .update_task(
                &started.goal_id,
                &first_task.task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    assignee_agent_id: None,
                    note: Some("Operator approved the local receipt.".to_owned()),
                    author_agent_id: "user".to_owned(),
                },
            )
            .expect("human completion should advance the workflow");

        let goal = service.goal(&started.goal_id).expect("goal should exist");
        let second_task = task_for_agent(&goal, "Codex_02_Catherine");
        assert!(second_task.description.contains("Predecessor task notes"));
        assert!(second_task.description.contains("Local handler receipt"));
        wait_for_task_status(
            &service,
            &started.goal_id,
            &second_task.task_id,
            TaskStatus::NeedsInput,
        );
        service
            .update_task(
                &started.goal_id,
                &second_task.task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Completed),
                    assignee_agent_id: None,
                    note: Some("Second local receipt reviewed.".to_owned()),
                    author_agent_id: "user".to_owned(),
                },
            )
            .expect("second human settlement should finish the workflow");
        assert!(
            service.runs().expect("workflow status should be readable")["runs"]
                .as_array()
                .is_some_and(Vec::is_empty)
        );
    }

    #[test]
    fn workflow_failure_trigger_dispatches_with_bounded_predecessor_notes() {
        let directory = TestDirectory::new();
        let service = MultiAgentService::open(&directory.0).expect("service should open");
        let team_id = "failure-review-chain";
        let selected = vec!["Codex_01_Alice".to_owned(), "Codex_02_Catherine".to_owned()];
        service
            .save_team(&json!({
                "version": 1,
                "id": team_id,
                "name": "Failure review chain",
                "agents": selected,
                "edges": [
                    {"from": "Codex_01_Alice", "to": "Codex_02_Catherine", "trigger": "failure"}
                ]
            }))
            .expect("failure workflow should validate");
        service
            .activate_team(Some(team_id), Some(selected.clone()))
            .expect("failure workflow should be committed");
        let started = service
            .start_swarm(StartRequest {
                goal: "Review failed evidence".to_owned(),
                instructions: "Review the evidence, then settle the result.".to_owned(),
                goal_id: None,
                team_id: Some(team_id.to_owned()),
                agent_ids: Some(selected),
            })
            .expect("failure workflow should start");
        let goal = service.goal(&started.goal_id).expect("goal should exist");
        let first = task_for_agent(&goal, "Codex_01_Alice");
        let first = wait_for_task_status(
            &service,
            &started.goal_id,
            &first.task_id,
            TaskStatus::NeedsInput,
        );
        service
            .update_task(
                &started.goal_id,
                &first.task_id,
                TaskUpdate {
                    status: Some(TaskStatus::Failed),
                    assignee_agent_id: None,
                    note: Some("Operator rejected the local receipt.".to_owned()),
                    author_agent_id: "user".to_owned(),
                },
            )
            .expect("operator failure should advance a failure edge");
        let goal = service.goal(&started.goal_id).expect("goal should remain");
        let second = task_for_agent(&goal, "Codex_02_Catherine");
        assert!(second.description.contains("Predecessor task notes"));
        assert!(second.description.contains("Local handler receipt"));
        wait_for_task_status(
            &service,
            &started.goal_id,
            &second.task_id,
            TaskStatus::NeedsInput,
        );
        service
            .stop_swarm()
            .expect("pending downstream work should stop");
    }

    #[test]
    fn direct_chat_gets_one_local_reply_and_stop_cancels_waiting_workflow_tasks() {
        let directory = TestDirectory::new();
        let service = MultiAgentService::open(&directory.0).expect("service should open");
        let agent_id = "Codex_01_Alice".to_owned();
        service
            .post_chat(
                &agent_id,
                "Can you acknowledge this message?".to_owned(),
                None,
                Vec::new(),
            )
            .expect("direct message should post");
        let deadline = Instant::now() + Duration::from_secs(5);
        let reply = loop {
            service.refresh().expect("service refresh should succeed");
            if let Some(message) = service
                .chat_recent(100)
                .expect("chat history should read")
                .into_iter()
                .find(|message| {
                    message.author_agent_id == agent_id
                        && message.tags.iter().any(|tag| tag == "reply")
                })
            {
                break message;
            }
            assert!(
                Instant::now() < deadline,
                "local direct reply did not arrive"
            );
            thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(reply.to_agent_id, "chat_board");
        assert!(reply.text.contains("local social reply"));
        assert!(reply.tags.iter().any(|tag| tag == "system"));

        let template_id = "stop-review-chain";
        service
            .save_team(&json!({
                "version": 1,
                "id": template_id,
                "name": "Stop review chain",
                "agents": ["Codex_01_Alice", "Codex_02_Catherine"],
                "edges": [
                    {"from": "Codex_01_Alice", "to": "Codex_02_Catherine", "trigger": "success"}
                ]
            }))
            .expect("team should validate");
        let selected = vec!["Codex_01_Alice".to_owned(), "Codex_02_Catherine".to_owned()];
        service
            .activate_team(Some(template_id), Some(selected.clone()))
            .expect("team should be committed");
        let started = service
            .start_swarm(StartRequest {
                goal: "Stop test".to_owned(),
                instructions: "Wait for operator review.".to_owned(),
                goal_id: None,
                team_id: Some(template_id.to_owned()),
                agent_ids: Some(selected),
            })
            .expect("workflow should start");
        let goal = service.goal(&started.goal_id).expect("goal should exist");
        let task = task_for_agent(&goal, "Codex_01_Alice");
        wait_for_task_status(
            &service,
            &started.goal_id,
            &task.task_id,
            TaskStatus::NeedsInput,
        );
        let stop_result = service.stop_swarm().expect("run should stop");
        assert_eq!(stop_result["tasks_canceled"], 1);
        assert_eq!(
            service
                .goal(&started.goal_id)
                .expect("goal should remain")
                .tasks[&task.task_id]
                .status,
            TaskStatus::Canceled
        );
        assert!(
            service.runs().expect("runs should read")["runs"]
                .as_array()
                .is_some_and(Vec::is_empty)
        );
    }
}
