use crate::bus::{AuditEvent, BusError, EventBus};
use crate::message::{
    AgentMessage, MAX_AGENT_ID_BYTES, MAX_REGISTERED_AGENTS, MessageDestination, MessageError,
    MessageHub,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub const MAX_TASK_BYTES: usize = 1024 * 1024;
pub const MAX_AGENT_QUEUE_CAPACITY: usize = 1024;
pub const MAX_AGENT_COUNT: usize = MAX_REGISTERED_AGENTS;

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct AgentAddress {
    pub node_id: String,
    pub channel_id: String,
}

#[derive(Clone)]
pub struct ResolvedTopology {
    downstream: HashSet<AgentAddress>,
}

impl ResolvedTopology {
    pub fn new(endpoints: impl IntoIterator<Item = AgentAddress>) -> Self {
        Self {
            downstream: endpoints.into_iter().collect(),
        }
    }

    pub fn contains(&self, address: &AgentAddress) -> bool {
        self.downstream.contains(address)
    }

    pub fn downstream(&self) -> &HashSet<AgentAddress> {
        &self.downstream
    }
}

pub struct AgentBinding {
    pub agent_id: String,
    pub address: AgentAddress,
    pub handler: Arc<dyn AgentHandler>,
}

impl AgentBinding {
    pub fn new(
        agent_id: impl Into<String>,
        address: AgentAddress,
        handler: Arc<dyn AgentHandler>,
    ) -> Self {
        Self {
            agent_id: agent_id.into(),
            address,
            handler,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AgentTask {
    pub task_id: String,
    pub request_id: String,
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub goal_id: Option<String>,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentCompletion {
    pub task_id: String,
    pub request_id: String,
    pub agent_id: String,
    pub outcome: Result<String, AgentFault>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentFault {
    pub code: String,
    pub message: String,
}

impl AgentFault {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

pub trait AgentHandler: Send + Sync + 'static {
    fn handle(&self, task: &AgentTask, context: &AgentContext) -> Result<String, AgentFault>;
}

#[derive(Clone)]
pub struct AgentContext {
    agent_id: String,
    bus: EventBus,
    messages: MessageHub,
}

impl AgentContext {
    pub fn agent_id(&self) -> &str {
        &self.agent_id
    }

    pub fn emit(
        &self,
        event_type: impl Into<String>,
        request_id: Option<String>,
        data: Value,
    ) -> Result<AuditEvent, BusError> {
        self.bus
            .emit(event_type, self.agent_id.clone(), request_id, data)
    }

    pub fn send_direct(
        &self,
        recipient: impl Into<String>,
        text: impl Into<String>,
        goal_id: Option<String>,
    ) -> Result<AgentMessage, MessageError> {
        self.messages.post(
            &self.agent_id,
            MessageDestination::Agent(recipient.into()),
            goal_id,
            text.into(),
            Vec::new(),
        )
    }

    pub fn broadcast(
        &self,
        text: impl Into<String>,
        goal_id: Option<String>,
        tags: Vec<String>,
    ) -> Result<AgentMessage, MessageError> {
        self.messages.post(
            &self.agent_id,
            MessageDestination::Agents,
            goal_id,
            text.into(),
            tags,
        )
    }

    pub fn post_board(
        &self,
        text: impl Into<String>,
        goal_id: Option<String>,
        tags: Vec<String>,
    ) -> Result<AgentMessage, MessageError> {
        self.messages.post(
            &self.agent_id,
            MessageDestination::Board,
            goal_id,
            text.into(),
            tags,
        )
    }

    pub fn inbox(
        &self,
        after_message_id: u64,
        limit: usize,
    ) -> Result<Vec<AgentMessage>, MessageError> {
        self.messages.inbox(&self.agent_id, after_message_id, limit)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum DispatchError {
    NoBindings,
    InvalidCapacity,
    InvalidAgentId,
    InvalidAddress(String),
    DuplicateAgentId(String),
    DuplicateAddress(AgentAddress),
    UnknownTopologyEndpoint(AgentAddress),
    MessageHubMissingAgent(String),
    UnknownAgent(String),
    OutsideTopology(String),
    InvalidTask(String),
    QueueFull(String),
    WorkerStopped(String),
    WorkerStart(String),
    WorkerPanicked(String),
    AuditFailedBeforeDispatch { task_id: String, reason: String },
    GenerationExhausted,
    CompletionChannelClosed,
    CompletionReceiverPoisoned,
    TopologyLockPoisoned,
}

impl fmt::Display for DispatchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoBindings => formatter.write_str("agent pool requires at least one binding"),
            Self::InvalidCapacity => formatter.write_str(
                "concurrency and queue capacities must be within their positive configured limits",
            ),
            Self::InvalidAgentId => formatter.write_str("agent ID must not be empty"),
            Self::InvalidAddress(agent_id) => {
                write!(
                    formatter,
                    "IPP node/channel address is incomplete for {agent_id}"
                )
            }
            Self::DuplicateAgentId(agent_id) => write!(formatter, "duplicate agent ID: {agent_id}"),
            Self::DuplicateAddress(address) => write!(
                formatter,
                "duplicate IPP endpoint: {} / {}",
                address.node_id, address.channel_id
            ),
            Self::UnknownTopologyEndpoint(address) => write!(
                formatter,
                "resolved topology references an unbound endpoint: {} / {}",
                address.node_id, address.channel_id
            ),
            Self::MessageHubMissingAgent(agent_id) => write!(
                formatter,
                "message hub does not contain registered agent {agent_id}"
            ),
            Self::UnknownAgent(agent_id) => write!(formatter, "unknown agent ID: {agent_id}"),
            Self::OutsideTopology(agent_id) => {
                write!(
                    formatter,
                    "agent is not an admitted topology target: {agent_id}"
                )
            }
            Self::InvalidTask(message) => write!(formatter, "invalid agent task: {message}"),
            Self::QueueFull(agent_id) => write!(formatter, "agent task queue is full: {agent_id}"),
            Self::WorkerStopped(agent_id) => {
                write!(formatter, "agent worker is stopped: {agent_id}")
            }
            Self::WorkerStart(message) => {
                write!(formatter, "could not start agent worker: {message}")
            }
            Self::WorkerPanicked(agent_id) => {
                write!(
                    formatter,
                    "agent worker terminated unexpectedly: {agent_id}"
                )
            }
            Self::AuditFailedBeforeDispatch { task_id, reason } => write!(
                formatter,
                "task {task_id} was not dispatched because its audit record failed: {reason}"
            ),
            Self::GenerationExhausted => {
                formatter.write_str("agent pool cancellation generation is exhausted")
            }
            Self::CompletionChannelClosed => {
                formatter.write_str("agent completion channel is closed")
            }
            Self::CompletionReceiverPoisoned => {
                formatter.write_str("agent completion receiver lock is poisoned")
            }
            Self::TopologyLockPoisoned => formatter.write_str("resolved topology lock is poisoned"),
        }
    }
}

impl std::error::Error for DispatchError {}

pub struct AgentPool {
    senders: BTreeMap<String, SyncSender<QueuedAgentTask>>,
    addresses: BTreeMap<String, AgentAddress>,
    resolved_topology: RwLock<HashSet<AgentAddress>>,
    limiter: Arc<Semaphore>,
    workers: Vec<(String, JoinHandle<()>)>,
    bus: EventBus,
    completion_receiver: Mutex<Receiver<AgentCompletion>>,
    generation: Arc<AtomicU64>,
}

impl AgentPool {
    pub fn new(
        bindings: Vec<AgentBinding>,
        topology: ResolvedTopology,
        max_concurrent: usize,
        queue_capacity: usize,
        bus: EventBus,
        messages: MessageHub,
    ) -> Result<Self, DispatchError> {
        if bindings.is_empty() {
            return Err(DispatchError::NoBindings);
        }
        if bindings.len() > MAX_AGENT_COUNT
            || max_concurrent == 0
            || max_concurrent > bindings.len()
            || queue_capacity == 0
            || queue_capacity > MAX_AGENT_QUEUE_CAPACITY
        {
            return Err(DispatchError::InvalidCapacity);
        }

        let mut agent_ids = HashSet::new();
        let mut addresses = HashSet::new();
        for binding in &bindings {
            if binding.agent_id.trim().is_empty() {
                return Err(DispatchError::InvalidAgentId);
            }
            if binding.address.node_id.trim().is_empty()
                || binding.address.node_id.len() > MAX_AGENT_ID_BYTES
                || binding.address.node_id.chars().any(char::is_control)
                || binding.address.channel_id.trim().is_empty()
                || binding.address.channel_id.len() > MAX_AGENT_ID_BYTES
                || binding.address.channel_id.chars().any(char::is_control)
            {
                return Err(DispatchError::InvalidAddress(binding.agent_id.clone()));
            }
            if !agent_ids.insert(binding.agent_id.clone()) {
                return Err(DispatchError::DuplicateAgentId(binding.agent_id.clone()));
            }
            if !addresses.insert(binding.address.clone()) {
                return Err(DispatchError::DuplicateAddress(binding.address.clone()));
            }
            if !messages.contains_agent(&binding.agent_id) {
                return Err(DispatchError::MessageHubMissingAgent(
                    binding.agent_id.clone(),
                ));
            }
        }
        let bound_addresses: HashSet<_> = bindings
            .iter()
            .map(|binding| binding.address.clone())
            .collect();
        if let Some(unbound) = topology
            .downstream()
            .iter()
            .find(|address| !bound_addresses.contains(*address))
        {
            return Err(DispatchError::UnknownTopologyEndpoint(unbound.clone()));
        }

        let limiter = Arc::new(Semaphore::new(max_concurrent));
        let generation = Arc::new(AtomicU64::new(0));
        let completion_capacity = bindings
            .len()
            .checked_mul(queue_capacity + 1)
            .ok_or(DispatchError::InvalidCapacity)?;
        let (completion_sender, completion_receiver) = mpsc::sync_channel(completion_capacity);
        let mut senders = BTreeMap::new();
        let mut endpoint_by_agent = BTreeMap::new();
        let mut workers: Vec<(String, JoinHandle<()>)> = Vec::new();
        for binding in bindings {
            let agent_id = binding.agent_id;
            let context = AgentContext {
                agent_id: agent_id.clone(),
                bus: bus.clone(),
                messages: messages.clone(),
            };
            let (sender, receiver) = mpsc::sync_channel(queue_capacity);
            let worker_id = agent_id.clone();
            let worker_bus = bus.clone();
            let worker_limiter = Arc::clone(&limiter);
            let worker_generation = Arc::clone(&generation);
            let worker_completion_sender = completion_sender.clone();
            let handler = binding.handler;
            let worker = thread::Builder::new()
                .name(format!("iws-agent-{worker_id}"))
                .spawn(move || {
                    run_worker(
                        worker_id,
                        receiver,
                        handler,
                        context,
                        worker_limiter,
                        worker_bus,
                        worker_completion_sender,
                        worker_generation,
                    )
                });
            let worker = match worker {
                Ok(worker) => worker,
                Err(error) => {
                    drop(sender);
                    drop(senders);
                    for (_, handle) in workers {
                        let _ = handle.join();
                    }
                    return Err(DispatchError::WorkerStart(error.to_string()));
                }
            };
            endpoint_by_agent.insert(agent_id.clone(), binding.address);
            senders.insert(agent_id.clone(), sender);
            workers.push((agent_id, worker));
        }
        drop(completion_sender);

        Ok(Self {
            senders,
            addresses: endpoint_by_agent,
            resolved_topology: RwLock::new(topology.downstream().clone()),
            limiter,
            workers,
            bus,
            completion_receiver: Mutex::new(completion_receiver),
            generation,
        })
    }

    pub fn cancel_pending(&self) -> Result<u64, DispatchError> {
        let current = self.generation.load(Ordering::Acquire);
        let next = current
            .checked_add(1)
            .ok_or(DispatchError::GenerationExhausted)?;
        self.bus
            .emit(
                "agent_cancel_requested",
                "portal",
                None,
                json!({"generation": next}),
            )
            .map_err(|error| DispatchError::AuditFailedBeforeDispatch {
                task_id: "pool-cancel".to_owned(),
                reason: error.to_string(),
            })?;
        self.generation.store(next, Ordering::Release);
        Ok(next)
    }

    pub fn set_resolved_topology(&self, topology: ResolvedTopology) -> Result<(), DispatchError> {
        let known: HashSet<_> = self.addresses.values().cloned().collect();
        if let Some(unbound) = topology
            .downstream()
            .iter()
            .find(|address| !known.contains(*address))
        {
            return Err(DispatchError::UnknownTopologyEndpoint(unbound.clone()));
        }
        *self
            .resolved_topology
            .write()
            .map_err(|_| DispatchError::TopologyLockPoisoned)? = topology.downstream;
        Ok(())
    }

    pub fn resolved_agent_ids(&self) -> Result<Vec<String>, DispatchError> {
        let topology = self
            .resolved_topology
            .read()
            .map_err(|_| DispatchError::TopologyLockPoisoned)?;
        Ok(self
            .addresses
            .iter()
            .filter(|(_, address)| topology.contains(*address))
            .map(|(agent_id, _)| agent_id.clone())
            .collect())
    }

    pub fn set_max_concurrent(&self, max_concurrent: usize) -> Result<(), DispatchError> {
        if max_concurrent == 0 || max_concurrent > self.senders.len() {
            return Err(DispatchError::InvalidCapacity);
        }
        self.limiter.set_limit(max_concurrent);
        Ok(())
    }

    pub fn dispatch(&self, task: AgentTask) -> Result<u64, DispatchError> {
        if task.task_id.trim().is_empty() || task.request_id.trim().is_empty() {
            return Err(DispatchError::InvalidTask(
                "task_id and request_id must not be empty".to_owned(),
            ));
        }
        if task.text.len() > MAX_TASK_BYTES {
            return Err(DispatchError::InvalidTask(format!(
                "task text exceeds the {MAX_TASK_BYTES}-byte limit"
            )));
        }
        let agent_id = task.agent_id.clone();
        if !self.senders.contains_key(&agent_id) {
            return Err(DispatchError::UnknownAgent(agent_id));
        }
        let address = self
            .addresses
            .get(&task.agent_id)
            .expect("agent binding was checked above");
        if !self
            .resolved_topology
            .read()
            .map_err(|_| DispatchError::TopologyLockPoisoned)?
            .contains(address)
        {
            return Err(DispatchError::OutsideTopology(task.agent_id));
        }
        let task_id = task.task_id.clone();
        let request_id = task.request_id.clone();
        let attempt = self
            .bus
            .emit(
                "agent_dispatch_attempted",
                agent_id.clone(),
                Some(request_id.clone()),
                json!({"task_id": task_id}),
            )
            .map_err(|error| DispatchError::AuditFailedBeforeDispatch {
                task_id: task_id.clone(),
                reason: error.to_string(),
            })?;
        let sender = self
            .senders
            .get(&agent_id)
            .expect("agent binding was checked above");
        let queued = QueuedAgentTask {
            task,
            generation: self.generation.load(Ordering::Acquire),
        };
        match sender.try_send(queued) {
            Ok(()) => Ok(attempt.seq),
            Err(TrySendError::Full(_)) => {
                self.record_rejection(&agent_id, &task_id, &request_id, "queue_full")?;
                Err(DispatchError::QueueFull(agent_id))
            }
            Err(TrySendError::Disconnected(_)) => {
                self.record_rejection(&agent_id, &task_id, &request_id, "worker_stopped")?;
                Err(DispatchError::WorkerStopped(agent_id))
            }
        }
    }

    /// Drain admitted work and return completions not already consumed.
    pub fn shutdown(&mut self) -> Result<Vec<AgentCompletion>, DispatchError> {
        self.senders.clear();
        let receiver = self
            .completion_receiver
            .lock()
            .map_err(|_| DispatchError::CompletionReceiverPoisoned)?;
        let mut completions = Vec::new();
        while self.workers.iter().any(|(_, worker)| !worker.is_finished()) {
            match receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(completion) => completions.push(completion),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
        while let Ok(completion) = receiver.try_recv() {
            completions.push(completion);
        }
        drop(receiver);

        let mut first_panic = None;
        for (agent_id, worker) in self.workers.drain(..) {
            if worker.join().is_err() && first_panic.is_none() {
                first_panic = Some(agent_id);
            }
        }
        if let Some(agent_id) = first_panic {
            return Err(DispatchError::WorkerPanicked(agent_id));
        }
        Ok(completions)
    }

    pub fn agent_ids(&self) -> Vec<String> {
        self.senders.keys().cloned().collect()
    }

    fn record_rejection(
        &self,
        agent_id: &str,
        task_id: &str,
        request_id: &str,
        reason: &str,
    ) -> Result<(), DispatchError> {
        self.bus
            .emit(
                "agent_dispatch_rejected",
                agent_id,
                Some(request_id.to_owned()),
                json!({"task_id": task_id, "reason": reason}),
            )
            .map(|_| ())
            .map_err(|error| DispatchError::AuditFailedBeforeDispatch {
                task_id: task_id.to_owned(),
                reason: format!("{reason}; rejection audit failed: {error}"),
            })
    }

    /// Wait for one completion; `None` means the timeout elapsed.
    pub fn recv_completion(
        &self,
        timeout: Duration,
    ) -> Result<Option<AgentCompletion>, DispatchError> {
        let receiver = self
            .completion_receiver
            .lock()
            .map_err(|_| DispatchError::CompletionReceiverPoisoned)?;
        match receiver.recv_timeout(timeout) {
            Ok(completion) => Ok(Some(completion)),
            Err(RecvTimeoutError::Timeout) => Ok(None),
            Err(RecvTimeoutError::Disconnected) => Err(DispatchError::CompletionChannelClosed),
        }
    }

    pub fn try_recv_completion(&self) -> Result<Option<AgentCompletion>, DispatchError> {
        let receiver = self
            .completion_receiver
            .lock()
            .map_err(|_| DispatchError::CompletionReceiverPoisoned)?;
        match receiver.try_recv() {
            Ok(completion) => Ok(Some(completion)),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(DispatchError::CompletionChannelClosed),
        }
    }
}

impl Drop for AgentPool {
    fn drop(&mut self) {
        match self.shutdown() {
            Ok(completions) if !completions.is_empty() => eprintln!(
                "iws-multi-agent-construct: {} unread task completions were discarded on pool drop",
                completions.len()
            ),
            Ok(_) => {}
            Err(error) => eprintln!("iws-multi-agent-construct: {error}"),
        }
    }
}

fn run_worker(
    agent_id: String,
    receiver: mpsc::Receiver<QueuedAgentTask>,
    handler: Arc<dyn AgentHandler>,
    context: AgentContext,
    limiter: Arc<Semaphore>,
    bus: EventBus,
    completion_sender: SyncSender<AgentCompletion>,
    generation: Arc<AtomicU64>,
) {
    while let Ok(queued) = receiver.recv() {
        let task = queued.task;
        if queued.generation != generation.load(Ordering::Acquire) {
            let _ = emit_background_event(
                &bus,
                "agent_cancelled",
                &agent_id,
                &task.request_id,
                json!({"task_id": task.task_id, "phase": "before_execution"}),
            )
            .map_err(|error| eprintln!("iws-multi-agent-construct: audit event failed: {error}"));
            send_completion(
                &completion_sender,
                &task,
                Err(AgentFault::new(
                    "cancelled",
                    "task was cancelled before local handler execution",
                )),
            );
            continue;
        }
        if task.agent_id != agent_id {
            let fault = AgentFault::new(
                "agent_identity_mismatch",
                "queued task identity does not match its worker",
            );
            if let Err(error) = emit_background_event(
                &bus,
                "agent_error",
                &agent_id,
                &task.request_id,
                json!({"task_id": task.task_id, "code": fault.code}),
            ) {
                eprintln!("iws-multi-agent-construct: audit event failed: {error}");
            }
            send_completion(&completion_sender, &task, Err(fault));
            continue;
        }
        if let Err(error) = emit_background_event(
            &bus,
            "agent_started",
            &agent_id,
            &task.request_id,
            json!({"task_id": task.task_id, "goal_id": task.goal_id}),
        ) {
            send_completion(
                &completion_sender,
                &task,
                Err(AgentFault::new(
                    "audit_failed_before_execution",
                    error.to_string(),
                )),
            );
            continue;
        }
        let outcome = match limiter.acquire() {
            Ok(_permit) => {
                if queued.generation != generation.load(Ordering::Acquire) {
                    if let Err(error) = emit_background_event(
                        &bus,
                        "agent_cancelled",
                        &agent_id,
                        &task.request_id,
                        json!({"task_id": task.task_id, "phase": "before_execution"}),
                    ) {
                        eprintln!("iws-multi-agent-construct: audit event failed: {error}");
                    }
                    send_completion(
                        &completion_sender,
                        &task,
                        Err(AgentFault::new(
                            "cancelled",
                            "task was cancelled before local handler execution",
                        )),
                    );
                    continue;
                }
                catch_unwind(AssertUnwindSafe(|| handler.handle(&task, &context)))
            }
            Err(error) => {
                let fault = AgentFault::new("concurrency_limiter_failed", error);
                let fault = match emit_background_event(
                    &bus,
                    "agent_error",
                    &agent_id,
                    &task.request_id,
                    json!({"task_id": task.task_id, "code": fault.code}),
                ) {
                    Ok(()) => fault,
                    Err(audit_error) => AgentFault::new(
                        "audit_failed_before_execution",
                        format!("concurrency limiter failed; audit also failed: {audit_error}"),
                    ),
                };
                send_completion(&completion_sender, &task, Err(fault));
                continue;
            }
        };
        match outcome {
            Ok(Ok(output)) => {
                let output_digest = format!("{:x}", Sha256::digest(output.as_bytes()));
                match emit_background_event(
                    &bus,
                    "agent_completed",
                    &agent_id,
                    &task.request_id,
                    json!({
                        "task_id": task.task_id,
                        "output_bytes": output.len(),
                        "output_sha256": output_digest
                    }),
                ) {
                    Ok(()) => send_completion(&completion_sender, &task, Ok(output)),
                    Err(error) => send_completion(
                        &completion_sender,
                        &task,
                        Err(AgentFault::new(
                            "audit_failed_after_execution",
                            format!(
                                "handler completed; result withheld because audit failed: {error}"
                            ),
                        )),
                    ),
                }
            }
            Ok(Err(fault)) => {
                let fault = match emit_background_event(
                    &bus,
                    "agent_error",
                    &agent_id,
                    &task.request_id,
                    json!({"task_id": task.task_id, "code": fault.code}),
                ) {
                    Ok(()) => fault,
                    Err(error) => AgentFault::new(
                        "audit_failed_after_execution",
                        format!("handler failed; audit also failed: {error}"),
                    ),
                };
                send_completion(&completion_sender, &task, Err(fault));
            }
            Err(_) => {
                let fault = AgentFault::new(
                    "handler_panic",
                    "agent handler panicked; the worker remains available",
                );
                let fault = match emit_background_event(
                    &bus,
                    "agent_error",
                    &agent_id,
                    &task.request_id,
                    json!({"task_id": task.task_id, "code": fault.code}),
                ) {
                    Ok(()) => fault,
                    Err(error) => AgentFault::new(
                        "audit_failed_after_execution",
                        format!("handler panicked; audit also failed: {error}"),
                    ),
                };
                send_completion(&completion_sender, &task, Err(fault));
            }
        }
    }
    if let Err(error) =
        emit_background_event(&bus, "agent_worker_stopped", &agent_id, "", json!({}))
    {
        eprintln!("iws-multi-agent-construct: audit event failed: {error}");
    }
}

fn emit_background_event(
    bus: &EventBus,
    event_type: &str,
    agent_id: &str,
    request_id: &str,
    data: Value,
) -> Result<(), BusError> {
    let request_id = if request_id.is_empty() {
        None
    } else {
        Some(request_id.to_owned())
    };
    bus.emit(event_type, agent_id, request_id, data).map(|_| ())
}

fn send_completion(
    sender: &SyncSender<AgentCompletion>,
    task: &AgentTask,
    outcome: Result<String, AgentFault>,
) {
    let completion = AgentCompletion {
        task_id: task.task_id.clone(),
        request_id: task.request_id.clone(),
        agent_id: task.agent_id.clone(),
        outcome,
    };
    if let Err(error) = sender.send(completion) {
        eprintln!(
            "iws-multi-agent-construct: completion for task {} could not be delivered: {error}",
            task.task_id
        );
    }
}

struct Semaphore {
    limit: AtomicUsize,
    active: Mutex<usize>,
    available: Condvar,
}

struct SemaphorePermit {
    semaphore: Arc<Semaphore>,
}

struct QueuedAgentTask {
    task: AgentTask,
    generation: u64,
}

impl Semaphore {
    fn new(limit: usize) -> Self {
        Self {
            limit: AtomicUsize::new(limit),
            active: Mutex::new(0),
            available: Condvar::new(),
        }
    }

    fn acquire(self: &Arc<Self>) -> Result<SemaphorePermit, String> {
        let mut active = self
            .active
            .lock()
            .map_err(|_| "concurrency semaphore is poisoned".to_owned())?;
        while *active >= self.limit.load(Ordering::Acquire) {
            active = self
                .available
                .wait(active)
                .map_err(|_| "concurrency semaphore is poisoned".to_owned())?;
        }
        *active += 1;
        Ok(SemaphorePermit {
            semaphore: Arc::clone(self),
        })
    }

    fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Release);
        self.available.notify_all();
    }
}

impl Drop for SemaphorePermit {
    fn drop(&mut self) {
        let mut active = self
            .semaphore
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *active = active.saturating_sub(1);
        self.semaphore.available.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    struct EchoHandler;

    impl AgentHandler for EchoHandler {
        fn handle(&self, task: &AgentTask, context: &AgentContext) -> Result<String, AgentFault> {
            context
                .emit(
                    "agent_thinking",
                    Some(task.request_id.clone()),
                    json!({"task_id": task.task_id}),
                )
                .map_err(|error| AgentFault::new("audit_failed", error.to_string()))?;
            Ok(format!("{}: {}", context.agent_id(), task.text))
        }
    }

    fn pool(topology_includes_agent: bool) -> (AgentPool, EventBus) {
        let bus = EventBus::default();
        let messages = MessageHub::new(["agent-a".to_owned(), "agent-b".to_owned()], 16)
            .expect("message hub should construct");
        let address = AgentAddress {
            node_id: "agent-a-engine".to_owned(),
            channel_id: "chat".to_owned(),
        };
        let topology = if topology_includes_agent {
            ResolvedTopology::new([address.clone()])
        } else {
            ResolvedTopology::new(Vec::<AgentAddress>::new())
        };
        let pool = AgentPool::new(
            vec![AgentBinding::new("agent-a", address, Arc::new(EchoHandler))],
            topology,
            1,
            2,
            bus.clone(),
            messages,
        )
        .expect("pool should construct");
        (pool, bus)
    }

    fn task(agent_id: &str) -> AgentTask {
        AgentTask {
            task_id: "task-1".to_owned(),
            request_id: "request-1".to_owned(),
            agent_id: agent_id.to_owned(),
            goal_id: Some("goal-1".to_owned()),
            text: "work".to_owned(),
        }
    }

    #[test]
    fn dispatches_only_to_resolved_topology_and_records_completion() {
        let (mut pool, bus) = pool(true);
        let attempt_seq = pool
            .dispatch(task("agent-a"))
            .expect("resolved agent should accept a task");
        let completion = pool
            .recv_completion(Duration::from_secs(2))
            .expect("completion read should succeed")
            .expect("worker should complete before timeout");
        assert_eq!(completion.outcome, Ok("agent-a: work".to_owned()));
        let events = bus.events_after(0, 16).expect("event read should succeed");
        assert!(
            events
                .iter()
                .any(|event| event.event_type == "agent_completed")
        );
        assert_eq!(events[0].event_type, "agent_dispatch_attempted");
        assert_eq!(events[0].seq, attempt_seq);
        assert!(
            events
                .iter()
                .find(|event| event.event_type == "agent_started")
                .is_some_and(|event| event.seq > attempt_seq)
        );
        bus.verify_recent_chain()
            .expect("runtime event chain should verify");
        pool.shutdown().expect("workers should stop cleanly");
    }

    #[test]
    fn shutdown_returns_completions_not_already_consumed() {
        let (mut pool, _) = pool(true);
        pool.dispatch(task("agent-a"))
            .expect("resolved agent should accept a task");
        let completions = pool.shutdown().expect("shutdown should drain the worker");
        assert_eq!(completions.len(), 1);
        assert_eq!(completions[0].task_id, "task-1");
        assert_eq!(completions[0].outcome, Ok("agent-a: work".to_owned()));
    }

    #[test]
    fn rejects_agents_outside_the_constructor_resolved_topology() {
        let (mut pool, _) = pool(false);
        assert!(matches!(
            pool.dispatch(task("agent-a")),
            Err(DispatchError::OutsideTopology(agent_id)) if agent_id == "agent-a"
        ));
        pool.shutdown().expect("workers should stop cleanly");
    }

    #[test]
    fn handler_uses_its_bound_identity_for_messages() {
        struct MessagingHandler;
        impl AgentHandler for MessagingHandler {
            fn handle(
                &self,
                _task: &AgentTask,
                context: &AgentContext,
            ) -> Result<String, AgentFault> {
                context
                    .send_direct("agent-b", "handoff", Some("goal-1".to_owned()))
                    .map_err(|error| AgentFault::new("message_failed", error.to_string()))?;
                Ok("sent".to_owned())
            }
        }

        let bus = EventBus::default();
        let messages = MessageHub::new(["agent-a".to_owned(), "agent-b".to_owned()], 8)
            .expect("message hub should construct");
        let address = AgentAddress {
            node_id: "agent-a-engine".to_owned(),
            channel_id: "chat".to_owned(),
        };
        let mut pool = AgentPool::new(
            vec![AgentBinding::new(
                "agent-a",
                address.clone(),
                Arc::new(MessagingHandler),
            )],
            ResolvedTopology::new([address]),
            1,
            2,
            bus.clone(),
            messages.clone(),
        )
        .expect("pool should construct");
        pool.dispatch(task("agent-a"))
            .expect("task should dispatch");
        let completion = pool
            .recv_completion(Duration::from_secs(2))
            .expect("completion read should succeed")
            .expect("worker should complete before timeout");
        assert_eq!(completion.outcome, Ok("sent".to_owned()));
        let inbox = messages.inbox("agent-b", 0, 8).expect("inbox should read");
        assert_eq!(inbox.len(), 1);
        assert_eq!(inbox[0].author_agent_id, "agent-a");
        pool.shutdown().expect("workers should stop cleanly");
    }
}
