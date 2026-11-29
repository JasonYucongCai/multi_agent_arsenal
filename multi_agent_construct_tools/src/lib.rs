#![forbid(unsafe_code)]

pub mod bus;
pub mod flow;
pub mod http;
pub mod ipp;
pub mod message;
pub mod runtime;
pub mod service;
pub mod social;
pub mod workflow;

#[cfg(feature = "iws-agent")]
pub mod provider;

pub use bus::{AuditEvent, EventBus};
pub use flow::{
    FlowMode, FlowSemantics, LedgerError, RequestLedger, RequestOutcome, RequestSnapshot,
    RequestState, ResultPath, SettlementResult, WaitScope,
};
pub use http::serve as serve_http;
pub use ipp::{ConstructionReport, ConstructionStatus, validate_ipp_document, validate_ipp_value};
pub use message::{
    AgentMessage, MessageClearScope, MessageDestination, MessageHub, MessageKind, ReplyGuard,
    ReplyPolicy,
};
pub use runtime::{
    AgentAddress, AgentBinding, AgentCompletion, AgentContext, AgentFault, AgentHandler, AgentPool,
    AgentTask, ResolvedTopology,
};
pub use service::{
    ActiveTeam, AgentSummary, MultiAgentService, RECURSIVE_GENERATION_SCHEMA,
    RecursiveScaffoldManifest, StartRequest, StartResult, SwarmStatus,
};
pub use social::{
    AgentCard, AgentMemoryEntry, AppError, AppSettings, AppStore, GoalHistoryEvent, GoalRecord,
    GoalStatus, GoalSummary, SettingsUpdate, StoreDocument, TaskRecord, TaskStatus, TaskUpdate,
};
pub use workflow::{
    WorkflowCoordinator, WorkflowPlan, WorkflowTemplate, WorkflowValidationReport,
    WorkflowValidationStatus, validate_template, validate_template_report, validate_template_value,
};
