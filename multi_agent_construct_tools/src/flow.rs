use crate::bus::{BusError, EventBus};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const MAX_PENDING_REQUESTS: usize = 100_000;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FlowMode {
    Blocking,
    NonBlocking,
    Callback,
    RequestScoped,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitScope {
    None,
    Executor,
    Request,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultPath {
    None,
    Settlement,
    CallbackInvocation,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FlowSemantics {
    pub wait_scope: WaitScope,
    pub completion_expected: bool,
    pub result_path: ResultPath,
}

impl FlowMode {
    pub fn semantics(self) -> FlowSemantics {
        match self {
            Self::Blocking => FlowSemantics {
                wait_scope: WaitScope::Executor,
                completion_expected: true,
                result_path: ResultPath::Settlement,
            },
            Self::NonBlocking => FlowSemantics {
                wait_scope: WaitScope::None,
                completion_expected: false,
                result_path: ResultPath::None,
            },
            Self::Callback => FlowSemantics {
                wait_scope: WaitScope::None,
                completion_expected: true,
                result_path: ResultPath::CallbackInvocation,
            },
            Self::RequestScoped => FlowSemantics {
                wait_scope: WaitScope::Request,
                completion_expected: true,
                result_path: ResultPath::Settlement,
            },
        }
    }

    fn tracks_settlement(self) -> bool {
        self != Self::NonBlocking
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    Created,
    Dispatched,
    Pending,
    Completed,
    Failed,
    TimedOut,
    Cancelled,
}

impl RequestState {
    fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::TimedOut | Self::Cancelled
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestOutcome {
    Completed,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct RequestSnapshot {
    pub correlation_id: String,
    pub invocation_id: String,
    pub edge_id: String,
    pub mode: FlowMode,
    pub state: RequestState,
    pub timeout_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SettlementResult {
    Settled(RequestState),
    TimedOut,
    Duplicate,
    Unknown,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LedgerError {
    ZeroCapacity,
    CapacityTooLarge {
        max_pending: usize,
    },
    InvalidIdentity,
    NonBlockingHasNoSettlement,
    InvalidCallbackReturn,
    UnexpectedCallbackReturn,
    InvalidTimeout,
    CapacityExceeded,
    DuplicateCorrelation(String),
    UnknownCorrelation(String),
    InvalidTransition {
        state: RequestState,
        action: &'static str,
    },
    LockPoisoned,
    AuditFailed(String),
}

impl fmt::Display for LedgerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroCapacity => formatter.write_str("request ledger capacity must be positive"),
            Self::CapacityTooLarge { max_pending } => write!(
                formatter,
                "request ledger capacity exceeds the {max_pending}-request limit"
            ),
            Self::InvalidIdentity => {
                formatter.write_str("correlation, invocation, and edge IDs must be non-empty")
            }
            Self::NonBlockingHasNoSettlement => {
                formatter.write_str("non_blocking flow does not create a result-settlement record")
            }
            Self::InvalidCallbackReturn => {
                formatter.write_str("callback flow requires a validated source input return route")
            }
            Self::UnexpectedCallbackReturn => {
                formatter.write_str("return routes are only valid for callback flow")
            }
            Self::InvalidTimeout => {
                formatter.write_str("finite timeout must be positive and representable")
            }
            Self::CapacityExceeded => {
                formatter.write_str("request ledger admission capacity is full")
            }
            Self::DuplicateCorrelation(correlation_id) => {
                write!(
                    formatter,
                    "correlation ID is already active or recently settled: {correlation_id}"
                )
            }
            Self::UnknownCorrelation(correlation_id) => {
                write!(
                    formatter,
                    "unknown request correlation ID: {correlation_id}"
                )
            }
            Self::InvalidTransition { state, action } => {
                write!(formatter, "cannot {action} a request in {state:?} state")
            }
            Self::LockPoisoned => formatter.write_str("request ledger state lock is poisoned"),
            Self::AuditFailed(message) => write!(
                formatter,
                "request transition was not committed because audit failed: {message}"
            ),
        }
    }
}

impl std::error::Error for LedgerError {}

struct RequestRecord {
    snapshot: RequestSnapshot,
    deadline: Option<Instant>,
}

struct LedgerState {
    active: BTreeMap<String, RequestRecord>,
    settled: VecDeque<RequestSnapshot>,
    seen: HashSet<String>,
}

#[derive(Clone)]
pub struct RequestLedger {
    owner_id: Arc<String>,
    max_pending: usize,
    history_capacity: usize,
    bus: EventBus,
    state: Arc<Mutex<LedgerState>>,
}

impl RequestLedger {
    pub fn new(
        owner_id: impl Into<String>,
        max_pending: usize,
        bus: EventBus,
    ) -> Result<Self, LedgerError> {
        let owner_id = owner_id.into();
        if owner_id.trim().is_empty() {
            return Err(LedgerError::InvalidIdentity);
        }
        if max_pending == 0 {
            return Err(LedgerError::ZeroCapacity);
        }
        if max_pending > MAX_PENDING_REQUESTS {
            return Err(LedgerError::CapacityTooLarge {
                max_pending: MAX_PENDING_REQUESTS,
            });
        }
        Ok(Self {
            owner_id: Arc::new(owner_id),
            max_pending,
            history_capacity: max_pending.saturating_mul(2).max(1),
            bus,
            state: Arc::new(Mutex::new(LedgerState {
                active: BTreeMap::new(),
                settled: VecDeque::new(),
                seen: HashSet::new(),
            })),
        })
    }

    pub fn begin(
        &self,
        correlation_id: impl Into<String>,
        invocation_id: impl Into<String>,
        edge_id: impl Into<String>,
        mode: FlowMode,
        timeout: Option<Duration>,
        has_valid_callback_return: bool,
    ) -> Result<RequestSnapshot, LedgerError> {
        let correlation_id = correlation_id.into();
        let invocation_id = invocation_id.into();
        let edge_id = edge_id.into();
        if correlation_id.trim().is_empty()
            || invocation_id.trim().is_empty()
            || edge_id.trim().is_empty()
        {
            return Err(LedgerError::InvalidIdentity);
        }
        if !mode.tracks_settlement() {
            return Err(LedgerError::NonBlockingHasNoSettlement);
        }
        match (mode, has_valid_callback_return) {
            (FlowMode::Callback, false) => return Err(LedgerError::InvalidCallbackReturn),
            (FlowMode::Callback, true) => {}
            (_, true) => return Err(LedgerError::UnexpectedCallbackReturn),
            (_, false) => {}
        }
        if timeout.is_some_and(|duration| duration.is_zero() || duration.as_millis() == 0) {
            return Err(LedgerError::InvalidTimeout);
        }
        let timeout_ms = timeout
            .map(|duration| duration.as_millis().try_into())
            .transpose()
            .map_err(|_| LedgerError::InvalidTimeout)?;
        let deadline = match mode {
            FlowMode::Blocking | FlowMode::RequestScoped => match timeout {
                Some(duration) => Some(
                    Instant::now()
                        .checked_add(duration)
                        .ok_or(LedgerError::InvalidTimeout)?,
                ),
                None => None,
            },
            FlowMode::Callback => None,
            FlowMode::NonBlocking => unreachable!("non-blocking flow was rejected above"),
        };
        let snapshot = RequestSnapshot {
            correlation_id: correlation_id.clone(),
            invocation_id,
            edge_id,
            mode,
            state: RequestState::Created,
            timeout_ms,
        };

        let mut state = self.state.lock().map_err(|_| LedgerError::LockPoisoned)?;
        if state.active.contains_key(&correlation_id) || state.seen.contains(&correlation_id) {
            return Err(LedgerError::DuplicateCorrelation(correlation_id));
        }
        if state.active.len() >= self.max_pending {
            return Err(LedgerError::CapacityExceeded);
        }
        self.audit_transition(&snapshot, "request_created", None)?;
        state.active.insert(
            correlation_id,
            RequestRecord {
                snapshot: snapshot.clone(),
                deadline,
            },
        );
        Ok(snapshot)
    }

    pub fn mark_dispatched(&self, correlation_id: &str) -> Result<RequestSnapshot, LedgerError> {
        self.transition_active(correlation_id, "request_dispatched", "dispatch", |record| {
            if record.snapshot.state != RequestState::Created {
                return Err(LedgerError::InvalidTransition {
                    state: record.snapshot.state,
                    action: "dispatch",
                });
            }
            record.snapshot.state = RequestState::Dispatched;
            Ok(())
        })
    }

    pub fn mark_pending(&self, correlation_id: &str) -> Result<RequestSnapshot, LedgerError> {
        self.transition_active(
            correlation_id,
            "request_pending",
            "mark pending",
            |record| {
                if record.snapshot.state != RequestState::Dispatched {
                    return Err(LedgerError::InvalidTransition {
                        state: record.snapshot.state,
                        action: "mark pending",
                    });
                }
                record.snapshot.state = RequestState::Pending;
                Ok(())
            },
        )
    }

    pub fn settle(
        &self,
        correlation_id: &str,
        outcome: RequestOutcome,
    ) -> Result<SettlementResult, LedgerError> {
        let mut state = self.state.lock().map_err(|_| LedgerError::LockPoisoned)?;
        let Some(record) = state.active.get(correlation_id) else {
            let result = if state.seen.contains(correlation_id) {
                SettlementResult::Duplicate
            } else {
                SettlementResult::Unknown
            };
            let event_type = if result == SettlementResult::Duplicate {
                "request_duplicate_or_late"
            } else {
                "request_unknown_correlation"
            };
            self.bus
                .emit(
                    event_type,
                    self.owner_id.as_str(),
                    Some(correlation_id.to_owned()),
                    json!({"correlation_id": correlation_id}),
                )
                .map_err(|error| LedgerError::AuditFailed(error.to_string()))?;
            return Ok(result);
        };
        if record.snapshot.state.is_terminal() {
            return Err(LedgerError::InvalidTransition {
                state: record.snapshot.state,
                action: "settle",
            });
        }
        let now = Instant::now();
        let timed_out = record.deadline.is_some_and(|deadline| now >= deadline);
        if !timed_out
            && !matches!(
                record.snapshot.state,
                RequestState::Dispatched | RequestState::Pending
            )
            && outcome == RequestOutcome::Completed
        {
            return Err(LedgerError::InvalidTransition {
                state: record.snapshot.state,
                action: "complete",
            });
        }
        let terminal_state = if timed_out {
            RequestState::TimedOut
        } else {
            outcome.into()
        };
        let mut terminal = record.snapshot.clone();
        terminal.state = terminal_state;
        self.audit_transition(
            &terminal,
            if timed_out {
                "request_timed_out_late_result"
            } else {
                "request_settled"
            },
            Some(outcome),
        )?;
        self.commit_terminal(&mut state, correlation_id, terminal.clone());
        Ok(if timed_out {
            SettlementResult::TimedOut
        } else {
            SettlementResult::Settled(terminal_state)
        })
    }

    pub fn expire(&self, now: Instant) -> Result<Vec<RequestSnapshot>, LedgerError> {
        let mut state = self.state.lock().map_err(|_| LedgerError::LockPoisoned)?;
        let expired_ids: Vec<String> = state
            .active
            .iter()
            .filter(|(_, record)| record.deadline.is_some_and(|deadline| now >= deadline))
            .map(|(correlation_id, _)| correlation_id.clone())
            .collect();
        let mut expired = Vec::with_capacity(expired_ids.len());
        for correlation_id in expired_ids {
            let record = state
                .active
                .get(&correlation_id)
                .expect("expired request was just collected");
            let mut terminal = record.snapshot.clone();
            terminal.state = RequestState::TimedOut;
            self.audit_transition(&terminal, "request_timed_out", None)?;
            self.commit_terminal(&mut state, &correlation_id, terminal.clone());
            expired.push(terminal);
        }
        Ok(expired)
    }

    pub fn snapshot(&self, correlation_id: &str) -> Result<Option<RequestSnapshot>, LedgerError> {
        let state = self.state.lock().map_err(|_| LedgerError::LockPoisoned)?;
        Ok(state
            .active
            .get(correlation_id)
            .map(|record| record.snapshot.clone())
            .or_else(|| {
                state
                    .settled
                    .iter()
                    .rev()
                    .find(|record| record.correlation_id == correlation_id)
                    .cloned()
            }))
    }

    pub fn pending_count(&self) -> Result<usize, LedgerError> {
        self.state
            .lock()
            .map(|state| state.active.len())
            .map_err(|_| LedgerError::LockPoisoned)
    }

    fn transition_active(
        &self,
        correlation_id: &str,
        event_type: &str,
        action: &'static str,
        transition: impl FnOnce(&mut RequestRecord) -> Result<(), LedgerError>,
    ) -> Result<RequestSnapshot, LedgerError> {
        let mut state = self.state.lock().map_err(|_| LedgerError::LockPoisoned)?;
        let Some(record) = state.active.get(correlation_id) else {
            return Err(LedgerError::UnknownCorrelation(correlation_id.to_owned()));
        };
        if record
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            let mut terminal = record.snapshot.clone();
            terminal.state = RequestState::TimedOut;
            self.audit_transition(&terminal, "request_timed_out_before_transition", None)?;
            self.commit_terminal(&mut state, correlation_id, terminal);
            return Err(LedgerError::InvalidTransition {
                state: RequestState::TimedOut,
                action,
            });
        }
        let mut candidate = record.snapshot.clone();
        let mut candidate_record = RequestRecord {
            snapshot: candidate.clone(),
            deadline: record.deadline,
        };
        transition(&mut candidate_record)?;
        candidate = candidate_record.snapshot;
        self.audit_transition(&candidate, event_type, None)?;
        state
            .active
            .get_mut(correlation_id)
            .expect("request remained active while ledger lock was held")
            .snapshot = candidate.clone();
        Ok(candidate)
    }

    fn commit_terminal(
        &self,
        state: &mut LedgerState,
        correlation_id: &str,
        snapshot: RequestSnapshot,
    ) {
        state.active.remove(correlation_id);
        state.seen.insert(correlation_id.to_owned());
        state.settled.push_back(snapshot);
        while state.settled.len() > self.history_capacity {
            if let Some(expired) = state.settled.pop_front() {
                state.seen.remove(&expired.correlation_id);
            }
        }
    }

    fn audit_transition(
        &self,
        snapshot: &RequestSnapshot,
        event_type: &str,
        outcome: Option<RequestOutcome>,
    ) -> Result<(), LedgerError> {
        self.bus
            .emit(
                event_type,
                self.owner_id.as_str(),
                Some(snapshot.correlation_id.clone()),
                json!({
                    "correlation_id": snapshot.correlation_id,
                    "invocation_id": snapshot.invocation_id,
                    "edge_id": snapshot.edge_id,
                    "mode": snapshot.mode,
                    "state": snapshot.state,
                    "outcome": outcome
                }),
            )
            .map_err(|error: BusError| LedgerError::AuditFailed(error.to_string()))?;
        Ok(())
    }
}

impl From<RequestOutcome> for RequestState {
    fn from(outcome: RequestOutcome) -> Self {
        match outcome {
            RequestOutcome::Completed => Self::Completed,
            RequestOutcome::Failed => Self::Failed,
            RequestOutcome::Cancelled => Self::Cancelled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn new_ledger() -> RequestLedger {
        RequestLedger::new("source-executor", 2, EventBus::default())
            .expect("ledger should construct")
    }

    #[test]
    fn request_scoped_settlement_is_correlated_and_at_most_once() {
        let ledger = new_ledger();
        let created = ledger
            .begin(
                "corr-1",
                "invoke-1",
                "edge-1",
                FlowMode::RequestScoped,
                Some(Duration::from_secs(5)),
                false,
            )
            .expect("request should be admitted");
        assert_eq!(created.state, RequestState::Created);
        ledger
            .mark_dispatched("corr-1")
            .expect("request should dispatch");
        ledger
            .mark_pending("corr-1")
            .expect("request should become pending");
        assert_eq!(
            ledger
                .settle("corr-1", RequestOutcome::Completed)
                .expect("completion should settle"),
            SettlementResult::Settled(RequestState::Completed)
        );
        assert_eq!(
            ledger
                .settle("corr-1", RequestOutcome::Completed)
                .expect("duplicate should be classified"),
            SettlementResult::Duplicate
        );
        assert_eq!(
            ledger
                .snapshot("corr-1")
                .expect("snapshot should read")
                .expect("settled request should be retained")
                .state,
            RequestState::Completed
        );
        assert_eq!(ledger.pending_count().expect("count should read"), 0);
    }

    #[test]
    fn timeout_is_terminal_and_late_results_do_not_resume_the_request() {
        let ledger = new_ledger();
        ledger
            .begin(
                "corr-timeout",
                "invoke-timeout",
                "edge-1",
                FlowMode::RequestScoped,
                Some(Duration::from_millis(1)),
                false,
            )
            .expect("request should be admitted");
        ledger
            .mark_dispatched("corr-timeout")
            .expect("request should dispatch");
        ledger
            .mark_pending("corr-timeout")
            .expect("request should become pending");
        thread::sleep(Duration::from_millis(3));
        let expired = ledger
            .expire(Instant::now())
            .expect("timeout should settle");
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].state, RequestState::TimedOut);
        assert_eq!(
            ledger
                .settle("corr-timeout", RequestOutcome::Completed)
                .expect("late result should be classified"),
            SettlementResult::Duplicate
        );

        let before_dispatch_ledger = new_ledger();
        before_dispatch_ledger
            .begin(
                "corr-before-dispatch",
                "invoke-before-dispatch",
                "edge-1",
                FlowMode::RequestScoped,
                Some(Duration::from_millis(1)),
                false,
            )
            .expect("request should be admitted");
        thread::sleep(Duration::from_millis(3));
        assert!(matches!(
            before_dispatch_ledger.mark_dispatched("corr-before-dispatch"),
            Err(LedgerError::InvalidTransition {
                state: RequestState::TimedOut,
                action: "dispatch"
            })
        ));
        assert_eq!(
            before_dispatch_ledger
                .snapshot("corr-before-dispatch")
                .expect("snapshot should read")
                .expect("timeout should be retained")
                .state,
            RequestState::TimedOut
        );
    }

    #[test]
    fn flow_modes_preserve_their_distinct_wait_and_return_semantics() {
        assert_eq!(
            FlowMode::Blocking.semantics(),
            FlowSemantics {
                wait_scope: WaitScope::Executor,
                completion_expected: true,
                result_path: ResultPath::Settlement
            }
        );
        assert_eq!(FlowMode::NonBlocking.semantics().completion_expected, false);
        assert_eq!(
            FlowMode::Callback.semantics().result_path,
            ResultPath::CallbackInvocation
        );
        assert_eq!(
            FlowMode::RequestScoped.semantics().wait_scope,
            WaitScope::Request
        );

        assert_eq!(
            new_ledger().begin(
                "nonblocking",
                "invoke",
                "edge",
                FlowMode::NonBlocking,
                None,
                false
            ),
            Err(LedgerError::NonBlockingHasNoSettlement)
        );
        assert_eq!(
            new_ledger().begin(
                "callback",
                "invoke",
                "edge",
                FlowMode::Callback,
                None,
                false
            ),
            Err(LedgerError::InvalidCallbackReturn)
        );
        assert_eq!(
            new_ledger().begin(
                "submillisecond",
                "invoke",
                "edge",
                FlowMode::RequestScoped,
                Some(Duration::from_nanos(1)),
                false
            ),
            Err(LedgerError::InvalidTimeout)
        );
    }

    #[test]
    fn request_ledger_rejects_unbounded_admission_capacity() {
        assert!(matches!(
            RequestLedger::new("executor", MAX_PENDING_REQUESTS + 1, EventBus::default()),
            Err(LedgerError::CapacityTooLarge { .. })
        ));
    }

    #[test]
    fn only_one_concurrent_settlement_wins() {
        let ledger = new_ledger();
        ledger
            .begin(
                "corr-race",
                "invoke-race",
                "edge",
                FlowMode::RequestScoped,
                None,
                false,
            )
            .expect("request should be admitted");
        ledger
            .mark_dispatched("corr-race")
            .expect("request should dispatch");
        let left = ledger.clone();
        let right = ledger.clone();
        let first = thread::spawn(move || {
            left.settle("corr-race", RequestOutcome::Completed)
                .expect("first settlement should be classified")
        });
        let second = thread::spawn(move || {
            right
                .settle("corr-race", RequestOutcome::Failed)
                .expect("second settlement should be classified")
        });
        let results = [
            first.join().expect("thread should finish"),
            second.join().expect("thread should finish"),
        ];
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, SettlementResult::Settled(_)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| **result == SettlementResult::Duplicate)
                .count(),
            1
        );
    }
}
