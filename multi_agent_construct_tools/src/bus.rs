use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const GENESIS_DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";
pub const DEFAULT_EVENT_HISTORY: usize = 5_000;
pub const MAX_EVENT_HISTORY: usize = 100_000;
pub const MAX_EVENT_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AuditEvent {
    pub seq: u64,
    pub event_type: String,
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub timestamp_unix_ms: u64,
    pub data: Value,
    pub previous_digest: String,
    pub digest_sha256: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum BusError {
    ZeroCapacity,
    CapacityExceeded,
    InvalidLimit,
    CursorExpired { oldest_available_seq: u64 },
    SequenceExhausted,
    ClockUnavailable,
    EventTooLarge { max_bytes: usize },
    LockPoisoned,
    Serialization(String),
}

impl fmt::Display for BusError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroCapacity => formatter.write_str("event history capacity must be positive"),
            Self::CapacityExceeded => write!(
                formatter,
                "event history capacity exceeds the {MAX_EVENT_HISTORY}-event limit"
            ),
            Self::InvalidLimit => formatter.write_str("event read limit must be positive"),
            Self::CursorExpired {
                oldest_available_seq,
            } => write!(
                formatter,
                "event cursor has expired; oldest available sequence is {oldest_available_seq}"
            ),
            Self::SequenceExhausted => formatter.write_str("event sequence is exhausted"),
            Self::ClockUnavailable => formatter.write_str("system clock is before the Unix epoch"),
            Self::EventTooLarge { max_bytes } => {
                write!(formatter, "audit event exceeds the {max_bytes}-byte limit")
            }
            Self::LockPoisoned => formatter.write_str("event bus state lock is poisoned"),
            Self::Serialization(message) => {
                write!(formatter, "could not encode audit event: {message}")
            }
        }
    }
}

impl std::error::Error for BusError {}

#[derive(Clone)]
pub struct EventBus {
    inner: Arc<EventBusInner>,
}

struct EventBusInner {
    capacity: usize,
    state: Mutex<BusState>,
    changed: Condvar,
}

struct BusState {
    last_seq: u64,
    events: VecDeque<AuditEvent>,
    last_digest: String,
}

#[derive(Serialize)]
struct EventDigestInput<'a> {
    seq: u64,
    event_type: &'a str,
    agent_id: &'a str,
    request_id: &'a Option<String>,
    timestamp_unix_ms: u64,
    data: &'a Value,
    previous_digest: &'a str,
}

impl EventBus {
    pub fn with_capacity(capacity: usize) -> Result<Self, BusError> {
        if capacity == 0 {
            return Err(BusError::ZeroCapacity);
        }
        if capacity > MAX_EVENT_HISTORY {
            return Err(BusError::CapacityExceeded);
        }
        Ok(Self {
            inner: Arc::new(EventBusInner {
                capacity,
                state: Mutex::new(BusState {
                    last_seq: 0,
                    events: VecDeque::with_capacity(capacity),
                    last_digest: GENESIS_DIGEST.to_owned(),
                }),
                changed: Condvar::new(),
            }),
        })
    }

    pub fn emit(
        &self,
        event_type: impl Into<String>,
        agent_id: impl Into<String>,
        request_id: Option<String>,
        data: Value,
    ) -> Result<AuditEvent, BusError> {
        let timestamp_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| BusError::ClockUnavailable)?
            .as_millis()
            .try_into()
            .map_err(|_| BusError::ClockUnavailable)?;
        let event_type = event_type.into();
        let agent_id = agent_id.into();
        if event_type.trim().is_empty() {
            return Err(BusError::Serialization(
                "event_type must not be empty".to_owned(),
            ));
        }

        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| BusError::LockPoisoned)?;
        let seq = state
            .last_seq
            .checked_add(1)
            .ok_or(BusError::SequenceExhausted)?;
        let previous_digest = state.last_digest.clone();
        let digest_sha256 = hash_event(&EventDigestInput {
            seq,
            event_type: &event_type,
            agent_id: &agent_id,
            request_id: &request_id,
            timestamp_unix_ms,
            data: &data,
            previous_digest: &previous_digest,
        })?;
        let event = AuditEvent {
            seq,
            event_type,
            agent_id,
            request_id,
            timestamp_unix_ms,
            data,
            previous_digest,
            digest_sha256: digest_sha256.clone(),
        };

        state.last_seq = seq;
        state.last_digest = digest_sha256;
        state.events.push_back(event.clone());
        if state.events.len() > self.inner.capacity {
            state.events.pop_front();
        }
        self.inner.changed.notify_all();
        Ok(event)
    }

    pub fn events_after(&self, cursor: u64, limit: usize) -> Result<Vec<AuditEvent>, BusError> {
        if limit == 0 {
            return Err(BusError::InvalidLimit);
        }
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| BusError::LockPoisoned)?;
        check_cursor(&state, cursor)?;
        Ok(state
            .events
            .iter()
            .filter(|event| event.seq > cursor)
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn wait_after(&self, cursor: u64, timeout: Duration) -> Result<Vec<AuditEvent>, BusError> {
        let started = Instant::now();
        let mut state = self
            .inner
            .state
            .lock()
            .map_err(|_| BusError::LockPoisoned)?;
        check_cursor(&state, cursor)?;
        while state.last_seq <= cursor {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Ok(Vec::new());
            }
            let (next_state, result) = self
                .inner
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| BusError::LockPoisoned)?;
            state = next_state;
            check_cursor(&state, cursor)?;
            if result.timed_out() && state.last_seq <= cursor {
                return Ok(Vec::new());
            }
        }
        drop(state);
        self.events_after(cursor, self.inner.capacity)
    }

    pub fn last_seq(&self) -> Result<u64, BusError> {
        self.inner
            .state
            .lock()
            .map(|state| state.last_seq)
            .map_err(|_| BusError::LockPoisoned)
    }

    pub fn verify_recent_chain(&self) -> Result<(), String> {
        let state = self
            .inner
            .state
            .lock()
            .map_err(|_| "event bus state lock is poisoned".to_owned())?;
        let mut previous: Option<&AuditEvent> = None;
        for event in &state.events {
            if let Some(prior) = previous {
                if event.seq != prior.seq.saturating_add(1) {
                    return Err(format!("event sequence gap before {}", event.seq));
                }
                if event.previous_digest != prior.digest_sha256 {
                    return Err(format!("broken digest link at event {}", event.seq));
                }
            } else if event.seq == 1 && event.previous_digest != GENESIS_DIGEST {
                return Err("invalid genesis digest".to_owned());
            }

            let expected = hash_event(&EventDigestInput {
                seq: event.seq,
                event_type: &event.event_type,
                agent_id: &event.agent_id,
                request_id: &event.request_id,
                timestamp_unix_ms: event.timestamp_unix_ms,
                data: &event.data,
                previous_digest: &event.previous_digest,
            })
            .map_err(|error| error.to_string())?;
            if event.digest_sha256 != expected {
                return Err(format!("invalid digest at event {}", event.seq));
            }
            previous = Some(event);
        }
        Ok(())
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_EVENT_HISTORY)
            .expect("the default event history capacity is positive")
    }
}

fn check_cursor(state: &BusState, cursor: u64) -> Result<(), BusError> {
    if let Some(oldest) = state.events.front().map(|event| event.seq) {
        if cursor < oldest.saturating_sub(1) {
            return Err(BusError::CursorExpired {
                oldest_available_seq: oldest,
            });
        }
    }
    Ok(())
}

fn hash_event(input: &EventDigestInput<'_>) -> Result<String, BusError> {
    let encoded =
        serde_json::to_vec(input).map_err(|error| BusError::Serialization(error.to_string()))?;
    if encoded.len() > MAX_EVENT_BYTES {
        return Err(BusError::EventTooLarge {
            max_bytes: MAX_EVENT_BYTES,
        });
    }
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn emits_monotonic_hash_chained_events_and_detects_expired_cursors() {
        let bus = EventBus::with_capacity(2).expect("capacity should be valid");
        let first = bus
            .emit(
                "started",
                "agent-a",
                Some("req-1".to_owned()),
                json!({"task": 1}),
            )
            .expect("event should append");
        let second = bus
            .emit("message", "agent-b", None, json!({"text": "hello"}))
            .expect("event should append");
        bus.emit("done", "agent-a", Some("req-1".to_owned()), json!({}))
            .expect("event should append");

        assert_eq!(first.seq, 1);
        assert_eq!(second.seq, 2);
        assert_eq!(bus.last_seq().expect("lock should be healthy"), 3);
        assert!(matches!(
            bus.events_after(0, 10),
            Err(BusError::CursorExpired {
                oldest_available_seq: 2
            })
        ));
        assert_eq!(
            bus.events_after(1, 10)
                .expect("retained cursor should work")
                .len(),
            2
        );
        bus.verify_recent_chain()
            .expect("retained hash chain should verify");
    }

    #[test]
    fn rejects_zero_capacity_and_zero_read_limit() {
        assert!(matches!(
            EventBus::with_capacity(0),
            Err(BusError::ZeroCapacity)
        ));
        assert!(matches!(
            EventBus::with_capacity(MAX_EVENT_HISTORY + 1),
            Err(BusError::CapacityExceeded)
        ));
        let bus = EventBus::default();
        assert!(matches!(
            bus.events_after(0, 0),
            Err(BusError::InvalidLimit)
        ));
    }

    #[test]
    fn refuses_oversized_audit_events_without_advancing_the_cursor() {
        let bus = EventBus::default();
        let result = bus.emit(
            "large",
            "agent-a",
            None,
            json!({"text": "x".repeat(MAX_EVENT_BYTES)}),
        );
        assert!(matches!(
            result,
            Err(BusError::EventTooLarge {
                max_bytes: MAX_EVENT_BYTES
            })
        ));
        assert_eq!(bus.last_seq().expect("lock should be healthy"), 0);
    }

    #[test]
    fn wait_after_returns_new_events_and_times_out_cleanly() {
        let bus = EventBus::default();
        assert!(
            bus.wait_after(0, Duration::from_millis(1))
                .expect("wait should succeed")
                .is_empty()
        );
        bus.emit("ready", "agent-a", None, json!({}))
            .expect("event should append");
        assert_eq!(
            bus.wait_after(0, Duration::from_millis(1))
                .expect("wait should succeed")
                .len(),
            1
        );
    }
}
