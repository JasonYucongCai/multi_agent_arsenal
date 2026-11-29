use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAX_MESSAGE_BYTES: usize = 16 * 1024;
pub const MAX_MESSAGE_HISTORY: usize = 5_000;
pub const MAX_REGISTERED_AGENTS: usize = 256;
pub const MAX_AGENT_ID_BYTES: usize = 128;
pub const MAX_GOAL_ID_BYTES: usize = 256;
pub const MAX_MESSAGE_TAGS: usize = 16;
pub const MAX_MESSAGE_TAG_BYTES: usize = 128;
pub const MAX_PERSISTED_CHAT_BYTES: u64 = 96 * 1024 * 1024;
pub const DEFAULT_MESSAGE_HISTORY: usize = 2_000;
const SYSTEM_TAGS: [&str; 3] = ["system", "swarm", "done"];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    DirectMessage,
    Broadcast,
    BoardBroadcast,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct AgentMessage {
    pub message_id: u64,
    pub author_agent_id: String,
    pub to_agent_id: String,
    pub kind: MessageKind,
    pub goal_id: Option<String>,
    pub text: String,
    pub tags: Vec<String>,
    pub timestamp_unix_ms: u64,
}

impl AgentMessage {
    pub fn reply_depth(&self) -> u8 {
        self.tags
            .iter()
            .find_map(|tag| tag.strip_prefix("reply-depth:"))
            .map_or(0, |depth| depth.parse::<u8>().unwrap_or(u8::MAX))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageDestination {
    Agent(String),
    Agents,
    Board,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageClearScope {
    AgentMessages,
    All,
}

#[derive(Debug, PartialEq, Eq)]
pub enum MessageError {
    ZeroCapacity,
    CapacityExceeded,
    InvalidAgentId,
    TooManyAgents { max_agents: usize },
    DuplicateAgentId(String),
    UnknownAgent(String),
    EmptyText,
    MessageTooLarge { max_bytes: usize },
    TooManyTags { max_tags: usize },
    InvalidMetadata(&'static str),
    InvalidPolicy(&'static str),
    InvalidLimit,
    CursorExpired { oldest_available_id: u64 },
    IdExhausted,
    ClockUnavailable,
    Persistence(String),
    LockPoisoned,
}

impl fmt::Display for MessageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroCapacity => formatter.write_str("message history capacity must be positive"),
            Self::CapacityExceeded => write!(
                formatter,
                "message history capacity exceeds the {MAX_MESSAGE_HISTORY}-message limit"
            ),
            Self::InvalidAgentId => formatter.write_str("agent ID is empty, oversized, or invalid"),
            Self::TooManyAgents { max_agents } => {
                write!(
                    formatter,
                    "agent registry exceeds the {max_agents}-agent limit"
                )
            }
            Self::DuplicateAgentId(agent_id) => write!(formatter, "duplicate agent ID: {agent_id}"),
            Self::UnknownAgent(agent_id) => write!(formatter, "unknown agent ID: {agent_id}"),
            Self::EmptyText => formatter.write_str("message text must not be empty"),
            Self::MessageTooLarge { max_bytes } => {
                write!(formatter, "message exceeds the {max_bytes}-byte limit")
            }
            Self::TooManyTags { max_tags } => {
                write!(formatter, "message exceeds the {max_tags}-tag limit")
            }
            Self::InvalidMetadata(field) => {
                write!(
                    formatter,
                    "message metadata is invalid or oversized: {field}"
                )
            }
            Self::InvalidPolicy(field) => {
                write!(
                    formatter,
                    "reply policy exceeds its configured bound: {field}"
                )
            }
            Self::InvalidLimit => formatter.write_str("inbox read limit must be positive"),
            Self::CursorExpired {
                oldest_available_id,
            } => write!(
                formatter,
                "message cursor has expired; oldest available ID is {oldest_available_id}"
            ),
            Self::IdExhausted => formatter.write_str("message ID sequence is exhausted"),
            Self::ClockUnavailable => formatter.write_str("system clock is before the Unix epoch"),
            Self::Persistence(message) => {
                write!(formatter, "message persistence failed: {message}")
            }
            Self::LockPoisoned => formatter.write_str("message hub state lock is poisoned"),
        }
    }
}

impl std::error::Error for MessageError {}

#[derive(Clone)]
pub struct MessageHub {
    agents: Arc<HashSet<String>>,
    capacity: usize,
    persistence: Option<Arc<PathBuf>>,
    last_id_path: Option<Arc<PathBuf>>,
    state: Arc<Mutex<MessageState>>,
}

struct MessageState {
    last_id: u64,
    messages: VecDeque<AgentMessage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplyPolicy {
    pub max_reply_rounds: u8,
    pub max_broadcast_responders: usize,
    pub max_tracked_messages: usize,
}

impl Default for ReplyPolicy {
    fn default() -> Self {
        Self {
            max_reply_rounds: 2,
            max_broadcast_responders: 4,
            max_tracked_messages: 2_000,
        }
    }
}

#[derive(Default)]
pub struct ReplyGuard {
    policy: ReplyPolicy,
    seen: HashSet<(String, u64)>,
    tracked_message_ids: VecDeque<u64>,
    broadcast_responders: HashMap<u64, HashSet<String>>,
}

impl ReplyGuard {
    pub fn new(policy: ReplyPolicy) -> Result<Self, MessageError> {
        if policy.max_tracked_messages > MAX_MESSAGE_HISTORY {
            return Err(MessageError::InvalidPolicy("max_tracked_messages"));
        }
        if policy.max_broadcast_responders > MAX_REGISTERED_AGENTS {
            return Err(MessageError::InvalidPolicy("max_broadcast_responders"));
        }
        Ok(Self {
            policy,
            ..Self::default()
        })
    }

    pub fn claim_reply(&mut self, agent_id: &str, message: &AgentMessage, idle: bool) -> bool {
        if !idle
            || agent_id == message.author_agent_id
            || message
                .tags
                .iter()
                .any(|tag| SYSTEM_TAGS.contains(&tag.as_str()))
        {
            return false;
        }
        let eligible = match message.kind {
            MessageKind::DirectMessage => message.to_agent_id == agent_id,
            MessageKind::Broadcast => message.to_agent_id == "agents",
            MessageKind::BoardBroadcast => {
                matches!(message.author_agent_id.as_str(), "user" | "portal")
            }
        };
        if !eligible {
            return false;
        }
        if self.policy.max_tracked_messages == 0 {
            return false;
        }

        let seen_key = (agent_id.to_owned(), message.message_id);
        if self.seen.contains(&seen_key) {
            return false;
        }
        if message.reply_depth() >= self.policy.max_reply_rounds {
            return false;
        }
        let is_broadcast = matches!(message.kind, MessageKind::Broadcast)
            || (message.kind == MessageKind::BoardBroadcast
                && matches!(message.author_agent_id.as_str(), "user" | "portal"));
        if is_broadcast {
            if self.policy.max_broadcast_responders == 0
                || self
                    .broadcast_responders
                    .get(&message.message_id)
                    .is_some_and(|responders| {
                        responders.contains(agent_id)
                            || responders.len() >= self.policy.max_broadcast_responders
                    })
            {
                return false;
            }
        }

        if is_broadcast {
            self.broadcast_responders
                .entry(message.message_id)
                .or_default()
                .insert(agent_id.to_owned());
        }
        self.seen.insert(seen_key);
        if !self.tracked_message_ids.contains(&message.message_id) {
            self.tracked_message_ids.push_back(message.message_id);
            while self.tracked_message_ids.len() > self.policy.max_tracked_messages {
                if let Some(expired_id) = self.tracked_message_ids.pop_front() {
                    self.seen
                        .retain(|(_, message_id)| *message_id != expired_id);
                    self.broadcast_responders.remove(&expired_id);
                }
            }
        }
        true
    }
}

impl MessageHub {
    pub fn new(
        agent_ids: impl IntoIterator<Item = String>,
        capacity: usize,
    ) -> Result<Self, MessageError> {
        if capacity == 0 {
            return Err(MessageError::ZeroCapacity);
        }
        if capacity > MAX_MESSAGE_HISTORY {
            return Err(MessageError::CapacityExceeded);
        }
        let mut agents = HashSet::new();
        for agent_id in agent_ids {
            if agent_id.trim().is_empty()
                || agent_id.trim() != agent_id.as_str()
                || agent_id.len() > MAX_AGENT_ID_BYTES
                || agent_id.chars().any(char::is_control)
            {
                return Err(MessageError::InvalidAgentId);
            }
            if !agents.insert(agent_id.clone()) {
                return Err(MessageError::DuplicateAgentId(agent_id));
            }
            if agents.len() > MAX_REGISTERED_AGENTS {
                return Err(MessageError::TooManyAgents {
                    max_agents: MAX_REGISTERED_AGENTS,
                });
            }
        }
        Ok(Self {
            agents: Arc::new(agents),
            capacity,
            persistence: None,
            last_id_path: None,
            state: Arc::new(Mutex::new(MessageState {
                last_id: 0,
                messages: VecDeque::with_capacity(capacity),
            })),
        })
    }

    pub fn open(
        agent_ids: impl IntoIterator<Item = String>,
        capacity: usize,
        path: impl AsRef<Path>,
    ) -> Result<Self, MessageError> {
        let mut hub = Self::new(agent_ids, capacity)?;
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|error| MessageError::Persistence(error.to_string()))?;
        }
        let mut loaded = VecDeque::new();
        let last_id_path = path.with_extension("sequence");
        let mut last_id = if last_id_path.exists() {
            let source = fs::read_to_string(&last_id_path)
                .map_err(|error| MessageError::Persistence(error.to_string()))?;
            source.trim().parse::<u64>().map_err(|error| {
                MessageError::Persistence(format!("invalid chat sequence file: {error}"))
            })?
        } else {
            0
        };
        if path.exists() {
            let metadata = fs::metadata(&path)
                .map_err(|error| MessageError::Persistence(error.to_string()))?;
            if metadata.len() > MAX_PERSISTED_CHAT_BYTES {
                return Err(MessageError::Persistence(
                    "chat history exceeds the 96 MiB file limit".to_owned(),
                ));
            }
            let mut source = String::new();
            OpenOptions::new()
                .read(true)
                .open(&path)
                .and_then(|mut file| file.read_to_string(&mut source))
                .map_err(|error| MessageError::Persistence(error.to_string()))?;
            for (index, line) in source.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                let message: AgentMessage = serde_json::from_str(line).map_err(|error| {
                    MessageError::Persistence(format!(
                        "invalid chat history at line {}: {error}",
                        index + 1
                    ))
                })?;
                last_id = last_id.max(message.message_id);
                loaded.push_back(message);
                if loaded.len() > capacity {
                    loaded.pop_front();
                }
            }
        }
        hub.persistence = Some(Arc::new(path));
        hub.last_id_path = Some(Arc::new(last_id_path));
        {
            let mut state = hub.state.lock().map_err(|_| MessageError::LockPoisoned)?;
            state.last_id = last_id;
            state.messages = loaded;
        }
        if let Some(path) = hub.persistence.as_deref() {
            let state = hub.state.lock().map_err(|_| MessageError::LockPoisoned)?;
            hub.rewrite_persisted_history(path, &state.messages)?;
            hub.persist_last_id(state.last_id)?;
        }
        Ok(hub)
    }

    pub fn agent_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self.agents.iter().cloned().collect();
        ids.sort();
        ids
    }

    pub fn retained_message_count(&self) -> Result<usize, MessageError> {
        self.state
            .lock()
            .map(|state| state.messages.len())
            .map_err(|_| MessageError::LockPoisoned)
    }

    pub fn last_message_id(&self) -> Result<u64, MessageError> {
        self.state
            .lock()
            .map(|state| state.last_id)
            .map_err(|_| MessageError::LockPoisoned)
    }

    pub fn contains_agent(&self, agent_id: &str) -> bool {
        self.agents.contains(agent_id)
    }

    pub fn history(
        &self,
        after_message_id: u64,
        limit: usize,
    ) -> Result<Vec<AgentMessage>, MessageError> {
        if limit == 0 {
            return Err(MessageError::InvalidLimit);
        }
        let state = self.state.lock().map_err(|_| MessageError::LockPoisoned)?;
        check_message_cursor(&state, after_message_id)?;
        Ok(state
            .messages
            .iter()
            .filter(|message| message.message_id > after_message_id)
            .take(limit)
            .cloned()
            .collect())
    }

    pub fn recent_messages(&self, limit: usize) -> Result<Vec<AgentMessage>, MessageError> {
        if limit == 0 {
            return Err(MessageError::InvalidLimit);
        }
        let state = self.state.lock().map_err(|_| MessageError::LockPoisoned)?;
        Ok(state
            .messages
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect())
    }

    pub fn post_user_message(
        &self,
        destination: MessageDestination,
        goal_id: Option<String>,
        text: String,
        tags: Vec<String>,
    ) -> Result<AgentMessage, MessageError> {
        self.post_inner("user", true, destination, goal_id, text, tags)
    }

    pub fn clear_history(&self, scope: MessageClearScope) -> Result<usize, MessageError> {
        let mut state = self.state.lock().map_err(|_| MessageError::LockPoisoned)?;
        let retained: VecDeque<_> = state
            .messages
            .iter()
            .filter(|message| match scope {
                MessageClearScope::AgentMessages => {
                    message.author_agent_id == "user" || message.author_agent_id == "portal"
                }
                MessageClearScope::All => false,
            })
            .cloned()
            .collect();
        let cleared = state.messages.len() - retained.len();
        if let Some(path) = self.persistence.as_deref() {
            self.persist_last_id(state.last_id)?;
            self.rewrite_persisted_history(path, &retained)?;
        }
        state.messages = retained;
        Ok(cleared)
    }

    pub(crate) fn inbox(
        &self,
        agent_id: &str,
        after_message_id: u64,
        limit: usize,
    ) -> Result<Vec<AgentMessage>, MessageError> {
        if limit == 0 {
            return Err(MessageError::InvalidLimit);
        }
        if !self.contains_agent(agent_id) {
            return Err(MessageError::UnknownAgent(agent_id.to_owned()));
        }
        let state = self.state.lock().map_err(|_| MessageError::LockPoisoned)?;
        check_message_cursor(&state, after_message_id)?;
        Ok(state
            .messages
            .iter()
            .filter(|message| {
                message.message_id > after_message_id
                    && match message.kind {
                        MessageKind::DirectMessage => message.to_agent_id == agent_id,
                        MessageKind::Broadcast | MessageKind::BoardBroadcast => true,
                    }
            })
            .take(limit)
            .cloned()
            .collect())
    }

    pub(crate) fn post(
        &self,
        author_agent_id: &str,
        destination: MessageDestination,
        goal_id: Option<String>,
        text: String,
        tags: Vec<String>,
    ) -> Result<AgentMessage, MessageError> {
        self.post_inner(author_agent_id, false, destination, goal_id, text, tags)
    }

    fn post_inner(
        &self,
        author_agent_id: &str,
        operator: bool,
        destination: MessageDestination,
        goal_id: Option<String>,
        text: String,
        tags: Vec<String>,
    ) -> Result<AgentMessage, MessageError> {
        if (operator && author_agent_id != "user")
            || (!operator && !self.contains_agent(author_agent_id))
        {
            return Err(MessageError::UnknownAgent(author_agent_id.to_owned()));
        }
        if text.trim().is_empty() {
            return Err(MessageError::EmptyText);
        }
        if text.len() > MAX_MESSAGE_BYTES {
            return Err(MessageError::MessageTooLarge {
                max_bytes: MAX_MESSAGE_BYTES,
            });
        }
        if goal_id
            .as_ref()
            .is_some_and(|id| id.trim().is_empty() || id.len() > MAX_GOAL_ID_BYTES)
        {
            return Err(MessageError::InvalidMetadata("goal_id"));
        }
        if tags.len() > MAX_MESSAGE_TAGS {
            return Err(MessageError::TooManyTags {
                max_tags: MAX_MESSAGE_TAGS,
            });
        }
        if tags
            .iter()
            .any(|tag| tag.trim().is_empty() || tag.len() > MAX_MESSAGE_TAG_BYTES)
        {
            return Err(MessageError::InvalidMetadata("tags"));
        }

        let (to_agent_id, kind) = match destination {
            MessageDestination::Agent(agent_id) => {
                if !self.contains_agent(&agent_id) {
                    return Err(MessageError::UnknownAgent(agent_id));
                }
                (agent_id, MessageKind::DirectMessage)
            }
            MessageDestination::Agents => ("agents".to_owned(), MessageKind::Broadcast),
            MessageDestination::Board => ("chat_board".to_owned(), MessageKind::BoardBroadcast),
        };
        let timestamp_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| MessageError::ClockUnavailable)?
            .as_millis()
            .try_into()
            .map_err(|_| MessageError::ClockUnavailable)?;
        let mut state = self.state.lock().map_err(|_| MessageError::LockPoisoned)?;
        let message_id = state
            .last_id
            .checked_add(1)
            .ok_or(MessageError::IdExhausted)?;
        let message = AgentMessage {
            message_id,
            author_agent_id: author_agent_id.to_owned(),
            to_agent_id,
            kind,
            goal_id,
            text,
            tags,
            timestamp_unix_ms,
        };
        self.persist_message(&state, &message)?;
        state.last_id = message_id;
        state.messages.push_back(message.clone());
        if state.messages.len() > self.capacity {
            state.messages.pop_front();
        }
        self.persist_last_id(message_id)?;
        Ok(message)
    }

    fn persist_last_id(&self, last_id: u64) -> Result<(), MessageError> {
        let Some(path) = self.last_id_path.as_deref() else {
            return Ok(());
        };
        let temporary = path.with_extension("sequence.tmp");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)
            .map_err(|error| MessageError::Persistence(error.to_string()))?;
        write!(file, "{last_id}")
            .and_then(|()| file.sync_all())
            .map_err(|error| MessageError::Persistence(error.to_string()))?;
        drop(file);
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = fs::remove_file(&temporary);
            return Err(MessageError::Persistence(error.to_string()));
        }
        Ok(())
    }

    fn persist_message(
        &self,
        state: &MessageState,
        message: &AgentMessage,
    ) -> Result<(), MessageError> {
        let Some(path) = self.persistence.as_deref() else {
            return Ok(());
        };
        let encoded = serde_json::to_vec(message)
            .map_err(|error| MessageError::Persistence(error.to_string()))?;
        let current_len = if path.exists() {
            fs::metadata(path)
                .map_err(|error| MessageError::Persistence(error.to_string()))?
                .len()
        } else {
            0
        };
        let projected_len = current_len.saturating_add(encoded.len() as u64 + 1);
        if state.messages.len() >= self.capacity || projected_len > MAX_PERSISTED_CHAT_BYTES {
            let mut messages = state.messages.clone();
            messages.push_back(message.clone());
            if messages.len() > self.capacity {
                messages.pop_front();
            }
            return self.rewrite_persisted_history(path, &messages);
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|error| MessageError::Persistence(error.to_string()))?;
        file.write_all(&encoded)
            .and_then(|()| file.write_all(b"\n"))
            .and_then(|()| file.sync_data())
            .map_err(|error| MessageError::Persistence(error.to_string()))
    }

    fn rewrite_persisted_history(
        &self,
        path: &Path,
        messages: &VecDeque<AgentMessage>,
    ) -> Result<(), MessageError> {
        let mut encoded = Vec::new();
        for message in messages {
            serde_json::to_writer(&mut encoded, message)
                .map_err(|error| MessageError::Persistence(error.to_string()))?;
            encoded.push(b'\n');
            if encoded.len() as u64 > MAX_PERSISTED_CHAT_BYTES {
                return Err(MessageError::Persistence(
                    "retained chat history exceeds the 96 MiB file limit".to_owned(),
                ));
            }
        }
        let temporary = path.with_extension("jsonl.tmp");
        if let Err(error) = fs::write(&temporary, encoded) {
            return Err(MessageError::Persistence(error.to_string()));
        }
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = fs::remove_file(&temporary);
            return Err(MessageError::Persistence(error.to_string()));
        }
        Ok(())
    }
}

fn check_message_cursor(state: &MessageState, cursor: u64) -> Result<(), MessageError> {
    if let Some(oldest) = state.messages.front().map(|message| message.message_id) {
        if cursor < oldest.saturating_sub(1) {
            return Err(MessageError::CursorExpired {
                oldest_available_id: oldest,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub() -> MessageHub {
        MessageHub::new(
            [
                "agent-a".to_owned(),
                "agent-b".to_owned(),
                "agent-c".to_owned(),
            ],
            8,
        )
        .expect("hub should construct")
    }

    #[test]
    fn routes_direct_broadcast_and_board_messages_to_local_inboxes() {
        let hub = hub();
        hub.post(
            "agent-a",
            MessageDestination::Agent("agent-b".to_owned()),
            Some("goal-1".to_owned()),
            "direct".to_owned(),
            Vec::new(),
        )
        .expect("direct message should post");
        hub.post(
            "agent-a",
            MessageDestination::Agents,
            None,
            "broadcast".to_owned(),
            Vec::new(),
        )
        .expect("broadcast should post");
        hub.post(
            "agent-b",
            MessageDestination::Board,
            None,
            "announcement".to_owned(),
            vec!["system".to_owned()],
        )
        .expect("board post should post");

        let inbox = hub.inbox("agent-b", 0, 10).expect("inbox should read");
        assert_eq!(inbox.len(), 3);
        assert_eq!(inbox[0].kind, MessageKind::DirectMessage);
        assert_eq!(inbox[1].kind, MessageKind::Broadcast);
        assert_eq!(inbox[2].kind, MessageKind::BoardBroadcast);
        assert_eq!(
            hub.inbox("agent-c", 0, 10)
                .expect("broadcast reaches other agents")
                .len(),
            2
        );
    }

    #[test]
    fn rejects_unknown_recipients_and_expired_inbox_cursors() {
        let hub = MessageHub::new(["agent-a".to_owned()], 1).expect("hub should construct");
        assert!(matches!(
            hub.post(
                "agent-a",
                MessageDestination::Agent("missing".to_owned()),
                None,
                "hello".to_owned(),
                Vec::new()
            ),
            Err(MessageError::UnknownAgent(_))
        ));
        for text in ["first", "second"] {
            hub.post(
                "agent-a",
                MessageDestination::Board,
                None,
                text.to_owned(),
                Vec::new(),
            )
            .expect("board message should post");
        }
        assert!(matches!(
            hub.inbox("agent-a", 0, 10),
            Err(MessageError::CursorExpired {
                oldest_available_id: 2
            })
        ));
    }

    #[test]
    fn keeps_registry_message_and_reply_tracking_within_bounds() {
        assert!(matches!(
            MessageHub::new(["agent-a".to_owned()], MAX_MESSAGE_HISTORY + 1),
            Err(MessageError::CapacityExceeded)
        ));
        assert!(matches!(
            ReplyGuard::new(ReplyPolicy {
                max_reply_rounds: 1,
                max_broadcast_responders: 1,
                max_tracked_messages: MAX_MESSAGE_HISTORY + 1
            }),
            Err(MessageError::InvalidPolicy("max_tracked_messages"))
        ));
        let hub = MessageHub::new(
            [
                "agent-a".to_owned(),
                "agents".to_owned(),
                "agent-b".to_owned(),
            ],
            8,
        )
        .expect("hub should construct");
        hub.post(
            "agent-a",
            MessageDestination::Agent("agents".to_owned()),
            None,
            "direct to reserved-looking agent ID".to_owned(),
            Vec::new(),
        )
        .expect("direct message should post");
        hub.post(
            "agent-a",
            MessageDestination::Agents,
            None,
            "group broadcast".to_owned(),
            Vec::new(),
        )
        .expect("broadcast should post");

        assert_eq!(
            hub.inbox("agents", 0, 8).expect("inbox should read").len(),
            2
        );
        assert_eq!(
            hub.inbox("agent-b", 0, 8)
                .expect("broadcast should reach group")
                .len(),
            1
        );
    }

    #[test]
    fn reply_guard_requires_idle_and_caps_direct_rounds_and_broadcasts() {
        let hub = hub();
        let direct = hub
            .post(
                "agent-a",
                MessageDestination::Agent("agent-b".to_owned()),
                None,
                "hello".to_owned(),
                Vec::new(),
            )
            .expect("message should post");
        let broadcast = hub
            .post(
                "agent-a",
                MessageDestination::Agents,
                None,
                "team update".to_owned(),
                Vec::new(),
            )
            .expect("broadcast should post");
        let mut guard = ReplyGuard::new(ReplyPolicy {
            max_reply_rounds: 1,
            max_broadcast_responders: 1,
            max_tracked_messages: 8,
        })
        .expect("reply policy should be within bounds");

        assert!(!guard.claim_reply("agent-b", &direct, false));
        assert!(guard.claim_reply("agent-b", &direct, true));
        assert!(!guard.claim_reply("agent-b", &direct, true));
        let next_direct = hub
            .post_user_message(
                MessageDestination::Agent("agent-b".to_owned()),
                None,
                "another question".to_owned(),
                Vec::new(),
            )
            .expect("next direct message should post");
        assert!(guard.claim_reply("agent-b", &next_direct, true));
        let chained = hub
            .post(
                "agent-a",
                MessageDestination::Agent("agent-b".to_owned()),
                None,
                "round two".to_owned(),
                vec!["reply-depth:1".to_owned()],
            )
            .expect("chained direct message should post");
        assert!(!guard.claim_reply("agent-b", &chained, true));
        assert!(guard.claim_reply("agent-c", &broadcast, true));
        assert!(!guard.claim_reply("agent-b", &broadcast, true));
    }

    #[test]
    fn persistent_message_ids_survive_clearing_and_reopening() {
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT_TEMP_DIR: AtomicU64 = AtomicU64::new(1);
        let root = std::env::temp_dir().join(format!(
            "iws-chat-test-{}-{}",
            std::process::id(),
            NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&root).expect("temporary chat directory should be created");
        let path = root.join("board.jsonl");
        let first = {
            let hub = MessageHub::open(["agent-a".to_owned()], 8, &path)
                .expect("persistent hub should open");
            let first = hub
                .post_user_message(
                    MessageDestination::Board,
                    None,
                    "first".to_owned(),
                    Vec::new(),
                )
                .expect("first message should persist");
            hub.clear_history(MessageClearScope::All)
                .expect("history should clear");
            first
        };
        let reopened = MessageHub::open(["agent-a".to_owned()], 8, &path)
            .expect("persistent hub should reopen after clearing");
        let next = reopened
            .post_user_message(
                MessageDestination::Board,
                None,
                "second".to_owned(),
                Vec::new(),
            )
            .expect("next message should persist");
        assert!(next.message_id > first.message_id);
        drop(reopened);
        fs::remove_dir_all(root).expect("temporary chat directory should be removed");
    }
}
