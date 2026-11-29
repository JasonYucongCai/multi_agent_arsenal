use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

pub const MAX_WORKFLOW_AGENTS: usize = 20;
pub const MAX_WORKFLOW_EDGES: usize = 100;
pub const WORKFLOW_REPORT_SCHEMA: &str = "iws.multi_agent_construct.workflow.v1";
const TOOL_ID: &str = "iws-multi-agent-construct";
const IPP_VERSION: &str = "0.3.0";

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct WorkflowTemplate {
    pub version: u8,
    pub id: String,
    pub name: String,
    pub agents: Vec<String>,
    #[serde(default)]
    pub edges: Vec<WorkflowEdge>,
    #[serde(default)]
    pub positions: BTreeMap<String, WorkflowPosition>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct WorkflowEdge {
    #[serde(rename = "from")]
    pub from_agent: String,
    #[serde(rename = "to")]
    pub to_agent: String,
    #[serde(default)]
    pub trigger: WorkflowTrigger,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowTrigger {
    #[default]
    Success,
    Failure,
    Always,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub struct WorkflowPosition {
    pub x: f64,
    pub y: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WorkflowPlan {
    pub template: WorkflowTemplate,
    pub topological_batches: Vec<Vec<String>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowValidationStatus {
    Valid,
    Rejected,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct WorkflowValidationReport {
    pub schema_version: String,
    pub tool: String,
    pub ipp_version: String,
    pub generated_at_unix_ms: u64,
    pub status: WorkflowValidationStatus,
    pub template_id: String,
    pub template_name: String,
    pub agent_count: usize,
    pub edge_count: usize,
    pub topological_batches: Vec<Vec<String>>,
    pub edges: Vec<WorkflowEdge>,
    pub errors: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest_sha256: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    Pending,
    Ready,
    Running,
    Succeeded,
    Failed,
    Skipped,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkflowError {
    UnknownAgent(String),
    NotReady(String),
    NotRunning(String),
}

impl fmt::Display for WorkflowError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownAgent(agent_id) => write!(formatter, "unknown workflow agent: {agent_id}"),
            Self::NotReady(agent_id) => {
                write!(formatter, "workflow agent is not ready: {agent_id}")
            }
            Self::NotRunning(agent_id) => {
                write!(formatter, "workflow agent is not running: {agent_id}")
            }
        }
    }
}

impl std::error::Error for WorkflowError {}

pub fn validate_template_value(
    value: &serde_json::Value,
    available_agent_ids: &HashSet<String>,
) -> Result<WorkflowPlan, Vec<String>> {
    let template: WorkflowTemplate =
        serde_json::from_value(value.clone()).map_err(|error| vec![error.to_string()])?;
    validate_template(&template, available_agent_ids)
}

pub fn validate_template(
    template: &WorkflowTemplate,
    available_agent_ids: &HashSet<String>,
) -> Result<WorkflowPlan, Vec<String>> {
    let mut errors = Vec::new();
    if template.version != 1 {
        errors.push("workflow template version must be 1".to_owned());
    }
    if !valid_id(&template.id) {
        errors.push("template ID must be a lowercase slug of 1-64 characters".to_owned());
    }
    if template.name.trim().is_empty() || template.name.chars().count() > 80 {
        errors.push("template name must contain 1-80 characters".to_owned());
    }
    if template.agents.is_empty() || template.agents.len() > MAX_WORKFLOW_AGENTS {
        errors.push(format!("workflow needs 1-{MAX_WORKFLOW_AGENTS} agent IDs"));
    }
    if template.edges.len() > MAX_WORKFLOW_EDGES {
        errors.push(format!(
            "workflow edges must not exceed {MAX_WORKFLOW_EDGES}"
        ));
    }

    let mut selected = HashSet::new();
    for agent_id in &template.agents {
        if agent_id.trim().is_empty() {
            errors.push("agent IDs must not be empty".to_owned());
        }
        if !selected.insert(agent_id.clone()) {
            errors.push(format!("duplicate agent ID: {agent_id}"));
        }
        if !available_agent_ids.contains(agent_id) {
            errors.push(format!("unknown agent ID: {agent_id}"));
        }
    }

    let mut seen_edges = HashSet::new();
    let mut adjacency: HashMap<&str, Vec<&str>> = template
        .agents
        .iter()
        .map(|agent_id| (agent_id.as_str(), Vec::new()))
        .collect();
    let mut indegree: HashMap<&str, usize> = template
        .agents
        .iter()
        .map(|agent_id| (agent_id.as_str(), 0))
        .collect();
    for edge in &template.edges {
        if !selected.contains(&edge.from_agent) || !selected.contains(&edge.to_agent) {
            errors.push(format!(
                "workflow edge {} -> {} must reference selected agents",
                edge.from_agent, edge.to_agent
            ));
            continue;
        }
        if edge.from_agent == edge.to_agent {
            errors.push(format!(
                "workflow edge cannot loop to the same agent: {}",
                edge.from_agent
            ));
            continue;
        }
        if !seen_edges.insert((edge.from_agent.as_str(), edge.to_agent.as_str())) {
            errors.push(format!(
                "duplicate workflow edge: {} -> {}",
                edge.from_agent, edge.to_agent
            ));
            continue;
        }
        adjacency
            .entry(edge.from_agent.as_str())
            .or_default()
            .push(edge.to_agent.as_str());
        *indegree.entry(edge.to_agent.as_str()).or_default() += 1;
    }

    for agent_id in template.positions.keys() {
        if !selected.contains(agent_id) {
            errors.push(format!(
                "position refers to an unselected agent: {agent_id}"
            ));
        }
    }
    for (agent_id, position) in &template.positions {
        if !position.x.is_finite()
            || !position.y.is_finite()
            || !(0.0..=2000.0).contains(&position.x)
            || !(0.0..=2000.0).contains(&position.y)
        {
            errors.push(format!(
                "position for {agent_id} must have x/y coordinates from 0 to 2000"
            ));
        }
    }

    if !errors.is_empty() {
        return Err(errors);
    }

    let order: HashMap<&str, usize> = template
        .agents
        .iter()
        .enumerate()
        .map(|(index, agent_id)| (agent_id.as_str(), index))
        .collect();
    let mut ready: Vec<&str> = template
        .agents
        .iter()
        .filter(|agent_id| indegree.get(agent_id.as_str()) == Some(&0))
        .map(String::as_str)
        .collect();
    let mut batches = Vec::new();
    let mut visited = 0;
    while !ready.is_empty() {
        ready.sort_by_key(|agent_id| order.get(agent_id).copied().unwrap_or(usize::MAX));
        let current = std::mem::take(&mut ready);
        visited += current.len();
        let mut next = Vec::new();
        for source in &current {
            for target in adjacency.get(source).into_iter().flatten() {
                let Some(degree) = indegree.get_mut(target) else {
                    return Err(vec![format!(
                        "workflow edge target is not registered: {target}"
                    )]);
                };
                *degree -= 1;
                if *degree == 0 {
                    next.push(*target);
                }
            }
        }
        batches.push(
            current
                .iter()
                .map(|agent_id| (*agent_id).to_owned())
                .collect(),
        );
        ready = next;
    }
    if visited != template.agents.len() {
        return Err(vec!["agent trigger graph must be acyclic".to_owned()]);
    }

    let mut normalized = template.clone();
    normalized.name = template.name.trim().to_owned();
    Ok(WorkflowPlan {
        template: normalized,
        topological_batches: batches,
    })
}

pub fn validate_template_report(
    value: &serde_json::Value,
    available_agent_ids: &HashSet<String>,
) -> Result<WorkflowValidationReport, String> {
    let generated_at_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_owned())?
        .as_millis()
        .try_into()
        .map_err(|_| "system timestamp exceeds the report range".to_owned())?;
    let (status, template_id, template_name, agent_count, edge_count, batches, edges, errors) =
        match validate_template_value(value, available_agent_ids) {
            Ok(plan) => (
                WorkflowValidationStatus::Valid,
                plan.template.id,
                plan.template.name,
                plan.template.agents.len(),
                plan.template.edges.len(),
                plan.topological_batches,
                plan.template.edges,
                Vec::new(),
            ),
            Err(errors) => (
                WorkflowValidationStatus::Rejected,
                value
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                value
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                value
                    .get("agents")
                    .and_then(serde_json::Value::as_array)
                    .map_or(0, Vec::len),
                value
                    .get("edges")
                    .and_then(serde_json::Value::as_array)
                    .map_or(0, Vec::len),
                Vec::new(),
                Vec::new(),
                errors,
            ),
        };
    let mut report = WorkflowValidationReport {
        schema_version: WORKFLOW_REPORT_SCHEMA.to_owned(),
        tool: TOOL_ID.to_owned(),
        ipp_version: IPP_VERSION.to_owned(),
        generated_at_unix_ms,
        status,
        template_id,
        template_name,
        agent_count,
        edge_count,
        topological_batches: batches,
        edges,
        errors,
        digest_sha256: None,
    };
    let encoded = serde_json::to_vec(&report)
        .map_err(|error| format!("workflow report could not be encoded: {error}"))?;
    report.digest_sha256 = Some(format!("{:x}", Sha256::digest(encoded)));
    Ok(report)
}

fn valid_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    (1..=64).contains(&bytes.len())
        && bytes[0].is_ascii_lowercase()
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_' || *byte == b'-'
        })
}

pub struct WorkflowCoordinator {
    template: WorkflowTemplate,
    states: BTreeMap<String, StepState>,
}

impl WorkflowCoordinator {
    pub fn new(
        template: WorkflowTemplate,
        available_agent_ids: &HashSet<String>,
    ) -> Result<Self, Vec<String>> {
        let template = validate_template(&template, available_agent_ids)?.template;
        let states = template
            .agents
            .iter()
            .map(|agent_id| (agent_id.clone(), StepState::Pending))
            .collect();
        let mut coordinator = Self { template, states };
        coordinator.refresh();
        Ok(coordinator)
    }

    pub fn states(&self) -> &BTreeMap<String, StepState> {
        &self.states
    }

    pub fn start(&mut self, agent_id: &str) -> Result<(), WorkflowError> {
        let state = self
            .states
            .get_mut(agent_id)
            .ok_or_else(|| WorkflowError::UnknownAgent(agent_id.to_owned()))?;
        if *state != StepState::Ready {
            return Err(WorkflowError::NotReady(agent_id.to_owned()));
        }
        *state = StepState::Running;
        Ok(())
    }

    pub fn complete(
        &mut self,
        agent_id: &str,
        succeeded: bool,
    ) -> Result<Vec<String>, WorkflowError> {
        let state = self
            .states
            .get_mut(agent_id)
            .ok_or_else(|| WorkflowError::UnknownAgent(agent_id.to_owned()))?;
        if *state != StepState::Running {
            return Err(WorkflowError::NotRunning(agent_id.to_owned()));
        }
        *state = if succeeded {
            StepState::Succeeded
        } else {
            StepState::Failed
        };
        let before: HashSet<String> = self
            .states
            .iter()
            .filter(|(_, state)| **state == StepState::Ready)
            .map(|(agent_id, _)| agent_id.clone())
            .collect();
        self.refresh();
        Ok(self
            .states
            .iter()
            .filter(|(agent_id, state)| {
                **state == StepState::Ready && !before.contains(agent_id.as_str())
            })
            .map(|(agent_id, _)| agent_id.clone())
            .collect())
    }

    fn refresh(&mut self) {
        loop {
            let mut changes = Vec::new();
            for agent_id in &self.template.agents {
                if self.states.get(agent_id) != Some(&StepState::Pending) {
                    continue;
                }
                let incoming: Vec<_> = self
                    .template
                    .edges
                    .iter()
                    .filter(|edge| edge.to_agent == *agent_id)
                    .collect();
                if incoming
                    .iter()
                    .any(|edge| !self.states.get(&edge.from_agent).is_some_and(is_terminal))
                {
                    continue;
                }
                let eligible = incoming.iter().all(|edge| {
                    let state = self
                        .states
                        .get(&edge.from_agent)
                        .expect("validated workflow parent has a state");
                    match edge.trigger {
                        WorkflowTrigger::Success => *state == StepState::Succeeded,
                        WorkflowTrigger::Failure => *state == StepState::Failed,
                        WorkflowTrigger::Always => {
                            matches!(state, StepState::Succeeded | StepState::Failed)
                        }
                    }
                });
                changes.push((
                    agent_id.clone(),
                    if eligible {
                        StepState::Ready
                    } else {
                        StepState::Skipped
                    },
                ));
            }
            if changes.is_empty() {
                break;
            }
            for (agent_id, state) in changes {
                self.states.insert(agent_id, state);
            }
        }
    }
}

fn is_terminal(state: &StepState) -> bool {
    matches!(
        state,
        StepState::Succeeded | StepState::Failed | StepState::Skipped
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn available() -> HashSet<String> {
        ["a", "b", "c", "d"]
            .map(str::to_owned)
            .into_iter()
            .collect()
    }

    fn template(edges: Vec<WorkflowEdge>) -> WorkflowTemplate {
        WorkflowTemplate {
            version: 1,
            id: "test_flow".to_owned(),
            name: "Test flow".to_owned(),
            agents: ["a", "b", "c"].map(str::to_owned).to_vec(),
            edges,
            positions: BTreeMap::new(),
        }
    }

    #[test]
    fn validates_dag_and_returns_parallel_layers() {
        let value = json!({
            "version": 1,
            "id": "parallel_then_join",
            "name": "Parallel then join",
            "agents": ["a", "b", "c", "d"],
            "edges": [
                {"from": "a", "to": "c"},
                {"from": "b", "to": "c"},
                {"from": "c", "to": "d", "trigger": "always"}
            ],
            "positions": {}
        });
        let plan = validate_template_value(&value, &available()).expect("DAG should validate");
        assert_eq!(
            plan.topological_batches,
            vec![
                vec!["a".to_owned(), "b".to_owned()],
                vec!["c".to_owned()],
                vec!["d".to_owned()]
            ]
        );
    }

    #[test]
    fn rejects_cycles_duplicate_edges_and_unknown_agents() {
        let cycle = template(vec![
            WorkflowEdge {
                from_agent: "a".to_owned(),
                to_agent: "b".to_owned(),
                trigger: WorkflowTrigger::Success,
            },
            WorkflowEdge {
                from_agent: "b".to_owned(),
                to_agent: "a".to_owned(),
                trigger: WorkflowTrigger::Success,
            },
        ]);
        assert!(
            validate_template(&cycle, &available())
                .expect_err("cycle must be rejected")
                .contains(&"agent trigger graph must be acyclic".to_owned())
        );

        let duplicate = template(vec![
            WorkflowEdge {
                from_agent: "a".to_owned(),
                to_agent: "b".to_owned(),
                trigger: WorkflowTrigger::Success,
            },
            WorkflowEdge {
                from_agent: "a".to_owned(),
                to_agent: "b".to_owned(),
                trigger: WorkflowTrigger::Always,
            },
        ]);
        assert!(
            validate_template(&duplicate, &available())
                .expect_err("duplicate edge must be rejected")
                .iter()
                .any(|error| error.contains("duplicate workflow edge"))
        );

        let unknown = json!({
            "version": 1, "id": "unknown_agent", "name": "Unknown",
            "agents": ["unknown"], "edges": []
        });
        assert!(
            validate_template_value(&unknown, &available())
                .expect_err("unknown agent must be rejected")
                .iter()
                .any(|error| error.contains("unknown agent ID"))
        );
    }

    #[test]
    fn trigger_outcomes_produce_ready_and_skipped_steps() {
        let template = template(vec![
            WorkflowEdge {
                from_agent: "a".to_owned(),
                to_agent: "b".to_owned(),
                trigger: WorkflowTrigger::Success,
            },
            WorkflowEdge {
                from_agent: "a".to_owned(),
                to_agent: "c".to_owned(),
                trigger: WorkflowTrigger::Failure,
            },
        ]);
        validate_template(&template, &available()).expect("template should validate");
        let mut coordinator =
            WorkflowCoordinator::new(template, &available()).expect("template should validate");
        assert_eq!(coordinator.states()["a"], StepState::Ready);
        coordinator.start("a").expect("root should start");
        let ready = coordinator
            .complete("a", true)
            .expect("root should complete");
        assert_eq!(ready, vec!["b".to_owned()]);
        assert_eq!(coordinator.states()["b"], StepState::Ready);
        assert_eq!(coordinator.states()["c"], StepState::Skipped);
        assert!(matches!(
            coordinator.start("c"),
            Err(WorkflowError::NotReady(_))
        ));
    }

    #[test]
    fn always_edges_skip_when_the_parent_was_itself_skipped() {
        let template = template(vec![
            WorkflowEdge {
                from_agent: "a".to_owned(),
                to_agent: "b".to_owned(),
                trigger: WorkflowTrigger::Failure,
            },
            WorkflowEdge {
                from_agent: "b".to_owned(),
                to_agent: "c".to_owned(),
                trigger: WorkflowTrigger::Always,
            },
        ]);
        let mut coordinator =
            WorkflowCoordinator::new(template, &available()).expect("template should validate");
        coordinator.start("a").expect("root should start");
        coordinator
            .complete("a", true)
            .expect("root should complete");
        assert_eq!(coordinator.states()["b"], StepState::Skipped);
        assert_eq!(coordinator.states()["c"], StepState::Skipped);
    }
}
