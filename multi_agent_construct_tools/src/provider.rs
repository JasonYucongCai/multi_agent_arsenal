use crate::ipp::{
    CONSTRUCTION_REPORT_SCHEMA, ConstructionReport, IPP_VERSION, MAX_IPP_BYTES, TOOL_ID,
    validate_ipp_value,
};
use crate::workflow::{WORKFLOW_REPORT_SCHEMA, WorkflowValidationReport, validate_template_report};
use async_trait::async_trait;
use iws_agent_tools::{ReplayPolicy, ToolDescriptor, ToolFault, ToolProvider};
use serde_json::{Value, json};
use std::collections::HashSet;

pub const VALIDATE_IPP_TOOL_ID: &str = "multi_agent_construct.validate_ipp";
pub const VALIDATE_WORKFLOW_TOOL_ID: &str = "multi_agent_construct.validate_workflow";
const MAX_AGENT_REGISTRY_SIZE: usize = 256;
const MAX_RESULT_BYTES: usize = 1024 * 1024;

pub struct IwsMultiAgentTools {
    available_agent_ids: HashSet<String>,
    descriptors: Vec<ToolDescriptor>,
}

impl IwsMultiAgentTools {
    pub fn new(available_agent_ids: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut available = HashSet::new();
        for agent_id in available_agent_ids {
            if agent_id.trim().is_empty() {
                return Err("agent registry IDs must not be empty".to_owned());
            }
            if !available.insert(agent_id.clone()) {
                return Err(format!("duplicate agent registry ID: {agent_id}"));
            }
        }
        if available.len() > MAX_AGENT_REGISTRY_SIZE {
            return Err(format!(
                "agent registry exceeds the {MAX_AGENT_REGISTRY_SIZE}-agent limit"
            ));
        }
        Ok(Self {
            available_agent_ids: available,
            descriptors: vec![ipp_descriptor(), workflow_descriptor()],
        })
    }

    fn invoke_inner(&self, tool_id: &str, request: Value) -> Result<Value, ToolFault> {
        let encoded_request =
            serde_json::to_vec(&request).map_err(|_| ToolFault::InvalidRequest)?;
        if encoded_request.len() > MAX_IPP_BYTES {
            return Err(ToolFault::LimitExceeded);
        }
        let request = request.as_object().ok_or(ToolFault::InvalidRequest)?;
        let result = match tool_id {
            VALIDATE_IPP_TOOL_ID => {
                if request.len() != 1 {
                    return Err(ToolFault::InvalidRequest);
                }
                let declaration = request
                    .get("declaration")
                    .filter(|value| value.is_object())
                    .ok_or(ToolFault::InvalidRequest)?;
                let report: ConstructionReport = validate_ipp_value(declaration);
                serde_json::to_value(report).map_err(|_| ToolFault::InvalidResult)?
            }
            VALIDATE_WORKFLOW_TOOL_ID => {
                if request.len() != 1 {
                    return Err(ToolFault::InvalidRequest);
                }
                let template = request
                    .get("template")
                    .filter(|value| value.is_object())
                    .ok_or(ToolFault::InvalidRequest)?;
                let report = workflow_report(template, &self.available_agent_ids)?;
                serde_json::to_value(report).map_err(|_| ToolFault::InvalidResult)?
            }
            _ => return Err(ToolFault::NotFound),
        };
        let result_size = serde_json::to_vec(&result)
            .map_err(|_| ToolFault::InvalidResult)?
            .len();
        if result_size > MAX_RESULT_BYTES {
            return Err(ToolFault::LimitExceeded);
        }
        Ok(result)
    }
}

#[async_trait]
impl ToolProvider for IwsMultiAgentTools {
    fn descriptors(&self) -> &[ToolDescriptor] {
        &self.descriptors
    }

    fn is_enabled(&self, tool_id: &str) -> bool {
        self.descriptors
            .iter()
            .any(|descriptor| descriptor.tool_id == tool_id)
    }

    async fn invoke(&self, tool_id: &str, request: Value) -> Result<Value, ToolFault> {
        self.invoke_inner(tool_id, request)
    }
}

fn ipp_descriptor() -> ToolDescriptor {
    ToolDescriptor {
        tool_id: VALIDATE_IPP_TOOL_ID.to_owned(),
        version: "1".to_owned(),
        description: "Validate an IPP v0.3.0 node declaration and return a non-activated construction report.".to_owned(),
        request_schema: json!({
            "type": "object",
            "required": ["declaration"],
            "properties": {"declaration": {"type": "object"}},
            "additionalProperties": false
        }),
        result_schema: ipp_result_schema(),
        authority_scope: "multi_agent_construct:validate_ipp".to_owned(),
        replay_policy: ReplayPolicy::Idempotent,
    }
}

fn workflow_descriptor() -> ToolDescriptor {
    ToolDescriptor {
        tool_id: VALIDATE_WORKFLOW_TOOL_ID.to_owned(),
        version: "1".to_owned(),
        description: "Validate an agent trigger DAG against the supplied agent registry."
            .to_owned(),
        request_schema: json!({
            "type": "object",
            "required": ["template"],
            "properties": {
                "template": {"type": "object"}
            },
            "additionalProperties": false
        }),
        result_schema: workflow_result_schema(),
        authority_scope: "multi_agent_construct:validate_workflow".to_owned(),
        replay_policy: ReplayPolicy::Idempotent,
    }
}

fn ipp_result_schema() -> Value {
    json!({
        "type": "object",
        "required": [
            "schema_version", "tool", "ipp_version", "generated_at_unix_ms",
            "status", "activated", "node_id", "channel_count",
            "internal_edge_count", "external_bindings_installed", "flow_modes",
            "channels", "internal_edges", "obligations", "errors", "digest_sha256"
        ],
        "properties": {
            "schema_version": {"const": CONSTRUCTION_REPORT_SCHEMA},
            "tool": {"const": TOOL_ID},
            "ipp_version": {"const": IPP_VERSION},
            "generated_at_unix_ms": {"type": "integer", "minimum": 0},
            "status": {"enum": ["conditional", "rejected"]},
            "activated": {"const": false},
            "node_id": {"type": "string"},
            "channel_count": {"type": "integer", "minimum": 0},
            "internal_edge_count": {"type": "integer", "minimum": 0},
            "external_bindings_installed": {"const": 0},
            "flow_modes": {"type": "object"},
            "channels": {"type": "array"},
            "internal_edges": {"type": "array"},
            "obligations": {"type": "array"},
            "errors": {"type": "array", "items": {"type": "string"}},
            "digest_sha256": {"type": "string", "pattern": "^[0-9a-f]{64}$"}
        },
        "additionalProperties": false
    })
}

fn workflow_result_schema() -> Value {
    json!({
        "type": "object",
        "required": [
            "schema_version", "tool", "ipp_version", "generated_at_unix_ms",
            "status", "template_id", "template_name", "agent_count",
            "edge_count", "topological_batches", "edges", "errors", "digest_sha256"
        ],
        "properties": {
            "schema_version": {"const": WORKFLOW_REPORT_SCHEMA},
            "tool": {"const": TOOL_ID},
            "ipp_version": {"const": IPP_VERSION},
            "generated_at_unix_ms": {"type": "integer", "minimum": 0},
            "status": {"enum": ["valid", "rejected"]},
            "template_id": {"type": "string"},
            "template_name": {"type": "string"},
            "agent_count": {"type": "integer", "minimum": 0},
            "edge_count": {"type": "integer", "minimum": 0},
            "topological_batches": {"type": "array"},
            "edges": {"type": "array"},
            "errors": {"type": "array", "items": {"type": "string"}},
            "digest_sha256": {"type": "string", "pattern": "^[0-9a-f]{64}$"}
        },
        "additionalProperties": false
    })
}

fn workflow_report(
    template: &Value,
    available_agent_ids: &HashSet<String>,
) -> Result<WorkflowValidationReport, ToolFault> {
    validate_template_report(template, available_agent_ids).map_err(|_| ToolFault::ExecutionFailed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use iws_agent_tools::ToolProvider;
    use serde_json::json;

    #[tokio::test]
    async fn exposes_bounded_idempotent_validation_tools() {
        let provider = IwsMultiAgentTools::new(["agent-a".to_owned(), "agent-b".to_owned()])
            .expect("registry should be valid");
        assert_eq!(provider.descriptors().len(), 2);
        assert!(
            provider
                .descriptors()
                .iter()
                .all(|descriptor| descriptor.replay_policy == ReplayPolicy::Idempotent)
        );

        let invalid = provider
            .invoke(VALIDATE_IPP_TOOL_ID, json!({"declaration": {}}))
            .await
            .expect("validator should return a rejected report");
        assert_eq!(invalid["status"], "rejected");
        assert_eq!(invalid["activated"], false);
        let ipp_descriptor = provider
            .descriptors()
            .iter()
            .find(|descriptor| descriptor.tool_id == VALIDATE_IPP_TOOL_ID)
            .expect("IPP descriptor should exist");
        let ipp_result_validator = jsonschema::validator_for(&ipp_descriptor.result_schema)
            .expect("IPP result schema should compile");
        assert!(ipp_result_validator.is_valid(&invalid));

        let declaration: Value = serde_json::from_str(include_str!(
            "../../multi_agent_construct_methodologies/examples/multi_agent_node.ipp.json"
        ))
        .expect("example declaration should parse");
        let conditional = provider
            .invoke(VALIDATE_IPP_TOOL_ID, json!({"declaration": declaration}))
            .await
            .expect("valid declaration should return a conditional report");
        assert_eq!(conditional["status"], "conditional");
        assert!(ipp_result_validator.is_valid(&conditional));
        assert!(provider.invoke("not.registered", json!({})).await.is_err());
    }

    #[tokio::test]
    async fn validates_workflow_tool_requests_and_reports_dag_order() {
        let provider = IwsMultiAgentTools::new(["agent-a".to_owned(), "agent-b".to_owned()])
            .expect("registry should be valid");
        let result = provider
            .invoke(
                VALIDATE_WORKFLOW_TOOL_ID,
                json!({
                    "template": {
                        "version": 1,
                        "id": "two_step",
                        "name": "Two step",
                        "agents": ["agent-a", "agent-b"],
                        "edges": [{"from": "agent-a", "to": "agent-b"}]
                    }
                }),
            )
            .await
            .expect("workflow should validate");
        assert_eq!(result["status"], "valid");
        assert_eq!(
            result["topological_batches"],
            json!([["agent-a"], ["agent-b"]])
        );
        let workflow_descriptor = provider
            .descriptors()
            .iter()
            .find(|descriptor| descriptor.tool_id == VALIDATE_WORKFLOW_TOOL_ID)
            .expect("workflow descriptor should exist");
        let workflow_result_validator =
            jsonschema::validator_for(&workflow_descriptor.result_schema)
                .expect("workflow result schema should compile");
        assert!(workflow_result_validator.is_valid(&result));
    }
}
