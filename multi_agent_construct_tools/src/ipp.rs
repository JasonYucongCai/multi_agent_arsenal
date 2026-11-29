use jsonschema::Validator;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

pub const IPP_SCHEMA_URI: &str = "https://ipp-spec.org/v0.3.0/schema.json";
pub const IPP_VERSION: &str = "0.3.0";
pub const CONSTRUCTION_REPORT_SCHEMA: &str = "iws.multi_agent_construct.construction.v1";
pub const TOOL_ID: &str = "iws-multi-agent-construct";
pub const MAX_IPP_BYTES: usize = 1024 * 1024;
const IPP_CORE_SCHEMA: &str =
    include_str!("../../multi_agent_construct_methodologies/ipp_v0.3.0_core.schema.json");

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConstructionStatus {
    Conditional,
    Rejected,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObligationStatus {
    Satisfied,
    Conditional,
    Unsupported,
    Conflicting,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ConstructionObligation {
    pub obligation_id: String,
    pub owner: String,
    pub status: ObligationStatus,
    pub requirement: String,
    pub evidence: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct IppChannelSummary {
    pub channel_id: String,
    pub input_logical_type: String,
    pub output_logical_type: String,
    pub activation: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct EndpointSummary {
    pub channel_id: String,
    pub port: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InternalEdgeSummary {
    pub edge_id: String,
    pub from: EndpointSummary,
    pub to: EndpointSummary,
    pub mode: String,
    pub timeout_ms: Option<u64>,
    pub return_to: Option<EndpointSummary>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ConstructionReport {
    pub schema_version: String,
    pub tool: String,
    pub ipp_version: String,
    pub generated_at_unix_ms: u64,
    pub status: ConstructionStatus,
    pub activated: bool,
    pub node_id: String,
    pub channel_count: usize,
    pub internal_edge_count: usize,
    pub external_bindings_installed: usize,
    pub flow_modes: BTreeMap<String, usize>,
    pub channels: Vec<IppChannelSummary>,
    pub internal_edges: Vec<InternalEdgeSummary>,
    pub obligations: Vec<ConstructionObligation>,
    pub errors: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest_sha256: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct IppInputError(String);

impl IppInputError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for IppInputError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for IppInputError {}

pub fn validate_ipp_document(source: &str) -> Result<ConstructionReport, IppInputError> {
    if source.len() > MAX_IPP_BYTES {
        return Err(IppInputError::new(format!(
            "IPP declaration exceeds the {MAX_IPP_BYTES}-byte limit"
        )));
    }
    let declaration: Value = serde_json::from_str(source)
        .map_err(|error| IppInputError::new(format!("IPP JSON is invalid: {error}")))?;
    Ok(validate_ipp_value(&declaration))
}

pub fn validate_ipp_value(declaration: &Value) -> ConstructionReport {
    let generated_at_unix_ms = match now_unix_ms() {
        Ok(timestamp) => timestamp,
        Err(error) => {
            return rejected_report(
                String::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![error],
                0,
            );
        }
    };
    let encoded_length = match serde_json::to_vec(declaration) {
        Ok(encoded) => encoded.len(),
        Err(error) => {
            return rejected_report(
                String::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![format!("IPP JSON could not be encoded: {error}")],
                generated_at_unix_ms,
            );
        }
    };
    if encoded_length > MAX_IPP_BYTES {
        return rejected_report(
            root_string(declaration, "node_id"),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![format!(
                "IPP declaration exceeds the {MAX_IPP_BYTES}-byte limit"
            )],
            generated_at_unix_ms,
        );
    }

    let mut errors = Vec::new();
    let validator = match ipp_validator() {
        Ok(validator) => validator,
        Err(error) => {
            return rejected_report(
                root_string(declaration, "node_id"),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![error],
                generated_at_unix_ms,
            );
        }
    };
    if !validator.is_valid(declaration) {
        errors.push("IPP declaration does not satisfy the IPP v0.3.0 core JSON Schema.".to_owned());
    }

    let mut channels = Vec::new();
    let mut channel_ports = HashMap::new();
    if errors.is_empty() {
        collect_channels(declaration, &mut channels, &mut channel_ports, &mut errors);
    }
    if errors.is_empty() {
        validate_supplement_references(declaration, &channel_ports, &mut errors);
    }
    let mut flow_modes = BTreeMap::from([
        ("blocking".to_owned(), 0),
        ("non_blocking".to_owned(), 0),
        ("callback".to_owned(), 0),
        ("request_scoped".to_owned(), 0),
    ]);
    let mut internal_edges = Vec::new();
    if errors.is_empty() {
        collect_edges(
            declaration,
            &channel_ports,
            &mut flow_modes,
            &mut internal_edges,
            &mut errors,
        );
    }
    let node_id = root_string(declaration, "node_id");
    let obligations = build_obligations(declaration, &errors);
    let status = if errors.is_empty() {
        ConstructionStatus::Conditional
    } else {
        ConstructionStatus::Rejected
    };
    finish_report(ConstructionReport {
        schema_version: CONSTRUCTION_REPORT_SCHEMA.to_owned(),
        tool: TOOL_ID.to_owned(),
        ipp_version: IPP_VERSION.to_owned(),
        generated_at_unix_ms,
        status,
        activated: false,
        node_id,
        channel_count: channels.len(),
        internal_edge_count: internal_edges.len(),
        external_bindings_installed: 0,
        flow_modes,
        channels,
        internal_edges,
        obligations,
        errors,
        digest_sha256: None,
    })
    .unwrap_or_else(|error| {
        rejected_report(
            String::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![error],
            generated_at_unix_ms,
        )
    })
}

fn ipp_validator() -> Result<Validator, String> {
    let schema: Value = serde_json::from_str(IPP_CORE_SCHEMA)
        .map_err(|error| format!("bundled IPP schema JSON is invalid: {error}"))?;
    jsonschema::validator_for(&schema)
        .map_err(|error| format!("bundled IPP schema could not compile: {error}"))
}

#[derive(Clone)]
struct PortContract {
    logical_type: String,
    schema: Value,
}

struct ChannelContract {
    input: PortContract,
    output: PortContract,
}

fn collect_channels(
    declaration: &Value,
    summaries: &mut Vec<IppChannelSummary>,
    contracts: &mut HashMap<String, ChannelContract>,
    errors: &mut Vec<String>,
) {
    let Some(channels) = declaration.get("channels").and_then(Value::as_array) else {
        return;
    };
    let mut ids = HashSet::new();
    for (index, channel) in channels.iter().enumerate() {
        let channel_id = root_string(channel, "channel_id");
        if !ids.insert(channel_id.clone()) {
            errors.push(format!("duplicate channel_id: {channel_id}"));
            continue;
        }
        let object = &channel["ipp_object"];
        let input = read_port(&object["input"]);
        let output = read_port(&object["output"]);
        let activation = object
            .get("activation")
            .and_then(|activation| activation.get("mode"))
            .and_then(Value::as_str)
            .unwrap_or("input")
            .to_owned();
        if let (Some(input), Some(output)) = (input, output) {
            contracts.insert(
                channel_id.clone(),
                ChannelContract {
                    input: input.clone(),
                    output: output.clone(),
                },
            );
            summaries.push(IppChannelSummary {
                channel_id,
                input_logical_type: input.logical_type,
                output_logical_type: output.logical_type,
                activation,
            });
        } else {
            errors.push(format!("channels[{index}] is missing a port contract"));
        }
    }
}

fn read_port(port: &Value) -> Option<PortContract> {
    Some(PortContract {
        logical_type: port.get("logical_type")?.as_str()?.to_owned(),
        schema: port.get("template")?.get("schema")?.clone(),
    })
}

fn validate_supplement_references(
    declaration: &Value,
    channels: &HashMap<String, ChannelContract>,
    errors: &mut Vec<String>,
) {
    let Some(supplements) = declaration
        .get("system_engineering")
        .and_then(|engineering| engineering.get("supplements"))
        .and_then(Value::as_array)
    else {
        return;
    };
    let mut selections = HashSet::new();
    for (index, supplement) in supplements.iter().enumerate() {
        let supplement_id = root_string(supplement, "supplement_id");
        let version = root_string(supplement, "version");
        let Some(channel_ids) = supplement.get("channel_ids").and_then(Value::as_array) else {
            continue;
        };
        for channel_id in channel_ids.iter().filter_map(Value::as_str) {
            if !channels.contains_key(channel_id) {
                errors.push(format!(
                    "system_engineering.supplements[{index}] references undeclared channel {channel_id}"
                ));
            }
            if !selections.insert((
                supplement_id.clone(),
                version.clone(),
                channel_id.to_owned(),
            )) {
                errors.push(format!(
                    "duplicate supplement selection {supplement_id}@{version} for channel {channel_id}"
                ));
            }
        }
    }
}

fn collect_edges(
    declaration: &Value,
    channels: &HashMap<String, ChannelContract>,
    flow_modes: &mut BTreeMap<String, usize>,
    summaries: &mut Vec<InternalEdgeSummary>,
    errors: &mut Vec<String>,
) {
    let Some(edges) = declaration
        .get("internal_topology")
        .and_then(|topology| topology.get("edges"))
        .and_then(Value::as_array)
    else {
        return;
    };
    let mut edge_ids = HashSet::new();
    for (index, edge) in edges.iter().enumerate() {
        let edge_id = root_string(edge, "edge_id");
        if !edge_ids.insert(edge_id.clone()) {
            errors.push(format!("duplicate internal edge_id: {edge_id}"));
            continue;
        }
        let Some(from) = read_endpoint(edge.get("from")) else {
            errors.push(format!("internal_topology.edges[{index}].from is invalid"));
            continue;
        };
        let Some(to) = read_endpoint(edge.get("to")) else {
            errors.push(format!("internal_topology.edges[{index}].to is invalid"));
            continue;
        };
        if from.channel_id == to.channel_id {
            errors.push(format!(
                "internal edge {edge_id} must connect different channels"
            ));
            continue;
        }
        let Some(source) = channels.get(&from.channel_id) else {
            errors.push(format!(
                "internal edge {edge_id} references undeclared source channel {}",
                from.channel_id
            ));
            continue;
        };
        let Some(target) = channels.get(&to.channel_id) else {
            errors.push(format!(
                "internal edge {edge_id} references undeclared target channel {}",
                to.channel_id
            ));
            continue;
        };
        if source.output.logical_type != target.input.logical_type {
            errors.push(format!(
                "internal edge {edge_id} logical types are incompatible; no validated converter is installed"
            ));
            continue;
        }
        let schemas_match = source.output.schema == target.input.schema;
        if !schemas_match {
            errors.push(format!(
                "internal edge {edge_id} payload schema acceptance is unproven; a validated boundary conversion is required"
            ));
            continue;
        }

        let mode = root_string(edge, "mode");
        if let Some(count) = flow_modes.get_mut(&mode) {
            *count += 1;
        }
        let return_to = edge
            .get("return_to")
            .and_then(|value| read_endpoint(Some(value)));
        if mode == "callback" {
            match return_to.as_ref() {
                Some(return_to) if return_to.channel_id == from.channel_id => {
                    if target.output.logical_type != source.input.logical_type {
                        errors.push(format!(
                            "callback edge {edge_id} output is incompatible with its source input"
                        ));
                        continue;
                    }
                    if target.output.schema != source.input.schema {
                        errors.push(format!(
                            "callback edge {edge_id} return schema acceptance is unproven"
                        ));
                        continue;
                    }
                }
                _ => {
                    errors.push(format!(
                        "callback edge {edge_id} return_to must be the source channel's input"
                    ));
                    continue;
                }
            }
        }
        summaries.push(InternalEdgeSummary {
            edge_id,
            from,
            to,
            mode,
            timeout_ms: edge.get("timeout_ms").and_then(Value::as_u64),
            return_to,
        });
    }
}

fn read_endpoint(value: Option<&Value>) -> Option<EndpointSummary> {
    let value = value?;
    Some(EndpointSummary {
        channel_id: value.get("channel_id")?.as_str()?.to_owned(),
        port: value.get("port")?.as_str()?.to_owned(),
    })
}

fn build_obligations(declaration: &Value, errors: &[String]) -> Vec<ConstructionObligation> {
    let declaration_status = if errors.is_empty() {
        ObligationStatus::Satisfied
    } else {
        ObligationStatus::Conflicting
    };
    let declaration_evidence = if errors.is_empty() {
        "Core schema and construction-time endpoint checks passed.".to_owned()
    } else {
        format!("Declaration rejected: {}", errors.join(" "))
    };
    let profiles_selected = declaration
        .get("system_engineering")
        .and_then(|engineering| engineering.get("supplements"))
        .and_then(Value::as_array)
        .is_some_and(|supplements| !supplements.is_empty());
    vec![
        ConstructionObligation {
            obligation_id: "ipp-core-declaration".to_owned(),
            owner: "Constructor".to_owned(),
            status: declaration_status,
            requirement: "Validate the IPP v0.3.0 schema and semantic topology rules.".to_owned(),
            evidence: declaration_evidence,
        },
        ConstructionObligation {
            obligation_id: "object-binding".to_owned(),
            owner: "Constructor".to_owned(),
            status: ObligationStatus::Conditional,
            requirement: "Bind and test each Object handler and its private state.".to_owned(),
            evidence: "IPP process descriptions do not identify executable handlers; none were bound by this offline constructor.".to_owned(),
        },
        ConstructionObligation {
            obligation_id: "executor-services".to_owned(),
            owner: "Executor".to_owned(),
            status: ObligationStatus::Conditional,
            requirement: "Bind schema enforcement, integrity, policy, routing, error handling, and supervision services.".to_owned(),
            evidence: "The declaration was checked, but no runtime Executor or deployment service was installed.".to_owned(),
        },
        ConstructionObligation {
            obligation_id: "external-topology".to_owned(),
            owner: "Constructor".to_owned(),
            status: ObligationStatus::Satisfied,
            requirement: "Resolve compatible external partners or leave external edges open; zero minima are valid.".to_owned(),
            evidence: "No live graph context was supplied; the report installs zero external bindings and leaves ports open.".to_owned(),
        },
        ConstructionObligation {
            obligation_id: "internal-topology".to_owned(),
            owner: "Constructor".to_owned(),
            status: declaration_status,
            requirement: "Validate R1-R8 and install both endpoint inventories coherently.".to_owned(),
            evidence: if errors.is_empty() {
                "Declared internal edges passed endpoint, mode, timeout, and contract checks; this report does not install runtime routes.".to_owned()
            } else {
                "At least one declaration or internal-edge check failed; no route may be installed.".to_owned()
            },
        },
        ConstructionObligation {
            obligation_id: "audit-durability".to_owned(),
            owner: "Deployment".to_owned(),
            status: ObligationStatus::Conditional,
            requirement: "Provide protected durable audit storage, anchors, and reconciliation policy for full audit.".to_owned(),
            evidence: "The companion event bus is bounded and in-memory; it is not durable full-audit storage.".to_owned(),
        },
        ConstructionObligation {
            obligation_id: "engineering-profiles".to_owned(),
            owner: "Constructor".to_owned(),
            status: if profiles_selected {
                ObligationStatus::Conditional
            } else {
                ObligationStatus::Satisfied
            },
            requirement: "Load and verify every selected engineering supplement, including its identity and digest.".to_owned(),
            evidence: if profiles_selected {
                "Supplement references are present, but this offline validation does not load or pin their content.".to_owned()
            } else {
                "No engineering supplements were selected.".to_owned()
            },
        },
        ConstructionObligation {
            obligation_id: "activation-gate".to_owned(),
            owner: "Constructor".to_owned(),
            status: ObligationStatus::Conditional,
            requirement: "Do not activate until all mandatory runtime obligations are discharged.".to_owned(),
            evidence: "Activation is withheld; the report is a construction candidate, not an active node.".to_owned(),
        },
    ]
}

fn rejected_report(
    node_id: String,
    channels: Vec<IppChannelSummary>,
    internal_edges: Vec<InternalEdgeSummary>,
    obligations: Vec<ConstructionObligation>,
    errors: Vec<String>,
    generated_at_unix_ms: u64,
) -> ConstructionReport {
    let mut flow_modes = BTreeMap::new();
    for mode in ["blocking", "non_blocking", "callback", "request_scoped"] {
        flow_modes.insert(mode.to_owned(), 0);
    }
    let status = ConstructionStatus::Rejected;
    let obligations = if obligations.is_empty() {
        vec![ConstructionObligation {
            obligation_id: "ipp-core-declaration".to_owned(),
            owner: "Constructor".to_owned(),
            status: ObligationStatus::Conflicting,
            requirement: "Validate the IPP v0.3.0 schema and semantic topology rules.".to_owned(),
            evidence: format!("Declaration rejected: {}", errors.join(" ")),
        }]
    } else {
        obligations
    };
    finish_report(ConstructionReport {
        schema_version: CONSTRUCTION_REPORT_SCHEMA.to_owned(),
        tool: TOOL_ID.to_owned(),
        ipp_version: IPP_VERSION.to_owned(),
        generated_at_unix_ms,
        status,
        activated: false,
        node_id,
        channel_count: channels.len(),
        internal_edge_count: internal_edges.len(),
        external_bindings_installed: 0,
        flow_modes,
        channels,
        internal_edges,
        obligations,
        errors,
        digest_sha256: None,
    })
    .unwrap_or_else(|error| {
        let mut fallback = ConstructionReport {
            schema_version: CONSTRUCTION_REPORT_SCHEMA.to_owned(),
            tool: TOOL_ID.to_owned(),
            ipp_version: IPP_VERSION.to_owned(),
            generated_at_unix_ms,
            status: ConstructionStatus::Rejected,
            activated: false,
            node_id: String::new(),
            channel_count: 0,
            internal_edge_count: 0,
            external_bindings_installed: 0,
            flow_modes: BTreeMap::new(),
            channels: Vec::new(),
            internal_edges: Vec::new(),
            obligations: Vec::new(),
            errors: vec![error],
            digest_sha256: None,
        };
        if let Ok(encoded) = serde_json::to_vec(&fallback) {
            fallback.digest_sha256 = Some(format!("{:x}", Sha256::digest(encoded)));
        }
        fallback
    })
}

fn finish_report(mut report: ConstructionReport) -> Result<ConstructionReport, String> {
    let encoded = serde_json::to_vec(&report)
        .map_err(|error| format!("construction report could not be encoded: {error}"))?;
    report.digest_sha256 = Some(format!("{:x}", Sha256::digest(encoded)));
    Ok(report)
}

fn root_string(value: &Value, field: &str) -> String {
    value
        .get(field)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn now_unix_ms() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "system clock is before the Unix epoch".to_owned())?
        .as_millis()
        .try_into()
        .map_err(|_| "system time exceeds the report timestamp range".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn port(logical_type: &str, schema: Value) -> Value {
        json!({
            "logical_type": logical_type,
            "description": "test port",
            "core_flow": {"payload": {}, "metadata": {}, "control_status": {}},
            "accommodation": {"routing": {}, "policies_qos": {}},
            "template": {"schema": schema}
        })
    }

    fn channel(id: &str, input_type: &str, output_type: &str) -> Value {
        json!({
            "channel_id": id,
            "ipp_object": {
                "input": port(input_type, json!({"type": "object"})),
                "process": {"description": "test handler"},
                "output": port(output_type, json!({"type": "object"}))
            },
            "ipp_executor": {
                "integrity": {
                    "checksum_algorithm": "sha256",
                    "signature_required": false,
                    "verification_endpoint": null,
                    "payload_validation_schema": null
                },
                "policy": {
                    "max_cost_per_call_usd": 0,
                    "max_latency_ms": 1000,
                    "rate_limit_rps": 0,
                    "security_clearance": "local",
                    "retry_policy": {"max_retries": 0, "backoff_strategy": "constant"}
                },
                "provenance": {
                    "audit_level": "full",
                    "log_endpoint": "local://audit/test",
                    "chain_of_custody": true
                },
                "error_handling": {
                    "fallback_nodes": [],
                    "circuit_breaker": {"failure_threshold": 3, "recovery_timeout_ms": 1000},
                    "escalation_policy": {"max_escalation_depth": 1, "escalation_delay_ms": 0}
                },
                "edge_capabilities": {
                    "upstream_compatible": [],
                    "downstream_compatible": [],
                    "routing_modes": ["unicast"],
                    "constraint_envelope": {
                        "max_parallel_edges": 4,
                        "acknowledgment": "optional",
                        "backpressure_modes": ["buffer"],
                        "resolution_policy": "open"
                    }
                }
            }
        })
    }

    fn declaration(edges: Value) -> Value {
        json!({
            "$schema": IPP_SCHEMA_URI,
            "ipp_version": IPP_VERSION,
            "node_id": "test-multi-agent",
            "channels": [
                channel("source", "task", "message"),
                channel("target", "message", "result")
            ],
            "internal_topology": {"edges": edges}
        })
    }

    #[test]
    fn validates_v030_schema_and_reports_unactivated_conditional_construction() {
        let value = declaration(json!([{
            "edge_id": "source-to-target",
            "from": {"channel_id": "source", "port": "output"},
            "to": {"channel_id": "target", "port": "input"},
            "mode": "request_scoped",
            "timeout_ms": 30000
        }]));
        let report = validate_ipp_value(&value);
        assert_eq!(report.status, ConstructionStatus::Conditional);
        assert!(!report.activated);
        assert_eq!(report.channel_count, 2);
        assert_eq!(report.internal_edge_count, 1);
        assert_eq!(report.flow_modes["request_scoped"], 1);
        assert!(
            report
                .digest_sha256
                .as_ref()
                .is_some_and(|digest| digest.len() == 64)
        );
    }

    #[test]
    fn rejects_nonzero_edge_minima_and_unrecognized_core_fields() {
        let mut positive_minimum = declaration(json!([]));
        positive_minimum["channels"][0]["ipp_executor"]["edge_capabilities"]["upstream_compatible"] = json!([{
            "node_class": "source",
            "output_logical_type": "message",
            "compatibility": "exact",
            "edge_count_range": {"min": 1, "max": 2}
        }]);
        assert_eq!(
            validate_ipp_value(&positive_minimum).status,
            ConstructionStatus::Rejected
        );

        let mut unknown_field = declaration(json!([]));
        unknown_field["unrecognized"] = json!(true);
        assert_eq!(
            validate_ipp_value(&unknown_field).status,
            ConstructionStatus::Rejected
        );
    }

    #[test]
    fn rejects_bad_internal_references_and_unproven_contract_compatibility() {
        let bad_reference = declaration(json!([{
            "edge_id": "bad",
            "from": {"channel_id": "missing", "port": "output"},
            "to": {"channel_id": "target", "port": "input"},
            "mode": "blocking"
        }]));
        assert!(
            validate_ipp_value(&bad_reference)
                .errors
                .iter()
                .any(|error| error.contains("undeclared source channel"))
        );

        let mut incompatible = declaration(json!([{
            "edge_id": "bad-type",
            "from": {"channel_id": "source", "port": "output"},
            "to": {"channel_id": "target", "port": "input"},
            "mode": "blocking"
        }]));
        incompatible["channels"][1]["ipp_object"]["input"]["logical_type"] = json!("different");
        assert!(
            validate_ipp_value(&incompatible)
                .errors
                .iter()
                .any(|error| error.contains("logical types are incompatible"))
        );
    }

    #[test]
    fn requires_callback_to_return_to_its_source_input() {
        let value = declaration(json!([{
            "edge_id": "callback",
            "from": {"channel_id": "source", "port": "output"},
            "to": {"channel_id": "target", "port": "input"},
            "mode": "callback",
            "return_to": {"channel_id": "target", "port": "input"}
        }]));
        assert!(
            validate_ipp_value(&value)
                .errors
                .iter()
                .any(|error| error.contains("source channel's input"))
        );
    }

    #[test]
    fn rejects_supplements_that_reference_undeclared_channels() {
        let mut value = declaration(json!([]));
        value["system_engineering"] = json!({
            "supplements": [{
                "supplement_id": "ipp.supplement.agentic",
                "version": "0.01",
                "path": "profiles/agentic.md",
                "channel_ids": ["missing"]
            }]
        });
        assert!(
            validate_ipp_value(&value)
                .errors
                .iter()
                .any(|error| error.contains("references undeclared channel"))
        );
    }

    #[test]
    fn malformed_json_is_reported_by_the_document_entry_point() {
        assert!(
            validate_ipp_document("{")
                .expect_err("malformed JSON should fail")
                .to_string()
                .contains("IPP JSON is invalid")
        );
    }
}
