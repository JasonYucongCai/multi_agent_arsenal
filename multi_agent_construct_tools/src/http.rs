use crate::service::{MAX_POLL_LIMIT, MultiAgentService, StartRequest};
use crate::social::{AppError, SettingsUpdate, TaskUpdate};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::error::Error;
use std::io::Read;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use tiny_http::{Header, Method, Request, Response, Server, StatusCode};

const MAX_REQUEST_BODY_BYTES: usize = 1024 * 1024;
const INDEX_HTML: &str = include_str!("../../multi_agent_construct_representations/index.html");
const APP_JS: &str = include_str!("../../multi_agent_construct_representations/app.js");
const STYLES_CSS: &str = include_str!("../../multi_agent_construct_representations/styles.css");

pub fn serve(
    address: SocketAddr,
    data_dir: impl AsRef<Path>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if !address.ip().is_loopback() {
        return Err("the IWS portal server may bind only to a loopback address".into());
    }
    let server = Server::http(address.to_string())?;
    let service = Arc::new(MultiAgentService::open(data_dir)?);
    eprintln!(
        "IWS Multi-Agent Construct listening at http://{address} (local-only); data: {}",
        service.data_dir().display()
    );
    loop {
        let request = server.recv()?;
        handle_request(request, &service, &address.to_string());
    }
}

fn handle_request(mut request: Request, service: &MultiAgentService, expected_host: &str) {
    let method = request.method().clone();
    let (path, query) = match parse_url(request.url()) {
        Ok(parts) => parts,
        Err(error) => {
            respond_json(
                request,
                400,
                json!({"error": {"code": "bad_request", "message": error}}),
            );
            return;
        }
    };

    if !request_host_matches(&request, expected_host) {
        respond_json(
            request,
            421,
            json!({"error": {"code": "invalid_host", "message": "Host header does not match the loopback listener."}}),
        );
        return;
    }
    if is_mutating(&method) && !request_origin_matches(&request, expected_host) {
        respond_json(
            request,
            403,
            json!({"error": {"code": "cross_origin_blocked", "message": "Cross-origin changes are not allowed."}}),
        );
        return;
    }

    if !path.starts_with("/api/") && path != "/api" {
        if method != Method::Get {
            respond_json(
                request,
                405,
                json!({"error": {"code": "method_not_allowed", "message": "Static assets support GET only."}}),
            );
            return;
        }
        respond_asset(request, &path);
        return;
    }

    let body = if matches!(method, Method::Post | Method::Put | Method::Patch) {
        match read_json_body(&mut request) {
            Ok(body) => body,
            Err(error) => {
                respond_json(request, error.status, app_error_json(error));
                return;
            }
        }
    } else {
        Value::Null
    };
    match route_api(&method, &path, &query, body, service) {
        Ok((status, value)) => respond_json(request, status, value),
        Err(error) => respond_json(request, error.status, app_error_json(error)),
    }
}

fn route_api(
    method: &Method,
    path: &str,
    query: &HashMap<String, String>,
    body: Value,
    service: &MultiAgentService,
) -> Result<(u16, Value), AppError> {
    let segments = decode_path_segments(path)?;
    if segments.first().map(String::as_str) != Some("api") {
        return Err(AppError::not_found("API route was not found"));
    }
    let route = segments
        .iter()
        .skip(1)
        .map(String::as_str)
        .collect::<Vec<_>>();

    match (method, route.as_slice()) {
        (Method::Get, ["health"]) => Ok((200, service.health())),
        (Method::Get, ["capabilities"]) => Ok((
            200,
            json!({
                "schema_version": "iws.multi_agent_construct.api.v1",
                "ipp_version": "0.3.0",
                "agentic_backend": "none",
                "max_agents": 20,
                "features": [
                    "saved_dag_teams",
                    "explicit_team_activation",
                    "goals_and_tasks",
                    "direct_chat",
                    "agents_broadcast",
                    "global_chat_board",
                    "agent_inboxes",
                    "agent_memory",
                    "topology_configuration",
                    "workflow_triggers",
                    "live_event_polling",
                    "recursive_generation_status",
                    "local_recursive_rust_scaffold",
                    "recursive_generation_audit",
                    "recursive_scaffold_verification",
                    "recursive_scaffold_diff"
                ],
                "recursive_scaffold_available": true,
                "recursive_agent_runtime_available": false,
                "network_scope": "loopback-only"
            }),
        )),
        (Method::Get, ["recursive", "status"]) => Ok((200, service.recursive_generation_status()?)),
        (Method::Get, ["recursive", "chain"]) => Ok((200, service.recursive_chain()?)),
        (Method::Get, ["recursive", "audit"]) => Ok((200, service.recursive_generation_audit()?)),
        (Method::Post, ["recursive", "verify"]) => {
            let agent_id = required_string(&body, "agent_id")?;
            Ok((200, service.verify_recursive_scaffold(agent_id)?))
        }
        (Method::Post, ["recursive", "diff"]) => {
            let agent_a = required_string(&body, "agent_a")?;
            let agent_b = required_string(&body, "agent_b")?;
            Ok((200, service.diff_recursive_scaffolds(agent_a, agent_b)?))
        }
        (Method::Post, ["recursive", "generate"]) => {
            let parent_agent_id = required_string(&body, "parent_agent_id")?;
            let task = required_string(&body, "task")?;
            Ok((
                201,
                service.request_recursive_generation(parent_agent_id, task)?,
            ))
        }
        (Method::Post, ["recursive", "instruct"]) => {
            let agent_id = required_string(&body, "agent_id")?;
            let task = required_string(&body, "task")?;
            Ok((202, service.request_recursive_instruction(agent_id, task)?))
        }
        (Method::Post, ["recursive", "instruct-offline"]) => {
            let agent_id = required_string(&body, "agent_id")?;
            let task = required_string(&body, "task")?;
            Ok((202, service.request_recursive_instruction(agent_id, task)?))
        }
        (Method::Get, ["agents"]) => Ok((200, json!({"agents": service.list_agents()?}))),
        (Method::Get, ["teams"]) => Ok((200, json!({"teams": service.list_teams()?}))),
        (Method::Post, ["teams"]) => Ok((201, json!({"team": service.save_team(&body)?}))),
        (Method::Post, ["teams", "validate"]) => {
            Ok((200, json!({"report": service.validate_team(&body)?})))
        }
        (Method::Get, ["teams", "active"]) => {
            Ok((200, json!({"active_team": service.active_team()?})))
        }
        (Method::Put | Method::Post, ["teams", "active"]) => {
            let team_id = optional_string(&body, "team_id")?;
            let agent_ids = optional_string_array(&body, "agent_ids")?;
            let active = service.activate_team(team_id, agent_ids)?;
            Ok((200, json!({"active_team": active})))
        }
        (Method::Delete, ["teams", team_id]) => {
            service.delete_team(team_id)?;
            Ok((200, json!({"ok": true, "team_id": team_id})))
        }
        (Method::Get, ["topology"]) => Ok((200, service.topology()?)),
        (Method::Put | Method::Post, ["topology"]) => {
            let agent_ids = required_string_array(&body, "agent_ids")?;
            Ok((200, service.set_topology(agent_ids)?))
        }
        (Method::Get, ["goals"]) => Ok((200, json!({"goals": service.goals()?}))),
        (Method::Post, ["goals"]) => {
            let title = required_string(&body, "title")?;
            let description = optional_string(&body, "description")?.unwrap_or_default();
            Ok((
                201,
                json!({"goal": service.create_goal(title, description)?}),
            ))
        }
        (Method::Get, ["goals", goal_id]) => Ok((200, json!({"goal": service.goal(goal_id)?}))),
        (Method::Delete, ["goals", goal_id]) => {
            service.delete_goal(goal_id)?;
            Ok((200, json!({"ok": true, "goal_id": goal_id})))
        }
        (Method::Post, ["goals", goal_id, "archive"]) => {
            Ok((200, json!({"goal": service.archive_goal(goal_id)?})))
        }
        (Method::Get, ["goals", goal_id, "history"]) => Ok((
            200,
            json!({"goal_id": goal_id, "history": service.goal_history(goal_id)?}),
        )),
        (Method::Post, ["goals", goal_id, "tasks"]) => {
            let title = required_string(&body, "title")?;
            let description = optional_string(&body, "description")?.unwrap_or_default();
            let assignee = required_string(&body, "assignee_agent_id")?;
            let depends_on = optional_string_array(&body, "depends_on")?.unwrap_or_default();
            Ok((
                201,
                json!({
                    "task": service.create_task(goal_id, title, description, assignee, depends_on)?
                }),
            ))
        }
        (Method::Patch | Method::Put, ["goals", goal_id, "tasks", task_id]) => {
            let mut update_value = body;
            let Some(object) = update_value.as_object_mut() else {
                return Err(AppError::bad_request("task update must be a JSON object"));
            };
            object
                .entry("author_agent_id".to_owned())
                .or_insert_with(|| Value::String("user".to_owned()));
            let update: TaskUpdate = serde_json::from_value(update_value)
                .map_err(|error| AppError::bad_request(format!("invalid task update: {error}")))?;
            Ok((
                200,
                json!({"task": service.update_task(goal_id, task_id, update)?}),
            ))
        }
        (Method::Post, ["goals", goal_id, "tasks", task_id, "dispatch"]) => {
            Ok((202, service.dispatch_task(goal_id, task_id)?))
        }
        (Method::Post, ["agents", agent_id, "instruct"]) => {
            let instruction = required_string(&body, "instruction")?;
            let goal_id = optional_string(&body, "goal_id")?;
            Ok((202, service.instruct(agent_id, instruction, goal_id)?))
        }
        (Method::Get, ["agents", agent_id, "memory"]) => {
            let goal_id = query.get("goal_id").map(String::as_str);
            Ok((
                200,
                json!({
                    "agent_id": agent_id,
                    "entries": service.agent_memory(agent_id, goal_id)?
                }),
            ))
        }
        (Method::Get, ["agents", agent_id, "inbox"]) => {
            let after = optional_u64(query, "after")?;
            let limit = optional_usize(query, "limit", 100)?;
            Ok((
                200,
                service.inbox(agent_id, after, limit.min(MAX_POLL_LIMIT))?,
            ))
        }
        (Method::Post, ["agents", agent_id, "inbox", "read"]) => {
            let through = required_u64(&body, "through_message_id")?;
            Ok((
                200,
                json!({
                    "agent_id": agent_id,
                    "last_read_message_id": service.mark_inbox_read(agent_id, through)?
                }),
            ))
        }
        (Method::Get, ["chat"]) => {
            let limit = optional_usize(query, "limit", 100)?.min(MAX_POLL_LIMIT);
            let messages = if let Some(after) = optional_u64(query, "after")? {
                service.chat_after(after, limit)?
            } else {
                service.chat_recent(limit)?
            };
            Ok((
                200,
                json!({
                    "messages": messages,
                    "last_message_id": messages
                        .last()
                        .map_or(0, |message| message.message_id)
                }),
            ))
        }
        (Method::Post, ["chat"]) => {
            let destination = optional_string(&body, "to_agent_id")?.unwrap_or("chat_board");
            let text = required_string(&body, "text")?;
            let goal_id = optional_string(&body, "goal_id")?;
            let tags = optional_string_array(&body, "tags")?.unwrap_or_default();
            Ok((
                201,
                json!({
                    "message": service.post_chat(destination, text.to_owned(), goal_id.map(str::to_owned), tags)?
                }),
            ))
        }
        (Method::Delete, ["chat"]) => {
            let scope = query.get("scope").map_or("all", String::as_str);
            Ok((200, json!({"cleared": service.clear_chat(scope)?})))
        }
        (Method::Get, ["settings"]) => Ok((200, json!({"settings": service.settings()?}))),
        (Method::Patch | Method::Put, ["settings"]) => {
            let update: SettingsUpdate = serde_json::from_value(body).map_err(|error| {
                AppError::bad_request(format!("invalid settings update: {error}"))
            })?;
            Ok((200, json!({"settings": service.update_settings(update)?})))
        }
        (Method::Post, ["swarm", "start"]) => {
            let request: StartRequest = serde_json::from_value(body).map_err(|error| {
                AppError::bad_request(format!("invalid start request: {error}"))
            })?;
            Ok((202, json!({"run": service.start_swarm(request)?})))
        }
        (Method::Post, ["swarm", "stop"]) => Ok((200, service.stop_swarm()?)),
        (Method::Get, ["swarm", "status"]) => Ok((200, json!({"status": service.swarm_status()?}))),
        (Method::Get, ["swarm", "runs"]) => Ok((200, service.runs()?)),
        (Method::Get, ["events"]) => {
            let cursor = optional_u64(query, "after")?.unwrap_or_default();
            let limit = optional_usize(query, "limit", 100)?.min(MAX_POLL_LIMIT);
            Ok((200, service.events_after(cursor, limit)?))
        }
        _ => Err(AppError::not_found("API route was not found")),
    }
}

fn read_json_body(request: &mut Request) -> Result<Value, AppError> {
    let mut bytes = Vec::new();
    request
        .as_reader()
        .take((MAX_REQUEST_BODY_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|error| {
            AppError::bad_request(format!("request body could not be read: {error}"))
        })?;
    if bytes.len() > MAX_REQUEST_BODY_BYTES {
        return Err(AppError::capacity(format!(
            "request body exceeds {MAX_REQUEST_BODY_BYTES} bytes"
        )));
    }
    serde_json::from_slice(&bytes)
        .map_err(|error| AppError::bad_request(format!("request body must be valid JSON: {error}")))
}

fn parse_url(url: &str) -> Result<(String, HashMap<String, String>), String> {
    let (path, raw_query) = url.split_once('?').unwrap_or((url, ""));
    let mut query = HashMap::new();
    for pair in raw_query.split('&').filter(|pair| !pair.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        query.insert(decode_component(key)?, decode_component(value)?);
    }
    Ok((path.to_owned(), query))
}

fn decode_path_segments(path: &str) -> Result<Vec<String>, AppError> {
    path.split('/')
        .filter(|segment| !segment.is_empty())
        .map(|segment| decode_component(segment).map_err(AppError::bad_request))
        .collect()
}

fn decode_component(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' => {
                if index + 2 >= bytes.len() {
                    return Err("URL contains an incomplete percent escape".to_owned());
                }
                let high = hex_value(bytes[index + 1])
                    .ok_or_else(|| "URL contains an invalid percent escape".to_owned())?;
                let low = hex_value(bytes[index + 2])
                    .ok_or_else(|| "URL contains an invalid percent escape".to_owned())?;
                decoded.push((high << 4) | low);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| "URL is not valid UTF-8".to_owned())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn required_string<'a>(value: &'a Value, field: &str) -> Result<&'a str, AppError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| AppError::bad_request(format!("{field} must be a string")))
}

fn optional_string<'a>(value: &'a Value, field: &str) -> Result<Option<&'a str>, AppError> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(AppError::bad_request(format!("{field} must be a string"))),
    }
}

fn optional_string_array(value: &Value, field: &str) -> Result<Option<Vec<String>>, AppError> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| AppError::bad_request(format!("{field} must contain strings")))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        Some(_) => Err(AppError::bad_request(format!("{field} must be an array"))),
    }
}

fn required_string_array(value: &Value, field: &str) -> Result<Vec<String>, AppError> {
    optional_string_array(value, field)?
        .ok_or_else(|| AppError::bad_request(format!("{field} is required")))
}

fn required_u64(value: &Value, field: &str) -> Result<u64, AppError> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| AppError::bad_request(format!("{field} must be an unsigned integer")))
}

fn optional_u64(query: &HashMap<String, String>, key: &str) -> Result<Option<u64>, AppError> {
    query
        .get(key)
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| AppError::bad_request(format!("{key} must be an unsigned integer")))
        })
        .transpose()
}

fn optional_usize(
    query: &HashMap<String, String>,
    key: &str,
    default: usize,
) -> Result<usize, AppError> {
    query
        .get(key)
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|_| AppError::bad_request(format!("{key} must be a positive integer")))
        })
        .transpose()
        .map(|value| value.unwrap_or(default))
}

fn is_mutating(method: &Method) -> bool {
    matches!(
        method,
        Method::Post | Method::Put | Method::Patch | Method::Delete
    )
}

fn request_host_matches(request: &Request, expected_host: &str) -> bool {
    let host = request
        .headers()
        .iter()
        .find(|header| header.field.equiv("Host"))
        .map(|header| header.value.as_str());
    host_matches(host, expected_host)
}

fn request_origin_matches(request: &Request, expected_host: &str) -> bool {
    let origin = request
        .headers()
        .iter()
        .find(|header| header.field.equiv("Origin"))
        .map(|header| header.value.as_str());
    origin_matches(origin, expected_host)
}

fn host_matches(host: Option<&str>, expected_host: &str) -> bool {
    host.is_some_and(|host| host.eq_ignore_ascii_case(expected_host))
}

fn origin_matches(origin: Option<&str>, expected_host: &str) -> bool {
    origin.is_none_or(|origin| {
        let expected = format!("http://{expected_host}");
        origin.trim_end_matches('/').eq_ignore_ascii_case(&expected)
    })
}

fn respond_asset(request: Request, path: &str) {
    let (content_type, body) = match path {
        "/" | "/index.html" => ("text/html; charset=utf-8", INDEX_HTML.as_bytes()),
        "/app.js" => ("text/javascript; charset=utf-8", APP_JS.as_bytes()),
        "/styles.css" => ("text/css; charset=utf-8", STYLES_CSS.as_bytes()),
        _ => {
            respond_json(
                request,
                404,
                json!({"error": {"code": "not_found", "message": "Asset was not found."}}),
            );
            return;
        }
    };
    let response = Response::from_data(body.to_vec())
        .with_status_code(StatusCode(200))
        .with_header(header("Content-Type", content_type))
        .with_header(header("Cache-Control", "no-store"))
        .with_header(header("X-Content-Type-Options", "nosniff"))
        .with_header(header("Referrer-Policy", "no-referrer"))
        .with_header(header(
            "Content-Security-Policy",
            "default-src 'self'; connect-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        ));
    if let Err(error) = request.respond(response) {
        eprintln!("IWS local portal response failed: {error}");
    }
}

fn respond_json(request: Request, status: u16, value: Value) {
    let body = match serde_json::to_vec(&value) {
        Ok(body) => body,
        Err(error) => {
            eprintln!("IWS local portal JSON encoding failed: {error}");
            br#"{"error":{"code":"internal_error","message":"Response could not be encoded."}}"#
                .to_vec()
        }
    };
    let response = Response::from_data(body)
        .with_status_code(StatusCode(status))
        .with_header(header("Content-Type", "application/json; charset=utf-8"))
        .with_header(header("Cache-Control", "no-store"))
        .with_header(header("X-Content-Type-Options", "nosniff"))
        .with_header(header("Referrer-Policy", "no-referrer"));
    if let Err(error) = request.respond(response) {
        eprintln!("IWS local portal response failed: {error}");
    }
}

fn header(name: &str, value: &str) -> Header {
    Header::from_bytes(name.as_bytes(), value.as_bytes()).expect("static HTTP header is valid")
}

fn app_error_json(error: AppError) -> Value {
    json!({"error": {"code": error.code, "message": error.message}})
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(1);

    struct TestDirectories {
        data: PathBuf,
        output: PathBuf,
    }

    impl TestDirectories {
        fn new() -> Self {
            let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
            Self {
                data: std::env::temp_dir().join(format!(
                    "iws-http-recursive-test-{}-{id}",
                    std::process::id()
                )),
                output: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("target")
                    .join(format!("http-recursive-test-{}-{id}", std::process::id())),
            }
        }
    }

    impl Drop for TestDirectories {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.data);
            let _ = fs::remove_dir_all(&self.output);
        }
    }

    #[test]
    fn url_decoding_handles_encoded_ids_and_rejects_malformed_escapes() {
        assert_eq!(decode_component("goal%2Done").expect("decode"), "goal-one");
        assert_eq!(
            decode_component("hello+world").expect("decode"),
            "hello world"
        );
        assert!(decode_component("bad%2").is_err());
        assert!(decode_component("%FF").is_err());
    }

    #[test]
    fn route_parser_decodes_query_values_and_keeps_last_duplicate() {
        let (path, query) =
            parse_url("/api/chat?scope=agents%20room&scope=all&limit=5").expect("URL should parse");
        assert_eq!(path, "/api/chat");
        assert_eq!(query.get("scope").map(String::as_str), Some("all"));
        assert_eq!(query.get("limit").map(String::as_str), Some("5"));
    }

    #[test]
    fn request_host_and_mutation_origin_must_match_the_loopback_listener() {
        let expected = "127.0.0.1:8844";
        assert!(host_matches(Some(expected), expected));
        assert!(!host_matches(Some("evil.example"), expected));
        assert!(origin_matches(Some("http://127.0.0.1:8844"), expected));
        assert!(origin_matches(Some("http://127.0.0.1:8844/"), expected));
        assert!(origin_matches(None, expected));
        assert!(!origin_matches(Some("http://evil.example"), expected));
        assert!(!origin_matches(Some("null"), expected));
    }

    #[test]
    fn recursive_api_exposes_chain_and_creates_local_scaffold_not_running_agent() {
        let directories = TestDirectories::new();
        let service =
            MultiAgentService::open_with_recursive_output(&directories.data, &directories.output)
                .expect("service should open");
        let query = HashMap::new();
        let (status, capability) = route_api(
            &Method::Get,
            "/api/recursive/status",
            &query,
            Value::Null,
            &service,
        )
        .expect("recursive capability route should respond");
        assert_eq!(status, 200);
        assert_eq!(capability["available"], true);
        assert_eq!(capability["autonomous_self_improvement"], false);
        assert_eq!(capability["default_target_agent_id"], "agent_a2");

        let (status, result) = route_api(
            &Method::Post,
            "/api/recursive/generate",
            &query,
            json!({
                "parent_agent_id": "agent_a1",
                "task": "Create a reviewable recursive scaffold."
            }),
            &service,
        )
        .expect("local scaffold route should succeed");
        assert_eq!(status, 201);
        assert_eq!(result["agent_id"], "agent_a2");
        assert_eq!(result["status"], "scaffold_generated_needs_review");
        assert_eq!(result["autonomous_agent_created"], false);

        let (status, chain) = route_api(
            &Method::Get,
            "/api/recursive/chain",
            &query,
            Value::Null,
            &service,
        )
        .expect("recursive chain route should respond");
        assert_eq!(status, 200);
        assert_eq!(chain["count"], 1);
        assert_eq!(chain["agents"][0]["agent_id"], "agent_a2");

        let (status, audit) = route_api(
            &Method::Get,
            "/api/recursive/audit",
            &query,
            Value::Null,
            &service,
        )
        .expect("generation audit route should respond");
        assert_eq!(status, 200);
        assert_eq!(audit["count"], 1);
        assert_eq!(audit["records"][0]["event"], "recursive_scaffold_generated");

        let (status, verification) = route_api(
            &Method::Post,
            "/api/recursive/verify",
            &query,
            json!({"agent_id":"agent_a2"}),
            &service,
        )
        .expect("static scaffold verification route should respond");
        assert_eq!(status, 200);
        assert_eq!(verification["status"], "conditional");
        assert_eq!(verification["activated"], false);

        route_api(
            &Method::Post,
            "/api/recursive/generate",
            &query,
            json!({
                "parent_agent_id": "agent_a2",
                "task": "Create a third scaffold for the API test."
            }),
            &service,
        )
        .expect("next scaffold should generate");
        let (status, diff) = route_api(
            &Method::Post,
            "/api/recursive/diff",
            &query,
            json!({"agent_a":"agent_a2","agent_b":"agent_a3"}),
            &service,
        )
        .expect("static scaffold diff route should respond");
        assert_eq!(status, 200);
        assert_eq!(diff["agent_a"], "agent_a2");
        assert_eq!(diff["agent_b"], "agent_a3");
        assert_eq!(diff["files"].as_array().map(Vec::len), Some(5));

        let error = route_api(
            &Method::Post,
            "/api/recursive/instruct",
            &query,
            json!({"agent_id":"agent_a2","task":"Run autonomously."}),
            &service,
        )
        .expect_err("live recursive instructions require an agent runtime");
        assert_eq!(error.status, 501);
        assert_eq!(error.code, "recursive_instruction_unavailable");
    }
}
