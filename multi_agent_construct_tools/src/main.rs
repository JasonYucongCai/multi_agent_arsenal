use iws_multi_agent_construct::{
    AgentAddress, AgentBinding, AgentContext, AgentFault, AgentHandler, AgentPool, AgentTask,
    ConstructionStatus, EventBus, MessageHub, ResolvedTopology, WorkflowValidationStatus,
    serve_http, validate_ipp_document, validate_template_report,
};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::env;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process;
use std::sync::Arc;
use std::time::Duration;

const MAX_TEMPLATE_BYTES: usize = 1024 * 1024;

fn main() {
    match run() {
        Ok(code) => {
            if code != 0 {
                process::exit(code);
            }
        }
        Err(error) => {
            eprintln!("iws-multi-agent-construct: {error}");
            process::exit(2);
        }
    }
}

fn run() -> Result<i32, Box<dyn Error>> {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("validate-ipp") if args.len() == 2 => {
            let input = read_capped(&args[1], iws_multi_agent_construct::ipp::MAX_IPP_BYTES)?;
            let source = std::str::from_utf8(&input)?;
            let report = validate_ipp_document(source)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(if report.status == ConstructionStatus::Rejected {
                1
            } else {
                0
            })
        }
        Some("validate-workflow") if args.len() == 4 && args[2] == "--agents" => {
            let input = read_capped(&args[1], MAX_TEMPLATE_BYTES)?;
            let template: Value = serde_json::from_slice(&input)?;
            let available_agent_ids: HashSet<String> = args[3]
                .split(',')
                .map(str::trim)
                .filter(|agent_id| !agent_id.is_empty())
                .map(str::to_owned)
                .collect();
            if available_agent_ids.is_empty() {
                return Err("provide a comma-separated agent registry with --agents".into());
            }
            let report = validate_template_report(&template, &available_agent_ids)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(if report.status == WorkflowValidationStatus::Rejected {
                1
            } else {
                0
            })
        }
        Some("demo") if args.len() == 1 => {
            run_demo()?;
            Ok(0)
        }
        Some("serve") => run_server(&args[1..]),
        Some("--help" | "-h" | "help") | None => {
            print_help();
            Ok(0)
        }
        _ => {
            print_help();
            Err("invalid command arguments".into())
        }
    }
}

fn run_server(args: &[String]) -> Result<i32, Box<dyn Error>> {
    let mut bind: SocketAddr = "127.0.0.1:8844".parse()?;
    let mut data_dir = None;
    let mut index = 0;
    while index < args.len() {
        match args[index].as_str() {
            "--bind" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or("--bind requires a loopback socket address")?;
                bind = value.parse()?;
            }
            "--data-dir" => {
                index += 1;
                let value = args.get(index).ok_or("--data-dir requires a path")?;
                data_dir = Some(PathBuf::from(value));
            }
            _ => return Err(format!("unknown serve option: {}", args[index]).into()),
        }
        index += 1;
    }

    let data_dir = match data_dir {
        Some(path) => path,
        None => match env::var_os("LOCALAPPDATA") {
            Some(root) => PathBuf::from(root).join("IWS").join("MultiAgentConstruct"),
            None => env::current_dir()?.join(".iws-multi-agent-construct"),
        },
    };
    serve_http(bind, data_dir).map_err(|error| io::Error::other(error.to_string()))?;
    Ok(0)
}

fn read_capped(path: &str, max_bytes: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take((max_bytes + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("input exceeds the {max_bytes}-byte limit"),
        ));
    }
    Ok(bytes)
}

struct DemoHandler;

impl AgentHandler for DemoHandler {
    fn handle(&self, task: &AgentTask, context: &AgentContext) -> Result<String, AgentFault> {
        context
            .broadcast(
                format!("{} accepted task {}", context.agent_id(), task.task_id),
                task.goal_id.clone(),
                vec!["demo".to_owned()],
            )
            .map_err(|error| AgentFault::new("message_post_failed", error.to_string()))?;
        Ok(format!("{} completed: {}", context.agent_id(), task.text))
    }
}

fn run_demo() -> Result<(), Box<dyn Error>> {
    let agent_ids = ["planner", "reviewer"].map(str::to_owned);
    let bus = EventBus::with_capacity(64)?;
    let messages = MessageHub::new(agent_ids.clone(), 64)?;
    let planner_address = AgentAddress {
        node_id: "demo.planner".to_owned(),
        channel_id: "chat".to_owned(),
    };
    let reviewer_address = AgentAddress {
        node_id: "demo.reviewer".to_owned(),
        channel_id: "chat".to_owned(),
    };
    let topology = ResolvedTopology::new([planner_address.clone(), reviewer_address.clone()]);
    let mut pool = AgentPool::new(
        vec![
            AgentBinding::new("planner", planner_address, Arc::new(DemoHandler)),
            AgentBinding::new("reviewer", reviewer_address, Arc::new(DemoHandler)),
        ],
        topology,
        2,
        4,
        bus.clone(),
        messages.clone(),
    )?;
    for (agent_id, task_id) in [("planner", "task-plan"), ("reviewer", "task-review")] {
        pool.dispatch(AgentTask {
            task_id: task_id.to_owned(),
            request_id: format!("request-{task_id}"),
            agent_id: agent_id.to_owned(),
            goal_id: Some("demo-goal".to_owned()),
            text: "Describe one concrete contribution.".to_owned(),
        })?;
    }

    let mut cursor = 0;
    let mut completed = HashSet::new();
    while completed.len() < 2 {
        let events = bus.wait_after(cursor, Duration::from_secs(5))?;
        if events.is_empty() {
            return Err("demo timed out waiting for agent completion".into());
        }
        for event in events {
            cursor = event.seq;
            if event.event_type == "agent_completed" {
                completed.insert(event.agent_id);
            }
        }
    }
    let completions = pool.shutdown()?;
    bus.verify_recent_chain().map_err(io::Error::other)?;
    let event_log = bus.events_after(0, 64)?;
    let messages_retained = messages.retained_message_count()?;
    let completions: Vec<Value> = completions
        .into_iter()
        .map(|completion| match completion.outcome {
            Ok(output) => json!({
                "agent_id": completion.agent_id,
                "task_id": completion.task_id,
                "request_id": completion.request_id,
                "status": "completed",
                "output": output
            }),
            Err(fault) => json!({
                "agent_id": completion.agent_id,
                "task_id": completion.task_id,
                "request_id": completion.request_id,
                "status": "failed",
                "fault_code": fault.code,
                "error": fault.message
            }),
        })
        .collect();
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "schema_version": "iws.multi_agent_construct.demo.v1",
            "ipp_version": "0.3.0",
            "completed_agents": completed,
            "audit_chain_verified": true,
            "completions": completions,
            "events": event_log,
            "messages_retained": messages_retained
        }))?
    );
    Ok(())
}

fn print_help() {
    println!(
        "IWS Multi-Agent Construct (IPP v0.3.0)\n\
         \n\
         Usage:\n\
         \x20 iws-multi-agent-construct validate-ipp <node.ipp.json>\n\
         \x20 iws-multi-agent-construct validate-workflow <template.json> --agents <id,id,...>\n\
         \x20 iws-multi-agent-construct demo\n\
         \x20 iws-multi-agent-construct serve [--bind 127.0.0.1:8844] [--data-dir <path>]\n\
         \n\
         Validation commands print IWS JSON reports to stdout. Exit status is\n\
         0 for valid/conditional results, 1 for rejected declarations, and 2\n\
         for command or input errors. The demo uses local echo handlers only.\n\
         The serve command exposes the standalone IWS portal on loopback only."
    );
}
