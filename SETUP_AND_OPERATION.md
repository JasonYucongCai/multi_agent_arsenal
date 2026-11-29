# IWS Multi-Agent Construct Arsenal

A standalone Rust Arsenal for IPP v0.3.0 construction validation and local
multi-agent coordination. It adapts selected GraphRAG multi-agent patterns
without importing or executing that project's Python code. It is not connected
to the central IWS Agent and does not provide LLM-backed execution.

## Features

- Twenty local agent profiles with explicit team selection, resolved-topology
  dispatch, bounded per-agent queues, and a shared concurrency limit.
- Saved workflow DAGs with `success`, `failure`, and `always` triggers, plus
  goal/task history and human settlement of task results.
- Direct agent chat, `agents` broadcast, global `chat_board`, persistent inbox
  cursors, and bounded local responder behavior.
- IPP v0.3.0 and workflow validation through a Rust library and CLI.
- A local IWS portal with live status polling and a separate recursive scaffold
  generator. Generated crates are not activated or run.

## Quick start

Requires stable Rust with Rust 2024 edition support. From this directory:

```powershell
Set-Location .\multi_agent_construct_tools
cargo run -- serve
```

Open `http://127.0.0.1:8844`; stop the service with `Ctrl+C`. The default
workspace is `%LOCALAPPDATA%\IWS\MultiAgentConstruct`. To use a project-local
data directory or select the loopback port explicitly:

```powershell
cargo run -- serve --bind 127.0.0.1:8844 --data-dir .\local-data
```

Opening `multi_agent_construct_representations\index.html` directly shows a
read-only connection guide. Run the service to use live workspace data.

## Build, test, and CLI

Run these commands from `multi_agent_construct_tools`:

```powershell
cargo fmt --check
cargo test
cargo test --features iws-agent
cargo build --release
node --check ..\multi_agent_construct_representations\app.js
```

The optional `iws-agent` feature uses the
`IWS_Agent\IWS_IPP_Agent_basic_tools` path dependency from the enclosing IWS
checkout and exposes validation operations only; it does not register with
the central Agent.

Example CLI operations:

```powershell
cargo run -- validate-ipp ..\multi_agent_construct_methodologies\examples\multi_agent_node.ipp.json
cargo run -- validate-workflow ..\multi_agent_construct_methodologies\examples\parallel_research_workflow.json --agents source_analyst,policy_analyst,synthesizer
cargo run -- demo
```

## API and architecture

The local JSON API is rooted at `/api`:

| Area | Route pointers |
| --- | --- |
| Discovery | `GET /api/health`, `GET /api/capabilities` |
| Agents and topology | `/api/agents`, `/api/teams`, `/api/teams/active`, `/api/topology` |
| Goals and communication | `/api/goals`, `/api/chat`, agent inbox and memory routes |
| Runtime | `/api/swarm/*`, `/api/events?after=N` |
| Recursive scaffolds | `/api/recursive/*` |
| Settings | `/api/settings` |

The implementation is split by responsibility:

- `multi_agent_construct_tools\` — Rust library, CLI, persisted local service,
  bounded workers, and HTTP API. See its [crate README](multi_agent_construct_tools/README.md)
  for detailed commands and routes.
- `multi_agent_construct_methodologies\` — IPP schema, construction
  methodology, and example IPP/workflow data.
- `multi_agent_construct_representations\` — IWS portal assets.
- [`multi_agent_construct_arsenal.md`](multi_agent_construct_arsenal.md) —
  operating and protocol instructions.
- [`project_readme.md`](project_readme.md) — construction record, provenance,
  validation history, and scope boundaries.

## Security and runtime limits

- The HTTP listener binds to loopback, checks the `Host` header, rejects
  cross-origin mutations, limits JSON requests to 1 MiB, and serves bundled
  assets without external API calls. It does not provide TLS, authentication,
  or multi-user remote deployment.
- The built-in handler is a deterministic local acknowledgement, not an LLM,
  external research service, or shell executor. Successful local work remains
  `needs_input` until an operator reviews and settles the task.
- Workspace and chat data persist locally. The bounded, hash-chained event bus
  is process-local, not durable or externally anchored audit evidence. A
  handler already running cannot be forcibly interrupted.
- Recursive generation writes Rust/IPP scaffolds and an audit record only.
  It does not execute the task text, compile or activate generated agents, or
  run an autonomous recursive-improvement cycle; live recursive instructions
  return HTTP 501.
