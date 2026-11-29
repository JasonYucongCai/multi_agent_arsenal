# Multi-Agent Construct Tools

The crate provides IPP v0.3.0 construction checks, workflow validation,
topology-gated worker runtime, bounded communication primitives, persistent
local team/goal/task services, and the standalone IWS portal.

## Environment and dependencies

- Rust stable with Rust 2024 edition support and Cargo.
- The default crate uses Rust libraries for JSON Schema 2020-12 validation,
  JSON serialization, SHA-256 event-chain digests, and a small HTTP server.
- No Python/Conda setup, API credential, external database, or external
  runtime service is required.
- `cargo run -- serve` opens a loopback-only HTTP listener for the bundled
  IWS representation. It makes no external API calls.
- The optional `iws-agent` feature implements the existing
  `iws_agent_tools::ToolProvider` interface using the read-only path dependency
  `IWS_Agent\IWS_IPP_Agent_basic_tools`. It is not enabled by default and does
  not register itself with the central IWS Agent.
- Cargo may need cached crates or registry access for the first build.

## Build and test

```powershell
cargo fmt --check
cargo test
cargo test --features iws-agent
cargo build --release
node --check ..\multi_agent_construct_representations\app.js
```

The crate has an independent Cargo workspace boundary and lockfile, so these
commands do not modify the Information Welfare System root workspace manifest.

## Start the portal

```powershell
cargo run -- serve
```

Open `http://127.0.0.1:8844`. The server binds to loopback only, verifies the
Host header, rejects cross-origin mutations, limits JSON requests to 1 MiB,
and serves the three representation assets compiled into the binary. Stop it
with `Ctrl+C`.

The persistent data directory defaults to
`%LOCALAPPDATA%\IWS\MultiAgentConstruct`. Override it or the port with:

```powershell
cargo run -- serve --bind 127.0.0.1:8844 --data-dir .\local-data
```

`workspace.json` persists teams, topology, settings, goals, tasks, history,
inbox cursors, and bounded agent memory. `chat\board.jsonl` persists the
bounded chat history, and `chat\board.sequence` preserves monotonic message
IDs across a chat clear and service restart. The runtime `EventBus` itself is
process-local.

The portal includes:

- A 20-profile agent roster, explicit committed team selection, start/stop,
  status, and bounded local worker receipts.
- Saved workflow DAG teams with topology editing and success/failure/always
  triggers.
- Goal folders, task creation/assignment/dependencies, dispatch, human status
  settlement, and goal activity history.
- Direct agent messages, `agents` broadcasts, the global `chat_board`,
  persisted inbox/read cursors, memory, process events, and bounded responder
  behavior.
- Settings for maximum concurrency, social response, reply rounds, and
  broadcast responder caps.
- A separate Recursive Generation view with a one-click **Create next
  recursive agent** action. It generates Rust/IPP scaffolds under
  `runtime\recursive_agents` and records each operation in
  `generation_history.jsonl`.

The recursive-scaffold API is:

```text
GET  /api/recursive/status
GET  /api/recursive/chain
POST /api/recursive/generate
GET  /api/recursive/audit
POST /api/recursive/verify
POST /api/recursive/diff
```

`POST /api/recursive/generate` accepts `parent_agent_id` and a concise `task`;
the next `agent_aN` ID is derived from the selected parent. Existing IDs cannot
be overwritten. The endpoint creates a new crate skeleton, an `agent.json`
manifest containing the task spec, and an IPP v0.3.0 declaration that is
validated before commit. The result is `scaffold_generated_needs_review`, not
an active agent or a completed generation run. The portal also statically
checks scaffold hashes/IPP status and compares artifact files between two
generated scaffolds; these checks do not execute an agent.

## Validation and demo commands

```powershell
cargo run -- validate-ipp ..\multi_agent_construct_methodologies\examples\multi_agent_node.ipp.json
cargo run -- validate-workflow ..\multi_agent_construct_methodologies\examples\parallel_research_workflow.json --agents source_analyst,policy_analyst,synthesizer
cargo run -- demo
```

`validate-ipp` and `validate-workflow` print IWS JSON reports to stdout and
return exit code 1 for rejected input. The demo uses only injected local echo
handlers. The optional `iws-agent` feature exposes the two validation
operations; it does not expose social APIs as central Agent tools.

## Runtime boundaries

- The portal's `LocalAgentHandler` is an explicit receipt/acknowledgement
  implementation, not a model-backed agent. Successful output remains
  `needs_input` until an operator reviews it and marks the task complete.
- Each registered agent has a bounded queue and worker. A shared limiter bounds
  handler concurrency; dispatch outside the configured `ResolvedTopology` is
  rejected. Empty team selection is never treated as “all agents.”
- `EventBus` history is bounded, in-memory, and hash-chained. It is not a
  durable or externally anchored audit service.
- Stop cancels queued work and marks active tasks canceled. A handler already
  running cannot be forcibly interrupted; its late output does not overwrite a
  canceled task.
- Recursive scaffolding is a deterministic Rust file generator, not the
  GraphRAG RecursiveAgentEngine. Generated code is not compiled, executed,
  tested, improved, or deployed by the service; task instructions are stored
  as data and never interpreted as shell commands. `POST
  /api/recursive/instruct` and `/api/recursive/instruct-offline` report
  `501 recursive_instruction_unavailable`.
- IPP construction reports remain conditional until a deployment supplies its
  Objects, Executors, transports, supervision, profile evidence, and durable
  audit storage.
