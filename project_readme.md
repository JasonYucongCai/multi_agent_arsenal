# Multi-Agent Construct Arsenal Project Construction Record

This internal record preserves the Arsenal's design provenance, construction
decisions, implementation inventory, validation history, and known boundaries.

This is a standalone Rust Arsenal for multi-agent communication and task
coordination, using IPP v0.3.0 conventions and the read-only design provenance
at `D:\Deepin\Programming\20260720 GraphRAG`. It is not registered with or
connected to the central IWS Agent.

## Arsenal contents

- `multi_agent_construct_tools\` — Rust library, validation CLI, loopback-only
  HTTP service, persisted social workspace, bounded agent workers, chat, and
  workflow coordination.
- `multi_agent_construct_methodologies\` — IPP v0.3.0 schema, construction
  methodology, and example IPP/workflow data.
- `multi_agent_construct_arsenal.md` — operating and protocol instructions.
- `multi_agent_construct_representations\` — IWS-formatted live portal for
  Agent Stage, Many Agents, Data, Agent Structure, Settings, global chat, and
  the selected agent's process, memory, inbox, and direct chat.

The implementation keeps executable Rust tools separate from methodology
knowledge/data and the optional representation, following the Arsenal
framework. The only other authorized IWS edits are the ready-Arsenal index and
the Python environment register.

## GraphRAG features translated

The GraphRAG Python project was inspected read-only. Its user-facing
multi-agent loop is reimplemented in Rust rather than importing or executing
its Python code:

- Twenty local agent profiles, per-agent bounded queues, and a shared
  concurrency limit.
- Saved team templates with explicit member selection and validated DAG
  triggers (`success`, `failure`, and `always`).
- Resolved-topology configuration; dispatch is rejected for unrouted agents.
- Goal folders, assigned tasks, status transitions, task/goal history, and
  human settlement of workflow results.
- Direct agent chat, `agents` broadcast, global `chat_board`, persistent
  inbox/read cursors, and bounded responder admission.
- Agent status, process events, bounded memory, settings, start/stop, and
  polling-based live updates.
- A separate **Recursive generation** view with a one-click Rust scaffold
  action, derived `agent_aN` IDs, generated IPP declaration, and append-only
  generation history. This is scaffold generation—not a running recursive
  agent, LLM-driven code generation, or autonomous self-improvement.

The separate paper-to-knowledge-graph build pipeline in
`general_tools\build_multiagent.py` is intentionally out of scope. The local
HTTP service exposes this Arsenal's own API and UI; it does not add a central
provider or IWS Agent integration.

## GraphRAG parity and boundaries

| Original GraphRAG surface | Standalone Rust Arsenal |
| --- | --- |
| Agent Stage and 20-agent roster | Implemented with per-agent local workers, current status, bounded queues, and a shared concurrency cap. |
| Saved Many Agents templates, explicit committed selection, Agent Structure DAG/triggers | Implemented; success/failure/always triggers are validated and human task settlement gates downstream dispatch. |
| Goal folders, assigned tasks, statuses, and goal history | Implemented and persisted; task completion remains an explicit operator decision after a local receipt. |
| Direct agent chat, `agents` broadcast, global `chat_board` | Implemented with persistent message history and goal scope. |
| Per-agent inbox/read state, memory, process panel, individual instruction | Implemented locally; instruction execution is a receipt, not an LLM response. |
| Start/stop, capacity settings, social responder | Implemented with bounded queues and responder limits. A running handler cannot be forcibly interrupted. |
| Live SSE/status refresh | Recreated with bounded cursor polling for events, status, chat, and inbox. This standalone service does not provide SSE. |
| Separate Recursive Agent chain, instruct, verify, trace, construction report, and diff | The representation has a dedicated Recursive Generation view, one-click local scaffold action, chain/audit views, static artifact/IPP verification, and file-level scaffold diff. Rust derives the next ID, writes a new crate plus IPP v0.3.0 declaration, validates it, and records the generation. No recursive engine, code-writing agent, live LLM, autonomous evaluate/test/improve/deploy cycle, recursive chat, or runtime trace is installed. Live/offline recursive instructions remain unsupported; scaffolds are not registered or executable agents. |

The original Recursive Agent portal is separate from `/api/swarm/start`.
Accordingly, **Create next recursive agent** calls its own
`POST /api/recursive/generate` route; it never starts a swarm. The local
scaffolder defaults to `agent_a1` → `agent_a2`, derives subsequent IDs from
the selected parent, refuses overwrites, validates task size and IPP, writes
only new directories under
`multi_agent_construct_tools\runtime\recursive_agents`, and appends
`generation_history.jsonl`. Its output is marked `scaffold_only`, requires
human review, and can be compiled manually. This is a real one-click local
file-generation action, but it does not claim to duplicate GraphRAG's
autonomous recursion.

## Run the IWS portal

From PowerShell:

```powershell
Set-Location IWS_Aresenal\multi_agent_constract\multi_agent_construct_tools
cargo run -- serve
```

Open `http://127.0.0.1:8844`. The listener refuses non-loopback bind addresses,
checks the `Host` header and same-origin mutations, limits JSON requests to
1 MiB, and serves the bundled representation without external assets. Stop
the service with `Ctrl+C`.

Opening `multi_agent_construct_representations\index.html` directly presents a
styled, read-only launch guide; browsers block the API connection from a
`file://` page. Use the loopback URL for live workspace data and actions.

By default, the persistent workspace is stored under
`%LOCALAPPDATA%\IWS\MultiAgentConstruct` (`workspace.json`,
`chat\board.jsonl`, and a monotonic chat sequence file). To select another
local data folder or port:

```powershell
cargo run -- serve --bind 127.0.0.1:8844 --data-dir .\local-data
```

The built-in Parallel team contains all 20 profiles, but **no team is active by
default**. Choose a saved team or select members, then press **Commit
selection** before starting. Empty selection never expands to the full roster.
The same explicit-selection rule is enforced by the Rust service, not only the
UI.

## Standalone API

The local portal exposes JSON endpoints under `/api`:

| Area | Routes |
| --- | --- |
| Discovery | `GET /api/health`, `GET /api/capabilities` |
| Agents and teams | `GET /api/agents`, `GET/POST /api/teams`, `POST /api/teams/validate`, `GET/PUT /api/teams/active` |
| Topology | `GET/PUT /api/topology` |
| Goals and tasks | `GET/POST /api/goals`, `GET /api/goals/{id}`, `POST /api/goals/{id}/archive`, `GET /api/goals/{id}/history`, task create/update/dispatch routes |
| Communication | `GET/POST/DELETE /api/chat`, agent inbox/read and memory routes |
| Runtime | `POST /api/swarm/start`, `POST /api/swarm/stop`, `GET /api/swarm/status`, `GET /api/swarm/runs`, `GET /api/events?after=N` |
| Recursive scaffold | `GET /api/recursive/status`, `GET /api/recursive/chain`, `POST /api/recursive/generate`, `GET /api/recursive/audit`, `POST /api/recursive/verify`, `POST /api/recursive/diff` |
| Settings | `GET/PATCH /api/settings` |

`/api/events` and message history use bounded sequence cursors. The browser
polls them for live process, task, and chat updates; the service does not claim
durable event-bus or SSE semantics.
The separate recursive instruction endpoints intentionally return HTTP 501
with `recursive_instruction_unavailable`; only deterministic local Rust
scaffold generation is supported. It stores the entered task in the manifest
but never executes that task as code or sends it to a model.

## Build, test, and CLI

From `multi_agent_construct_tools`:

```powershell
cargo fmt --check
cargo test
cargo test --features iws-agent
cargo build --release
cargo run -- validate-ipp ..\multi_agent_construct_methodologies\examples\multi_agent_node.ipp.json
cargo run -- validate-workflow ..\multi_agent_construct_methodologies\examples\parallel_research_workflow.json --agents source_analyst,policy_analyst,synthesizer
cargo run -- demo
node --check ..\multi_agent_construct_representations\app.js
```

The validation CLI still emits IWS JSON reports. The `demo` command runs
injected local echo handlers and verifies a retained event chain. The live
portal uses the Rust service and no longer requires manually importing reports.

## Runtime and integration limits

- The portal's built-in handler is a deterministic local acknowledgement. It
  does **not** call an LLM, perform external research, execute arbitrary shell
  commands, or claim to complete substantive work. Successful local work is
  stored as `needs_input` until an operator reviews and settles the task.
- Runtime messages, inboxes, goals, tasks, team templates, settings, history,
  and agent memory are local-only. Workspace data and chat are persisted;
  the bounded hash-chained `EventBus` is process-local and is not durable or
  externally anchored audit evidence.
- The one-click Recursive Agent entry writes new Rust/IPP scaffold files only
  beneath `multi_agent_construct_tools\runtime\recursive_agents`; it does not
  overwrite existing agent files, activate the generated crate, or register a
  new runtime agent. Generation receipts are appended to a local JSONL audit
  file. There is no autonomous recursive engine or LLM binding.
- The standalone server makes no external API calls. The loopback HTTP
  listener is for this local portal only; no remote transport, TLS endpoint,
  authentication system, or multi-user deployment is supplied.
- Cancellation advances a worker generation and cancels queued work. A handler
  already executing cannot be forcibly interrupted; its completion is ignored
  if the task was canceled.
- IPP declarations remain `conditional` until the host supplies Objects,
  Executors, transport, supervision, profile evidence, and durable audit
  services. The optional `iws-agent` feature exposes only IPP/workflow
  validation; central provider registration and capability-gate changes are
  outside this Arsenal.
- The source checkout, IWS specifications, neighboring arsenals, and central
  Agent files were not modified.

The Rust-only environment requirement is also recorded in
`IWS_Aresenal\_python_env\README.md`; no Conda or Python setup is needed.

## Provenance and translation decisions

The read-only design source is the GraphRAG checkout at
`D:\Deepin\Programming\20260720 GraphRAG`. The inspected surfaces documented
in the methodology include `ManyAgents\swarm\bus.py`,
`ManyAgents\swarm\runtime.py`, `ManyAgents\swarm\swarm.py`,
`ManyAgents\swarm\responder.py`, `ManyAgents\swarm\agent_ipp.py`, and
`ManyAgents\swarm\templates.py`. The recursive-agent portal and engine were
inspected separately from the ManyAgents swarm. The Python source was design
evidence only; it is neither imported nor executed here.
The recursive comparison also covers
`recursive_agents\README.md`, `bootstrap.py`,
`recursive_agent_module\IPP_object.py`, and `ui\static\recursiveagent.js`.
The separate research-corpus pipeline is `general_tools\build_multiagent.py`.

| Observed source pattern | Arsenal construction decision |
| --- | --- |
| Sequenced in-memory event bus and cursor reads | Rust `EventBus` keeps bounded, sequenced, hash-chained process-local events; it is not a durable audit service. |
| Per-agent worker queues, shared concurrency, and topology-gated dispatch | `AgentPool` uses bounded per-agent queues and a shared limit; dispatch requires the agent address in the resolved topology. |
| Workflow templates and success/failure coordination | Saved workflow DAGs validate selected agents, endpoints, unique edges, triggers, and cycles. Human settlement of a task gates downstream success-triggered work. |
| Message-driven responders and response caps | The local responder is deterministic, bounded, and idle-aware; it is not model-backed. |
| Separate Recursive Agent chain and portal | A distinct recursive-generation API writes Rust/IPP scaffolds and an audit record. It is not routed through swarm start and does not port the recursive engine. |
| `general_tools\build_multiagent.py` research-corpus pipeline | The paper-to-knowledge-graph, extraction, database, and visualization pipeline is out of scope. |

## IPP and Arsenal design

- IPP v0.3.0 is the protocol source. `ipp_v0.3.0_core.schema.json` is based
  on its Section 9.1 core schema; construction-time checks additionally
  validate references, endpoint direction, unique IDs, flow modes, callback
  routes, timeout values, zero external minima, and payload-schema
  compatibility.
- `examples\multi_agent_node.ipp.json` demonstrates four local channels and
  internal edges without an external partner. `examples\parallel_research_workflow.json`
  demonstrates two parallel prerequisites and a success-triggered synthesizer.
- An IPP report remains `conditional` until a host supplies Objects, Executors,
  transport, supervision, profile evidence, and durable audit services. The
  validator does not activate a node.
- `FlowMode` keeps `blocking`, `non_blocking`, `callback`, and
  `request_scoped` semantics distinct. `RequestLedger` handles bounded
  correlation, state transitions, deadlines, terminal settlement, and
  duplicate/late-result audit events; a local timeout does not prove remote
  work stopped.
- IPP port-level flow and the portal's task-level workflow DAG are separate
  graphs. Workflow triggers control task dispatch; they do not establish
  handler-inclusive liveness or deadlock freedom.

## Implementation inventory

| Path | Responsibility |
| --- | --- |
| `multi_agent_construct_tools\Cargo.toml` and `Cargo.lock` | Rust 2024 crate with an independent Cargo workspace and lockfile. Default features are empty; optional `iws-agent` uses the IWS tool-provider path dependency in the enclosing checkout. |
| `src\ipp.rs`, `src\workflow.rs` | IPP construction reports and workflow-template validation/planning. |
| `src\runtime.rs`, `src\flow.rs`, `src\bus.rs`, `src\message.rs` | Bounded agent workers, flow/request settlement, event sequencing, and message/reply controls. |
| `src\social.rs`, `src\service.rs`, `src\http.rs` | Persisted local workspace, portal services and routes, and loopback HTTP serving. |
| `src\main.rs`, `src\provider.rs` | CLI operations; feature-gated IWS provider surface for validation. |
| `multi_agent_construct_methodologies\` | Core schema, construction methodology, and example IPP/workflow data. |
| `multi_agent_construct_representations\` | Bundled HTML, JavaScript, and CSS portal, served by the Rust runtime. |
| `multi_agent_construct_arsenal.md` | Operating procedure, protocol semantics, and integration boundary. |

The service persists workspace state in `workspace.json`, chat history in
`chat\board.jsonl`, and a monotonic chat sequence in `chat\board.sequence`.
The default directory is `%LOCALAPPDATA%\IWS\MultiAgentConstruct`; if
`LOCALAPPDATA` is unavailable, the CLI falls back to
`.iws-multi-agent-construct` under its current working directory. `--data-dir`
can select another path, including `.\local-data` when run from the tools
directory. Worker queues, active workflow state, and the bounded EventBus
remain process-local.

Recursive scaffolds are written beneath
`multi_agent_construct_tools\runtime\recursive_agents`. The audit file is
`generation_history.jsonl`; generated Rust crates may contain user-owned work.
The root `.gitignore` therefore ignores only that generated audit file, not the
scaffold crates or the wider `runtime` tree. It also ignores the tools crate's
Cargo `target`, the documented local workspace directories, and standard
Windows/macOS metadata. `Cargo.lock`, examples, and methodology data remain
trackable.

## Scope decisions and known deviations

- The port covers selected multi-agent coordination and portal behavior. It
  does not include the separate paper-to-knowledge-graph pipeline.
- GraphRAG's autonomous Recursive Agent engine is not implemented. Scaffold
  generation stores the entered task as manifest data; it does not generate
  task-specific code, compile or run a crate, execute instructions, or deploy
  an agent. The unsupported live instruction routes return HTTP 501.
- The representation uses bounded cursor polling rather than SSE. The optional
  `iws-agent` feature exposes IPP/workflow validation only; central provider
  registration and capability-gate changes are outside this Arsenal.
- The former offline report-import view is not the active portal. Validation
  reports remain available through the CLI.
- The referenced framework file is named `Arsenal_V0.0.3_framework.md`, but
  its heading and version log identify version 0.0.2. Its operative separation
  and instruction rules were followed without editing that source document.
- The loopback server has no remote transport, TLS, authentication, or
  multi-user deployment. Local handler receipts require human review, the
  EventBus is not durable or externally anchored, and an executing handler
  cannot be forcibly interrupted.

The validation results below are preserved from the project's prior README
record dated 2026-11-27. They were not rerun for this documentation and
`.gitignore`-only update.

## Validation log — 2026-11-27

| Check | Result |
| --- | --- |
| `cargo fmt --check` | Passed. |
| `cargo test` | 40 passed, 0 failed, including recursive scaffold generation/audit and API-route tests. |
| `cargo test --features iws-agent` | 42 passed, 0 failed, including provider validation tests. |
| `cargo build --release` | Passed. |
| Example CLI runs | IPP example `conditional`; workflow example `valid` with 2 topological layers; local demo completed 2 agents and verified its retained event chain. |
| Representation checks | `node --check app.js` passed; all 133 HTML IDs are unique, all 117 JavaScript ID selectors resolve, the stylesheet braces balance, and the representation loads no external assets. |
| Loopback portal/API smoke | Static assets and health passed; default selection was empty; empty start returned HTTP 400; saved success DAG waited for human settlement and passed bounded predecessor notes; direct/global chat, local reply, inbox/read, memory, events, cross-origin rejection (HTTP 403), and non-loopback bind refusal passed. Recursive API and stage one-click generated `agent_a2`, `agent_a3`, and `agent_a4`; their crates compiled, IPP declarations were conditional, static verification passed, file diff and audit routes returned results, no goals/swarm runs were created, and live instruction returned HTTP 501. |
| Browser interaction | Inspected the styled `file://` quick-start, live Agent Stage, Agent Structure, Goals/Tasks, Recursive Generation, Settings, and right-side process/memory/inbox/chat panels; verified next-ID/task defaults, one-click scaffold generation, static verify/diff, audit/chain refresh, search navigation, and direct/global chat. |

Temporary portal data used for the smoke checks was removed afterward. The live
server was stopped; no background listener remains.
