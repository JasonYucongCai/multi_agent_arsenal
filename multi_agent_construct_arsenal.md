# Multi-Agent Construct Arsenal Instructions

## 1. Purpose and composition

This independent Rust Arsenal provides an IPP v0.3.0 multi-agent coordination
runtime and an IWS-formatted local portal:

- `multi_agent_construct_tools` — Rust library, CLI, persisted social service,
  bounded workers, and loopback-only HTTP API.
- `multi_agent_construct_methodologies` — IPP schema, protocol/method
  description, and example IPP/workflow data.
- `multi_agent_construct_representations` — live Agent Stage, Many Agents,
  Data, Agent Structure, Recursive Generation, Settings, global chat, and
  selected-agent panels.

The implementation translates observed GraphRAG multi-agent behavior into
Rust; the GraphRAG checkout and its Python source remain read-only.

## 2. Start the portal

From `IWS_Aresenal\multi_agent_constract\multi_agent_construct_tools`:

```powershell
cargo run -- serve
```

Open `http://127.0.0.1:8844`. The listener is loopback-only and serves the
bundled IWS representation. It verifies the `Host` header, rejects cross-origin
mutations, limits JSON requests to 1 MiB, and makes no external API calls.
Stop it with `Ctrl+C`.

The default workspace path is `%LOCALAPPDATA%\IWS\MultiAgentConstruct`. Use
`cargo run -- serve --bind 127.0.0.1:8844 --data-dir .\local-data` to choose a
different local data directory or loopback port.

## 3. Operating procedure

1. **Configure routes:** open **Agent Structure** and commit the resolved
   topology. Dispatch is rejected for agents outside these IPP routes.
2. **Choose a team:** select a saved template or check individual members in
   **Agent Stage**, then press **Commit selection**. No selection is active by
   default; an empty selection never expands to the full 20-agent roster.
3. **Coordinate work:** create or select a goal, enter shared instructions,
   and start the committed team. The runtime creates task records, queues work
   per agent, and observes workflow DAG triggers.
4. **Review results:** the built-in handler produces a local receipt only.
   Successful task output stays `needs_input`; inspect it in **Data**, then
   mark reviewed, failed, canceled, or retry a task where appropriate. A
   success-triggered workflow advances only after the operator marks the
   preceding task complete.
5. **Communicate:** use the global `chat_board`, the `agents` broadcast, or
   **Inter-Agent Chat** to address the selected agent. The selected agent's
   inbox, read cursor, process activity, and bounded memory are shown in the
   right panel.
6. **Stop:** **Stop team** cancels queued work and marks active tasks canceled.
   It cannot forcibly interrupt a handler that is already executing; late
   output does not overwrite a canceled task.
7. **Create a recursive-agent scaffold:** from Agent Stage, use the one-click
   **Create next recursive agent** action, or open **Recursive generation** to
   choose a parent and edit the task/specification. The Rust service derives
   the next `agent_aN` ID, writes a new Rust crate scaffold and IPP v0.3.0
   declaration beneath `multi_agent_construct_tools\runtime\recursive_agents`,
   validates the IPP declaration, and appends a generation record to
   `generation_history.jsonl`. Use **Run static checks** to verify scaffold
   hashes and IPP status, or compare two scaffold file sets. Review the
   generated files manually; the scaffold is not loaded as an agent.

Saved teams support `success`, `failure`, and `always` trigger edges. A target
is skipped when a settled parent does not satisfy its edge; `always` runs
after success or failure, but not after a skipped parent.

## 4. Standalone API

The local API is rooted at `/api`. It supports health/capability discovery;
agent, team, active-selection, and topology operations; goals/tasks/history;
direct/group/board chat; agent inboxes and memory; runtime status/runs/events;
and settings. `/api/events?after=N` and chat history use bounded sequence
cursors for the portal's live polling. Recursive scaffolding is separately
exposed by `GET /api/recursive/status`, `GET /api/recursive/chain`,
`POST /api/recursive/generate`, `GET /api/recursive/audit`,
`POST /api/recursive/verify`, and `POST /api/recursive/diff`.

The local scaffold generator is not the original GraphRAG RecursiveAgentEngine.
There is no LLM, recursive tool execution, automatic test/improve/deploy loop,
or live recursive-agent instruction. `/api/recursive/instruct` and
`/api/recursive/instruct-offline` return an explicit 501 unsupported response.
`verify` checks scaffold files, digests, and conditional IPP status; `diff`
compares generated scaffold files only. Neither operation runs agent behavior.
The scaffold task is stored as data, never executed or treated as code.

The Rust service enforces selection, topology, task transition, DAG, capacity,
and persistence rules independently of the browser UI. Workspace state and
chat are stored locally; the `EventBus` is process-local and is not durable
audit evidence.

## 5. CLI validation and local demo

The validation and primitive demo commands remain available:

```powershell
cargo run -- validate-ipp ..\multi_agent_construct_methodologies\examples\multi_agent_node.ipp.json
cargo run -- validate-workflow ..\multi_agent_construct_methodologies\examples\parallel_research_workflow.json --agents source_analyst,policy_analyst,synthesizer
cargo run -- demo
```

Review an IPP `conditional` result as non-activated. It means the declaration
passed available checks but does not bind Objects, Executors, transports,
supervision, profile evidence, or durable audit storage. The demo uses local
echo handlers and makes no network requests.

## 6. Protocol, source, and integration boundary

- IPP v0.3.0 is the protocol source. The tool validates the core schema,
  channel/edge references, endpoint direction, unique IDs, flow modes,
  callback return routes, timeout values, zero external minima, and exact
  declared payload-schema compatibility.
- The runtime uses per-agent bounded queues, a shared concurrency limit,
  resolved-topology-gated dispatch, identity-bound `AgentContext`, persistent
  local social state, and bounded responder guards.
- The standalone portal handler is **not** an LLM or external agent provider.
  It returns an explicit local acknowledgement, never claims substantive work
  is complete, and requires human settlement.
- Recursive generation is a deterministic Rust scaffold operation only. It
  creates unique new files, rejects an existing `agent_aN`, validates the
  generated IPP declaration, and records the request and digests. It does not
  construct/activate an IPP node, compile/run the generated crate from the
  service, call the recursive code, or enable autonomous self-improvement.
- The separate research-corpus seeding/extraction/visualization pipeline in
  `general_tools\build_multiagent.py` is intentionally not ported.
- The optional `iws-agent` feature exposes IPP/workflow validation only.
  Central provider registration, central Agent configuration, and capability
  gate changes are outside this Arsenal.
- The requested Arsenal framework path is named `Arsenal_V0.0.3_framework.md`,
  while its heading and version log identify it as 0.0.2. Its operative
  separation and instruction rules were followed without modifying that
  source document.

Rust 2024 and Cargo are required. No Python/Conda environment is needed; see
`multi_agent_construct_tools\README.md` for build, test, API, and data-path
details.
