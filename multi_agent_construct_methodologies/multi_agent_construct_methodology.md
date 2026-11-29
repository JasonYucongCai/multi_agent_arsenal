# Multi-Agent Construction Methodology

## 1. Scope and provenance

This methodology adapts the multi-agent runtime patterns observed in the
read-only source checkout
`D:\Deepin\Programming\20260720 GraphRAG`. It uses the source's in-memory
sequenced event bus, one queued runtime per agent, shared concurrency control,
topology-gated dispatch, trigger-based workflow templates, and bounded
message-driven replies as design evidence. It does not copy or execute the
Python implementation.

The source files inspected were:

- `ManyAgents\swarm\bus.py` — append-only in-memory events with sequence
  cursors and live reads.
- `ManyAgents\swarm\runtime.py` — a task queue and worker per agent; agent
  execution and completion reporting pass through IPP nodes.
- `ManyAgents\swarm\swarm.py` — shared concurrency, selected-agent dispatch,
  resolved-topology gating, and workflow trigger coordination.
- `ManyAgents\swarm\responder.py` — inbox polling, idle-only replies, and
  per-conversation and broadcast response caps.
- `ManyAgents\swarm\agent_ipp.py` — per-agent Object/Executor construction by
  the Constructor against a shared graph context.
- `ManyAgents\swarm\templates.py` — template bounds, endpoint checks,
  duplicate-edge rejection, and DAG validation.
- `recursive_agents\README.md`, `bootstrap.py`, and
  `recursive_agent_module\IPP_object.py` — a distinct recursive chain where an
  agent's own toolkit generates, constructs, evaluates, tests, improves, and
  deploys the next agent; `ui\static\recursiveagent.js` exposes chain,
  instruction, verification, trace, report, and diff panels.
- `general_tools\build_multiagent.py` — a resumable paper-to-knowledge-graph
  and notes pipeline. Its arXiv download, extraction, graph database, and
  visualization pipeline are not part of this arsenal.

## 2. Information contract

IPP v0.3.0 is the protocol source. The tool crate validates the full core
JSON Schema and then checks construction-time references and endpoint
compatibility. Ports retain `core_flow`, `accommodation`, and
`template.schema`; no concrete external partner is added to the declaration.
Both external edge minima remain zero.

The Constructor report is deliberately `conditional` and never activates a
node. An IPP declaration does not bind an Object handler, Executor runtime,
transport, durable audit store, or live graph context. Construction status is
not promoted to `constructed` until a host discharges those obligations.
External topology stays open when no `GraphContext` is supplied.

## 3. Agent runtime and ownership

Each registered agent receives its own worker, bounded task queue, and injected
`AgentHandler`. A shared semaphore limits concurrent handler calls. The
dispatcher accepts work only when the agent's qualified `(node_id,
channel_id)` is present in the Constructor-resolved `ResolvedTopology`.
An agent handler receives its own identity-bound `AgentContext`; it exchanges
messages through the shared `MessageHub` and emits sequenced events, not direct
references to another agent's private state.

The completion channel is also bounded. Consumers can receive results
incrementally or call `shutdown` to drain outstanding completions. `Drop`
drains workers but reports unread completions that it must discard.

The standalone service seeds 20 local profiles, persists team templates,
topology, settings, goals, tasks, history, inbox cursors, and bounded agent
memory, and uses the same worker pool for task, instruction, and responder
receipts. A selected team is an explicit committed choice; no active team is
assumed on a new workspace. Successful local handler output transitions a task
to `needs_input`, not `completed`. In DAG runs, a success trigger advances only
after a human marks the parent task complete; failure and always triggers
follow their declared task outcomes.

The `EventBus` is append-only while events are retained, assigns monotonically
increasing sequence numbers, supports cursor reads, and hash-chains each event.
Its history is bounded and in-memory. A cursor older than the retained history
is rejected rather than silently returning a partial stream. The chain is
tamper-evident for retained records; it is not a durable or externally anchored
audit store. Runtime audit events contain an output byte count and SHA-256
digest, not the handler's raw output; the typed completion channel carries the
result to its caller.

## 4. Communication and reply bounds

An agent may send a direct message, broadcast to registered agents, or post to
the shared board. Messages have unique IDs, optional goal identity, and a
bounded retained history persisted in the workspace's JSONL chat log. A
monotonic sequence file preserves message IDs after a history clear or restart.
Each recipient reads its own direct messages and messages addressed to the
agent group or board; read cursors and agent memory are persisted in the
workspace document.

`ReplyGuard` requires the recipient to be idle, suppresses self and
system-tagged messages, admits a response at most once per recipient/message,
and carries bounded `reply-depth:N` metadata across agent-to-agent relays.
Operator messages begin a fresh reply chain; system-tagged portal replies do
not trigger another responder. Broadcast responders are capped per message.
The portal's optional social responder schedules a deterministic local
acknowledgement only; it does not produce substantive model output. Its
configured social capacity and reply policy bound which broadcast messages
receive acknowledgements and how many agents may respond.

## 5. Workflow construction

Workflow templates have a bounded agent list and edge count, unique selected
agents, known endpoints, unique directed edges, valid trigger values, and an
acyclic trigger graph. The validator returns stable topological batches for
parallel-ready steps. The portal stores these templates, validates them
against the registered roster, and rejects selected agents that are not in the
resolved topology.

`WorkflowCoordinator` models the task-level trigger state machine. A target
becomes ready only after all parent steps settle and every incoming trigger is
met. A target is skipped when a parent settles but its trigger condition fails;
an `always` edge runs after success or failure, not after a skipped parent.
The portal maps local handler results to `needs_input`, so the operator must
settle the task as completed or failed before the coordinator advances. This
also ensures bounded predecessor receipts are added to downstream task
instructions after settlement. This task graph is distinct from IPP's
port-level DAG and says nothing about handler-inclusive liveness or deadlock
freedom.

## 6. IPP flow control and settlement

The four IPP modes remain distinct:

| Mode | Wait scope | Result handling |
| --- | --- | --- |
| `blocking` | Executor-scoped | Waits for completion, fault, cancellation, or finite timeout. |
| `non_blocking` | None | Dispatches and continues; no application result is expected. |
| `callback` | None | Requires a validated source-input return route; completion is a new guarded invocation. |
| `request_scoped` | One request | Stores a correlation record so unrelated Executor work can proceed. |

`RequestLedger` enforces local correlation uniqueness, bounded active
admission, legal state transitions, finite monotonic deadlines, at-most-once
terminal settlement, and explicit duplicate/late-result audit events. It does
not retain a worker or lock while a request is pending. A local timeout does
not prove that remote work stopped, and local settlement does not claim
end-to-end exactly-once execution.

## 7. Data files and limits

- `ipp_v0.3.0_core.schema.json` is the core schema derived from IPP v0.3.0
  Section 9.1; semantic reference and R1-R8 checks supplement schema
  validation.
- `examples\multi_agent_node.ipp.json` demonstrates four local channels and
  internal edges. It intentionally declares no external partner.
- `examples\parallel_research_workflow.json` demonstrates two parallel
  prerequisite agents and a success-triggered synthesizer.

The standalone API serves the bundled IWS representation from a loopback-only
HTTP listener and exposes teams, topology, goals/tasks, chat, inboxes, memory,
settings, status, and bounded polling of process events. The workspace JSON
and chat JSONL files are local persistent state; the event bus, active worker
queues, completion channel, and active workflow state remain process-local.
No remote transport, TLS/authenticated multi-user deployment, LLM/provider
binding, or durable audit anchoring is supplied. The optional `iws-agent`
feature implements the IWS `ToolProvider` validation surface only; central
provider registration and capability-gate changes are outside the permitted
folder scope.

## 8. Recursive-agent scaffold boundary

The source GraphRAG Recursive Agent is a separate system from the ManyAgents
swarm. Its bootstrap first builds `agent_a1`; the recursive agent then uses its
own toolkit to plan, generate, construct, evaluate, test, improve, and deploy
`agent_a2`, and a later child can repeat the sequence. Its UI also exposes
recursive chat, verification, process trace, construction reports, and
agent-to-agent diff.

This Arsenal does not include that engine, toolkit, code-writing agent, or
LLM binding. The IWS Recursive Generation view therefore exposes a distinct
local Rust scaffold operation instead of routing the request to `/api/swarm/start`.
It derives the next `agent_aN` ID from a selected parent, validates task
length and uniqueness, writes a new Rust library plus a scaffold-only manifest
and cloned IPP v0.3.0 declaration under
`multi_agent_construct_tools\runtime\recursive_agents`, validates that IPP
declaration, and appends an audit record with task/IPP/scaffold digests. The
task/specification is stored as manifest data; it is not interpreted to
generate task-specific code or executed. The generated Rust crate is not
activated or automatically executed. Live recursive-agent instruction
endpoints return an explicit unsupported response;
static scaffold verification checks the source digest and IPP status, and
scaffold diff compares generated files without executing them. Evaluation of
agent behavior, testing, improvement, recursive chat, trace, and deployment
remain unavailable until a separate agent engine/provider is installed.
