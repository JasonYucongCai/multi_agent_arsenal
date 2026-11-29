# Multi-Agent Construct Representation

The IWS portal is served by the Rust Arsenal runtime; open it with:

```powershell
Set-Location IWS_Aresenal\multi_agent_constract\multi_agent_construct_tools
cargo run -- serve
```

Then browse to `http://127.0.0.1:8844`. The server binds to loopback only and
serves the local assets in this folder. The browser uses same-origin JSON
requests for the standalone Rust API; it makes no external API calls.

Opening `index.html` directly with a `file://` URL displays the styled,
read-only connection guide. It does not attempt file-protocol API requests or
pretend that example data is live.

The representation covers Agent Stage, saved/committed team selection, the
20-agent roster, goals/tasks/history, topology and workflow template editing,
settings, global and direct chat, inbox/read state, agent memory, process
events, and live polling. The responsive dark IWS command-center layout adds
quick search, refresh, and live status cards. A successful local handler
receipt remains
`needs_input` until an operator settles the task.

The Recursive Generation view and Agent Stage one-click action share the
Rust `POST /api/recursive/generate` route. They derive the next `agent_aN`
from the selected parent and create a local Rust/IPP scaffold with an audit
record. The manual task field is stored in the manifest but is never executed
as an LLM prompt. The page can statically verify scaffold hashes/IPP status and
compare artifact files. Live/offline recursive-agent instructions, chat, and
runtime traces are unavailable because the recursive engine/provider is not
installed.

The former offline report-import view is not the active portal. IPP and
workflow JSON validation reports remain available through the CLI; their
digests are evidence from the Rust generator and are not independently
authenticated by this UI.
