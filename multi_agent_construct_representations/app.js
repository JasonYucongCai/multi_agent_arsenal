"use strict";

const $ = (selector, root = document) => root.querySelector(selector);
const MAX_CHAT_ITEMS = 300;
const IS_STATIC_PREVIEW = location.protocol === "file:"
  || location.hostname === "browser-preview-local.localhost";
const DEFAULT_RECURSIVE_TASK = "Prepare a local Rust and IPP v0.3.0 scaffold for agent_a2. Do not claim autonomous execution or deployment; mark it for human review.";
const VIEW_COPY = {
  stage: ["Agent stage", "Commit an explicit team, coordinate bounded local workers, and inspect live communication."],
  agents: ["Many agents", "Inspect the roster, agent process status, and send directed instructions."],
  data: ["Goals and tasks", "Track goal folders, task assignment, human review, and workflow history."],
  structure: ["Agent structure", "Configure resolved IPP routes and saved team DAGs with explicit trigger edges."],
  recursive: ["Recursive generation", "Create a reviewable Rust and IPP scaffold; autonomous recursive execution is not installed."],
  settings: ["Settings", "Adjust local concurrency and bounded social response behavior."],
};

const state = {
  connected: false,
  agents: [],
  teams: [],
  activeTeam: { team_id: null, agent_ids: [] },
  draftTeamId: null,
  draftAgentIds: [],
  topology: [],
  goals: [],
  selectedGoalId: null,
  selectedGoal: null,
  selectedAgentId: null,
  settings: null,
  messages: [],
  messageCursor: 0,
  events: [],
  eventCursor: 0,
  inbox: [],
  activeRuns: [],
  editingTeamId: null,
  pollingStarted: false,
  recursiveStatus: null,
};

let pollBusy = false;
let lastStatusRefresh = 0;
let lastRightPanelRefresh = 0;
let lastRecursiveRefresh = 0;

function setStatus(message, kind = "") {
  const status = $("#live-status");
  status.textContent = message;
  status.className = `live-status${kind ? ` is-${kind}` : ""}`;
}

function setConnection(connected) {
  state.connected = connected;
  $("#connection-label").textContent = connected ? "Local runtime connected" : "Runtime unavailable";
  $("#connection-dot").classList.toggle("is-offline", !connected);
  $("#topbar-connection-label").textContent = connected
    ? "Local API online"
    : IS_STATIC_PREVIEW ? "Static preview" : "Runtime unavailable";
  $("#topbar-connection-dot").classList.toggle("is-offline", !connected);
  updateStartButton();
}

function makeError(message, status = 0, code = "") {
  const error = new Error(message);
  error.status = status;
  error.code = code;
  return error;
}

async function api(path, { method = "GET", body } = {}) {
  const options = {
    method,
    headers: { Accept: "application/json" },
    cache: "no-store",
  };
  if (body !== undefined) {
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw makeError("Could not reach the local Rust service.", 0, "network_error");
  }
  const source = await response.text();
  let payload = {};
  if (source) {
    try {
      payload = JSON.parse(source);
    } catch {
      throw makeError(`The local service returned invalid JSON (${response.status}).`, response.status);
    }
  }
  if (!response.ok) {
    const detail = payload.error || {};
    throw makeError(
      detail.message || `Local service request failed (${response.status}).`,
      response.status,
      detail.code || "",
    );
  }
  return payload;
}

function appendEmpty(list, message) {
  const item = document.createElement("li");
  item.className = "empty-record";
  item.textContent = message;
  list.append(item);
}

function clearList(selector) {
  $(selector).replaceChildren();
}

function addOption(select, value, label) {
  const option = document.createElement("option");
  option.value = value;
  option.textContent = label;
  select.append(option);
  return option;
}

function replaceOptions(select, items, selected = "", placeholder = null) {
  select.replaceChildren();
  if (placeholder) addOption(select, "", placeholder);
  for (const item of items) addOption(select, item.value, item.label);
  if (items.some((item) => item.value === selected)) select.value = selected;
  else if (placeholder) select.value = "";
}

function createFieldLabel(text, input) {
  const label = document.createElement("label");
  label.className = "check-item";
  const checkbox = document.createElement("input");
  checkbox.type = "checkbox";
  checkbox.value = input.value;
  checkbox.name = input.name;
  checkbox.checked = Boolean(input.checked);
  checkbox.disabled = Boolean(input.disabled);
  const copy = document.createElement("span");
  copy.textContent = text;
  label.append(checkbox, copy);
  return label;
}

function renderCheckList(container, agents, selectedIds, name, { routedOnly = false } = {}) {
  const selected = new Set(selectedIds);
  container.replaceChildren();
  if (agents.length === 0) {
    appendEmpty(container, "The agent roster is not available.");
    return;
  }
  for (const agent of agents) {
    const checkbox = {
      value: agent.agent_id,
      name,
      checked: selected.has(agent.agent_id),
      disabled: false,
    };
    const suffix = routedOnly && !agent.in_topology ? " · no resolved route" : ` · ${agent.role}`;
    container.append(createFieldLabel(`${agent.name}${suffix}`, checkbox));
  }
}

function checkedIds(container) {
  return Array.from(container.querySelectorAll('input[type="checkbox"]:checked'))
    .map((input) => input.value);
}

function sameIds(left, right) {
  if (left.length !== right.length) return false;
  const a = [...left].sort();
  const b = [...right].sort();
  return a.every((value, index) => value === b[index]);
}

function draftIsCommitted() {
  return state.activeTeam.agent_ids.length > 0
    && state.draftTeamId === state.activeTeam.team_id
    && sameIds(state.draftAgentIds, state.activeTeam.agent_ids);
}

function updateStartButton() {
  const button = $("#start-swarm");
  if (!button) return;
  button.disabled = !state.connected || !draftIsCommitted();
  $("#run-message").textContent = !state.activeTeam.agent_ids.length
    ? "Commit one or more agents before starting."
    : draftIsCommitted()
      ? "Only the committed selection will be dispatched."
      : "Selection has changed; commit it before starting.";
}

function setView(viewName) {
  const copy = VIEW_COPY[viewName] || VIEW_COPY.stage;
  $("#page-title").textContent = copy[0];
  $("#page-description").textContent = copy[1];
  document.querySelectorAll("[data-view-panel]").forEach((panel) => {
    panel.hidden = panel.dataset.viewPanel !== viewName;
  });
  document.querySelectorAll(".session-item[data-view]").forEach((button) => {
    button.classList.toggle("is-active", button.dataset.view === viewName);
  });
}

function selectedAgent() {
  return state.agents.find((agent) => agent.agent_id === state.selectedAgentId) || null;
}

function renderAgentCard(agent) {
  const card = document.createElement("article");
  card.className = "agent-card";
  card.dataset.status = agent.status;
  const top = document.createElement("div");
  top.className = "agent-card-top";
  const initials = document.createElement("span");
  initials.className = "agent-avatar";
  initials.textContent = agent.name.slice(0, 1).toUpperCase();
  const status = document.createElement("span");
  status.className = "badge";
  status.dataset.status = agent.status;
  status.textContent = agent.status.replaceAll("_", " ");
  top.append(initials, status);
  const name = document.createElement("h3");
  name.textContent = agent.name;
  const id = document.createElement("p");
  id.className = "agent-id";
  id.textContent = agent.agent_id;
  const role = document.createElement("p");
  role.className = "record-meta";
  role.textContent = `${agent.role}${agent.in_topology ? " · routed" : " · no route"}`;
  const activity = document.createElement("p");
  activity.className = "record-detail";
  activity.textContent = agent.current_task || agent.last_activity || agent.bio;
  const choose = document.createElement("button");
  choose.className = "text-button";
  choose.type = "button";
  choose.dataset.agentSelect = agent.agent_id;
  choose.textContent = "Open agent workspace";
  card.append(top, name, id, role, activity, choose);
  return card;
}

function renderAgentCards() {
  const stage = $("#stage-agent-grid");
  const full = $("#full-agent-grid");
  const cards = state.agents.map(renderAgentCard);
  stage.replaceChildren(...cards.map((card) => card.cloneNode(true)));
  full.replaceChildren(...cards);
  $("#roster-count").textContent = `${state.agents.length} agents`;
  renderAgentSelectors();
  renderTeamSelection();
  renderTopology();
}

function renderAgentSelectors() {
  const allOptions = state.agents.map((agent) => ({
    value: agent.agent_id,
    label: `${agent.name} · ${agent.role}${agent.in_topology ? "" : " (no route)"}`,
  }));
  const routedOptions = state.agents
    .filter((agent) => agent.in_topology)
    .map((agent) => ({ value: agent.agent_id, label: `${agent.name} · ${agent.role}` }));
  for (const selector of ["#selected-agent", "#instruction-agent", "#new-task-assignee"]) {
    const element = $(selector);
    const selected = selector === "#selected-agent"
      ? state.selectedAgentId || ""
      : element.value;
    const options = selector === "#selected-agent" ? allOptions : routedOptions;
    replaceOptions(element, options, selected, selector === "#selected-agent" ? null : "Choose a routed agent");
  }
  if (!state.selectedAgentId && state.agents.length) {
    state.selectedAgentId = state.agents[0].agent_id;
    $("#selected-agent").value = state.selectedAgentId;
  }
}

function renderTeamSelection() {
  const options = state.teams.map((team) => ({ value: team.id, label: team.name }));
  replaceOptions($("#team-select"), options, state.draftTeamId || "", "Manual selection");
  renderCheckList(
    $("#stage-members"),
    state.agents,
    state.draftAgentIds,
    "stage-agent",
    { routedOnly: true },
  );
  $("#selection-count").textContent = `${state.draftAgentIds.length} selected`;
  if (!state.activeTeam.agent_ids.length) {
    $("#active-team-label").textContent = "No team committed";
    $("#active-team-note").textContent = "An empty selection never expands to all agents.";
  } else {
    const name = state.activeTeam.team_id
      ? state.teams.find((team) => team.id === state.activeTeam.team_id)?.name || state.activeTeam.team_id
      : "Manual selection";
    $("#active-team-label").textContent = name;
    $("#active-team-note").textContent = `${state.activeTeam.agent_ids.length} explicitly committed agent(s).`;
  }
  updateStartButton();
}

function renderTopology() {
  const selected = new Set(state.topology);
  $("#topology-count").textContent = `${state.topology.length} routes`;
  const container = $("#topology-members");
  container.replaceChildren();
  if (!state.agents.length) {
    appendEmpty(container, "The agent roster is not available.");
    return;
  }
  for (const agent of state.agents) {
    container.append(createFieldLabel(`${agent.name} · ${agent.role}`, {
      value: agent.agent_id,
      name: "topology-agent",
      checked: selected.has(agent.agent_id),
    }));
  }
}

function renderTeamList() {
  const list = $("#team-list");
  list.replaceChildren();
  $("#team-count").textContent = `${state.teams.length} templates`;
  if (!state.teams.length) {
    appendEmpty(list, "No saved team templates.");
    return;
  }
  for (const team of state.teams) {
    const button = document.createElement("button");
    button.className = `team-item${state.editingTeamId === team.id ? " is-selected" : ""}`;
    button.type = "button";
    button.dataset.teamEdit = team.id;
    const name = document.createElement("strong");
    name.textContent = team.name;
    const meta = document.createElement("span");
    meta.textContent = `${team.agents.length} agents · ${team.edges.length} trigger edge(s)`;
    button.append(name, meta);
    list.append(button);
  }
}

function renderGoalList() {
  const list = $("#goal-list");
  list.replaceChildren();
  if (!state.goals.length) {
    appendEmpty(list, "No goals yet. Create a goal folder to begin.");
  }
  for (const goal of state.goals) {
    const button = document.createElement("button");
    button.className = `goal-item${goal.goal_id === state.selectedGoalId ? " is-selected" : ""}`;
    button.type = "button";
    button.dataset.goalSelect = goal.goal_id;
    const heading = document.createElement("span");
    heading.className = "goal-item-heading";
    const title = document.createElement("strong");
    title.textContent = goal.title;
    const status = document.createElement("span");
    status.className = "badge";
    status.dataset.status = goal.status.toLowerCase();
    status.textContent = goal.status.toLowerCase();
    heading.append(title, status);
    const meta = document.createElement("span");
    meta.textContent = `${goal.task_count} task(s) · ${goal.goal_id}`;
    button.append(heading, meta);
    list.append(button);
  }
}

function updateGoalSelects() {
  const openGoals = state.goals
    .filter((goal) => goal.status === "Open")
    .map((goal) => ({ value: goal.goal_id, label: goal.title }));
  const selectorConfig = [
    ["#run-goal-select", "Create a new goal"],
    ["#global-chat-goal", "No goal scope"],
    ["#direct-chat-goal", "No goal scope"],
    ["#instruction-goal", "Portal instructions"],
  ];
  for (const [selector, placeholder] of selectorConfig) {
    const element = $(selector);
    const selected = element.value;
    replaceOptions(element, openGoals, selected, placeholder);
  }
}

function renderSwarmStatus(status) {
  $("#status-running").textContent = String(status.running);
  $("#status-needs-input").textContent = String(status.needs_input);
  $("#status-done").textContent = String(status.done);
  $("#status-total").textContent = String(status.total);
  state.agents = status.agents || state.agents;
  renderAgentCards();
}

function renderRuns(runs) {
  state.activeRuns = runs || [];
  $("#run-count").textContent = `${state.activeRuns.length} active run(s)`;
  const list = $("#active-runs");
  list.replaceChildren();
  if (!state.activeRuns.length) {
    appendEmpty(list, "No active workflow runs.");
    return;
  }
  for (const run of state.activeRuns) {
    const row = document.createElement("article");
    row.className = "run-item";
    const title = document.createElement("strong");
    title.textContent = `Run ${run.run_id}`;
    const meta = document.createElement("span");
    meta.textContent = `Goal ${run.goal_id} · ${run.agents_pending.length} agent(s) pending${run.stopping ? " · stopping" : ""}`;
    const states = document.createElement("p");
    states.className = "record-meta";
    const stateEntries = Object.entries(run.workflow_states || {});
    states.textContent = stateEntries.length
      ? stateEntries.map(([agent, step]) => `${agent}: ${step.toLowerCase()}`).join(" · ")
      : "Parallel task run";
    row.append(title, meta, states);
    list.append(row);
  }
}

function renderMessages() {
  const global = state.messages.filter((message) => message.kind !== "direct_message");
  const agentId = state.selectedAgentId;
  const direct = state.messages.filter((message) => (
    message.author_agent_id === agentId || message.to_agent_id === agentId
  ));
  renderChatList($("#global-chat-list"), global, "No shared-channel messages yet.");
  renderChatList($("#direct-chat-list"), direct, agentId ? "No messages for this agent yet." : "Select an agent.");
  $("#global-chat-count").textContent = `${global.length} messages`;
  $("#direct-chat-count").textContent = String(direct.length);
}

function renderChatList(container, messages, emptyText) {
  container.replaceChildren();
  if (!messages.length) {
    appendEmpty(container, emptyText);
    return;
  }
  for (const message of messages.slice(-MAX_CHAT_ITEMS)) {
    const item = document.createElement("article");
    item.className = `chat-message${message.author_agent_id === "user" ? " from-user" : ""}`;
    const heading = document.createElement("div");
    heading.className = "chat-message-heading";
    const author = document.createElement("strong");
    author.textContent = message.author_agent_id === "user"
      ? "You"
      : (state.agents.find((agent) => agent.agent_id === message.author_agent_id)?.name || message.author_agent_id);
    const time = document.createElement("time");
    time.dateTime = new Date(message.timestamp_unix_ms).toISOString();
    time.textContent = new Date(message.timestamp_unix_ms).toLocaleTimeString([], {
      hour: "2-digit",
      minute: "2-digit",
    });
    heading.append(author, time);
    const body = document.createElement("p");
    body.textContent = message.text;
    const meta = document.createElement("span");
    meta.className = "chat-meta";
    meta.textContent = `${message.kind.replaceAll("_", " ")} · to ${message.to_agent_id}${message.goal_id ? ` · ${message.goal_id}` : ""}`;
    item.append(heading, body, meta);
    container.append(item);
  }
  container.scrollTop = container.scrollHeight;
}

function renderEvents() {
  const container = $("#process-events");
  container.replaceChildren();
  const agentId = state.selectedAgentId;
  const events = state.events.filter((event) => (
    !agentId || event.agent_id === agentId || event.agent_id === "portal"
  )).slice(-80).reverse();
  $("#event-count").textContent = String(events.length);
  if (!events.length) {
    appendEmpty(container, "Waiting for agent process activity.");
    return;
  }
  for (const event of events) {
    const item = document.createElement("article");
    item.className = "timeline-item";
    const title = document.createElement("strong");
    title.textContent = event.event_type.replaceAll("_", " ");
    const meta = document.createElement("span");
    meta.textContent = `${event.agent_id} · #${event.seq}`;
    item.append(title, meta);
    container.append(item);
  }
}

function renderMemory(entries) {
  const list = $("#agent-memory");
  list.replaceChildren();
  $("#memory-count").textContent = String(entries.length);
  if (!entries.length) {
    appendEmpty(list, "No persisted memory entries for this agent.");
    return;
  }
  for (const entry of entries.slice(-50).reverse()) {
    const item = document.createElement("article");
    item.className = "timeline-item";
    const title = document.createElement("strong");
    title.textContent = entry.kind.replaceAll("_", " ");
    const text = document.createElement("p");
    text.textContent = entry.text;
    const meta = document.createElement("span");
    meta.textContent = [entry.goal_id, entry.task_id].filter(Boolean).join(" · ") || "global";
    item.append(title, text, meta);
    list.append(item);
  }
}

function renderInbox(inbox) {
  state.inbox = inbox.messages || [];
  const list = $("#agent-inbox");
  list.replaceChildren();
  $("#inbox-count").textContent = `${inbox.unread_count || 0} unread`;
  $("#mark-inbox-read").disabled = state.inbox.length === 0;
  if (!state.inbox.length) {
    appendEmpty(list, "Inbox is clear.");
    return;
  }
  for (const message of state.inbox.slice(-60).reverse()) {
    const item = document.createElement("article");
    item.className = "timeline-item";
    const title = document.createElement("strong");
    title.textContent = message.author_agent_id;
    const text = document.createElement("p");
    text.textContent = message.text;
    const meta = document.createElement("span");
    meta.textContent = `#${message.message_id} · ${message.kind.replaceAll("_", " ")}`;
    item.append(title, text, meta);
    list.append(item);
  }
}

function renderGoalDetail(goal, history) {
  state.selectedGoal = goal;
  $("#selected-goal-title").textContent = goal.title;
  $("#selected-goal-description").textContent = `${goal.description || "No description"} · ${goal.status.toLowerCase()} · ${goal.goal_id}`;
  $("#archive-goal").disabled = goal.status !== "Open";
  $("#task-create-form").hidden = goal.status !== "Open";
  renderTasks(Object.values(goal.tasks || {}));
  renderHistory(history);
  renderGoalList();
}

function renderTasks(tasks) {
  const list = $("#task-list");
  list.replaceChildren();
  const dependencies = $("#new-task-dependencies");
  dependencies.replaceChildren();
  const tasksById = [...tasks].sort((a, b) => a.created_at_unix_ms - b.created_at_unix_ms);
  for (const task of tasksById) {
    addOption(dependencies, task.task_id, `${task.title} · ${task.task_id}`);
  }
  if (!tasksById.length) {
    appendEmpty(list, "This goal has no tasks yet.");
    return;
  }
  for (const task of tasksById) {
    const card = document.createElement("article");
    card.className = "task-item";
    const heading = document.createElement("div");
    heading.className = "task-heading";
    const title = document.createElement("strong");
    title.textContent = task.title;
    const badge = document.createElement("span");
    badge.className = "badge";
    badge.dataset.status = task.status;
    badge.textContent = task.status.replaceAll("_", " ");
    heading.append(title, badge);
    const description = document.createElement("p");
    description.className = "record-detail";
    description.textContent = task.description || "No task description.";
    const meta = document.createElement("p");
    meta.className = "record-meta";
    meta.textContent = `Assigned to ${task.assignee_agent_id || "unassigned"}${task.depends_on.length ? ` · depends on ${task.depends_on.join(", ")}` : ""}`;
    card.append(heading, description, meta);
    if (task.notes?.length) {
      const note = document.createElement("p");
      note.className = "task-note";
      note.textContent = task.notes[task.notes.length - 1];
      card.append(note);
    }
    const controls = document.createElement("div");
    controls.className = "task-controls";
    const assignee = document.createElement("select");
    assignee.className = "task-assignee";
    assignee.dataset.taskAssignee = task.task_id;
    replaceOptions(
      assignee,
      state.agents.map((agent) => ({ value: agent.agent_id, label: agent.name })),
      task.assignee_agent_id,
      "Choose assignee",
    );
    const assign = document.createElement("button");
    assign.className = "text-button";
    assign.type = "button";
    assign.dataset.taskAssign = task.task_id;
    assign.textContent = "Assign";
    controls.append(assignee, assign);
    if (task.status === "submitted" || task.status === "needs_input") {
      const dispatch = document.createElement("button");
      dispatch.className = "text-button";
      dispatch.type = "button";
      dispatch.dataset.taskDispatch = task.task_id;
      dispatch.textContent = task.status === "needs_input" ? "Retry locally" : "Dispatch";
      controls.append(dispatch);
    }
    if (task.status === "needs_input") {
      const complete = document.createElement("button");
      complete.className = "text-button";
      complete.type = "button";
      complete.dataset.taskComplete = task.task_id;
      complete.textContent = "Mark reviewed";
      controls.append(complete);
      const fail = document.createElement("button");
      fail.className = "text-button danger-text";
      fail.type = "button";
      fail.dataset.taskFail = task.task_id;
      fail.textContent = "Mark failed";
      controls.append(fail);
    }
    if (["submitted", "processing", "needs_input"].includes(task.status)) {
      const cancel = document.createElement("button");
      cancel.className = "text-button danger-text";
      cancel.type = "button";
      cancel.dataset.taskCancel = task.task_id;
      cancel.textContent = "Cancel";
      controls.append(cancel);
    }
    card.append(controls);
    list.append(card);
  }
}

function renderHistory(events) {
  const list = $("#goal-history");
  list.replaceChildren();
  const history = events || [];
  $("#history-count").textContent = `${history.length} events`;
  if (!history.length) {
    appendEmpty(list, "No goal history is available.");
    return;
  }
  for (const event of history.slice(-100).reverse()) {
    const item = document.createElement("article");
    item.className = "timeline-item";
    const title = document.createElement("strong");
    title.textContent = event.kind.replaceAll("_", " ");
    const detail = document.createElement("p");
    detail.textContent = event.text;
    const meta = document.createElement("span");
    meta.textContent = `${event.agent_id}${event.task_id ? ` · ${event.task_id}` : ""} · ${new Date(event.timestamp_unix_ms).toLocaleString()}`;
    item.append(title, detail, meta);
    list.append(item);
  }
}

function renderTeamValidation(errors = []) {
  const list = $("#team-validation-errors");
  list.replaceChildren();
  for (const error of errors) {
    const item = document.createElement("li");
    item.textContent = error;
    list.append(item);
  }
}

function makeEdgeRow(edge = {}) {
  const row = document.createElement("div");
  row.className = "edge-row";
  const members = checkedIds($("#team-editor-members"));
  const options = members.length
    ? members.map((id) => ({ value: id, label: state.agents.find((agent) => agent.agent_id === id)?.name || id }))
    : [];
  const from = document.createElement("select");
  from.className = "edge-from";
  replaceOptions(from, options, edge.from || "", "From agent");
  const to = document.createElement("select");
  to.className = "edge-to";
  replaceOptions(to, options, edge.to || "", "To agent");
  const trigger = document.createElement("select");
  trigger.className = "edge-trigger";
  replaceOptions(
    trigger,
    [
      { value: "success", label: "On success" },
      { value: "failure", label: "On failure" },
      { value: "always", label: "Always" },
    ],
    edge.trigger || "success",
  );
  const remove = document.createElement("button");
  remove.className = "text-button danger-text";
  remove.type = "button";
  remove.dataset.removeEdge = "true";
  remove.textContent = "Remove";
  row.append(from, to, trigger, remove);
  return row;
}

function renderTeamEditor(team = null) {
  state.editingTeamId = team?.id || null;
  $("#team-editor-title").textContent = team ? `Edit ${team.name}` : "Create a team template";
  $("#team-id").value = team?.id || "";
  $("#team-id").readOnly = Boolean(team?.id === "parallel");
  $("#team-name").value = team?.name || "";
  $("#team-name").readOnly = Boolean(team?.id === "parallel");
  renderCheckList(
    $("#team-editor-members"),
    state.agents,
    team?.agents || [],
    "team-agent",
  );
  if (team?.id === "parallel") {
    $("#team-editor-members").querySelectorAll('input[type="checkbox"]').forEach((input) => {
      input.disabled = true;
    });
  }
  $("#edge-list").replaceChildren(...(team?.edges || []).map(makeEdgeRow));
  const readonly = team?.id === "parallel";
  $("#delete-team").disabled = !team || readonly;
  $("#team-form").querySelectorAll("button[type=submit], #add-edge").forEach((button) => {
    button.disabled = readonly;
  });
  renderTeamList();
  renderTeamValidation();
}

function readEdges() {
  return Array.from($("#edge-list").querySelectorAll(".edge-row"))
    .map((row) => ({
      from: $(".edge-from", row).value,
      to: $(".edge-to", row).value,
      trigger: $(".edge-trigger", row).value,
    }));
}

function renderSettings(settings) {
  state.settings = settings;
  $("#setting-concurrency").value = settings.max_concurrent;
  $("#setting-reply-rounds").value = settings.max_reply_rounds;
  $("#setting-broadcast-cap").value = settings.max_broadcast_responders;
  $("#setting-social-responder").checked = settings.social_responder;
}

function recursiveLevel(agentId) {
  const match = /^agent_a([1-9]\d*)$/.exec(agentId || "");
  return match ? Number(match[1]) : null;
}

function nextRecursiveId(agentId) {
  const level = recursiveLevel(agentId);
  return level === null ? "" : `agent_a${level + 1}`;
}

function renderRecursiveStatus(status) {
  state.recursiveStatus = status;
  const available = status.available === true && status.generator === "deterministic_rust_scaffold";
  const label = available ? "Local scaffold available" : "Generation unavailable";
  for (const selector of ["#recursive-card-status", "#recursive-view-status"]) {
    const badge = $(selector);
    badge.textContent = label;
    badge.dataset.status = available ? "needs_input" : "error";
  }
  $("#recursive-boundary-title").textContent = available
    ? "Scaffold generation is available; agent execution is not."
    : "Recursive generation is unavailable.";
  $("#recursive-generation-reason").textContent = status.reason
    || "No local recursive generator is configured.";
  $("#recursive-chain-count").textContent = `${status.count || 0} scaffolds`;
  $("#recursive-chain-count-label").textContent = `${status.count || 0} agents`;
  $("#recursive-overview-note").textContent = available
    ? "Generated entries are source scaffolds, not running agents."
    : "No recursive chain runtime is installed.";

  const parentSelect = $("#recursive-parent-agent");
  const previousParent = parentSelect.value;
  const parentOptions = [
    { value: "agent_a1", label: status.chain?.some((agent) => agent.agent_id === "agent_a1")
      ? "agent_a1 · scaffold"
      : "agent_a1 · bootstrap parent" },
    ...(status.chain || [])
      .filter((agent) => agent.agent_id !== "agent_a1")
      .map((agent) => ({
        value: agent.agent_id,
        label: `${agent.agent_id} · local scaffold only`,
      })),
  ];
  const desiredParent = parentOptions.some((option) => option.value === previousParent)
    ? previousParent
    : status.default_parent_agent_id || "agent_a1";
  replaceOptions(parentSelect, parentOptions, desiredParent);
  updateRecursiveTarget();
  $("#recursive-quick-summary").textContent =
    `${parentSelect.value} → ${$("#recursive-target-agent").value} · task spec prefilled`;
  const taskField = $("#recursive-task");
  if (!taskField.value.trim()) {
    taskField.value = status.default_task || DEFAULT_RECURSIVE_TASK;
  }

  const chainList = $("#recursive-chain-list");
  chainList.replaceChildren();
  if (!status.chain?.length) {
    appendEmpty(chainList, "No recursive agent scaffolds have been generated in this Arsenal yet.");
  } else {
    for (const agent of status.chain) {
      const card = document.createElement("article");
      card.className = "recursive-chain-item";
      const level = document.createElement("span");
      level.className = "recursive-level";
      level.textContent = String(agent.level).padStart(2, "0");
      const details = document.createElement("div");
      details.className = "recursive-chain-details";
      const title = document.createElement("strong");
      title.textContent = agent.agent_id;
      const meta = document.createElement("span");
      meta.textContent = `Parent ${agent.parent_agent_id} · IPP ${agent.ipp_validation_status} · scaffold only`;
      const path = document.createElement("code");
      path.textContent = `${status.output_area || "runtime\\recursive_agents"}\\${agent.agent_id}`;
      details.append(title, meta, path);
      const badge = document.createElement("span");
      badge.className = "badge";
      badge.dataset.status = "needs_input";
      badge.textContent = "needs review";
      card.append(level, details, badge);
      chainList.append(card);
    }
  }

  const scaffoldOptions = (status.chain || []).map((agent) => ({
    value: agent.agent_id,
    label: `${agent.agent_id} · scaffold only`,
  }));
  const verifySelect = $("#recursive-verify-agent");
  const verifyPrevious = verifySelect.value;
  replaceOptions(verifySelect, scaffoldOptions, verifyPrevious, "Choose scaffold");
  if (!verifySelect.value && scaffoldOptions.length) {
    verifySelect.value = scaffoldOptions[0].value;
  }
  const diffA = $("#recursive-diff-a");
  const diffB = $("#recursive-diff-b");
  const previousA = diffA.value;
  const previousB = diffB.value;
  replaceOptions(diffA, scaffoldOptions, previousA, "Choose first scaffold");
  replaceOptions(diffB, scaffoldOptions, previousB, "Choose second scaffold");
  if (!diffA.value && scaffoldOptions.length) {
    diffA.value = scaffoldOptions[0].value;
  }
  if (scaffoldOptions.length > 1 && (!diffB.value || diffA.value === diffB.value)) {
    diffB.value = scaffoldOptions.find((option) => option.value !== diffA.value)?.value || "";
  }
  $("#recursive-verify-button").disabled = scaffoldOptions.length === 0;
  $("#recursive-diff-button").disabled = scaffoldOptions.length < 2;

  const stages = $("#recursive-generation-stages");
  stages.replaceChildren();
  for (const stage of status.stages || []) {
    const item = document.createElement("article");
    item.className = "recursive-stage";
    item.dataset.stageStatus = stage.status;
    const dot = document.createElement("span");
    dot.className = "recursive-stage-dot";
    const title = document.createElement("strong");
    title.textContent = stage.name;
    const stageStatus = document.createElement("span");
    stageStatus.textContent = stage.status.replaceAll("_", " ");
    item.append(dot, title, stageStatus);
    stages.append(item);
  }
}

function renderRecursiveAudit(audit) {
  const list = $("#recursive-audit-list");
  list.replaceChildren();
  const records = audit.records || [];
  $("#recursive-audit-count").textContent = `${records.length} records`;
  if (!records.length) {
    appendEmpty(list, "No recursive scaffold generations have been recorded.");
    return;
  }
  for (const record of [...records].reverse()) {
    const item = document.createElement("article");
    item.className = "recursive-audit-item";
    const title = document.createElement("strong");
    title.textContent = `${record.agent_id} scaffold generated`;
    const meta = document.createElement("span");
    meta.textContent = `Parent ${record.parent_agent_id} · ${new Date(record.created_at_unix_ms).toLocaleString()} · ${record.status}`;
    const path = document.createElement("code");
    path.textContent = record.output_directory;
    item.append(title, meta, path);
    list.append(item);
  }
}

function updateRecursiveTarget() {
  const parent = $("#recursive-parent-agent").value || "agent_a1";
  const target = nextRecursiveId(parent);
  $("#recursive-target-agent").value = target || "—";
  const taskField = $("#recursive-task");
  if (target && taskField.dataset.userEdited !== "true") {
    taskField.value = defaultRecursiveTask(target);
  }
}

function defaultRecursiveTask(targetAgentId) {
  return `Prepare a local Rust and IPP v0.3.0 scaffold for ${targetAgentId}. Do not claim autonomous execution or deployment; mark it for human review.`;
}

function renderRecursiveResult(result, error = null) {
  const message = error?.message || (
    `Created ${result.agent_id} as a review-required scaffold. No recursive agent was launched.`
  );
  const kind = error ? "error" : "success";
  for (const selector of ["#recursive-quick-result", "#recursive-generation-result"]) {
    const output = $(selector);
    output.replaceChildren();
    output.hidden = false;
    output.dataset.kind = kind;
    const title = document.createElement("strong");
    title.textContent = error ? "Generation not started" : `Scaffold ready · ${result.agent_id}`;
    const copy = document.createElement("p");
    copy.textContent = message;
    output.append(title, copy);
    if (result?.output_directory) {
      const path = document.createElement("code");
      path.textContent = result.output_directory;
      output.append(path);
    }
    if (result?.files?.length) {
      const list = document.createElement("ul");
      for (const file of result.files) {
        const item = document.createElement("li");
        item.textContent = file;
        list.append(item);
      }
      output.append(list);
    }
  }
}

function renderRecursiveVerification(result) {
  const output = $("#recursive-verification-result");
  output.replaceChildren();
  output.hidden = false;
  output.dataset.kind = result.status === "conditional" ? "success" : "error";
  const heading = document.createElement("strong");
  heading.textContent = result.status === "conditional"
    ? `Static checks passed · ${result.agent_id} remains inactive`
    : `Scaffold verification failed · ${result.agent_id}`;
  const reason = document.createElement("p");
  reason.textContent = result.reason;
  const checks = document.createElement("ul");
  for (const check of result.checks || []) {
    const item = document.createElement("li");
    item.textContent = `${check.name.replaceAll("_", " ")}: ${check.status}`;
    checks.append(item);
  }
  output.append(heading, reason, checks);
}

function renderRecursiveDiff(result) {
  const output = $("#recursive-diff-result");
  output.replaceChildren();
  output.hidden = false;
  output.dataset.kind = "success";
  const heading = document.createElement("strong");
  heading.textContent = `${result.agent_a} vs ${result.agent_b} · ${result.different} differing file(s)`;
  const reason = document.createElement("p");
  reason.textContent = result.reason;
  const files = document.createElement("ul");
  for (const file of result.files || []) {
    const item = document.createElement("li");
    item.textContent = `${file.path}: ${file.status}`;
    files.append(item);
  }
  output.append(heading, reason, files);
}

async function loadRecursiveStatus() {
  const [status, audit] = await Promise.all([
    api("/api/recursive/status"),
    api("/api/recursive/audit"),
  ]);
  renderRecursiveStatus(status);
  renderRecursiveAudit(audit);
  lastRecursiveRefresh = Date.now();
}

async function loadTeams() {
  const { teams } = await api("/api/teams");
  state.teams = teams;
  renderTeamList();
  renderTeamSelection();
}

async function loadActiveTeam() {
  const { active_team: active } = await api("/api/teams/active");
  state.activeTeam = active;
  state.draftTeamId = active.team_id;
  state.draftAgentIds = [...active.agent_ids];
  renderTeamSelection();
}

async function loadTopology() {
  const topology = await api("/api/topology");
  state.topology = topology.resolved_agent_ids || [];
  renderTopology();
  state.agents = state.agents.map((agent) => ({
    ...agent,
    in_topology: state.topology.includes(agent.agent_id),
  }));
  renderAgentCards();
}

async function loadGoals({ selectFirst = false } = {}) {
  const { goals } = await api("/api/goals");
  state.goals = goals;
  if (selectFirst || !state.goals.some((goal) => goal.goal_id === state.selectedGoalId)) {
    state.selectedGoalId = state.goals.find((goal) => goal.status === "Open")?.goal_id
      || state.goals[0]?.goal_id
      || null;
  }
  renderGoalList();
  updateGoalSelects();
  if (state.selectedGoalId) await loadGoal(state.selectedGoalId);
  else {
    state.selectedGoal = null;
    $("#selected-goal-title").textContent = "Select a goal";
    $("#selected-goal-description").textContent = "Goal details and task status will appear here.";
    $("#task-create-form").hidden = true;
    $("#archive-goal").disabled = true;
    $("#task-list").replaceChildren();
    $("#goal-history").replaceChildren();
    $("#history-count").textContent = "0 events";
  }
}

async function loadGoal(goalId) {
  const [goalResponse, historyResponse] = await Promise.all([
    api(`/api/goals/${encodeURIComponent(goalId)}`),
    api(`/api/goals/${encodeURIComponent(goalId)}/history`),
  ]);
  state.selectedGoalId = goalId;
  renderGoalDetail(goalResponse.goal, historyResponse.history);
}

async function loadSettings() {
  const { settings } = await api("/api/settings");
  renderSettings(settings);
}

async function loadStatus() {
  const { status } = await api("/api/swarm/status");
  renderSwarmStatus(status);
  lastStatusRefresh = Date.now();
}

async function loadRuns() {
  const { runs } = await api("/api/swarm/runs");
  renderRuns(runs);
}

async function loadRecentChat() {
  const { messages } = await api("/api/chat?limit=200");
  state.messages = messages;
  state.messageCursor = messages.reduce((max, message) => Math.max(max, message.message_id), 0);
  renderMessages();
}

async function loadAgentPanels() {
  const agentId = state.selectedAgentId;
  if (!agentId) return;
  const encoded = encodeURIComponent(agentId);
  const [memory, inbox] = await Promise.all([
    api(`/api/agents/${encoded}/memory`),
    api(`/api/agents/${encoded}/inbox?limit=100`),
  ]);
  renderMemory(memory.entries);
  renderInbox(inbox);
  lastRightPanelRefresh = Date.now();
}

async function loadInitialEvents() {
  const result = await getEventsFromCursor(0);
  state.events = result.events;
  state.eventCursor = result.cursor;
  renderEvents();
}

async function getEventsFromCursor(cursor) {
  try {
    return await api(`/api/events?after=${cursor}&limit=200`);
  } catch (error) {
    if (error.code !== "cursor_expired") throw error;
    const oldest = Number(error.message.match(/oldest available sequence is (\d+)/)?.[1]);
    if (!Number.isFinite(oldest) || oldest < 1) throw error;
    const recovered = await api(`/api/events?after=${oldest - 1}&limit=200`);
    return recovered;
  }
}

async function pollEvents() {
  const result = await getEventsFromCursor(state.eventCursor);
  state.eventCursor = result.cursor;
  if (result.events.length) {
    state.events = [...state.events, ...result.events].slice(-300);
    renderEvents();
  }
  return result.events;
}

async function pollChat() {
  try {
    const { messages } = await api(`/api/chat?after=${state.messageCursor}&limit=200`);
    if (!messages.length) return false;
    state.messages = [...state.messages, ...messages].slice(-MAX_CHAT_ITEMS);
    state.messageCursor = messages.reduce((max, message) => Math.max(max, message.message_id), state.messageCursor);
    renderMessages();
    return true;
  } catch (error) {
    if (error.code !== "cursor_expired") throw error;
    await loadRecentChat();
    return true;
  }
}

async function refreshWorkspace() {
  await Promise.all([
    loadStatus(),
    loadRuns(),
    loadTeams(),
    loadActiveTeam(),
    loadTopology(),
    loadSettings(),
    loadRecursiveStatus(),
  ]);
  await loadGoals();
  await loadRecentChat();
  await loadAgentPanels();
}

function showConnectionGuide(fileMode, error = null) {
  document.body.classList.add("file-preview");
  $("#file-mode-guide").hidden = false;
  document.querySelectorAll("[data-view-panel]").forEach((panel) => {
    panel.hidden = true;
  });
  document.querySelectorAll(".session-item[data-view]").forEach((button) => {
    button.disabled = true;
  });
  $("#workspace-search").disabled = true;
  $("#refresh-now").disabled = true;
  setConnection(false);
  $("#connection-label").textContent = fileMode ? "Open through local Rust service" : "Rust service unavailable";
  $("#page-title").textContent = fileMode ? "Local runtime required" : "Runtime unavailable";
  $("#page-description").textContent = fileMode
    ? "The file preview is read-only. Connect through the loopback service to use the workspace."
    : "The local service could not be reached. Start it or restore the connection to load workspace data.";
  $("#file-mode-title").textContent = fileMode
    ? "Bring the coordination workspace online."
    : "Reconnect the local workspace.";
  $("#connection-guide-copy").textContent = fileMode
    ? "This page is open as a local file, so browser security blocks its API connection. Start the Rust service to load persisted teams, goals, messages, and agent activity."
    : `${error?.message || "The Rust service is not responding."} Start the service, then open its loopback URL to load persisted teams, goals, messages, and agent activity.`;
  setStatus(
    fileMode
      ? "Static preview only · no workspace data has been loaded or changed."
      : error?.message || "The local runtime is unavailable.",
    "warning",
  );
}

function startPolling() {
  if (state.pollingStarted) return;
  state.pollingStarted = true;
  window.setInterval(() => void poll(), 1200);
}

async function boot() {
  if (IS_STATIC_PREVIEW) {
    showConnectionGuide(true);
    return;
  }
  try {
    const [health, status, teams, active, topology, goals, settings, chat, events, recursive] = await Promise.all([
      api("/api/health"),
      api("/api/swarm/status"),
      api("/api/teams"),
      api("/api/teams/active"),
      api("/api/topology"),
      api("/api/goals"),
      api("/api/settings"),
      api("/api/chat?limit=200"),
      getEventsFromCursor(0),
      api("/api/recursive/status"),
    ]);
    setConnection(true);
    state.agents = status.status.agents || [];
    state.teams = teams.teams;
    state.activeTeam = active.active_team;
    state.draftTeamId = active.active_team.team_id;
    state.draftAgentIds = [...active.active_team.agent_ids];
    state.topology = topology.resolved_agent_ids || [];
    state.goals = goals.goals;
    state.settings = settings.settings;
    state.messages = chat.messages;
    state.messageCursor = chat.messages.reduce((max, message) => Math.max(max, message.message_id), 0);
    state.events = events.events;
    state.eventCursor = events.cursor;
    state.recursiveStatus = recursive;
    state.selectedAgentId = state.agents[0]?.agent_id || null;
    state.selectedGoalId = state.goals.find((goal) => goal.status === "Open")?.goal_id
      || state.goals[0]?.goal_id
      || null;
    $("#team-select").value = state.draftTeamId || "";
    renderAgentCards();
    renderTeamList();
    renderTeamSelection();
    renderTopology();
    renderGoalList();
    updateGoalSelects();
    renderSettings(state.settings);
    renderRecursiveStatus(recursive);
    renderSwarmStatus(status.status);
    renderMessages();
    renderEvents();
    await Promise.all([
      loadRuns(),
      state.selectedGoalId ? loadGoal(state.selectedGoalId) : Promise.resolve(),
      loadAgentPanels(),
    ]);
    setStatus(
      `${health.agent_count} local agent profiles ready. No LLM backend is attached.`,
      "success",
    );
    setView("stage");
    startPolling();
  } catch (error) {
    setConnection(false);
    if (error.status === 0) showConnectionGuide(false, error);
    setStatus(error instanceof Error ? error.message : "The local service could not be reached.", "error");
    startPolling();
  }
}

async function poll() {
  if (pollBusy) return;
  pollBusy = true;
  try {
    if (!state.connected) {
      await api("/api/health");
      document.body.classList.remove("file-preview");
      $("#file-mode-guide").hidden = true;
      setConnection(true);
      setView("stage");
      await refreshWorkspace();
      setStatus("Local runtime reconnected. Workspace state is current.", "success");
      return;
    }
    const newEvents = await pollEvents();
    const newMessages = await pollChat();
    if (newEvents.length || Date.now() - lastStatusRefresh > 3500) {
      await Promise.all([loadStatus(), loadRuns()]);
      if (newEvents.some((event) => event.event_type.includes("goal") || event.event_type.includes("task"))) {
        await loadGoals();
      }
    }
    if (Date.now() - lastRecursiveRefresh > 5000) {
      await loadRecursiveStatus();
    }
    if (newMessages || Date.now() - lastRightPanelRefresh > 5000) {
      await loadAgentPanels();
    }
  } catch (error) {
    if (error.status === 0 || error.status >= 500) setConnection(false);
    setStatus(error instanceof Error ? error.message : "Live refresh failed.", "error");
  } finally {
    pollBusy = false;
  }
}

function handleAgentCardClick(event) {
  const button = event.target.closest("[data-agent-select]");
  if (!button) return;
  state.selectedAgentId = button.dataset.agentSelect;
  $("#selected-agent").value = state.selectedAgentId;
  renderMessages();
  renderEvents();
  void loadAgentPanels().catch((error) => setStatus(error.message, "error"));
}

async function commitTeam() {
  const selected = checkedIds($("#stage-members"));
  const teamId = $("#team-select").value || null;
  const payload = teamId
    ? { team_id: teamId, agent_ids: selected }
    : { agent_ids: selected };
  const { active_team: active } = await api("/api/teams/active", {
    method: "PUT",
    body: payload,
  });
  state.activeTeam = active;
  state.draftTeamId = active.team_id;
  state.draftAgentIds = [...active.agent_ids];
  renderTeamSelection();
  setStatus(`Committed ${active.agent_ids.length} agent(s).`, "success");
}

async function startSwarm(event) {
  event.preventDefault();
  if (!draftIsCommitted()) {
    setStatus("Commit the current team selection before starting.", "error");
    return;
  }
  const goalId = $("#run-goal-select").value || null;
  const selectedGoal = state.goals.find((goal) => goal.goal_id === goalId);
  const response = await api("/api/swarm/start", {
    method: "POST",
    body: {
      goal: $("#run-goal").value.trim() || selectedGoal?.title || "Coordination run",
      instructions: $("#run-instructions").value.trim(),
      goal_id: goalId,
      team_id: state.activeTeam.team_id,
      agent_ids: state.activeTeam.agent_ids,
    },
  });
  const run = response.run;
  $("#run-goal").value = "";
  $("#run-instructions").value = "";
  setStatus(
    `Run ${run.run_id} started for ${run.started.length} agent(s); ${run.rejected.length} dispatch(es) rejected.`,
    run.started.length ? "success" : "error",
  );
  await Promise.all([loadStatus(), loadRuns(), loadGoals()]);
}

async function postChat(destination, text, goalId, tags = []) {
  await api("/api/chat", {
    method: "POST",
    body: {
      to_agent_id: destination,
      text,
      goal_id: goalId || null,
      tags,
    },
  });
  await pollChat();
}

async function selectGoal(goalId) {
  if (!goalId) return;
  await loadGoal(goalId);
  $("#global-chat-goal").value = state.goals.some((goal) => goal.goal_id === goalId && goal.status === "Open")
    ? goalId
    : "";
  $("#direct-chat-goal").value = $("#global-chat-goal").value;
}

async function createGoal(event) {
  event.preventDefault();
  const { goal } = await api("/api/goals", {
    method: "POST",
    body: {
      title: $("#new-goal-title").value.trim(),
      description: $("#new-goal-description").value.trim(),
    },
  });
  $("#goal-create-form").reset();
  await loadGoals();
  await selectGoal(goal.goal_id);
  setStatus(`Created goal ${goal.goal_id}.`, "success");
}

async function createTask(event) {
  event.preventDefault();
  if (!state.selectedGoalId) throw makeError("Select an open goal before creating a task.");
  const dependencies = Array.from($("#new-task-dependencies").selectedOptions).map((option) => option.value);
  await api(`/api/goals/${encodeURIComponent(state.selectedGoalId)}/tasks`, {
    method: "POST",
    body: {
      title: $("#new-task-title").value.trim(),
      description: $("#new-task-description").value.trim(),
      assignee_agent_id: $("#new-task-assignee").value,
      depends_on: dependencies,
    },
  });
  $("#task-create-form").reset();
  await Promise.all([loadGoals(), loadStatus()]);
  setStatus("Created and assigned task.", "success");
}

async function updateTask(taskId, update) {
  await api(`/api/goals/${encodeURIComponent(state.selectedGoalId)}/tasks/${encodeURIComponent(taskId)}`, {
    method: "PATCH",
    body: update,
  });
  await Promise.all([loadGoal(state.selectedGoalId), loadStatus(), loadRuns()]);
}

async function dispatchTask(taskId) {
  await api(`/api/goals/${encodeURIComponent(state.selectedGoalId)}/tasks/${encodeURIComponent(taskId)}/dispatch`, {
    method: "POST",
    body: {},
  });
  setStatus("Task dispatched to its local handler; result will require review.", "success");
  await Promise.all([loadGoal(state.selectedGoalId), loadStatus()]);
}

async function submitTeam(event) {
  event.preventDefault();
  renderTeamValidation();
  const team = {
    version: 1,
    id: $("#team-id").value.trim(),
    name: $("#team-name").value.trim(),
    agents: checkedIds($("#team-editor-members")),
    edges: readEdges(),
    positions: {},
  };
  const { report } = await api("/api/teams/validate", {
    method: "POST",
    body: team,
  });
  if (report.status !== "valid") {
    renderTeamValidation(report.errors || ["Team template was rejected."]);
    setStatus("Team template was rejected; correct the validation errors.", "error");
    return;
  }
  const { team: saved } = await api("/api/teams", { method: "POST", body: team });
  await Promise.all([loadTeams(), loadActiveTeam()]);
  renderTeamEditor(saved);
  setStatus(`Saved team template ${saved.id}.`, "success");
}

async function saveTopology() {
  const agentIds = checkedIds($("#topology-members"));
  const result = await api("/api/topology", {
    method: "PUT",
    body: { agent_ids: agentIds },
  });
  state.topology = result.resolved_agent_ids || [];
  state.agents = state.agents.map((agent) => ({
    ...agent,
    in_topology: state.topology.includes(agent.agent_id),
  }));
  await Promise.all([loadActiveTeam(), loadStatus()]);
  setStatus(`Saved ${state.topology.length} resolved IPP route(s).`, "success");
}

async function saveSettings(event) {
  event.preventDefault();
  const settings = {
    max_concurrent: Number($("#setting-concurrency").value),
    max_reply_rounds: Number($("#setting-reply-rounds").value),
    max_broadcast_responders: Number($("#setting-broadcast-cap").value),
    social_responder: $("#setting-social-responder").checked,
  };
  const response = await api("/api/settings", { method: "PATCH", body: settings });
  renderSettings(response.settings);
  setStatus("Saved local runtime settings.", "success");
}

async function startRecursiveGeneration(event) {
  event?.preventDefault();
  const parentAgentId = $("#recursive-parent-agent").value.trim();
  const task = $("#recursive-task").value.trim();
  if (!parentAgentId || !task) {
    const error = makeError("Choose a parent agent and enter a task specification.", 400, "bad_request");
    renderRecursiveResult(null, error);
    setStatus(error.message, "warning");
    return;
  }
  const buttons = [$("#recursive-quick-start"), $("#recursive-generate-submit")];
  buttons.forEach((button) => { button.disabled = true; });
  $("#recursive-quick-start").textContent = "Generating local scaffold…";
  setStatus(`Preparing a Rust scaffold from ${parentAgentId}…`);
  try {
    const result = await api("/api/recursive/generate", {
      method: "POST",
      body: { parent_agent_id: parentAgentId, task },
    });
    renderRecursiveResult(result);
    await loadRecursiveStatus();
    $("#recursive-parent-agent").value = result.agent_id;
    updateRecursiveTarget();
    setStatus(
      `${result.agent_id} scaffold generated. Review its Rust source and conditional IPP declaration before integration.`,
      "success",
    );
    setView("recursive");
  } catch (error) {
    renderRecursiveResult(null, error);
    setStatus(error.message, error.status === 501 ? "warning" : "error");
  } finally {
    buttons.forEach((button) => { button.disabled = false; });
    $("#recursive-quick-start").replaceChildren(
      document.createTextNode("Create next recursive agent "),
      Object.assign(document.createElement("span"), { textContent: "↗" }),
    );
  }
}

async function verifyRecursiveScaffold() {
  const agentId = $("#recursive-verify-agent").value;
  if (!agentId) throw makeError("Choose a generated scaffold to verify.");
  const button = $("#recursive-verify-button");
  button.disabled = true;
  try {
    const result = await api("/api/recursive/verify", {
      method: "POST",
      body: { agent_id: agentId },
    });
    renderRecursiveVerification(result);
    setStatus(
      `${agentId} static scaffold checks finished; IPP remains conditional and inactive.`,
      "success",
    );
  } finally {
    button.disabled = state.recursiveStatus?.chain?.length === 0;
  }
}

async function diffRecursiveScaffolds() {
  const agentA = $("#recursive-diff-a").value;
  const agentB = $("#recursive-diff-b").value;
  if (!agentA || !agentB || agentA === agentB) {
    throw makeError("Choose two different generated scaffolds to compare.");
  }
  const button = $("#recursive-diff-button");
  button.disabled = true;
  try {
    const result = await api("/api/recursive/diff", {
      method: "POST",
      body: { agent_a: agentA, agent_b: agentB },
    });
    renderRecursiveDiff(result);
    setStatus(
      `Compared ${agentA} and ${agentB} scaffold files; no runtime behavior was executed.`,
      "success",
    );
  } finally {
    button.disabled = (state.recursiveStatus?.chain?.length || 0) < 2;
  }
}

function attachAsync(form, handler) {
  form.addEventListener("submit", (event) => {
    void handler(event).catch((error) => setStatus(error.message, "error"));
  });
}

function searchWorkspace(event) {
  if (event.key !== "Enter") return;
  event.preventDefault();
  const query = $("#workspace-search").value.trim().toLocaleLowerCase();
  if (!query) return;
  const agent = state.agents.find((item) => (
    item.name.toLocaleLowerCase().includes(query)
    || item.agent_id.toLocaleLowerCase().includes(query)
    || item.role.toLocaleLowerCase().includes(query)
  ));
  if (agent) {
    state.selectedAgentId = agent.agent_id;
    $("#selected-agent").value = agent.agent_id;
    setView("agents");
    renderMessages();
    renderEvents();
    void loadAgentPanels().catch((error) => setStatus(error.message, "error"));
    return;
  }
  const goal = state.goals.find((item) => (
    item.title.toLocaleLowerCase().includes(query)
    || item.goal_id.toLocaleLowerCase().includes(query)
  ));
  if (goal) {
    setView("data");
    void selectGoal(goal.goal_id).catch((error) => setStatus(error.message, "error"));
    return;
  }
  const team = state.teams.find((item) => (
    item.name.toLocaleLowerCase().includes(query)
    || item.id.toLocaleLowerCase().includes(query)
  ));
  if (team) {
    setView("structure");
    renderTeamEditor(team);
    return;
  }
  setStatus(`No agent, goal, or team matches “${query}”.`, "warning");
}

document.querySelectorAll(".session-item[data-view]").forEach((button) => {
  button.addEventListener("click", () => setView(button.dataset.view));
});
document.querySelectorAll("[data-navigate]").forEach((button) => {
  button.addEventListener("click", () => setView(button.dataset.navigate));
});
$("#workspace-search").addEventListener("keydown", searchWorkspace);
$("#refresh-now").addEventListener("click", () => {
  if (!state.connected) return;
  setStatus("Refreshing local workspace…");
  void refreshWorkspace()
    .then(() => setStatus("Workspace refreshed.", "success"))
    .catch((error) => setStatus(error.message, "error"));
});
$("#stage-agent-grid").addEventListener("click", handleAgentCardClick);
$("#full-agent-grid").addEventListener("click", handleAgentCardClick);

$("#team-select").addEventListener("change", () => {
  const teamId = $("#team-select").value || null;
  state.draftTeamId = teamId;
  const team = state.teams.find((item) => item.id === teamId);
  if (team) state.draftAgentIds = [...team.agents];
  renderTeamSelection();
});
$("#stage-members").addEventListener("change", () => {
  state.draftTeamId = null;
  $("#team-select").value = "";
  state.draftAgentIds = checkedIds($("#stage-members"));
  renderTeamSelection();
});
$("#commit-team").addEventListener("click", () => {
  void commitTeam().catch((error) => setStatus(error.message, "error"));
});
attachAsync($("#start-form"), startSwarm);
$("#stop-swarm").addEventListener("click", () => {
  void (async () => {
    const result = await api("/api/swarm/stop", { method: "POST", body: {} });
    setStatus(`Stop requested; ${result.tasks_canceled} task(s) canceled.`, "success");
    await Promise.all([loadStatus(), loadRuns(), loadGoals()]);
  })().catch((error) => setStatus(error.message, "error"));
});
attachAsync($("#global-chat-form"), async (event) => {
  event.preventDefault();
  const input = $("#global-chat-text");
  const text = input.value.trim();
  if (!text) return;
  await postChat($("#global-destination").value, text, $("#global-chat-goal").value);
  input.value = "";
});
$("#clear-agent-chat").addEventListener("click", () => {
  if (!window.confirm("Clear messages authored by agents? User and portal messages will remain.")) return;
  void api("/api/chat?scope=inter", { method: "DELETE" })
    .then(() => loadRecentChat())
    .then(() => setStatus("Cleared agent-authored chat messages.", "success"))
    .catch((error) => setStatus(error.message, "error"));
});
$("#clear-all-chat").addEventListener("click", () => {
  if (!window.confirm("Permanently clear all retained chat history for this workspace?")) return;
  void api("/api/chat?scope=all", { method: "DELETE" })
    .then(() => loadRecentChat())
    .then(() => setStatus("Cleared all retained chat history.", "success"))
    .catch((error) => setStatus(error.message, "error"));
});
$("#selected-agent").addEventListener("change", () => {
  state.selectedAgentId = $("#selected-agent").value;
  renderMessages();
  renderEvents();
  void loadAgentPanels().catch((error) => setStatus(error.message, "error"));
});
attachAsync($("#direct-chat-form"), async (event) => {
  event.preventDefault();
  if (!state.selectedAgentId) throw makeError("Select an agent first.");
  const input = $("#direct-chat-text");
  const text = input.value.trim();
  if (!text) return;
  await postChat(state.selectedAgentId, text, $("#direct-chat-goal").value, ["direct"]);
  input.value = "";
});
$("#mark-inbox-read").addEventListener("click", () => {
  if (!state.inbox.length || !state.selectedAgentId) return;
  const through = Math.max(...state.inbox.map((message) => message.message_id));
  void api(`/api/agents/${encodeURIComponent(state.selectedAgentId)}/inbox/read`, {
    method: "POST",
    body: { through_message_id: through },
  }).then(loadAgentPanels).then(() => setStatus("Marked visible inbox messages read.", "success"))
    .catch((error) => setStatus(error.message, "error"));
});
attachAsync($("#instruction-form"), async (event) => {
  event.preventDefault();
  const agentId = $("#instruction-agent").value;
  if (!agentId) throw makeError("Choose an agent with a resolved route.");
  await api(`/api/agents/${encodeURIComponent(agentId)}/instruct`, {
    method: "POST",
    body: {
      instruction: $("#instruction-text").value.trim(),
      goal_id: $("#instruction-goal").value || null,
    },
  });
  $("#instruction-text").value = "";
  setStatus(`Instruction sent to ${agentId}; response will be marked for human review.`, "success");
  await Promise.all([loadGoal(state.selectedGoalId), loadStatus()]);
});
attachAsync($("#goal-create-form"), createGoal);
$("#goal-list").addEventListener("click", (event) => {
  const button = event.target.closest("[data-goal-select]");
  if (!button) return;
  void selectGoal(button.dataset.goalSelect).catch((error) => setStatus(error.message, "error"));
});
$("#archive-goal").addEventListener("click", () => {
  if (!state.selectedGoalId) return;
  void api(`/api/goals/${encodeURIComponent(state.selectedGoalId)}/archive`, {
    method: "POST",
    body: {},
  }).then(() => loadGoals())
    .then(() => setStatus("Archived goal.", "success"))
    .catch((error) => setStatus(error.message, "error"));
});
attachAsync($("#task-create-form"), createTask);
$("#task-list").addEventListener("click", (event) => {
  const dispatch = event.target.closest("[data-task-dispatch]");
  const complete = event.target.closest("[data-task-complete]");
  const fail = event.target.closest("[data-task-fail]");
  const cancel = event.target.closest("[data-task-cancel]");
  const assign = event.target.closest("[data-task-assign]");
  if (dispatch) {
    void dispatchTask(dispatch.dataset.taskDispatch).catch((error) => setStatus(error.message, "error"));
  } else if (complete) {
    void updateTask(complete.dataset.taskComplete, {
      status: "completed",
      note: "Human reviewed the local handler receipt.",
      author_agent_id: "user",
    }).then(() => setStatus("Task marked reviewed and complete.", "success"))
      .catch((error) => setStatus(error.message, "error"));
  } else if (fail) {
    void updateTask(fail.dataset.taskFail, {
    status: "failed",
    note: "Operator marked the local receipt failed.",
    author_agent_id: "user",
    }).then(() => setStatus("Task marked failed.", "success"))
    .catch((error) => setStatus(error.message, "error"));
  } else if (cancel) {
    void updateTask(cancel.dataset.taskCancel, {
      status: "canceled",
      note: "Canceled by operator.",
      author_agent_id: "user",
    }).catch((error) => setStatus(error.message, "error"));
  } else if (assign) {
    const selector = $(`[data-task-assignee="${CSS.escape(assign.dataset.taskAssign)}"]`, $("#task-list"));
    void updateTask(assign.dataset.taskAssign, {
      assignee_agent_id: selector.value,
      author_agent_id: "user",
      note: "Assignment updated by operator.",
    }).then(() => setStatus("Task assignment updated.", "success"))
      .catch((error) => setStatus(error.message, "error"));
  }
});
$("#task-list").addEventListener("change", (event) => {
  if (event.target.matches("[data-task-assignee]")) {
    event.target.dataset.pendingAssignee = "true";
  }
});
$("#save-topology").addEventListener("click", () => {
  void saveTopology().catch((error) => setStatus(error.message, "error"));
});
$("#team-list").addEventListener("click", (event) => {
  const button = event.target.closest("[data-team-edit]");
  if (!button) return;
  const team = state.teams.find((item) => item.id === button.dataset.teamEdit);
  if (team) renderTeamEditor(team);
});
$("#team-editor-members").addEventListener("change", () => {
  const edges = readEdges();
  $("#edge-list").replaceChildren(...edges.map(makeEdgeRow));
});
$("#add-edge").addEventListener("click", () => {
  $("#edge-list").append(makeEdgeRow());
});
$("#edge-list").addEventListener("click", (event) => {
  if (event.target.closest("[data-remove-edge]")) event.target.closest(".edge-row").remove();
});
attachAsync($("#team-form"), submitTeam);
$("#reset-team-form").addEventListener("click", () => renderTeamEditor());
$("#delete-team").addEventListener("click", () => {
  if (!state.editingTeamId || !window.confirm(`Delete team ${state.editingTeamId}?`)) return;
  void api(`/api/teams/${encodeURIComponent(state.editingTeamId)}`, { method: "DELETE" })
    .then(async () => {
      await Promise.all([loadTeams(), loadActiveTeam()]);
      renderTeamEditor();
      setStatus("Deleted saved team template.", "success");
    })
    .catch((error) => setStatus(error.message, "error"));
});
attachAsync($("#settings-form"), saveSettings);
attachAsync($("#recursive-generation-form"), startRecursiveGeneration);
$("#recursive-quick-start").addEventListener("click", () => {
  void startRecursiveGeneration().catch((error) => {
    renderRecursiveResult(null, error);
    setStatus(error.message, "error");
  });
});
$("#recursive-parent-agent").addEventListener("change", updateRecursiveTarget);
$("#recursive-task").addEventListener("input", () => {
  $("#recursive-task").dataset.userEdited = "true";
});
$("#recursive-verify-button").addEventListener("click", () => {
  void verifyRecursiveScaffold().catch((error) => setStatus(error.message, "error"));
});
$("#recursive-diff-button").addEventListener("click", () => {
  void diffRecursiveScaffolds().catch((error) => setStatus(error.message, "error"));
});

void boot();
