// Self-Healing Data Plane — App bootstrap, routing, SSE client
// No frameworks, no build step. Plain JS + shared global scope.

let _sse = null;

// ── Boot ────────────────────────────────────────────────────────────────────
async function boot() {
  // Sync theme toggle button to match whatever the inline script applied
  const isDark = document.documentElement.dataset.theme !== "light";
  const sun = document.getElementById("theme-icon-sun");
  const moon = document.getElementById("theme-icon-moon");
  const lbl  = document.getElementById("theme-label");
  if (sun)  sun.classList.toggle("hidden", isDark);
  if (moon) moon.classList.toggle("hidden", !isDark);
  if (lbl)  lbl.textContent = isDark ? "Light mode" : "Dark mode";

  await Promise.all([loadScenarios(), loadPipelines(), loadStats(), loadPending()]);
  setupNav();
  connectSSE();
  renderDemo();
  renderApproval();
  renderMonitoring();
  renderDatabase();
  renderAlerts();
}

async function loadScenarios() {
  const res = await fetch("/api/scenarios");
  const data = await res.json();
  _scenarios = data.scenarios || [];
}

async function loadPipelineFiles() {
  try {
    const res  = await fetch("/api/pipeline/files");
    const data = await res.json();
    _pipelineFiles = data.files || [];
  } catch (_) {
    _pipelineFiles = [];
  }
}

async function loadPipelines() {
  try {
    const res  = await fetch("/api/pipelines");
    const data = await res.json();
    _allPipelines = data.pipelines || [];
    if (_allPipelines.length) {
      const saved = localStorage.getItem("sh_pipeline");
      _activePipeline = (saved && _allPipelines.find(p => p.id === saved)) || _allPipelines[0];
    }
  } catch (_) {
    _allPipelines = [];
  }
}

async function triggerPipelineFile(filename, scenario) {
  diagramReset();
  setStatus("running", "Starting…");
  const res  = await fetch("/api/pipeline/run-file", {
    method:  "POST",
    headers: {"Content-Type": "application/json"},
    body:    JSON.stringify({file: filename, scenario}),
  });
  const data = await res.json();
  if (data.error) {
    toast(data.error, "error");
    setStatus("error", "Error");
  }
}

async function loadStats() {
  const res = await fetch("/api/stats");
  _stats = await res.json();
  updatePendingBadge();
}

async function loadPending() {
  const res = await fetch("/api/pending");
  const data = await res.json();
  _pending = data.pending || [];
  updatePendingBadge();
}

// ── Theme toggle ─────────────────────────────────────────────────────────────
function toggleTheme() {
  const html = document.documentElement;
  const isDark = html.dataset.theme !== "light";
  html.dataset.theme = isDark ? "light" : "dark";
  localStorage.setItem("sh_theme", html.dataset.theme);
  document.getElementById("theme-icon-sun").classList.toggle("hidden", !isDark);
  document.getElementById("theme-icon-moon").classList.toggle("hidden", isDark);
  document.getElementById("theme-label").textContent = isDark ? "Dark mode" : "Light mode";
}

// ── SSE Connection ───────────────────────────────────────────────────────────
function connectSSE() {
  if (_sse) { _sse.close(); }
  _sse = new EventSource("/api/stream");

  _sse.onmessage = (e) => {
    const event = JSON.parse(e.data);
    handleEvent(event);
  };

  _sse.onerror = () => {
    setStatus("idle", "Reconnecting…");
    setTimeout(connectSSE, 3000);
  };
}

function handleEvent(event) {
  switch (event.type) {
    case "heartbeat":
      break;

    case "stage_start":
      setStatus("running", `${event.stage}…`);
      diagramStageStart(event.run_id, event.stage);
      updateOrb(event.stage, "running");
      break;

    case "stage_complete":
      diagramStageComplete(event.run_id, event.stage, event.data);
      updateOrb(event.stage, "done");
      break;

    case "stage_error":
      diagramStageError(event.run_id, event.stage);
      updateOrb(event.stage, "error");
      break;

    case "run_complete":
      diagramRunComplete(event.run_id, event.result);
      if ((event.result || {}).status !== "HUMAN_HANDOFF") hideGeminiBox();
      if ((event.result || {}).status === "HUMAN_HANDOFF") {
        setStatus("error", "Halted — awaiting approval");
        setOrbHalted();
        showGeminiBox();
      } else {
        const blocked = (event.result || {}).blocked_columns_stripped;
        if (blocked && blocked.length) {
          setStatus("success", `Done — governance stripped: ${blocked.join(", ")}`);
          toast(`Column governance: [${blocked.join(", ")}] blocked per policy — not loaded to destination`, "info");
        } else {
          setStatus("success", "Done");
        }
        setOrbIdle();
        setTimeout(() => setStatus("idle", "Ready"), 3000);
      }
      loadStats().then(() => {
        if (_activeTab === "monitoring") renderMonitoring();
      });
      // Refresh learnings panel if it's open
      { const lp = document.getElementById("learnings-panel");
        if (lp && !lp.classList.contains("hidden")) _loadLearnings(lp); }
      break;

    case "pipeline_auto_resumed":
      toast(`Pipeline auto-resumed after approval · ${event.pipeline_file || ""}`, "info");
      diagramReset();
      setStatus("running", "Auto-resuming…");
      break;

    case "run_error":
      setStatus("error", "Error");
      toast(`Pipeline error: ${event.error}`, "error");
      setTimeout(() => setStatus("idle", "Ready"), 4000);
      break;

    case "new_pending":
      _pending.unshift(event.incident);
      updatePendingBadge();
      if (_activeTab === "approval") renderApproval();
      if (_activeTab === "alerts")   renderAlerts();
      showGeminiReady(event.proposal || event.incident?.proposal || event.incident);
      toast(`⚠ New escalation: ${event.incident.failure_type} · run ${event.incident.run_id}`, "warn");
      break;

    case "stats_update":
      _stats = event.stats;
      updatePendingBadge();
      if (_activeTab === "monitoring") renderMonitoring();
      updateDemoTiles();
      break;

    case "approval_resolved":
      if (_activeTab === "approval") renderApproval();
      if (event.action === "approve") {
        hideGeminiBox();
        diagramReset();
        setOrbIdle();
        setStatus("idle", "Approved…");
        setTimeout(() => {
          const t = document.getElementById("status-text");
          if (t && t.textContent === "Approved…") setStatus("idle", "Ready");
        }, 8000);
      } else if (event.action === "reject") {
        // Check if any other incidents are still pending; if not, clear halted state
        _pending = _pending.filter(p => p.run_id !== event.run_id);
        const stillPending = _pending.filter(p => p.status === "pending").length;
        if (stillPending === 0) {
          diagramReset();
          setOrbIdle();
          setStatus("idle", "Ready");
        }
        updatePendingBadge();
      }
      break;

    case "proposal_updated":
      // Inline-swap the proposal block if the card is visible
      if (_activeTab === "approval") {
        const pb = document.getElementById(`proposal-${event.run_id}`);
        if (pb && event.proposal) {
          pb.outerHTML = _proposalBlock(event.proposal, event.run_id);
        }
        toast("AI Proposer regenerated the fix — review and approve or give more feedback");
      }
      break;

    case "proposal_applied":
      toast(`Fix applied: ${(event.result || {}).applied || "done"} · pipeline resuming`, "info");
      break;

    case "pipeline_started":
    case "pipeline_stopped":
      break; /* auto-run removed from UI — ignore these events */
  }
}

// ── Navigation ───────────────────────────────────────────────────────────────
function setupNav() {
  document.querySelectorAll(".nav-link").forEach(link => {
    link.addEventListener("click", (e) => {
      e.preventDefault();
      const view = link.dataset.view;
      switchView(view);
    });
  });
}

function switchView(view) {
  _activeTab = view;

  document.querySelectorAll(".nav-link").forEach(l => {
    l.classList.toggle("active", l.dataset.view === view);
  });
  document.querySelectorAll(".view").forEach(v => {
    v.classList.toggle("active", v.id === `view-${view}`);
    v.classList.toggle("hidden", v.id !== `view-${view}`);
  });

  // Re-render on switch so it's always fresh
  if (view === "approval")   { renderApproval(); }
  if (view === "monitoring") { loadStats().then(renderMonitoring); }
  if (view === "database")   { renderDatabase(); }
  if (view === "demo")       { loadPipelines().then(() => { renderDemo(); diagramRender(); }); }
  if (view === "alerts")     { renderAlerts(); }
}

// ── Postgres ETL trigger ──────────────────────────────────────────────────────
async function triggerPostgresETL() {
  diagramReset();
  setStatus("running", "Starting live ETL…");
  const res  = await fetch("/api/runs/trigger", {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({pipeline: "postgres_etl"}),
  });
  const data = await res.json();
  if (data.error) {
    toast(data.error, "error");
    setStatus("error", "Error");
  }
}

// ── Reset all runs & history ──────────────────────────────────────────────────
async function resetAll() {
  if (!confirm("Clear all runs, approvals, tokens and history? This cannot be undone.")) return;
  const res = await fetch("/api/reset", { method: "POST" });
  const data = await res.json();
  if (data.ok) {
    _runs = []; _pending = []; _stats = {};
    updatePendingBadge();
    renderMonitoring();
    renderApproval();
    renderAlerts();
    toast("All history cleared", "info");
  }
}

// ── Repair destination schema ─────────────────────────────────────────────────
async function repairSchema() {
  if (!confirm("Re-add any missing columns to the destination table? This is safe to run at any time.")) return;
  const res = await fetch("/api/repair-schema", { method: "POST" });
  const data = await res.json();
  if (data.ok) toast("Destination schema repaired — missing columns added back", "info");
  else toast(`Repair failed: ${data.error}`, "error");
}

// ── Scenario trigger ─────────────────────────────────────────────────────────
async function triggerScenario(scenarioKey) {
  diagramReset();
  setStatus("running", "Starting…");

  const res  = await fetch("/api/runs/trigger", {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({scenario: scenarioKey}),
  });
  const data = await res.json();
  if (data.error) {
    toast(data.error, "error");
    setStatus("error", "Error");
  }
}

// ── Orb bar ──────────────────────────────────────────────────────────────────
const ORB_STATES = {
  ingestion:       { label: "Working",    detail: "Loading batch data…" },
  schema_analysis: { label: "Searching",  detail: "Scanning schema for drift…" },
  data_analysis:   { label: "Solving",    detail: "Detecting anomalies…" },
  jev_classify:    { label: "Solving",    detail: "TypeSafe.ai Jev classifying…" },
  recovery:        { label: "Weaving",    detail: "Executing recovery action…" },
  validation:      { label: "Checking",   detail: "Validating outcome…" },
  db_write:        { label: "Connecting", detail: "Writing to PostgreSQL…" },
};
const STAGE_ORDER = ["ingestion","schema_analysis","data_analysis","jev_classify","recovery","validation","db_write"];

function updateOrb(stage, status) {
  const bar = document.getElementById("orb-bar");
  const stateEl = document.getElementById("orb-state");
  const detailEl = document.getElementById("orb-detail");
  const numEl = document.getElementById("orb-stage-num");
  if (!bar) return;

  const idx = STAGE_ORDER.indexOf(stage);
  const info = ORB_STATES[stage] || { label: "Working", detail: stage };

  if (status === "running") {
    bar.classList.remove("idle");
    bar.classList.remove("halted");
    if (stateEl)  stateEl.textContent = info.label;
    if (detailEl) detailEl.textContent = info.detail;
    if (numEl)    numEl.textContent = idx >= 0 ? `${idx + 1} / ${STAGE_ORDER.length}` : "—";
  } else if (status === "error") {
    if (stateEl)  stateEl.textContent = "Error";
    if (detailEl) detailEl.textContent = `Failed at ${stage}`;
  }
}

function setOrbHalted() {
  const bar = document.getElementById("orb-bar");
  const stateEl = document.getElementById("orb-state");
  const detailEl = document.getElementById("orb-detail");
  const numEl = document.getElementById("orb-stage-num");
  if (!bar) return;
  bar.classList.remove("idle");
  bar.classList.add("halted");
  if (stateEl)  stateEl.textContent = "Halted";
  if (detailEl) detailEl.textContent = "Awaiting human approval";
  if (numEl)    numEl.textContent = "—";
}

function setOrbIdle() {
  const bar = document.getElementById("orb-bar");
  const stateEl = document.getElementById("orb-state");
  const detailEl = document.getElementById("orb-detail");
  const numEl = document.getElementById("orb-stage-num");
  if (!bar) return;
  // Show "Done" for 3s while still animated, then fade to idle
  if (stateEl)  stateEl.textContent = "Done";
  if (detailEl) detailEl.textContent = "Pipeline complete";
  if (numEl)    numEl.textContent = "7 / 7";
  setTimeout(() => {
    bar.classList.add("idle");
    bar.classList.remove("halted");
    if (stateEl)  stateEl.textContent = "Ready";
    if (detailEl) detailEl.textContent = "Select a scenario below to run the pipeline";
    if (numEl)    numEl.textContent = "—";
  }, 3000);
}

// ── Live tile update (avoids blowing away the running diagram) ───────────────
function updateDemoTiles() {
  if (_activeTab !== "demo") return;
  const s = _stats || {};
  const vals = [s.db_total || s.total || 0, s.healed || 0, s.escalated || 0, s.pending || 0, s.errors || 0];
  document.querySelectorAll("#view-demo .tile-value").forEach((el, i) => {
    if (vals[i] !== undefined) el.textContent = vals[i];
  });
}

// ── Status indicator ─────────────────────────────────────────────────────────
function setStatus(state, text) {
  const dot  = document.getElementById("status-dot");
  const label = document.getElementById("status-text");
  if (dot)   { dot.className   = `status-dot ${state}`; }
  if (label) { label.textContent = text; }
}

// ── Pending badge ────────────────────────────────────────────────────────────
function updatePendingBadge() {
  const softN = (_pending || []).filter(p => p.status === "pending" && p.soft).length;
  // Approval Queue only shows hard (non-soft) pipeline failures
  const hardN = (_pending || []).filter(p => p.status === "pending" && !p.soft).length;
  // Fall back to stats minus soft count when pending list not yet loaded
  const n = (_pending && _pending.length > 0)
    ? hardN
    : Math.max(0, ((_stats || {}).pending || 0) - softN);
  const badge = document.getElementById("badge-pending");
  if (!badge) return;
  badge.textContent = n;
  badge.classList.toggle("hidden", n === 0);
  // Bell badge counts only proactive schema-watcher (soft) alerts
  const bell = document.getElementById("bell-badge");
  if (bell) { bell.textContent = softN; bell.classList.toggle("hidden", softN === 0); }
}


// ── Toast ─────────────────────────────────────────────────────────────────────
function toast(message, type = "info") {
  let wrap = document.getElementById("toast-wrap");
  if (!wrap) {
    wrap = document.createElement("div");
    wrap.id = "toast-wrap";
    wrap.className = "toast-wrap";
    document.body.appendChild(wrap);
  }
  const t = document.createElement("div");
  t.className = "toast";
  t.textContent = message;
  if (type === "error") t.style.borderColor = "rgba(239,68,68,0.3)";
  if (type === "warn")  t.style.borderColor = "rgba(245,158,11,0.3)";
  wrap.appendChild(t);
  setTimeout(() => t.remove(), 4200);
}

// ── Init ──────────────────────────────────────────────────────────────────────
document.addEventListener("DOMContentLoaded", boot);
