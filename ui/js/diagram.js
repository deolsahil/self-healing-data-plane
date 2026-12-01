// Self-Healing Data Plane — Live Pipeline Diagram
// Renders a 7-stage animated SVG-like HTML flow that lights up as stages complete.

const STAGES = [
  { id: "ingestion",      icon: "⬇", name: "Ingestion",      sub: "Generate batch" },
  { id: "schema_analysis",icon: "◈", name: "Schema Check",   sub: "Drift detection" },
  { id: "data_analysis",  icon: "⚡", name: "Data Check",     sub: "Anomaly scan" },
  { id: "jev_classify",   icon: "✦", name: "JEV Classify",   sub: "TypeSafe.ai Jev" },
  { id: "recovery",       icon: "⟳", name: "Recovery",       sub: "Execute action" },
  { id: "validation",     icon: "✔", name: "Validation",     sub: "Verify outcome" },
  { id: "db_write",       icon: "⬆", name: "DB Write",       sub: "PostgreSQL" },
];

let _activeRunId = null;
let _stageStates = {};  // stage_id → "idle" | "active" | "success" | "error"
let _healData   = null; // accumulated healing info from classify + recovery stages
let _stageData  = {};   // stage_id → data payload from stage_complete
let _stageTimes = {};   // stage_id → { start: ms, end: ms }
let _openPanel  = null; // stage_id of currently open detail panel

function diagramRender() {
  const container = document.getElementById("diagram-flow");
  if (!container) return;

  // Preserve the Proposer node — innerHTML wipe would destroy it
  const geminiWrap = document.getElementById("proposer-stage-wrap");

  container.innerHTML = STAGES.map((s, i) => {
    const state  = _stageStates[s.id] || "idle";
    const isLast = i === STAGES.length - 1;

    // Connector after this stage reflects the source stage outcome
    const connClass = state === "success" ? "done" : state === "active" ? "flowing" : state === "error" ? "errored" : "";
    const connector = isLast ? "" : `
      <div class="stage-connector">
        <div class="connector-line ${connClass}">
          <span class="connector-arrow">›</span>
        </div>
      </div>`;

    const iconContent = state === "active"
      ? `<span class="spinner" style="width:10px;height:10px;border-width:1.5px"></span>`
      : s.icon;

    // Elapsed time label
    const t = _stageTimes[s.id];
    const elapsedLabel = t
      ? `<div class="af-elapsed">${_fmtMs((t.end || Date.now()) - t.start)}</div>`
      : "";

    // All completed stages are clickable, not just jev_classify
    const clickable = state === "success" || state === "error";
    const isOpen    = _openPanel === s.id;
    return `
      <div class="af-node" id="node-${s.id}">
        <div class="af-stage ${state}${clickable ? " stage-clickable" : ""}${isOpen ? " panel-open" : ""}" id="box-${s.id}"
             ${clickable ? `onclick="toggleStagePanel('${s.id}')" title="Click to inspect ${s.name}"` : ""}>
          <div class="af-icon-circle">${iconContent}</div>
          <div class="af-name">${s.name}</div>
          <span class="af-badge ${state}" id="status-${s.id}">${_stageStatus(state)}</span>
          ${elapsedLabel}
          ${clickable ? `<div class="jev-click-hint">click to inspect</div>` : ""}
        </div>
      </div>
      ${connector}`;
  }).join("");

  if (geminiWrap) container.appendChild(geminiWrap);
}

function _stageStatus(state) {
  if (state === "active")  return "RUNNING";
  if (state === "success") return "DONE";
  if (state === "error")   return "ERROR";
  return "IDLE";
}

function diagramReset() {
  _stageStates = {};
  _activeRunId = null;
  _healData    = null;
  _stageData   = {};
  _stageTimes  = {};
  _openPanel   = null;
  _jevPanelOpen = false;
  hideGeminiBox();
  diagramRender();

  const banner = document.getElementById("result-banner");
  const jevPanel = document.getElementById("jev-panel");
  const orbBar = document.getElementById("orb-bar");
  if (banner)   { banner.className = "result-banner"; }
  if (jevPanel) { jevPanel.className = "jev-panel"; jevPanel.innerHTML = ""; }
  if (orbBar)   { orbBar.classList.remove("halted"); orbBar.classList.add("idle"); }

  const runBadge = document.getElementById("run-id-badge");
  if (runBadge) runBadge.className = "run-id-badge";
}

function diagramStageStart(runId, stageName) {
  if (_activeRunId && _activeRunId !== runId) return;
  _activeRunId = runId;

  // Mark previous stages as success if not already set
  const idx = STAGES.findIndex(s => s.id === stageName);
  for (let i = 0; i < idx; i++) {
    if (!_stageStates[STAGES[i].id]) {
      _stageStates[STAGES[i].id] = "success";
    }
  }
  _stageStates[stageName] = "active";
  _stageTimes[stageName]  = { start: Date.now() };
  diagramRender();

  const runBadge = document.getElementById("run-id-badge");
  if (runBadge) {
    runBadge.textContent = `run · ${runId}`;
    runBadge.className = "run-id-badge visible";
  }
}

function diagramStageComplete(runId, stageName, data) {
  if (_activeRunId !== runId) return;
  _stageStates[stageName] = "success";
  if (_stageTimes[stageName]) _stageTimes[stageName].end = Date.now();
  if (data) _stageData[stageName] = data;
  diagramRender();

  if (stageName === "jev_classify" && data && data.failure_type) {
    _healData = { ...data };
    _markNodeClickable("jev_classify");
  }
  if (stageName === "recovery" && data && _healData) {
    _healData.fix_description = data.fix_description;
    _healData.retry_status    = data.retry_status;
  }
  // Gemini runs inside db_write for HUMAN_HANDOFF — show the box now so users
  // see it for the full db_write duration rather than 1ms after run_complete
  if (stageName === "validation" && data && data.final_status === "HUMAN_HANDOFF") {
    showGeminiBox();
  }
}

function diagramStageError(runId, stageName) {
  if (_activeRunId !== runId) return;
  _stageStates[stageName] = "error";
  if (_stageTimes[stageName]) _stageTimes[stageName].end = Date.now();
  diagramRender();
}

function diagramRunComplete(runId, result) {
  if (_activeRunId !== runId) return;

  // Mark remaining stages as success
  STAGES.forEach(s => {
    if (!_stageStates[s.id]) _stageStates[s.id] = "success";
    if (_stageStates[s.id] === "active") _stageStates[s.id] = "success";
  });
  diagramRender();

  // Show result banner
  const banner = document.getElementById("result-banner");
  if (!banner) return;

  const status = result.status || "SUCCESS";
  const isSuccess = status === "SUCCESS" || status === "HEALED";
  const isHealed  = result.action && result.action !== "ALLOW" && !["HUMAN_HANDOFF"].includes(status);

  if (status === "HUMAN_HANDOFF") {
    showGeminiBox();   // ensure box is present; safe to call if already shown by validation trigger
    showGeminiReady(); // transition to done — Gemini has finished by the time run_complete fires
    banner.className = "result-banner visible escalated";
    banner.innerHTML = `
      <span class="result-icon">⏸</span>
      <div class="result-text">
        <h3>Pipeline Halted — Awaiting Approval</h3>
        <p>${result.root_cause || "A failure occurred that requires human review."}</p>
        <p class="banner-hint">Go to Approval Queue to review and auto-resume.</p>
      </div>`;
  } else if (isSuccess) {
    banner.className = "result-banner visible success";
    const label  = result.action === "ALLOW" ? "Clean Run" : "Auto-Healed";
    const detail = result.action === "ALLOW"
      ? `${result.rows || 0} rows processed — no issues found`
      : (result.fix_description || `Action taken: ${result.action}`);
    banner.innerHTML = `
      <span class="result-icon">✅</span>
      <div class="result-text">
        <h3>SUCCESS — ${label}</h3>
        <p>${detail}</p>
      </div>`;
  }
}

function _markNodeClickable(stageId) {
  diagramRender(); // re-render so clickable class + hint appear
}

function _fmtMs(ms) {
  if (ms < 1000) return ms + "ms";
  return (ms / 1000).toFixed(1) + "s";
}

// ── Stage detail panel ────────────────────────────────────────────────────────

function toggleStagePanel(stageId) {
  if (_openPanel === stageId) {
    _closePanel();
    return;
  }
  _openPanel    = stageId;
  _jevPanelOpen = stageId === "jev_classify";
  if (stageId === "jev_classify" && _healData) {
    renderHealingReport(_healData);
  } else if (stageId === "proposer") {
    _renderProposerPanel(_stageData["proposer"]);
  } else {
    _renderStagePanel(stageId);
  }
  // For proposer the box is not in STAGES so diagramRender won't apply panel-open;
  // apply class directly to the DOM element instead
  if (stageId === "proposer") {
    const box = document.getElementById("box-proposer");
    if (box) box.classList.add("panel-open");
  } else {
    diagramRender();
  }
}

function _closePanel() {
  const wasProposer = _openPanel === "proposer";
  _openPanel    = null;
  _jevPanelOpen = false;
  const panel = document.getElementById("jev-panel");
  if (panel) { panel.className = "jev-panel"; panel.innerHTML = ""; }
  if (wasProposer) {
    const box = document.getElementById("box-proposer");
    if (box) box.classList.remove("panel-open");
  } else {
    diagramRender();
  }
}

function _renderStagePanel(stageId) {
  const panel = document.getElementById("jev-panel");
  if (!panel) return;
  const stage = STAGES.find(s => s.id === stageId);
  if (!stage) return;

  const t        = _stageTimes[stageId] || {};
  const data     = _stageData[stageId]  || {};
  const startStr = t.start ? new Date(t.start).toLocaleTimeString() : "—";
  const endStr   = t.end   ? new Date(t.end).toLocaleTimeString()   : "—";
  const elapsed  = t.start ? _fmtMs((t.end || Date.now()) - t.start) : "—";
  const state    = _stageStates[stageId] || "idle";

  const SKIP_KEYS = new Set(["run_id", "stage"]);
  const dataRows  = Object.entries(data)
    .filter(([k]) => !SKIP_KEYS.has(k))
    .map(([k, v]) => {
      const val = (typeof v === "object" && v !== null) ? JSON.stringify(v, null, 2) : String(v ?? "—");
      return `<div class="stage-data-row">
        <span class="stage-data-key">${k}</span>
        <span class="stage-data-val">${val}</span>
      </div>`;
    }).join("");

  panel.className = "jev-panel visible";
  panel.innerHTML = `
    <div class="heal-report">
      <div class="heal-report-header" style="justify-content:space-between">
        <div style="display:flex;align-items:center;gap:8px">
          <div class="heal-live-dot" style="background:${state === "error" ? "var(--bad)" : "var(--good)"}"></div>
          <span class="heal-title">${stage.name}</span>
          <span class="af-badge ${state}" style="font-size:10px;padding:2px 6px">${stage.sub}</span>
        </div>
        <button onclick="_closePanel()" style="background:none;border:none;color:#666;cursor:pointer;font-size:16px;padding:0 4px">✕</button>
      </div>
      <div style="display:flex;gap:0;border-bottom:1px solid var(--border)">
        <div style="flex:1;padding:14px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label">Started</div>
          <div style="font-size:13px;font-weight:600;font-family:var(--mono);margin-top:4px">${startStr}</div>
        </div>
        <div style="flex:1;padding:14px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label">Completed</div>
          <div style="font-size:13px;font-weight:600;font-family:var(--mono);margin-top:4px">${endStr}</div>
        </div>
        <div style="flex:1;padding:14px 18px">
          <div class="heal-dim-label">Duration</div>
          <div style="font-size:17px;font-weight:700;color:var(--good);font-family:var(--mono);margin-top:4px">${elapsed}</div>
        </div>
      </div>
      ${dataRows
        ? `<div style="padding:14px 18px">
             <div class="heal-dim-label" style="margin-bottom:8px">Stage Output</div>
             <div class="stage-data-grid">${dataRows}</div>
           </div>`
        : `<div style="padding:14px 18px;color:var(--secondary);font-size:12px">No output captured for this stage.</div>`
      }
    </div>`;
}

function _renderProposerPanel(proposal) {
  const panel = document.getElementById("jev-panel");
  if (!panel) return;

  const t        = _stageTimes["proposer"] || {};
  const startStr = t.start ? new Date(t.start).toLocaleTimeString() : "—";
  const endStr   = t.end   ? new Date(t.end).toLocaleTimeString()   : "—";
  const elapsed  = t.start ? _fmtMs((t.end || Date.now()) - t.start) : "—";

  const p = proposal || {};
  const _LLM_LABELS = { "gemini-2.5-flash": "Gemini 2.5 Flash", template: "Template (LLM unavailable)" };
  const llmRaw   = p.llm || "—";
  const llmLabel = llmRaw.startsWith("ollama/") ? `Ollama · ${llmRaw.replace("ollama/", "")}`
                 : llmRaw.startsWith("gemini")   ? `Gemini · ${llmRaw}`
                 : _LLM_LABELS[llmRaw] || llmRaw;

  const fixType    = p.fix_type    || "—";
  const fixTitle   = p.fix_title   || "—";
  const fixContent = p.fix_content || "";
  const reasoning  = p.reasoning   || "—";
  const riskColor  = p.risk_level === "high" ? "var(--bad)" : p.risk_level === "medium" ? "#f59e0b" : "var(--good)";
  const tokensIn   = p.tokens_in  != null ? p.tokens_in.toLocaleString()  : null;
  const tokensOut  = p.tokens_out != null ? p.tokens_out.toLocaleString() : null;

  panel.className = "jev-panel visible";
  panel.innerHTML = `
    <div class="heal-report">
      <div class="heal-report-header" style="justify-content:space-between">
        <div style="display:flex;align-items:center;gap:8px">
          <div class="heal-live-dot"></div>
          <span class="heal-title">AI Proposer</span>
          <span class="heal-badge" style="background:rgba(255,255,255,.07);color:#aaa">${llmLabel}</span>
        </div>
        <button onclick="_closePanel()" style="background:none;border:none;color:#666;cursor:pointer;font-size:16px;padding:0 4px">✕</button>
      </div>

      <div style="display:flex;gap:0;border-bottom:1px solid var(--border)">
        <div style="flex:1;padding:14px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label">Started</div>
          <div style="font-size:13px;font-weight:600;font-family:var(--mono);margin-top:4px">${startStr}</div>
        </div>
        <div style="flex:1;padding:14px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label">Completed</div>
          <div style="font-size:13px;font-weight:600;font-family:var(--mono);margin-top:4px">${endStr}</div>
        </div>
        <div style="flex:1;padding:14px 18px">
          <div class="heal-dim-label">Duration</div>
          <div style="font-size:17px;font-weight:700;color:var(--good);font-family:var(--mono);margin-top:4px">${elapsed}</div>
        </div>
      </div>

      <div style="display:flex;gap:0;border-bottom:1px solid var(--border)">
        <div style="flex:1;padding:12px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label" style="margin-bottom:4px">Fix Type</div>
          <div style="font-size:14px;font-weight:700;font-family:var(--mono);color:var(--accent)">${fixType.toUpperCase()}</div>
        </div>
        <div style="flex:1;padding:12px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label" style="margin-bottom:4px">Risk Level</div>
          <div style="font-size:14px;font-weight:700;font-family:var(--mono);color:${riskColor}">${(p.risk_level || "—").toUpperCase()}</div>
        </div>
        <div style="flex:1;padding:12px 18px">
          <div class="heal-dim-label" style="margin-bottom:4px">Reversible</div>
          <div style="font-size:14px;font-weight:700;color:${p.reversible?"var(--good)":"var(--bad)"}">${p.reversible != null ? (p.reversible ? "YES" : "NO") : "—"}</div>
        </div>
      </div>

      <div style="padding:14px 18px;border-bottom:1px solid var(--border)">
        <div class="heal-dim-label" style="margin-bottom:4px">Proposal</div>
        <div style="font-size:13px;font-weight:600;color:#ddd;margin-bottom:8px">${fixTitle}</div>
        ${fixContent ? `<div class="_pcw" style="background:#0d0d0d;border-radius:6px;overflow:hidden;border:1px solid rgba(255,255,255,.08)">
        <div style="display:flex;align-items:center;justify-content:space-between;padding:6px 12px;background:rgba(255,255,255,.03);border-bottom:1px solid rgba(255,255,255,.06)">
          <span style="font-size:10px;font-weight:700;letter-spacing:.08em;color:rgba(255,255,255,.3);font-family:var(--mono)">${fixType.toUpperCase()}</span>
          <button onclick="var c=this.closest('._pcw').querySelector('code');navigator.clipboard.writeText(c.textContent).then(()=>{this.textContent='✓ Copied';setTimeout(()=>this.textContent='Copy',1800)},()=>this.textContent='Failed')" style="font-size:11px;font-weight:600;padding:3px 10px;border-radius:5px;cursor:pointer;background:rgba(255,255,255,.07);border:1px solid rgba(255,255,255,.12);color:rgba(255,255,255,.6)">Copy</button>
        </div>
        <pre style="margin:0;padding:14px 16px;font-family:var(--mono);font-size:12px;color:#b5e853;overflow-x:auto;white-space:pre-wrap;line-height:1.65"><code>${fixContent}</code></pre>
      </div>` : ""}
      </div>

      <div style="padding:14px 18px;border-bottom:1px solid var(--border)">
        <div class="heal-dim-label" style="margin-bottom:6px">Reasoning</div>
        <div style="font-size:12.5px;color:#ccc;line-height:1.6">${reasoning}</div>
      </div>

      ${tokensIn || tokensOut ? `
      <div style="padding:12px 18px;display:flex;gap:24px">
        ${tokensIn  ? `<div><div class="heal-dim-label" style="margin-bottom:3px">Tokens In</div><div style="font-size:13px;font-weight:600;font-family:var(--mono);color:#aaa">${tokensIn}</div></div>` : ""}
        ${tokensOut ? `<div><div class="heal-dim-label" style="margin-bottom:3px">Tokens Out</div><div style="font-size:13px;font-weight:600;font-family:var(--mono);color:#aaa">${tokensOut}</div></div>` : ""}
      </div>` : ""}
    </div>`;
}

let _jevPanelOpen = false;
function toggleJevPanel() {
  toggleStagePanel("jev_classify");
}

// ── JEV Classification Panel ──────────────────────────────────────────────────

const _FAILURE_LABELS = {
  DATA_QUALITY:  "Data quality issue",
  SCHEMA_DRIFT:  "Schema drift detected",
  PERMISSION:    "Permission denied",
  TRANSIENT:     "Transient error (network / timeout)",
  UNKNOWN:       "Unknown error",
};
const _ACTION_LABELS = {
  PATCH_AND_RETRY: "Auto-patched and retried",
  QUARANTINE:      "Quarantined bad records, retried with clean data",
  ESCALATE:        "Escalated — needs human review",
  ALLOW:           "No action needed",
};

function _probBar(probs, highlight) {
  if (!probs || typeof probs !== "object") return "";
  const entries = Object.entries(probs).sort((a, b) => b[1] - a[1]);
  return entries.map(([k, v]) => {
    const pct  = (v * 100).toFixed(0);
    const bold = k === highlight;
    return `
      <div class="dim-row${bold ? " dim-highlight" : ""}">
        <span class="dim-key">${k}</span>
        <div class="dim-bar-wrap">
          <div class="dim-bar" style="width:${pct}%"></div>
        </div>
        <span class="dim-pct">${pct}%</span>
      </div>`;
  }).join("");
}

function renderHealingReport(data) {
  const panel = document.getElementById("jev-panel");
  if (!panel) return;

  const ft       = data.failure_type || "UNKNOWN";
  const ftLabel  = _FAILURE_LABELS[ft] || ft;
  const act      = data.recommended_action || data.action || "—";
  const actLabel = _ACTION_LABELS[act] || act;
  const reasoning = data.reasoning || data.root_cause || "No reasoning provided.";
  const conf     = data.confidence != null ? parseFloat(data.confidence) : null;
  const confPct  = conf != null ? (conf * 100).toFixed(0) : null;
  const confColor = conf == null ? "#888" : conf >= 0.85 ? "#22c55e" : conf >= 0.65 ? "#f59e0b" : "#ef4444";
  const severity = data.severity;
  const safe     = data.safe_to_auto_heal;
  const tokens   = data.tokens_used != null ? data.tokens_used.toLocaleString() : null;
  const _BACKEND_LABELS = { typesafe: "TypeSafe JEV", anthropic: "Claude AI", nvidia: "NVIDIA NIM", ollama: "Ollama (local)" };
  const backendLabel = data.llm_used ? (_BACKEND_LABELS[data.backend] || "LLM") : "Keyword classifier";

  const _FT_COLOR = {
    SCHEMA_DRIFT: "#f59e0b", BAD_DATA: "#ef4444", TRANSIENT: "#60a5fa",
    PERMISSION: "#f472b6", RESOURCE: "#a78bfa", CODE_DEFECT: "#ef4444", NONE: "#22c55e"
  };
  const ftColor = _FT_COLOR[ft] || "#888";

  const dim = data.dim || {};
  const ftProbs  = dim.failure_type_probs || null;
  const actProbs = dim.action_probs       || null;

  const probBars = (probs, highlight) => {
    if (!probs) return "";
    return Object.entries(probs).sort((a,b) => b[1]-a[1]).map(([k,v]) => {
      const pct = (v*100).toFixed(0);
      const isHit = k === highlight;
      return `<div class="dim-row${isHit?" dim-highlight":""}">
        <span class="dim-key">${k}</span>
        <div class="dim-bar-wrap"><div class="dim-bar" style="width:${pct}%;${isHit?"background:var(--accent)":""}"></div></div>
        <span class="dim-pct">${pct}%</span>
      </div>`;
    }).join("");
  };

  const sevDots = severity != null
    ? Array.from({length:5},(_,i) => `<span style="width:8px;height:8px;border-radius:50%;display:inline-block;margin-right:3px;background:${i<severity?"#ef4444":"#333"}"></span>`).join("")
    : null;

  panel.className = "jev-panel visible";
  _jevPanelOpen = true;
  panel.innerHTML = `
    <div class="heal-report">
      <div class="heal-report-header" style="justify-content:space-between">
        <div style="display:flex;align-items:center;gap:8px">
          <div class="heal-live-dot"></div>
          <span class="heal-title">JEV Classification</span>
          <span class="heal-badge" style="background:rgba(255,255,255,.07);color:#aaa">${backendLabel}</span>
        </div>
        <button onclick="_closePanel()" style="background:none;border:none;color:#666;cursor:pointer;font-size:16px;padding:0 4px">✕</button>
      </div>

      <div style="display:flex;gap:0;border-bottom:1px solid var(--border)">
        <div style="flex:1;padding:14px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label" style="margin-bottom:6px">Detected Failure</div>
          <div style="font-size:17px;font-weight:700;color:${ftColor};font-family:'JetBrains Mono',monospace">${ft}</div>
          <div style="font-size:11.5px;color:#888;margin-top:3px">${ftLabel}</div>
        </div>
        <div style="flex:1;padding:14px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label" style="margin-bottom:6px">Recommended Action</div>
          <div style="font-size:17px;font-weight:700;color:var(--accent);font-family:'JetBrains Mono',monospace">${act}</div>
          <div style="font-size:11.5px;color:#888;margin-top:3px">${actLabel}</div>
        </div>
        <div style="flex:1;padding:14px 18px">
          <div class="heal-dim-label" style="margin-bottom:6px">Confidence</div>
          <div style="font-size:17px;font-weight:700;color:${confColor};font-family:'JetBrains Mono',monospace">${confPct != null ? confPct+"%" : "—"}</div>
          ${confPct != null ? `<div style="height:3px;background:#222;border-radius:2px;margin-top:7px"><div style="height:3px;width:${confPct}%;background:${confColor};border-radius:2px"></div></div>` : ""}
        </div>
      </div>

      <div style="display:flex;gap:0;border-bottom:1px solid var(--border)">
        ${severity != null ? `<div style="flex:1;padding:12px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label" style="margin-bottom:6px">Severity</div>
          <div>${sevDots}</div>
          <div style="font-size:11px;color:#888;margin-top:4px">Level ${severity} / 5</div>
        </div>` : ""}
        <div style="flex:1;padding:12px 18px;border-right:1px solid var(--border)">
          <div class="heal-dim-label" style="margin-bottom:6px">Safe to Auto-heal</div>
          <div style="font-size:15px;font-weight:700;color:${safe==="YES"?"#22c55e":"#ef4444"}">${safe || "—"}</div>
        </div>
        ${tokens != null ? `<div style="flex:1;padding:12px 18px">
          <div class="heal-dim-label" style="margin-bottom:6px">Tokens Used</div>
          <div style="font-size:15px;font-weight:700;color:#aaa;font-family:'JetBrains Mono',monospace">${tokens}</div>
        </div>` : ""}
      </div>

      <div style="padding:14px 18px;border-bottom:1px solid var(--border)">
        <div class="heal-dim-label" style="margin-bottom:6px">JEV Reasoning</div>
        <div style="font-size:12.5px;color:#ccc;line-height:1.6">${reasoning}</div>
      </div>

      ${(ftProbs || actProbs) ? `
      <div class="heal-dim-section">
        <div class="heal-dim-title">Probability Scores</div>
        ${ftProbs ? `<div class="heal-dim-group">
          <div class="heal-dim-label">Failure type</div>
          ${probBars(ftProbs, ft)}
        </div>` : ""}
        ${actProbs ? `<div class="heal-dim-group">
          <div class="heal-dim-label">Action</div>
          ${probBars(actProbs, act)}
        </div>` : ""}
      </div>` : ""}
    </div>`;
}

// ── Proposer stage node (injected dynamically when proposal is generating) ───
let _geminiInterval = null;
let _geminiStartMs  = 0;

function showGeminiBox() {
  const flow = document.getElementById("diagram-flow");
  if (!flow || document.getElementById("node-proposer")) return;

  _geminiStartMs = Date.now();
  _stageTimes["proposer"] = { start: _geminiStartMs };

  const wrap = document.createElement("div");
  wrap.id = "proposer-stage-wrap";
  wrap.style.display = "contents";
  wrap.innerHTML = `
    <div class="stage-connector">
      <div class="connector-line flowing"><span class="connector-arrow">›</span></div>
    </div>
    <div class="af-node" id="node-proposer">
      <div class="af-stage active" id="box-proposer">
        <div class="af-icon-circle">
          <span class="spinner" style="width:10px;height:10px;border-width:1.5px"></span>
        </div>
        <div class="af-name">Proposer</div>
        <span class="af-badge" id="status-proposer">
          <span class="af-kinetic" id="kt-proposer">Running</span>
        </span>
        <div class="af-elapsed" id="kt-elapsed-proposer">···</div>
        <div class="jev-click-hint" style="visibility:hidden">·</div>
      </div>
    </div>`;
  flow.appendChild(wrap);

  const phrases = ["Running", "Checking", "Thinking", "Generating", "Proposing"];
  let i = 1;
  if (_geminiInterval) clearInterval(_geminiInterval);
  _geminiInterval = setInterval(() => {
    const kt = document.getElementById("kt-proposer");
    if (!kt) { clearInterval(_geminiInterval); _geminiInterval = null; return; }
    kt.className = "";
    kt.textContent = phrases[i % phrases.length];
    kt.offsetHeight;
    kt.className = "af-kinetic";
    i++;
  }, 900);
}

// Called when new_pending fires — proposal ready, transition to done and keep visible
function showGeminiReady(incident) {
  if (_geminiInterval) { clearInterval(_geminiInterval); _geminiInterval = null; }

  // Store timing + proposal data so the panel can show it
  if (_stageTimes["proposer"]) _stageTimes["proposer"].end = Date.now();
  if (incident) _stageData["proposer"] = incident;

  const wrap = document.getElementById("proposer-stage-wrap");
  if (wrap) {
    const connLine = wrap.querySelector(".connector-line");
    if (connLine) { connLine.classList.remove("flowing"); connLine.classList.add("done"); }
  }
  const box = document.getElementById("box-proposer");
  if (!box) return;
  box.className = "af-stage success stage-clickable";
  box.setAttribute("onclick", "toggleStagePanel('proposer')");
  box.setAttribute("title", "Click to inspect Proposer");
  const circle = box.querySelector(".af-icon-circle");
  if (circle) circle.textContent = "✓";
  const badge = document.getElementById("status-proposer");
  if (badge) badge.className = "af-badge success";
  const kt = document.getElementById("kt-proposer");
  if (kt) { kt.className = ""; kt.textContent = "DONE"; }
  const elapsedEl = document.getElementById("kt-elapsed-proposer");
  if (elapsedEl && _geminiStartMs) elapsedEl.textContent = _fmtMs(Date.now() - _geminiStartMs);
  const hint = box.querySelector(".jev-click-hint");
  if (hint) { hint.textContent = "click to inspect"; hint.style.visibility = ""; }
}

function hideGeminiBox() {
  if (_geminiInterval) { clearInterval(_geminiInterval); _geminiInterval = null; }
  _geminiStartMs = 0;
  delete _stageTimes["proposer"];
  delete _stageData["proposer"];
  const el = document.getElementById("proposer-stage-wrap");
  if (el) el.remove();
}
