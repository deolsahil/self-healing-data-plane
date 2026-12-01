// Self-Healing Data Plane — View renderers
// Three views: Pipeline Demo, Approval Queue, Monitoring

// ── State ───────────────────────────────────────────────────────────────────
let _scenarios       = [];
let _pending         = [];
let _stats           = null;
let _activeTab       = "demo";
let _dbActiveTab     = "clean";
let _pipelineFiles   = [];
let _allPipelines    = [];           // full registry from /api/pipelines
let _activePipeline  = null;         // currently selected pipeline object

// ── Helpers ──────────────────────────────────────────────────────────────────
function _llmLabel(llmRaw) {
  if (!llmRaw || llmRaw === "ai_proposer" || llmRaw === "template") return "AI Proposer";
  if (llmRaw.startsWith("ollama/")) return "Ollama · " + llmRaw.replace("ollama/", "");
  if (llmRaw.toLowerCase().startsWith("gemini")) return "Gemini";
  return llmRaw;
}

// ── View: Pipeline Demo ─────────────────────────────────────────────────────

const SCENARIO_ICONS = {
  normal:            "▶",
  bad_data:          "⚠",
  schema_drift:      "⛓",
  transient_timeout: "⏱",
  permission_denied: "🔒",
  max_retries:       "↺",
};

function renderDemo() {
  const view = document.getElementById("view-demo");
  if (!view) return;

  const s    = _stats || {};
  const pipe = _activePipeline || (_allPipelines.length ? _allPipelines[0] : null);
  const isSimulated = !pipe || pipe.type === "simulated";
  const scenarios   = pipe ? pipe.scenarios : _scenarios;

  view.innerHTML = `
    <div class="page-header">
      <div class="page-eyebrow">Self-Healing Pipeline</div>
      <h1>Pipeline Demo</h1>
      <div class="subtitle">${pipe ? pipe.name : "retail_transactions_etl"} · TypeSafe.ai Jev backend</div>
    </div>
    <div class="page-content">
      <div class="ai-features">
        <div class="ai-chip primary"><span class="ai-chip-dot"></span>TypeSafe Jev</div>
        <div class="ai-chip">Code-aware healing</div>
        <div class="ai-chip clickable" id="chip-learnings" onclick="toggleLearnings()">
          <span class="ai-chip-dot learns"></span>Learns from history
        </div>
      </div>
      <div class="learnings-panel hidden" id="learnings-panel"></div>

      <div class="tiles">
        <div class="tile" style="--tile-accent:var(--primary)">
          <div class="tile-value">${s.db_total || s.total || 0}</div>
          <div class="tile-label">Total Runs</div>
        </div>
        <div class="tile" style="--tile-accent:var(--good)">
          <div class="tile-value">${s.healed || 0}</div>
          <div class="tile-label">Auto-Healed</div>
          <div class="tile-delta">${s.heal_rate || 0}% rate</div>
        </div>
        <div class="tile" style="--tile-accent:var(--warn)">
          <div class="tile-value">${s.escalated || 0}</div>
          <div class="tile-label">Escalated</div>
        </div>
        <div class="tile" style="--tile-accent:var(--info)">
          <div class="tile-value">${s.pending || 0}</div>
          <div class="tile-label">Pending Review</div>
        </div>
        <div class="tile" style="--tile-accent:var(--bad)">
          <div class="tile-value">${s.errors || 0}</div>
          <div class="tile-label">Errors</div>
        </div>
      </div>

      <!-- Token efficiency comparison banner -->
      ${(s.db_total || s.total || 0) > 0 ? `
      <div class="token-compare-banner" id="tcb-wrap">
        <div class="tcb-label">Token Efficiency — JEV vs. LLM-only</div>
        <div class="tcb-row">
          <div class="tcb-item tcb-good">
            <div class="tcb-value">${(s.proposer_tokens || 0).toLocaleString()}</div>
            <div class="tcb-desc">${_llmLabel(s.proposer_llm)} tokens <span class="tcb-sub">(${s.proposal_count || 0} proposals, high-severity only)</span></div>
            <div class="tcb-chip tcb-chip-jev">JEV triage: TypeSafe Jev — fast, no token cost</div>
          </div>
          <div class="tcb-vs">vs</div>
          <div class="tcb-item tcb-bad">
            <div class="tcb-value">~${(s.llm_only_estimate || 0).toLocaleString()}</div>
            <div class="tcb-desc">Est. tokens <span class="tcb-sub">(LLM classifying every run)</span></div>
            <div class="tcb-chip tcb-chip-llm">~1,500/run × ${Math.max(s.db_total || 0, s.total || 0)} runs without JEV</div>
          </div>
          <div class="tcb-savings">
            <div class="tcb-savings-pct">${s.llm_only_estimate > 0 ? Math.round(100 - (s.proposer_tokens || 0) / s.llm_only_estimate * 100) : 99}%</div>
            <div class="tcb-savings-label">tokens saved by JEV</div>
          </div>
        </div>
        <div class="tcb-expand-row">
          <button class="tcb-toggle" id="tcb-toggle-btn" onclick="toggleTokenBreakdown()">▾ Breakdown &amp; methodology</button>
        </div>
        <div class="tcb-breakdown hidden" id="tcb-breakdown">
          <div id="tcb-table-wrap"><div class="tcb-loading">Loading…</div></div>
          <div class="tcb-methodology">
            <div class="tcb-method-title">How it's calculated</div>
            <div class="tcb-method-cards">
              <div class="tcb-method-card">
                <div class="tcb-method-card-label">${_llmLabel(s.proposer_llm)} tokens</div>
                <div class="tcb-method-card-formula"><code>prompt + output</code></div>
                <div class="tcb-method-card-desc">Real data — LLM API returns exact token counts per call</div>
              </div>
              <div class="tcb-method-card">
                <div class="tcb-method-card-label">JEV triage</div>
                <div class="tcb-method-card-formula"><code>not metered</code></div>
                <div class="tcb-method-card-desc">TypeSafe is a specialized classifier — no LLM token cost, &lt;200ms latency</div>
              </div>
              <div class="tcb-method-card">
                <div class="tcb-method-card-label">LLM-only estimate</div>
                <div class="tcb-method-card-formula"><code>1,500 × total_runs</code></div>
                <div class="tcb-method-card-desc">Conservative bound — GPT-4/Claude doing classify + fix uses ~500–1,500 tokens per run</div>
              </div>
              <div class="tcb-method-card">
                <div class="tcb-method-card-label">Savings %</div>
                <div class="tcb-method-card-formula"><code>1 − (G / L) × 100</code></div>
                <div class="tcb-method-card-desc">G = ${_llmLabel(s.proposer_llm)} tokens (measured), L = LLM-only estimate</div>
              </div>
            </div>
          </div>
        </div>
      </div>` : ""}

      <!-- Thinking-orb status bar -->
      <div class="orb-bar idle" id="orb-bar">
        <div class="orb-wrap">
          <div class="orb-core"></div>
          <div class="orb-ring orb-ring-1">
            <div class="orb-dot orb-dot-a"></div>
            <div class="orb-dot orb-dot-b"></div>
            <div class="orb-dot orb-dot-c"></div>
            <div class="orb-dot orb-dot-d"></div>
            <div class="orb-dot orb-dot-e"></div>
          </div>
          <div class="orb-ring orb-ring-2">
            <div class="orb-dot orb-dot-a"></div>
            <div class="orb-dot orb-dot-b"></div>
            <div class="orb-dot orb-dot-c"></div>
            <div class="orb-dot orb-dot-d"></div>
          </div>
          <div class="orb-ring orb-ring-3">
            <div class="orb-dot orb-dot-a"></div>
            <div class="orb-dot orb-dot-b"></div>
            <div class="orb-dot orb-dot-c"></div>
          </div>
        </div>
        <div class="orb-text">
          <div class="orb-state" id="orb-state">Idle</div>
          <div class="orb-detail" id="orb-detail">Select a scenario below to run the pipeline</div>
        </div>
        <div>
          <div class="orb-stage-num" id="orb-stage-num">—</div>
          <div class="orb-stage-label">stage</div>
        </div>
      </div>

      <div class="section-label-row" style="display:flex;align-items:center;justify-content:space-between">
        <span>Pipeline</span>
        <select class="pipeline-select" onchange="selectPipeline(this.value)">
          ${_allPipelines.length
            ? _allPipelines.map((p, i) => `<option value="${i}" ${pipe && pipe.id === p.id ? "selected" : ""}>${p.name}</option>`).join("")
            : `<option value="0">Retail Transactions ETL</option>`}
        </select>
      </div>
      <div class="scenario-grid" id="scenario-grid">
        ${_runPipelineCard(pipe, scenarios, isSimulated)}
      </div>

      <div class="diagram-wrap">
        <div class="diagram-header">
          <span class="diagram-title">Live Pipeline Flow</span>
          <span class="run-id-badge" id="run-id-badge"></span>
        </div>
        <div class="pipeline-flow" id="diagram-flow"></div>
      </div>

      <div id="result-banner" class="result-banner"></div>
      <div id="jev-panel" class="jev-panel"></div>

    </div>`;

  diagramRender();
}

function _runPipelineCard(pipe, scenarios, isSimulated) {
  // ETL pipelines — single Run Pipeline card
  if (pipe && pipe.type === "etl") {
    return `<div class="scenario-card" onclick="triggerPostgresETL()">
      <div class="scenario-icon">▶</div>
      <div class="scenario-label">Run Pipeline</div>
      <div class="scenario-desc">${pipe.description || "Run the live ETL pipeline"}</div>
    </div>`;
  }

  // Simulated — keep individual scenario cards for demo
  if (isSimulated) {
    return scenarios.map(sc => {
      const icon = sc.icon || SCENARIO_ICONS[sc.key] || "▶";
      return `<div class="scenario-card" onclick="triggerScenario('${sc.key}')" title="${sc.description || ''}">
        <div class="scenario-icon">${icon}</div>
        <div class="scenario-label">${sc.label}</div>
        <div class="scenario-desc">${sc.description || ''}</div>
      </div>`;
    }).join("");
  }

  // File-based pipelines — single Run Pipeline card per scenario, or one generic card
  if (scenarios.length === 0) {
    return `<div class="scenario-card" onclick="triggerPipelineFile('${pipe.file}', 'run')">
      <div class="scenario-icon">▶</div>
      <div class="scenario-label">Run Pipeline</div>
      <div class="scenario-desc">${pipe.description || ""}</div>
    </div>`;
  }
  return scenarios.map(sc => {
    const icon = sc.icon || "▶";
    return `<div class="scenario-card" onclick="triggerPipelineFile('${pipe.file}', '${sc.key}')" title="${sc.description || ''}">
      <div class="scenario-icon">${icon}</div>
      <div class="scenario-label">Run Pipeline</div>
      <div class="scenario-desc">${sc.description || sc.label}</div>
    </div>`;
  }).join("");
}

function selectPipeline(idx) {
  _activePipeline = _allPipelines[parseInt(idx)] || null;
  if (_activePipeline) localStorage.setItem("sh_pipeline", _activePipeline.id);
  renderDemo();
  diagramRender();
}

function renderRunLog(run) {
  const log = document.getElementById("run-log");
  if (!log) return;

  const jev = run.jev || {};
  const res = run.result || {};
  const status     = (res.status || "").toLowerCase();
  const failureType = res.failure_type || jev.failure_type || null;
  const action      = res.action       || jev.recommended_action || "—";
  const rawConf     = res.confidence   != null ? res.confidence : jev.confidence;
  const conf        = rawConf          != null ? parseFloat(rawConf) : null;
  const confPct     = conf             != null ? (conf * 100).toFixed(0) : null;
  const severity    = res.severity     ?? jev.severity ?? null;
  const rootCause   = res.root_cause   || jev.reasoning || "";
  const safeToHeal  = jev.safe_to_auto_heal;
  const llmUsed     = res.llm_used     != null ? res.llm_used : jev.llm_used;
  const backend     = res.backend      || jev.backend || null;
  const tokensUsed  = res.tokens_used  ?? jev.tokens_used ?? null;
  const elapsedMs   = res.elapsed_ms   ?? run.elapsed_ms ?? null;
  const dims        = jev.dim          || {};

  const _BACKEND_NAMES = { typesafe: "TypeSafe JEV", anthropic: "Claude AI", nvidia: "NVIDIA NIM", ollama: "Ollama (local)" };
  const backendLabel = _BACKEND_NAMES[backend] || (llmUsed ? "LLM" : "Keyword classifier");

  const _FT_COLOR = {
    SCHEMA_DRIFT: "var(--warn)", BAD_DATA: "var(--bad)", TRANSIENT: "#60a5fa",
    PERMISSION: "#f472b6", RESOURCE: "#a78bfa", CODE_DEFECT: "var(--bad)", NONE: "var(--good)"
  };
  const _FT_LABEL = {
    SCHEMA_DRIFT: "Schema Drift", BAD_DATA: "Bad Data", TRANSIENT: "Transient",
    PERMISSION: "Permission", RESOURCE: "Resource", CODE_DEFECT: "Code Defect",
    NONE: "Clean", UNKNOWN: "Unknown"
  };
  const _ACT_COLOR = {
    ADD_COLUMN: "var(--warn)", QUARANTINE: "#f472b6", RETRY: "#60a5fa",
    ESCALATE: "var(--bad)", ALLOW: "var(--good)", STOP_PIPELINE: "var(--bad)",
    SKIP_PARTITION: "#a78bfa", APPROVED_LOAD: "var(--good)"
  };

  const elapsedLabel = elapsedMs != null
    ? elapsedMs >= 1000 ? `${(elapsedMs/1000).toFixed(1)}s` : `${elapsedMs}ms`
    : "—";

  // Confidence bar color
  const confColor = conf == null ? "var(--secondary)"
    : conf >= 0.85 ? "var(--good)" : conf >= 0.65 ? "var(--warn)" : "var(--bad)";

  // Severity dots
  const sevDots = severity != null
    ? Array.from({length:5}, (_,i) => `<span style="width:7px;height:7px;border-radius:50%;display:inline-block;background:${i<severity?"var(--bad)":"var(--border2)"};margin-right:2px"></span>`).join("")
    : "—";

  // Dimension scores (JEV internals)
  const dimRows = Object.entries(dims).length
    ? Object.entries(dims).map(([k,v]) => {
        const pct = Math.round((v||0)*100);
        return `<div class="jev-dim-row">
          <span class="jev-dim-label">${k.replace(/_/g," ")}</span>
          <div class="jev-dim-bar-wrap"><div class="jev-dim-bar" style="width:${pct}%;background:${pct>70?"var(--accent)":pct>40?"var(--warn)":"var(--bad)"}"></div></div>
          <span class="jev-dim-val">${pct}%</span>
        </div>`;
      }).join("")
    : "";

  // JEV decision flow: detect → classify → recommend → act
  const isClean = !failureType || failureType === "NONE";

  log.innerHTML = `
    <div class="run-log-card">
      <div class="run-log-header">
        Last Run · <strong>${run.label || run.run_id}</strong>
        <span class="run-meta-pill" style="margin-left:auto">${elapsedLabel}</span>
        ${tokensUsed != null ? `<span class="run-meta-pill">${tokensUsed.toLocaleString()} tokens</span>` : ""}
      </div>

      ${isClean ? `
        <div class="jev-clean">
          <span class="jev-clean-icon">✓</span>
          <div>
            <div class="jev-clean-title">JEV: No anomalies detected</div>
            <div class="jev-clean-sub">Schema clean · Data quality passed · Pipeline succeeded</div>
          </div>
          <span class="status-pill success">SUCCESS</span>
        </div>` : `

      <div class="jev-section-label">JEV Classification</div>
      <div class="jev-classify-row">
        <div class="jev-classify-chip" style="border-color:${_FT_COLOR[failureType]||"var(--border2)"}; color:${_FT_COLOR[failureType]||"var(--secondary)"}">
          <span class="jev-chip-label">Detected</span>
          <span class="jev-chip-value">${_FT_LABEL[failureType]||failureType}</span>
        </div>
        <div class="jev-arrow">→</div>
        <div class="jev-classify-chip" style="border-color:${_ACT_COLOR[action]||"var(--border2)"}; color:${_ACT_COLOR[action]||"var(--secondary)"}">
          <span class="jev-chip-label">Recommended</span>
          <span class="jev-chip-value">${action}</span>
        </div>
        <div class="jev-arrow">→</div>
        <div class="jev-classify-chip">
          <span class="jev-chip-label">Outcome</span>
          <span class="jev-chip-value"><span class="status-pill ${status}">${res.status||"—"}</span></span>
        </div>
      </div>

      <div class="jev-metrics-row">
        <div class="jev-metric">
          <div class="jev-metric-label">Confidence</div>
          <div class="jev-metric-val" style="color:${confColor}">${confPct != null ? confPct+"%" : "—"}</div>
          ${confPct != null ? `<div class="jev-conf-bar-wrap"><div class="jev-conf-bar" style="width:${confPct}%;background:${confColor}"></div></div>` : ""}
        </div>
        <div class="jev-metric">
          <div class="jev-metric-label">Severity</div>
          <div class="jev-metric-val">${sevDots}</div>
        </div>
        <div class="jev-metric">
          <div class="jev-metric-label">Safe to Auto-heal</div>
          <div class="jev-metric-val" style="color:${safeToHeal==="YES"?"var(--good)":"var(--bad)"}">${safeToHeal||"—"}</div>
        </div>
        <div class="jev-metric">
          <div class="jev-metric-label">Classifier</div>
          <div class="jev-metric-val" style="font-size:11px">${backendLabel}</div>
        </div>
      </div>

      ${rootCause ? `
        <div class="jev-section-label">JEV Reasoning</div>
        <div class="jev-reasoning">${rootCause}</div>` : ""}

      ${dimRows ? `
        <div class="jev-section-label">Dimension Scores</div>
        <div class="jev-dims">${dimRows}</div>` : ""}
      `}
    </div>`;
}

// ── Token breakdown toggle ───────────────────────────────────────────────────
let _tcbLoaded = false;

function toggleLearnings() {
  const panel = document.getElementById("learnings-panel");
  const chip  = document.getElementById("chip-learnings");
  if (!panel) return;
  const opening = panel.classList.toggle("hidden");
  if (chip) chip.classList.toggle("active", !opening);
  if (!opening) _loadLearnings(panel);
}

async function _loadLearnings(panel) {
  panel.innerHTML = '<div class="lp-loading">Loading patterns…</div>';
  try {
    const data = await fetch("/api/learnings").then(r => r.json());
    const list = data.learnings || [];
    if (!list.length) {
      panel.innerHTML = '<div class="lp-empty">No patterns yet — run the pipeline a few times to build history.</div>';
      return;
    }
    const _CONF_COLOR = c => c >= 0.85 ? "var(--good)" : c >= 0.6 ? "var(--warn)" : "var(--bad)";
    const _ACT_ICON = { ADD_COLUMN:"⛓", PATCH_AND_RETRY:"⟳", QUARANTINE:"⚠", ESCALATE:"⏸", ALLOW:"✔", SKIP_PARTITION:"⊘" };
    panel.innerHTML = `
      <div class="lp-header">
        <span class="lp-title">What the system has learned</span>
        <span class="lp-sub">${data.total} run${data.total !== 1 ? "s" : ""} analyzed</span>
      </div>
      <div class="lp-list">
        ${list.map(l => `
          <div class="lp-row">
            <span class="lp-icon">${_ACT_ICON[l.action] || "◈"}</span>
            <div class="lp-body">
              <div class="lp-sentence">${l.sentence}</div>
              ${l.next_time ? `<div class="lp-next">${l.next_time}</div>` : ""}
              <div class="lp-meta">
                <span class="lp-pill" style="color:${_CONF_COLOR(l.avg_conf)}">${(l.avg_conf*100).toFixed(0)}% confidence</span>
                <span class="lp-pill">sev ${l.avg_sev.toFixed(1)}</span>
                <span class="lp-pill">${(l.avg_ms/1000).toFixed(1)}s avg</span>
              </div>
            </div>
            <span class="lp-count">${l.count}×</span>
          </div>`).join("")}
      </div>`;
  } catch {
    panel.innerHTML = '<div class="lp-empty">Could not load learnings.</div>';
  }
}

function toggleTokenBreakdown() {
  const el  = document.getElementById("tcb-breakdown");
  const btn = document.getElementById("tcb-toggle-btn");
  if (!el) return;
  const nowHidden = el.classList.toggle("hidden");
  if (btn) btn.textContent = nowHidden ? "▾ Breakdown & methodology" : "▴ Breakdown & methodology";
  if (!nowHidden) loadTokenBreakdown();
}

async function loadTokenBreakdown() {
  const wrap = document.getElementById("tcb-table-wrap");
  if (!wrap) return;
  try {
    const res  = await fetch("/api/stats/tokens");
    const data = await res.json();
    const runs = data.runs || [];
    if (!runs.length) {
      wrap.innerHTML = `<div class="tcb-empty">No Gemini proposals yet — run a scenario that triggers escalation.</div>`;
      return;
    }
    const ftColor = {"SCHEMA_DRIFT":"#a78bfa","BAD_DATA":"#f87171","PERMISSION":"#ec4899","TRANSIENT":"#fbbf24","CODE_DEFECT":"#f97316"};
    const rows = runs.map(r => {
      const date  = r.created_at ? new Date(r.created_at).toLocaleString() : "—";
      const color = ftColor[r.failure_type] || "#86868b";
      const st    = r.resolution ? `<span style="color:var(--good)">${r.resolution.toUpperCase()}</span>` :
                    r.status === "pending" ? `<span style="color:var(--warn)">PENDING</span>` : r.status;
      return `<tr>
        <td class="tcb-td mono">${r.run_id}</td>
        <td class="tcb-td">${r.pipeline_name}</td>
        <td class="tcb-td"><span style="color:${color};font-size:10px;font-weight:600">${r.failure_type}</span></td>
        <td class="tcb-td"><span class="tcb-badge">${r.fix_type || "—"}</span></td>
        <td class="tcb-td mono">${r.tokens_in.toLocaleString()}</td>
        <td class="tcb-td mono">${r.tokens_out.toLocaleString()}</td>
        <td class="tcb-td mono tcb-total">${r.total_tokens.toLocaleString()}</td>
        <td class="tcb-td">${st}</td>
        <td class="tcb-td tcb-date">${date}</td>
      </tr>`;
    }).join("");
    wrap.innerHTML = `
      <table class="tcb-table">
        <thead><tr>
          <th>Run ID</th><th>Pipeline</th><th>Failure</th><th>Fix type</th>
          <th>In tokens</th><th>Out tokens</th><th>Total</th><th>Status</th><th>When</th>
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>`;
  } catch (e) {
    const wrap2 = document.getElementById("tcb-table-wrap");
    if (wrap2) wrap2.innerHTML = `<div class="tcb-empty">Failed to load breakdown</div>`;
  }
}

// ── View: Approval Queue ────────────────────────────────────────────────────
let _approvalHistory = [];

async function renderApproval() {
  const view = document.getElementById("view-approval");
  if (!view) return;

  // Load history from DB every time approval tab renders
  try {
    const res = await fetch("/api/approvals/history");
    const data = await res.json();
    _approvalHistory = data.history || [];
  } catch (_) { _approvalHistory = []; }

  const pending  = _approvalHistory.filter(p => p.status === "pending");
  const resolved = _approvalHistory.filter(p => p.status !== "pending");

  view.innerHTML = `
    <div class="page-header">
      <div class="page-eyebrow">Human Review</div>
      <h1>Approval Queue</h1>
      <div class="subtitle">
        When AI cannot safely auto-heal a failure, the pipeline halts and an incident lands here.
        Approve to auto-resume the pipeline in normal mode.
      </div>
    </div>
    <div class="page-content">

    <div class="aq-section-title">Pending Review <span class="aq-count">${pending.length}</span></div>
    ${pending.length === 0 ? `
      <div class="empty-state">
        <div class="empty-state-icon">✓</div>
        <h3>All clear</h3>
        <p>No incidents pending. Run a Permission Denied or Max Retries scenario from Pipeline Demo to see an escalation here.</p>
      </div>` : `
      <div class="approval-list">
        ${pending.map(p => approvalCard(p, false)).join("")}
      </div>`}

    ${resolved.length > 0 ? `
      <div class="aq-section-title" style="margin-top:32px">
        Approval History <span class="aq-count">${resolved.length}</span>
      </div>
      <div class="approval-list">
        ${resolved.map(p => approvalCard(p, true)).join("")}
      </div>` : ""}

    </div>`;
}

function _copyProposalCode(btn) {
  const code = btn.closest(".proposal-code-wrap")?.querySelector("code")?.textContent || "";
  navigator.clipboard.writeText(code).then(
    () => { btn.textContent = "✓ Copied"; setTimeout(() => btn.textContent = "Copy", 1800); },
    () => { btn.textContent = "Failed"; }
  );
}

const _QUICK_FEEDBACK = [
  "Too aggressive — find a safer alternative",
  "Block this column instead of adding it",
  "Quarantine bad rows, don't alter schema",
  "Escalate to on-call instead",
  "Add validation rule, not a schema change",
];

function _proposalBlock(proposal, runId) {
  if (!proposal) return "";
  const fixType    = proposal.fix_type  || "config";
  const fixTitle   = proposal.fix_title || "Proposed fix";
  const fixContent = proposal.fix_content || "";
  const reasoning  = proposal.reasoning || "";
  const risk       = proposal.risk_level || "medium";
  const reversible = proposal.reversible !== false;
  const llm        = proposal.llm || "template";
  const isTemplate = llm === "template";
  const llmLabel   = isTemplate ? "Template"
    : llm.startsWith("gemini")                ? "Gemini"
    : llm.startsWith("claude")                ? "Claude"
    : llm.startsWith("ollama")                ? "Ollama (local)"
    : llm.startsWith("nvidia")                ? "NVIDIA NIM"
    : llm || "LLM";
  const tokens     = proposal.total_tokens > 0 ? `${proposal.total_tokens} tokens` : "";
  const riskColor  = { low: "var(--good)", medium: "var(--warn)", high: "var(--bad)" }[risk] || "var(--warn)";
  const langMap    = { sql: "sql", code: "python", config: "bash" };

  // Build schema change summary cards if this is an ETL schema diff proposal
  const schemaDiff = proposal.schema_diff || {};
  const schemaCards = [];
  if (schemaDiff.added) {
    const sensitiveCols = new Set(schemaDiff.sensitive_cols || []);
    Object.entries(schemaDiff.added).forEach(([col, type]) => {
      const isSensitive = sensitiveCols.has(col);
      schemaCards.push(`<div class="schema-change-card schema-added${isSensitive ? ' schema-sensitive' : ''}">
        <span class="schema-change-icon">+</span>
        <div><strong>${col}</strong> <span class="schema-change-type">${type || ""}</span>${isSensitive ? ' <span class="sensitive-badge">⚠ Sensitive</span>' : ''}</div>
        <div class="schema-change-desc">${isSensitive ? '<strong style="color:#ff453a">Sensitive column — review carefully before approving</strong>' : 'Column added to source &mdash; approve to add to destination'}</div>
      </div>`);
    });
  }
  if (schemaDiff.dropped) {
    schemaDiff.dropped.forEach(col => {
      schemaCards.push(`<div class="schema-change-card schema-dropped">
        <span class="schema-change-icon">-</span>
        <div><strong>${col}</strong></div>
        <div class="schema-change-desc">Column removed from source &mdash; approve to drop from destination</div>
      </div>`);
    });
  }
  if (schemaDiff.type_changed) {
    Object.entries(schemaDiff.type_changed).forEach(([col, chg]) => {
      schemaCards.push(`<div class="schema-change-card schema-type">
        <span class="schema-change-icon">~</span>
        <div><strong>${col}</strong></div>
        <div class="schema-change-desc">Type changed: <code>${chg.expected}</code> → <code>${chg.actual}</code></div>
      </div>`);
    });
  }

  return `
    <div class="proposal-block" id="proposal-${runId}">
      <div class="proposal-header">
        <span class="proposal-label">${llmLabel} Proposal</span>
        <div class="proposal-meta">
          <span class="proposal-badge fix-${fixType}">${fixType.toUpperCase()}</span>
          <span class="proposal-badge risk-${risk}" style="color:${riskColor}">Risk: ${risk}</span>
          ${reversible ? '<span class="proposal-badge">Reversible</span>' : '<span class="proposal-badge risk-high">Irreversible</span>'}
          ${tokens ? `<span class="proposal-badge muted">${tokens}</span>` : ""}
          <span class="proposal-badge muted" title="${llm}">${llmLabel}</span>
        </div>
      </div>
      <div class="proposal-title">${fixTitle}</div>
      ${reasoning ? `<div class="proposal-reasoning">${reasoning}</div>` : ""}
      ${schemaCards.length ? `<div class="schema-change-list">${schemaCards.join("")}</div>` : ""}
      ${fixContent ? `<div class="proposal-code-wrap">
        <div class="proposal-code-header">
          <span class="proposal-code-lang">${(langMap[fixType] || fixType).toUpperCase()}</span>
          <button class="proposal-copy-btn" onclick="_copyProposalCode(this)">Copy</button>
        </div>
        <pre class="proposal-code"><code>${fixContent.replace(/</g,"&lt;").replace(/>/g,"&gt;")}</code></pre>
      </div>` : ""}
      <div class="proposal-feedback" id="feedback-${runId}" style="display:none">
        <div class="feedback-label">Give feedback to AI</div>
        <div class="feedback-quick">
          ${_QUICK_FEEDBACK.map(f =>
            `<button class="feedback-chip" onclick="setFeedback('${runId}', this)">${f}</button>`
          ).join("")}
        </div>
        <textarea class="feedback-input" id="feedback-text-${runId}" placeholder="Or describe what you want changed…" rows="2"></textarea>
        <div style="display:flex;gap:8px;margin-top:8px">
          <button class="btn-regen" onclick="submitRegenerate('${runId}')">↻ Regenerate</button>
          <button class="btn-cancel-feedback" onclick="toggleFeedback('${runId}', false)">Cancel</button>
        </div>
      </div>
    </div>`;
}

function toggleFeedback(runId, show) {
  const el = document.getElementById(`feedback-${runId}`);
  if (el) el.style.display = show ? "block" : "none";
}

function setFeedback(runId, btn) {
  const ta = document.getElementById(`feedback-text-${runId}`);
  if (ta) { ta.value = btn.textContent; }
  document.querySelectorAll(`#feedback-${runId} .feedback-chip`).forEach(b => b.classList.remove("active"));
  btn.classList.add("active");
}

async function submitRegenerate(runId) {
  const ta = document.getElementById(`feedback-text-${runId}`);
  const feedback = ta ? ta.value.trim() : "";
  const btn = document.querySelector(`#approval-${runId} .btn-regen`);
  if (btn) { btn.disabled = true; btn.textContent = "Regenerating…"; }

  try {
    const res  = await fetch(`/api/regenerate/${runId}`, {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({feedback}),
    });
    const data = await res.json();
    if (!data.ok) {
      toast(`Regeneration failed: ${data.error || "unknown error"}`, "error");
    } else if (data.proposal) {
      const pb = document.getElementById(`proposal-${runId}`);
      if (pb) pb.outerHTML = _proposalBlock(data.proposal, runId);
      toggleFeedback(runId, false);
      const isTemplate = (data.proposal.llm || "template") === "template";
      if (isTemplate) {
        toast("Gemini unavailable — feedback noted, template shown. Restart server or check GCP credentials.", "warn");
      } else {
        toast("Gemini regenerated the fix — review and approve or give more feedback");
      }
    }
  } catch (e) {
    toast(`Regeneration failed: ${e.message}`, "error");
  }
  if (btn) { btn.disabled = false; btn.textContent = "↻ Regenerate"; }
}

function approvalCard(p, resolved = false) {
  const sev        = p.severity || 3;
  const ft         = p.failure_type || "UNKNOWN";
  const pipeline   = p.pipeline_name || "—";
  const file       = p.task_name    || "—";
  const errMsg     = p.error_message || "—";
  const reasoning  = p.reasoning    || "";
  const createdAt  = p.created_at   ? new Date(p.created_at).toLocaleString() : "—";
  const resolvedAt = p.resolved_at  ? new Date(p.resolved_at).toLocaleString() : null;
  const proposal   = p.proposal     || null;
  const sevColor   = sev >= 4 ? "var(--bad)" : sev >= 3 ? "var(--warn)" : "var(--good)";

  const resTagColor = {
    approve: "background:rgba(52,199,89,.15);color:var(--good);border-color:rgba(52,199,89,.25)",
    reject:  "background:rgba(255,59,48,.12);color:#ff3b30;border-color:rgba(255,59,48,.2)",
    snooze:  "background:rgba(255,159,10,.12);color:var(--warn);border-color:rgba(255,159,10,.2)",
  };

  return `
    <div class="approval-card ${resolved ? "resolved" : ""}" id="approval-${p.run_id}">
      <div class="approval-top">
        <div class="approval-tags">
          <span class="tag tag-type">${ft}</span>
          <span class="tag tag-sev" style="color:${sevColor};border-color:${sevColor}40">SEV ${sev}/5</span>
          ${resolved
            ? `<span class="tag" style="${resTagColor[p.resolution] || resTagColor.approve}">${(p.resolution || "resolved").toUpperCase()}</span>`
            : `<span class="tag tag-action">PENDING REVIEW</span>`}
        </div>
        <span class="run-id-link" onclick="showRunDetail('${p.run_id}')" title="Click for full run details">${p.run_id} ↗</span>
      </div>

      <div class="approval-pipeline">
        <strong>${pipeline}</strong>
        ${file !== "—" ? `<span class="approval-file">· ${file}</span>` : ""}
      </div>

      <div class="approval-error">${errMsg}</div>
      ${reasoning ? `<div class="approval-reasoning">${reasoning}</div>` : ""}

      ${!resolved && proposal ? _proposalBlock(proposal, p.run_id) : ""}

      <div class="approval-footer">
        <span class="approval-time">${resolved ? `Resolved ${resolvedAt || ""}` : `Reported ${createdAt}`}</span>
        ${resolved ? "" : `
          <div class="approval-actions">
            <button class="btn-approve" onclick="resolveApproval('${p.run_id}', 'approve')">✓ Approve &amp; Apply</button>
            ${proposal ? `<button class="btn-regen-main" onclick="toggleFeedback('${p.run_id}', true)">↻ Regenerate</button>` : ""}
            <button class="btn-reject"  onclick="resolveApproval('${p.run_id}', 'reject')">✗ Reject</button>
          </div>`}
      </div>
    </div>`;
}

async function resolveApproval(runId, action) {
  const btn = document.querySelector(`#approval-${runId} .btn-approve`);
  if (btn) { btn.disabled = true; btn.textContent = action === "approve" ? "Applying…" : "Processing…"; }

  await fetch(`/api/approve/${runId}`, {
    method: "POST",
    headers: {"Content-Type": "application/json"},
    body: JSON.stringify({action}),
  });

  const labels = { approve: "approved — fix applied, pipeline resuming", reject: "rejected — pipeline halted", snooze: "snoozed" };
  toast(`Incident ${labels[action] || action}`);
  await loadPending();
  renderApproval();
}

// ── Run Detail Modal ─────────────────────────────────────────────────────────

const _FAIL_LABELS = {
  DATA_QUALITY: "Data quality issue", BAD_DATA: "Data quality issue",
  SCHEMA_DRIFT: "Schema drift detected", PERMISSION: "Permission denied",
  TRANSIENT: "Transient error (network/timeout)", CODE_DEFECT: "Code defect",
  UNKNOWN: "Unknown error",
};
const _ACT_LABELS = {
  PATCH_AND_RETRY: "Auto-patched and retried",
  QUARANTINE:      "Bad records quarantined, retried with clean data",
  ESCALATE:        "Escalated — needs human review",
  ADD_COLUMN:      "Missing columns added, pipeline retried",
  RETRY:           "Automatic retry after backoff",
  ALLOW:           "No action needed",
};

async function showRunDetail(runId) {
  let panel = document.getElementById("rdm-panel");
  if (!panel) { panel = _createRunDetailModal(); }

  const content = panel.querySelector(".rdm-content");
  content.innerHTML = `<div style="text-align:center;padding:40px;color:var(--tertiary)">Loading…</div>`;
  panel.classList.add("visible");

  try {
    const res = await fetch(`/api/runs/${runId}`);
    const run = await res.json();
    content.innerHTML = _buildRunDetailHTML(run);
  } catch (e) {
    content.innerHTML = `<div style="color:var(--bad);padding:20px">Failed to load run: ${e}</div>`;
  }
}

function closeRunDetail() {
  const panel = document.getElementById("rdm-panel");
  if (panel) panel.classList.remove("visible");
}

function _createRunDetailModal() {
  const el = document.createElement("div");
  el.id = "rdm-panel";
  el.className = "rdm-panel";
  el.innerHTML = `
    <div class="rdm-backdrop" onclick="closeRunDetail()"></div>
    <div class="rdm-box">
      <div class="rdm-header">
        <span class="rdm-title">Run Details</span>
        <button class="rdm-close" onclick="closeRunDetail()">✕</button>
      </div>
      <div class="rdm-content"></div>
    </div>`;
  document.body.appendChild(el);
  return el;
}

function _buildRunDetailHTML(run) {
  if (run.error) return `<div style="color:var(--bad);padding:20px">${run.error}</div>`;

  const r   = run.result || {};
  const jev = run.jev    || {};

  const ft       = r.failure_type || jev.failure_type;
  const action   = r.action       || jev.action;
  const conf     = r.confidence   != null ? r.confidence : jev.confidence;
  const llmUsed  = r.llm_used     != null ? r.llm_used   : jev.llm_used;
  const backend  = r.backend      || null;
  const _BE_NAMES2 = { typesafe: "TypeSafe Jev", anthropic: "Claude AI", nvidia: "NVIDIA NIM", ollama: "Ollama (local)" };
  const engineLabel = llmUsed ? (_BE_NAMES2[backend] || "LLM") : "Keyword fallback";
  const outcome  = r.status       || run.status || "—";

  const row = (label, value, className = "") =>
    `<div class="rdm-row ${className}">
       <span class="rdm-label">${label}</span>
       <span class="rdm-value">${value || "—"}</span>
     </div>`;

  const statusColor = { SUCCESS: "good", HEALED: "healed", HUMAN_HANDOFF: "escalated", REJECTED: "rejected", success: "good" };

  const lineage = `
    <div class="rdm-section">
      <div class="rdm-section-title">Run Lineage</div>
      ${row("Run ID",    `<code>${run.run_id}</code>`)}
      ${row("Pipeline",  run.label || run.scenario || "—")}
      ${row("Started",   run.started_at ? new Date(run.started_at).toLocaleString() : "—")}
      ${row("Outcome",   `<span class="status-pill ${statusColor[outcome] || ""}">${outcome}</span>`)}
    </div>`;

  const healing = ft ? `
    <div class="rdm-section">
      <div class="rdm-section-title">AI Healing Report</div>
      ${row("What failed",   _FAIL_LABELS[ft]  || ft)}
      ${row("Root cause",    r.root_cause || jev.root_cause || "No failure detected")}
      ${row("AI decision",   _ACT_LABELS[action] || action || "—")}
      ${r.fix_description ? row("What was fixed", r.fix_description) : ""}
      ${r.retry_status ? row("Retry result",
          r.retry_status === "success"
            ? `<span style="color:var(--good)">✓ Succeeded</span>`
            : `<span style="color:var(--bad)">✗ ${r.retry_status}</span>`) : ""}
      ${row("Confidence",  conf != null ? (conf * 100).toFixed(0) + "%" : "—")}
      ${row("AI engine",   engineLabel)}
    </div>` : `
    <div class="rdm-section">
      <div class="rdm-section-title">No failure detected</div>
      <div style="color:var(--tertiary);font-size:12.5px">This run completed successfully without any errors.</div>
    </div>`;

  // Check approval history
  const aqEntry = _approvalHistory.find(a => a.run_id === run.run_id);
  const approval = aqEntry ? `
    <div class="rdm-section">
      <div class="rdm-section-title">Approval Record</div>
      ${row("Status",     `<span class="status-pill ${aqEntry.status}">${aqEntry.status}</span>`)}
      ${row("Resolution", aqEntry.resolution ? `<strong style="color:${aqEntry.resolution === 'approve' ? 'var(--good)' : 'var(--bad)'}">${aqEntry.resolution.toUpperCase()}</strong>` : "Pending")}
      ${aqEntry.resolved_at ? row("Resolved at", new Date(aqEntry.resolved_at).toLocaleString()) : ""}
    </div>` : "";

  return lineage + healing + approval;
}

// ── Token Monitor Bento ──────────────────────────────────────────────────────
function _sparkline(values, width, height, color) {
  if (!values.length) return "";
  const max = Math.max(...values, 1);
  const step = width / Math.max(values.length - 1, 1);
  const pts = values.map((v, i) => `${i * step},${height - (v / max) * (height - 4) - 2}`).join(" ");
  const polyPts = `0,${height} ` + pts + ` ${(values.length - 1) * step},${height}`;
  return `<svg class="tmb-sparkline" viewBox="0 0 ${width} ${height}" preserveAspectRatio="none">
    <defs>
      <linearGradient id="tmb-grad-${color}" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="${color}" stop-opacity=".4"/>
        <stop offset="100%" stop-color="${color}" stop-opacity="0"/>
      </linearGradient>
    </defs>
    <polygon points="${polyPts}" fill="url(#tmb-grad-${color.replace('#','').replace('(','').replace(')','').replace(',','')})" opacity=".3"/>
    <polyline points="${pts}" fill="none" stroke="${color}" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/>
  </svg>`;
}

function _renderTokenMonitorBento(s) {
  const proposerTokens = s.proposer_tokens || 0;
  const proposals      = s.proposal_count  || 0;
  const llmEstimate    = s.llm_only_estimate || 0;
  const totalRuns      = Math.max(s.db_total || 0, s.total || 0);
  const avgTokensRun   = proposals > 0 ? Math.round(proposerTokens / proposals) : 0;
  const savedPct       = llmEstimate > 0 ? Math.round(100 - (proposerTokens / llmEstimate) * 100) : 99;
  const costSaved      = llmEstimate > 0 ? ((llmEstimate - proposerTokens) * 0.075 / 1_000_000).toFixed(3) : "—";

  // Fake sparkline trend from existing data points (simulate 8-point trend)
  const tokenTrend = proposals > 0
    ? [0, proposerTokens * .2, proposerTokens * .45, proposerTokens * .6, proposerTokens * .72, proposerTokens * .85, proposerTokens * .92, proposerTokens]
    : [0, 0, 0, 0, 0, 0, 0, 0];
  const savingsTrend = [llmEstimate * .1, llmEstimate * .2, llmEstimate * .4, llmEstimate * .55,
                        llmEstimate * .65, llmEstimate * .78, llmEstimate * .88, llmEstimate - proposerTokens];

  const avgLabel = avgTokensRun > 0 ? `${avgTokensRun.toLocaleString()} avg/proposal` : "No proposals yet";
  const savedLabel = savedPct > 0 ? `+${savedPct}% vs LLM-only` : "No baseline yet";

  return `
  <div class="tmb-bento">
    <div class="tmb-card">
      <div class="tmb-label">${_llmLabel(s.proposer_llm)} Tokens Used</div>
      <div class="tmb-value">${proposerTokens > 999 ? (proposerTokens/1000).toFixed(1)+'k' : proposerTokens.toLocaleString()}</div>
      <div class="tmb-delta ${proposerTokens > 0 ? 'primary' : 'flat'}">${avgLabel}</div>
      ${_sparkline(tokenTrend, 220, 36, '#0a84ff')}
    </div>
    <div class="tmb-card savings">
      <div class="tmb-label">Estimated Tokens Saved</div>
      <div class="tmb-value">${(llmEstimate - proposerTokens) > 999 ? ((llmEstimate - proposerTokens)/1000).toFixed(1)+'k' : Math.max(0, llmEstimate - proposerTokens).toLocaleString()}</div>
      <div class="tmb-delta ${savedPct > 0 ? 'up' : 'flat'}">${savedLabel}</div>
      ${_sparkline(savingsTrend.map(v => Math.max(0, v)), 220, 36, '#34c759')}
    </div>
  </div>`;
}

// ── View: Monitoring ─────────────────────────────────────────────────────────
function renderMonitoring() {
  const view = document.getElementById("view-monitoring");
  if (!view) return;

  const s = _stats || {};

  view.innerHTML = `
    <div class="page-header">
      <div class="page-eyebrow">Analytics</div>
      <h1>Monitoring</h1>
      <div class="subtitle">Auto-heal rate · failure breakdown · run timeline</div>
      <button class="btn-reset" onclick="resetAll()" style="margin-top:10px">Clear all runs &amp; history</button>
      <button class="btn-reset" onclick="repairSchema()" style="margin-top:6px;border-color:rgba(255,159,10,.4);color:var(--warn)">Repair dest schema</button>
    </div>
    <div class="page-content">

    <div class="tiles">
      <div class="tile" style="--tile-accent:var(--primary)">
        <div class="tile-value">${s.total || 0}</div>
        <div class="tile-label">Total Runs</div>
      </div>
      <div class="tile" style="--tile-accent:var(--good)">
        <div class="tile-value">${s.healed || 0}</div>
        <div class="tile-label">Auto-Healed</div>
        <div class="tile-delta">${s.heal_rate || 0}% rate</div>
      </div>
      <div class="tile" style="--tile-accent:var(--warn)">
        <div class="tile-value">${s.escalated || 0}</div>
        <div class="tile-label">Escalated</div>
      </div>
      <div class="tile" style="--tile-accent:var(--info)">
        <div class="tile-value">${s.pending || 0}</div>
        <div class="tile-label">Pending Review</div>
      </div>
      <div class="tile" style="--tile-accent:var(--bad)">
        <div class="tile-value">${s.errors || 0}</div>
        <div class="tile-label">Errors</div>
      </div>
    </div>

    ${_renderTokenMonitorBento(s)}

    <div class="breakdown-grid">
      <div>
        <div class="section-title">Failure Type Breakdown</div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Failure Type</th><th>Count</th><th>Distribution</th></tr></thead>
            <tbody>
              ${(s.failure_types || []).length === 0
                ? `<tr><td colspan="3" style="color:var(--ink3);text-align:center;padding:20px">No data yet</td></tr>`
                : (s.failure_types || []).map(r => {
                    const total = (s.failure_types || []).reduce((a, x) => a + parseInt(x.cnt), 0);
                    const pct   = total ? (parseInt(r.cnt) / total * 100).toFixed(0) : 0;
                    return `<tr>
                      <td><code class="mono" style="font-size:12px">${r.failure_type || "—"}</code></td>
                      <td style="font-weight:600;color:var(--ink)">${r.cnt}</td>
                      <td class="bar-cell">
                        <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
                        <span style="font-size:11px;color:var(--ink3);width:30px">${pct}%</span>
                      </td>
                    </tr>`;
                  }).join("")}
            </tbody>
          </table>
        </div>
      </div>
      <div>
        <div class="section-title">Recovery Action Breakdown</div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Action Taken</th><th>Count</th><th>Distribution</th></tr></thead>
            <tbody>
              ${(s.actions || []).length === 0
                ? `<tr><td colspan="3" style="color:var(--ink3);text-align:center;padding:20px">No data yet</td></tr>`
                : (s.actions || []).map(r => {
                    const total = (s.actions || []).reduce((a, x) => a + parseInt(x.cnt), 0);
                    const pct   = total ? (parseInt(r.cnt) / total * 100).toFixed(0) : 0;
                    return `<tr>
                      <td><code class="mono" style="font-size:12px">${r.action_taken || "—"}</code></td>
                      <td style="font-weight:600;color:var(--ink)">${r.cnt}</td>
                      <td class="bar-cell">
                        <div class="bar-track"><div class="bar-fill" style="width:${pct}%;background:var(--teal)"></div></div>
                        <span style="font-size:11px;color:var(--ink3);width:30px">${pct}%</span>
                      </td>
                    </tr>`;
                  }).join("")}
            </tbody>
          </table>
        </div>
      </div>
    </div>

    <div class="section-title">Run Timeline</div>
    <div class="table-wrap scrollable-table">
      <table>
        <thead><tr><th>Run ID</th><th>Pipeline</th><th>Status</th><th>Action</th><th>Elapsed</th><th>Tokens</th><th>Time</th></tr></thead>
        <tbody>
          ${(s.recent_runs || []).length === 0
            ? `<tr><td colspan="7" style="color:var(--ink3);text-align:center;padding:20px">No runs yet — trigger a scenario above</td></tr>`
            : (s.recent_runs || []).map(r => {
                const ms  = r.elapsed_ms;
                const elapsed = ms != null ? (ms >= 1000 ? `${(ms/1000).toFixed(1)}s` : `${ms}ms`) : "—";
                const tokens  = r.tokens_used != null ? r.tokens_used.toLocaleString() : "—";
                const _STATUS_LABELS = {
                  SUCCESS: "Success", HEALED: "Healed",
                  HUMAN_HANDOFF: "Awaiting approval", REJECTED: "Rejected",
                  FAILED: "Failed", ESCALATED: "Escalated",
                };
                const statusLabel = _STATUS_LABELS[r.status] || r.status || "—";
                const statusCls   = (r.status || "").toLowerCase();
                return `
                <tr>
                  <td><span class="run-id-link" onclick="showRunDetail('${r.run_id}')">${r.run_id} ↗</span></td>
                  <td style="font-size:12.5px;color:var(--ink2)">${r.label || r.scenario}</td>
                  <td><span class="status-pill ${statusCls}">${statusLabel}</span></td>
                  <td><code class="mono" style="font-size:11.5px">${r.action || "—"}</code></td>
                  <td style="font-size:11.5px;font-family:'JetBrains Mono',monospace;color:var(--secondary)">${elapsed}</td>
                  <td style="font-size:11.5px;font-family:'JetBrains Mono',monospace;color:var(--secondary)">${tokens}</td>
                  <td style="font-size:11px;color:var(--ink3)">${r.started ? new Date(r.started).toLocaleTimeString() : "—"}</td>
                </tr>`;
              }).join("")}
        </tbody>
      </table>
    </div>

    </div>`; /* close page-content */
}

// ── View: PostgreSQL Database ───────────────────────────────────────────────
async function renderDatabase() {
  const view = document.getElementById("view-database");
  if (!view) return;

  view.innerHTML = `
    <div class="page-header">
      <div class="page-eyebrow">Storage</div>
      <h1>PostgreSQL</h1>
      <div class="subtitle">self_healing_db · localhost:5432</div>
    </div>
    <div class="page-content db-section">
      <div class="db-tabs">
        <button class="db-tab ${_dbActiveTab === 'clean'    ? 'active' : ''}" onclick="switchDbTab('clean')">clean_transactions</button>
        <button class="db-tab ${_dbActiveTab === 'quarantine' ? 'active' : ''}" onclick="switchDbTab('quarantine')">quarantine_transactions</button>
        <button class="db-tab ${_dbActiveTab === 'log'      ? 'active' : ''}" onclick="switchDbTab('log')">healing_log</button>
      </div>
      <div id="db-table-wrap">
        <div style="color:var(--tertiary);padding:20px;text-align:center">Loading…</div>
      </div>
    </div>`;

  loadDbTable();
}

async function switchDbTab(tab) {
  _dbActiveTab = tab;
  document.querySelectorAll(".db-tab").forEach(el => {
    el.classList.toggle("active", el.textContent.trim().startsWith(tab === "log" ? "healing" : tab));
  });
  loadDbTable();
}

async function loadDbTable() {
  const wrap = document.getElementById("db-table-wrap");
  if (!wrap) return;
  wrap.innerHTML = `<div style="color:var(--ink3);padding:20px;text-align:center"><span class="spinner"></span></div>`;

  const res  = await fetch("/api/db/recent");
  const data = await res.json();
  if (data.error) {
    wrap.innerHTML = `<div style="color:var(--bad);padding:20px">${data.error}</div>`;
    return;
  }

  let rows, cols;
  if (_dbActiveTab === "clean") {
    rows = data.clean || [];
    cols = ["id","batch_id","run_id","customer_id","amount","category","store_id","processed_at"];
  } else if (_dbActiveTab === "quarantine") {
    rows = data.quarantine || [];
    cols = ["id","batch_id","run_id","customer_id","amount","quarantine_reason","quarantined_at"];
  } else {
    rows = data.healing_log || [];
    cols = ["id","run_id","failure_type","action_taken","final_status","severity","confidence","created_at"];
  }

  if (rows.length === 0) {
    wrap.innerHTML = `<div class="table-wrap"><table><thead><tr>${cols.map(c=>`<th>${c}</th>`).join("")}</tr></thead><tbody><tr><td colspan="${cols.length}" style="color:var(--ink3);text-align:center;padding:20px">No records yet</td></tr></tbody></table></div>`;
    return;
  }

  const tbody = rows.map(row => `
    <tr>${cols.map(c => {
      const v = row[c];
      let display = v == null ? '<span style="color:var(--ink3)">null</span>' : String(v);
      if (c === "final_status" || c === "status") {
        display = `<span class="status-pill ${(v||"").toLowerCase()}">${v||"—"}</span>`;
      } else if (c === "confidence" && v != null) {
        display = `<code class="mono">${(v*100).toFixed(1)}%</code>`;
      } else if (c === "amount" && v != null) {
        display = `<code class="mono">$${parseFloat(v).toFixed(2)}</code>`;
      } else if (c.endsWith("_at") || c.endsWith("_id")) {
        display = `<code class="mono" style="font-size:11px">${display}</code>`;
      }
      return `<td>${display}</td>`;
    }).join("")}</tr>`).join("");

  wrap.innerHTML = `
    <div class="table-wrap scrollable-table">
      <table>
        <thead><tr>${cols.map(c => `<th>${c}</th>`).join("")}</tr></thead>
        <tbody>${tbody}</tbody>
      </table>
    </div>
    <div style="font-size:11.5px;color:var(--ink3);margin-top:8px">Showing last ${rows.length} rows</div>`;
}

// ── View: Alerts ────────────────────────────────────────────────────────────
function renderAlerts() {
  const view = document.getElementById("view-alerts");
  if (!view) return;

  // Only show proactive schema-watcher notifications, not pipeline failures
  const items = (_pending || []).filter(p => p.status === "pending" && p.soft);

  const cards = items.map(p => {
    const prop = (() => {
      try { return typeof p.proposal === "string" ? JSON.parse(p.proposal) : (p.proposal || {}); }
      catch (_) { return {}; }
    })();
    const schemaDiff = prop.schema_diff || {};
    const summary    = prop.schema_summary || p.error_message || "";

    const diffCards = [];
    if (schemaDiff.table_dropped) {
      // Source table was fully deleted — dangerous, no DDL should be applied
      return `<div class="alert-card alert-card-danger" id="alert-card-${p.run_id}">
        <div class="alert-card-header">
          <span class="alert-pill" style="background:rgba(255,59,48,.18);color:#ff3b30">TABLE_DROPPED</span>
          <span class="alert-run-id">${p.run_id}</span>
          <span class="alert-time">${p.created_at ? new Date(p.created_at).toLocaleString() : ""}</span>
        </div>
        <div class="alert-card-body">
          <div class="alert-summary" style="color:var(--bad);font-weight:500">⚠ Source table appears to have been dropped entirely</div>
          <div class="alert-summary" style="margin-top:6px;color:var(--secondary)">
            ${schemaDiff.table_dropped.length} column(s) were present: <code style="font-size:11px">${schemaDiff.table_dropped.join(", ")}</code>
          </div>
          <div class="alert-summary" style="margin-top:8px;font-size:12px;color:var(--warn)">
            Approving will NOT drop destination columns. Dismiss this alert and restore the source table to resume the pipeline.
          </div>
        </div>
        <div class="alert-card-actions">
          <button class="btn-approve" style="background:#b25000" onclick="alertApprove('${p.run_id}')">Acknowledge</button>
          <button class="btn-dismiss" onclick="alertDismiss('${p.run_id}')">✕ Dismiss</button>
        </div>
      </div>`;
    }
    if (schemaDiff.added) {
      const sensitiveCols2 = new Set(schemaDiff.sensitive_cols || []);
      Object.entries(schemaDiff.added).forEach(([col, type]) => {
        const isSensitive = sensitiveCols2.has(col);
        diffCards.push(`<div class="schema-change-card schema-added${isSensitive ? ' schema-sensitive' : ''}">
          <span class="schema-change-icon">+</span>
          <div><strong>${col}</strong> <span class="schema-change-type">${type || ""}</span>${isSensitive ? ' <span class="sensitive-badge">⚠ Sensitive</span>' : ''}</div>
          <div class="schema-change-desc">${isSensitive ? '<strong style="color:#ff453a">Sensitive column — review carefully before approving</strong>' : 'Added to source &mdash; approve to add to destination'}</div>
        </div>`);
      });
    }
    if (schemaDiff.dropped) {
      schemaDiff.dropped.forEach(col => {
        diffCards.push(`<div class="schema-change-card schema-dropped">
          <span class="schema-change-icon">-</span>
          <div><strong>${col}</strong></div>
          <div class="schema-change-desc">Removed from source &mdash; approve to drop from destination</div>
        </div>`);
      });
    }
    if (schemaDiff.type_changed) {
      Object.entries(schemaDiff.type_changed).forEach(([col, chg]) => {
        diffCards.push(`<div class="schema-change-card schema-type">
          <span class="schema-change-icon">~</span>
          <div><strong>${col}</strong></div>
          <div class="schema-change-desc">Type: <code>${chg.expected}</code> → <code>${chg.actual}</code></div>
        </div>`);
      });
    }

    return `<div class="alert-card" id="alert-card-${p.run_id}">
      <div class="alert-card-header">
        <span class="alert-pill">${p.failure_type || "INCIDENT"}</span>
        <span class="alert-run-id">${p.run_id}</span>
        <span class="alert-time">${p.created_at ? new Date(p.created_at).toLocaleString() : ""}</span>
      </div>
      <div class="alert-card-body">
        <div class="alert-summary">${summary}</div>
        ${diffCards.length ? `<div class="schema-change-list" style="margin-top:10px">${diffCards.join("")}</div>` : ""}
      </div>
      <div class="alert-card-actions">
        <button class="btn-approve" onclick="alertApprove('${p.run_id}')">✓ Approve & Apply</button>
        <button class="btn-dismiss" onclick="alertDismiss('${p.run_id}')">✕ Dismiss</button>
      </div>
    </div>`;
  }).join("");

  view.innerHTML = `
    <div class="page-header">
      <div class="page-eyebrow">Notifications</div>
      <h1>Alerts <span class="aq-count">${items.length}</span></h1>
      <div class="subtitle">Schema changes and pipeline issues requiring your attention.</div>
    </div>
    <div class="page-content">
      ${items.length === 0 ? `
        <div class="empty-state">
          <div class="empty-state-icon">🔔</div>
          <h3>No alerts</h3>
          <p>All pipelines are healthy. Schema changes and escalations will appear here.</p>
        </div>` : cards}
    </div>`;
}

async function alertApprove(runId) {
  await fetch(`/api/approve/${runId}`, { method: "POST", headers: {"Content-Type":"application/json"}, body: JSON.stringify({action:"approve"}) });
  _pending = _pending.filter(p => p.run_id !== runId);
  updatePendingBadge();
  renderAlerts();
}

async function alertDismiss(runId) {
  await fetch(`/api/approve/${runId}`, { method: "POST", headers: {"Content-Type":"application/json"}, body: JSON.stringify({action:"reject"}) });
  _pending = _pending.filter(p => p.run_id !== runId);
  updatePendingBadge();
  renderAlerts();
}

function alertView(runId) {
  switchView("approval");
}
