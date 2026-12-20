from pathlib import Path
import shutil
import time
import py_compile

root = Path.cwd()
browser_path = root / "ui" / "browser_live.py"
studio_path = root / "ui" / "PipelineStudio.py"

browser_old = browser_path.read_text(encoding="utf-8-sig")
studio_old = studio_path.read_text(encoding="utf-8-sig")

if 'const ORDER = [' not in browser_old:
    raise SystemExit("Unexpected browser_live.py version. No files changed.")

if 'browser_live.render(mode=mode, height=430)' not in studio_old:
    raise SystemExit("Could not find the existing Studio browser component.")

browser_source = r"""
from __future__ import annotations

import json
import streamlit.components.v1 as components


def render(run_id: str = "", mode: str = "enterprise", height: int = 430):
    run_id = str(run_id or "").strip()
    mode = str(mode or "enterprise").strip()

    config = json.dumps({"run_id": run_id, "mode": mode})

    html = r'''
<!doctype html>
<html>
<head>
<meta charset="utf-8">
<style>
* { box-sizing: border-box; }

body {
    margin: 0;
    background: transparent;
    color: #e5e7eb;
    font-family: Inter, ui-sans-serif, system-ui, "Segoe UI", sans-serif;
}

.dd-live {
    margin: 8px 0 18px;
    padding: 18px;
    border: 1px solid rgba(148,163,184,.22);
    border-radius: 20px;
    background: linear-gradient(145deg,rgba(30,41,59,.55),rgba(15,23,42,.65));
    backdrop-filter: blur(18px) saturate(160%);
    -webkit-backdrop-filter: blur(18px) saturate(160%);
    box-shadow: 0 14px 40px rgba(0,0,0,.28), inset 0 1px 0 rgba(255,255,255,.06);
    width: 100%;
}

.dd-live-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    margin-bottom: 16px;
}

.dd-live-title { color:#f8fafc; font-size:16px; font-weight:800; }
.dd-live-sub { color:#94a3b8; font-size:10px; margin-top:3px; }

.dd-live-badge {
    white-space: nowrap;
    font-size: 9px;
    font-weight: 850;
    letter-spacing: .08em;
    color: #94a3b8;
}

.dd-live-badge.live { color:#60a5fa; }
.dd-live-badge.success { color:#4ade80; }
.dd-live-badge.failed { color:#f87171; }

.dd-flow {
    display: flex;
    align-items: center;
    gap: 5px;
    overflow-x: auto;
    padding: 3px 2px 9px;
    scrollbar-width: thin;
}

.dd-stage {
    position: relative;
    flex: 1 0 118px;
    min-height: 105px;
    padding: 12px;
    border-radius: 14px;
    border: 1px solid rgba(148,163,184,.16);
    background: rgba(255,255,255,.045);
    backdrop-filter: blur(10px);
    -webkit-backdrop-filter: blur(10px);
    box-shadow: inset 0 1px 0 rgba(255,255,255,.05);
    transition: border-color .3s ease, box-shadow .3s ease;
    overflow: hidden;
}

.dd-stage.waiting { opacity: .42; }

.dd-stage.complete {
    border-color: rgba(74,222,128,.4);
    background: rgba(74,222,128,.05);
}

.dd-stage.active {
    border-color: rgba(96,165,250,.85);
    background: rgba(96,165,250,.08);
    box-shadow: 0 0 28px rgba(59,130,246,.28), inset 0 1px 0 rgba(255,255,255,.08);
    animation: dd-glass-pulse 2.2s ease-in-out infinite;
}

.dd-stage.active::before {
    content: "";
    position: absolute;
    inset: 0;
    background: linear-gradient(120deg,transparent 30%,rgba(255,255,255,.10) 50%,transparent 70%);
    background-size: 220% 100%;
    animation: dd-glass-sheen 2.4s ease-in-out infinite;
    pointer-events: none;
}

@keyframes dd-glass-pulse {
    0%,100% { box-shadow:0 0 28px rgba(59,130,246,.28),inset 0 1px 0 rgba(255,255,255,.08); }
    50% { box-shadow:0 0 40px rgba(59,130,246,.45),inset 0 1px 0 rgba(255,255,255,.12); }
}

@keyframes dd-glass-sheen {
    0% { background-position:130% 0; }
    100% { background-position:-30% 0; }
}

.dd-stage.failed {
    border-color: rgba(248,113,113,.72);
    background: rgba(127,29,29,.22);
}

.dd-stage.cancelled { border-color:rgba(251,191,36,.5); }

.dd-stage-name {
    color: #cbd5e1;
    font-size: 9px;
    font-weight: 850;
    letter-spacing: .08em;
}

.dd-stage-state {
    color: #64748b;
    font-size: 8px;
    font-weight: 800;
    margin-top: 5px;
}

.dd-stage.active .dd-stage-state { color:#93c5fd; }
.dd-stage.complete .dd-stage-state { color:#86efac; }
.dd-stage.failed .dd-stage-state { color:#fca5a5; }

.dd-stage-rows {
    color: #f1f5f9;
    font-size: 11px;
    font-weight: 800;
    margin-top: 27px;
}

.dd-stage-message {
    color: #64748b;
    font-size: 8px;
    margin-top: 4px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}

.dd-connector {
    position: relative;
    flex: 0 0 28px;
    height: 2px;
    background: #334155;
}

.dd-connector.flowing {
    background: #3b82f6;
    box-shadow: 0 0 8px rgba(59,130,246,.55);
}

.dd-connector.flowing::after {
    content: "";
    position: absolute;
    width: 6px;
    height: 6px;
    top: -2px;
    left: 0;
    border-radius: 50%;
    background: #60a5fa;
    box-shadow: 0 0 8px rgba(96,165,250,.8);
    animation: dd-connector-flow 1s linear infinite;
}

.dd-connector.failed { background:#ef4444; }

.dd-packets {
    position: absolute;
    left: 12px;
    right: 12px;
    top: 49px;
    height: 8px;
    visibility: hidden;
}

.dd-stage.active .dd-packets { visibility: visible; }

.dd-packets i {
    position: absolute;
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: #60a5fa;
    box-shadow: 0 0 8px rgba(96,165,250,.8);
    animation: dd-packet-flow 1.15s linear infinite;
}

.dd-packets i:nth-child(2) { animation-delay:.2s; }
.dd-packets i:nth-child(3) { animation-delay:.4s; }
.dd-packets i:nth-child(4) { animation-delay:.6s; }
.dd-packets i:nth-child(5) { animation-delay:.8s; }

.dd-metrics {
    display: flex;
    gap: 7px;
    flex-wrap: wrap;
    margin-top: 10px;
}

.dd-metric {
    padding: 7px 10px;
    border-radius: 9px;
    background: rgba(30,41,59,.60);
    color: #94a3b8;
    font-size: 9px;
}

.dd-metric b { color:#e2e8f0; }

.dd-live-footer {
    display: flex;
    justify-content: space-between;
    gap: 10px;
    margin-top: 12px;
    color: #64748b;
    font-size: 9px;
}

@keyframes dd-packet-flow {
    0% { left:0%; opacity:0; }
    15% { opacity:1; }
    80% { opacity:1; }
    100% { left:95%; opacity:0; }
}

@keyframes dd-connector-flow {
    0% { left:0; opacity:0; }
    15% { opacity:1; }
    85% { opacity:1; }
    100% { left:calc(100% - 6px); opacity:0; }
}

</style>
</head>

<body>
<div class="dd-live">
    <div class="dd-live-head">
        <div>
            <div class="dd-live-title">Live Pipeline Execution</div>
            <div class="dd-live-sub" id="run-label">Discovering active DataDoctorAI pipeline...</div>
        </div>
        <div class="dd-live-badge" id="lifecycle">CONNECTING</div>
    </div>

    <div class="dd-flow" id="dd-flow"></div>

    <div class="dd-metrics">
        <div class="dd-metric">Input <b id="metric-in">—</b></div>
        <div class="dd-metric">Output <b id="metric-out">—</b></div>
        <div class="dd-metric">Quality <b id="metric-quality">—</b></div>
        <div class="dd-metric">Repairs <b id="metric-repairs">—</b></div>
        <div class="dd-metric">Failed checks <b id="metric-failed">—</b></div>
    </div>

    <div class="dd-live-footer">
        <span id="connection-state">Monitoring Databricks execution</span>
        <span id="updated">Connecting...</span>
    </div>
</div>

<script>
const CONFIG = __CONFIG__;

let currentRunId = String(CONFIG.run_id || "").trim();
let currentMode = String(CONFIG.mode || "enterprise").trim();
let polling = false;
let terminalTimer = null;

const ORDER = [
    "source", "bronze", "profiling", "quality",
    "repair", "silver", "gold"
];

const LABELS = {
    source:"SOURCE", bronze:"BRONZE", profiling:"PROFILING",
    quality:"QUALITY", repair:"AI REPAIR", silver:"SILVER", gold:"GOLD"
};

const ACTIVE = ["running", "repairing", "retrying"];
const flow = document.getElementById("dd-flow");

function buildFlowOnce() {
    const parts = [];

    ORDER.forEach((stage, index) => {
        parts.push(`
            <div class="dd-stage waiting" data-stage="${stage}">
                <div class="dd-stage-name">${LABELS[stage]}</div>
                <div class="dd-stage-state">WAITING</div>
                <div class="dd-packets">
                    <i></i><i></i><i></i><i></i><i></i>
                </div>
                <div class="dd-stage-rows">Awaiting data</div>
                <div class="dd-stage-message"></div>
            </div>
        `);

        if (index < ORDER.length - 1) {
            parts.push(`<div class="dd-connector" data-connector="${stage}"></div>`);
        }
    });

    // Build the elements only once. Polling updates their content and classes,
    // never replacing the nodes or restarting their CSS animations.
    flow.innerHTML = parts.join("");
}

function stateClass(state) {
    const s = String(state || "waiting").toLowerCase();
    if (ACTIVE.includes(s)) return "active";
    if (s === "success") return "complete";
    if (s === "failed" || s === "error") return "failed";
    if (s === "cancelled") return "cancelled";
    return "waiting";
}

function stateLabel(state) {
    return String(state || "waiting").replaceAll("_", " ").toUpperCase();
}

function numberText(value) {
    if (value === null || value === undefined || value === "") return "—";
    const n = Number(value);
    return Number.isFinite(n) ? n.toLocaleString() : "—";
}

function setMetric(id, value, suffix="") {
    document.getElementById(id).textContent =
        value === null || value === undefined ? "—" : numberText(value) + suffix;
}

function renderWaiting(message) {
    document.getElementById("run-label").textContent =
        message || "Waiting for an active DataDoctorAI pipeline";

    document.getElementById("lifecycle").textContent = "WAITING";
    document.getElementById("lifecycle").className = "dd-live-badge";
    document.getElementById("connection-state").textContent =
        "Monitoring for the next run";

    ORDER.forEach(stage => {
        const card = flow.querySelector(`[data-stage="${stage}"]`);
        card.className = "dd-stage waiting";
        card.querySelector(".dd-stage-state").textContent = "WAITING";
        card.querySelector(".dd-stage-rows").textContent = "Awaiting data";
        card.querySelector(".dd-stage-message").textContent = "";

        const connector = flow.querySelector(`[data-connector="${stage}"]`);
        if (connector) connector.className = "dd-connector";
    });

    ["metric-in", "metric-out", "metric-quality",
     "metric-repairs", "metric-failed"].forEach(id => {
        document.getElementById(id).textContent = "—";
    });
    document.getElementById("updated").textContent = "Monitoring...";
}

function render(data) {
    const stages = data.stages || {};
    const lifecycle = String(data.lifecycle || "UNKNOWN").toUpperCase();
    const result = String(data.result_state || "").toUpperCase();
    let activeStage = null;

    ORDER.forEach(stage => {
        const item = stages[stage] || {};
        const state = String(item.state || "waiting").toLowerCase();
        const cls = stateClass(state);

        const card = flow.querySelector(`[data-stage="${stage}"]`);
        card.className = "dd-stage " + cls;

        card.querySelector(".dd-stage-state").textContent = stateLabel(state);

        const rowsIn = Number(item.rows_in || 0);
        const rowsOut = Number(item.rows_out || 0);

        card.querySelector(".dd-stage-rows").textContent =
            rowsOut > 0 ? numberText(rowsOut) + " rows out" :
            rowsIn > 0 ? numberText(rowsIn) + " rows in" :
            "Awaiting data";

        card.querySelector(".dd-stage-message").textContent =
            String(item.message || "").slice(0, 85);

        if (ACTIVE.includes(state) && activeStage === null) {
            activeStage = stage;
        }

        const connector = flow.querySelector(`[data-connector="${stage}"]`);
        if (connector) {
            const nextIndex = ORDER.indexOf(stage) + 1;
            const nextState = String(
                (stages[ORDER[nextIndex]] || {}).state || "waiting"
            ).toLowerCase();

            connector.className =
                "dd-connector " +
                (state === "success" && ACTIVE.includes(nextState) ? "flowing" :
                 nextState === "failed" ? "failed" : "");
        }
    });

    const badge = document.getElementById("lifecycle");

    if (activeStage) {
        badge.textContent = LABELS[activeStage] + " RUNNING";
        badge.className = "dd-live-badge live";
    } else if (result === "SUCCESS") {
        badge.textContent = "COMPLETED";
        badge.className = "dd-live-badge success";
    } else if (result === "FAILED" || lifecycle === "INTERNAL_ERROR") {
        badge.textContent = "FAILED";
        badge.className = "dd-live-badge failed";
    } else {
        badge.textContent = lifecycle;
        badge.className = "dd-live-badge";
    }

    document.getElementById("run-label").textContent =
        "DataDoctorAI run " + currentRunId.slice(0, 12) +
        (data.dataset ? " · " + data.dataset : "");

    document.getElementById("connection-state").textContent =
        "Live Databricks stage status";

    const metrics = data.metrics || {};
    setMetric("metric-in", metrics.rows_in);
    setMetric("metric-out", metrics.rows_out);
    setMetric("metric-quality", metrics.quality_score,
              metrics.quality_score == null ? "" : "/100");
    setMetric("metric-repairs", metrics.repairs);
    setMetric("metric-failed", metrics.failed_checks);

    document.getElementById("updated").textContent =
        "Updated " + new Date().toLocaleTimeString();
}

async function discoverActiveRun() {
    const url = "http://127.0.0.1:8765/active?mode=" +
        encodeURIComponent(currentMode) + "&_=" + Date.now();

    const response = await fetch(url, {cache:"no-store"});
    if (!response.ok) throw new Error("Active-run HTTP " + response.status);

    const data = await response.json();

    if (data && data.ok && data.run_id) {
        currentRunId = String(data.run_id);
        currentMode = String(data.mode || currentMode);
        return true;
    }

    return false;
}

async function pollStatus() {
    if (polling) return;
    polling = true;

    try {
        if (!currentRunId) {
            const found = await discoverActiveRun();

            if (!found) {
                renderWaiting("Waiting for an active DataDoctorAI pipeline");
                return;
            }
        }

        const url = "http://127.0.0.1:8765/status?run_id=" +
            encodeURIComponent(currentRunId) +
            "&mode=" + encodeURIComponent(currentMode) +
            "&_=" + Date.now();

        const response = await fetch(url, {cache:"no-store"});
        if (!response.ok) throw new Error("Status HTTP " + response.status);

        const data = await response.json();

        if (!data || !data.ok) {
            document.getElementById("lifecycle").textContent = "STATUS UNAVAILABLE";
            document.getElementById("connection-state").textContent =
                String((data || {}).error || "Waiting for status data");
            document.getElementById("updated").textContent =
                new Date().toLocaleTimeString();
            return;
        }

        render(data);

        const lifecycle = String(data.lifecycle || "").toUpperCase();
        const terminal = ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"].includes(lifecycle);

        if (terminal && !terminalTimer) {
            terminalTimer = setTimeout(() => {
                currentRunId = "";
                terminalTimer = null;
                renderWaiting("Waiting for the next DataDoctorAI pipeline");
            }, 8000);
        } else if (!terminal && terminalTimer) {
            clearTimeout(terminalTimer);
            terminalTimer = null;
        }

    } catch (error) {
        document.getElementById("lifecycle").textContent = "RECONNECTING";
        document.getElementById("connection-state").textContent =
            String(error.message || error);
    } finally {
        polling = false;
    }
}

buildFlowOnce();
renderWaiting("Discovering active DataDoctorAI pipeline...");
pollStatus();
setInterval(pollStatus, 2000);
</script>
</body>
</html>
'''

    html = html.replace("__CONFIG__", config)
    components.html(html, height=height, scrolling=False)
"""

# Studio: mount the component before the picker can stop the page.
mode_line = "    mode = current_mode(load_settings())"
component_line = "    browser_live.render(mode=mode, height=430)"

if studio_old.count(mode_line) != 1:
    raise SystemExit("Could not uniquely locate Studio mode initialization.")

if studio_old.count(component_line) != 1:
    raise SystemExit("Could not uniquely locate Studio live component.")

studio_new = studio_old.replace(
    component_line + "\n",
    "",
    1,
)

studio_new = studio_new.replace(
    mode_line,
    mode_line + "\n\n"
    "    # Keep live monitoring visible even when no dataset is selected.\n"
    + component_line,
    1,
)

stamp = time.strftime("%Y%m%d_%H%M%S")
browser_backup = browser_path.with_name(
    browser_path.name + ".before_original_animation_" + stamp
)
studio_backup = studio_path.with_name(
    studio_path.name + ".before_original_animation_" + stamp
)

shutil.copy2(browser_path, browser_backup)
shutil.copy2(studio_path, studio_backup)

try:
    browser_path.write_text(browser_source.strip() + "\n", encoding="utf-8")
    studio_path.write_text(studio_new, encoding="utf-8")

    py_compile.compile(str(browser_path), doraise=True)
    py_compile.compile(str(studio_path), doraise=True)

except Exception:
    shutil.copy2(browser_backup, browser_path)
    shutil.copy2(studio_backup, studio_path)
    raise

print("VISUAL RESTORATION PATCH SUCCESSFUL")
print("Browser backup:", browser_backup.name)
print("Studio backup:", studio_backup.name)
print("Both files compiled successfully.")
