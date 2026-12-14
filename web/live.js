// Live run page. Talks to /api/datasets, /api/live/start and the SSE stream /api/live/stream.
"use strict";

const $ = (s) => document.querySelector(s);
const fmt = new Intl.NumberFormat("en-US");
const num = (v, d = 0) => (v == null ? "—" : Number(v).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }));
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const mb = (b) => (b == null ? "missing" : b >= 1e6 ? `${(b / 1e6).toFixed(1)} MB` : `${(b / 1e3).toFixed(1)} kB`);
const hm = (iso) => (iso ? iso.slice(5, 16).replace("T", " ") : "—");

let latest = null;
let drawn = false;
let seenEvents = new Set();

// ---------------------------------------------------------------- datasets
async function loadDatasets(select) {
  const doc = await (await fetch("/api/datasets")).json();
  $("#ref").textContent = doc.handover_ref;
  const cur = select || document.querySelector("input[name=ds]:checked")?.value || "default";
  $("#datasets").innerHTML = doc.datasets.map((d) => `
    <label class="ds ${d.ready ? "" : "ds--bad"}">
      <input type="radio" name="ds" value="${esc(d.name)}" ${d.name === cur ? "checked" : ""} ${d.ready ? "" : "disabled"}>
      <div><b>${esc(d.name)}</b>
        <p class="muted">${Object.entries(d.files).map(([f, s]) => `${esc(f)} ${mb(s)}`).join(" · ")}</p>
      </div>
    </label>`).join("");
}

$("#uploadForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  const name = $("#upName").value.trim();
  const files = [["kpi_5min.csv", $("#upKpi")], ["cells.csv", $("#upCells")], ["maintenance.csv", $("#upMaint")]];
  const btn = e.submitter;
  btn.disabled = true;
  try {
    for (const [fname, input] of files) {
      $("#upMsg").textContent = `Uploading ${fname}…`;
      const r = await fetch(`/api/datasets/${encodeURIComponent(name)}/${fname}`, { method: "PUT", body: input.files[0] });
      const doc = await r.json();
      if (!r.ok) throw new Error(doc.error);
    }
    $("#upMsg").textContent = `Uploaded "${name}". Selected it — press Run.`;
    await loadDatasets(name);
  } catch (err) {
    $("#upMsg").textContent = `Upload failed: ${err.message}`;
  } finally {
    btn.disabled = false;
  }
});

// ---------------------------------------------------------------- start
$("#start").addEventListener("click", async () => {
  const ds = document.querySelector("input[name=ds]:checked")?.value;
  if (!ds) return;
  seenEvents = new Set();
  $("#events").innerHTML = "";
  $("#result").hidden = true;
  const body = { dataset: ds, workers: Number($("#workers").value), pace: $("#pace").value ? Number($("#pace").value) : null };
  const r = await fetch("/api/live/start", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  const doc = await r.json();
  if (!r.ok) setStatus(`Could not start: ${doc.error}`, true);
});

function setStatus(text, err = false) {
  $("#status").textContent = text;
  $("#status").classList.toggle("status--err", err);
}

// ---------------------------------------------------------------- stream
function connect() {
  const es = new EventSource("/api/live/stream");
  es.onmessage = (m) => {
    latest = JSON.parse(m.data);
    if (!drawn) { drawn = true; requestAnimationFrame(render); }
  };
  es.onerror = () => setStatus("Connection lost — retrying…", true);
}

function render() {
  drawn = false;
  const s = latest;
  if (!s) return;
  $("#ref").textContent = s.handover_ref;
  const running = s.phase === "starting" || s.phase === "streaming" || s.phase === "detecting";
  $("#start").disabled = running;
  $("#flow").classList.toggle("running", s.phase === "streaming");

  const label = {
    idle: "Idle. Pick a dataset and press Run.",
    starting: `Starting ${s.dataset} with ${s.workers} worker(s)…`,
    streaming: `Streaming ${s.dataset} — ${fmt.format(s.rows)} rows read`,
    detecting: "Stream finished. Detecting incidents and sleeping cells…",
    done: `Done: ${fmt.format(s.rows)} rows in ${s.metrics?.seconds}s (${fmt.format(s.metrics?.rows_per_sec)} rows/s with ${s.workers} worker(s)).`,
    error: `Run failed: ${s.error}`,
  }[s.phase] || s.phase;
  setStatus(label, s.phase === "error");

  if (s.bytes_total == null) return;
  const pct = Math.min(100, (100 * s.bytes_read) / s.bytes_total);
  $("#barFill").style.width = `${s.phase === "done" || s.phase === "detecting" ? 100 : pct}%`;
  $(".bar").classList.toggle("done", s.phase === "done");
  $("#kv").innerHTML = [
    ["Read", `${mb(s.bytes_read)} of ${mb(s.bytes_total)} (${pct.toFixed(0)}%)`],
    ["Rows", fmt.format(s.rows)],
    ["Rate", `${fmt.format(s.rows_per_sec)} rows/s`],
    ["Newest data", `${hm(s.newest)} UTC`],
    ["Watermark", `slot ${Math.max(0, s.watermark_idx)} — older slots are final (R2)`],
  ].map(([k, v]) => `<dt>${k}</dt><dd>${esc(v)}</dd>`).join("");

  renderFlow(s);
  renderChart(s);
  renderEvents(s);
  renderCounters(s.totals || {});
  if (s.phase === "done") renderResult(s);
}

function renderFlow(s) {
  const streaming = s.phase === "streaming";
  const after = s.phase === "detecting" || s.phase === "done";
  $("#nReader").className = `node ${streaming ? "on" : after ? "ok" : ""}`;
  $("#fReader").textContent = `${fmt.format(s.rows)} lines\n${fmt.format(s.rows_per_sec)} rows/s\nnewest ${hm(s.newest)}`;
  const ws = s.worker_state || [];
  $("#fWn").textContent = `× ${ws.length}`;
  const maxSent = Math.max(1, ...ws.map((w) => w.sent));
  $("#fWorkers").innerHTML = ws.map((w) => `
    <div class="w"><span>W${w.id}</span>
      <span class="track" title="sent ${w.sent}, processed ${w.processed}">
        <s style="width:${(100 * w.sent) / maxSent}%"></s><i style="width:${(100 * w.processed) / maxSent}%"></i></span>
      <span>${fmt.format(w.processed)} rows · ${fmt.format(w.clean)} clean</span></div>`).join("");
  $("#nDetect").className = `node ${s.phase === "detecting" ? "on" : s.phase === "done" ? "ok" : ""}`;
  $("#fDetect").textContent = s.phase === "done"
    ? `${s.incidents.length} incidents\n${s.answers.A3_unplanned_incidents} unplanned\n${s.sleeping.length} sleeping`
    : s.phase === "detecting" ? "R4–R6 + sleeping…" : `${s.outages_so_far} outages so far`;
  $("#nOut").className = `node ${s.phase === "done" ? "ok" : ""}`;
  $("#fOut").textContent = s.phase === "done" ? `A1 ${fmt.format(s.answers.A1_clean_readings)}\nA2 ${num(s.answers.A2_total_traffic_gb, 2)} GB\nA4 ${num(s.answers.A4_mean_prb_pct, 2)} %` : "waiting";
}

function renderChart(s) {
  const t = s.traffic_gb || [];
  const n = t.length;
  if (!n) return;
  const W = 900, H = 240, P = 28;
  const max = Math.max(0.001, ...t);
  const x = (i) => P + (i * (W - 2 * P)) / (n - 1);
  const y = (v) => H - P - (v / max) * (H - 2 * P);
  const line = t.map((v, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join("");
  const downs = (s.down_slots || []).map((c, i) => (c ? `<rect x="${x(i) - 1}" y="${H - P}" width="2.5" height="${Math.min(18, 4 + c * 3)}" fill="#ff3b30"/>` : "")).join("");
  const wm = s.watermark_idx >= 0 ? `<line x1="${x(s.watermark_idx)}" x2="${x(s.watermark_idx)}" y1="${P / 2}" y2="${H - P}" stroke="#111" stroke-width="2" stroke-dasharray="6 4"/>
     <text x="${x(s.watermark_idx) + 4}" y="${P}" font-size="12" font-family="JetBrains Mono">watermark</text>` : "";
  const day = n / 2;
  $("#chart").innerHTML = `<svg viewBox="0 0 ${W} ${H + 20}" role="img" aria-label="Network traffic so far, peak ${max.toFixed(2)} GB per 5 minutes">
    <line x1="${P}" x2="${W - P}" y1="${H - P}" y2="${H - P}" stroke="#111" stroke-width="2"/>
    <line x1="${x(day)}" x2="${x(day)}" y1="${P / 2}" y2="${H - P}" stroke="#c9c4b5" stroke-width="2"/>
    <path d="${line} L${x(n - 1)},${H - P} L${x(0)},${H - P} Z" fill="#4d96ff" fill-opacity=".35"/>
    <path d="${line}" fill="none" stroke="#14286b" stroke-width="2"/>
    ${downs}${wm}
    <text x="${P}" y="${H + 12}" font-size="12" font-family="JetBrains Mono">day 1</text>
    <text x="${x(day) + 4}" y="${H + 12}" font-size="12" font-family="JetBrains Mono">day 2</text>
    <text x="${P + 4}" y="${P - 10}" font-size="12" font-family="JetBrains Mono">peak ${max.toFixed(2)} GB / 5 min</text>
  </svg>`;
}

function renderEvents(s) {
  $("#evCount").textContent = s.outages_so_far ?? 0;
  const list = (s.events || []).slice().sort((a, b) => b.start_idx - a.start_idx);
  $("#events").innerHTML = list.map((e) => {
    const key = `${e.cell}@${e.start_idx}`;
    const isNew = !seenEvents.has(key);
    seenEvents.add(key);
    return `<li class="${isNew ? "new" : ""}"><b>DOWN</b><span>${esc(e.cell)}</span><span>from ${esc(hm(e.start))} UTC</span><span class="muted">W${e.worker}</span></li>`;
  }).join("") || `<li class="muted">No outages yet.</li>`;
}

function renderCounters(t) {
  const items = [
    ["Rows received", t.rows], ["Clean readings (A1)", t.clean], ["Duplicates dropped (R1)", t.duplicates_dropped],
    ["Too late (R2)", t.too_late], ["Counter resets (R3)", t.resets], ["Out of feed range", t.out_of_range],
    ["After decommission", t.after_decommission], ["Unknown cell", t.unknown_cell], ["Malformed", t.malformed],
    ["Traffic so far (GB)", t.traffic_bytes != null ? num(t.traffic_bytes / 1e9, 2) : null], ["PRB values (R7)", t.prb_n],
  ];
  $("#counters").innerHTML = items.map(([k, v]) => `<div class="ctr"><span>${k}</span><b>${typeof v === "number" ? fmt.format(v) : esc(v ?? "—")}</b></div>`).join("");
}

function renderResult(s) {
  const box = $("#result");
  if (!box.hidden && box.dataset.seq === String(s.seq)) return;
  box.hidden = false;
  box.dataset.seq = s.seq;
  const a = s.answers;
  $("#resName").textContent = s.dataset;
  $("#answers").innerHTML = [
    ["A1", "Clean readings", fmt.format(a.A1_clean_readings)],
    ["A2", "Total traffic (GB)", num(a.A2_total_traffic_gb, 2)],
    ["A3", "Unplanned incidents", a.A3_unplanned_incidents],
    ["A4", "Mean PRB (%)", num(a.A4_mean_prb_pct, 2)],
    ["A5", "Sleeping cells", a.A5_sleeping_cells || "none"],
  ].map(([k, l, v]) => `<div class="ans"><span>${k}</span><p>${l}</p><b>${esc(v)}</b></div>`).join("");
  $("#detected").innerHTML = [
    ["Feed start", s.config.feed_start],
    ["Ratio vendors", (s.config.prb_ratio_vendors || []).join(", ") || "none"],
    ["Incidents", `${s.incidents.length} (${a.A3_unplanned_incidents} unplanned)`],
  ].map(([k, v]) => `<dt>${k}</dt><dd>${esc(v)}</dd>`).join("");
  const u = s.prb_units || {};
  $("#units").innerHTML = `<tr><th>Vendor</th><th>PRB values</th><th>Highest raw</th><th>Read as</th></tr>` +
    Object.entries(u).map(([v, d]) => `<tr><td>${esc(v)}</td><td>${fmt.format(d.values)}</td><td>${d.max_raw}</td><td>${esc(d.unit)}</td></tr>`).join("");
  $("#sleeping").innerHTML = s.sleeping.map((c) => `<li>${esc(c.cell_id)} — asleep ${esc(hm(c.start))}–${esc(hm(c.end).slice(6))} UTC (${c.minutes} min)</li>`).join("") || "<li>none</li>";
  $("#saved").textContent = s.saved_to;
  $("#openCmd").textContent = `python -m noc.serve --out ${String(s.saved_to).replace(/[\\/]baseline$/, "")} --port 8001`;
  $("#incidents").innerHTML = `<tr><th>ID</th><th>Site</th><th>Start (UTC)</th><th>End</th><th>Min</th><th>Type</th><th>Cells</th></tr>` +
    s.incidents.map((i) => `<tr><td>${esc(i.id)}</td><td>${esc(i.site_id)}</td><td>${esc(hm(i.start))}</td><td>${esc(hm(i.end))}</td><td>${i.minutes}</td>
      <td>${i.planned ? `<span class="tag tag--p">planned</span> ${esc(i.ticket)}` : `<span class="tag tag--u">unplanned</span>`}</td>
      <td>${esc(i.cells.join(", "))}</td></tr>`).join("");
}

loadDatasets().catch((e) => setStatus(`Could not load datasets: ${e.message}`, true));
// #once: read the current state a single time instead of streaming (for screenshots).
if (location.hash === "#once") {
  fetch("/api/live/status").then((r) => r.json()).then((d) => { latest = d; render(); });
} else {
  connect();
}
