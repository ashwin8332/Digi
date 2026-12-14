// NOC handover console. Plain JS, no build step. Reads everything from /api.
"use strict";

const SLOT_MS = 5 * 60 * 1000;
const IST_MS = 330 * 60 * 1000;
const COLORS = {
  ink: "#111111", paper: "#fffbea", up: "#dff3cf", partial: "#ffd23f",
  down: "#ff3b30", missing: "#c9c4b5", decom: "#3a3a3a", pink: "#ff6b9d", blue: "#4d96ff",
};
const STATUS_RGB = [COLORS.missing, COLORS.up, COLORS.partial, COLORS.down, COLORS.decom].map(hexRgb);

const state = { run: "baseline", runs: [], metric: "status", filter: "unplanned", selected: null };
const cache = {};
const $ = (s) => document.querySelector(s);

// ------------------------------------------------------------------ helpers
function hexRgb(h) { const n = parseInt(h.slice(1), 16); return [n >> 16, (n >> 8) & 255, n & 255]; }
function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
function fmt(d, ist = false) {
  const x = new Date(d.getTime() + (ist ? IST_MS : 0));
  const mon = x.toLocaleString("en-GB", { month: "short", timeZone: "UTC" });
  return `${String(x.getUTCDate()).padStart(2, "0")} ${mon} ${String(x.getUTCHours()).padStart(2, "0")}:${String(x.getUTCMinutes()).padStart(2, "0")}`;
}
function hm(d) { return `${String(d.getUTCHours()).padStart(2, "0")}:${String(d.getUTCMinutes()).padStart(2, "0")}`; }
function dur(min) { return min >= 60 ? `${Math.floor(min / 60)}h ${String(min % 60).padStart(2, "0")}m` : `${min}m`; }
function num(n, d = 0) { return Number(n).toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }); }

async function api(path) {
  const key = `${path}|${state.run}`;
  if (cache[key]) return cache[key];
  const sep = path.includes("?") ? "&" : "?";
  const res = await fetch(`${path}${sep}run=${encodeURIComponent(state.run)}`);
  const body = await res.json();
  if (!res.ok) throw new Error(body.error || res.statusText);
  $("#ref").textContent = body.handover_ref;
  return (cache[key] = body);
}

// ------------------------------------------------------------------ boot
async function boot() {
  try {
    const runs = await (await fetch("/api/runs")).json();
    $("#ref").textContent = runs.handover_ref;
    state.runs = runs.runs;
    if (!state.runs.length) {
      $("#answers").innerHTML = `<div class="empty">No pipeline output yet. Run <b>python -m noc.pipeline</b> and reload.</div>`;
      return;
    }
    // Deep links for handover notes, e.g. /#cell=MH2701-3 or /#metric=traffic&cell=MH2701-3
    const link = new URLSearchParams(location.hash.slice(1));
    const metric = link.get("metric");
    if (["status", "traffic", "prb"].includes(metric)) {
      state.metric = metric;
      toggle("[data-metric]", document.querySelector(`[data-metric="${metric}"]`));
    }
    state.run = state.runs[0].run;
    renderRuns();
    wireControls();
    await loadRun();
    const cell = link.get("cell");
    if (cell && /^[A-Za-z0-9-]+$/.test(cell)) openCell(cell);
  } catch (e) {
    $("#answers").innerHTML = `<div class="empty">Could not reach the API: ${esc(e.message)}</div>`;
  }
}

function renderRuns() {
  $("#runs").innerHTML = state.runs.map((r) =>
    `<button class="btn btn--sm ${r.run === state.run ? "is-on" : ""}" data-run="${esc(r.run)}" aria-pressed="${r.run === state.run}">${esc(r.run)}</button>`).join("");
}

function wireControls() {
  $("#runs").addEventListener("click", async (e) => {
    const b = e.target.closest("[data-run]"); if (!b) return;
    state.run = b.dataset.run; state.selected = null; renderRuns(); await loadRun();
  });
  document.querySelectorAll("[data-filter]").forEach((b) => b.addEventListener("click", () => {
    state.filter = b.dataset.filter; toggle("[data-filter]", b); renderIncidents();
  }));
  document.querySelectorAll("[data-metric]").forEach((b) => b.addEventListener("click", () => {
    state.metric = b.dataset.metric; toggle("[data-metric]", b); renderHeatmap();
  }));
  $("#closeDrawer").addEventListener("click", () => $("#cellDrawer").close());
  $("#cellDrawer").addEventListener("click", (e) => { if (e.target.id === "cellDrawer") e.target.close(); });
  window.addEventListener("resize", () => drawOverlay());
}

function toggle(sel, on) {
  document.querySelectorAll(sel).forEach((b) => { b.classList.toggle("is-on", b === on); b.setAttribute("aria-pressed", b === on); });
}

async function loadRun() {
  const [summary, inc, sleep, heat] = await Promise.all([
    api("/api/summary"), api("/api/incidents"), api("/api/sleeping"), api("/api/heatmap"),
  ]);
  Object.assign(state, { summary, incidents: inc.incidents, sleeping: sleep.sleeping, heat });
  state.feedStart = new Date(heat.feed_start).getTime();
  const end = new Date(state.feedStart + 576 * SLOT_MS);
  $("#feedRange").textContent = `${fmt(new Date(state.feedStart))} → ${fmt(end)} UTC · ${heat.cells.length} cells · run “${state.run}”`;
  renderAnswers(); renderNet(); renderIncidents(); renderHeatmap(); renderSleeping(); renderWindows(); renderStats();
}

const slotDate = (i) => new Date(state.feedStart + i * SLOT_MS);

// ------------------------------------------------------------------ answers
function renderAnswers() {
  const a = state.summary.answers;
  const base = state.runs.find((r) => r.run === "baseline")?.answers;
  const change = state.runs.find((r) => r.run !== "baseline");
  const cards = [
    ["A1", "Clean readings", num(a.A1_clean_readings), "after R1 de-duplication"],
    ["A2", "Total traffic, GB", num(a.A2_total_traffic_gb, 2), "all cells, 48 h, R3"],
    ["A3", "Unplanned incidents", a.A3_unplanned_incidents, `${state.summary.counts.planned} more were planned`],
    ["A4", "Mean PRB, %", num(a.A4_mean_prb_pct, 2), "CHARLIE scaled ×100"],
    ["A5", "Sleeping cells", a.A5_sleeping_cells.split(",").join(", ") || "none", `${state.summary.counts.sleeping} suspects`, true],
  ];
  if (change && base) {
    const c = change.answers;
    const dGb = c.A2_total_traffic_gb - base.A2_total_traffic_gb;
    const dInc = c.A3_unplanned_incidents - base.A3_unplanned_incidents;
    cards.push(["A6", `Traffic after change (${change.run})`, num(c.A2_total_traffic_gb, 2), `${dGb >= 0 ? "+" : ""}${num(dGb, 2)} GB vs baseline`]);
    cards.push(["A7", `Unplanned after change (${change.run})`, c.A3_unplanned_incidents, `${dInc >= 0 ? "+" : ""}${dInc} vs baseline`]);
  }
  $("#answers").innerHTML = cards.map(([k, l, v, note, list]) => `
    <article class="answer">
      <span class="answer__k">${k}</span>
      <span class="answer__v ${list ? "answer__v--list" : ""}">${esc(v)}</span>
      <span class="answer__l"><b>${esc(l)}</b><br>${esc(note)}</span>
    </article>`).join("");
}

// ------------------------------------------------------------------ network chart
function renderNet() {
  const v = state.summary.network_gb, W = 1000, H = 190, P = { l: 44, r: 10, t: 12, b: 26 };
  const max = Math.max(...v) * 1.08 || 1;
  const x = (i) => P.l + (i / (v.length - 1)) * (W - P.l - P.r);
  const y = (g) => H - P.b - (g / max) * (H - P.t - P.b);
  const line = v.map((g, i) => `${x(i).toFixed(1)},${y(g).toFixed(1)}`).join(" ");
  const area = `${P.l},${H - P.b} ${line} ${x(v.length - 1)},${H - P.b}`;
  const ticks = [0, 0.5, 1].map((f) => `<line x1="${P.l}" x2="${W - P.r}" y1="${y(max * f / 1.08)}" y2="${y(max * f / 1.08)}" stroke="#111" stroke-opacity=".15"/>
    <text x="${P.l - 6}" y="${y(max * f / 1.08) + 3}" text-anchor="end">${num(max * f / 1.08, 0)}</text>`).join("");
  const hours = [];
  for (let i = 0; i <= 576; i += 72) hours.push(`<text x="${x(Math.min(i, 575))}" y="${H - 8}" text-anchor="middle">${i % 288 === 0 ? (i ? "8 Dec" : "7 Dec") : hm(slotDate(i))}</text>`);
  const marks = state.incidents.filter((i) => !i.planned).map((i) =>
    `<rect x="${x(i.start_idx)}" y="${P.t}" width="${Math.max(2, x(i.end_idx) - x(i.start_idx))}" height="${H - P.t - P.b}" fill="${COLORS.down}" fill-opacity=".22"><title>${esc(i.id)} ${esc(i.site_id)}</title></rect>`).join("");
  $("#netChart").innerHTML = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Network traffic in GB per 5 minutes over 48 hours">
    ${ticks}${marks}
    <polygon points="${area}" fill="${COLORS.blue}" fill-opacity=".25"/>
    <polyline points="${line}" fill="none" stroke="#111" stroke-width="1.6"/>
    <line x1="${x(288)}" x2="${x(288)}" y1="${P.t}" y2="${H - P.b}" stroke="#111" stroke-width="2" stroke-dasharray="4 3"/>
    <text x="${P.l}" y="${P.t - 2}">GB / 5 min</text></svg>`;
}

// ------------------------------------------------------------------ incidents
function renderIncidents() {
  // "Last night" for the morning shift in India: 18:00 IST on 8 Dec (slot 438,
  // 12:30 UTC) until the feed ends at 05:30 IST on 9 Dec.
  const NIGHT_START = 288 + (12 * 60 + 30) / 5;
  const keep = {
    all: () => true,
    planned: (i) => i.planned,
    unplanned: (i) => !i.planned,
    night: (i) => i.end_idx > NIGHT_START,
  }[state.filter];
  const rows = state.incidents.filter(keep);
  $("#incTable tbody").innerHTML = rows.length ? rows.map((i) => `
    <tr data-inc="${esc(i.id)}" tabindex="0" class="${state.selected === i.id ? "is-sel" : ""}">
      <td class="mono"><b>${esc(i.id)}</b></td>
      <td class="mono">${esc(i.site_id)}<br><span class="muted">${esc(i.cluster)} · ${esc(i.vendor)}</span></td>
      <td><div class="cells-list">${i.cell_runs.map((r) => `<code title="${esc(hm(new Date(r.start)))}–${esc(hm(new Date(r.end)))} UTC">${esc(r.cell_id)}</code>`).join("")}</div></td>
      <td class="mono">${fmt(new Date(i.start))}</td>
      <td class="mono">${fmt(new Date(i.start), true)}</td>
      <td class="mono">${dur(i.minutes)}</td>
      <td><span class="badge badge--${i.planned ? "planned" : "unplanned"}">${i.planned ? "PLANNED" : "UNPLANNED"}</span></td>
      <td class="mono">${i.ticket ? `${esc(i.ticket)}<br><span class="muted">${esc(i.activity)}</span>` : (i.overlapping_tickets.length ? `<span class="muted">overruns ${esc(i.overlapping_tickets.join(", "))}</span>` : "—")}</td>
    </tr>`).join("") : `<tr><td colspan="8">No incidents in this view.</td></tr>`;
  $("#incTable tbody").onclick = (e) => selectIncident(e.target.closest("tr[data-inc]"));
  $("#incTable tbody").onkeydown = (e) => { if (e.key === "Enter") selectIncident(e.target.closest("tr[data-inc]")); };
}

function selectIncident(tr) {
  if (!tr) return;
  state.selected = state.selected === tr.dataset.inc ? null : tr.dataset.inc;
  renderIncidents(); drawOverlay();
  if (state.selected) $("#h-map").scrollIntoView({ behavior: "smooth", block: "start" });
}

// ------------------------------------------------------------------ heatmap
function renderHeatmap() {
  const { cells, status, traffic_mb, prb } = state.heat;
  const cv = $("#heat"), ctx = cv.getContext("2d");
  cv.width = 576; cv.height = cells.length;
  const img = ctx.createImageData(576, cells.length);
  const ramp = (t, a, b) => a.map((c, k) => Math.round(c + (b[k] - c) * t));
  const white = [255, 251, 234], blue = hexRgb(COLORS.blue), ink = [17, 17, 17];
  const two = (t) => (t < 0.6 ? ramp(t / 0.6, white, blue) : ramp((t - 0.6) / 0.4, blue, ink));

  for (let r = 0; r < cells.length; r++) {
    let p95 = 1;
    if (state.metric === "traffic") {
      const vals = traffic_mb[r].filter((v) => v >= 0).sort((a, b) => a - b);
      p95 = vals[Math.floor(vals.length * 0.95)] || 1;
    }
    for (let i = 0; i < 576; i++) {
      const st = status[r][i];
      let rgb;
      // Missing, down and decommissioned keep their status colour in every mode,
      // so red always means down (a down cell has 0 traffic and 0 PRB).
      if (state.metric === "status" || st === 0 || st === 3 || st === 4) rgb = STATUS_RGB[st];
      else if (state.metric === "traffic") rgb = two(Math.min(1, traffic_mb[r][i] / p95));
      else rgb = prb[r][i] < 0 ? STATUS_RGB[0] : two(Math.min(1, prb[r][i] / 100));
      const o = (r * 576 + i) * 4;
      img.data[o] = rgb[0]; img.data[o + 1] = rgb[1]; img.data[o + 2] = rgb[2]; img.data[o + 3] = 255;
    }
  }
  ctx.putImageData(img, 0, 0);
  renderLegend(); renderAxes(); drawOverlay(); wireHeatHover();
}

function renderLegend() {
  const sw = (c, l) => `<span><i style="background:${c}"></i>${l}</span>`;
  const rampCss = `linear-gradient(90deg, ${COLORS.paper}, ${COLORS.blue} 60%, ${COLORS.ink})`;
  const parts = state.metric === "status"
    ? [sw(COLORS.up, "up (avail 300 s)"), sw(COLORS.partial, "partly up"), sw(COLORS.down, "down (avail 0)"), sw(COLORS.missing, "missing row"), sw(COLORS.decom, "decommissioned")]
    : [`<span>0 <span class="ramp" style="background:${rampCss}"></span> ${state.metric === "traffic" ? "cell's own p95" : "100 %"}</span>`, sw(COLORS.missing, "missing"), sw(COLORS.down, "down"), sw(COLORS.decom, "decommissioned")];
  parts.push(`<span><i style="background:transparent;border-color:${COLORS.pink};border-width:3px"></i>sleeping suspect</span>`);
  $("#legend").innerHTML = parts.join("");
}

function clusterRanges() {
  const out = []; const cells = state.heat.cells;
  cells.forEach((c, r) => {
    if (!out.length || out[out.length - 1].name !== c.cluster) out.push({ name: c.cluster, from: r, to: r + 1 });
    else out[out.length - 1].to = r + 1;
  });
  return out;
}

function renderAxes() {
  const n = state.heat.cells.length;
  $("#mapY").innerHTML = clusterRanges().map((g) =>
    `<div style="top:${(g.from / n) * 100}%;height:${((g.to - g.from) / n) * 100}%">${esc(g.name)}</div>`).join("");
  let xs = "";
  for (let i = 0; i < 576; i += 36) xs += `<span style="left:${(i / 576) * 100}%">${i % 288 === 0 ? (i ? "8 Dec" : "7 Dec") : hm(slotDate(i))}</span>`;
  $("#mapX").innerHTML = xs;
}

function drawOverlay() {
  const cv = $("#heatOverlay"); if (!state.heat) return;
  const box = cv.getBoundingClientRect(), dpr = window.devicePixelRatio || 1;
  cv.width = Math.round(box.width * dpr); cv.height = Math.round(box.height * dpr);
  const ctx = cv.getContext("2d"), n = state.heat.cells.length;
  const X = (i) => (i / 576) * cv.width, Y = (r) => (r / n) * cv.height;
  ctx.clearRect(0, 0, cv.width, cv.height);
  ctx.strokeStyle = COLORS.ink; ctx.lineWidth = 1 * dpr;
  for (const g of clusterRanges().slice(1)) { ctx.beginPath(); ctx.moveTo(0, Y(g.from)); ctx.lineTo(cv.width, Y(g.from)); ctx.stroke(); }
  ctx.lineWidth = 3 * dpr; ctx.beginPath(); ctx.moveTo(X(288), 0); ctx.lineTo(X(288), cv.height); ctx.stroke();

  const rowOf = Object.fromEntries(state.heat.cells.map((c, r) => [c.id, r]));
  ctx.strokeStyle = COLORS.pink; ctx.lineWidth = 3 * dpr;
  for (const s of state.sleeping) {
    const r = rowOf[s.cell_id];
    ctx.strokeRect(X(s.start_idx), Y(r) - 3 * dpr, X(s.end_idx) - X(s.start_idx), Y(r + 1) - Y(r) + 6 * dpr);
  }
  const sel = state.incidents.find((i) => i.id === state.selected);
  if (sel) {
    const rows = sel.cells.map((c) => rowOf[c]);
    const r0 = Math.min(...rows), r1 = Math.max(...rows) + 1;
    ctx.strokeStyle = COLORS.ink; ctx.lineWidth = 3 * dpr; ctx.setLineDash([6 * dpr, 4 * dpr]);
    ctx.strokeRect(X(sel.start_idx) - 6 * dpr, Y(r0) - 6 * dpr, X(sel.end_idx) - X(sel.start_idx) + 12 * dpr, Y(r1) - Y(r0) + 12 * dpr);
    ctx.setLineDash([]);
  }
}

function wireHeatHover() {
  const cv = $("#heatOverlay"), tip = $("#tip");
  if (cv.dataset.wired) return; cv.dataset.wired = "1";
  const at = (e) => {
    const b = cv.getBoundingClientRect();
    const i = Math.floor(((e.clientX - b.left) / b.width) * 576);
    const r = Math.floor(((e.clientY - b.top) / b.height) * state.heat.cells.length);
    return { i, r, x: e.clientX - b.left, y: e.clientY - b.top, w: b.width };
  };
  const NAMES = ["missing row", "up", "partly up", "DOWN", "decommissioned"];
  cv.addEventListener("mousemove", (e) => {
    const { i, r, x, y, w } = at(e); const c = state.heat.cells[r]; if (!c || i < 0 || i >= 576) return;
    const t = state.heat.traffic_mb[r][i], p = state.heat.prb[r][i], u = state.heat.users[r][i];
    tip.hidden = false;
    tip.innerHTML = `<b>${esc(c.id)}</b> · ${esc(c.vendor)} · ${esc(c.cluster)}<br>${fmt(slotDate(i))} UTC · ${fmt(slotDate(i), true)} IST<br>` +
      `${NAMES[state.heat.status[r][i]]} · ${t < 0 ? "–" : num(t) + " MB"} · PRB ${p < 0 ? "–" : p + "%"} · users ${u < 0 ? "–" : u}`;
    tip.style.left = `${Math.min(x + 14, w - tip.offsetWidth - 4)}px`; tip.style.top = `${y + 14}px`;
  });
  cv.addEventListener("mouseleave", () => { tip.hidden = true; });
  cv.addEventListener("click", (e) => { const c = state.heat.cells[at(e).r]; if (c) openCell(c.id); });
}

// ------------------------------------------------------------------ sleeping
function hourlyBars(d1, d2, from, to, W = 320, H = 110) {
  const max = Math.max(...d1, ...d2, 0.001), bw = W / 24, P = 16;
  const y = (v) => (H - P) - ((v ?? 0) / max) * (H - P - 6);
  let out = `<rect x="${(from / 12) * bw}" y="0" width="${((to - from) / 12) * bw}" height="${H - P}" fill="${COLORS.pink}" fill-opacity=".25"/>`;
  for (let h = 0; h < 24; h++) {
    out += `<rect x="${h * bw + 1}" y="${y(d1[h])}" width="${bw / 2 - 1}" height="${H - P - y(d1[h])}" fill="#c9c4b5" stroke="#111" stroke-width=".8"/>`;
    out += `<rect x="${h * bw + bw / 2}" y="${y(d2[h])}" width="${bw / 2 - 1}" height="${H - P - y(d2[h])}" fill="${COLORS.pink}" stroke="#111" stroke-width=".8"/>`;
    if (h % 6 === 0) out += `<text x="${h * bw}" y="${H - 3}">${String(h).padStart(2, "0")}h</text>`;
  }
  return `<svg class="spark" viewBox="0 0 ${W} ${H}" role="img" aria-label="Hourly traffic, day 1 grey versus day 2 pink">${out}<line x1="0" x2="${W}" y1="${H - P}" y2="${H - P}" stroke="#111" stroke-width="1.5"/></svg>`;
}

function renderSleeping() {
  if (!state.sleeping.length) { $("#sleeping").innerHTML = `<div class="empty">No suspects in this run.</div>`; return; }
  $("#sleeping").innerHTML = state.sleeping.map((s) => {
    const e = s.evidence, from = s.start_idx - 288, to = s.end_idx - 288;
    return `<article class="sleeper">
      <div class="sleeper__head"><span class="sleeper__id">${esc(s.cell_id)}</span>
        <button class="btn btn--sm" data-cell="${esc(s.cell_id)}">Open cell</button></div>
      <div class="meta"><span class="badge">${esc(s.vendor)}</span><span class="badge">${esc(s.cluster)}</span><span class="badge">${esc(s.band_mhz)} MHz</span><span class="badge badge--unplanned">${dur(s.minutes)} asleep</span></div>
      <p class="muted mono">${fmt(new Date(s.start))} → ${hm(new Date(s.end))} UTC (${hm(new Date(new Date(s.start).getTime() + IST_MS))}–${hm(new Date(new Date(s.end).getTime() + IST_MS))} IST)</p>
      ${hourlyBars(e.hourly_gb_day1, e.hourly_gb_day2, from, to)}
      <div class="key"><span><i style="background:#c9c4b5"></i>day 1 GB/h</span><span><i style="background:${COLORS.pink}"></i>day 2 GB/h</span></div>
      <dl>
        <dt>traffic in window</dt><dd>${num(e.traffic_mb_day2, 2)} MB (day 1 same time: ${num(e.traffic_mb_day1_same_slots, 0)} MB)</dd>
        <dt>availability</dt><dd>${e.avg_avail_sec} s of 300 — says it is up</dd>
        <dt>connected users</dt><dd>${e.avg_users_day2} (day 1 same time: ${e.avg_users_day1})</dd>
      </dl>
    </article>`;
  }).join("");
  $("#sleeping").onclick = (ev) => { const b = ev.target.closest("[data-cell]"); if (b) openCell(b.dataset.cell); };
}

// ------------------------------------------------------------------ windows & stats
function renderWindows() {
  $("#winTable tbody").innerHTML = state.summary.windows.map((w) => `
    <tr><td class="mono">${esc(w.ticket)}</td><td class="mono">${esc(w.site_id)}</td><td>${esc(w.activity)}</td>
    <td class="mono">${fmt(new Date(w.start))}–${hm(new Date(w.end))}</td>
    <td>${w.happened ? `<span class="badge badge--planned">YES</span>` : `<span class="badge">NO</span>`}</td></tr>`).join("");
}

function renderStats() {
  const s = state.summary.stats, m = state.summary.metrics || {}, c = state.summary.config;
  const rows = [
    ["rows streamed", num(s.rows)], ["duplicates dropped (R1)", num(s.duplicates_dropped)],
    ["clean readings", num(s.clean)], ["arrived > 2 h late (R2)", num(s.too_late)],
    ["counter restarts (R3)", num(s.resets)], ["after decommission", num(s.after_decommission)],
    ["malformed rows skipped", num(s.malformed ?? 0)],
    ["PRB values used / empty", `${num(s.prb_n)} / ${num(s.clean - s.prb_n)}`],
    ["workers", m.workers], ["rows / second", num(m.rows_per_sec)],
    ["down when avail ≤", `${c.down_max_avail_sec} s`], ["PRB ratio vendors", c.prb_ratio_vendors.join(", ")],
    ["window timezone", `UTC+${Math.floor(c.maintenance_tz_offset_min / 60)}:${String(c.maintenance_tz_offset_min % 60).padStart(2, "0")}`],
  ];
  $("#pipeStats").innerHTML = rows.map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join("");
}

// ------------------------------------------------------------------ cell drawer
async function openCell(id) {
  const d = await api(`/api/cell/${encodeURIComponent(id)}`);
  const W = 920, H = 170, P = { l: 40, r: 8, t: 10, b: 20 };
  const day = (arr, k) => arr.slice(k * 288, k * 288 + 288);
  const chart = (a1, a2, label, maxFixed) => {
    const vals = [...a1, ...a2].filter((v) => v >= 0);
    const max = maxFixed || Math.max(...vals, 1) * 1.1;
    const x = (i) => P.l + (i / 287) * (W - P.l - P.r), y = (v) => H - P.b - (v / max) * (H - P.t - P.b);
    const path = (a) => a.map((v, i) => (v < 0 ? null : `${x(i).toFixed(1)},${y(v).toFixed(1)}`)).filter(Boolean).join(" ");
    let ax = ""; for (let h = 0; h <= 24; h += 3) ax += `<text x="${x(Math.min(h * 12, 287))}" y="${H - 5}" text-anchor="middle">${String(h).padStart(2, "0")}h</text>`;
    return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(label)}">
      <text x="${P.l - 4}" y="${P.t + 6}" text-anchor="end">${num(max, 0)}</text><text x="${P.l - 4}" y="${H - P.b}" text-anchor="end">0</text>
      <line x1="${P.l}" x2="${W - P.r}" y1="${H - P.b}" y2="${H - P.b}" stroke="#111"/>${ax}
      <polyline points="${path(a1)}" fill="none" stroke="#8a8474" stroke-width="1.5" stroke-dasharray="3 2"/>
      <polyline points="${path(a2)}" fill="none" stroke="${COLORS.blue}" stroke-width="2"/></svg>`;
  };
  const strip = d.status.map((s, i) => `<rect x="${(i / 576) * W}" y="0" width="${W / 576 + 0.3}" height="16" fill="${[COLORS.missing, COLORS.up, COLORS.partial, COLORS.down, COLORS.decom][s]}"/>`).join("");
  $("#cellTitle").textContent = `${d.cell.id} · site ${d.cell.site}`;
  $("#cellBody").innerHTML = `
    <div class="meta"><span class="badge">${esc(d.cell.vendor)}</span><span class="badge">${esc(d.cell.cluster)}</span><span class="badge">${esc(d.cell.status)}</span>
      ${d.sleeping ? `<span class="badge badge--unplanned">sleeping suspect</span>` : ""}</div>
    <h3>Status, 48 h</h3>
    <div class="chart"><svg viewBox="0 0 ${W} 16" preserveAspectRatio="none" style="height:22px;border:2px solid #111">${strip}<line x1="${W / 2}" x2="${W / 2}" y1="0" y2="16" stroke="#111" stroke-width="2"/></svg></div>
    <h3>Traffic MB / 5 min: <span class="muted">day 1 dashed grey, day 2 blue</span></h3>
    <div class="chart">${chart(day(d.traffic_mb, 0), day(d.traffic_mb, 1), "Traffic per 5 minutes, day 1 vs day 2")}</div>
    <h3>PRB %</h3>
    <div class="chart">${chart(day(d.prb, 0), day(d.prb, 1), "PRB utilisation, day 1 vs day 2", 100)}</div>
    <h3>Connected users</h3>
    <div class="chart">${chart(day(d.users, 0), day(d.users, 1), "Connected users, day 1 vs day 2")}</div>
    <h3>Incidents on this cell</h3>
    ${d.incidents.length ? `<ul class="mono">${d.incidents.map((i) => `<li>${esc(i.id)} · ${fmt(new Date(i.start))}–${hm(new Date(i.end))} UTC · ${i.planned ? "planned " + esc(i.ticket) : "UNPLANNED"}</li>`).join("")}</ul>` : `<p class="muted">None.</p>`}`;
  const dlg = $("#cellDrawer"); if (!dlg.open) dlg.showModal();
}

boot();
