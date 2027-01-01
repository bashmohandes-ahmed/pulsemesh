"""Live dashboard page (Day 12).

One self-contained HTML page, no build step and no external
assets: a chart that needs a CDN is a chart that breaks in the
offline deployment this platform is designed for. The page holds
no data of its own — it calls ``GET /v1/metrics/series`` and
``GET /v1/metrics/query`` with the API key the operator pastes
in, so tenant isolation is the API's (ADR-0002), not the page's.
The key lives only in the input element's memory: never in
localStorage, never in a URL, never sent anywhere but the
``X-API-Key`` header of same-origin requests.

The chart draws the mean line inside a min/max band, because the
store carries count/total/min/max and a mean-only chart would
hide exactly the spikes telemetry exists to show. Gaps stay gaps
(the line breaks) — the Day 11 "no fabricated zeros" contract,
kept in the rendering. Truncated responses say so on the page.

Honest limit: this is a read-only operator view over the
in-memory store. Until the aggregation worker feeds the store
from ingest, a fresh process charts nothing and the empty state
says that plainly instead of drawing demo data.
"""
from __future__ import annotations

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>PulseMesh — Live metrics</title>
<style>
  :root{
    --bg:#171310; --panel:#221c16; --panel2:#2b231b;
    --ink:#f0e4d3; --muted:#b8a68e; --line:#3d3226;
    --accent:#e8a33d; --sage:#9db380; --danger:#d97b5f;
  }
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--ink);
    font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
  header{padding:20px 24px 8px;display:flex;flex-wrap:wrap;
    gap:12px;align-items:baseline;justify-content:space-between}
  h1{font-size:22px;margin:0;letter-spacing:.02em}
  h1 .dot{color:var(--accent)}
  .sub{color:var(--muted);font-size:13px}
  main{padding:12px 24px 28px;display:grid;gap:16px;
    grid-template-columns:300px 1fr}
  @media(max-width:820px){main{grid-template-columns:1fr}}
  .panel{background:var(--panel);border:1px solid var(--line);
    border-radius:12px;padding:16px}
  label{display:block;font-size:12px;text-transform:uppercase;
    letter-spacing:.08em;color:var(--muted);margin:12px 0 4px}
  label:first-child{margin-top:0}
  input,select{width:100%;background:var(--panel2);color:var(--ink);
    border:1px solid var(--line);border-radius:8px;padding:8px 10px;
    font:inherit;font-size:14px}
  input:focus,select:focus{outline:2px solid var(--accent);
    outline-offset:1px}
  button{margin-top:16px;width:100%;background:var(--accent);
    color:#241a0d;border:0;border-radius:8px;padding:10px;
    font:inherit;font-weight:650;cursor:pointer}
  button:hover{filter:brightness(1.07)}
  .hint{font-size:12px;color:var(--muted);margin-top:8px}
  .cards{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
  @media(max-width:820px){.cards{grid-template-columns:repeat(2,1fr)}}
  .card{background:var(--panel2);border:1px solid var(--line);
    border-radius:10px;padding:10px 12px}
  .card .k{font-size:11px;text-transform:uppercase;
    letter-spacing:.08em;color:var(--muted)}
  .card .v{font-size:20px;font-weight:650}
  canvas{width:100%;height:340px;display:block}
  .status{font-size:13px;color:var(--muted);min-height:20px}
  .status.err{color:var(--danger)}
  .status.warn{color:var(--accent)}
  table{width:100%;border-collapse:collapse;font-size:13px}
  th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line)}
  th{color:var(--muted);font-weight:600}
</style>
</head>
<body>
<header>
  <h1>PulseMesh<span class="dot">.</span> live metrics</h1>
  <div class="sub">Window aggregates from the time-series store ·
    gaps are real gaps, never zero-filled</div>
</header>
<main>
  <section class="panel" aria-label="Query controls">
    <label for="key">API key (tenant-scoped)</label>
    <input id="key" type="password" autocomplete="off"
      placeholder="pm_live_… (blank in dev mode)">
    <label for="tenant">Tenant (dev mode only)</label>
    <input id="tenant" type="text" autocomplete="off" placeholder="acme">
    <label for="series">Series</label>
    <select id="series"><option value="">— load series first —</option></select>
    <label for="range">Range</label>
    <select id="range">
      <option value="3600000">Last hour</option>
      <option value="21600000">Last 6 hours</option>
      <option value="86400000" selected>Last 24 hours</option>
      <option value="604800000">Last 7 days</option>
    </select>
    <label for="step">Downsample step</label>
    <select id="step">
      <option value="">Raw windows</option>
      <option value="60000">1 minute</option>
      <option value="300000">5 minutes</option>
      <option value="3600000">1 hour</option>
    </select>
    <button id="load" type="button">Load chart</button>
    <p class="hint">The key stays in this page's memory and is sent
      only as an X-API-Key header to this service.</p>
  </section>
  <section class="panel" aria-label="Chart">
    <div class="cards">
      <div class="card"><div class="k">Points</div>
        <div class="v" id="c-points">–</div></div>
      <div class="card"><div class="k">Events</div>
        <div class="v" id="c-events">–</div></div>
      <div class="card"><div class="k">Mean</div>
        <div class="v" id="c-mean">–</div></div>
      <div class="card"><div class="k">Peak max</div>
        <div class="v" id="c-peak">–</div></div>
    </div>
    <canvas id="chart" width="960" height="340"
      aria-label="Metric chart: mean line inside a min/max band"></canvas>
    <p class="status" id="status">Load a series to chart it. A fresh
      process has an empty store until the aggregation worker feeds
      it — empty here is honest, not broken.</p>
    <div id="table-wrap"></div>
  </section>
</main>
<script>
"use strict";
const $ = id => document.getElementById(id);
const status = (msg, cls) => {
  const el = $("status"); el.textContent = msg;
  el.className = "status" + (cls ? " " + cls : "");
};
function headers() {
  const key = $("key").value.trim();
  return key ? {"X-API-Key": key} : {};
}
function tenantParam() {
  const t = $("tenant").value.trim();
  return t ? "&tenant_id=" + encodeURIComponent(t) : "";
}
async function getJSON(url) {
  const r = await fetch(url, {headers: headers()});
  const body = await r.json().catch(() => ({}));
  if (!r.ok) {
    throw new Error((body.detail || r.statusText) +
      " (" + r.status + ")");
  }
  return body;
}
async function loadSeries() {
  const data = await getJSON(
    "/v1/metrics/series?" + tenantParam().slice(1));
  const sel = $("series");
  sel.innerHTML = "";
  if (!data.series.length) {
    sel.innerHTML = '<option value="">— no series stored yet —</option>';
    status("No series stored for this tenant yet. Ingest is live, " +
      "but the aggregation worker does not feed the store yet, so " +
      "there is nothing to chart — no demo data is drawn.", "warn");
    return;
  }
  for (const s of data.series) {
    const o = document.createElement("option");
    o.value = JSON.stringify([s.source, s.metric]);
    o.textContent = s.metric + " · " + s.source +
      " (" + s.points + " pts)";
    sel.appendChild(o);
  }
  status(data.series.length + " series available.");
}
function draw(points) {
  const cv = $("chart"), ctx = cv.getContext("2d");
  const W = cv.width, H = cv.height, pad = 44;
  ctx.clearRect(0, 0, W, H);
  if (!points.length) return;
  const xs = points.map(p => p.start_ms);
  const lo = Math.min(...points.map(p => p.minimum));
  const hi = Math.max(...points.map(p => p.maximum));
  const x0 = Math.min(...xs), x1 = Math.max(...points.map(p => p.end_ms));
  const span = (hi - lo) || 1, tspan = (x1 - x0) || 1;
  const X = t => pad + (t - x0) / tspan * (W - 2 * pad);
  const Y = v => H - pad - (v - lo) / span * (H - 2 * pad);
  ctx.strokeStyle = "#3d3226"; ctx.fillStyle = "#b8a68e";
  ctx.font = "12px system-ui";
  for (let i = 0; i <= 4; i++) {
    const v = lo + span * i / 4, y = Y(v);
    ctx.beginPath(); ctx.moveTo(pad, y); ctx.lineTo(W - pad, y);
    ctx.stroke(); ctx.fillText(v.toPrecision(4), 4, y + 4);
  }
  // Min/max band, then the mean line. Segments break where the
  // next window does not start where the previous one ended:
  // a gap in the data stays a gap in the chart.
  const segments = [[]];
  points.forEach((p, i) => {
    if (i && p.start_ms > points[i - 1].end_ms) segments.push([]);
    segments[segments.length - 1].push(p);
  });
  for (const seg of segments) {
    if (!seg.length) continue;
    ctx.beginPath();
    seg.forEach((p, i) => i
      ? ctx.lineTo(X(p.start_ms), Y(p.maximum))
      : ctx.moveTo(X(p.start_ms), Y(p.maximum)));
    [...seg].reverse().forEach(p =>
      ctx.lineTo(X(p.start_ms), Y(p.minimum)));
    ctx.closePath();
    ctx.fillStyle = "rgba(232,163,61,.18)"; ctx.fill();
    ctx.beginPath();
    seg.forEach((p, i) => i
      ? ctx.lineTo(X(p.start_ms), Y(p.mean))
      : ctx.moveTo(X(p.start_ms), Y(p.mean)));
    ctx.strokeStyle = "#e8a33d"; ctx.lineWidth = 2; ctx.stroke();
    ctx.lineWidth = 1;
  }
}
async function loadChart() {
  try {
    if (!$("series").value) await loadSeries();
    if (!$("series").value) return;
    const [source, metric] = JSON.parse($("series").value);
    const end = Date.now(), start = end - Number($("range").value);
    let url = "/v1/metrics/query?metric=" +
      encodeURIComponent(metric) +
      "&source=" + encodeURIComponent(source) +
      "&start_ms=" + start + "&end_ms=" + end + tenantParam();
    if ($("step").value) url += "&step_ms=" + $("step").value;
    const data = await getJSON(url);
    const pts = data.points;
    draw(pts);
    const events = pts.reduce((a, p) => a + p.count, 0);
    const total = pts.reduce((a, p) => a + p.total, 0);
    $("c-points").textContent = pts.length;
    $("c-events").textContent = events;
    $("c-mean").textContent = events
      ? (total / events).toPrecision(5) : "–";
    $("c-peak").textContent = pts.length
      ? Math.max(...pts.map(p => p.maximum)).toPrecision(5) : "–";
    if (!pts.length) {
      status("No points in this range — the series exists, this " +
        "window of time does not. Nothing was zero-filled.", "warn");
    } else if (data.truncated) {
      status("Showing first " + pts.length + " of " +
        data.total_points + " points — downsample or narrow the " +
        "range to see the rest.", "warn");
    } else {
      status(pts.length + " points · mean inside min/max band · " +
        "breaks in the line are gaps in the data.");
    }
    const rows = pts.slice(-8).reverse().map(p =>
      "<tr><td>" + new Date(p.start_ms).toISOString() + "</td>" +
      "<td>" + p.count + "</td><td>" + p.mean.toPrecision(5) +
      "</td><td>" + p.minimum + "</td><td>" + p.maximum +
      "</td></tr>").join("");
    $("table-wrap").innerHTML = pts.length
      ? "<table><thead><tr><th>Window start (UTC)</th><th>Count</th>" +
        "<th>Mean</th><th>Min</th><th>Max</th></tr></thead><tbody>" +
        rows + "</tbody></table>" : "";
  } catch (e) {
    status("Query failed: " + e.message, "err");
  }
}
$("load").addEventListener("click", loadChart);
loadSeries().catch(e =>
  status("Series load failed: " + e.message, "err"));
</script>
</body>
</html>
"""
