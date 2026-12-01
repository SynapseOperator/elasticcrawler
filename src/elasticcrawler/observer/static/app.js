const $ = (s) => document.querySelector(s);
const esc = (v) =>
  String(v ?? "—").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );
const num = (v) =>
  v == null
    ? "—"
    : Number(v).toLocaleString(undefined, { maximumFractionDigits: 1 });
const time = (v) =>
  v == null
    ? "—"
    : new Date(
        typeof v === "number" ? v * (v > 1e11 ? 1 : 1000) : v,
      ).toLocaleString();
const val = (v, suffix = "") => (v == null ? "—" : `${num(v)}${suffix}`);
const state = {
  runs: [],
  runOffset: 0,
  runPageSize: 5,
  nextRunOffset: null,
  requestVersion: 0,
  eventRequestVersion: 0,
  runId: null,
  data: null,
  page: "overview",
  paused: false,
  updated: null,
  eventCursor: null,
  eventHistory: [],
  events: null,
  eventFilters: {},
  grafanaUrl: null,
  selectedPartition: null,
};
const colors = [
  "#27aa93",
  "#6494dc",
  "#d69a4a",
  "#987ac6",
  "#dc7776",
  "#5aa9b4",
  "#a8a24d",
  "#bd789c",
];
const nodeColors = new Map();
function color(node) {
  if (!node) return "#bac8d0";
  if (nodeColors.has(node)) return nodeColors.get(node);
  let h = 0;
  for (const c of node) h = (h * 31 + c.charCodeAt(0)) >>> 0;
  let index = h % colors.length;
  const used = new Set(nodeColors.values());
  for (let i = 0; i < colors.length && used.has(colors[index]); i++) {
    index = (index + 1) % colors.length;
  }
  nodeColors.set(node, colors[index]);
  return colors[index];
}
function badge(s) {
  s = String(s ?? "unknown");
  return `<span class="badge ${/fail|expired|unavailable/i.test(s) ? "bad" : /recover|stale|drain|handoff|unknown|absent|disabled|last sample/i.test(s) ? "warn" : ""}">${esc(s)}</span>`;
}
function metric(label, value, note) {
  return `<div class="card">
      <div class="metric-label">${label}</div>
      <div class="metric-value">${value}</div>
      <div class="metric-note">${note}</div>
      </div>`;
}
function heading(title, description, right = "") {
  return `<div class="heading">
      <div>
      <h1>${title}</h1>
      <p>${description}</p>
      </div>${right}</div>`;
}
function table(headers, rows, empty = "No data available") {
  return rows.length
    ? `<div class="table-wrap">
      <table>
      <thead>
      <tr>${headers.map((h) => `<th>${h}</th>`).join("")}</tr>
      </thead>
      <tbody>${rows.map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`).join("")}</tbody>
      </table>
      </div>`
    : `<div class="empty">${empty}</div>`;
}
function runSelect() {
  const selected = state.runs.find(r => r.run_id === state.runId);
  const extra = state.runId && !selected ? `<option value="${esc(state.runId)}" selected>${esc(state.runId)} · ${esc(state.data?.run?.status)}</option>` : "";
  return `<select id="run-select" aria-label="Select run">${extra}${state.runs.map((r) => `<option value="${esc(r.run_id)}" ${r.run_id === state.runId ? "selected" : ""}>${esc(r.run_id)} · ${esc(r.status)}</option>`).join("")}</select>`;
}
function overview(d) {
  const s = d.summary || {},
    q = d.queues || {},
    p = q.pages || {};
  const active = (role) => {
    const authoritative = role === "fetcher" ? s.partition_count > 1 : s.automatic_recovery === true;
    return authoritative && d.sources?.redis?.state === "ok"
      ? num((d.workers || []).filter(w => w.role === role && w.status === "ACTIVE").length)
      : "—";
  };
  const lastRecovery = (d.events || []).find(e => e.stream_source === "recovery_events");
  const progress = (a, b) => a == null || b == null || !b ? "—" : `${num(100 * a / b)}%`;
  return `${heading("Cluster overview", "A live view of crawl progress and cluster health.", badge(s.status || d.run?.status))}<div class="grid metrics">${metric("Pages succeeded", num(s.succeeded), "Committed successful pages")}${metric("Outstanding tasks", num(s.outstanding), "Parents remain outstanding through child admission")}${metric("Current throughput", val(s.current_pages_s, " /s"), "Completed pages per second")}${metric("Page backlog", num(p.backlog), "Backpressure backlog from crawl state")}</div>
      <div class="grid two-col">
      <section class="card">
      <div class="card-head">
      <div>
      <h2>Run progress</h2>
      <p>Current execution and crawl totals</p>
      </div>
      <div>${runSelect()} ${state.grafanaUrl ? `<a class="button" href="${esc(state.grafanaUrl.replace(/\/+$/, "") + "/d/ec-overview/overview?var-run=" + encodeURIComponent(state.runId))}" target="_blank" rel="noopener noreferrer">Grafana ↗</a>` : ""}</div>
      </div>
      <div class="detail">
      <div>
      <span class="metric-label">Admitted</span>
      <strong>${num(s.admitted)}</strong>
      </div>
      <div>
      <span class="metric-label">Failed</span>
      <strong>${num(s.failed)}</strong>
      </div>
      <div>
      <span class="metric-label">Current depth</span>
      <strong>${num(s.depth)}</strong>
      </div>
      <div>
      <span class="metric-label">Average rate</span>
      <strong>${val(s.average_pages_s, " /s")}</strong>
      </div>
      <div>
      <span class="metric-label">Elapsed</span>
      <strong>${val(s.elapsed_seconds, " s")}</strong>
      </div>
      <div>
      <span class="metric-label">Target pages</span>
      <strong>${num(s.target_pages)}</strong>
      </div>
      </div>
      </section>
      <section class="card">
      <div class="card-head">
      <div>
      <h2>Queue health</h2>
      <p>Current stream and delivery state</p>
      </div>
      </div>${table(
    ["Queue", "Lag", "Pending"],
    [
      ["Frontier", num(q.frontier?.lag), num(q.frontier?.pending)],
      ["Pages", num(p.lag), num(p.pending)],
    ],
  )}<p class="muted" style="margin-top:16px">Page delivery work: ${num(p.delivery_work)} · Outbox pending: ${num(d.postgres?.outbox_pending)}</p>
      </section>
      </div>
      <section class="card" style="margin-top:16px">
      <div class="card-head"><div><h2>Activity & progress</h2><p>Separate discovery progress from the SimWeb target.</p></div></div>
      <div class="detail">
      <div><span class="metric-label">Active fetchers / parsers</span><strong>${active("fetcher")} / ${active("parser")}</strong></div>
      <div><span class="metric-label">Succeeded / admitted</span><strong>${progress(s.succeeded, s.admitted)}</strong></div>
      <div><span class="metric-label">Succeeded / SimWeb target</span><strong>${progress(s.succeeded, s.target_pages)}</strong></div>
      </div><p class="muted" style="margin-top:16px">Latest recovery: ${lastRecovery ? `${esc(lastRecovery.kind)} · ${time(lastRecovery.at_ms)} · ${esc(lastRecovery.role)}` : "—"}</p>
      </section>
      <section class="card" style="margin-top:16px">
      <div class="card-head">
      <div>
      <h2>Data sources</h2>
      <p>Last successful observations from the service</p>
      </div>
      </div>${table(
    ["Source", "State", "Sampled"],
    Object.entries(d.sources || {}).map(([name, x]) => [
      esc(name),
      badge(x.state),
      time(x.sampled_at),
    ]),
  )}</section>`;
}
function workers(d) {
  return `${heading("Workers", "Inspect membership, heartbeats, and worker activity.", `${num((d.workers || []).length)} workers`)}<section class="card">
      <div class="card-head">
      <div>
      <h2>Worker membership</h2>
      <p>Current and recently observed sessions</p>
      </div>
      </div>${table(
    ["Node / session", "Role", "Status", "Owned", "In flight", "RSS", "Completed", "Replays", "Heartbeat", "Sample"],
    (d.workers || []).map((w) => [
      `<span style="color:${color(w.node)}">●</span> <strong>${esc(w.node)}</strong><br><span class="muted mono">${esc(w.session)}</span>`,
      esc(w.role),
      badge(w.status),
      num(w.owned_partitions),
      ["ACTIVE", "DRAINING"].includes(w.status) && d.sources?.redis?.state === "ok" ? num(w.metrics?.in_flight) : "—",
      w.metrics?.rss_bytes == null ? "—" : `${num(w.metrics.rss_bytes / 1048576)} MiB`,
      num(w.metrics?.completed),
      num(w.metrics?.replays),
      time(w.heartbeat_ms),
      `${time(w.metrics?.sampled_at)} ${["EXPIRED", "LEFT", "INACTIVE"].includes(w.status) ? badge("last sample") : ""}`,
    ]),
    "No workers observed for this run.",
  )}</section>`;
}
function partitions(d) {
  const parts = d.partitions || [];
  const nodes = [...new Set(parts.map((p) => p.owner).filter(Boolean))].sort();
  return `${heading("Partitions", "Ownership and progress across the frontier.", `${num(parts.length)} partitions`)}<section class="card">
      <div class="card-head">
      <div>
      <h2>Partition map</h2>
      <p>Color identifies the current owner; select a tile for details.</p>
      </div>
      </div>
      <div class="partition-grid">${parts.map((p) => `<button class="partition" style="--node:${color(p.owner)}" title="${esc(p.owner || "Unassigned")} · ${esc(p.state)}" data-partition="${esc(p.partition)}">
      <strong>${String(p.partition).padStart(2, "0")}</strong>${esc(p.state)}</button>`).join("")}</div>${parts.length ? "" : '<div class="empty">No partition data available.</div>'}<div class="legend">${nodes.map((n) => `<span>
      <i style="background:${color(n)}">
      </i>${esc(n)}</span>`).join("")}<span>
      <i style="background:#bac8d0">
      </i>Unassigned</span>
      </div>
      <div id="partition-detail">${partitionDetail(parts.find((p) => String(p.partition) === state.selectedPartition))}</div>
      </section>`;
}
function partitionDetail(p) {
  if (!p) return "";
  const handoff = p.last_handoff;
  const fields = [
    ["State", esc(p.state)], ["Desired owner", esc(p.desired)], ["Actual owner", esc(p.owner)],
    ["Session", esc(p.session)], ["Lease token", esc(p.token)],
    ["Lease valid / remaining", `${p.valid == null ? "—" : p.valid ? "yes" : "no"} / ${val(p.ttl_seconds, " s")}`],
    ["Admitted / completed", `${num(p.admitted)} / ${num(p.completed)}`],
    ["Outstanding", num(p.outstanding)], ["Lag / pending", `${num(p.lag)} / ${num(p.pending)}`],
    ["Last handoff", handoff ? `${time(handoff.at_ms)} · ${esc(handoff.from_node)} → ${esc(handoff.to_node)}` : "—"],
  ];
  return `<div class="section-label" style="margin-top:24px">Partition ${esc(p.partition)}</div>
    <div class="detail">${fields.map(([label, value]) => `<div><span class="metric-label">${label}</span><strong>${value}</strong></div>`).join("")}</div>`;
}
function recovery(d) {
  return `${heading("Recovery", "Investigate recovery and ownership events from the live event stream.")}<section class="card">
      <div class="card-head">
      <div>
      <h2>Event history</h2>
      <p>Filter server-side events and navigate through the stream.</p>
      </div>
      </div>
      <form id="event-filter" class="toolbar">
      <input name="kind" value="${esc(state.eventFilters.kind || "")}" placeholder="Exact event kind" aria-label="Event kind">
      <input name="worker" value="${esc(state.eventFilters.worker || "")}" placeholder="Exact worker or session" aria-label="Worker">
      <input name="partition" value="${esc(state.eventFilters.partition || "")}" type="number" min="0" placeholder="Partition" aria-label="Partition">
      <input name="from" type="datetime-local" value="${esc(state.eventFilters.from || "")}" aria-label="From time">
      <input name="to" type="datetime-local" value="${esc(state.eventFilters.to || "")}" aria-label="To time">
      <button class="button">Apply filters</button>
      <button class="button" type="reset">Clear</button>
      </form>
      <div id="event-table">${eventTable()}</div>
      </section>`;
}
function eventTable() {
  const e = state.events;
  if (!e) return '<div class="empty">Loading events…</div>';
  return `${table(
    ["Time", "Kind", "Role", "Worker", "Partition", "Stream", "Event ID"],
    (e.items || []).map((x) => [
      time(x.at_ms),
      esc(x.kind),
      esc(x.role),
      esc(x.node || [x.from_node, x.to_node].filter(Boolean).join(" → ") || null),
      num(x.partition),
      esc(x.stream_source),
      `<span class="mono">${esc(x.event_id)}</span>`,
    ]),
    "No events match these filters.",
  )}<div class="pagination">
      <button class="button" id="prev-events" ${state.eventHistory.length ? "" : "disabled"}>← Previous</button>
      <button class="button" id="next-events" ${e.next_cursor ? "" : "disabled"}>Next →</button>
      </div>`;
}
function runs(d) {
  let rec = d.results?.reconciliation;
  const run = d.run || {};
  const config = run.config || {};
  const profile = config.profile || {};
  const db = d.postgres || {};
  return `${heading("Runs & reconciliation", "Browse executions and inspect independently computed reconciliation results.", runSelect())}
      <section class="card" style="margin-bottom:16px"><div class="card-head"><div><h2>Selected run</h2><p>Configuration and committed SQL results</p></div></div>
      <div class="detail">
      <div><span class="metric-label">Started / finished</span><strong>${time(run.started_at)} / ${time(run.finished_at)}</strong></div>
      <div><span class="metric-label">Profile</span><strong>${num(profile.pages)} pages · ${num(profile.sites)} sites</strong></div>
      <div><span class="metric-label">Parser mode / workers</span><strong>${esc(config.parser_mode)} / ${num(config.parser_workers)}</strong></div>
      <div><span class="metric-label">Partitions / hosts</span><strong>${num(config.partition_count)} / ${num(config.host_count)}</strong></div>
      <div><span class="metric-label">SQL pages / edges / failures</span><strong>${num(db.pages)} / ${num(db.edges)} / ${num(db.failures)}</strong></div>
      <div><span class="metric-label">Automatic recovery</span><strong>${config.automatic_recovery == null ? "—" : config.automatic_recovery ? "enabled" : "disabled"}</strong></div>
      </div><p class="muted" style="margin-top:16px">Failure summary: ${db.failure_summary == null ? "—" : db.failure_summary.length ? db.failure_summary.map(x => `${esc(x.error)}: ${num(x.total)}`).join(" · ") : "none"}</p></section>
      <div class="grid two-col">
      <section class="card">
      <div class="card-head">
      <div>
      <h2>Run history</h2>
      <p>Select a run to inspect its recorded state</p>
      </div>
      </div>${table(
    ["Run", "Status", "Started"],
    state.runs.map((r) => [
      `<a class="link" href="#runs" data-run="${esc(r.run_id)}">${esc(r.run_id)}</a>`,
      badge(r.status),
      time(r.started_at),
    ]),
  )}<div class="pagination"><span>Runs ${state.runOffset + 1}–${state.runOffset + state.runs.length}</span>
      <button class="button" id="prev-runs" ${state.runOffset ? "" : "disabled"}>← Previous</button>
      <button class="button" id="next-runs" ${state.nextRunOffset == null ? "disabled" : ""}>Next →</button></div></section>
      <section class="card">
      <div class="card-head">
      <div>
      <h2>Independent reconciliation</h2>
      <p>Results from the reconciliation process</p>
      </div>
      </div>${
    rec
      ? `${badge(rec.ok ? "matched" : "mismatch")}<div class="table-wrap">${table(
          ["Measure", "Value"],
          Object.entries(rec)
            .filter(([k]) => k !== "ok")
            .map(([k, v]) => [
              esc(k.replaceAll("_", " ")),
              esc(typeof v === "object" ? JSON.stringify(v) : v),
            ]),
        )}</div>`
      : '<div class="empty">No reconciliation result is available for this run.</div>'
  }</section>
      </div>`;
}
function sourceNotice(d) {
  const problems = Object.entries(d.sources || {}).filter(
    ([, v]) => v.state !== "ok",
  );
  return problems.length
    ? `<div class="source-notice" role="status">Data source status: ${problems.map(([k, v]) => `${esc(k)} ${esc(v.state)}${v.sampled_at ? ` (last sample ${time(v.sampled_at)})` : ""}`).join(" · ")}. Some values may be unavailable or stale.</div>`
    : "";
}
function render() {
  const names = {
    overview: "Overview",
    workers: "Workers",
    partitions: "Partitions",
    recovery: "Recovery",
    runs: "Runs & reconciliation",
  };
  state.page = location.hash.slice(1) || "overview";
  if (!names[state.page]) state.page = "overview";
  $("#breadcrumb").textContent = names[state.page].toUpperCase();
  document
    .querySelectorAll("nav a")
    .forEach((a) =>
      a.classList.toggle("active", a.dataset.page === state.page),
    );
  const d = state.data;
  $("#view").innerHTML = d
    ? sourceNotice(d) +
      { overview, workers, partitions, recovery, runs }[state.page](d)
    : `${heading(names[state.page], "Waiting for an available run.")}<div class="card empty">No run selected or data is unavailable.</div>`;
  bind();
  if (state.page === "recovery" && !state.events && state.runId) loadEvents();
}
function bind() {
  document.querySelectorAll("#run-select,[data-run]").forEach((el) => {
    const selectRun = (e) => {
      if (el.dataset.run) e.preventDefault();
      state.runId = el.value || el.dataset.run;
      state.data = null;
      state.updated = null;
      state.events = null;
      state.eventCursor = null;
      state.eventHistory = [];
      state.eventRequestVersion++;
      render();
      refresh();
    };
    if (el.tagName === "SELECT") el.onchange = selectRun;
    else el.onclick = selectRun;
  });
  const nextRuns = $("#next-runs"), prevRuns = $("#prev-runs");
  if (nextRuns) nextRuns.onclick = () => { state.runOffset = state.nextRunOffset; refresh(); };
  if (prevRuns) prevRuns.onclick = () => { state.runOffset = Math.max(0, state.runOffset - state.runPageSize); refresh(); };
  document.querySelectorAll("[data-partition]").forEach(
    (el) =>
      (el.onclick = () => {
        state.selectedPartition = el.dataset.partition;
        $("#partition-detail").innerHTML = partitionDetail(
          state.data.partitions.find(
            (x) => String(x.partition) === state.selectedPartition,
          ),
        );
      }),
  );
  let f = $("#event-filter");
  if (f) {
    f.onsubmit = (e) => {
      e.preventDefault();
      state.eventFilters = Object.fromEntries(new FormData(f));
      state.eventCursor = null;
      state.eventHistory = [];
      loadEvents();
    };
    f.onreset = () =>
      setTimeout(() => {
        state.eventFilters = {};
        state.eventCursor = null;
        state.eventHistory = [];
        loadEvents();
      }, 0);
  }
  let next = $("#next-events"),
    prev = $("#prev-events");
  if (next)
    next.onclick = () => {
      state.eventHistory.push(state.eventCursor);
      state.eventCursor = state.events.next_cursor;
      loadEvents();
    };
  if (prev)
    prev.onclick = () => {
      state.eventCursor = state.eventHistory.pop();
      loadEvents();
    };
}
async function get(url) {
  const r = await fetch(url, { cache: "no-store" });
  if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
  return r.json();
}
async function loadEvents() {
  const version = ++state.eventRequestVersion;
  const runId = state.runId;
  try {
    const p = new URLSearchParams(state.eventFilters);
    for (const k of ["from", "to"]) {
      if (p.get(k)) p.set(`${k}_ms`, String(new Date(p.get(k)).getTime()));
      p.delete(k);
    }
    for (const [k, v] of [...p]) if (!v) p.delete(k);
    p.set("limit", "50");
    if (state.eventCursor) p.set("cursor", state.eventCursor);
    const events = await get(
      `/api/runs/${encodeURIComponent(runId)}/events?${p}`,
    );
    if (version !== state.eventRequestVersion || runId !== state.runId) return;
    state.events = events;
    if ($("#event-table")) {
      $("#event-table").innerHTML = eventTable();
      bind();
    }
  } catch (e) {
    if (version !== state.eventRequestVersion || runId !== state.runId) return;
    $("#error").hidden = false;
    $("#error").textContent = `Events unavailable: ${e.message}`;
  }
}
async function refresh() {
  const version = ++state.requestVersion;
  try {
    const runs = await get(`/api/runs?offset=${state.runOffset}&limit=${state.runPageSize}`);
    if (version !== state.requestVersion) return;
    state.runs = runs.items || [];
    state.nextRunOffset = runs.next_offset;
    state.grafanaUrl = /^https?:\/\//i.test(runs.grafana_url || "") ? runs.grafana_url : null;
    if (!state.runId) state.runId = runs.active_run_id || state.runs[0]?.run_id || null;
    const runId = state.runId;
    const data = runId ? await get(`/api/runs/${encodeURIComponent(runId)}`) : null;
    if (version !== state.requestVersion || runId !== state.runId) return;
    state.data = data;
    state.updated = Date.now();
    $("#error").hidden = true;
    if (!document.activeElement?.closest("#event-filter")) {
      render();
      if (state.page === "recovery" && state.events) loadEvents();
    }
  } catch (e) {
    if (version !== state.requestVersion) return;
    $("#error").hidden = false;
    $("#error").textContent = `Observer unavailable: ${e.message}. Showing the last successful sample when available.`;
  }
  freshness();
}
function freshness() {
  const age = state.updated
    ? Math.floor((Date.now() - state.updated) / 1000)
    : null;
  $("#freshness").textContent =
    age == null
      ? "Waiting for data"
      : `${state.paused ? "Paused · " : "Updated "}${age}s ago`;
}
$("#pause").onclick = () => {
  state.paused = !state.paused;
  $("#pause").textContent = state.paused
    ? "▶  Resume refresh"
    : "Ⅱ  Pause refresh";
  freshness();
};
$("#refresh").onclick = refresh;
window.addEventListener("hashchange", render);
setInterval(() => {
  freshness();
  if (!state.paused && !document.activeElement?.closest("#event-filter"))
    refresh();
}, 5000);
render();
refresh();
