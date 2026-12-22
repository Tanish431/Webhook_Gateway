const $ = (id) => document.getElementById(id);

const state = {
  filterState: "",
  filterKey: "",
  expanded: new Set(),
  deliveries: {},
  timer: null,
};

function esc(v) {
  return String(v ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

function fmtTime(v) {
  if (!v) return "-";
  const d = new Date(v);
  if (isNaN(d.getTime())) return esc(v);
  return d.toLocaleTimeString([], { hour12: false }) + " " + d.toLocaleDateString();
}

function short(s, n = 80) {
  if (!s) return "-";
  s = String(s);
  return esc(s.length > n ? s.slice(0, n) + "..." : s);
}

async function api(path, opts = {}) {
  const res = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...opts,
  });
  let body = null;
  try { body = await res.json(); } catch (_) {}
  if (!res.ok) {
    throw new Error((body && body.error) || `request failed: HTTP ${res.status}`);
  }
  return body;
}

let toastTimer = null;
function toast(msg, isError = false) {
  let el = document.querySelector(".toast");
  if (!el) {
    el = document.createElement("div");
    el.className = "toast";
    document.body.appendChild(el);
  }
  el.textContent = msg;
  el.className = "toast" + (isError ? " error" : "");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.remove(), 3500);
}

function statCard(label, value, color) {
  return `<div class="stat"><div class="label">${esc(label)}</div>
    <div class="value" style="color:${color || "var(--text)"}">${esc(value)}</div></div>`;
}

function renderStats(ov) {
  const s = ov.events_by_state || {};
  const cards = [
    statCard("Pending", s.pending || 0),
    statCard("In flight", s.in_flight || 0, "var(--purple)"),
    statCard("Retry wait", s.retry_wait || 0, "var(--yellow)"),
    statCard("Parked", s.parked || 0, "#ff9f5a"),
    statCard("Dead letter", s.dead_letter || 0, "var(--red)"),
    statCard("Delivered", s.delivered || 0, "var(--green)"),
    statCard("Parked keys", ov.parked_keys || 0, "#ff9f5a"),
    statCard("Alerts pending", ov.alerts_pending || 0, "var(--yellow)"),
    statCard("Deliveries", ov.total_deliveries || 0),
  ];
  $("stats").innerHTML = cards.join("");
}

function renderDestinations(dests) {
  const body = $("destBody");
  if (!dests || dests.length === 0) {
    body.innerHTML = `<tr><td colspan="10" class="muted">No destinations yet. Run <span class="mono">make seed</span>.</td></tr>`;
    return;
  }
  body.innerHTML = dests.map((d) => {
    const br = d.breaker_state || "closed";
    const pauseBtn = d.paused
      ? `<button class="btn small" data-action="resume" data-id="${d.id}">Resume</button>`
      : `<button class="btn small warn" data-action="pause" data-id="${d.id}">Pause</button>`;
    return `<tr>
      <td>${d.id}</td>
      <td><strong>${esc(d.name)}</strong>${d.paused ? ` <span class="badge paused">paused</span>` : ""}</td>
      <td class="mono">${short(d.URL || d.url, 36)}</td>
      <td>${esc(d.failure_policy)}</td>
      <td>${esc(d.max_attempts)}</td>
      <td>${esc(d.concurrency_cap)}</td>
      <td><span class="badge ${esc(br)}">${esc(br)}</span>
        ${d.consecutive_failures ? `<span class="muted small"> (${d.consecutive_failures} fails)</span>` : ""}
        ${br !== "closed" && d.next_probe_at ? `<div class="muted small">probe ${fmtTime(d.next_probe_at)}</div>` : ""}
      </td>
      <td>${d.pending_events || 0} pending, ${d.in_flight_events || 0} in flight</td>
      <td>${d.delivered_events || 0} / ${d.total_events || 0}</td>
      <td><div class="actions">${pauseBtn}</div></td>
    </tr>`;
  }).join("");
}

function renderKeys(keys) {
  const body = $("keyBody");
  if (!keys || keys.length === 0) {
    body.innerHTML = `<tr><td colspan="6" class="muted">No parked keys.</td></tr>`;
    return;
  }
  body.innerHTML = keys.map((k) => `<tr>
    <td>${esc(k.destination_name)} (#${k.destination_id})</td>
    <td class="mono">${esc(k.ordering_key)}</td>
    <td>${k.parked_events}</td>
    <td>${k.pending_events + k.retry_events}</td>
    <td>${k.last_fencing_token}</td>
    <td><button class="btn small primary" data-action="release" data-dest="${k.destination_id}" data-key="${esc(k.ordering_key)}">Release</button></td>
  </tr>`).join("");
}

function renderAlerts(alerts) {
  const body = $("alertBody");
  if (!alerts || alerts.length === 0) {
    body.innerHTML = `<tr><td colspan="5" class="muted">No alerts yet.</td></tr>`;
    return;
  }
  body.innerHTML = alerts.slice(0, 12).map((a) => {
    const p = a.payload || {};
    return `<tr>
      <td><strong>${esc(a.type)}</strong></td>
      <td>${esc(a.scope)}</td>
      <td>${short(p.message || "-", 90)}</td>
      <td>${a.sent_at ? fmtTime(a.sent_at) : `<span class="badge pending">pending</span>`}</td>
      <td>${a.attempts}${a.last_error ? `<div class="err">${short(a.last_error, 50)}</div>` : ""}</td>
    </tr>`;
  }).join("");
}

function eventActions(e) {
  const btns = [`<button class="btn small" data-action="deliveries" data-id="${e.id}">Deliveries</button>`];
  if (e.state === "dead_letter" || e.state === "parked") {
    btns.push(`<button class="btn small primary" data-action="replay" data-id="${e.id}">Replay</button>`);
  }
  return `<div class="actions">${btns.join("")}</div>`;
}

function renderDeliveries(eventID) {
  const rows = state.deliveries[eventID];
  if (!rows) return `<span class="muted small">loading...</span>`;
  if (rows.length === 0) return `<span class="muted small">No attempts yet.</span>`;
  return `<div class="deliveries"><table>
    <thead><tr><th>Attempt</th><th>Token</th><th>Status</th><th>Latency</th><th>Started</th><th>Error</th></tr></thead>
    <tbody>${rows.map((d) => `<tr>
      <td>${d.attempt_number}</td>
      <td>${d.fencing_token}</td>
      <td>${d.http_status ?? "-"}</td>
      <td>${d.latency_ms != null ? d.latency_ms + " ms" : "-"}</td>
      <td>${fmtTime(d.started_at)}</td>
      <td class="err">${short(d.error || "-", 70)}</td>
    </tr>`).join("")}</tbody>
  </table></div>`;
}

function renderEvents(events) {
  const body = $("eventBody");
  if (!events || events.length === 0) {
    body.innerHTML = `<tr><td colspan="9" class="muted">No events match.</td></tr>`;
    return;
  }
  const html = [];
  for (const e of events) {
    const when = e.park_deadline ? `park until ${fmtTime(e.park_deadline)}`
      : e.next_attempt_at ? `retry at ${fmtTime(e.next_attempt_at)}` : "-";
    html.push(`<tr>
      <td>${e.id}</td>
      <td class="mono">${short(e.event_id, 34)}</td>
      <td>${short(e.event_type, 26)}</td>
      <td class="mono">${esc(e.ordering_key)}</td>
      <td><span class="badge ${esc(e.state)}">${esc(e.state)}</span></td>
      <td>${e.attempt_count}</td>
      <td class="small muted">${esc(when)}</td>
      <td class="err">${short(e.last_error || "-", 70)}</td>
      <td>${eventActions(e)}</td>
    </tr>`);
    if (state.expanded.has(e.id)) {
      html.push(`<tr class="deliveries-row"><td colspan="9">${renderDeliveries(e.id)}</td></tr>`);
    }
  }
  body.innerHTML = html.join("");
}

async function loadAll() {
  try {
    const params = new URLSearchParams({ limit: "100" });
    if (state.filterState) params.set("state", state.filterState);
    if (state.filterKey) params.set("ordering_key", state.filterKey);
    const [ov, dests, keys, alerts, events] = await Promise.all([
      api("/api/overview"),
      api("/api/destinations"),
      api("/api/keys?blocked=true"),
      api("/api/alerts?limit=30"),
      api("/api/events?" + params.toString()),
    ]);
    renderStats(ov);
    renderDestinations(dests);
    renderKeys(keys);
    renderAlerts(alerts);
    renderEvents(events);
    $("lastUpdated").textContent = "updated " + new Date().toLocaleTimeString([], { hour12: false });
  } catch (err) {
    $("lastUpdated").textContent = "error: " + err.message;
  }
}

async function refreshDeliveries(id) {
  try {
    state.deliveries[id] = await api(`/api/events/${id}/deliveries`);
  } catch (err) {
    state.deliveries[id] = [];
    toast(err.message, true);
  }
}

document.addEventListener("click", async (ev) => {
  const btn = ev.target.closest("[data-action]");
  if (!btn) return;
  const action = btn.dataset.action;
  try {
    if (action === "pause" || action === "resume") {
      await api(`/api/destinations/${btn.dataset.id}/${action}`, { method: "POST" });
      toast(action === "pause" ? "Destination paused" : "Destination resumed");
      await loadAll();
    } else if (action === "release") {
      await api("/api/keys/release", {
        method: "POST",
        body: JSON.stringify({
          destination_id: Number(btn.dataset.dest),
          ordering_key: btn.dataset.key,
        }),
      });
      toast("Key released");
      await loadAll();
    } else if (action === "replay") {
      await api(`/api/events/${btn.dataset.id}/replay`, { method: "POST" });
      toast("Event replayed");
      await loadAll();
    } else if (action === "deliveries") {
      const id = Number(btn.dataset.id);
      if (state.expanded.has(id)) {
        state.expanded.delete(id);
      } else {
        state.expanded.add(id);
        renderEvents(await api(`/api/events?limit=100&state=${encodeURIComponent(state.filterState)}&ordering_key=${encodeURIComponent(state.filterKey)}`));
        await refreshDeliveries(id);
      }
      const params = new URLSearchParams({ limit: "100" });
      if (state.filterState) params.set("state", state.filterState);
      if (state.filterKey) params.set("ordering_key", state.filterKey);
      renderEvents(await api("/api/events?" + params.toString()));
    }
  } catch (err) {
    toast(err.message, true);
  }
});

$("refreshBtn").addEventListener("click", loadAll);
$("filterBtn").addEventListener("click", () => {
  state.filterState = $("filterState").value;
  state.filterKey = $("filterKey").value.trim();
  loadAll();
});
$("filterState").addEventListener("change", () => {
  state.filterState = $("filterState").value;
  loadAll();
});
$("demoForm").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const status = $("demoStatus");
  status.textContent = "sending...";
  try {
    const res = await api("/api/demo/events", {
      method: "POST",
      body: JSON.stringify({
        key: $("demoKey").value.trim(),
        type: $("demoType").value,
        count: Number($("demoCount").value) || 1,
      }),
    });
    status.textContent = `sent ${res.sent} (HTTP ${res.statuses.join(", ")})`;
    await loadAll();
  } catch (err) {
    status.textContent = err.message;
  }
});

function setAutoRefresh() {
  clearInterval(state.timer);
  if ($("autoRefresh").checked) {
    state.timer = setInterval(loadAll, 2000);
  }
}
$("autoRefresh").addEventListener("change", setAutoRefresh);

loadAll();
setAutoRefresh();
