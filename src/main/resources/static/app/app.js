// StreamForge developer dashboard. Plain ES modules, no build step.
import { lineChart } from "./chart.js";

const root = document.getElementById("root");
const state = { account: null, usage: null, timer: null };

// ---------- helpers ----------

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
}

const num = (n) => (n ?? 0).toLocaleString();
const plural = (n, word) => `${num(n)} ${word}${n === 1 ? "" : "s"}`;

function duration(sec) {
  if (sec == null) return "–";
  if (sec < 60) return `${sec}s`;
  if (sec < 3600) return `${Math.round(sec / 60)}m`;
  if (sec < 86400) return `${+(sec / 3600).toFixed(1)}h`;
  return `${+(sec / 86400).toFixed(1)}d`;
}

function bytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  if (n < 1024 ** 3) return `${(n / 1024 / 1024).toFixed(1)} MB`;
  return `${(n / 1024 ** 3).toFixed(2)} GB`;
}

function ago(iso) {
  if (!iso) return "never";
  const s = Math.round((Date.now() - new Date(iso)) / 1000);
  if (s < 60) return "just now";
  if (s < 3600) return `${Math.round(s / 60)} min ago`;
  if (s < 86400) return `${Math.round(s / 3600)} h ago`;
  return new Date(iso).toLocaleDateString();
}

class APIError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

async function api(method, path, body) {
  const res = await fetch(path, {
    method,
    credentials: "same-origin",
    headers: { "Content-Type": "application/json", "X-StreamForge-Client": "dashboard" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (res.status === 204) return null;
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const e = data.error || {};
    if (res.status === 401 && !path.startsWith("/v1/auth/")) {
      state.account = null;
      location.hash = "#/login";
    }
    throw new APIError(res.status, e.code || "error", e.message || `Request failed (${res.status})`);
  }
  return data;
}

function toast(msg) {
  const t = document.createElement("div");
  t.className = "toast";
  t.textContent = msg;
  document.body.appendChild(t);
  setTimeout(() => t.remove(), 2600);
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    toast("Copied to clipboard");
  } catch {
    toast("Copy failed; select the text and copy it manually");
  }
}

function h(html) {
  const t = document.createElement("template");
  t.innerHTML = html.trim();
  return t.content.firstElementChild;
}

function errorBox(err) {
  return `<div class="alert alert-error">${esc(err.message || err)}</div>`;
}

function modal(title, bodyHTML, { submitLabel = "Save", danger = false, onSubmit }) {
  const back = h(`<div class="modal-back">
    <form class="modal card" novalidate>
      <div class="card-head"><h2>${esc(title)}</h2></div>
      <div class="card-pad"><div class="err"></div>${bodyHTML}</div>
      <div class="modal-foot">
        <button type="button" class="btn" data-close>Cancel</button>
        ${onSubmit ? `<button type="submit" class="btn ${danger ? "btn-danger" : "btn-primary"}">${esc(submitLabel)}</button>` : ""}
      </div>
    </form></div>`);
  const close = () => back.remove();
  back.addEventListener("click", (e) => { if (e.target === back || e.target.hasAttribute("data-close")) close(); });
  document.addEventListener("keydown", function onKey(e) {
    if (e.key === "Escape") { close(); document.removeEventListener("keydown", onKey); }
  });
  const form = back.querySelector("form");
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!onSubmit) return;
    const btn = form.querySelector("button[type=submit]");
    btn.disabled = true;
    try {
      const keep = await onSubmit(form, close);
      if (!keep) close();
    } catch (err) {
      form.querySelector(".err").innerHTML = errorBox(err);
    } finally {
      btn.disabled = false;
    }
  });
  document.body.appendChild(back);
  form.querySelector("input, textarea, select")?.focus();
  return { form, close };
}

const icons = {
  queues: `<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><path d="M2.5 4h11M2.5 8h11M2.5 12h7"/></svg>`,
  keys: `<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><circle cx="5.5" cy="10.5" r="3"/><path d="M7.7 8.3 13.5 2.5M11.5 4.5l1.5 1.5"/></svg>`,
  usage: `<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><path d="M2.5 13.5h11M4.5 11V7M8 11V3.5M11.5 11V6"/></svg>`,
  account: `<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><circle cx="8" cy="5.5" r="2.8"/><path d="M2.8 13.5c.8-2.4 2.8-3.6 5.2-3.6s4.4 1.2 5.2 3.6"/></svg>`,
  start: `<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="m5.5 4.5-3 3.5 3 3.5M10.5 4.5l3 3.5-3 3.5"/></svg>`,
};

// ---------- layout ----------

function shell(active, content) {
  const link = (href, key, label) =>
    `<a class="nav-link ${active === key ? "active" : ""}" href="${href}">${icons[key]}${label}</a>`;
  root.replaceChildren(h(`<div class="shell">
    <nav class="sidebar">
      <a class="logo" href="/"><span class="logo-mark">S</span>StreamForge</a>
      ${link("#/queues", "queues", "Queues")}
      ${link("#/keys", "keys", "API keys")}
      ${link("#/usage", "usage", "Usage &amp; plan")}
      ${link("#/quickstart", "start", "Quickstart")}
      ${link("#/account", "account", "Account")}
      <div class="sidebar-foot">
        <a class="email" href="#/account" title="Account settings">${esc(state.account.email)}</a>
        <button class="btn btn-sm" id="logout">Log out</button>
      </div>
    </nav>
    <main class="main"></main>
  </div>`));
  root.querySelector("#logout").onclick = async () => {
    await api("POST", "/v1/auth/logout").catch(() => {});
    state.account = null;
    location.hash = "#/login";
  };
  const main = root.querySelector("main");
  if (typeof content === "string") main.innerHTML = content;
  else main.appendChild(content);
  return main;
}

// ---------- auth ----------

function authPage(mode) {
  const signup = mode === "signup";
  root.replaceChildren(h(`<div class="auth-wrap">
    <form class="card auth-card" novalidate>
      <a class="logo" href="/"><span class="logo-mark">S</span>StreamForge</a>
      <h1>${signup ? "Create your account" : "Log in"}</h1>
      <p class="muted">${signup ? "Free plan: 100,000 messages a month. No card needed." : "Welcome back."}</p>
      <div class="err"></div>
      <div class="field"><label for="email">Email</label><input id="email" type="email" autocomplete="email" required></div>
      <div class="field"><label for="password">Password</label>
        <input id="password" type="password" autocomplete="${signup ? "new-password" : "current-password"}" required>
        ${signup ? `<div class="hint">At least 10 characters.</div>` : ""}</div>
      <button class="btn btn-primary btn-lg" style="width:100%" type="submit">${signup ? "Create account" : "Log in"}</button>
      <p class="muted" style="margin:16px 0 0;text-align:center">
        ${signup ? `Already have an account? <a href="#/login">Log in</a>` : `New to StreamForge? <a href="#/signup">Create an account</a>`}
      </p>
    </form></div>`));
  const form = root.querySelector("form");
  form.querySelector("#email").focus();
  form.onsubmit = async (e) => {
    e.preventDefault();
    const btn = form.querySelector("button");
    btn.disabled = true;
    try {
      const out = await api("POST", signup ? "/v1/auth/signup" : "/v1/auth/login", {
        email: form.email.value,
        password: form.password.value,
      });
      state.account = out.account;
      location.hash = signup ? "#/quickstart" : "#/queues";
    } catch (err) {
      form.querySelector(".err").innerHTML = errorBox(err);
    } finally {
      btn.disabled = false;
    }
  };
}

// ---------- queues ----------

function queueForm(q) {
  const v = (k, d) => (q ? q[k] : d);
  return `
    ${q ? "" : `<div class="field"><label for="name">Name</label><input id="name" name="name" placeholder="emails" pattern="[A-Za-z0-9_-]{1,80}" required>
      <div class="hint">Letters, digits, '-' and '_'. Used in API paths.</div></div>`}
    <div class="grid-2">
      <div class="field"><label for="vis">Visibility timeout (s)</label><input id="vis" name="vis" type="number" min="1" max="43200" value="${v("visibility_timeout_seconds", 30)}">
        <div class="hint">How long a received message stays hidden.</div></div>
      <div class="field"><label for="attempts">Max attempts</label><input id="attempts" name="attempts" type="number" min="1" max="100" value="${v("max_attempts", 5)}">
        <div class="hint">Deliveries before dead-lettering.</div></div>
      <div class="field"><label for="retry">Retry delay (s)</label><input id="retry" name="retry" type="number" min="0" max="900" value="${v("retry_delay_seconds", 10)}">
        <div class="hint">Doubles after each failure.</div></div>
      <div class="field"><label for="retention">Retention (hours)</label><input id="retention" name="retention" type="number" min="1" step="1" value="${Math.round(v("retention_seconds", Math.min(96 * 3600, state.usage?.plan?.max_retention_seconds || 259200)) / 3600)}">
        <div class="hint">Max ${Math.round((state.usage?.plan?.max_retention_seconds || 259200) / 3600)}h on your plan.</div></div>
    </div>
    ${q ? "" : `<label class="checkbox"><input type="checkbox" name="dlq" checked> Create a dead-letter queue for messages that keep failing</label>`}`;
}

function readQueueForm(form) {
  const int = (n) => parseInt(form[n].value, 10);
  return {
    visibility_timeout_seconds: int("vis"),
    max_attempts: int("attempts"),
    retry_delay_seconds: int("retry"),
    retention_seconds: int("retention") * 3600,
  };
}

function newQueueModal() {
  modal("New queue", queueForm(null), {
    submitLabel: "Create queue",
    onSubmit: async (form) => {
      const q = await api("POST", "/v1/queues", { name: form.name.value.trim(), dead_letter: form.dlq.checked, ...readQueueForm(form) });
      toast(`Queue ${q.name} created`);
      location.hash = `#/queues/${encodeURIComponent(q.name)}`;
    },
  });
}

async function queuesPage() {
  const main = shell("queues", `<div class="page-head"><div><h1>Queues</h1><div class="sub">Each queue holds messages until a consumer acknowledges them.</div></div>
    <span class="spacer"></span><button class="btn btn-primary" id="new">New queue</button></div><div id="list" class="card"><p class="empty">Loading…</p></div>`);
  main.querySelector("#new").onclick = newQueueModal;
  const list = main.querySelector("#list");
  const load = async () => {
    let data;
    try {
      data = await api("GET", "/v1/queues");
    } catch (err) {
      list.innerHTML = `<div class="card-pad">${errorBox(err)}</div>`;
      return;
    }
    if (!data.queues.length) {
      list.innerHTML = `<div class="empty"><h3>No queues yet</h3><p>Create one here, or from code with <code>POST /v1/queues</code>.</p>
        <button class="btn btn-primary" id="new2">Create your first queue</button></div>`;
      list.querySelector("#new2").onclick = newQueueModal;
      return;
    }
    const byName = Object.fromEntries(data.queues.map((q) => [q.name, q]));
    list.innerHTML = `<table><thead><tr><th>Queue</th><th class="num">Available</th><th class="num">In flight</th><th class="num">Delayed</th>
      <th class="num">Dead-lettered</th><th>Settings</th></tr></thead><tbody>${data.queues
        .map((q) => {
          const dlq = q.dead_letter_queue ? byName[q.dead_letter_queue] : null;
          const dead = dlq ? dlq.depth.total : null;
          return `<tr class="clickable" data-name="${esc(q.name)}">
            <td><b>${esc(q.name)}</b> ${q.is_dead_letter ? `<span class="badge">dead-letter</span>` : ""}</td>
            <td class="num">${num(q.depth.available)}</td><td class="num">${num(q.depth.in_flight)}</td><td class="num">${num(q.depth.delayed)}</td>
            <td class="num">${dead == null ? `<span class="faint">–</span>` : dead > 0 ? `<span class="badge badge-danger">${num(dead)}</span>` : "0"}</td>
            <td class="muted">${duration(q.visibility_timeout_seconds)} timeout · ${q.max_attempts} attempt${q.max_attempts === 1 ? "" : "s"} · ${duration(q.retention_seconds)} retention</td></tr>`;
        })
        .join("")}</tbody></table>`;
    list.querySelectorAll("tr[data-name]").forEach((tr) => {
      tr.onclick = () => (location.hash = `#/queues/${encodeURIComponent(tr.dataset.name)}`);
    });
  };
  await load();
  state.timer = setInterval(load, 5000);
}

const WINDOWS = [[15, "15 min"], [60, "1 hour"], [360, "6 hours"], [1440, "24 hours"]];

async function queuePage(name) {
  let windowMin = Number(sessionStorage.getItem("sf-window")) || 60;
  let tab = "messages";
  const main = shell("queues", `<a class="crumb" href="#/queues">← Queues</a><div id="head"></div><div id="body" class="stack"><p class="muted">Loading…</p></div>`);
  const headEl = main.querySelector("#head");
  const body = main.querySelector("#body");
  let q;

  const renderHead = () => {
    headEl.replaceChildren(h(`<div class="page-head">
      <div><h1>${esc(q.name)} ${q.is_dead_letter ? `<span class="badge">dead-letter queue</span>` : ""}</h1>
        <div class="sub">${duration(q.visibility_timeout_seconds)} visibility timeout · ${q.max_attempts} attempt${q.max_attempts === 1 ? "" : "s"} · ${duration(q.retry_delay_seconds)} retry delay · ${duration(q.retention_seconds)} retention
        ${q.dead_letter_queue ? ` · failures go to <a href="#/queues/${encodeURIComponent(q.dead_letter_queue)}">${esc(q.dead_letter_queue)}</a>` : ""}</div></div>
      <span class="spacer"></span>
      <select id="window" style="width:auto">${WINDOWS.map(([m, l]) => `<option value="${m}" ${m === windowMin ? "selected" : ""}>Last ${l}</option>`).join("")}</select>
      <button class="btn" id="send">Send message</button>
    </div>`));
    headEl.querySelector("#window").onchange = (e) => {
      windowMin = Number(e.target.value);
      sessionStorage.setItem("sf-window", windowMin);
      load();
    };
    headEl.querySelector("#send").onclick = sendModal;
  };

  const sendModal = () =>
    modal(`Send a message to ${q.name}`, `
      <div class="field"><label for="body">Body (JSON)</label><textarea id="body" name="body">{"hello": "world"}</textarea></div>
      <div class="field"><label for="delay">Delay (seconds)</label><input id="delay" name="delay" type="number" min="0" max="900" value="0"></div>`, {
      submitLabel: "Send",
      onSubmit: async (form) => {
        let parsed;
        try {
          parsed = JSON.parse(form.body.value);
        } catch {
          throw new Error("Body must be valid JSON. Wrap plain text in quotes.");
        }
        await api("POST", `/v1/queues/${encodeURIComponent(q.name)}/messages`, { body: parsed, delay_seconds: parseInt(form.delay.value, 10) || 0 });
        toast("Message sent");
        load();
      },
    });

  const load = async () => {
    let metrics, peek;
    try {
      [q, metrics, peek] = await Promise.all([
        api("GET", `/v1/queues/${encodeURIComponent(name)}`),
        api("GET", `/v1/queues/${encodeURIComponent(name)}/metrics?minutes=${windowMin}`),
        tab === "messages" ? api("GET", `/v1/queues/${encodeURIComponent(name)}/messages?limit=50`) : null,
      ]);
    } catch (err) {
      body.innerHTML = errorBox(err);
      return;
    }
    renderHead();
    const t = metrics.totals;
    const failRate = t.delivered ? Math.round(((t.retried + t.dead_lettered) / t.delivered) * 100) : 0;
    body.replaceChildren(
      h(`<div class="grid-4">
        <div class="card stat"><div class="label">Available</div><div class="value">${num(q.depth.available)}</div><div class="note">ready to deliver</div></div>
        <div class="card stat"><div class="label">In flight</div><div class="value">${num(q.depth.in_flight)}</div><div class="note">being processed · ${num(q.depth.delayed)} delayed</div></div>
        <div class="card stat"><div class="label">Oldest waiting</div><div class="value">${duration(metrics.oldest_available_age_seconds)}</div><div class="note">age of oldest available message</div></div>
        <div class="card stat"><div class="label">Avg processing time</div><div class="value">${t.avg_processing_ms == null ? "–" : t.avg_processing_ms < 1000 ? `${t.avg_processing_ms} ms` : `${(t.avg_processing_ms / 1000).toFixed(1)} s`}</div>
          <div class="note">${num(t.acked)} acked · ${failRate}% failed attempts</div></div>
      </div>`),
      h(`<div class="grid-2"><div id="c-throughput"></div><div id="c-failures"></div></div>`),
      h(`<div id="c-latency"></div>`),
      h(`<div><div class="tabs">
          <button class="tab ${tab === "messages" ? "active" : ""}" data-tab="messages">Messages</button>
          <button class="tab ${tab === "settings" ? "active" : ""}" data-tab="settings">Settings</button>
          <button class="tab ${tab === "danger" ? "active" : ""}" data-tab="danger">Manage</button>
        </div><div id="tab"></div></div>`),
    );
    const windowLabel = `per minute, last ${WINDOWS.find(([m]) => m === windowMin)?.[1] || windowMin + " min"}`;
    lineChart(body.querySelector("#c-throughput"), {
      title: "Throughput", subtitle: `Messages ${windowLabel}`, points: metrics.series,
      series: [
        { key: "published", label: "Published", color: "--s-published" },
        { key: "delivered", label: "Delivered", color: "--s-delivered" },
        { key: "acked", label: "Acknowledged", color: "--s-acked" },
      ],
    });
    lineChart(body.querySelector("#c-failures"), {
      title: "Failures", subtitle: `Messages ${windowLabel}`, points: metrics.series,
      series: [
        { key: "retried", label: "Retried", color: "--s-retried" },
        { key: "dead_lettered", label: "Dead-lettered", color: "--s-dead" },
      ],
    });
    lineChart(body.querySelector("#c-latency"), {
      title: "Processing time", subtitle: "Average time from delivery to acknowledgement, per minute", points: metrics.series,
      series: [{ key: "avg_processing_ms", label: "Avg processing time", color: "--accent" }],
      format: (v) => (v == null ? "–" : v >= 1000 ? `${(v / 1000).toFixed(1)}s` : `${Math.round(v)}ms`),
    });
    body.querySelectorAll(".tab").forEach((b) => (b.onclick = () => { tab = b.dataset.tab; load(); }));
    const tabEl = body.querySelector("#tab");
    if (tab === "messages") renderMessages(tabEl, peek.messages);
    if (tab === "settings") renderSettings(tabEl);
    if (tab === "danger") renderManage(tabEl);
  };

  const renderMessages = (el, msgs) => {
    if (!msgs.length) {
      el.innerHTML = `<div class="card empty"><h3>No messages</h3><p>This queue is empty. Publish with the API or the Send message button.</p></div>`;
      return;
    }
    el.innerHTML = `<div class="card"><div class="card-head"><span class="muted">Oldest ${plural(msgs.length, "message")}, shown without leasing them. Click a message to expand it.</span></div>
      <table><thead><tr><th>Message</th><th>State</th><th class="num">Attempts</th><th>Enqueued</th></tr></thead><tbody>${msgs
        .map((m) => {
          const badge = { available: "badge-good", in_flight: "badge-accent", delayed: "badge-warn" }[m.state];
          const attrs = Object.entries(m.attributes || {}).map(([k, v]) => `<span class="badge">${esc(k)}=${esc(v)}</span>`).join(" ");
          const compact = JSON.stringify(m.body);
          return `<tr><td style="width:62%;max-width:0"><details class="msg"><summary><span class="mono msg-preview">${esc(compact)}</span></summary>
            <div class="mono faint" style="margin:8px 0 6px">${esc(m.id)}${m.source_queue ? ` · from ${esc(m.source_queue)}` : ""}</div>
            <pre class="msg-body">${esc(JSON.stringify(m.body, null, 2))}</pre>${attrs ? `<div style="margin-top:6px">${attrs}</div>` : ""}</details>
            ${m.last_error ? `<div class="msg-error">${esc(m.last_error)}</div>` : ""}</td>
            <td><span class="badge ${badge}">${m.state.replace("_", " ")}</span>${m.state !== "available" ? `<div class="faint" style="font-size:12px;margin-top:2px">until ${new Date(m.visible_at).toLocaleTimeString()}</div>` : ""}</td>
            <td class="num">${m.attempts}</td><td class="muted">${ago(m.enqueued_at)}</td></tr>`;
        })
        .join("")}</tbody></table></div>`;
  };

  const renderSettings = (el) => {
    el.replaceChildren(h(`<form class="card card-pad" style="max-width:640px" novalidate><div class="err"></div>${queueForm(q)}
      <button class="btn btn-primary" type="submit">Save settings</button></form>`));
    const form = el.querySelector("form");
    form.onsubmit = async (e) => {
      e.preventDefault();
      try {
        q = await api("PATCH", `/v1/queues/${encodeURIComponent(q.name)}`, readQueueForm(form));
        toast("Settings saved");
        renderHead();
        form.querySelector(".err").innerHTML = "";
      } catch (err) {
        form.querySelector(".err").innerHTML = errorBox(err);
      }
    };
  };

  const renderManage = (el) => {
    const path = `/v1/queues/${encodeURIComponent(q.name)}`;
    el.replaceChildren(h(`<div class="card">
      ${q.is_dead_letter ? `<div class="card-head"><div><h3>Redrive messages</h3><div class="muted">Move every message here back to the queue it failed on, with its attempts reset.</div></div>
        <button class="btn" id="redrive">Redrive</button></div>` : ""}
      <div class="card-head"><div><h3>Purge messages</h3><div class="muted">Delete all ${num(q.depth.total)} messages on this queue. The queue stays.</div></div>
        <button class="btn btn-danger" id="purge">Purge</button></div>
      <div class="card-head" style="border-bottom:0"><div><h3>Delete queue</h3><div class="muted">Delete the queue and its messages${q.dead_letter_queue ? `, and its dead-letter queue <b>${esc(q.dead_letter_queue)}</b> if nothing else uses it` : ""}.</div></div>
        <button class="btn btn-danger" id="delete">Delete queue</button></div></div>`));
    el.querySelector("#redrive")?.addEventListener("click", async () => {
      try {
        const out = await api("POST", `${path}/redrive`, {});
        toast(`${plural(out.moved, "message")} moved back`);
        load();
      } catch (err) { toast(err.message); }
    });
    el.querySelector("#purge").onclick = () =>
      modal(`Purge ${q.name}?`, `<p>This permanently deletes all ${num(q.depth.total)} messages on <b>${esc(q.name)}</b>, including ones being processed.</p>`, {
        submitLabel: "Purge messages", danger: true,
        onSubmit: async () => { const out = await api("POST", `${path}/purge`, {}); toast(`${plural(out.deleted, "message")} deleted`); load(); },
      });
    el.querySelector("#delete").onclick = () =>
      modal(`Delete ${q.name}?`, `<p>This deletes the queue and its messages and cannot be undone. Producers and consumers using it will get errors.</p>
        <div class="field"><label for="confirm">Type <b>${esc(q.name)}</b> to confirm</label><input id="confirm" name="confirm" autocomplete="off"></div>`, {
        submitLabel: "Delete queue", danger: true,
        onSubmit: async (form) => {
          if (form.confirm.value !== q.name) throw new Error("The name does not match.");
          await api("DELETE", path);
          toast(`Queue ${q.name} deleted`);
          location.hash = "#/queues";
        },
      });
  };

  await load();
  state.timer = setInterval(() => {
    // Don't refresh under an open dialog, the settings form or a hovered chart.
    if (document.querySelector(".modal-back") || tab === "settings" || document.querySelector(".tooltip:not([hidden])")) return;
    load();
  }, 5000);
}

// ---------- API keys ----------

async function keysPage() {
  const main = shell("keys", `<div class="page-head"><div><h1>API keys</h1><div class="sub">Keys authenticate your producers and consumers. Keep them secret: anyone with a key can read and write your queues.</div></div>
    <span class="spacer"></span><button class="btn btn-primary" id="new">Create key</button></div><div id="list" class="card"></div>`);
  const list = main.querySelector("#list");
  const load = async () => {
    const { keys } = await api("GET", "/v1/keys");
    if (!keys.length) {
      list.innerHTML = `<div class="empty"><h3>No API keys</h3><p>Create a key to connect your application.</p></div>`;
      return;
    }
    list.innerHTML = `<table><thead><tr><th>Name</th><th>Key</th><th>Created</th><th>Last used</th><th></th></tr></thead><tbody>${keys
      .map((k) => `<tr><td><b>${esc(k.name)}</b></td><td class="mono">${esc(k.prefix)}…</td><td class="muted">${new Date(k.created_at).toLocaleDateString()}</td>
        <td class="muted">${ago(k.last_used_at)}</td><td class="num"><button class="btn btn-sm btn-danger" data-id="${esc(k.id)}" data-name="${esc(k.name)}">Revoke</button></td></tr>`)
      .join("")}</tbody></table>`;
    list.querySelectorAll("button[data-id]").forEach((b) => {
      b.onclick = () => modal(`Revoke ${b.dataset.name}?`, `<p>Applications using this key will stop working immediately.</p>`, {
        submitLabel: "Revoke key", danger: true,
        onSubmit: async () => { await api("DELETE", `/v1/keys/${b.dataset.id}`); toast("Key revoked"); load(); },
      });
    });
  };
  main.querySelector("#new").onclick = () =>
    modal("Create API key", `<div class="field"><label for="kname">Name</label><input id="kname" name="kname" placeholder="Production worker"><div class="hint">To recognize it later.</div></div>`, {
      submitLabel: "Create key",
      onSubmit: async (form, close) => {
        const out = await api("POST", "/v1/keys", { name: form.kname.value });
        close();
        showSecret(out.secret);
        load();
        return true;
      },
    });
  await load();
}

function showSecret(secret) {
  const { form } = modal("Your new API key", `<div class="alert alert-warn">Copy it now. For your security it will not be shown again.</div>
    <div class="secret"><code>${esc(secret)}</code><button type="button" class="btn" id="copy">Copy</button></div>
    <p class="hint" style="margin-top:12px">Set it as <code>STREAMFORGE_API_KEY</code> in your application's environment.</p>`, { onSubmit: null });
  form.querySelector("#copy").onclick = () => copy(secret);
  form.querySelector("[data-close]").textContent = "Done";
}

// ---------- usage ----------

async function usagePage() {
  const [{ usage }, { plans }] = await Promise.all([api("GET", "/v1/account"), api("GET", "/v1/plans")]);
  state.usage = usage;
  const pct = Math.min(100, (usage.messages_published / usage.plan.messages_per_month) * 100);
  const qpct = Math.min(100, (usage.queues / usage.plan.max_queues) * 100);
  const cls = (p) => (p >= 100 ? "full" : p >= 80 ? "warn" : "");
  const period = new Date(usage.period + "-01T00:00:00Z").toLocaleDateString([], { month: "long", year: "numeric", timeZone: "UTC" });
  shell("usage", `<div class="page-head"><div><h1>Usage &amp; plan</h1><div class="sub">You're on the <b>${esc(usage.plan.name)}</b> plan. Usage resets on the 1st of each month (UTC).</div></div></div>
    <div class="stack">
    <div class="grid-3">
      <div class="card stat"><div class="label">Messages published · ${esc(period)}</div><div class="value">${num(usage.messages_published)}</div>
        <div class="meter ${cls(pct)}"><div style="width:${pct}%"></div></div><div class="note">${pct.toFixed(1)}% of ${num(usage.plan.messages_per_month)}</div></div>
      <div class="card stat"><div class="label">Queues</div><div class="value">${num(usage.queues)}</div>
        <div class="meter ${cls(qpct)}"><div style="width:${qpct}%"></div></div><div class="note">of ${num(usage.plan.max_queues)} (dead-letter queues are free)</div></div>
      <div class="card stat"><div class="label">Stored right now</div><div class="value">${num(usage.stored_messages)}</div><div class="note">messages · ${bytes(usage.stored_bytes)}</div></div>
    </div>
    ${pct >= 80 ? `<div class="alert ${pct >= 100 ? "alert-error" : "alert-warn"}">${pct >= 100 ? "You've reached this month's message limit; publishing is paused until next month or an upgrade." : "You've used over 80% of this month's messages."}</div>` : ""}
    <div class="card"><div class="card-head"><h2>Plans</h2><span class="muted">To change plan, contact support.</span></div>
      <table><thead><tr><th>Plan</th><th class="num">Price</th><th class="num">Messages / month</th><th class="num">Queues</th><th class="num">Max retention</th></tr></thead><tbody>
      ${plans.map((p) => `<tr><td><b>${esc(p.name)}</b> ${p.id === usage.plan.id ? `<span class="badge badge-accent">current</span>` : ""}</td>
        <td class="num">${p.price_usd_per_month ? `$${p.price_usd_per_month}/mo` : "Free"}</td><td class="num">${num(p.messages_per_month)}</td>
        <td class="num">${num(p.max_queues)}</td><td class="num">${duration(p.max_retention_seconds)}</td></tr>`).join("")}
      </tbody></table></div></div>`);
}

// ---------- account ----------

function accountPage() {
  const main = shell("account", `<div class="page-head"><div><h1>Account</h1><div class="sub">Signed in as <b>${esc(state.account.email)}</b> since ${new Date(state.account.created_at).toLocaleDateString()}.</div></div></div>
    <div class="stack" style="max-width:640px">
      <form class="card card-pad" id="pw" novalidate><h2 style="margin-bottom:14px">Change password</h2><div class="err"></div>
        <div class="field"><label for="cur">Current password</label><input id="cur" name="cur" type="password" autocomplete="current-password"></div>
        <div class="field"><label for="next">New password</label><input id="next" name="next" type="password" autocomplete="new-password"><div class="hint">At least 10 characters. You'll stay signed in here; other sessions are signed out.</div></div>
        <button class="btn btn-primary" type="submit">Change password</button></form>
      <div class="card"><div class="card-head" style="border-bottom:0"><div><h2>Delete account</h2>
        <div class="muted">Permanently delete your account, queues, messages and API keys. This cannot be undone.</div></div>
        <button class="btn btn-danger" id="del">Delete account</button></div></div>
    </div>`);
  const pw = main.querySelector("#pw");
  pw.onsubmit = async (e) => {
    e.preventDefault();
    try {
      await api("POST", "/v1/account/password", { current_password: pw.cur.value, new_password: pw.next.value });
      pw.reset();
      pw.querySelector(".err").innerHTML = `<div class="alert alert-success">Password changed.</div>`;
    } catch (err) {
      pw.querySelector(".err").innerHTML = errorBox(err);
    }
  };
  main.querySelector("#del").onclick = () =>
    modal("Delete your account?", `<p>This deletes every queue and message and revokes all API keys. Applications using StreamForge will stop working.</p>
      <div class="field"><label for="confirm">Type <b>${esc(state.account.email)}</b> to confirm</label><input id="confirm" name="confirm" autocomplete="off"></div>
      <div class="field"><label for="dpw">Password</label><input id="dpw" name="dpw" type="password" autocomplete="current-password"></div>`, {
      submitLabel: "Delete account", danger: true,
      onSubmit: async (form) => {
        if (form.confirm.value.trim().toLowerCase() !== state.account.email.toLowerCase()) throw new Error("The email does not match.");
        await api("DELETE", "/v1/account", { password: form.dpw.value });
        state.account = null;
        location.href = "/";
      },
    });
}

// ---------- quickstart ----------

function quickstartPage() {
  const base = location.origin;
  const block = (title, code) => `<div class="card card-pad"><div class="row" style="margin-bottom:10px"><h3>${title}</h3><span class="spacer"></span>
    <button class="btn btn-sm" data-copy>Copy</button></div><pre><code>${esc(code)}</code></pre></div>`;
  const main = shell("start", `<div class="page-head"><div><h1>Quickstart</h1><div class="sub">Publish and process your first message in a few minutes.</div></div></div>
    <div class="stack">
    <div class="card card-pad"><h3>1. Create an API key and a queue</h3><p class="muted" style="margin:6px 0 0">Create a key on the <a href="#/keys">API keys</a> page, then export it with this server's URL:</p></div>
    ${block("Environment", `export STREAMFORGE_URL=${base}\nexport STREAMFORGE_API_KEY=sf_live_...`)}
    ${block("2. With curl", `# Create a queue (also creates emails-dlq for failures)
curl -X POST $STREAMFORGE_URL/v1/queues \\
  -H "Authorization: Bearer $STREAMFORGE_API_KEY" \\
  -d '{"name": "emails"}'

# Publish a message
curl -X POST $STREAMFORGE_URL/v1/queues/emails/messages \\
  -H "Authorization: Bearer $STREAMFORGE_API_KEY" \\
  -d '{"body": {"to": "ana@example.com", "template": "welcome"}}'

# Receive (waits up to 20s for a message)
curl -X POST $STREAMFORGE_URL/v1/queues/emails/receive \\
  -H "Authorization: Bearer $STREAMFORGE_API_KEY" \\
  -d '{"max_messages": 10, "wait_seconds": 20}'

# Acknowledge it when done, using the receipt from the response
curl -X POST $STREAMFORGE_URL/v1/queues/emails/ack \\
  -H "Authorization: Bearer $STREAMFORGE_API_KEY" \\
  -d '{"receipt": "rcpt_..."}'`)}
    ${block("3. In Node.js (npm install ./sdk/js)", `import { StreamForge } from "streamforge";

const sf = new StreamForge(); // reads STREAMFORGE_URL and STREAMFORGE_API_KEY
const emails = sf.queue("emails");

// Producer
await emails.publish({ to: "ana@example.com", template: "welcome" });

// Consumer: return to acknowledge; throw to retry with backoff
emails.consume(async (msg) => {
  await sendEmail(msg.body.to, msg.body.template);
}, { concurrency: 5 });`)}
    ${block("Or in Python (pip install ./sdk/python)", `from streamforge import StreamForge

sf = StreamForge()  # reads STREAMFORGE_URL and STREAMFORGE_API_KEY
emails = sf.queue("emails")

emails.publish({"to": "ana@example.com", "template": "welcome"})

# Return to acknowledge; raise to retry with backoff
def handle(msg):
    send_email(msg.body["to"], msg.body["template"])

emails.consume(handle, concurrency=5)`)}
    ${block("Or in Go", `import "github.com/YoshrithMalhotra/streamforge/sdk/go/streamforge"

client := streamforge.New(os.Getenv("STREAMFORGE_API_KEY"))
emails := client.Queue("emails")

emails.Publish(ctx, map[string]string{"to": "ana@example.com"})

emails.Consume(ctx, func(ctx context.Context, m *streamforge.Message) error {
	var job struct{ To string }
	if err := m.Decode(&job); err != nil {
		return err
	}
	return sendEmail(job.To) // nil acknowledges, an error retries
}, streamforge.ConsumeOptions{Concurrency: 5})`)}
    </div>`);
  main.querySelectorAll("[data-copy]").forEach((b) => (b.onclick = () => copy(b.closest(".card").querySelector("pre").textContent)));
}

// ---------- router ----------

async function route() {
  clearInterval(state.timer);
  document.querySelectorAll(".modal-back").forEach((m) => m.remove());
  const hash = location.hash.replace(/^#\/?/, "");
  const [page, ...rest] = hash.split("/");
  if (page === "login" || page === "signup") {
    if (state.account) { location.hash = "#/queues"; return; }
    return authPage(page);
  }
  if (!state.account) {
    try {
      const out = await api("GET", "/v1/account");
      state.account = out.account;
      state.usage = out.usage;
    } catch {
      location.hash = "#/login";
      return;
    }
  }
  try {
    if (page === "queues" && rest.length) return await queuePage(decodeURIComponent(rest.join("/")));
    if (page === "keys") return await keysPage();
    if (page === "usage") return await usagePage();
    if (page === "quickstart") return quickstartPage();
    if (page === "account") return accountPage();
    if (page !== "queues") { location.hash = "#/queues"; return; }
    return await queuesPage();
  } catch (err) {
    if (err.status !== 401) shell(page, errorBox(err));
  }
}

window.addEventListener("hashchange", route);
route();
