"use strict";
// The dashboard only calls the public API and shows what it answers. Rules are
// judged by the engine, never here. All text from the API is inserted as text
// (the API is public, so names and symbols are untrusted).

const $ = (id) => document.getElementById(id);

function h(tag, attrs = {}, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "class") el.className = v;
    else if (k !== "value" && v !== false && v != null) el.setAttribute(k, v === true ? "" : v);
  }
  el.append(...kids.flat(Infinity).filter((kid) => kid != null && kid !== false));
  if ("value" in attrs) el.value = attrs.value;
  return el;
}

function select(value, options, onchange, label) {
  return h("select", { value, "aria-label": label, onchange: (e) => onchange(e.target.value) },
    options.map(([v, text]) => h("option", { value: v }, text ?? v)));
}

function input(value, attrs, oninput) {
  return h("input", { ...attrs, value: value ?? "", oninput: (e) => { oninput(e.target.value); preview(); } });
}

const enc = encodeURIComponent;
const num = (v) => (typeof v === "number" ? v.toLocaleString("en-US", { maximumSignificantDigits: 8 }) : String(v));
const clock = (iso) => iso.slice(11, 23);

const state = {
  user: localStorage.getItem("user") || "demo",
  rules: [],
  alerts: new Map(),
  newest: "",
  log: [],
  lastTick: {},
};

// ---- API ----

async function api(method, path, body, { quiet = false } = {}) {
  const started = performance.now();
  let status = 0;
  try {
    const res = await fetch(path, { method, body, headers: body ? { "Content-Type": "application/json" } : {} });
    status = res.status;
    const text = await res.text();
    let data = null;
    try { data = text ? JSON.parse(text) : null; } catch { throw new Error("the reply was not valid JSON"); }
    if (!res.ok) throw new Error(data?.error || res.statusText);
    if (!quiet) logRequest(method, path, status, started, "");
    return data;
  } catch (err) {
    logRequest(method, path, status, started, err.message);
    throw new Error(status ? `${status}: ${err.message}` : `Could not reach the engine: ${err.message}`);
  }
}

function logRequest(method, path, status, started, error) {
  state.log.unshift({ at: new Date().toISOString(), method, path, status, ms: Math.round(performance.now() - started), error });
  state.log.length = Math.min(state.log.length, 40);
  $("log").replaceChildren(...state.log.map((r) => h("tr", { class: r.error ? "bad" : "" },
    h("td", {}, clock(r.at)), h("td", {}, `${r.method} ${r.path}`), h("td", {}, r.status || "none"),
    h("td", {}, `${r.ms} ms`), h("td", {}, r.error))));
}

function show(id, message, ok) {
  const el = $(id);
  el.textContent = message;
  el.className = "result " + (ok ? "ok" : "bad");
}

// ---- Describing rules in plain words ----

const OPS = { gt: "is above", gte: "is at or above", lt: "is below", lte: "is at or below", crosses_above: "crosses above", crosses_below: "crosses below" };
const INTERVALS = { "1min": "1 min", "5min": "5 min", "1h": "1 hour", "1day": "daily" };
const INDICATORS = [["rsi", "RSI"], ["ema", "EMA"], ["sma", "SMA"], ["macd", "MACD"], ["bbands", "Bollinger band"], ["roc", "% change"], ["other", "other (daily)"]];
const PARAMS = { sma: { time_period: 9 }, ema: { time_period: 9 }, rsi: { time_period: 14 }, roc: { time_period: 9 }, macd: { fast_period: 12, slow_period: 26, signal_period: 9 }, bbands: { time_period: 20, sd: 2 }, other: { time_period: "" } };
const OUTPUTS = { macd: [["macd", "line"], ["macd_signal", "signal"], ["macd_hist", "histogram"]], bbands: [["upper_band", "upper"], ["middle_band", "middle"], ["lower_band", "lower"]] };

function describeOperand(o) {
  if (!o) return "?";
  if ("value" in o) return o.value === null ? "…" : String(o.value);
  if ("price" in o) return "price";
  if ("field" in o) return o.field || "…";
  const i = o.indicator || {};
  const name = String(i.name || "…").toLowerCase();
  const d = PARAMS[name] || {};
  const p = (k) => i[k] ?? d[k];
  const line = OUTPUTS[name]?.find(([v]) => v === (i.output || OUTPUTS[name][0][0]))?.[1] ?? i.output;
  let text = name.toUpperCase() + (i.time_period ? ` ${i.time_period}` : "");
  if (name === "sma" || name === "ema" || name === "rsi") text = `${name.toUpperCase()} ${p("time_period")}`;
  if (name === "roc") text = `${p("time_period")}-candle % change`;
  if (name === "macd") text = `MACD ${p("fast_period")}/${p("slow_period")}/${p("signal_period")} ${line}`;
  if (name === "bbands") text = `${line} Bollinger band (${p("time_period")}, ${p("sd")})`;
  return `${text} (${INTERVALS[i.interval] || i.interval})`;
}

function describe(c, nested) {
  if (!c) return "…";
  if (c.news) return "there is a new press release" + (c.news.contains ? ` with “${c.news.contains}” in its title` : "");
  const group = c.all ? [" and ", c.all] : c.any ? [" or ", c.any] : null;
  if (!group) return `${describeOperand(c.left)} ${OPS[String(c.op).toLowerCase()] || c.op} ${describeOperand(c.right)}`;
  const text = group[1].map((sub) => describe(sub, true)).join(group[0]);
  return nested && group[1].length > 1 ? `(${text})` : text;
}

const operands = (c) => (c.news ? [] : c.all || c.any ? (c.all || c.any).flatMap(operands) : [c.left, c.right]);

// ---- Rule builder ----

const operand = (type, extra) => ({ type, value: "", field: "", name: "rsi", other: "", interval: "5min", output: "", ...extra });
const comparison = (left = operand("price"), op = "crosses_above", right = operand("value", { value: "100" })) => ({ left, op, right });
let builder = { group: "all", items: [comparison()] };

function operandEditor(o, side) {
  const el = h("span", { class: "operand" });
  el.append(select(o.type, [["price", "price"], ["indicator", "indicator"], ["value", "number"], ["field", "fundamental"]],
    (v) => { o.type = v; render(); }, `${side} side`));
  if (o.type === "value") el.append(input(o.value, { type: "number", step: "any", class: "num", "aria-label": `${side} number` }, (v) => { o.value = v; }));
  if (o.type === "field") el.append(input(o.field, { class: "wide", spellcheck: "false", placeholder: "statistics.valuations_metrics.trailing_pe", "aria-label": `${side} field` }, (v) => { o.field = v; }));
  if (o.type !== "indicator") return el;
  el.append(select(o.name, INDICATORS, (v) => {
    for (const k of Object.keys(PARAMS[o.name])) delete o[k];
    o.name = v; o.output = "";
    if (v === "other") o.interval = "1day";
    render();
  }, `${side} indicator`));
  if (o.name === "other") el.append(input(o.other, { class: "short", placeholder: "adx", "aria-label": "indicator name" }, (v) => { o.other = v; }));
  if (OUTPUTS[o.name]) el.append(select(o.output || OUTPUTS[o.name][0][0], OUTPUTS[o.name], (v) => { o.output = v; preview(); }, `${side} line`));
  for (const [k, def] of Object.entries(PARAMS[o.name])) {
    const label = k.replace("_period", "").replace("time", "period");
    el.append(h("label", { class: "param" }, label, input(o[k], { type: "number", class: "tiny", placeholder: def, min: k === "sd" ? "0.1" : "1", step: k === "sd" ? "any" : "1" }, (v) => { o[k] = v; })));
  }
  el.append("on", select(o.interval, Object.entries(INTERVALS), (v) => { o.interval = v; preview(); }, `${side} candle interval`), "candles");
  return el;
}

function groupEditor(group, parent) {
  const el = h("div", { class: "group" });
  el.append(h("p", { class: "group-head" }, "Alert me when ",
    select(group.group, [["all", "all"], ["any", "any"]], (v) => { group.group = v; preview(); }, "match all or any"),
    " of these are true",
    parent && h("button", { type: "button", class: "link", onclick: () => { parent.items.splice(parent.items.indexOf(group), 1); render(); } }, "Remove group")));
  for (const item of group.items) {
    if (item.items) { el.append(groupEditor(item, group)); continue; }
    el.append(h("div", { class: "condition" },
      operandEditor(item.left, "left"),
      select(item.op, Object.entries(OPS), (v) => { item.op = v; preview(); }, "comparison"),
      operandEditor(item.right, "right"),
      group.items.length > 1 && h("button", { type: "button", class: "link", "aria-label": "Remove condition", onclick: () => { group.items.splice(group.items.indexOf(item), 1); render(); } }, "Remove")));
  }
  el.append(h("p", { class: "add" },
    h("button", { type: "button", onclick: () => { group.items.push(comparison()); render(); } }, "Add condition"),
    h("button", { type: "button", onclick: () => { group.items.push({ group: group.group === "all" ? "any" : "all", items: [comparison()] }); render(); } }, "Add group")));
  return el;
}

function operandJSON(o) {
  if (o.type === "price") return { price: {} };
  if (o.type === "value") return { value: o.value === "" ? null : Number(o.value) };
  if (o.type === "field") return { field: o.field.trim() };
  const ind = { name: o.name === "other" ? o.other.trim() : o.name, interval: o.interval };
  for (const k of Object.keys(PARAMS[o.name])) if (o[k] != null && o[k] !== "") ind[k] = Number(o[k]);
  if (OUTPUTS[o.name] && o.output) ind.output = o.output;
  return { indicator: ind };
}

// A news rule is not built from comparisons: it has one optional setting.
function newsEditor(node) {
  return h("div", { class: "group" },
    h("p", { class: "group-head" }, "Alert me on every new press release"),
    h("label", { class: "line" }, "Only titles containing",
      input(node.contains, { placeholder: "leave empty for all", spellcheck: "false" }, (v) => { node.contains = v; })),
    h("p", { class: "add" }, h("button", { type: "button", onclick: () => { builder = all(comparison()); render(); } }, "Use price or indicator conditions instead")));
}

function conditionJSON(node, root) {
  if (node.news) return { news: node.contains.trim() ? { contains: node.contains.trim() } : {} };
  if (!node.items) return { left: operandJSON(node.left), op: node.op, right: operandJSON(node.right) };
  if (root && node.items.length === 1) return conditionJSON(node.items[0]);
  return { [node.group]: node.items.map((item) => conditionJSON(item)) };
}

const symbols = () => $("rule-symbols").value.split(/[\s,]+/).filter(Boolean);
const ruleBody = () => ({ name: $("rule-name").value.trim(), symbols: symbols(), condition: conditionJSON(builder, true) });

function preview() {
  if ($("custom").checked) { $("sentence").textContent = "Sending the JSON below as written."; return; }
  const body = ruleBody();
  $("json").value = JSON.stringify(body, null, 2);
  $("sentence").textContent = `${body.symbols.join(", ") || "Each symbol"}: ${describe(body.condition)}.`;
}

function render() {
  $("builder").replaceChildren(builder.news ? newsEditor(builder) : groupEditor(builder, null));
  preview();
}

function fill(name, syms, root) {
  $("custom").checked = false;
  $("json").readOnly = true;
  $("rule-name").value = name;
  $("rule-symbols").value = syms;
  builder = root;
  render();
}

const value = (v) => operand("value", { value: v });
const indicator = (name, interval, extra) => operand("indicator", { name, interval, ...extra });
const all = (...items) => ({ group: "all", items });

const TEMPLATES = [
  ["Price crosses a level", "Price crosses 100", "EVAL:DEMO", () => all(comparison())],
  ["RSI oversold, 5 min", "RSI oversold", "BTC/USD", () => all(comparison(indicator("rsi", "5min"), "lt", value("30")))],
  ["Breakout above EMA", "Breakout above the EMA", "BTC/USD, ETH/USD", () => all(comparison(operand("price"), "crosses_above", indicator("ema", "5min", { time_period: "20" })), comparison(indicator("rsi", "1h"), "lt", value("70")))],
  ["Daily average cross (backtest)", "Daily cross of the 20-day average", "AAPL", () => all(comparison(operand("price"), "crosses_above", indicator("sma", "1day", { time_period: "20" })))],
  ["Company news", "New press releases", "NVDA, GOOGL", () => ({ news: true, contains: "" })],
];

// ---- Rules ----

async function loadRules() {
  const user = state.user;
  const data = await api("GET", `/users/${enc(user)}/rules`, null, { quiet: true });
  if (user !== state.user) return;
  state.rules = data.rules;
  renderRules();
  renderAlerts();
}

function renderRules() {
  $("rule-count").textContent = state.rules.length || "";
  const list = $("rules");
  if (!state.rules.length) {
    list.replaceChildren(h("li", { class: "empty" }, "No rules yet. Pick a starting point above and create one."));
    return;
  }
  // Keep open backtest results when the list is redrawn.
  const open = new Map([...list.children].map((li) => [li.dataset.id, li]));
  list.replaceChildren(...state.rules.slice().reverse().map((r) => open.get(r.rule_id) || ruleItem(r)));
}

function ruleItem(r) {
  const result = h("div", { class: "backtest" });
  const days = h("input", { type: "number", class: "tiny", min: "1", max: "5000", value: "30", "aria-label": "days to backtest" });
  const remove = h("button", { type: "button", class: "link danger", onclick: async () => {
    if (remove.textContent === "Delete") { remove.textContent = "Confirm delete"; setTimeout(() => { remove.textContent = "Delete"; }, 4000); return; }
    try {
      await api("DELETE", `/users/${enc(state.user)}/rules/${enc(r.rule_id)}`);
      await loadRules();
    } catch (err) { result.replaceChildren(h("p", { class: "result bad" }, err.message)); }
  } }, "Delete");
  const test = h("button", { type: "button", onclick: () => backtest(r, days.value, result) }, "Backtest");
  // As the engine splits them: 1day indicators and fields make a daily rule;
  // stream indicators cannot be backtested; EVAL: symbols have no daily data.
  const used = operands(r.condition);
  const daily = used.some((o) => o.field || o.indicator?.interval === "1day");
  const intraday = used.some((o) => o.indicator && o.indicator.interval !== "1day");
  const news = Boolean(r.condition.news);
  const canTest = !news && !intraday && r.symbols.some((s) => !s.startsWith("EVAL:"));
  const kind = news ? "News rule, checked every few minutes" : daily ? "Daily rule, checked after each close" : "Checked on every tick";
  return h("li", { "data-id": r.rule_id },
    h("p", {}, h("strong", {}, r.name), " ", h("span", { class: "muted" }, `rule ${r.rule_id}`)),
    h("p", { class: "sentence small" }, `${r.symbols.join(", ")}: ${describe(r.condition)}.`),
    h("p", { class: "actions" },
      h("span", { class: "muted" }, kind),
      canTest && [test, " last ", days, " days"],
      remove),
    result);
}

async function backtest(r, days, out) {
  out.replaceChildren(h("p", { class: "muted" }, "Running the backtest"));
  try {
    const data = await api("GET", `/users/${enc(state.user)}/rules/${enc(r.rule_id)}/backtest?days=${enc(days)}`);
    out.replaceChildren(data.alerts.length
      ? h("table", {}, h("thead", {}, h("tr", {}, h("th", {}, "Date"), h("th", {}, "Symbol"), h("th", {}, "Values"))),
        h("tbody", {}, data.alerts.slice().reverse().map((a) => h("tr", {}, h("td", {}, a.triggered_at), h("td", {}, a.symbol), h("td", {}, values(a.values))))))
      : h("p", { class: "muted" }, `It would not have fired in the last ${days} trading days.`));
  } catch (err) {
    out.replaceChildren(h("p", { class: "result bad" }, err.message));
  }
}

// ---- Alerts ----

const values = (v) => (v?.news_id
  ? h("span", { class: "value" }, v.title)
  : Object.entries(v || {}).map(([k, x]) => h("span", { class: "value" }, `${k} ${num(x)}`)));

// What the trigger time means depends on what fired: a tick, a daily candle
// (stamped at midnight) or a press release.
function alertTimes(a) {
  const seen = `detected ${a.detected_at.slice(0, 10)} ${clock(a.detected_at)}`;
  if (a.values?.news_id) return `Published ${a.triggered_at.slice(0, 10)} ${clock(a.triggered_at)}, ${seen}`;
  if (a.triggered_at.endsWith("T00:00:00.000Z")) return `Daily candle of ${a.triggered_at.slice(0, 10)}, ${seen}`;
  const delay = a.symbol.startsWith("EVAL:") ? "" : ` (${Date.parse(a.detected_at) - Date.parse(a.triggered_at)} ms later)`;
  return `Triggered ${a.triggered_at.slice(0, 10)} ${clock(a.triggered_at)}, detected ${clock(a.detected_at)}${delay}`;
}

async function loadAlerts(full) {
  const user = state.user;
  // Ask again for the last few seconds: alerts are keyed by id, so none repeat.
  const since = !full && state.newest ? `?since=${enc(new Date(Date.parse(state.newest) - 5000).toISOString())}` : "";
  const data = await api("GET", `/users/${enc(user)}/alerts${since}`, null, { quiet: true });
  if (user !== state.user) return;
  const fresh = new Set();
  for (const a of data.alerts) {
    if (!state.alerts.has(a.alert_id)) fresh.add(a.alert_id);
    state.alerts.set(a.alert_id, a);
    if (a.detected_at > state.newest) state.newest = a.detected_at;
  }
  if (fresh.size || full) renderAlerts(since ? fresh : null);
}

function renderAlerts(fresh) {
  const sorted = [...state.alerts.values()].sort((a, b) => a.detected_at.localeCompare(b.detected_at) || a.alert_id - b.alert_id);
  // Firing number: this alert's place among all alerts of its rule and symbol.
  const fired = new Map();
  const numbered = sorted.map((a) => {
    const key = `${a.rule_id} ${a.symbol}`;
    fired.set(key, (fired.get(key) || 0) + 1);
    return [a, fired.get(key)];
  });
  $("alert-count").textContent = sorted.length || "";
  if (!sorted.length) {
    $("alerts").replaceChildren(h("li", { class: "empty" }, "Nothing has fired yet. An alert appears here the moment a rule's condition becomes true."));
    return;
  }
  const names = new Map(state.rules.map((r) => [r.rule_id, r.name]));
  $("alerts").replaceChildren(...numbered.slice(-100).reverse().map(([a, n]) => {
    return h("li", { class: fresh?.has(a.alert_id) ? "fresh" : "" },
      h("p", {}, h("strong", {}, a.symbol), " ", names.get(a.rule_id) || `deleted rule ${a.rule_id}`, h("span", { class: "firing" }, `firing ${n}`)),
      h("p", {}, values(a.values)),
      h("p", { class: "muted", title: `alert ${a.alert_id}` }, alertTimes(a)));
  }));
}

// ---- Ticks ----

async function sendTicks(event) {
  event.preventDefault();
  const symbol = $("tick-symbol").value.trim();
  const prices = $("tick-prices").value.split(/[\s,]+/).filter(Boolean);
  if (!prices.length || prices.some((p) => !Number.isFinite(Number(p)))) return show("tick-result", "Enter prices as numbers, for example 99, 101.", false);
  // The last tick is stamped now. A symbol's ticks must not go back in time,
  // so never start before the last one sent from here.
  const start = Math.max(Date.now() - (prices.length - 1) * 1000, (state.lastTick[symbol] || 0) + 1);
  const body = JSON.stringify({ ticks: prices.map((p, i) => ({ symbol, price: Number(p), timestamp: new Date(start + i * 1000).toISOString() })) }, null, 2);
  $("tick-json").textContent = body;
  try {
    const data = await api("POST", "/eval/ticks", body);
    state.lastTick[symbol] = start + (prices.length - 1) * 1000;
    const before = state.alerts.size;
    await loadAlerts(false);
    const made = state.alerts.size - before;
    show("tick-result", `${data.accepted} ticks accepted. ${made} new alert${made === 1 ? "" : "s"} for ${state.user}.`, true);
  } catch (err) {
    show("tick-result", err.message, false);
  }
}

// ---- Engine status ----

async function loadStatus() {
  try {
    const [health, metrics] = await Promise.all([api("GET", "/healthz", null, { quiet: true }), api("GET", "/metrics", null, { quiet: true })]);
    const e = metrics.engine || {};
    const feed = e.feed;
    $("status").textContent = !feed ? "Engine up, live feed off" : feed.connected ? `Engine up, live feed connected (${feed.subscribed} symbols)` : "Engine up, live feed reconnecting";
    $("status").className = "status " + (feed && !feed.connected ? "warn" : "ok");
    renderMetrics(health, metrics, e, feed || {});
  } catch (err) {
    $("status").textContent = err.message;
    $("status").className = "status bad";
  }
}

function renderMetrics(health, metrics, e, feed) {
  const ms = (s) => (s?.count ? `${num(s.p50_ms)} / ${num(s.p99_ms)} ms` : "no samples yet");
  const groups = [
    ["Service", [["Health", health.status], ["Up for", `${health.uptime_s} s`], ["Memory", `${Math.round(metrics.sys_mb)} MB`], ["Goroutines", metrics.goroutines]]],
    ["Live feed", [["Connected", feed.connected === undefined ? "off" : feed.connected ? "yes" : "no"], ["Symbols", feed.subscribed], ["Prices received", feed.prices], ["Ticks dropped", feed.queue_dropped]]],
    ["Evaluation", [["Active rules", e.rules], ["Ticks applied", e.ticks_applied], ["Alerts fired", e.alerts_fired], ["Price to decision, p50 / p99", ms(e.detect_latency)]]],
    ["Daily and news", [["Rules", e.daily_rules], ["Alerts fired", e.daily_alerts_fired], ["Last pass", `${e.daily_pass_ms} ms`], ["Errors", e.daily_errors]]],
    ["Storage and credits", [["Commit failures", e.commit_failures], ["Commit, p50 / p99", ms(e.db_commit)], ["REST credits this minute", e.rest_credits_this_minute], ["429 answers", e.rest_429]]],
  ];
  $("metrics").replaceChildren(...groups.map(([title, rows]) => h("div", {}, h("h3", {}, title),
    h("dl", {}, rows.map(([k, v]) => [h("dt", {}, k), h("dd", {}, v === undefined ? "none" : String(v))])))));
  $("metrics-json").textContent = JSON.stringify(metrics, null, 2);
}

// ---- Wiring ----

function showView(name) {
  for (const button of document.querySelectorAll("nav button")) {
    const on = button.dataset.view === name;
    if (on) button.setAttribute("aria-current", "page"); else button.removeAttribute("aria-current");
    $(`view-${button.dataset.view}`).hidden = !on;
  }
}

function switchUser() {
  const user = $("user").value.trim().replaceAll("/", "") || "demo";
  $("user").value = user;
  state.user = user;
  state.alerts.clear();
  state.newest = "";
  localStorage.setItem("user", user);
  $("rules").replaceChildren();
  loadRules().then(() => loadAlerts(true)).catch((err) => show("rule-result", err.message, false));
}

function every(ms, task) {
  const run = async () => {
    if (!document.hidden) await task().catch(() => {}); // failures are in the request log
    setTimeout(run, ms);
  };
  setTimeout(run, ms);
}

document.querySelectorAll("nav button").forEach((b) => b.addEventListener("click", () => showView(b.dataset.view)));
$("templates").append("Start from ", ...TEMPLATES.map(([label, name, syms, root]) => h("button", { type: "button", onclick: () => fill(name, syms, root()) }, label)));
$("symbol-chips").append("Add ", ...["BTC/USD", "ETH/USD", "EUR/USD", "EVAL:DEMO"].map((s) => h("button", { type: "button", onclick: () => {
  if (!symbols().includes(s)) $("rule-symbols").value = [...symbols(), s].join(", ");
  preview();
} }, s)));
$("rule-name").addEventListener("input", preview);
$("rule-symbols").addEventListener("input", preview);
$("custom").addEventListener("change", () => { $("json").readOnly = !$("custom").checked; preview(); });

$("rule-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  try {
    const body = $("custom").checked ? $("json").value : JSON.stringify(ruleBody());
    const made = await api("POST", `/users/${enc(state.user)}/rules`, body);
    show("rule-result", `Rule ${made.rule_id} created.`, true);
    await loadRules();
  } catch (err) {
    show("rule-result", err.message, false);
  }
});

$("tick-form").addEventListener("submit", sendTicks);
$("tick-rule").addEventListener("click", () => {
  fill("Price crosses 100", $("tick-symbol").value.trim() || "EVAL:DEMO", all(comparison()));
  showView("alerts");
  $("rule-name").focus();
});

$("user").addEventListener("change", switchUser);
$("user").value = state.user;
fill("Price crosses 100", "EVAL:DEMO", all(comparison()));
switchUser();
loadStatus();
every(3000, () => loadAlerts(false));
every(5000, loadStatus);
every(15000, loadRules);
