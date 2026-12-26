"use strict";

// The path of the gateway's route with `auto_aliases`, and of `RouteConfig::node_info`.
const API = "/api";
const NODE = "/~node";

const page = document.getElementById("page");
const tabs = { Home: home, "REST API": api, Nodes: nodes, Services: services };

// Names come from every node of the cluster: they are only ever set as text, never as HTML.
function el(tag, props, ...children) {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children.filter((c) => c !== null && c !== undefined));
  return node;
}

async function info(name) {
  const res = await fetch(`${NODE}/${name}`);
  if (!res.ok) throw new Error(String(res.status));
  return res.json();
}

async function show(name) {
  const buttons = Object.keys(tabs).map((tab) => {
    const button = el("button", { type: "button", onclick: () => { location.hash = tab; } }, tab);
    if (tab === name) button.setAttribute("aria-current", "page");
    return button;
  });
  document.getElementById("tabs").replaceChildren(...buttons);
  let content;
  try {
    content = await tabs[name]();
  } catch (err) {
    content = [
      el("h1", {}, "No information about this project"),
      el("p", {}, "This page shows it only in a debug build (cargo run) that is opened on the same machine, at http://localhost and the port."),
      el("p", { className: "soft" }, `${NODE}: ${err.message}`),
    ];
  }
  if (current() === name) page.replaceChildren(...content);
}

async function home() {
  const o = await info("options");
  const onOff = (part) => (part && part.enabled ? "Enabled" : "Disabled");
  const boxes = {
    "Node ID": o.nodeID,
    Namespace: o.namespace || "Not set",
    Transporter: o.transporter || "None: this process only",
    Serializer: o.serializer || "JSON",
    Strategy: o.registry.strategy,
    Cacher: o.cacher || "None",
    Metrics: onOff(o.metrics),
    Tracing: onOff(o.tracing),
    "Circuit breaker": onOff(o.circuitBreaker),
    Retries: onOff(o.retryPolicy),
  };
  return [
    el("h1", {}, "Your project is running"),
    el("p", {}, "The services are in src/main.rs and this page is in public. Try the greeter in the REST API tab, then change it."),
    el("h2", {}, "Configuration"),
    el("div", { className: "grid" }, ...Object.entries(boxes).map(([k, v]) =>
      el("div", { className: "card" }, el("span", {}, k), String(v)))),
    el("h2", {}, "All the options"),
    el("details", {}, el("summary", {}, "Show"), el("pre", {}, JSON.stringify(o, null, 2))),
  ];
}

// `"GET /users/:id"`, `"/users"`, `{ method, path }` or a list of them, as Moleculer writes `rest`.
function endpoints(service, action) {
  const own = service.settings && service.settings.rest;
  const bases = [own || `/${service.fullName.replaceAll(".", "/")}`].flat();
  return [action.rest].flat().filter(Boolean).flatMap((rest) => bases.map((base) => {
    const [first, second] = typeof rest === "string" ? rest.split(/\s+/) : [rest.method, rest.path];
    const method = second === undefined && typeof rest === "string" ? "*" : first || "*";
    const path = (second === undefined && typeof rest === "string" ? first : second) || "";
    const full = `${API}/${(rest.basePath || base)}/${path}`.replace(/\/{2,}/g, "/").replace(/(.)\/$/, "$1");
    return { method: method === "*" ? "GET" : method.toUpperCase(), path: full, action };
  }));
}

function typeOf(rule) {
  const type = typeof rule === "string" ? rule.split("|")[0] : (rule && rule.type) || "any";
  const optional = typeof rule === "string" ? /\|optional/.test(rule) : Boolean(rule && (rule.optional || rule.default !== undefined));
  return { type, optional };
}

async function api() {
  const list = (await info("services?withActions=true&skipInternal=true"))
    .flatMap((s) => Object.values(s.actions).flatMap((a) => endpoints(s, a)))
    .sort((a, b) => a.path.localeCompare(b.path));
  if (!list.length) {
    return [el("h1", {}, "REST API"), el("p", {}, 'No action has a rest property yet: #[action(rest = "GET /hello")].')];
  }
  return [el("h1", {}, "REST API"), ...list.map(operation)];
}

function operation({ method, path, action }) {
  const inPath = [...path.matchAll(/:(\w+)/g)].map((m) => m[1]);
  const rules = Object.entries(action.params || {}).filter(([name]) => !name.startsWith("$"));
  const known = new Set(rules.map(([name]) => name));
  const fields = [...rules, ...inPath.filter((name) => !known.has(name)).map((name) => [name, "string"])];
  const inputs = fields.map(([name, rule]) => {
    const { type, optional } = typeOf(rule);
    return { name, type, input: el("input", { name, required: !optional || inPath.includes(name), autocomplete: "off" }),
      label: `${name}: ${type}${optional ? ", optional" : ""}` };
  });
  const answer = el("div", { ariaLive: "polite" });
  const send = async (event) => {
    event.preventDefault();
    const params = inputs.filter(({ input }) => input.value !== "");
    let url = path;
    const rest = [];
    for (const { name, type, input } of params) {
      if (inPath.includes(name)) url = url.replace(new RegExp(`:${name}(?!\\w)`), () => encodeURIComponent(input.value));
      else rest.push([name, type, input.value]);
    }
    const options = { method };
    if (method === "GET" || method === "DELETE") {
      if (rest.length) url += `?${new URLSearchParams(rest.map(([name, , value]) => [name, value]))}`;
    } else {
      options.headers = { "Content-Type": "application/json" };
      options.body = JSON.stringify(Object.fromEntries(rest.map(([name, type, value]) => [name, read(type, value)])));
    }
    const started = performance.now();
    try {
      const res = await fetch(url, options);
      const text = await res.text();
      const ms = Math.round(performance.now() - started);
      answer.replaceChildren(
        el("p", { className: res.ok ? "good" : "bad" }, `${res.status} ${res.statusText} in ${ms} ms`),
        el("code", {}, `${method} ${url}`),
        el("pre", {}, pretty(text)));
    } catch (err) {
      answer.replaceChildren(el("p", { className: "bad" }, err.message));
    }
  };
  return el("details", {},
    el("summary", {}, el("span", { className: "method" }, method), el("code", {}, path), " ", el("span", { className: "soft" }, action.name)),
    el("form", { onsubmit: send }, ...inputs.map(({ label, input }) => el("label", {}, label, input)),
      el("button", { className: "go" }, "Try")),
    answer);
}

// Text goes as it is; a number, a boolean, a list or an object as the JSON it is written in.
function read(type, value) {
  if (type === "string") return value;
  try { return JSON.parse(value); } catch { return value; }
}

function pretty(text) {
  try { return JSON.stringify(JSON.parse(text), null, 2); } catch { return text; }
}

function table(head, rows) {
  return el("div", { className: "scroll" }, el("table", {},
    el("thead", {}, el("tr", {}, ...head.map((h) => el("th", {}, h)))),
    el("tbody", {}, ...rows.map((row) => el("tr", {}, ...row.map((cell) => el("td", {}, cell ?? "")))))));
}

const status = (up) => el("span", { className: up ? "good" : "bad" }, up ? "Online" : "Offline");

async function nodes() {
  const list = (await info("nodes")).sort((a, b) => a.id.localeCompare(b.id));
  return [el("h1", {}, "Nodes"), table(["Node ID", "Client", "Address", "Host", "Status", "CPU"], list.map((n) => [
    n.id + (n.local ? " (this one)" : ""),
    `${n.client?.type ?? ""} ${n.client?.version ?? ""}`,
    n.ipList?.[0], n.hostname, status(n.available),
    n.cpu == null ? "" : `${Math.round(n.cpu)}%`,
  ]))];
}

async function services() {
  const list = (await info("services?withActions=true&skipInternal=true")).sort((a, b) => a.fullName.localeCompare(b.fullName));
  return [el("h1", {}, "Services"), ...list.flatMap((s) => [
    el("h2", {}, s.fullName, " ", el("span", { className: "soft" }, s.nodes.join(", "))),
    table(["Action", "Params", "REST", "Cached"], Object.values(s.actions).map((a) => [
      a.name,
      Object.keys(a.params || {}).filter((k) => !k.startsWith("$")).join(", "),
      endpoints(s, a).map((e) => `${e.method} ${e.path}`).join(", "),
      a.cache ? "Yes" : "",
    ])),
  ])];
}

function current() {
  const name = decodeURIComponent(location.hash.slice(1));
  return Object.hasOwn(tabs, name) ? name : "Home";
}

addEventListener("hashchange", () => show(current()));
// The nodes come and go; the other tabs keep what is typed and open.
setInterval(() => { if (current() === "Nodes") show("Nodes"); }, 3000);
show(current());
