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

function svg(tag, attrs, ...children) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attrs)) node.setAttribute(name, value);
  node.append(...children);
  return node;
}

const section = (...children) => el("section", {}, el("div", { className: "wrap" }, ...children));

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
    content = [section(
      el("h1", {}, "No information about this project"),
      el("p", {}, "This page shows it only in a debug build (cargo run) that is opened on the same machine, at http://localhost and the port."),
      el("p", { className: "soft" }, `${NODE}: ${err.message}`),
    )];
  }
  if (current() === name) page.replaceChildren(...content);
}

const allServices = async () => (await info("services?withActions=true&skipInternal=true"))
  // The gateway comes after the services of the project.
  .sort((a, b) => ("api.rest" in a.actions) - ("api.rest" in b.actions) || a.fullName.localeCompare(b.fullName));

const count = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;

async function home() {
  const [o, list, everyNode] = await Promise.all([info("options"), allServices(), info("nodes")]);
  const actions = list.flatMap((s) => Object.values(s.actions));
  const onOff = (part) => (part && part.enabled ? ["On", "on"] : ["Off", "off"]);
  const set = (value, none) => (value ? [String(value), ""] : [none, "off"]);
  // The name, the value and the environment variable that changes it.
  const groups = {
    Cluster: [
      ["Node ID", [o.nodeID, ""], "NODEID=node-1"],
      ["Transporter", set(o.transporter, "None, one process"), "TRANSPORTER=nats://127.0.0.1:4222"],
      ["Namespace", set(o.namespace, "Not set"), "NAMESPACE=dev"],
      ["Serializer", [o.serializer || "JSON", ""], "SERIALIZER=JSON"],
      ["Balancing", [o.registry.strategy, ""], "REGISTRY_STRATEGY=Random"],
    ],
    "Calls and cache": [
      ["Cache", set(o.cacher, "Off"), "CACHER=Memory"],
      ["Timeout", set(o.requestTimeout && `${o.requestTimeout} ms`, "None"), "REQUESTTIMEOUT=5000"],
      ["Retries", onOff(o.retryPolicy), "RETRYPOLICY_ENABLED=true"],
      ["Circuit breaker", onOff(o.circuitBreaker), "CIRCUITBREAKER_ENABLED=true"],
      ["Bulkhead", onOff(o.bulkhead), "BULKHEAD_ENABLED=true"],
    ],
    "What it reports": [
      ["Metrics", onOff(o.metrics), "METRICS_ENABLED=true"],
      ["Tracing", onOff(o.tracing), "TRACING_ENABLED=true"],
      ["Log level", set(o.logLevel, "Off"), "LOGLEVEL=debug"],
    ],
  };
  const row = ([name, [value, state], variable]) =>
    el("div", {}, el("dt", {}, name), el("dd", { className: state }, value), el("code", {}, variable));
  const next = [
    ["Add an action", "Write a method in ", "src/main.rs", " and restart. It shows up here."],
    ["Change this page", "It is three files in ", "public", ". Edit or delete them."],
    ["Run it as a cluster", "Start it twice with the same ", "TRANSPORTER", " and another PORT."],
  ];
  return [
    el("div", { className: "hero" }, el("div", { className: "wrap" },
      el("div", {},
        el("h1", {}, "Your project is running"),
        el("p", {}, `${count(list.length, "service")} and ${count(actions.length, "action")} on ${count(everyNode.filter((n) => n.available).length, "node")}.`),
        hello(list)),
      el("div", {}, molecule(o.nodeID, list),
        list.length > DRAWN ? el("p", { className: "more" }, el("a", { href: "#Services" }, `${list.length - DRAWN} more`)) : null))),
    section(
      el("p", { className: "lead" }, "To change a setting, start the project with the variable under its name, for example ", el("code", {}, "LOGLEVEL=debug cargo run"), "."),
      el("div", { className: "groups" }, ...Object.entries(groups).map(([name, rows]) =>
        el("div", {}, el("h2", {}, name), el("dl", {}, ...rows.map(row))))),
      el("details", { className: "all" }, el("summary", {}, "All the options as JSON"),
        el("div", { className: "inside" }, el("pre", {}, JSON.stringify(o, null, 2))))),
    el("section", { className: "next" }, el("div", { className: "wrap groups" }, ...next.map(([title, before, code, after]) =>
      el("div", {}, el("h2", {}, title), el("p", {}, before, el("code", {}, code), after))))),
  ];
}

// Calls the sample `greeter.welcome`; nothing once that action is gone.
function hello(list) {
  const greeter = list.find((s) => s.fullName === "greeter");
  const action = greeter && greeter.actions["greeter.welcome"];
  const route = action && endpoints(greeter, action)[0];
  if (!route) return null;
  const input = el("input", { id: "name", placeholder: "Your name", ariaLabel: "Your name", required: true, autocomplete: "off" });
  const said = el("p", { className: "said", ariaLive: "polite" });
  const send = async (event) => {
    event.preventDefault();
    try {
      const res = await fetch(route.path.replace(":name", () => encodeURIComponent(input.value)));
      const body = await res.json();
      said.textContent = typeof body === "string" ? body : body.message;
    } catch (err) {
      said.textContent = err.message;
    }
  };
  return el("div", {}, el("form", { className: "hello", onsubmit: send }, input, el("button", {}, "Call greeter")), said);
}

// How many services the drawing has room for.
const DRAWN = 6;

// The node with its services around it: hollow when only another node has it. The actions of each
// are dots, which a drawing with many services has no room for.
function molecule(nodeID, list) {
  const [cx, cy] = [0, 0];
  const shown = list.slice(0, DRAWN);
  // The corners of the drawing, so that it fills its place however few services there are.
  const box = [-60, -60, 60, 60];
  const reach = (x, y, r) => [x - r, y - r, x + r, y + r].forEach((v, i) => { box[i] = i < 2 ? Math.min(box[i], v) : Math.max(box[i], v); });
  const bonds = [];
  const atoms = [];
  const line = (x1, y1, x2, y2, name) => bonds.push(svg("line", { x1, y1, x2, y2, class: name }));
  shown.forEach((service, i) => {
    const angle = -0.6 + (i * 2 * Math.PI) / shown.length;
    const [x, y] = [cx + 142 * Math.cos(angle), cy + 104 * Math.sin(angle)];
    const far = service.nodes.includes(nodeID) ? "" : " far";
    line(cx, cy, x, y, "bond");
    reach(x, y, 48);
    const actions = shown.length > 4 ? [] : Object.keys(service.actions).slice(0, 7);
    actions.forEach((name, k) => {
      const at = angle + (k - (actions.length - 1) / 2) * 0.62;
      const [ax, ay] = [x + 74 * Math.cos(at), y + 74 * Math.sin(at)];
      line(x, y, ax, ay, "bond thin");
      reach(ax, ay, 12);
      atoms.push(svg("circle", { cx: ax, cy: ay, r: 9, class: "dot" }, svg("title", {}, name)));
    });
    const label = service.fullName.length > 10 ? `${service.fullName.slice(0, 9)}…` : service.fullName;
    atoms.push(svg("circle", { cx: x, cy: y, r: 44, class: `atom${far}` }, svg("title", {}, service.fullName)),
      svg("text", { x, y, class: `name${far}` }, label));
  });
  const text = `This node and its services: ${shown.map((s) => s.fullName).join(", ")}`;
  const [left, top, right, bottom] = box;
  return svg("svg", { viewBox: [left, top, right - left, bottom - top].join(" "), role: "img", "aria-label": text }, ...bonds, ...atoms,
    svg("circle", { cx, cy, r: 50, class: "core" }, svg("title", {}, nodeID)), svg("text", { x: cx, y: cy, class: "name" }, "this node"));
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
  const blocks = (await allServices()).map((s) => [s, Object.values(s.actions).flatMap((a) => endpoints(s, a))
    .sort((a, b) => a.path.localeCompare(b.path))]).filter(([, list]) => list.length);
  if (!blocks.length) {
    return [section(el("h1", {}, "REST API"), el("p", {}, "No action has a rest property yet: ", el("code", {}, '#[action(rest = "GET /hello")]')))];
  }
  return [section(el("h1", {}, "REST API"), ...blocks.map(([s, list]) =>
    el("div", { className: "block" }, el("h2", {}, s.fullName), ...list.map(operation))))];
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
  const answer = el("div", { className: "answer", ariaLive: "polite" });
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
    el("summary", {}, el("span", { className: `method ${method}` }, method), el("code", {}, path), el("span", { className: "soft" }, action.name)),
    el("div", { className: "inside" },
      el("form", { onsubmit: send }, ...inputs.map(({ label, input }) => el("label", {}, label, input)), el("button", {}, "Send")),
      answer));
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

// What a node runs. A Rust node that does not send `core` gives the version of an internal crate,
// which nobody installs: it is left out.
function runtime({ client, protocolVersion }) {
  const { type = "", version = "", langVersion = "", core } = client || {};
  const [kind, name, lang] = { rust: ["rust", `moleculer-rs ${core ? version : ""}`, "Rust "], nodejs: ["js", `Moleculer JS ${version}`, "Node.js "] }[type]
    || ["other", `${type || "Unknown"} ${version}`, ""];
  const about = [langVersion && lang + langVersion.replace(/^v/, ""), protocolVersion && `protocol v${protocolVersion}`];
  return { kind, name: name.trim(), about: about.filter(Boolean).join(", ") };
}

async function nodes() {
  const [list, running] = await Promise.all([info("nodes"), allServices()]);
  list.sort((a, b) => Number(b.local) - Number(a.local) || a.id.localeCompare(b.id));
  const rows = list.map((n) => {
    const { kind, name, about } = runtime(n);
    const own = running.filter((s) => s.nodes.includes(n.id)).map((s) => s.fullName);
    return [
      el("div", {}, n.id, n.local ? el("div", { className: "soft" }, "this node") : null),
      el("div", {}, el("span", { className: `kind ${kind}` }, name), el("div", { className: "soft" }, about)),
      own.join(", ") || "None",
      el("div", {}, n.hostname || "", el("div", { className: "soft" }, n.ipList?.[0] || "")),
      n.cpu == null ? "Not reported" : `${Math.round(n.cpu)}%`,
      status(n.available),
    ];
  });
  return [section(el("h1", {}, "Nodes"),
    el("p", { className: "lead" }, "Every Moleculer node on the same transporter and namespace is here, in Rust or in Node.js, and they call each other's actions."),
    table(["Node", "Runs on", "Services", "Host", "CPU", "Status"], rows))];
}

async function services() {
  return [section(el("h1", {}, "Services"), ...(await allServices()).map((s) => el("div", { className: "block" },
    el("h2", {}, s.fullName),
    table(["Action", "Params", "REST", "Cached"], Object.values(s.actions).map((a) => [
      a.name,
      Object.keys(a.params || {}).filter((k) => !k.startsWith("$")).join(", ") || "None",
      endpoints(s, a).map((e) => `${e.method} ${e.path}`).join(", ") || "None",
      a.cache ? "Yes" : "No",
    ])),
    el("p", { className: "soft" }, `On ${s.nodes.join(", ")}`))))];
}

function current() {
  const name = decodeURIComponent(location.hash.slice(1));
  return Object.hasOwn(tabs, name) ? name : "Home";
}

addEventListener("hashchange", () => show(current()));
// The nodes come and go; the other tabs keep what is typed and open.
setInterval(() => { if (current() === "Nodes") show("Nodes"); }, 3000);
show(current());
