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
    ["Change this page", "Its files are in ", "public", ". Edit or delete them."],
    ["Run it as a cluster", "Start it twice with the same ", "TRANSPORTER", " and another PORT."],
  ];
  return [
    el("div", { className: "hero" }, el("div", { className: "wrap" },
      el("div", { className: "intro" },
        el("h1", {}, "Your project is running"),
        el("p", {}, `${count(list.length, "service")} and ${count(actions.length, "action")} on ${count(everyNode.filter((n) => n.available).length, "node")}.`),
        hello(list)),
      cluster(o, list, everyNode))),
    section(
      el("p", { className: "lead" }, "To change a setting, start the project with the variable under its name, for example ", el("code", {}, "LOGLEVEL=debug cargo run"), "."),
      el("div", { className: "groups" }, ...Object.entries(groups).map(([name, rows]) =>
        el("div", { className: "card" }, el("h2", {}, name), el("dl", {}, ...rows.map(row))))),
      el("details", { className: "card all" }, el("summary", {}, "All the options as JSON"),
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

// What a node runs: the class of its dot, its Moleculer and its language.
const RUNTIMES = {
  rust: ["rust", "moleculer-rs", "Rust"],
  nodejs: ["js", "Moleculer JS", "Node.js"],
  python: ["python", "Moleculer for Python", "Python"],
};

function runtime({ client }) {
  const { type = "", version = "", langVersion = "", core } = client || {};
  const [kind, name, lang] = RUNTIMES[type] || ["", type || "Unknown", ""];
  // A Rust node that does not send `core` gives the version of an internal crate, which nobody
  // installs: it is left out.
  const known = type === "rust" && !core ? "" : version;
  return { kind, lang: lang || type || "Unknown", name: `${name} ${known}`.trim(), about: `${lang} ${langVersion.replace(/^v/, "")}`.trim() };
}

const byNode = (a, b) => Number(b.local) - Number(a.local) || Number(b.available) - Number(a.available) || a.id.localeCompare(b.id);

// The first `most` of a list, then how many are left out.
const some = (list, most, draw) => [...list.slice(0, most).map(draw), list.length > most ? el("span", { className: "chip" }, `${list.length - most} more`) : null];

// The cluster as it is now: the transporter, and each node with its services.
function cluster(o, list, everyNode) {
  const online = everyNode.filter((n) => n.available).sort(byNode);
  const most = 6;
  const node = (n) => {
    const { kind, lang } = runtime(n);
    const own = list.filter((s) => s.nodes.includes(n.id));
    return el("div", { className: `node${n.local ? " here" : ""}` },
      el("b", {}, n.id),
      el("span", { className: `runs ${kind}` }, n.local ? `${lang}, this node` : lang),
      el("div", { className: "chips" }, ...some(own, online.length > 1 ? 4 : 12, (s) => el("span", { className: "chip" }, s.fullName))));
  };
  return el("div", { className: "cluster" },
    el("div", { className: "bus" }, el("b", {}, o.transporter || "No transporter"), el("span", {}, o.transporter ? `${count(online.length, "node")} connected` : "One process")),
    el("div", { className: "node-grid" }, ...online.slice(0, most).map(node)),
    online.length > most ? el("a", { href: "#Nodes" }, `All ${online.length} nodes`) : null);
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
    el("div", { className: "card block" }, el("h2", {}, s.fullName), ...list.map(operation))))];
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

// A row is its cells, or `{ group, cells }` for the heading of the rows under it. On a phone each
// row is a block, and a cell shows the name of its column.
function table(head, rows) {
  const line = (row) => el("tr", { className: row.group ? "group" : "" }, ...(row.cells || row).map((cell, i) => {
    const td = el("td", {}, ...(cell === null ? [] : [cell]));
    td.dataset.label = head[i];
    return td;
  }));
  return el("div", { className: "card table" }, el("table", {},
    el("thead", {}, el("tr", {}, ...head.map((h) => el("th", {}, h)))),
    el("tbody", {}, ...rows.map(line))));
}

const status = (up) => el("span", { className: `status${up ? "" : " down"}` }, up ? "Online" : "Offline");
const two = (first, second) => el("div", {}, first, second ? el("div", { className: "soft" }, second) : null);

function cpu(value) {
  if (value === undefined || value === null) return el("span", { className: "soft" }, "Not sent");
  const percent = Math.round(value);
  return el("div", { className: "cpu" }, el("meter", { min: 0, max: 100, low: 60, high: 85, optimum: 0, value: percent, ariaLabel: "CPU" }), `${percent}%`);
}

async function nodes() {
  const [list, running] = await Promise.all([info("nodes"), allServices()]);
  // A node on macOS or Windows does not measure its CPU: no column when nobody sends it.
  const measured = list.some((n) => typeof n.cpu === "number");
  const rows = list.sort(byNode).map((n) => {
    const { kind, name, about } = runtime(n);
    return [
      two(el("b", {}, n.id), n.local ? "this node" : ""),
      two(el("span", { className: `runs ${kind}` }, name), about),
      n.protocolVersion ? el("span", { className: "chip" }, `v${n.protocolVersion}`) : null,
      two(n.ipList?.[0] || "", n.hostname),
      String(running.filter((s) => s.nodes.includes(n.id)).length),
      ...(measured ? [cpu(n.cpu)] : []),
      status(n.available),
    ];
  });
  const up = list.filter((n) => n.available).length;
  return [section(
    el("div", { className: "title" }, el("h1", {}, "Nodes"), el("p", {}, `${up} of ${list.length} online`)),
    table(["Node", "Runs on", "Protocol", "Address", "Services", ...(measured ? ["CPU"] : []), "Status"], rows),
    el("p", { className: "soft note" }, "Every Moleculer node on the same transporter and namespace is here, in any language, and they call each other's actions."))];
}

async function services() {
  const list = await allServices();
  const shown = el("div", {});
  const draw = (words) => {
    const rows = list.flatMap((s) => {
      const named = s.fullName.toLowerCase().includes(words);
      const actions = Object.values(s.actions).map((a) => [a, endpoints(s, a)])
        .filter(([a, rest]) => named || a.name.toLowerCase().includes(words) || rest.some((e) => e.path.toLowerCase().includes(words)));
      if (!named && !actions.length) return [];
      return [
        { group: true, cells: [s.fullName, null, null, el("div", { className: "chips" }, ...some(s.nodes, 3, (id) => el("span", { className: "chip" }, id))), status(s.nodes.length > 0)] },
        ...actions.map(([a, rest]) => [
          el("div", {}, a.name, a.cache ? el("span", { className: "chip" }, "cached") : null),
          rest.length ? el("div", {}, ...rest.map((e) => el("div", { className: "rest" }, el("span", { className: `method ${e.method}` }, e.method), el("code", {}, e.path)))) : null,
          Object.keys(a.params || {}).filter((k) => !k.startsWith("$")).join(", ") || null,
          null,
          null,
        ]),
      ];
    });
    shown.replaceChildren(rows.length ? table(["Service and action", "REST", "Params", "Runs on", "Status"], rows) : el("p", {}, "No service, action or path has these letters."));
  };
  const search = el("input", { type: "search", placeholder: "Find a service or action", ariaLabel: "Find a service or action", oninput: () => draw(search.value.trim().toLowerCase()) });
  draw("");
  const actions = list.reduce((n, s) => n + Object.keys(s.actions).length, 0);
  return [section(
    el("div", { className: "title" }, el("h1", {}, "Services"), el("p", {}, `${count(list.length, "service")}, ${count(actions, "action")}`), search),
    shown)];
}

function current() {
  const name = decodeURIComponent(location.hash.slice(1));
  return Object.hasOwn(tabs, name) ? name : "Home";
}

addEventListener("hashchange", () => show(current()));
// The nodes come and go; the other tabs keep what is typed and open.
setInterval(() => { if (current() === "Nodes") show("Nodes"); }, 3000);
show(current());
