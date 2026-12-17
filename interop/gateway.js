// Runs moleculer-web next to the Rust gateway (crates/moleculer-rs/examples/gateway.rs) with
// the same routes, sends both the same requests and fails if any answer differs.
// Driven by run.sh: `node gateway.js <nats-url> <js-port> <rust-port>`.

const { ServiceBroker, Errors } = require("moleculer");
const ApiGateway = require("moleculer-web");

const [url = "nats://127.0.0.1:4222", jsPort = "3100", rustPort = "3101"] = process.argv.slice(2);

// Keep in step with `routes()` in gateway.rs.
const routes = [
	{
		path: "/api",
		mappingPolicy: "all",
		whitelist: ["gw.*"],
		aliases: {
			"GET hi": "gw.hello",
			"POST add": "gw.add",
			"REST items": "gw",
			"GET items/:id/raw": "gw.echo"
		},
		cors: { origin: "*", methods: ["GET", "POST"], exposedHeaders: ["X-Custom"], maxAge: 60 },
		bodyParsers: { json: true, urlencoded: { extended: true } }
	},
	{ path: "/strict", mappingPolicy: "restrict", aliases: { "GET ping": "gw.hello" } },
	{ path: "/limited", whitelist: ["gw.hello"], rateLimit: { window: 60000, limit: 2, headers: true } },
	{ path: "/plain", mergeParams: false, bodyParsers: { json: true } }
];

const broker = new ServiceBroker({ nodeID: "js-gw", transporter: url, logLevel: "warn" });
broker.createService({ name: "api", mixins: [ApiGateway], settings: { port: Number(jsPort), ip: "127.0.0.1", routes } });
broker.createService({
	name: "gw",
	actions: {
		hello: () => "Hello",
		add: ctx => Number(ctx.params.a) + Number(ctx.params.b),
		list: () => [{ id: 1 }, { id: 2 }],
		get: ctx => ({ id: ctx.params.id }),
		create: ctx => ctx.params,
		update: ctx => ctx.params,
		remove: ctx => ({ removed: ctx.params.id }),
		echo: ctx => ctx.params,
		nothing: () => null,
		num: () => 42,
		bool: () => true,
		buf: () => Buffer.from("hi"),
		status(ctx) {
			ctx.meta.$statusCode = 201;
			ctx.meta.$responseHeaders = { "X-Custom": "1" };
			return { ok: true };
		},
		redirect(ctx) {
			ctx.meta.$statusCode = 302;
			ctx.meta.$location = "/api/hi";
			return null;
		},
		typed(ctx) {
			ctx.meta.$responseType = "text/csv";
			return "a,b";
		},
		fail() {
			throw new Errors.MoleculerClientError("Nope", 418, "TEAPOT", { why: "test" });
		},
		crash() {
			throw new Error("Boom");
		},
		checked: { params: { name: "string|min:3" }, handler: ctx => ctx.params.name }
	}
});
broker.createService({ name: "other", actions: { act: () => "hidden" } });

const cases = [
	["GET", "/api/hi"],
	["POST", "/api/add", { json: { a: 1, b: 2 } }],
	["GET", "/api/items"],
	["GET", "/api/items/5?x=1"],
	["POST", "/api/items", { json: { name: "a" } }],
	["PUT", "/api/items/5", { json: { name: "b" } }],
	["PATCH", "/api/items/5", { json: { name: "c" } }],
	["DELETE", "/api/items/5"],
	["GET", "/api/items/7/raw?y=2"],
	["GET", "/api/gw/echo?a=1&b=2"],
	["POST", "/api/gw/echo?q=1", { form: "a=1&b=x&c[d]=2" }],
	["POST", "/api/gw/echo?a=query", { json: { a: "body", n: 1 } }],
	["GET", "/api/gw/nothing"],
	["GET", "/api/gw/num"],
	["GET", "/api/gw/bool"],
	["GET", "/api/gw/buf"],
	["GET", "/api/gw/status"],
	["GET", "/api/gw/redirect"],
	["GET", "/api/gw/typed"],
	["GET", "/api/gw/fail"],
	["GET", "/api/gw/crash"],
	["GET", "/api/gw/missing"],
	["GET", "/api/gw/checked?name=ab"],
	["GET", "/api/gw/checked?name=abc"],
	["GET", "/api/other/act"],
	["GET", "/strict/ping"],
	["GET", "/strict/gw/hello"],
	["GET", "/nope"],
	// The text of a JSON.parse error depends on the V8 version: only that field is not compared.
	["POST", "/api/add", { raw: "{bad json", type: "application/json", ignore: ["message"] }],
	["GET", "/api/hi", { headers: { Origin: "http://a.test" } }],
	["OPTIONS", "/api/hi", { headers: { Origin: "http://a.test", "Access-Control-Request-Method": "POST" } }],
	["GET", "/limited/gw/hello"],
	["GET", "/limited/gw/hello"],
	["GET", "/limited/gw/hello"],
	["POST", "/plain/gw/echo?a=1", { json: { b: 2 } }]
];

const kept = ["content-type", "location", "x-custom", "x-rate-limit-limit", "x-rate-limit-remaining"];
const isCors = h => h.startsWith("access-control-");

async function send(port, [method, path, opts = {}]) {
	const headers = { ...(opts.headers || {}) };
	let body;
	if (opts.json) [body, headers["Content-Type"]] = [JSON.stringify(opts.json), "application/json"];
	if (opts.form) [body, headers["Content-Type"]] = [opts.form, "application/x-www-form-urlencoded"];
	if (opts.raw) [body, headers["Content-Type"]] = [opts.raw, opts.type];
	const res = await fetch(`http://127.0.0.1:${port}${path}`, { method, headers, body, redirect: "manual" });
	const picked = {};
	for (const [k, v] of res.headers) if (kept.includes(k) || isCors(k)) picked[k] = v;
	const text = await res.text();
	let parsed = text;
	try {
		parsed = JSON.parse(text);
	} catch {
		// Not JSON: compare the text.
	}
	return { status: res.status, headers: picked, body: parsed };
}

// Compares with sorted keys, so objects match whatever their key order. `nodeID` is left out:
// errors carry the calling node's ID, and the two gateways are different nodes.
const canon = (v, ignore = []) =>
	JSON.stringify(v, (k, x) =>
		x && typeof x === "object" && !Array.isArray(x)
			? Object.fromEntries(Object.entries(x).filter(([key]) => key !== "nodeID" && !ignore.includes(key)).sort())
			: x
	);

(async () => {
	await broker.start();
	await broker.waitForServices(["rust-api"], 15000);
	let failures = 0;
	for (const c of cases) {
		const [js, rust] = [await send(jsPort, c), await send(rustPort, c)];
		const ignore = (c[2] && c[2].ignore) || [];
		const same = canon(js, ignore) === canon(rust, ignore);
		if (!same) failures++;
		console.log(`${same ? "PASS" : "FAIL"} [gateway] ${c[0]} ${c[1]}${same ? "" : `\n  js:   ${canon(js)}\n  rust: ${canon(rust)}`}`);
	}
	await broker.call("$node.health", {}, { nodeID: "rust-gw" }).catch(() => null);
	await broker.broadcast("gateway.done");
	await new Promise(resolve => setTimeout(resolve, 300));
	await broker.stop();
	process.exit(failures ? 1 : 0);
})().catch(err => {
	console.log("FAIL [gateway]", err);
	process.exit(1);
});
