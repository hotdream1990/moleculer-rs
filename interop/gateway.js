// Runs moleculer-web next to the Rust gateway (crates/moleculer-rs/examples/gateway.rs) with
// the same routes, sends both the same requests and fails if any answer differs.
// Driven by run.sh: `node gateway.js <nats-url> <js-port> <rust-port>`.

const zlib = require("zlib");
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
			"GET items/:id/raw": "gw.echo",
			"PUT upload": "stream:gw.upload",
			"POST upload": "multipart:gw.upload",
			// A function alias; gateway.rs answers it with a closure.
			"GET fn"(req, res) {
				this.sendResponse(req, res, { fn: true, url: req.url });
			}
		},
		cors: { origin: "*", methods: ["GET", "POST"], exposedHeaders: ["X-Custom"], maxAge: 60 },
		bodyParsers: { json: true, urlencoded: { extended: true } }
	},
	{ path: "/strict", mappingPolicy: "restrict", aliases: { "GET ping": "gw.hello" } },
	{ path: "/limited", whitelist: ["gw.hello"], rateLimit: { window: 60000, limit: 2, headers: true } },
	{ path: "/plain", mergeParams: false, bodyParsers: { json: true } },
	// No urlencoded body parser here, so busboy reads urlencoded forms itself.
	{ path: "/form", aliases: { "POST upload": "multipart:gw.upload" }, busboyConfig: { empty: true } },
	// Routes from the `rest` property of actions, JS ones and Rust ones.
	{ path: "/auto", whitelist: ["auto.*", "autors.*"], autoAliases: true },
	{ path: "/tagged", whitelist: ["gw.*"], etag: true },
	{
		path: "/limits",
		aliases: { "POST upload": "multipart:gw.upload" },
		busboyConfig: { limits: { files: 1, fileSize: 5, fields: 1 } }
	}
];

const broker = new ServiceBroker({ nodeID: "js-gw", transporter: url, logLevel: "warn" });
// Static files from the same folder for both gateways (run.sh runs both in interop/).
const assets = { folder: "gateway-assets" };
broker.createService({ name: "api", mixins: [ApiGateway], settings: { port: Number(jsPort), ip: "127.0.0.1", routes, assets } });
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
		checked: { params: { name: "string|min:3" }, handler: ctx => ctx.params.name },
		// Reads the uploaded stream, if any, and answers with it and the params it got.
		async upload(ctx) {
			const chunks = [];
			if (ctx.stream) for await (const chunk of ctx.stream) chunks.push(chunk);
			return { text: Buffer.concat(chunks).toString(), params: ctx.params };
		}
	}
});
broker.createService({ name: "other", actions: { act: () => "hidden" } });
broker.createService({
	name: "auto",
	settings: { rest: "/auto-svc" },
	actions: {
		list: { rest: "GET /", handler: () => ["a"] },
		get: { rest: "GET /:id", handler: ctx => ({ id: ctx.params.id }) },
		multi: { rest: ["GET /m1", "POST /m2"], handler: ctx => ctx.params },
		obj: { rest: { method: "PUT", path: "/obj" }, handler: ctx => ctx.params },
		plain: () => "no rest"
	}
});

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
	["POST", "/plain/gw/echo?a=1", { json: { b: 2 } }],
	["PUT", "/api/upload?name=x", { raw: "hello stream", type: "application/octet-stream" }],
	["POST", "/api/upload?q=1", { multipart: [["title", "t"], ["a", "aaa", "a.txt"], ["b", "bbbb", "b.txt"]] }],
	["POST", "/api/upload", { multipart: [["only", "field"]] }],
	["POST", "/api/upload", { form: "a=1&b=2" }],
	["POST", "/form/upload?q=1", { form: "a=1&b=x+y%21&a=2" }],
	["POST", "/form/upload", { multipart: [["only", "field"]] }],
	["POST", "/form/upload", { form: "" }],
	["POST", "/form/upload", { form: `${"k".repeat(120)}=v&a[1]=x&a[0]=y` }],
	["GET", "/api/gw/echo?a[1]=x&a[0]=y&b[2]=z"],
	["POST", "/limits/upload", { multipart: [["f1", "x"], ["f2", "y"], ["a", "abc", "a.txt"], ["b", "bb", "b.txt"]] }],
	["POST", "/limits/upload", { multipart: [["a", "toolongcontent", "a.txt"]] }],
	["GET", "/"],
	["GET", "/index.html"],
	["GET", "/app.css"],
	["HEAD", "/app.css"],
	["GET", "/sub/data.json"],
	["GET", "/sub/"],
	["GET", "/../package.json"],
	["GET", "/missing.txt"],
	["GET", "/api/fn?x=1"],
	["GET", "/auto/auto-svc"],
	["GET", "/auto/auto-svc/5"],
	["GET", "/auto/auto-svc/m1?x=1"],
	["POST", "/auto/auto-svc/m2", { json: { y: 2 } }],
	["PUT", "/auto/auto-svc/obj", { json: { z: 3 } }],
	["GET", "/auto/auto/plain"],
	["GET", "/auto/rs/hi"],
	["GET", "/tagged/gw/hello"],
	["GET", "/tagged/gw/hello", { revalidate: true }],
	["POST", "/api/gw/echo", { raw: zlib.gzipSync(JSON.stringify({ zipped: "gzip" })), type: "application/json", headers: { "Content-Encoding": "gzip" } }],
	["POST", "/api/gw/echo", { raw: zlib.deflateSync(JSON.stringify({ zipped: "deflate" })), type: "application/json", headers: { "Content-Encoding": "deflate" } }],
	["POST", "/api/gw/echo", { raw: zlib.brotliCompressSync(JSON.stringify({ zipped: "br" })), type: "application/json", headers: { "Content-Encoding": "br" } }],
	["POST", "/api/gw/echo", { raw: zlib.zstdCompressSync(JSON.stringify({ zipped: "zstd" })), type: "application/json", headers: { "Content-Encoding": "zstd" } }],
	["POST", "/api/gw/echo", { raw: "not brotli", type: "application/json", headers: { "Content-Encoding": "br" } }],
	["POST", "/api/gw/echo", { raw: "not zstd", type: "application/json", headers: { "Content-Encoding": "zstd" } }],
	// qs 6.17 as moleculer-web runs it on a query string and on a urlencoded body
	["GET", "/api/gw/echo?a[][b]=1&a[0][c]=2&x[y]=1&x=2&[]=3"],
	["GET", "/api/gw/echo?a[b]=1&a=2&c[]=1&c[]=2&c[3]=4&d[21]=1&d=2"],
	["POST", "/api/gw/echo", { form: "a[][b]=1&a[][b]=2&c=%E4%B8%AD&constructor=1&e[__proto__]=1" }],
	["POST", "/api/gw/echo", { raw: "a=%E4%B8%AD&b=%e9", type: "application/x-www-form-urlencoded; charset=iso-8859-1" }],
	// `__proto__` of a body is not one of the params
	["POST", "/api/gw/echo", { raw: '{"__proto__":{"x":1},"a":1}', type: "application/json" }],
	// names in UTF-8, as browsers send them
	["POST", "/api/upload", { multipart: [["フォト", "x", "写真.jpg"], ["t", "値"], ["__proto__", "p"]] }],
	// a route that matched but did not answer hands the rest of the URL to the static files
	["GET", "/api/"],
	["GET", "/api"],
	["GET", "/strict/app.css"],
	// ranges as range-parser 1.3 reads them
	["GET", "/app.css", { headers: { Range: "bytes=1--2" } }],
	["GET", "/app.css", { headers: { Range: "bytes=" } }],
	["GET", "/app.css", { headers: { Range: "bytes=2-3" } }]
];

const kept = ["content-type", "location", "x-custom", "x-rate-limit-limit", "x-rate-limit-remaining", "etag"];
const isCors = h => h.startsWith("access-control-");

async function send(port, [method, path, opts = {}]) {
	// `revalidate`: ask again with the ETag of a first answer, expecting 304.
	if (opts.revalidate) {
		const first = await fetch(`http://127.0.0.1:${port}${path}`);
		await first.text();
		// fetch adds `Cache-Control: no-cache` to conditional requests unless one is set, and
		// no-cache is never fresh.
		opts = { headers: { "If-None-Match": first.headers.get("etag") || "", "Cache-Control": "max-age=0" } };
	}
	const headers = { ...(opts.headers || {}) };
	let body;
	if (opts.json) [body, headers["Content-Type"]] = [JSON.stringify(opts.json), "application/json"];
	if (opts.form) [body, headers["Content-Type"]] = [opts.form, "application/x-www-form-urlencoded"];
	if (opts.raw) [body, headers["Content-Type"]] = [opts.raw, opts.type];
	if (opts.multipart) {
		body = new FormData();
		for (const [name, value, file] of opts.multipart) {
			if (file) body.append(name, new Blob([value], { type: "text/plain" }), file);
			else body.append(name, value);
		}
	}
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
	await broker.waitForServices(["rust-api", "autors"], 15000);
	// autoAliases are rebuilt a debounce after the services change, and the Rust gateway learns the
	// Node.js services from their INFO: wait until both gateways answer 200 on a route of each kind
	// (a Rust service, a Node.js action, the autoAliases of a Node.js service). Slow runners need it.
	const probes = ["/auto/rs/hi", "/api/hi", "/auto/auto-svc"];
	for (let i = 0; i < 150; i++) {
		const ready = await Promise.all(
			probes.flatMap(path => [jsPort, rustPort].map(p => fetch(`http://127.0.0.1:${p}${path}`).then(r => r.status).catch(() => 0)))
		);
		if (ready.every(s => s === 200)) break;
		await new Promise(resolve => setTimeout(resolve, 100));
	}
	let failures = 0;
	for (const c of cases) {
		const [js, rust] = [await send(jsPort, c), await send(rustPort, c)];
		const ignore = (c[2] && c[2].ignore) || [];
		const same = canon(js, ignore) === canon(rust, ignore);
		if (!same) failures++;
		console.log(`${same ? "PASS" : "FAIL"} [gateway] ${c[0]} ${c[1]}${same ? "" : `\n  js:   ${canon(js)}\n  rust: ${canon(rust)}`}`);
		// SHOW=1 prints each answer, to see what was compared.
		if (process.env.SHOW && same) console.log(`  ${canon(rust).slice(0, 220)}`);
	}
	// listAliases of both gateways must list the same routes.
	const aliases = async name => {
		const list = await broker.call(`${name}.listAliases`).catch(err => ({ error: err.message }));
		return Array.isArray(list) ? list.map(a => `${a.methods} ${a.fullPath} ${a.actionName || ""}`).sort() : list;
	};
	const [jsAliases, rustAliases] = [await aliases("api"), await aliases("rust-api")];
	const sameAliases = canon(jsAliases) === canon(rustAliases);
	if (!sameAliases) failures++;
	console.log(`${sameAliases ? "PASS" : "FAIL"} [gateway] listAliases${sameAliases ? "" : `\n  js:   ${canon(jsAliases)}\n  rust: ${canon(rustAliases)}`}`);
	await broker.broadcast("gateway.done");
	await new Promise(resolve => setTimeout(resolve, 300));
	await broker.stop();
	process.exit(failures ? 1 : 0);
})().catch(err => {
	console.log("FAIL [gateway]", err);
	process.exit(1);
});
