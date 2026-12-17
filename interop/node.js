// Moleculer (Node.js) side of the interop check. Driven by run.sh.

const { ServiceBroker, Errors, Middlewares } = require("moleculer");
const Validator = require("fastest-validator");
const { PassThrough, Readable } = require("stream");

// JS_URL: the JS node's own URL when it differs from the Rust node's (AMQP 1.0 over TLS).
const url = process.env.JS_URL || process.argv[2] || "nats://127.0.0.1:4222";
const tcp = process.env.TRANSPORTER === "TCP";
const udp = process.env.TRANSPORTER === "TCP-UDP";
// With TLS_CA (also given to Node.js as NODE_EXTRA_CA_CERTS) Kafka needs TLS turned on per client.
const kafkaTls = process.env.TRANSPORTER === "Kafka" && process.env.TLS_CA;
const namespace = process.env.NAMESPACE || "";
const broker = new ServiceBroker({
	namespace,
	nodeID: "js-node",
	disableBalancer: !!process.env.DISABLE_BALANCER,
	registry: process.env.DISCOVERER ? { discoverer: process.env.DISCOVERER } : undefined,
	// The Redis discoverer reads the keys once per heartbeat: keep it short in tests.
	...(process.env.DISCOVERER ? { heartbeatInterval: 2, heartbeatTimeout: 6 } : {}),
	transporter: tcp
		? { type: "TCP", options: { udpDiscovery: false, port: 6101, urls: ["127.0.0.1:6100/rust-node"] } }
		: udp
			? { type: "TCP", options: { udpDiscovery: true, udpPort: 4455, port: 6101 } }
			: kafkaTls
				? {
						type: "Kafka",
						options: {
							bootstrapBrokers: [url.replace(/^(kafkas?|ssl):\/\//, "")],
							producer: { tls: {} },
							admin: { tls: {} },
							consumer: { tls: {} }
						}
					}
				: url,
	serializer: process.env.SERIALIZER || "JSON",
	middlewares: process.env.TRANSMIT
		? [
				Middlewares.Transmit.Compression({ method: "deflate", threshold: 0 }),
				Middlewares.Transmit.Encryption("0123456789abcdef0123456789abcdef", "aes-256-cbc", "fedcba9876543210")
		  ]
		: [],
	logLevel: "warn",
	requestTimeout: 5000
});

// With a namespace, a node in another namespace on the same server: both nodes must never see it.
const decoy =
	namespace &&
	new ServiceBroker({ namespace: `${namespace}-other`, nodeID: "decoy-node", transporter: url, logLevel: "warn" });
if (decoy) decoy.createService({ name: "js-math", actions: { add: () => "wrong namespace" } });

let failures = 0;
let metricsSeen = false;
let quirkSeen = null;
let flakyCalls = 0;
function check(name, ok, detail) {
	console.log(`${ok ? "PASS" : "FAIL"} [js] ${name}${ok ? "" : ": " + JSON.stringify(detail)}`);
	if (!ok) failures++;
}

const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

async function expectError(name, call, test) {
	try {
		check(name, false, await call());
	} catch (err) {
		check(name, test(err), err);
	}
}

broker.createService({
	name: "js-math",
	actions: {
		add: ctx => ctx.params.a + ctx.params.b,
		headers: ctx => ({ headers: ctx.headers, viaHook: ctx.meta.viaHook }),
		// Fails once; its own retry policy makes callers try again.
		flaky: {
			retryPolicy: { enabled: true, retries: 3, delay: 10 },
			handler() {
				if (flakyCalls++ === 0) throw new Errors.MoleculerRetryableError("flaky");
				return flakyCalls;
			}
		},
		meta(ctx) {
			ctx.meta.fromJs = true;
			return ctx.meta.user;
		},
		fail() {
			throw new Errors.MoleculerClientError("JS says no", 418, "JS_NO", { why: "test" });
		},
		// Only the JS node may call it: the Rust node must not register it.
		secret: { visibility: "protected", handler: () => "secret" },
		// Its timeout is published: callers on other nodes apply it.
		slow: {
			timeout: 50,
			async handler() {
				await delay(300);
				return "late";
			}
		},
		echo(ctx) {
			const out = new PassThrough();
			ctx.stream.on("data", chunk => out.write(Buffer.from(chunk.toString().toUpperCase())));
			ctx.stream.on("end", () => out.end());
			return out;
		}
	},
	events: {
		"$metrics.snapshot"(ctx) {
			if (ctx.nodeID !== "rust-node" || metricsSeen) return;
			metricsSeen = true;
			const req = ctx.params.find(m => m.name === "moleculer.request.total");
			check(
				"$metrics.snapshot from rust",
				Array.isArray(ctx.params) && req && req.type === "counter" && Array.isArray(req.values),
				ctx.params.slice(0, 2)
			);
		},
		"rust.ping"(ctx) {
			// A root emit's request ID is its context ID, made by the Rust uid_generator.
			check("event ID from rust uid_generator", String(ctx.requestID).startsWith("rs-"), ctx.requestID);
			check("event rust.ping received", ctx.params.from === "rust" && ctx.nodeID === "rust-node", ctx.params);
		},
		"quirk*"(ctx) {
			quirkSeen = ctx.eventName;
		},
		"rust.headers"(ctx) {
			check("event headers from rust", ctx.headers.h === "rs", ctx.headers);
		},
		"rust.broadcast"(ctx) {
			check("broadcast rust.broadcast received", ctx.eventType === "broadcast", ctx.eventType);
		}
	}
});

// Named as Moleculer names them: `js-plain` despite version 2, and a bare `js-bare-hi`.
broker.createService({ name: "js-plain", version: 2, settings: { $noVersionPrefix: true }, actions: { hi: () => "plain" } });
broker.createService({ name: "js-bare", settings: { $noServiceNamePrefix: true }, actions: { "js-bare-hi": () => "bare" } });

(async () => {
	if (decoy) await decoy.start();
	await broker.start();
	await broker.waitForServices(["rust-greeter", "rust-plain"], 10000);
	check("Rust $noVersionPrefix", (await broker.call("rust-plain.hi")) === "plain");
	check("Rust $noServiceNamePrefix", (await broker.call("rust-bare-hi")) === "bare");

	const hello = await broker.call("rust-greeter.hello");
	check("call rust-greeter.hello", hello === "Hello from Rust, called by js-node", hello);
	check("call rust-greeter.add", (await broker.call("rust-greeter.add", { a: 2, b: 3 })) === 5);

	if (process.env.SERIALIZER === "JSONExt") {
		const sent = {
			when: new Date(0),
			big: 42n,
			buf: Buffer.from("hi"),
			tags: new Set(["a"]),
			map: new Map([["k", 1]]),
			text: "[[not a type]]"
		};
		const got = await broker.call("rust-greeter.echo", sent);
		check(
			"JSONExt types read by rust",
			got.when === "1970-01-01T00:00:00.000Z" &&
				got.big === 42 &&
				got.buf.type === "Buffer" &&
				got.buf.data.join() === "104,105" &&
				got.tags[0] === "a" &&
				got.map.k === 1 &&
				got.text === "[[not a type]]",
			got
		);
	}

	const echoed = await broker.call("rust-greeter.headers", {}, { headers: { h: "js" } });
	check("headers to rust, locals from a hook", echoed.headers.h === "js" && echoed.local === true, echoed);
	await broker.waitForServices(["rust-typed"], 5000);
	check("retry by the Rust action's policy", (await broker.call("rust-greeter.once")) === 2);

	// The Rust validator must report what fastest-validator reports for the same schema.
	const typedSchema = {
		tags: { type: "record", value: "number" },
		pair: { type: "tuple", items: ["string", "number"] },
		mac: "mac",
		card: "luhn",
		price: "currency"
	};
	const bad = { tags: { a: "x" }, pair: ["a"], mac: "zz", card: "1234", price: "abc" };
	const wanted = new Validator().validate(bad, typedSchema).map(e => `${e.type}:${e.field}`).sort();
	await expectError("record, tuple, mac, luhn, currency as fastest-validator", () => broker.call("rust-typed.typed", bad), err =>
		err.name === "ValidationError" && JSON.stringify(err.data.map(e => `${e.type}:${e.field}`).sort()) === JSON.stringify(wanted)
	);
	const good = { tags: { a: 1 }, pair: ["a", 1], mac: "01:23:45:67:89:ab", card: "4532015112830366", price: "12.50" };
	check("valid typed params on rust", (await broker.call("rust-typed.typed", good)) === true);

	const p = broker.call("rust-greeter.status", {}, { meta: { user: "js" } });
	const status = await p;
	check("meta round trip", status.user === "js" && p.ctx.meta.$statusCode === 201, { status, meta: p.ctx.meta });

	await expectError("error from rust", () => broker.call("rust-greeter.fail"), err =>
		err.name === "MoleculerClientError" && err.code === 400 && err.type === "RUST_NO" && err.nodeID === "rust-node"
	);
	await expectError("validation error from rust", () => broker.call("rust-greeter.add", { a: "x" }), err =>
		err.name === "ValidationError" && err.code === 422
	);

	await expectError("params validation on rust", () => broker.call("rust-greeter.checked", { name: "ab" }), err =>
		err.name === "ValidationError" && err.data[0].type === "stringMin" && err.data[0].field === "name"
	);
	check("valid params on rust", (await broker.call("rust-greeter.checked", { name: "abc" })) === "abc");

	const pong = await broker.ping("rust-node", 2000);
	check("ping rust node", pong && pong.nodeID === "rust-node" && pong.elapsedTime >= 0, pong);
	const health = await broker.call("$node.health", {}, { nodeID: "rust-node" });
	check("$node.health on rust", health.client.type === "rust" && health.cpu.cores > 0 && health.process.pid > 0, health);
	const options = await broker.call("$node.options", {}, { nodeID: "rust-node" });
	check("$node.options on rust", options.nodeID === "rust-node", options);
	const greeter = broker.registry.getServiceList({}).find(s => s.name === "rust-greeter");
	check(
		"rust settings and metadata",
		greeter && greeter.settings.greeting === "hi" && !("secret" in greeter.settings) && greeter.metadata.lang === "rust",
		greeter
	);

	const upload = Readable.from([Buffer.from("ab"), Buffer.from("cd")], { objectMode: false });
	const uploaded = await broker.call("rust-greeter.upload", { name: "f" }, { stream: upload });
	check("stream to rust", uploaded.name === "f" && uploaded.size === 4 && uploaded.text === "abcd", uploaded);

	const download = await broker.call("rust-greeter.download");
	const parts = [];
	for await (const chunk of download) parts.push(chunk);
	check("stream from rust", Buffer.concat(parts).toString() === "xyz", parts.map(String));

	// The Rust node may not know js-math yet (over TCP it learns it on its first gossip round).
	for (let i = 0; i < 50; i++) {
		const seen = await broker.call("$node.services", { skipInternal: true }, { nodeID: "rust-node" });
		if (seen.some(s => s.name === "js-math")) break;
		await delay(200);
	}
	const chain = await broker.call("rust-greeter.chain");
	check("nested calls rust -> js", chain.sum === 42 && chain.user === "chain" && chain.fromJs === true, chain);

	const nodes = await broker.call("$node.list", {}, { nodeID: "rust-node" });
	check(
		"$node.list on rust",
		nodes.some(n => n.id === "rust-node" && n.local) && nodes.some(n => n.id === "js-node") && !nodes.some(n => n.id === "decoy-node"),
		nodes
	);
	if (decoy) {
		const leaked = [broker.registry.nodes.get("decoy-node"), decoy.registry.nodes.get("rust-node"), decoy.registry.nodes.get("js-node")];
		check("namespaces kept apart", leaked.every(n => !n), leaked.map(n => n && n.id));
	}
	const services = await broker.call("$node.services", { skipInternal: true, withActions: true }, { nodeID: "rust-node" });
	check("$node.services on rust", services.some(s => s.name === "rust-greeter" && s.actions["rust-greeter.add"]), services);

	const metrics = await broker.call("$node.metrics", { includes: "moleculer.request.*" }, { nodeID: "rust-node" });
	check(
		"$node.metrics on rust",
		metrics.length > 0 &&
			metrics.every(m => m.name.startsWith("moleculer.request.") && Array.isArray(m.labelNames)) &&
			metrics.some(m => m.name === "moleculer.request.total" && m.values.some(v => v.labels.action && v.value > 0)),
		metrics.map(m => m.name)
	);
	// Sent every 300 ms once the Rust node knows this service (over TCP, after a gossip round).
	for (let i = 0; i < 30 && !metricsSeen; i++) await delay(100);
	check("$metrics.snapshot from rust arrived", metricsSeen);

	await broker.waitForServices(["rust-late"], 5000);
	check("service added at run time", (await broker.call("rust-late.hi")) === "late");
	await broker.call("rust-greeter.drop_late");
	for (let i = 0; i < 30 && broker.registry.hasService("rust-late"); i++) await delay(100);
	check("service removed at run time", !broker.registry.hasService("rust-late"));

	const internal = broker.registry.getActionEndpoints("rust-greeter.internal");
	check("protected Rust action not registered", !internal || internal.count() === 0, internal && internal.count());
	check("protected JS action callable locally", (await broker.call("js-math.secret")) === "secret");

	const rustNode = broker.registry.nodes.get("rust-node");
	check("rust node info", rustNode && rustNode.client.type === "rust", rustNode && rustNode.client);
	check("rust node metadata", rustNode && rustNode.metadata.region === "test", rustNode && rustNode.metadata);
	await expectError("Rust action timeout from INFO", () => broker.call("rust-compat.slow"), err => err.name === "RequestTimeoutError");
	const propsList = broker.registry.getActionEndpoints("rust-compat.props");
	const props = propsList && propsList.endpoints[0] && propsList.endpoints[0].action;
	check("Rust custom action props", props && props.openapi && props.openapi.summary === "props", props);
	const [jsList, rsList] = await Promise.all([
		broker.call("$node.list"),
		broker.call("$node.list", {}, { nodeID: "rust-node" })
	]);
	const rsSelf = rsList.find(n => n.id === "rust-node") || {};
	const missingKeys = Object.keys(jsList.find(n => n.local)).filter(k => !(k in rsSelf));
	check("$node.list fields on rust", missingKeys.length === 0, missingKeys);
	const blob = await broker.call("rust-greeter.add", { a: 2, b: 3 }, { meta: { blob: Buffer.from("ab") } });
	check("binary meta to rust", blob === 5, blob);

	await broker.emit("js.hello", { from: "js" });
	await broker.emit("js.headers", {}, { headers: { h: "js" } });
	await broker.emit("js.checked", { n: "not a number" });
	await broker.emit("js.checked", { n: 1 });
	await delay(1000);
	// With transporter balancing the topic `EVENTB.<group>.quirk*` is literal, so the event never
	// arrives there between two JS nodes either.
	if (!process.env.DISABLE_BALANCER) check("utils.match quirk from rust", quirkSeen === "quirk.x", quirkSeen);
	await broker.emit("js.done", {});
	await delay(500);
	await broker.stop();
	if (decoy) await decoy.stop();
	process.exit(failures ? 1 : 0);
})().catch(err => {
	console.log("FAIL [js]", err);
	process.exit(1);
});
