// Moleculer (Node.js) side of the interop check. Driven by run.sh.

// JS_MOLECULER: the directory of a Moleculer 0.14 install; the Rust node then speaks protocol version 4.
const v14 = !!process.env.JS_MOLECULER;
const { ServiceBroker, Errors, Middlewares, Strategies } = require(
	v14 ? require("path").join(process.env.JS_MOLECULER, "node_modules", "moleculer") : "moleculer"
);
const Validator = require("fastest-validator");
const { PassThrough, Readable } = require("stream");
const { isDeepStrictEqual } = require("util");

// JS_URL: the JS node's own URL when it differs from the Rust node's (AMQP 1.0 over TLS).
const url = process.env.JS_URL || process.argv[2] || "nats://127.0.0.1:4222";
const tcp = process.env.TRANSPORTER === "TCP";
const udp = process.env.TRANSPORTER === "TCP-UDP";
// With TLS_CA (also given to Node.js as NODE_EXTRA_CA_CERTS) Kafka needs TLS turned on per client.
const kafkaTls = process.env.TRANSPORTER === "Kafka" && process.env.TLS_CA;
// TLS_CLIENT_CERT and TLS_CLIENT_KEY: the PEM files a Redis TLS server asks the client for.
const redisClientTls =
	process.env.TRANSPORTER === "Redis" && process.env.TLS_CA && process.env.TLS_CLIENT_CERT && process.env.TLS_CLIENT_KEY;
const namespace = process.env.NAMESPACE || "";
const broker = new ServiceBroker({
	namespace,
	nodeID: "js-node",
	disableBalancer: !!process.env.DISABLE_BALANCER,
	transit: { disableVersionCheck: !!process.env.DISABLE_VERSION_CHECK },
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
				: redisClientTls
					? {
							type: "Redis",
							options: {
								host: new URL(url).hostname,
								port: Number(new URL(url).port),
								tls: {
									cert: require("fs").readFileSync(process.env.TLS_CLIENT_CERT),
									key: require("fs").readFileSync(process.env.TLS_CLIENT_KEY)
								}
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
	requestTimeout: 5000,
	// Sampling stays off but for the tracing check, which turns it on and reads the spans.
	tracing: { enabled: true, sampling: { rate: 0 }, exporter: { type: "Event", options: { interval: 0.2 } } }
});

// With a namespace, a node in another namespace on the same server: both nodes must never see it.
const decoy =
	namespace &&
	new ServiceBroker({ namespace: `${namespace}-other`, nodeID: "decoy-node", transporter: url, logLevel: "warn" });
if (decoy) decoy.createService({ name: "js-math", actions: { add: () => "wrong namespace" } });

let failures = 0;
let metricsSeen = false;
// The spans of both nodes while the tracing check runs.
let spanLog = null;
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
		throwObject() {
			throw { a: 1 };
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
			// 0.14 hands the request stream over as `ctx.params`.
			const input = v14 ? ctx.params : ctx.stream;
			input.on("data", chunk => out.write(Buffer.from(chunk.toString().toUpperCase())));
			input.on("end", () => out.end());
			return out;
		}
	},
	events: {
		"$tracing.spans"(ctx) {
			// As another node gets them: the JS node's own spans come by reference, with `undefined` keys.
			if (spanLog) spanLog.push(...wire(ctx.params).map(span => ({ ...span, from: ctx.nodeID })));
		},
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
			// Protocol version 4 has no headers.
			check("event headers from rust", v14 || ctx.headers.h === "rs", ctx.headers);
		},
		"rust.broadcast"(ctx) {
			check("broadcast rust.broadcast received", ctx.eventType === "broadcast", ctx.eventType);
		}
	}
});

// Named as Moleculer names them: `js-plain` despite version 2, and a bare `js-bare-hi`.
broker.createService({ name: "js-plain", version: 2, settings: { $noVersionPrefix: true }, actions: { hi: () => "plain" } });
broker.createService({ name: "js-bare", settings: { $noServiceNamePrefix: true }, actions: { "js-bare-hi": () => "bare" } });

// --- Parity checks: services that the Rust node calls or emits to, and what they saw ------------
const parity = { groups: { jsgrp: [], jsother: [] }, events: {} };
const grpEvent = group => ({
	group,
	handler: ctx => parity.groups[group].push({ n: ctx.params.n, type: ctx.eventType, groups: ctx.eventGroups })
});
broker.createService({ name: "js-grp-a", events: { "grp.js": grpEvent("jsgrp") } });
broker.createService({ name: "js-grp-b", events: { "grp.js": grpEvent("jsother") } });
const noteEvent = ctx => {
	const { eventType, eventGroups, level, caller, parentID, requestID, nodeID } = ctx;
	parity.events[ctx.eventName] = { eventType, eventGroups, level, caller, parentID, requestID, nodeID };
};
broker.createService({ name: "js-evt", events: { "ev.emit": noteEvent, "ev.broadcast": noteEvent, "ev.groups": noteEvent } });

// Two versions of one service: `v3.js-ver` and `beta.js-ver`.
broker.createService({ name: "js-ver", version: 3, actions: { hi: () => "v3" } });
broker.createService({ name: "js-ver", version: "beta", actions: { hi: () => "beta" } });

const seenBy = ctx => ({ id: ctx.id, level: ctx.level, parentID: ctx.parentID, caller: ctx.caller, requestID: ctx.requestID });
broker.createService({
	name: "js-feat",
	actions: {
		inspect: seenBy,
		async relay(ctx) {
			return { js: seenBy(ctx), rust: await ctx.call("rust-chain.inspect") };
		}
	}
});

// `rust-eq` in interop_parity/options.rs is defined with the same options: its `$node.*` items
// must get the same keys.
const eqBulkhead = { enabled: true, concurrency: 2, maxQueueSize: 3 };
broker.createService({
	name: "js-eq",
	settings: { a: 1 },
	metadata: { m: 1 },
	actions: {
		plain: () => 1,
		full: {
			params: { n: "number" },
			timeout: 1000,
			cache: false,
			visibility: "public",
			bulkhead: eqBulkhead,
			retryPolicy: { enabled: true, retries: 2, delay: 10, maxDelay: 1000, factor: 2 },
			circuitBreaker: { enabled: true, threshold: 0.5, windowTime: 60, minRequestCount: 20, halfOpenTime: 10000 },
			strategy: "Random",
			tracing: false,
			rest: "GET /eq/full",
			custom: { x: 1 },
			handler: () => 1
		}
	},
	events: {
		"js-eq.ev": {
			group: "g1",
			params: { n: "number" },
			bulkhead: eqBulkhead,
			strategy: "Random",
			tracing: false,
			handler() {}
		},
		"js-eq.ev2"() {}
	}
});

// `shared-eq` also runs on the Rust node, with another action: `$node.services` lists both.
broker.createService({ name: "shared-eq", actions: { fromJs: () => 1 } });

// A node with metrics on and no transporter: what `$node.metrics` answers there.
const metricsNode = new ServiceBroker({ nodeID: "js-metrics", logLevel: "error", metrics: { enabled: true } });
metricsNode.createService({ name: "js-metered", actions: { ok: () => 1, fail: () => { throw new Errors.MoleculerClientError("no", 400, "JS_NO"); } } });

// --- Parity checks -------------------------------------------------------------------------------
const same = isDeepStrictEqual;
const sorted = list => [...list].sort();
const keys = obj => Object.keys(obj || {}).sort();
// What a call over the transporter delivers: keys with an undefined value are gone.
const wire = value => JSON.parse(JSON.stringify(value));

// Differences between the key sets of two objects, as `label: only in js [..], only in rust [..]`.
function keyDiff(label, js, rs) {
	const [a, b] = [keys(js), keys(rs)];
	const only = [a.filter(k => !b.includes(k)), b.filter(k => !a.includes(k))];
	return only[0].length || only[1].length ? [`${label}: only in js ${only[0]}, only in rust ${only[1]}`] : [];
}

// The Rust node learns Node.js services at its own pace (over TCP, on a gossip round).
async function rustKnows(names) {
	for (let i = 0; i < 50; i++) {
		const seen = await broker.call("$node.services", { skipInternal: true }, { nodeID: "rust-node" });
		if (names.every(name => seen.some(s => s.fullName === name))) return true;
		await delay(200);
	}
	return false;
}

async function parityChecks() {
	const rustServices = ["rust-grp", "rust-grp-b", "rust-chain", "rust-err", "v2.rust-ver", "staging.rust-ver"];
	await broker.waitForServices([...rustServices, "rust-mixed", "rust-opt", "rust-eq"], 10000);
	const known = await rustKnows(["js-grp-a", "js-grp-b", "js-evt", "js-feat", "v3.js-ver", "beta.js-ver"]);
	check("Rust knows the parity services of node.js", known);
	await groupChecks();
	await chainChecks();
	await errorChecks();
	await versionChecks();
	await mixinChecks();
	await optionChecks();
	await listChecks();
	await metricsShapeChecks();
}

async function groupChecks() {
	// Node.js emits with groups; the Rust handlers have their own groups.
	const emits = [
		["grp.rust", 1, ["rustgrp"]],
		["grp.rust", 2, ["jsgrp"]],
		["grp.rust", 3, ["rustgrp", "rustother"]],
		["grp.rust", 4],
		["grp.def", 5, ["rust-grp"]],
		["grp.def", 6, ["rustgrp"]]
	];
	for (const [name, n, groups] of emits) await broker.emit(name, { n }, groups ? { groups } : undefined);
	await delay(500);
	const got = await broker.call("rust-grp.seen");
	const want = ["default:5", "rustgrp:1", "rustgrp:3", "rustgrp:4", "rustother:3", "rustother:4"];
	check("event groups: js emit reaches only the Rust handlers of its groups", same(sorted(got.map(e => `${e.group}:${e.n}`)), want), got);

	// Rust emits with groups; the JS handlers `jsgrp` and `jsother` listen to the same event.
	const p = broker.call("rust-grp.emit", {}, { requestID: "parity-req" });
	await p;
	await delay(500);
	const ns = group => sorted(parity.groups[group].map(e => e.n));
	const reached = { jsgrp: ns("jsgrp"), jsother: ns("jsother") };
	check(
		"event groups: rust emit reaches only the js handlers of its groups",
		same(reached, { jsgrp: [1, 3, 4], jsother: [2, 3, 4, 5] }),
		reached
	);
	const broadcast = parity.groups.jsother.find(e => e.n === 5);
	check("broadcast with groups: eventType and eventGroups", broadcast && broadcast.type === "broadcast" && same(broadcast.groups, ["jsother"]), broadcast);

	const events = await broker.call("$node.events", { skipInternal: true }, { nodeID: "js-node" });
	const viaRust = await broker.call("$node.events", { skipInternal: true, onlyLocal: true }, { nodeID: "rust-node" });
	for (const [via, list] of [["js", events], ["rust", viaRust]]) {
		const groupsOf = name => sorted(list.filter(e => e.name === name && !e.hasLocal === (via === "js")).map(e => e.group));
		const handler = list.find(e => e.name === "grp.rust" && e.group === "rustgrp");
		check(
			`event group override of a Rust handler in $node.events (asked ${via})`,
			same(groupsOf("grp.rust"), ["rustgrp", "rustother"]) && same(groupsOf("grp.def"), ["rust-grp"]) && handler.event.group === "rustgrp",
			list.filter(e => e.name.startsWith("grp."))
		);
	}

	// ctx.eventType and ctx.eventGroups of the events that Rust emitted in `rust-grp.emit`.
	const seen = parity.events;
	const kinds = { "ev.emit": ["emit", ["js-evt"]], "ev.broadcast": ["broadcast", null], "ev.groups": ["emit", ["js-evt"]] };
	for (const [name, [type, groups]] of Object.entries(kinds)) {
		const e = seen[name] || {};
		check(`eventType and eventGroups of ${name} from rust`, e.eventType === type && (groups ? same(e.eventGroups, groups) : e.eventGroups == null), e);
	}
	const e = seen["ev.emit"] || {};
	const child = e.level === 2 && e.caller === "rust-grp" && e.parentID === p.ctx.id && e.requestID === "parity-req" && e.nodeID === "rust-node";
	check("event emitted by a Rust action: level, caller, parentID, requestID", child, { e, id: p.ctx.id });
}

async function chainChecks() {
	// js -> rust -> js: the Rust handler is level 1, what it calls is level 2.
	const p = broker.call("rust-chain.relay", {}, { requestID: "chain-req" });
	const r = await p;
	const rustSees = r.rust.level === 1 && r.rust.caller == null && r.rust.parentID == null && r.rust.id === p.ctx.id;
	const jsSees = r.js.level === 2 && r.js.caller === "rust-chain" && r.js.parentID === r.rust.id;
	check("call chain js -> rust -> js: level, parentID, caller, requestID", rustSees && jsSees && r.js.requestID === "chain-req" && r.rust.requestID === "chain-req", r);
	// js -> js -> rust.
	const q = broker.call("js-feat.relay");
	const s = await q;
	const fromJs = s.rust.level === 2 && s.rust.caller === "js-feat" && s.rust.parentID === s.js.id && s.rust.requestID === q.ctx.requestID;
	check("call chain js -> js -> rust: level, parentID, caller, requestID", fromJs, s);
	const named = await broker.call("rust-chain.inspect", {}, { caller: "someone" });
	check("caller call option reaches Rust", named.caller === "someone", named);
}

// A request for an action that the node does not have, sent as a Moleculer node would send it.
async function rawRequest(action, nodeID, options = {}) {
	const endpoint = broker.registry.getActionEndpoints("rust-greeter.hello").endpoints[0];
	const ctx = broker.ContextFactory.create(broker, endpoint, {}, options);
	ctx.action = { ...ctx.action, name: action };
	ctx.nodeID = nodeID;
	const timeout = new Promise((_, reject) => setTimeout(() => reject(new Error("no answer")), 3000));
	return Promise.race([broker.transit.request(ctx), timeout]);
}

async function errorChecks() {
	const missing = { action: "rust-greeter.nope", nodeID: "rust-node" };
	await expectError("ServiceNotFound from an unknown action on Rust", () => rawRequest(missing.action, missing.nodeID), err =>
		err instanceof Errors.ServiceNotFoundError &&
		err.code === 404 && err.type === "SERVICE_NOT_FOUND" && err.retryable === true &&
		same(err.data, missing) && err.message === new Errors.ServiceNotFoundError(missing).message
	);

	// concurrency 1 and a queue of 1: the first call runs, the second waits, the third is turned away.
	const calls = await Promise.allSettled([1, 2, 3].map(() => broker.call("rust-err.bulk")));
	const failed = calls.filter(c => c.status === "rejected").map(c => c.reason);
	const full = failed[0] || {};
	// As in Moleculer, the bulkhead names the sender: a remote context's `nodeID` is the caller.
	const data = { action: "rust-err.bulk", nodeID: "js-node" };
	check(
		"QueueIsFull from the bulkhead of a Rust action",
		failed.length === 1 && full instanceof Errors.QueueIsFullError && full.code === 429 && full.type === "QUEUE_FULL" &&
			full.retryable === true && full.data.action === data.action && full.data.nodeID === data.nodeID &&
			full.message === new Errors.QueueIsFullError(full.data).message,
		failed
	);

	await expectError("MaxCallLevel from the maxCallLevel option of the Rust node", () => broker.call("rust-chain.deep"), err =>
		err instanceof Errors.MaxCallLevelError &&
		err.code === 500 && err.type === "MAX_CALL_LEVEL" && err.retryable === false &&
		same(err.data, { nodeID: "rust-node", level: 4 }) && err.message === new Errors.MaxCallLevelError(err.data).message
	);

	const start = Date.now();
	await expectError("a panic in a Rust action answers an error, not a timeout", () => broker.call("rust-err.panic"), err =>
		Date.now() - start < 2000 && err.name === "MoleculerError" && err.retryable === false && err.code === 500 &&
		err.nodeID === "rust-node" && /rust handler panics/.test(err.message)
	);
	check("Rust still answers after a panic", (await broker.call("rust-err.panic", { panic: false })) === true);

	// A timeout beyond what a Duration holds must not stop the node.
	const huge = await rawRequest("rust-greeter.hello", "rust-node", { timeout: 1e300 });
	check("a request with a timeout of 1e300 is answered", typeof huge === "string", huge);
}

async function versionChecks() {
	check("call v2.rust-ver.hi", (await broker.call("v2.rust-ver.hi")) === "v2");
	check("call staging.rust-ver.hi", (await broker.call("staging.rust-ver.hi")) === "staging");
	await expectError("Rust versioned service needs its version", () => broker.call("rust-ver.hi"), err => err instanceof Errors.ServiceNotFoundError);
	const listed = broker.registry.getServiceList({}).filter(s => s.name === "rust-ver");
	const versions = sorted(listed.map(s => `${s.fullName}=${JSON.stringify(s.version)}`));
	check("version and fullName of Rust services", same(versions, ['staging.rust-ver="staging"', "v2.rust-ver=2"]), versions);
	const seen = await broker.call("$node.services", { skipInternal: true, onlyLocal: true }, { nodeID: "rust-node" });
	const answered = sorted(seen.filter(s => s.name === "rust-ver").map(s => `${s.fullName}=${JSON.stringify(s.version)}`));
	check("version and fullName in $node.services answered by Rust", same(answered, versions), answered);
}

async function mixinChecks() {
	const list = broker.registry.getActionEndpoints("rust-mixed.act");
	const nodes = list ? list.endpoints.map(ep => ep.id) : [];
	check("Rust mixin action is one endpoint", nodes.length === 1 && list.count() === 1, nodes);
	check("Rust mixin keeps the params schema of the mixin", same(list.endpoints[0].action.params, { n: "number|integer|min:1" }), list.endpoints[0].action);
	await expectError("mixin params validated on Rust", () => broker.call("rust-mixed.act", { n: 0 }), err =>
		err.name === "ValidationError" && err.code === 422 && err.data[0].type === "numberMin" && err.data[0].field === "n"
	);
	check("service handler wins over the mixin's", (await broker.call("rust-mixed.act", { n: 1 })) === "service");
	check("mixin action not overridden", (await broker.call("rust-mixed.kept")) === "kept");
	await broker.emit("mix.ev", {});
	await delay(300);
	const ran = await broker.call("rust-mixed.events");
	check("event handlers of the mixin and of the service both run", same(sorted(ran), ["mixin", "service"]), ran);
}

async function optionChecks() {
	const fallback = await broker.call("rust-opt.broken");
	check("fallback of a Rust action answers a remote caller", same(fallback, { fallback: true, type: "BROKEN" }), fallback);

	const flaky = broker.registry.getActionEndpoints("rust-opt.flaky");
	const action = flaky.endpoints[0].action;
	check("strategy of a Rust action in INFO", action.strategy === "Random" && flaky.strategy instanceof Strategies.Random, action);
	const retry = action.retryPolicy || {};
	check("retryPolicy of a Rust action in INFO", retry.enabled === true && retry.retries === 2 && retry.delay === 10, retry);
	check("retry by the policy of a Rust action, 2 retries", (await broker.call("rust-opt.flaky", { fails: 2 })) === 3);
	await expectError("Rust retry policy gives up after its retries", () => broker.call("rust-opt.flaky", { fails: 3 }), err => err.name === "MoleculerServerError");

	// `retryPolicy: { retries: 2 }` alone: Moleculer publishes just that, the caller's own options fill the rest.
	const partial = broker.registry.getActionEndpoints("rust-opt.partial").endpoints[0].action;
	check("partial retryPolicy of a Rust action published as given", same(keys(partial.retryPolicy), ["retries"]), partial.retryPolicy);
	await expectError("retries alone do not turn retries on", () => broker.call("rust-opt.partial", { fails: 1 }), err => err.name === "MoleculerServerError");

	const shard = broker.registry.getActionEndpoints("rust-opt.sharded");
	const shardOpts = shard.endpoints[0].action.strategyOptions || {};
	check("Shard strategy and options of a Rust action in INFO", shard.strategy instanceof Strategies.Shard && shardOpts.shardKey === "id" && shardOpts.vnodes === 10, shard.endpoints[0].action);
	check("call through the Shard strategy of a Rust action", (await broker.call("rust-opt.sharded", { id: "a" })) === true);
}

const ask = (action, params, nodeID) => broker.call(action, params, { nodeID });

async function listChecks() {
	await actionListChecks();
	await eventListChecks();
	await serviceListChecks();
	await servedBackChecks();
	await listFlagChecks();
	await sharedServiceChecks();
}

async function sharedServiceChecks() {
	for (const node of ["js-node", "rust-node"]) {
		// Moleculer 0.14 lists only the first node's actions of a shared service; 0.15 (and Rust) merge them.
		if (v14 && node === "js-node") continue;
		const list = await ask("$node.services", { skipInternal: true, withActions: true }, node);
		const item = list.find(i => i.name === "shared-eq");
		const ok = item && same(sorted(item.nodes), ["js-node", "rust-node"]) && same(sorted(Object.keys(item.actions)), ["shared-eq.fromJs", "shared-eq.fromRust"]);
		check(`$node.services on ${node} lists the actions of every node that runs a service`, ok, item);
	}
	const options = await ask("$node.options", {}, "rust-node");
	const wanted = ["logLevel", "errorRegenerator", "uidGenerator", "errorHandler", "maxSafeObjectSize", "skipProcessEventRegistration"];
	check("$node.options on Rust has the unset options of Moleculer", wanted.every(k => k in options), options);
}

// `rust-eq` is defined like `js-eq`: a `$node.*` answer of Rust must have the keys of node.js's.
async function actionListChecks() {
	const diffs = [];
	for (const withEndpoints of [false, true]) {
		const params = { onlyLocal: true, skipInternal: true, withEndpoints };
		const [js, rs] = [wire(await ask("$node.actions", params, "js-node")), await ask("$node.actions", params, "rust-node")];
		for (const name of ["plain", "full"]) {
			const [a, b] = [js.find(i => i.name === `js-eq.${name}`), rs.find(i => i.name === `rust-eq.${name}`)];
			diffs.push(...keyDiff(`$node.actions ${name} item (withEndpoints ${withEndpoints})`, a, b));
			diffs.push(...keyDiff(`$node.actions ${name} action`, a.action, b.action));
			if (withEndpoints) diffs.push(...keyDiff(`$node.actions ${name} endpoint`, a.endpoints[0], b.endpoints[0]));
		}
	}
	check("$node.actions answered by Rust has the keys of a JS node", diffs.length === 0, diffs);
}

async function eventListChecks() {
	const diffs = [];
	for (const withEndpoints of [false, true]) {
		const params = { onlyLocal: true, skipInternal: true, withEndpoints };
		const [js, rs] = [wire(await ask("$node.events", params, "js-node")), await ask("$node.events", params, "rust-node")];
		for (const name of ["ev", "ev2"]) {
			const [a, b] = [js.find(i => i.name === `js-eq.${name}`), rs.find(i => i.name === `rust-eq.${name}`)];
			diffs.push(...keyDiff(`$node.events ${name} item (withEndpoints ${withEndpoints})`, a, b));
			diffs.push(...keyDiff(`$node.events ${name} event`, a.event, b.event));
			if (withEndpoints) diffs.push(...keyDiff(`$node.events ${name} endpoint`, a.endpoints[0], b.endpoints[0]));
		}
	}
	check("$node.events answered by Rust has the keys of a JS node", diffs.length === 0, diffs);
}

async function serviceListChecks() {
	const diffs = [];
	const combos = [{}, { grouping: false }, { withActions: true, withEvents: true }, { withActions: true, withEvents: true, grouping: false }, { onlyAvailable: true }];
	for (const combo of combos) {
		const params = { onlyLocal: true, skipInternal: true, ...combo };
		const [js, rs] = [wire(await ask("$node.services", params, "js-node")), await ask("$node.services", params, "rust-node")];
		const [a, b] = [js.find(i => i.name === "js-eq"), rs.find(i => i.name === "rust-eq")];
		const label = JSON.stringify(combo);
		diffs.push(...keyDiff(`$node.services ${label} item`, a, b));
		if (combo.withActions) {
			const actionNames = (item, prefix) => sorted(Object.keys(item.actions).map(k => k.replace(prefix, "")));
			if (!same(actionNames(a, "js-eq."), actionNames(b, "rust-eq."))) diffs.push(`$node.services ${label} action names differ`);
			diffs.push(...keyDiff("$node.services action full", a.actions["js-eq.full"], b.actions["rust-eq.full"]));
			diffs.push(...keyDiff("$node.services event ev", a.events["js-eq.ev"], b.events["rust-eq.ev"]));
			diffs.push(...keyDiff("$node.services event ev2", a.events["js-eq.ev2"], b.events["rust-eq.ev2"]));
		}
	}
	check("$node.services answered by Rust has the keys of a JS node", diffs.length === 0, diffs);
}

// The node.js service `js-eq` as the Rust node serves it back from its INFO.
async function servedBackChecks() {
	const diffs = [];
	const every = { skipInternal: true, withEndpoints: true };
	const [jsActions, rsActions] = [wire(await ask("$node.actions", every, "js-node")), await ask("$node.actions", every, "rust-node")];
	const [jsEvents, rsEvents] = [wire(await ask("$node.events", every, "js-node")), await ask("$node.events", every, "rust-node")];
	for (const [what, jsList, rsList, sub] of [["actions", jsActions, rsActions, "action"], ["events", jsEvents, rsEvents, "event"]]) {
		for (const name of what === "actions" ? ["js-eq.plain", "js-eq.full"] : ["js-eq.ev", "js-eq.ev2"]) {
			const [a, b] = [jsList.find(i => i.name === name), rsList.find(i => i.name === name)];
			diffs.push(...keyDiff(`$node.${what} ${name} item`, a, b), ...keyDiff(`$node.${what} ${name} ${sub}`, a[sub], b[sub]));
		}
	}
	const full = { skipInternal: true, withActions: true, withEvents: true };
	const [jsEq, rsEq] = [wire(await ask("$node.services", full, "js-node")), await ask("$node.services", full, "rust-node")];
	const [x, y] = [jsEq.find(i => i.name === "js-eq"), rsEq.find(i => i.name === "js-eq")];
	diffs.push(...keyDiff("$node.services js-eq item", x, y), ...keyDiff("$node.services js-eq action", x.actions["js-eq.full"], y.actions["js-eq.full"]));
	diffs.push(...keyDiff("$node.services js-eq event", x.events["js-eq.ev"], y.events["js-eq.ev"]));
	check("$node.*, a node.js service served back by Rust keeps the keys of its definition", diffs.length === 0, diffs);
}

async function listFlagChecks() {
	const all = await ask("$node.services", {}, "rust-node");
	const local = await ask("$node.services", { onlyLocal: true, skipInternal: true }, "rust-node");
	const ungrouped = await ask("$node.services", { grouping: false, withActions: true }, "rust-node");
	check(
		"$node.services flags onlyLocal, skipInternal, grouping, withActions on Rust",
		all.some(s => !s.local) && all.some(s => s.name.startsWith("$")) &&
			local.length > 0 && local.every(s => s.local && !s.name.startsWith("$") && Array.isArray(s.nodes) && !("actions" in s)) &&
			ungrouped.every(s => s.nodeID && !("nodes" in s) && s.actions && typeof s.available === "boolean"),
		{ all: all.map(s => s.name), local: local.map(s => s.name) }
	);
}

async function metricsShapeChecks() {
	await metricsNode.start();
	await metricsNode.call("js-metered.ok");
	await metricsNode.call("js-metered.ok");
	await metricsNode.call("js-metered.fail").catch(() => {});
	const filter = { includes: "moleculer.request.**" };
	const js = wire(await metricsNode.call("$node.metrics", filter));
	await metricsNode.stop();
	const rs = await broker.call("$node.metrics", filter, { nodeID: "rust-node" });
	// Moleculer's key of a value: its labels in the order of `labelNames`, strings in quotes.
	const keyOf = (names, labels) => names.map(n => (typeof labels[n] === "string" ? `"${labels[n]}"` : typeof labels[n] === "number" || typeof labels[n] === "boolean" ? labels[n] : "")).join("|");
	const diffs = [];
	const names = ["moleculer.request.total", "moleculer.request.active", "moleculer.request.error.total", "moleculer.request.time"];
	for (const name of names) {
		const [a, b] = [js.find(m => m.name === name), rs.find(m => m.name === name)];
		if (!a || !b) {
			diffs.push(`${name}: missing in ${a ? "rust" : "js"}`);
			continue;
		}
		diffs.push(...keyDiff(`${name} metric`, a, b), ...keyDiff(`${name} value`, a.values[0], b.values[0]));
		for (const field of ["type", "labelNames", "unit"]) if (!same(a[field], b[field])) diffs.push(`${name} ${field}: js ${JSON.stringify(a[field])}, rust ${JSON.stringify(b[field])}`);
		for (const nested of ["quantiles", "buckets", "labels"]) {
			if (a.values[0][nested]) diffs.push(...keyDiff(`${name} value.${nested}`, a.values[0][nested], b.values[0][nested]));
		}
		for (const v of b.values) if (v.key !== keyOf(b.labelNames, v.labels)) diffs.push(`${name} key ${JSON.stringify(v.key)} for labels ${JSON.stringify(v.labels)}`);
	}
	check("$node.metrics answered by Rust has the shape of a JS node", diffs.length === 0, diffs);
}

// One trace over both nodes, each way: the spans must name the same trace and parents.
async function tracingChecks() {
	spanLog = [];
	broker.tracer.opts.sampling.rate = 1;
	// JS root -> Rust: `js-feat.relay` calls `rust-chain.inspect`.
	const down = await broker.call("js-feat.relay");
	// Rust root -> JS: `rust-chain.relay` calls `js-feat.inspect`; this call itself makes no span here.
	const p = broker.call("rust-chain.relay");
	const up = await p;
	// A failing action on each node: a Rust root span and a JS root span with an error.
	const rsFail = broker.call("rust-greeter.fail");
	await rsFail.catch(() => {});
	const jsFail = broker.call("js-math.fail");
	await jsFail.catch(() => {});
	const find = (from, id) => spanLog.find(s => s.from === from && s.id === id);
	const ids = [["js-node", down.js.id], ["rust-node", down.rust.id], ["rust-node", p.ctx.id], ["js-node", up.js.id], ["rust-node", rsFail.ctx.id], ["js-node", jsFail.ctx.id]];
	for (let i = 0; i < 50 && !ids.every(([from, id]) => find(from, id)); i++) await delay(100);
	broker.tracer.opts.sampling.rate = 0;
	const log = spanLog;
	spanLog = null;

	const [jsRoot, rsChild, rsRoot, jsChild, rsErr, jsErr] = ids.map(([from, id]) => log.find(s => s.from === from && s.id === id));
	check("spans of both traces arrived", jsRoot && rsChild && rsRoot && jsChild && rsErr && jsErr, log.map(s => `${s.from}:${s.name}`));
	if (!(jsRoot && rsChild && rsRoot && jsChild && rsErr && jsErr)) return;

	check(
		"trace JS -> Rust: same trace ID, the JS span is the parent",
		jsRoot.traceID === down.js.requestID && rsChild.traceID === down.js.requestID && rsChild.parentID === jsRoot.id && !jsRoot.parentID,
		[jsRoot, rsChild].map(s => [s.name, s.id, s.traceID, s.parentID])
	);
	check(
		"trace Rust -> JS: same trace ID, the Rust span is the parent",
		rsRoot.traceID === p.ctx.requestID && jsChild.traceID === p.ctx.requestID && jsChild.parentID === rsRoot.id && !rsRoot.parentID,
		[rsRoot, jsChild].map(s => [s.name, s.id, s.traceID, s.parentID])
	);
	check(
		"span names, types and sampling",
		rsChild.name === "action 'rust-chain.inspect'" && rsRoot.name === "action 'rust-chain.relay'" &&
			jsChild.name === "action 'js-feat.inspect'" && [jsRoot, rsChild, rsRoot, jsChild].every(s => s.type === "action" && s.sampled === true && s.priority === 5),
		log.map(s => [s.from, s.name, s.type, s.sampled, s.priority])
	);
	const diffs = [];
	for (const [label, js, rs] of [["root", jsRoot, rsRoot], ["child", jsChild, rsChild]]) {
		diffs.push(...keyDiff(`${label} span`, js, { ...rs, from: "x" }), ...keyDiff(`${label} service`, js.service, rs.service), ...keyDiff(`${label} tags`, js.tags, rs.tags));
		diffs.push(...keyDiff(`${label} tags.action`, js.tags.action, rs.tags.action));
		for (const field of ["callingLevel", "remoteCall", "callerNodeID", "nodeID"]) {
			if (typeof js.tags[field] !== typeof rs.tags[field]) diffs.push(`${label} tags.${field}: js ${js.tags[field]}, rust ${rs.tags[field]}`);
		}
	}
	for (const s of [jsRoot, rsChild, rsRoot, jsChild]) {
		if (s.error !== null || !Array.isArray(s.logs) || !(s.duration >= 0) || Math.abs(s.finishTime - s.startTime - s.duration) > 1) diffs.push(`${s.from} ${s.name}: error ${s.error}, duration ${s.duration}, start ${s.startTime}, finish ${s.finishTime}`);
	}
	check("a Rust span has the shape of a JS span", diffs.length === 0, diffs);
	const errorOk = e => e && typeof e.name === "string" && typeof e.message === "string" && typeof e.code === "number" && typeof e.type === "string";
	check(
		"a failed action's span has the error: name, message, code and type, as on a JS node",
		errorOk(jsErr.error) && errorOk(rsErr.error) && rsErr.error.type === "RUST_NO" && rsErr.error.code === 400 && !("fromCache" in rsErr.tags) === !("fromCache" in jsErr.tags),
		[jsErr.error, rsErr.error]
	);
	check(
		"span tags: callers, levels, remote calls",
		rsChild.tags.callingLevel === 2 && rsChild.tags.remoteCall === true && rsChild.tags.callerNodeID === "js-node" && rsChild.tags.nodeID === "rust-node" &&
			jsChild.tags.callingLevel === 2 && jsChild.tags.remoteCall === true && jsChild.tags.callerNodeID === "rust-node" && jsChild.tags.nodeID === "js-node",
		[rsChild.tags, jsChild.tags]
	);
}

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
	check("headers to rust, locals from a hook", (v14 || echoed.headers.h === "js") && echoed.local === true, echoed);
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
	await expectError("error class from rust", () => broker.call("rust-greeter.gone"), err =>
		err.name === "NotFoundError" && err.code === 404 && err.type === "NOT_FOUND" && err.message === "Rust says gone" &&
		err.data.id === 7 && err.retryable === false && err.nodeID === "rust-node"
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
	// In 0.14 the stream is the call's params and the rest rides in meta.
	const uploaded = v14
		? await broker.call("rust-greeter.upload", upload, { meta: { name: "f" } })
		: await broker.call("rust-greeter.upload", { name: "f" }, { stream: upload });
	check("stream to rust", (v14 || uploaded.name === "f") && uploaded.size === 4 && uploaded.text === "abcd", uploaded);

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

	await parityChecks();
	await tracingChecks();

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
