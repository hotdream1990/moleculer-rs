// Chaos check of a mixed cluster: one Rust node (examples/chaos.rs) and one Moleculer node
// (`node chaos.js node <url>`) on a NATS server this script runs, restarts and kills, driven by
// a third, service-less Moleculer node. Driven by chaos.sh; NATS_PORT picks the port.

const { ServiceBroker } = require("moleculer");
const { spawn } = require("child_process");
const fs = require("fs");
const net = require("net");
const os = require("os");
const path = require("path");
const { isDeepStrictEqual } = require("util");

const hb = { heartbeatInterval: +process.env.HB_INTERVAL || 1, heartbeatTimeout: +process.env.HB_TIMEOUT || 3 };
const UNIT = 'Aé日😀"\\\n\t/'; // JSON-escaped, multi-byte text for the big payload
const serializer = process.env.SERIALIZER || "JSON";
const sleep = ms => new Promise(r => setTimeout(r, ms));

// ---------------------------------------------------------------- the Moleculer node
function runNode(url) {
	const broker = new ServiceBroker({
		nodeID: process.env.NODE_ID || "js-chaos",
		transporter: url,
		serializer,
		requestTimeout: 20000,
		logLevel: "warn",
		...hb
	});
	let received = 0;
	const log = [];
	for (const name of ["connected", "disconnected", "updated"])
		broker.localBus.on(`$node.${name}`, p =>
			log.push(`$node.${name}:${p.node.id}:${name === "updated" ? "" : String(name === "connected" ? p.reconnected : p.unexpected)}`)
		);
	const failure = (e, t0) => ({ ok: false, ms: Date.now() - t0, name: e.name, type: e.type, code: e.code });
	const late = name => ({ name, actions: { ping: () => "pong" } });
	broker.createService({
		name: "js-echo",
		actions: {
			echo: ctx => ctx.params,
			ident: () => broker.nodeID,
			sleep: async ctx => (await sleep(ctx.params.ms), ctx.params),
			count: () => received,
			events: () => log,
			async callThrough(ctx) {
				const t0 = Date.now();
				const { action, params, timeout = 30000 } = ctx.params;
				try {
					return { ok: true, ms: Date.now() - t0, value: await ctx.call(action, params, { timeout }) };
				} catch (e) {
					return failure(e, t0);
				}
			},
			async hammer(ctx) {
				const t0 = Date.now();
				const r = { ok: 0, wrong: 0, failed: 0, first: null };
				await Promise.all(
					Array.from({ length: ctx.params.n }, (_, i) =>
						ctx.call(ctx.params.action, { i }).then(
							v => (v.i === i ? r.ok++ : r.wrong++),
							e => (r.failed++, (r.first = e.message))
						)
					)
				);
				return { ...r, ms: Date.now() - t0 };
			},
			async bigEcho(ctx) {
				const t0 = Date.now();
				const s = UNIT.repeat(Math.ceil(ctx.params.size / Buffer.byteLength(UNIT)));
				try {
					const v = await ctx.call(ctx.params.action, { s });
					return { ok: v.s === s, ms: Date.now() - t0, bytes: Buffer.byteLength(s) };
				} catch (e) {
					return failure(e, t0);
				}
			},
			addService: ctx => (broker.createService(late(ctx.params.name)), true),
			addMany: ctx => (Array.from({ length: ctx.params.n }, (_, i) => broker.createService(late(`${ctx.params.prefix}-${i}`))), ctx.params.n),
			removeService: async ctx => (await broker.destroyService(ctx.params.name), true)
		},
		events: { "chaos.evt": { group: "workers", handler: () => void received++ } }
	});
	broker.start();
}

// ---------------------------------------------------------------- the driver
async function main() {
	const port = process.env.NATS_PORT || 4411;
	const url = `nats://127.0.0.1:${port}`;
	const rustBin = path.join(process.env.CARGO_TARGET_DIR || path.join(__dirname, "..", "target"), "debug", "examples", "chaos");
	const conf = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "chaos-")), "nats.conf");
	fs.writeFileSync(conf, "max_payload: 8MB\n"); // the default 1 MB would refuse the big payload

	let nats;
	const startNats = async () => {
		nats = spawn("nats-server", ["-a", "127.0.0.1", "-p", String(port), "-c", conf], { stdio: "ignore" });
		await until("nats-server", () => new Promise(ok => net.connect(port, "127.0.0.1").on("connect", function () { this.end(), ok(true); }).on("error", () => ok(false))), 5000);
	};
	const procs = {};
	const spawnNode = (kind, id) => {
		const env = { ...process.env, NODE_ID: id, HB_INTERVAL: String(hb.heartbeatInterval), HB_TIMEOUT: String(hb.heartbeatTimeout) };
		const p = kind === "rs" ? spawn(rustBin, [url], { env, stdio: "inherit" }) : spawn(process.execPath, [__filename, "node", url], { env, stdio: "inherit" });
		p.done = new Promise(r => p.on("exit", r));
		return p;
	};
	const launch = kind => (procs[kind] = spawnNode(kind, `${kind}-chaos`));
	const alive = kind => procs[kind] && procs[kind].exitCode === null && procs[kind].signalCode === null;
	const end = async (kind, signal) => alive(kind) && (procs[kind].kill(signal), await procs[kind].done);

	const ctl = new ServiceBroker({ nodeID: "chaos-ctl", transporter: url, serializer, logLevel: "error", requestTimeout: 60000, ...hb });
	const call = (kind, action, params = {}, timeout) => ctl.call(`${kind}-echo.${action}`, params, { nodeID: `${kind}-chaos`, timeout });
	const through = (kind, action, params = {}, extra = {}) => call(kind, "callThrough", { action, params, ...extra });
	const other = kind => (kind === "rs" ? "js" : "rs");
	// Short timeouts: a request sent to a node that just died, or has not subscribed yet, is lost.
	const probe = (kind, action) => call(kind, "callThrough", { action, timeout: 2000 }, 3000);
	const mutual = () => until("the nodes see each other", async () => (await probe("rs", "js-echo.ident")).ok && (await probe("js", "rs-echo.ident")).ok);
	const ensure = async () => {
		for (const kind of ["rs", "js"]) alive(kind) || launch(kind);
		await mutual();
	};
	const events = async (kind, from = 0) => (await call(kind, "events")).slice(from);
	const eventCount = async kind => (await call(kind, "events")).length;

	let failures = 0;
	const check = (name, ok, detail) => {
		console.log(`${ok ? "PASS" : "FAIL"} [chaos] ${name}${ok ? "" : ": " + JSON.stringify(detail)}`);
		if (!ok) failures++;
	};
	const step = async (name, fn) => {
		try {
			await fn();
		} catch (e) {
			check(name, false, e.message);
		}
	};

	await startNats();
	await ctl.start();

	await step("rust first", async () => {
		launch("rs");
		await until("rust node", () => call("rs", "ident", {}, 2000));
		launch("js");
		await mutual();
		const sample = { a: [1, 2.5, null, "é日😀", ""], b: { c: true, n: 9007199254740991 }, e: [], f: [0.1, 1e21, 1.5e-7, -42, 2 ** 53, 123456789.123456789], o: {} };
		const [r1, r2] = [await through("rs", "js-echo.echo", sample), await through("js", "rs-echo.echo", sample)];
		check("either node first (Rust first), calls both ways", isDeepStrictEqual(r1.value, sample) && isDeepStrictEqual(r2.value, sample), { r1, r2 });
	});

	await step("odd values", async () => {
		const lone = await through("js", "rs-echo.echo", { s: "cut \ud83d here" });
		check("a lone surrogate (a cut emoji) reaches Rust as U+FFFD", lone.ok && lone.value.s === "cut \ufffd here", lone);
		if (serializer === "MsgPack") return; // msgpack5 has no Date type
		const when = new Date(Date.UTC(2026, 11, 17, 1, 2, 3, 456));
		const r = await through("js", "rs-echo.echo", { when });
		check("a JS Date reaches Rust as its ISO string", r.ok && r.value.when === when.toISOString(), r);
	});

	await step("js first", async () => {
		await Promise.all([end("rs", "SIGTERM"), end("js", "SIGTERM")]);
		launch("js");
		await until("js node", () => call("js", "ident", {}, 2000));
		launch("rs");
		await mutual();
		check("either node first (JS first), calls both ways", true);
	});

	for (const dead of ["js", "rs"]) {
		const [live, deadName] = [other(dead), `${dead}-chaos`];
		await step(`graceful restart of ${dead}`, async () => {
			await ensure();
			const from = await eventCount(live);
			await end(dead, "SIGTERM");
			await until("graceful disconnect seen", async () => (await events(live, from)).includes(`$node.disconnected:${deadName}:false`));
			launch(dead);
			await mutual();
			const seen = await events(live, from);
			check(`${dead} restarted gracefully: ${live} saw a graceful disconnect, then a reconnect`, seen.includes(`$node.connected:${deadName}:true`), seen);
		});
	}

	for (const dead of ["js", "rs"]) {
		const [live, deadName] = [other(dead), `${dead}-chaos`];
		await step(`kill -9 of ${dead}`, async () => {
			await ensure();
			const from = await eventCount(live);
			const flight = through(live, `${dead}-echo.sleep`, { ms: 60000 }, { timeout: 60000 });
			await sleep(700);
			const t0 = Date.now();
			procs[dead].kill("SIGKILL");
			const res = await flight;
			const took = Date.now() - t0;
			const limit = (hb.heartbeatTimeout * 2 + 3) * 1000;
			check(`in-flight call to the killed ${dead} node fails promptly`, !res.ok && res.type === "REQUEST_REJECTED" && took < limit, { res, took });
			const seen = await events(live, from);
			check(`${live} saw the killed ${dead} node go away unexpectedly`, seen.includes(`$node.disconnected:${deadName}:true`), seen);
			const list = await ctl.call("$node.list", {}, { nodeID: `${live}-chaos` });
			const node = list.find(n => n.id === deadName);
			check(`${live} lists the killed ${dead} node as offline`, node && node.available === false && node.offlineSince != null, node);
			const gone = await through(live, `${dead}-echo.ident`);
			check(`${live} has dropped the services of the killed ${dead} node`, !gone.ok, gone);
			await procs[dead].done;
			launch(dead);
			await mutual();
			const back = await events(live, from);
			check(`killed ${dead} node comes back as a reconnect`, back.includes(`$node.connected:${deadName}:true`), back);
		});
	}

	await step("nats restart", async () => {
		await ensure();
		const from = { rs: await eventCount("rs"), js: await eventCount("js") };
		nats.kill("SIGKILL");
		await sleep((hb.heartbeatTimeout * 2 + 2) * 1000); // long enough for both sides to give the other up
		await startNats();
		await mutual();
		for (const kind of ["rs", "js"]) {
			const seen = await events(kind, from[kind]);
			const id = `${other(kind)}-chaos`;
			check(`${kind} lost the ${other(kind)} node during the outage and found it again`, seen.includes(`$node.disconnected:${id}:true`) && seen.includes(`$node.connected:${id}:true`), seen);
		}
	});

	await step("10k calls", async () => {
		await ensure();
		const t0 = Date.now();
		const r = await Promise.all([call("js", "hammer", { action: "rs-echo.echo", n: 10000 }, 60000), call("rs", "hammer", { action: "js-echo.echo", n: 10000 }, 60000)]);
		check("10k concurrent calls JS -> Rust and Rust -> JS at once", r.every(x => x.ok === 10000 && !x.wrong && !x.failed), { r, ms: Date.now() - t0 });
	});

	await step("5 MB", async () => {
		await ensure();
		for (const kind of ["rs", "js"]) {
			const r = await call(kind, "bigEcho", { action: `${other(kind)}-echo.echo`, size: 5_000_000 }, 60000);
			check(`5 MB payload ${kind} -> ${other(kind)} and back`, r.ok === true, r);
		}
	});

	await step("event balancing", async () => {
		await ensure();
		const counts = async () => [await call("rs", "count"), await call("js", "count")];
		const before = await counts();
		for (let i = 0; i < 200; i++) await ctl.emit("chaos.evt", { i });
		await until("events delivered", async () => (await counts()).reduce((a, b) => a + b) - before.reduce((a, b) => a + b) === 200, 5000);
		const after = await counts();
		const share = after.map((n, i) => n - before[i]);
		check("events of one group are shared by a Rust and a JS instance", share.every(n => n > 50), share);
	});

	await step("services added later", async () => {
		await ensure();
		for (const kind of ["rs", "js"]) {
			const [seer, name] = [other(kind), `${kind}-late`];
			await call(kind, "addService", { name });
			await until(`${seer} sees ${name}`, async () => (await through(seer, `${name}.ping`)).ok);
			await call(kind, "removeService", { name });
			await until(`${seer} drops ${name}`, async () => !(await through(seer, `${name}.ping`)).ok);
			check(`service added then removed on ${kind} is seen then dropped by ${seer}`, true);
			// Many services at once must not become many INFO packets.
			const from = await eventCount(seer);
			await call(kind, "addMany", { prefix: `${kind}-many`, n: 30 });
			await until(`${seer} sees all`, async () => (await through(seer, `${kind}-many-29.ping`)).ok);
			await sleep(1500);
			const updates = (await events(seer, from)).filter(e => e === `$node.updated:${kind}-chaos:`).length;
			check(`30 services added in a burst on ${kind} make few INFO packets (${updates})`, updates >= 1 && updates <= 5, updates);
		}
	});

	// As in Moleculer, the newcomer does not hear of the clash (nobody answers a DISCOVER from its
	// own ID); the node that was there first gets the newcomer's INFO and stops.
	await step("duplicate nodeID", async () => {
		for (const [kind, twinKind] of [["js", "rs"], ["rs", "js"]]) {
			await ensure();
			const twin = spawnNode(twinKind, `${kind}-chaos`);
			const code = await Promise.race([procs[kind].done, sleep(10000).then(() => "alive")]);
			check(`a ${twinKind} node started with the nodeID of the ${kind} node stops the ${kind} node`, code !== "alive" && code !== 0, code);
			twin.kill("SIGKILL");
			await twin.done;
		}
	});

	await Promise.all([end("rs", "SIGTERM"), end("js", "SIGTERM")]);
	await ctl.stop();
	nats.kill();
	fs.rmSync(path.dirname(conf), { recursive: true, force: true });
	console.log(failures ? `chaos: ${failures} FAILED` : "chaos: all passed");
	process.exit(failures ? 1 : 0);
}

async function until(label, fn, ms = 20000) {
	const t0 = Date.now();
	let last;
	while (Date.now() - t0 < ms) {
		try {
			if (await fn()) return;
		} catch (e) {
			last = e;
		}
		await sleep(200);
	}
	throw new Error(`timed out: ${label}${last ? ` (${last.message})` : ""}`);
}

if (process.argv[2] === "node") runNode(process.argv[3]);
else main();
