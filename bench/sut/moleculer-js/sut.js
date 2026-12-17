// Benchmark subject: the Moleculer (Node.js) side, driven by bench/harness.mjs.
// Same commands and output as bench/sut/moleculer-rs (see its main.rs).

const { ServiceBroker } = require("moleculer");

const WARMUP = 1;
const CLOCK_EVERY = 256;

const math = {
	name: "math",
	actions: { add: ctx => ctx.params.a + ctx.params.b }
};
const sink = { name: "sink", events: { "bench.event"() {} } };

const broker = opts => new ServiceBroker({ logger: false, ...opts });
const now = () => performance.now() / 1000;

/** The measured call must answer 1 + 2 = 3, so a subject that fails fast cannot look quick. */
async function expectSum(call) {
	const sum = await call();
	if (sum !== 3) throw new Error(`math.add(1, 2) answered ${JSON.stringify(sum)}, expected 3`);
}

async function count(secs, op) {
	const end = now() + secs;
	let ops = 0;
	for (;;) {
		await op();
		ops++;
		if (ops % CLOCK_EVERY === 0 && now() >= end) return ops;
	}
}

async function startup() {
	const b = broker();
	b.createService(math);
	await b.start();
	console.log("ready");
	await b.stop();
}

async function local(secs, events) {
	const b = broker();
	b.createService(math);
	b.createService(sink);
	await b.start();
	const op = events
		? () => b.emit("bench.event", { a: 1 })
		: () => b.call("math.add", { a: 1, b: 2 });
	if (!events) await expectSum(() => b.call("math.add", { a: 1, b: 2 }));
	await count(WARMUP, op);
	const ops = await count(secs, op);
	console.log(JSON.stringify({ ops, secs }));
	await b.stop();
}

async function server(url) {
	const b = broker({ nodeID: "bench-js-server", transporter: url });
	b.createService(math);
	await b.start();
	console.log("ready");
}

async function load(b, secs, concurrency) {
	const end = now() + secs;
	const loop = async () => {
		const latencies = [];
		while (now() < end) {
			const started = process.hrtime.bigint();
			await b.call("math.add", { a: 1, b: 2 });
			latencies.push(Number((process.hrtime.bigint() - started) / 1000n));
		}
		return latencies;
	};
	return (await Promise.all(Array.from({ length: concurrency }, loop))).flat();
}

async function client(url, secs, concurrency) {
	const b = broker({ nodeID: `bench-js-client-${process.pid}`, transporter: url });
	await b.start();
	await b.waitForServices(["math"], 10000);
	await expectSum(() => b.call("math.add", { a: 1, b: 2 }));
	await load(b, WARMUP, concurrency);
	const latencies = (await load(b, secs, concurrency)).sort((x, y) => x - y);
	const pct = p => latencies[Math.floor((latencies.length - 1) * p)];
	const ops = latencies.length;
	console.log(JSON.stringify({ ops, secs, p50: pct(0.5), p99: pct(0.99), p999: pct(0.999), max: pct(1) }));
	await b.stop();
}

const [cmd, a1, a2, a3] = process.argv.slice(2);
const commands = {
	startup: () => startup(),
	"local-call": () => local(Number(a1 || 5), false),
	"local-emit": () => local(Number(a1 || 5), true),
	server: () => server(a1),
	client: () => client(a1, Number(a2 || 5), Number(a3 || 1))
};
(commands[cmd] || (() => Promise.reject(new Error(`unknown command '${cmd}'`))))().catch(err => {
	console.error(err);
	process.exit(1);
});
