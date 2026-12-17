// Benchmark subject: the NestJS side, driven by bench/harness.mjs.
// Same commands and output as bench/sut/moleculer-js. Plain JavaScript, so decorators are applied as functions.
// NestJS has no in-process service bus, so `local-call` reports n/a.

require("reflect-metadata");
const { Module, Controller } = require("@nestjs/common");
const { NestFactory } = require("@nestjs/core");
const { ClientProxyFactory, MessagePattern, Transport } = require("@nestjs/microservices");
const { EventEmitterModule, EventEmitter2, OnEvent } = require("@nestjs/event-emitter");
const { firstValueFrom } = require("rxjs");

const WARMUP = 1;

/** The measured call must answer 1 + 2 = 3, so a subject that fails fast cannot look quick. */
async function expectSum(call) {
	const sum = await call();
	if (sum !== 3) throw new Error(`math.add(1, 2) answered ${JSON.stringify(sum)}, expected 3`);
}
const CLOCK_EVERY = 256;

class MathController {
	add(data) {
		return data.a + data.b;
	}
}
Controller()(MathController);
MessagePattern("math.add")(MathController.prototype, "add", Object.getOwnPropertyDescriptor(MathController.prototype, "add"));

class Sink {
	onEvent() {}
}
OnEvent("bench.event")(Sink.prototype, "onEvent", Object.getOwnPropertyDescriptor(Sink.prototype, "onEvent"));

const appModule = imports => {
	class AppModule {}
	Module({ imports, controllers: [MathController], providers: [Sink] })(AppModule);
	return AppModule;
};

const now = () => performance.now() / 1000;
const nats = url => ({ transport: Transport.NATS, options: { servers: [url] } });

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
	const app = await NestFactory.createApplicationContext(appModule([]), { logger: false });
	console.log("ready");
	await app.close();
}

async function localEmit(secs) {
	const app = await NestFactory.createApplicationContext(appModule([EventEmitterModule.forRoot()]), { logger: false });
	await app.init();
	const emitter = app.get(EventEmitter2);
	const op = () => emitter.emit("bench.event", { a: 1 });
	await count(WARMUP, op);
	const ops = await count(secs, op);
	console.log(JSON.stringify({ ops, secs }));
	await app.close();
}

async function server(url) {
	const app = await NestFactory.createMicroservice(appModule([]), { ...nats(url), logger: false });
	await app.listen();
	console.log("ready");
	process.on("SIGTERM", () => app.close().finally(() => process.exit(0)));
}

async function load(client, secs, concurrency) {
	const end = now() + secs;
	const loop = async () => {
		const latencies = [];
		while (now() < end) {
			const started = process.hrtime.bigint();
			await firstValueFrom(client.send("math.add", { a: 1, b: 2 }));
			latencies.push(Number((process.hrtime.bigint() - started) / 1000n));
		}
		return latencies;
	};
	return (await Promise.all(Array.from({ length: concurrency }, loop))).flat();
}

async function clientRun(url, secs, concurrency) {
	const client = ClientProxyFactory.create(nats(url));
	await client.connect();
	await expectSum(() => firstValueFrom(client.send("math.add", { a: 1, b: 2 })));
	await load(client, WARMUP, concurrency);
	const latencies = (await load(client, secs, concurrency)).sort((x, y) => x - y);
	const pct = p => latencies[Math.floor((latencies.length - 1) * p)];
	const ops = latencies.length;
	console.log(JSON.stringify({ ops, secs, p50: pct(0.5), p99: pct(0.99), p999: pct(0.999), max: pct(1) }));
	await client.close();
}

const [cmd, a1, a2, a3] = process.argv.slice(2);
const commands = {
	startup: () => startup(),
	"local-call": async () => console.log(JSON.stringify({ ops: null, secs: null })),
	"local-emit": () => localEmit(Number(a1 || 5)),
	server: () => server(a1),
	client: () => clientRun(a1, Number(a2 || 5), Number(a3 || 1))
};
(commands[cmd] || (() => Promise.reject(new Error(`unknown command '${cmd}'`))))().catch(err => {
	console.error(err);
	process.exit(1);
});
