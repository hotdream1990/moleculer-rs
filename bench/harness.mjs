// Runs the same scenarios against each subject (bench/sut/*) and prints a Markdown table.
// Usage: node harness.mjs <nats-url>   (bench/run.sh builds the subjects and starts NATS)
// BENCH_SECS sets the length of each measured run (default 5).
// BENCH_ONLY=moleculer-rs measures only the listed subjects (comma separated) and takes the others from
// the newest saved result with the same machine, Node.js, Moleculer, NestJS and run length, so a change to
// moleculer-rs does not re-run Node.js subjects that cannot have changed. Without such a result they run.

import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const natsUrl = process.argv[2] || "nats://127.0.0.1:4222";
const secs = Number(process.env.BENCH_SECS || 5);
const rsBinary = join(here, "..", "target", "release", "moleculer-rs-bench");

const subjects = {
	"moleculer-js": { cmd: "node", args: [join(here, "sut", "moleculer-js", "sut.js")] },
	nestjs: { cmd: "node", args: [join(here, "sut", "nestjs", "sut.js")] },
	"moleculer-rs": { cmd: rsBinary, args: [] }
};

const start = (sut, ...args) =>
	spawn(subjects[sut].cmd, [...subjects[sut].args, ...args.map(String)], { stdio: ["ignore", "pipe", "inherit"] });

/** Resolves with the stdout of a finished command, or with the child once it prints `ready`. */
function run(child, untilReady = false) {
	return new Promise((resolve, reject) => {
		let out = "";
		child.stdout.on("data", data => {
			out += data;
			if (untilReady && out.includes("ready")) resolve(child);
		});
		child.on("exit", code => (code === 0 ? resolve(out) : reject(new Error(`exit ${code}: ${out}`))));
	});
}

const json = async child => JSON.parse((await run(child)).trim().split("\n").pop());
const median = values => values.sort((a, b) => a - b)[Math.floor(values.length / 2)];
const ps = (pid, field) => execFileSync("ps", ["-o", `${field}=`, "-p", String(pid)]).toString().trim();
const rssMb = pid => Number(ps(pid, "rss")) / 1024;
/** CPU time of a process in seconds. Linux `ps` rounds to whole seconds, so read `/proc` there. */
const cpuSecs = pid => {
	if (os.platform() !== "linux") return ps(pid, "time").split(/[-:]/).reduce((acc, part) => acc * 60 + Number(part), 0);
	const fields = readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1].split(" ");
	return (Number(fields[11]) + Number(fields[12])) / 100; // utime + stime, in 1/100 s ticks
};
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

async function startupMs(sut) {
	const times = [];
	for (let i = 0; i < 10; i++) {
		const t0 = performance.now();
		await run(start(sut, "startup"), true);
		times.push(performance.now() - t0);
		await sleep(50);
	}
	return median(times);
}

async function remote(sut) {
	const server = await run(start(sut, "server", natsUrl), true);
	await sleep(1000);
	const rssIdle = rssMb(server.pid);
	const c1 = await json(start(sut, "client", natsUrl, secs, 1));
	const cpu0 = cpuSecs(server.pid);
	const c100 = await json(start(sut, "client", natsUrl, secs, 100));
	const cpu = cpuSecs(server.pid) - cpu0;
	const rssLoad = rssMb(server.pid);
	server.kill("SIGTERM");
	// Server CPU per 10k requests, warmup included in the CPU time but not in ops.
	return { c1, c100, rssIdle, rssLoad, cpuPer10k: (cpu / c100.ops) * 10_000 };
}

function size(sut) {
	if (sut === "moleculer-rs") return statSync(rsBinary).size / 1024 / 1024;
	const kb = execFileSync("du", ["-sk", join(here, "sut", sut, "node_modules")]).toString();
	return Number(kb.split(/\s/)[0]) / 1024;
}

const moleculer = JSON.parse(readFileSync(join(here, "sut", "moleculer-js", "node_modules", "moleculer", "package.json"))).version;
const nest = JSON.parse(readFileSync(join(here, "sut", "nestjs", "node_modules", "@nestjs", "core", "package.json"))).version;
const docker = existsSync("/.dockerenv") ? `, in Docker on ${os.availableParallelism()} CPUs` : "";
const machine = `${os.cpus()[0].model || os.arch()}, ${os.cpus().length} cores, ${os.platform()} ${os.release()}${docker}`;

const only = process.env.BENCH_ONLY ? process.env.BENCH_ONLY.split(",").map(name => name.trim()) : null;
/** The saved numbers of a subject measured under the same conditions, newest first. */
function reuse(sut) {
	const dir = join(here, "results");
	if (!existsSync(dir)) return null;
	const files = readdirSync(dir).filter(name => name.endsWith(".json")).sort().reverse();
	for (const name of files) {
		const saved = JSON.parse(readFileSync(join(dir, name)));
		const same = saved.machine === machine && saved.node === process.version && saved.moleculer === moleculer && saved.nestjs === nest && saved.secs === secs;
		if (same && saved.results?.[sut]) return { name, numbers: saved.results[sut] };
	}
	return null;
}

const results = {};
const reused = {};
for (const sut of Object.keys(subjects)) {
	const saved = only && !only.includes(sut) ? reuse(sut) : null;
	if (saved) {
		console.error(`== ${sut} (numbers of ${saved.name})`);
		results[sut] = saved.numbers;
		reused[sut] = saved.name;
		continue;
	}
	console.error(`== ${sut}`);
	const call = await json(start(sut, "local-call", secs));
	const emit = await json(start(sut, "local-emit", secs));
	results[sut] = {
		startupMs: await startupMs(sut),
		localCall: call.ops == null ? null : call.ops / call.secs,
		localEmit: emit.ops / emit.secs,
		...(await remote(sut)),
		sizeMb: size(sut)
	};
}

const rustc = execFileSync("rustc", ["--version"]).toString().trim();

const fmt = (n, digits = 0) => n.toLocaleString("en-US", { maximumFractionDigits: digits, minimumFractionDigits: digits });
const rows = [
	["Local call (ops/s)", r => r.localCall, fmt, true],
	// NestJS has no service bus: its in-process events are bare EventEmitter2 calls (note 1).
	["Local event (ops/s)", r => r.localEmit, fmt, true, true],
	["Remote call, 1 in flight (req/s)", r => r.c1.ops / r.c1.secs, fmt, true],
	["Remote call, 1 in flight, p50 / p99 (µs)", r => `${r.c1.p50} / ${r.c1.p99}`],
	["Remote call, 100 in flight (req/s)", r => r.c100.ops / r.c100.secs, fmt, true],
	["Remote call, 100 in flight, p50 / p99 (µs)", r => `${r.c100.p50} / ${r.c100.p99}`],
	["Server CPU per 10k requests (ms)", r => r.cpuPer10k * 1000, n => fmt(n, 1), false],
	["Server memory idle / under load (MB)", r => `${fmt(r.rssIdle, 1)} / ${fmt(r.rssLoad, 1)}`],
	["Startup to ready (ms)", r => r.startupMs, n => fmt(n, 1), false],
	["Size on disk (MB)", r => r.sizeMb, n => fmt(n, 1), false]
];

const [js, nestjs, rs] = [results["moleculer-js"], results.nestjs, results["moleculer-rs"]];
const lines = [
	`Machine: ${machine}. Node.js ${process.version}, Moleculer ${moleculer}, NestJS ${nest}; ${rustc}. ${secs} s per run, NATS, JSON serializer, one thread each.`,
	"",
	"| | moleculer-js | NestJS | moleculer-rs | rs vs js | rs vs NestJS |",
	"|---|--:|--:|--:|--:|--:|"
];
const cell = (value, format) => (value == null ? "n/a" : format(value));
const ratio = (a, b, higherIsBetter) => (a == null || b == null ? "" : `${fmt(higherIsBetter ? b / a : a / b, 1)}x`);
for (const [name, get, format = String, higherIsBetter, nestNote] of rows) {
	const [a, n, b] = [get(js), get(nestjs), get(rs)];
	const ratios = typeof a === "string" ? ["", ""] : [ratio(a, b, higherIsBetter), nestNote ? "" : ratio(n, b, higherIsBetter)];
	const cells = [a, n, b].map(v => cell(v, format));
	if (nestNote) cells[1] += " ¹";
	lines.push(`| ${name} | ${cells.join(" | ")} | ${ratios.join(" | ")} |`);
}
lines.push("", "¹ NestJS has no service bus; this is a bare in-process EventEmitter2 call, without contexts or routing, so it is not compared.");
console.log(lines.join("\n"));

mkdirSync(join(here, "results"), { recursive: true });
const file = join(here, "results", `${new Date().toISOString().replace(/[:.]/g, "-")}.json`);
writeFileSync(file, JSON.stringify({ machine, node: process.version, moleculer, nestjs: nest, rustc, secs, reused, results }, null, 2));
console.error(`saved ${file}`);
