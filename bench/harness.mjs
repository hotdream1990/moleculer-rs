// Runs the same scenarios against each subject (bench/sut/*) and prints a Markdown table.
// Usage: node harness.mjs <nats-url>   (bench/run.sh builds the subjects and starts NATS)
// BENCH_SERVER_CPUS, BENCH_CLIENT_CPUS and BENCH_NATS_CPUS (CPU lists, Linux) pin the subject under test, its
// load generator and nats-server to separate CPUs, so the client and NATS cannot take CPU time from the
// subject or become the limit of the run. Unset, nothing is pinned.
// BENCH_CLIENTS splits the loaded run over that many client processes (default 1), for when one client or
// NATS cannot keep the subject busy; on Linux the table shows how busy the subject, the client and NATS were.
// BENCH_SECS sets the length of each measured run (default 5). BENCH_INFLIGHT sets the number of calls in
// flight of the loaded remote run (default 1000: with 100 the server idles on network round trips and
// the subjects look alike; with 1000 the CPUs fill up).
// BENCH_ONLY=moleculer-rs measures only the listed subjects (comma separated) and takes the others from
// the newest saved result with the same machine, Node.js, Moleculer, NestJS and run length, so a change to
// moleculer-rs does not re-run Node.js subjects that cannot have changed. Without such a result they run.

import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, readdirSync, realpathSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const natsUrl = process.argv[2] || "nats://127.0.0.1:4222";
const secs = Number(process.env.BENCH_SECS || 5);
const inflight = Number(process.env.BENCH_INFLIGHT || 1000);
const clients = Number(process.env.BENCH_CLIENTS || 1);
const rsBinary = join(here, "..", "target", "release", "moleculer-rs-bench");

const subjects = {
	"moleculer-js": { cmd: "node", args: [join(here, "sut", "moleculer-js", "sut.js")] },
	nestjs: { cmd: "node", args: [join(here, "sut", "nestjs", "sut.js")] },
	"moleculer-rs": { cmd: rsBinary, args: [] }
};

const start = (sut, ...args) => {
	const cmd = [subjects[sut].cmd, ...subjects[sut].args, ...args.map(String)];
	const cpus = args[0] === "client" ? process.env.BENCH_CLIENT_CPUS : process.env.BENCH_SERVER_CPUS;
	// taskset execs the command, so the child keeps the pid the harness reads CPU time and memory from.
	const [file, ...rest] = cpus ? ["taskset", "-c", cpus, ...cmd] : cmd;
	return spawn(file, rest, { stdio: ["ignore", "pipe", "inherit"] });
};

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

/** CPU use of the given processes in % of one core while `done` is pending: the median of the busy half-seconds. */
async function watch(pids, done) {
	const ticks = () => pids.map(pid => { try { return cpuSecs(pid); } catch { return null; } });
	let over = false;
	done.then(() => (over = true), () => (over = true));
	const used = pids.map(() => []);
	let last = ticks();
	let t = performance.now();
	while (!over) {
		await sleep(500);
		const now = performance.now();
		const cur = ticks();
		cur.forEach((c, i) => c != null && last[i] != null && used[i].push(((c - last[i]) / ((now - t) / 1000)) * 100));
		last = cur;
		t = now;
	}
	return used.map(a => median(a.filter(x => x > 20)) || 0);
}

const natsPid = (() => {
	try {
		return os.platform() === "linux" ? Number(execFileSync("pgrep", ["-x", "nats-server"]).toString().split("\n")[0]) || null : null;
	} catch {
		return null;
	}
})();

/** The loaded run: `inflight` calls in flight split over `clients` processes. Latencies are the clients' means. */
async function loaded(sut, server) {
	const kids = Array.from({ length: clients }, () => start(sut, "client", natsUrl, secs, Math.ceil(inflight / clients)));
	const results = Promise.all(kids.map(json));
	const pids = [server.pid, ...kids.map(k => k.pid), ...(natsPid ? [natsPid] : [])];
	const watching = os.platform() === "linux" ? watch(pids, results) : Promise.resolve(null);
	const parts = await results;
	const used = await watching;
	const mean = key => Math.round(parts.reduce((sum, p) => sum + p[key], 0) / parts.length);
	const load = { ops: parts.reduce((sum, p) => sum + p.ops, 0), secs: parts[0].secs, p50: mean("p50"), p99: mean("p99"), p999: mean("p999"), max: Math.max(...parts.map(p => p.max)) };
	const util = used && { server: used[0], client: Math.max(...used.slice(1, 1 + clients)), nats: natsPid ? used[1 + clients] : null };
	if (util && (util.client >= 90 || (util.nats ?? 0) >= 90))
		console.error(`   ${sut}: busy client (${Math.round(util.client)}%) or NATS (${Math.round(util.nats ?? 0)}%): they may limit the subject, try BENCH_CLIENTS`);
	return { load, util };
}

async function remote(sut) {
	const server = await run(start(sut, "server", natsUrl), true);
	await sleep(1000);
	const rssIdle = rssMb(server.pid);
	const c1 = await json(start(sut, "client", natsUrl, secs, 1));
	const cpu0 = cpuSecs(server.pid);
	const { load, util } = await loaded(sut, server);
	const cpu = cpuSecs(server.pid) - cpu0;
	const rssLoad = rssMb(server.pid);
	server.kill("SIGTERM");
	// Server CPU per 10k requests, warmup included in the CPU time but not in ops.
	return { c1, load, util, rssIdle, rssLoad, cpuPer10k: (cpu / load.ops) * 10_000 };
}

const MB = 1024 * 1024;

/** Bytes of all the files under a directory, which is what a tarball or an image layer holds (`du` rounds every small file up to disk blocks). */
function dirBytes(dir) {
	let total = 0;
	for (const entry of readdirSync(dir, { withFileTypes: true })) {
		const path = join(dir, entry.name);
		if (entry.isDirectory()) total += dirBytes(path);
		else if (entry.isFile()) total += statSync(path).size;
	}
	return total;
}

/** What a host needs to run the subject: the program with its dependencies, and the runtime it runs on. */
function size(sut) {
	if (sut === "moleculer-rs") {
		// One file holding the program, its dependencies and the Rust runtime; it needs only the C library.
		const mb = statSync(rsBinary).size / MB;
		return { sizeMb: mb, runtimeMb: "none", totalMb: mb };
	}
	const dir = join(here, "sut", sut);
	const sizeMb = (dirBytes(join(dir, "node_modules")) + statSync(join(dir, "sut.js")).size) / MB;
	// The least Node.js a host can run it with: the binary, without npm or the headers.
	const runtimeMb = statSync(realpathSync(process.execPath)).size / MB;
	return { sizeMb, runtimeMb, totalMb: sizeMb + runtimeMb };
}

const moleculer = JSON.parse(readFileSync(join(here, "sut", "moleculer-js", "node_modules", "moleculer", "package.json"))).version;
const nest = JSON.parse(readFileSync(join(here, "sut", "nestjs", "node_modules", "@nestjs", "core", "package.json"))).version;
const pinned = process.env.BENCH_SERVER_CPUS
	? `, subject on CPUs ${process.env.BENCH_SERVER_CPUS}, client on ${process.env.BENCH_CLIENT_CPUS || "any"}, NATS on ${process.env.BENCH_NATS_CPUS || "any"}`
	: "";
const docker = existsSync("/.dockerenv") ? `, in Docker on ${os.availableParallelism()} CPUs${pinned}` : pinned;
const machine = `${os.cpus()[0].model || os.arch()}, ${os.cpus().length} cores, ${os.platform()} ${os.release()}${docker}`;

const only = process.env.BENCH_ONLY ? process.env.BENCH_ONLY.split(",").map(name => name.trim()) : null;
/** The saved numbers of a subject measured under the same conditions, newest first. */
function reuse(sut) {
	const dir = join(here, "results");
	if (!existsSync(dir)) return null;
	const files = readdirSync(dir).filter(name => name.endsWith(".json")).sort().reverse();
	for (const name of files) {
		const saved = JSON.parse(readFileSync(join(dir, name)));
		const same = saved.machine === machine && saved.node === process.version && saved.moleculer === moleculer && saved.nestjs === nest && saved.secs === secs && saved.inflight === inflight && saved.clients === clients;
		if (same && saved.results?.[sut]?.totalMb != null) return { name, numbers: saved.results[sut] };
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
		...size(sut)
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
	[`Remote call, ${inflight} in flight (req/s)`, r => r.load.ops / r.load.secs, fmt, true],
	[`Remote call, ${inflight} in flight, p50 / p99 (µs)`, r => `${r.load.p50} / ${r.load.p99}`],
	["CPU use in that run: subject / client / NATS (% of one core)", r => (r.util ? `${fmt(r.util.server)} / ${fmt(r.util.client)} / ${r.util.nats == null ? "n/a" : fmt(r.util.nats)}` : null)],
	["Server CPU per 10k requests (ms)", r => r.cpuPer10k * 1000, n => fmt(n, 1), false],
	["Server memory idle / under load (MB)", r => `${fmt(r.rssIdle, 1)} / ${fmt(r.rssLoad, 1)}`],
	["Startup to ready (ms)", r => r.startupMs, n => fmt(n, 1), false],
	["Program and dependencies (MB)", r => r.sizeMb, n => fmt(n, 1), false],
	["Runtime to install on the host (MB)", r => r.runtimeMb, n => fmt(n, 1), false],
	["Installed in total (MB)", r => r.totalMb, n => fmt(n, 1), false]
];

const [js, nestjs, rs] = [results["moleculer-js"], results.nestjs, results["moleculer-rs"]];
const lines = [
	`Machine: ${machine}. Node.js ${process.version}, Moleculer ${moleculer}, NestJS ${nest}; ${rustc}. ${secs} s per run, NATS, JSON serializer, one thread each.`,
	"",
	"| | moleculer-js | NestJS | moleculer-rs | rs vs js | rs vs NestJS |",
	"|---|--:|--:|--:|--:|--:|"
];
const cell = (value, format) => (value == null ? "n/a" : typeof value === "string" ? value : format(value));
const ratio = (a, b, higherIsBetter) => (typeof a !== "number" || typeof b !== "number" ? "" : `${fmt(higherIsBetter ? b / a : a / b, 1)}x`);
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
writeFileSync(file, JSON.stringify({ machine, node: process.version, moleculer, nestjs: nest, rustc, secs, inflight, clients, reused, results }, null, 2));
console.error(`saved ${file}`);
