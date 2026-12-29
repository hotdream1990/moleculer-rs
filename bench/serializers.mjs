// Compares the serializers: alone (Rust), and in a remote call over NATS (Rust and Node.js).
// Run through serializers.sh. Every number is microseconds; the call figures are the median of the rounds.

import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const url = process.argv[2];
const secs = process.env.BENCH_SECS || "2";
const rounds = Number(process.env.BENCH_ROUNDS || 3);
const here = fileURLToPath(new URL(".", import.meta.url));
const rust = join(here, "../target/release/moleculer-rs-bench");
const js = join(here, "sut/moleculer-js/sut.js");

const row = i => ({
	id: i,
	name: `Nguyễn Văn ${i}`,
	email: `user${i}@example.com`,
	active: i % 2 === 0,
	score: i * 1.5,
	createdAt: "2026-12-28T10:00:00.000Z",
	tags: ["a", "b"]
});
const cases = {
	"Two integers": { a: 5, b: 7 },
	"100 records": { rows: Array.from({ length: 100 }, (_, i) => row(i)) },
	"2,000 floats": { v: Array.from({ length: 2000 }, (_, i) => i * 1.2345) },
	"64 KiB Buffer": { buf: { type: "Buffer", data: Array.from({ length: 64 * 1024 }, (_, i) => (i * 31 + 7) & 255) } }
};

const dir = mkdtempSync(join(tmpdir(), "serializers-"));
const files = Object.fromEntries(
	Object.entries(cases).map(([name, params], i) => {
		const file = join(dir, `case-${i}.json`);
		writeFileSync(file, JSON.stringify(params));
		return [name, file];
	})
);

function table(title, columns, cell) {
	console.log(`\n${title}\n\n| Payload | ${columns.join(" | ")} |\n|---|${columns.map(() => "--:|").join("")}`);
	for (const name of Object.keys(cases)) console.log(`| ${name} | ${columns.map(c => cell(name, c)).join(" | ")} |`);
}
const fmt = us => (us < 10 ? us.toFixed(2) : us < 100 ? us.toFixed(1) : Math.round(us).toLocaleString("en-US"));

const alone = Object.fromEntries(
	Object.entries(files).map(([name, file]) => [name, JSON.parse(execFileSync(rust, ["codec", file]))])
);
table("Serializer alone, Rust: encode + decode (µs)", ["JSON", "JSONExt", "MsgPack", "CBOR"], (n, c) => fmt(alone[n][c]));

async function call(cmd, pre, serializer, name) {
	const env = { ...process.env, BENCH_SERIALIZER: serializer };
	// Node.js sends a real Buffer; Rust holds one as the object in the case file.
	if (name === "64 KiB Buffer" && pre.length) env.BENCH_PAYLOAD = "buffer";
	else env.BENCH_CASE = files[name];
	const stdio = ["ignore", "pipe", "inherit"];
	const server = spawn(cmd, [...pre, "server", url], { env, stdio });
	try {
		await new Promise((resolve, reject) => {
			server.stdout.on("data", d => String(d).includes("ready") && resolve());
			server.on("exit", code => reject(new Error(`${serializer} server exited with ${code}`)));
		});
		const client = spawn(cmd, [...pre, "client", url, secs, "1"], { env, stdio });
		let out = "";
		client.stdout.on("data", d => (out += d));
		const code = await new Promise(resolve => client.on("close", resolve));
		if (code !== 0) throw new Error(`${serializer} client exited with ${code}`);
		const { secs: took, ops } = JSON.parse(out.trim().split("\n").pop());
		return (took * 1e6) / ops;
	} finally {
		server.removeAllListeners("exit");
		server.kill();
		await new Promise(resolve => setTimeout(resolve, 200));
	}
}

const sides = [
	["Rust to Rust", rust, [], ["JSON", "JSONExt", "MsgPack", "CBOR"]],
	["Node.js to Node.js", process.execPath, [js], ["JSON", "JSONExt", "Notepack", "CBOR"]]
];
for (const [title, cmd, pre, serializers] of sides) {
	const samples = {};
	for (let round = 0; round < rounds; round++)
		for (const name of Object.keys(cases))
			for (const s of serializers) (samples[`${name}|${s}`] ??= []).push(await call(cmd, pre, s, name));
	table(`Remote call over NATS, ${title}: time per call (µs)`, serializers, (n, s) => {
		const v = samples[`${n}|${s}`].sort((a, b) => a - b);
		return fmt(v[Math.floor(v.length / 2)]);
	});
}
