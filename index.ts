import { readFileSync } from "fs";
import http from "http";
import https from "https";
import { performance } from "perf_hooks";

type StatusCounts = Record<number, number>;

const argv = process.argv.slice(2);

function readArg(name: string): string | undefined {
	const prefix = `${name}=`;
	for (const arg of argv) {
		if (arg.startsWith(prefix)) {
			return arg.slice(prefix.length);
		}
	}
	const index = argv.indexOf(name);
	if (index !== -1 && index + 1 < argv.length) {
		return argv[index + 1];
	}
	return undefined;
}

function readInt(name: string, fallback: number): number {
	const raw = readArg(name) ?? process.env[name.replace(/^--/, "")];
	if (!raw) return fallback;
	const parsed = Number.parseInt(raw, 10);
	return Number.isFinite(parsed) ? parsed : fallback;
}

function readNumber(name: string, fallback: number): number {
	const raw = readArg(name) ?? process.env[name.replace(/^--/, "")];
	if (!raw) return fallback;
	const parsed = Number.parseFloat(raw);
	return Number.isFinite(parsed) ? parsed : fallback;
}

function readBool(name: string): boolean {
	const raw = readArg(name) ?? process.env[name.replace(/^--/, "")];
	return raw === "1" || raw === "true" || raw === "yes";
}

function readString(name: string): string | undefined {
	return readArg(name) ?? process.env[name.replace(/^--/, "")];
}

function parseHeaders(): Record<string, string> {
	const raw = readString("--headers") ?? process.env.HEADERS_JSON;
	if (!raw) return {};
	try {
		const parsed = JSON.parse(raw) as Record<string, string>;
		return parsed ?? {};
	} catch {
		console.warn("Failed to parse HEADERS_JSON/--headers as JSON. Ignoring.");
		return {};
	}
}

function readBody(): Buffer | undefined {
	const bodyFile = readString("--body-file") ?? process.env.BODY_FILE;
	const body = readString("--body") ?? process.env.BODY;
	if (bodyFile) return readFileSync(bodyFile);
	if (body) return Buffer.from(body, "utf8");
	return undefined;
}

async function run() {
	const targetUrl = readString("--url") ?? process.env.TARGET_URL;
	if (!targetUrl) {
		console.error("TARGET_URL or --url is required.");
		process.exit(1);
	}

	const url = new URL(targetUrl);
	const method = (
		readString("--method") ??
		process.env.METHOD ??
		"GET"
	).toUpperCase();
	const totalRequests = readInt("--total", 100000);
	const concurrency = readInt("--concurrency", 200);
	const rps = readNumber("--rps", 0);
	const timeoutMs = readInt("--timeout", 10_000);
	const durationMs = readInt("--duration", 0);
	const reportEvery = readInt("--report-every", 10000);
	const insecureTls = readBool("--insecure");

	if (concurrency <= 0) {
		console.error("CONCURRENCY/--concurrency must be > 0.");
		process.exit(1);
	}
	if (totalRequests <= 0 && durationMs <= 0) {
		console.error(
			"TOTAL_REQUESTS/--total or DURATION_MS/--duration must be > 0.",
		);
		process.exit(1);
	}
	if (rps < 0) {
		console.error("RPS/--rps must be >= 0.");
		process.exit(1);
	}

	const headers = parseHeaders();
	const body = readBody();
	if (body && !headers["content-length"]) {
		headers["content-length"] = body.length.toString();
	}

	const agentOptions: http.AgentOptions = {
		keepAlive: true,
		maxSockets: concurrency,
		maxFreeSockets: concurrency,
	};
	const agent =
		url.protocol === "https:"
			? new https.Agent({ ...agentOptions, rejectUnauthorized: !insecureTls })
			: new http.Agent(agentOptions);

	const requestFn = url.protocol === "https:" ? https.request : http.request;

	let nextIndex = 0;
	let completed = 0;
	let ok = 0;
	let errors = 0;
	let timeouts = 0;
	let latencySum = 0;
	let latencyMin = Number.POSITIVE_INFINITY;
	let latencyMax = 0;
	const statusCounts: StatusCounts = {};
	const startTime = Date.now();
	const endTime = durationMs > 0 ? startTime + durationMs : 0;

	function record(statusCode: number | null, duration: number, err?: Error) {
		completed++;
		latencySum += duration;
		latencyMin = Math.min(latencyMin, duration);
		latencyMax = Math.max(latencyMax, duration);

		if (err && err.message === "timeout") {
			timeouts++;
		}

		if (statusCode && statusCode >= 200 && statusCode < 300) {
			ok++;
		} else {
			errors++;
		}
		if (statusCode) {
			statusCounts[statusCode] = (statusCounts[statusCode] ?? 0) + 1;
		}

		if (reportEvery > 0 && completed % reportEvery === 0) {
			const elapsedMs = Date.now() - startTime;
			const rps = elapsedMs > 0 ? (completed / elapsedMs) * 1000 : 0;
			console.log(
				`Progress ${completed} | ok ${ok} | err ${errors} | ${rps.toFixed(1)} rps`,
			);
		}
	}

	function makeRequest(): Promise<void> {
		return new Promise((resolve) => {
			const startedAt = Date.now();
			const req = requestFn(
				{
					agent,
					method,
					headers,
					hostname: url.hostname,
					port: url.port,
					path: `${url.pathname}${url.search}`,
				},
				(res) => {
					res.on("data", () => {});
					res.on("end", () => {
						record(res.statusCode ?? 0, Date.now() - startedAt);
						resolve();
					});
				},
			);

			req.on("error", (err) => {
				record(null, Date.now() - startedAt, err);
				resolve();
			});

			if (timeoutMs > 0) {
				req.setTimeout(timeoutMs, () => {
					req.destroy(new Error("timeout"));
				});
			}

			if (body) {
				req.write(body);
			}
			req.end();
		});
	}

	async function worker() {
		while (true) {
			if (endTime > 0 && Date.now() >= endTime) break;
			if (totalRequests > 0) {
				const current = nextIndex++;
				if (current >= totalRequests) break;
			}
			await makeRequest();
		}
	}

	console.log(
		`Target ${url.toString()} | method ${method} | concurrency ${concurrency} | rps ${
			rps > 0 ? rps : "max"
		} | total ${durationMs > 0 ? "time-based" : totalRequests}`,
	);

	const workers = Array.from({ length: concurrency }, () => worker());
	await Promise.all(workers);

	const duration = Date.now() - startTime;
	const rpss = duration > 0 ? (completed / duration) * 1000 : 0;
	const avgLatency = completed > 0 ? latencySum / completed : 0;
	const statusSummary = Object.entries(statusCounts)
		.sort((a, b) => Number(b[1]) - Number(a[1]))
		.slice(0, 10)
		.map(([code, count]) => `${code}:${count}`)
		.join(" ");

	console.log(
		`Done ${completed} in ${duration}ms | ok ${ok} | err ${errors} | timeout ${timeouts} | ${rpss.toFixed(
			1,
		)} rps`,
	);
	console.log(
		`Latency ms avg ${avgLatency.toFixed(1)} min ${Math.max(
			0,
			latencyMin,
		)} max ${latencyMax}`,
	);
	if (statusSummary) {
		console.log(`Status counts ${statusSummary}`);
	}
}

run().catch((err) => {
	console.error(err);
	process.exit(1);
});
