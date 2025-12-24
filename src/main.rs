use bytes::Bytes;
use clap::Parser;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method, Url};
use std::collections::HashMap;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

#[derive(Parser, Debug)]
#[command(name = "request_tester")]
struct Args {
	#[arg(long, env = "TARGET_URL")]
	url: String,
	#[arg(long, env = "METHOD", default_value = "GET")]
	method: String,
	#[arg(long, env = "TOTAL", default_value_t = 10000)]
	total: u64,
	#[arg(long, env = "CONCURRENCY", default_value_t = 200)]
	concurrency: usize,
	#[arg(long, env = "RPS", default_value_t = 0.0)]
	rps: f64,
	#[arg(long, env = "TIMEOUT", default_value_t = 10_000)]
	timeout_ms: u64,
	#[arg(long, env = "DURATION", default_value_t = 0)]
	duration_ms: u64,
	#[arg(long, env = "REPORT_EVERY", default_value_t = 1000)]
	report_every: u64,
	#[arg(long, env = "INSECURE", default_value_t = false)]
	insecure: bool,
	#[arg(long, env = "HEADERS_JSON")]
	headers: Option<String>,
	#[arg(long, env = "BODY")]
	body: Option<String>,
	#[arg(long, env = "BODY_FILE")]
	body_file: Option<String>,
}

struct RateLimiter {
	interval: Duration,
	next_time: Mutex<Instant>,
}

impl RateLimiter {
	fn new(rps: f64) -> Option<Self> {
		if rps <= 0.0 || !rps.is_finite() {
			return None;
		}
		Some(Self {
			interval: Duration::from_secs_f64(1.0 / rps),
			next_time: Mutex::new(Instant::now()),
		})
	}

	async fn wait(&self) {
		let now = Instant::now();
		let mut next_time = self.next_time.lock().await;
		let scheduled = if *next_time > now { *next_time } else { now };
		*next_time = scheduled + self.interval;
		drop(next_time);

		if let Some(delay) = scheduled.checked_duration_since(now) {
			if !delay.is_zero() {
				sleep(delay).await;
			}
		}
	}
}

struct Stats {
	completed: AtomicU64,
	ok: AtomicU64,
	errors: AtomicU64,
	timeouts: AtomicU64,
	latency_sum_ms: AtomicU64,
	latency_min_ms: AtomicU64,
	latency_max_ms: AtomicU64,
	status_counts: Mutex<HashMap<u16, u64>>,
}

impl Stats {
	fn new() -> Self {
		Self {
			completed: AtomicU64::new(0),
			ok: AtomicU64::new(0),
			errors: AtomicU64::new(0),
			timeouts: AtomicU64::new(0),
			latency_sum_ms: AtomicU64::new(0),
			latency_min_ms: AtomicU64::new(u64::MAX),
			latency_max_ms: AtomicU64::new(0),
			status_counts: Mutex::new(HashMap::new()),
		}
	}
}

fn update_min(target: &AtomicU64, value: u64) {
	let mut current = target.load(Ordering::Relaxed);
	while value < current {
		match target.compare_exchange(current, value, Ordering::Relaxed, Ordering::Relaxed) {
			Ok(_) => break,
			Err(next) => current = next,
		}
	}
}

fn update_max(target: &AtomicU64, value: u64) {
	let mut current = target.load(Ordering::Relaxed);
	while value > current {
		match target.compare_exchange(current, value, Ordering::Relaxed, Ordering::Relaxed) {
			Ok(_) => break,
			Err(next) => current = next,
		}
	}
}

async fn record(
	stats: &Stats,
	status_code: Option<u16>,
	duration_ms: u64,
	is_timeout: bool,
	report_every: u64,
	start_time: Instant,
) {
	let completed = stats.completed.fetch_add(1, Ordering::Relaxed) + 1;
	stats
		.latency_sum_ms
		.fetch_add(duration_ms, Ordering::Relaxed);
	update_min(&stats.latency_min_ms, duration_ms);
	update_max(&stats.latency_max_ms, duration_ms);

	if is_timeout {
		stats.timeouts.fetch_add(1, Ordering::Relaxed);
	}

	match status_code {
		Some(code) => {
			if (200..=299).contains(&code) {
				stats.ok.fetch_add(1, Ordering::Relaxed);
			} else {
				stats.errors.fetch_add(1, Ordering::Relaxed);
			}
			let mut map = stats.status_counts.lock().await;
			*map.entry(code).or_insert(0) += 1;
		}
		None => {
			stats.errors.fetch_add(1, Ordering::Relaxed);
		}
	}

	if report_every > 0 && completed % report_every == 0 {
		let elapsed = start_time.elapsed().as_secs_f64();
		let rps = if elapsed > 0.0 {
			completed as f64 / elapsed
		} else {
			0.0
		};
		println!(
			"Progress {} | ok {} | err {} | {:.1} rps",
			completed,
			stats.ok.load(Ordering::Relaxed),
			stats.errors.load(Ordering::Relaxed),
			rps
		);
	}
}

fn parse_headers(raw: Option<&String>) -> HeaderMap {
	let mut headers = HeaderMap::new();
	let raw = match raw {
		Some(value) => value,
		None => return headers,
	};

	let parsed: HashMap<String, String> = match serde_json::from_str(raw) {
		Ok(map) => map,
		Err(_) => {
			eprintln!("Failed to parse HEADERS_JSON/--headers as JSON. Ignoring.");
			return headers;
		}
	};

	for (key, value) in parsed {
		let name = match HeaderName::from_bytes(key.as_bytes()) {
			Ok(name) => name,
			Err(_) => continue,
		};
		let value = match HeaderValue::from_str(&value) {
			Ok(value) => value,
			Err(_) => continue,
		};
		headers.insert(name, value);
	}

	headers
}

fn parse_body(body: Option<String>, body_file: Option<String>) -> Option<Bytes> {
	if let Some(path) = body_file {
		match fs::read(path) {
			Ok(data) => return Some(Bytes::from(data)),
			Err(err) => {
				eprintln!("Failed to read body file: {}", err);
				return None;
			}
		}
	}

	body.map(Bytes::from)
}

#[tokio::main]
async fn main() {
	let args = Args::parse();

	if args.concurrency == 0 {
		eprintln!("CONCURRENCY/--concurrency must be > 0.");
		std::process::exit(1);
	}
	if args.total == 0 && args.duration_ms == 0 {
		eprintln!("TOTAL/--total or DURATION/--duration must be > 0.");
		std::process::exit(1);
	}
	if args.rps < 0.0 {
		eprintln!("RPS/--rps must be >= 0.");
		std::process::exit(1);
	}

	let url = match Url::parse(&args.url) {
		Ok(url) => url,
		Err(err) => {
			eprintln!("Invalid URL: {}", err);
			std::process::exit(1);
		}
	};
	let method = match Method::from_bytes(args.method.to_uppercase().as_bytes()) {
		Ok(method) => method,
		Err(_) => {
			eprintln!("Invalid HTTP method.");
			std::process::exit(1);
		}
	};

	let headers = parse_headers(args.headers.as_ref());
	let body = parse_body(args.body, args.body_file);

	let client = match Client::builder()
		.pool_max_idle_per_host(args.concurrency)
		.timeout(Duration::from_millis(args.timeout_ms))
		.danger_accept_invalid_certs(args.insecure)
		.build()
	{
		Ok(client) => client,
		Err(err) => {
			eprintln!("Failed to build HTTP client: {}", err);
			std::process::exit(1);
		}
	};

	let start_time = Instant::now();
	let duration_limit = if args.duration_ms > 0 {
		Some(Duration::from_millis(args.duration_ms))
	} else {
		None
	};
	let rate_limiter = RateLimiter::new(args.rps).map(Arc::new);
	let stats = Arc::new(Stats::new());
	let next_index = Arc::new(AtomicU64::new(0));

	let total_display = if args.duration_ms > 0 {
		"time-based".to_string()
	} else {
		args.total.to_string()
	};
	let rps_display = if args.rps > 0.0 {
		format!("{:.1}", args.rps)
	} else {
		"max".to_string()
	};

	println!(
		"Target {} | method {} | concurrency {} | rps {} | total {}",
		url, method, args.concurrency, rps_display, total_display
	);

	let mut handles = Vec::with_capacity(args.concurrency);
	for _ in 0..args.concurrency {
		let client = client.clone();
		let url = url.clone();
		let method = method.clone();
		let headers = headers.clone();
		let body = body.clone();
		let stats = Arc::clone(&stats);
		let next_index = Arc::clone(&next_index);
		let rate_limiter = rate_limiter.clone();
		let report_every = args.report_every;
		let total = args.total;
		let duration_limit = duration_limit.clone();
		let start_time = start_time;

		handles.push(tokio::spawn(async move {
			loop {
				if let Some(limit) = duration_limit {
					if start_time.elapsed() >= limit {
						break;
					}
				}

				if total > 0 {
					let current = next_index.fetch_add(1, Ordering::Relaxed);
					if current >= total {
						break;
					}
				}

				if let Some(limiter) = rate_limiter.as_ref() {
					limiter.wait().await;
					if let Some(limit) = duration_limit {
						if start_time.elapsed() >= limit {
							break;
						}
					}
				}

				let request_start = Instant::now();
				let mut request = client.request(method.clone(), url.clone()).headers(headers.clone());
				if let Some(body) = body.clone() {
					request = request.body(body);
				}

				match request.send().await {
					Ok(response) => {
						let status = response.status().as_u16();
						let body_result = response.bytes().await;
						let duration_ms = request_start.elapsed().as_millis() as u64;
						match body_result {
							Ok(_) => {
								record(
									&stats,
									Some(status),
									duration_ms,
									false,
									report_every,
									start_time,
								)
								.await;
							}
							Err(err) => {
								record(
									&stats,
									None,
									duration_ms,
									err.is_timeout(),
									report_every,
									start_time,
								)
								.await;
							}
						}
					}
					Err(err) => {
						let duration_ms = request_start.elapsed().as_millis() as u64;
						record(
							&stats,
							None,
							duration_ms,
							err.is_timeout(),
							report_every,
							start_time,
						)
						.await;
					}
				}
			}
		}));
	}

	for handle in handles {
		let _ = handle.await;
	}

	let elapsed_ms = start_time.elapsed().as_millis() as u64;
	let completed = stats.completed.load(Ordering::Relaxed);
	let ok = stats.ok.load(Ordering::Relaxed);
	let errors = stats.errors.load(Ordering::Relaxed);
	let timeouts = stats.timeouts.load(Ordering::Relaxed);
	let latency_sum = stats.latency_sum_ms.load(Ordering::Relaxed);
	let latency_min = stats.latency_min_ms.load(Ordering::Relaxed);
	let latency_max = stats.latency_max_ms.load(Ordering::Relaxed);

	let elapsed_secs = elapsed_ms as f64 / 1000.0;
	let rps = if elapsed_secs > 0.0 {
		completed as f64 / elapsed_secs
	} else {
		0.0
	};
	let avg_latency = if completed > 0 {
		latency_sum as f64 / completed as f64
	} else {
		0.0
	};
	let latency_min = if latency_min == u64::MAX { 0 } else { latency_min };

	let status_summary = {
		let map = stats.status_counts.lock().await;
		let mut counts: Vec<(u16, u64)> = map.iter().map(|(k, v)| (*k, *v)).collect();
		counts.sort_by(|a, b| b.1.cmp(&a.1));
		counts
			.into_iter()
			.take(10)
			.map(|(code, count)| format!("{}:{}", code, count))
			.collect::<Vec<_>>()
			.join(" ")
	};

	println!(
		"Done {} in {}ms | ok {} | err {} | timeout {} | {:.1} rps",
		completed, elapsed_ms, ok, errors, timeouts, rps
	);
	println!(
		"Latency ms avg {:.1} min {} max {}",
		avg_latency, latency_min, latency_max
	);
	if !status_summary.is_empty() {
		println!("Status counts {}", status_summary);
	}
}
