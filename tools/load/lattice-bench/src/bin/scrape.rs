//! `lattice-scrape`: two scrapes of a node's metrics, a window apart, as one
//! JSON record.
//!
//! A node puts its metrics on the Fluxor telemetry ring; `fluxor-collect`
//! receives them and serves Prometheus text. This reads that text at both ends
//! of the window and writes each counter's rise and each gauge's last value,
//! with the provenance that makes two records comparable: git SHA, config
//! hash, target, run id and workload.
//!
//! ```text
//! fluxor id-table configs/bare-metal-pi5.yaml -o idtable.json
//! fluxor-collect --id-table idtable.json --prometheus 0.0.0.0:9464 &
//! lattice-scrape --host 127.0.0.1:9464 --window 12 \
//!     --config configs/bare-metal-pi5.yaml --target pi5 \
//!     --label l1-redis --workload "offered=2000,op=set,val=64" \
//!     --out perf/results/l1-redis-$(date +%Y%m%d).json
//! ```
//!
//! `--out -` writes JSON to stdout. A failed scrape fails the run: a record
//! whose start is missing would report totals as rises.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lattice_bench::{
    fnv1a64, http_get, is_cumulative, json_str, parse_exposition, JsonObj, Snapshot,
};

struct Args {
    host: String,
    path: String,
    window_secs: u64,
    config: Option<String>,
    target: String,
    label: String,
    workload: String,
    out: String,
}

fn usage() -> ! {
    eprintln!(
        "lattice-scrape --host <addr:port> [--window N] [--path /metrics]\n\
         \x20  [--config <yaml>] [--target <name>] [--label <name>]\n\
         \x20  [--workload <k=v,...>] [--out <file|->]"
    );
    std::process::exit(2);
}

fn parse_args() -> Args {
    let mut a = Args {
        host: String::new(),
        path: "/metrics".to_string(),
        window_secs: 10,
        config: None,
        target: "linux".to_string(),
        label: "run".to_string(),
        workload: String::new(),
        out: "-".to_string(),
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut next = || it.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--host" => a.host = next(),
            "--path" => a.path = next(),
            "--window" => a.window_secs = next().parse().unwrap_or_else(|_| usage()),
            "--config" => a.config = Some(next()),
            "--target" => a.target = next(),
            "--label" => a.label = next(),
            "--workload" => a.workload = next(),
            "--out" => a.out = next(),
            "-h" | "--help" => usage(),
            other => {
                eprintln!("unknown flag: {other}");
                usage();
            }
        }
    }
    if a.host.is_empty() {
        usage();
    }
    a
}

fn git_sha() -> String {
    std::process::Command::new("git")
        .args(["rev-parse", "--short=12", "HEAD"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".to_string())
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn scrape(host: &str, path: &str) -> Snapshot {
    let scraped = http_get(host, path, Duration::from_secs(5))
        .and_then(|body| String::from_utf8(body).map_err(|e| e.to_string()))
        .and_then(|text| parse_exposition(&text));
    match scraped {
        Ok(samples) => Snapshot::from_samples(&samples),
        Err(e) => {
            eprintln!("[scrape] {host}{path}: {e}");
            std::process::exit(1);
        }
    }
}

fn main() {
    let a = parse_args();

    let config_hash = a
        .config
        .as_ref()
        .and_then(|p| std::fs::read(p).ok())
        .map(|b| format!("{:016x}", fnv1a64(&b)))
        .unwrap_or_else(|| "none".to_string());

    eprintln!("[scrape] start window: {} ({}s)", a.host, a.window_secs);
    let start = scrape(&a.host, &a.path);
    std::thread::sleep(Duration::from_secs(a.window_secs));
    let end = scrape(&a.host, &a.path);
    eprintln!(
        "[scrape] end window: {} start-series, {} end-series",
        start.by_series.len(),
        end.by_series.len()
    );

    let metric_objs: Vec<String> = end
        .by_series
        .iter()
        .map(|(series, &value)| {
            let cumulative = is_cumulative(series);
            let over_window = if cumulative {
                end.counter_delta(&start, series)
            } else {
                value
            };
            JsonObj::new()
                .str("series", series)
                .str("kind", if cumulative { "counter" } else { "gauge" })
                .num("start", start.get(series).unwrap_or(0.0))
                .num("end", value)
                .num("delta_or_value", over_window)
                .render()
        })
        .collect();
    let metrics_arr = format!("[{}]", metric_objs.join(","));

    let record = JsonObj::new()
        .str("schema", "lattice-bench")
        .str("label", &a.label)
        .str("target", &a.target)
        .str("host", &a.host)
        .str("build_git_sha", &git_sha())
        .str("config", a.config.as_deref().unwrap_or(""))
        .str("config_hash", &config_hash)
        .num("run_id_unix", now_unix())
        .num("window_secs", a.window_secs)
        .str("workload", &a.workload)
        .num("start_series_count", start.by_series.len())
        .num("end_series_count", end.by_series.len())
        .raw("metrics", metrics_arr)
        .render();

    if a.out == "-" {
        println!("{record}");
    } else {
        match std::fs::write(&a.out, format!("{record}\n")) {
            Ok(()) => eprintln!("[scrape] wrote {}", a.out),
            Err(e) => {
                eprintln!("[scrape] write {}: {e}", json_str(&a.out));
                std::process::exit(1);
            }
        }
    }
}
