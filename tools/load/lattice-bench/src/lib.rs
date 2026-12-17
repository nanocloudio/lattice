//! Shared logic for the lattice off-DUT benchmark harness: parsing
//! the metrics text `fluxor-collect` serves, a minimal HTTP/1.1 client, a hand-rolled
//! JSON writer, and a log-linear latency histogram with
//! coordinated-omission-aware percentiles. Std-only, no external crates, so it
//! builds on an offline driver host.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// One series of a Prometheus text exposition: its full name with labels, and
/// the value it had.
#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub series: String,
    pub value: f64,
}

/// Whether a series only ever rises, and so reads as a difference over a
/// window. `fluxor-collect` ends counters in `_total`; a histogram's buckets,
/// sum and count are counters too.
pub fn is_cumulative(series: &str) -> bool {
    let name = series.split('{').next().unwrap_or(series);
    ["_total", "_bucket", "_sum", "_count"]
        .iter()
        .any(|suffix| name.ends_with(suffix))
}

/// The samples of a Prometheus text exposition. Label values may hold spaces,
/// so the value is whatever follows the closing brace; a timestamp after it is
/// ignored.
pub fn parse_exposition(text: &str) -> Result<Vec<Sample>, String> {
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let bad = || format!("line {}: not a sample: {line:?}", i + 1);
        let split = match line.rfind('}') {
            Some(at) => at + 1,
            None => line.find(char::is_whitespace).ok_or_else(bad)?,
        };
        let (series, rest) = line.split_at(split);
        let value = rest
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
            .ok_or_else(bad)?;
        out.push(Sample {
            series: series.to_string(),
            value,
        });
    }
    Ok(out)
}

/// A point-in-time scrape, keyed by series for delta computation.
#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub by_series: BTreeMap<String, f64>,
}

impl Snapshot {
    pub fn from_samples(samples: &[Sample]) -> Self {
        Snapshot {
            by_series: samples
                .iter()
                .map(|s| (s.series.clone(), s.value))
                .collect(),
        }
    }

    pub fn get(&self, series: &str) -> Option<f64> {
        self.by_series.get(series).copied()
    }

    /// How far a counter rose since `start`. A counter that fell was reset by
    /// a restart inside the window, and reads as 0.
    pub fn counter_delta(&self, start: &Snapshot, series: &str) -> f64 {
        let end = self.get(series).unwrap_or(0.0);
        let begin = start.get(series).unwrap_or(0.0);
        (end - begin).max(0.0)
    }
}

/// Minimal HTTP/1.1 GET. Returns the response body bytes. Honours
/// `Content-Length`; falls back to read-to-EOF if absent.
pub fn http_get(addr: &str, path: &str, timeout: Duration) -> Result<Vec<u8>, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    let req =
        format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAccept: */*\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    split_http_body(&raw)
}

/// Minimal HTTP/1.1 POST with a binary body. Returns the response status code
/// and body. Used by the load generator to drive `/propose`.
pub fn http_post(
    addr: &str,
    path: &str,
    body: &[u8],
    timeout: Duration,
) -> Result<(u16, Vec<u8>), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\nContent-Type: application/octet-stream\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(body);
    stream
        .write_all(&req)
        .map_err(|e| format!("write request: {e}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read response: {e}"))?;
    let status = parse_status(&raw)?;
    let body = split_http_body(&raw)?;
    Ok((status, body))
}

fn parse_status(raw: &[u8]) -> Result<u16, String> {
    // "HTTP/1.1 NNN ..."
    let line_end = raw.iter().position(|&b| b == b'\r').unwrap_or(raw.len());
    let line = std::str::from_utf8(&raw[..line_end]).map_err(|_| "non-utf8 status line")?;
    line.split(' ')
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("unparseable status line: {line:?}"))
}

fn split_http_body(raw: &[u8]) -> Result<Vec<u8>, String> {
    // Find the CRLFCRLF header/body separator.
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("no header/body separator in HTTP response")?;
    Ok(raw[sep + 4..].to_vec())
}

/// Log-linear latency histogram (microseconds). 64 buckets per power-of-two
/// decade from 1 µs upward; enough resolution for p50/p99/p999 on a request
/// stream without an external HdrHistogram dependency.
pub struct LatencyHist {
    /// buckets[i] counts samples whose value falls in [bound(i), bound(i+1)).
    buckets: Vec<u64>,
    count: u64,
    min: u64,
    max: u64,
    sum: u128,
}

const SUB_BITS: u32 = 6; // 64 sub-buckets per octave
const SUB: usize = 1 << SUB_BITS;

impl Default for LatencyHist {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHist {
    pub fn new() -> Self {
        // 40 octaves × SUB covers ~1 µs .. ~10^12 µs — far past any real RTT.
        LatencyHist {
            buckets: vec![0; 40 * SUB],
            count: 0,
            min: u64::MAX,
            max: 0,
            sum: 0,
        }
    }

    fn bucket_of(us: u64) -> usize {
        if us < SUB as u64 {
            return us as usize;
        }
        let octave = 63 - us.leading_zeros(); // floor(log2(us))
        let sub = (us >> (octave - SUB_BITS)) as usize & (SUB - 1);
        (octave as usize - SUB_BITS as usize + 1) * SUB + sub
    }

    fn value_at(idx: usize) -> u64 {
        if idx < SUB {
            return idx as u64;
        }
        let octave = (idx / SUB) as u32 + SUB_BITS - 1;
        let sub = (idx % SUB) as u64;
        (1u64 << octave) + (sub << (octave - SUB_BITS))
    }

    pub fn record(&mut self, us: u64) {
        let i = Self::bucket_of(us).min(self.buckets.len() - 1);
        self.buckets[i] += 1;
        self.count += 1;
        self.min = self.min.min(us);
        self.max = self.max.max(us);
        self.sum += us as u128;
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn percentile(&self, p: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let target = ((self.count as f64) * p / 100.0).ceil() as u64;
        let mut seen = 0u64;
        for (i, &c) in self.buckets.iter().enumerate() {
            seen += c;
            if seen >= target {
                return Self::value_at(i);
            }
        }
        self.max
    }

    pub fn mean(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            (self.sum / self.count as u128) as u64
        }
    }

    pub fn min(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            self.min
        }
    }

    pub fn max(&self) -> u64 {
        self.max
    }

    /// Merge another histogram into this one (per-thread → global).
    pub fn merge(&mut self, other: &LatencyHist) {
        for (i, &c) in other.buckets.iter().enumerate() {
            self.buckets[i] += c;
        }
        self.count += other.count;
        if other.count > 0 {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
            self.sum += other.sum;
        }
    }
}

/// Minimal JSON object builder — emits a flat/nested object without pulling in
/// serde. Values are pre-formatted strings (numbers, quoted strings, nested
/// objects), so callers control escaping via [`json_str`].
#[derive(Default)]
pub struct JsonObj {
    fields: Vec<(String, String)>,
}

impl JsonObj {
    pub fn new() -> Self {
        JsonObj::default()
    }

    pub fn num(mut self, key: &str, v: impl ToString) -> Self {
        self.fields.push((key.to_string(), v.to_string()));
        self
    }

    pub fn str(mut self, key: &str, v: &str) -> Self {
        self.fields.push((key.to_string(), json_str(v)));
        self
    }

    pub fn raw(mut self, key: &str, v: String) -> Self {
        self.fields.push((key.to_string(), v));
        self
    }

    pub fn render(&self) -> String {
        let mut s = String::from("{");
        for (i, (k, v)) in self.fields.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&json_str(k));
            s.push(':');
            s.push_str(v);
        }
        s.push('}');
        s
    }
}

/// Quote + escape a string as a JSON string literal.
pub fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// FNV-1a 64-bit hash — stable config-hash for the JSON baseline metadata
/// without a crypto dependency.
pub fn fnv1a64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_exposition_parses_to_its_series() {
        let text = "# HELP fluxor_puts_total puts\n# TYPE fluxor_puts_total counter\n\
                    fluxor_puts_total{module=\"kv worker\",module_index=\"3\"} 7\n\
                    fluxor_lag{module=\"consensus\"} -3 1700000000\n\nup 1\n";
        let samples = parse_exposition(text).unwrap();
        assert_eq!(samples.len(), 3);
        assert_eq!(
            samples[0].series,
            "fluxor_puts_total{module=\"kv worker\",module_index=\"3\"}"
        );
        assert_eq!(samples[0].value, 7.0);
        assert_eq!(samples[1].value, -3.0);
        assert_eq!(samples[2].series, "up");
    }

    #[test]
    fn a_line_without_a_value_is_refused() {
        assert!(parse_exposition("fluxor_puts_total{module=\"a\"}").is_err());
        assert!(parse_exposition("<html>").is_err());
    }

    #[test]
    fn counters_and_histogram_parts_are_cumulative_and_gauges_are_not() {
        assert!(is_cumulative("fluxor_puts_total{module=\"a\"}"));
        assert!(is_cumulative("fluxor_fsync_us_bucket{le=\"10\"}"));
        assert!(!is_cumulative("fluxor_commit_index{module=\"a_total\"}"));
    }

    #[test]
    fn a_reset_counter_reads_as_no_rise() {
        let at = |value| {
            Snapshot::from_samples(&[Sample {
                series: "a_total".into(),
                value,
            }])
        };
        assert_eq!(at(50.0).counter_delta(&at(100.0), "a_total"), 0.0);
        assert_eq!(at(150.0).counter_delta(&at(100.0), "a_total"), 50.0);
    }

    #[test]
    fn histogram_percentiles_monotonic() {
        let mut h = LatencyHist::new();
        for v in 1..=1000 {
            h.record(v);
        }
        let p50 = h.percentile(50.0);
        let p99 = h.percentile(99.0);
        assert!(p50 < p99, "p50={p50} p99={p99}");
        assert!(p99 <= h.max());
        assert!(h.min() >= 1);
    }

    #[test]
    fn json_escapes() {
        assert_eq!(json_str("a\"b\\c"), "\"a\\\"b\\\\c\"");
    }
}
