//! `twill-bench coldstart` — the cold-start budget for the Cloud Run embedded
//! profile (#141): **first-query latency** of a cold instance opening a small
//! object-store database — `ObjectStorage` recovery (LIST + GET per commit-log
//! segment), the writer-lease acquire (lease GET + conditional PUT + the
//! sealing barrier PUT), the engine's WAL replay, and the first `SELECT` —
//! reported as p50/p95 over repeated trials, for several database sizes.
//!
//! There are no cloud credentials in CI, and the engine has no native GCS
//! client yet (`gs://` resolves to the [`FsObjectStore`] floor), so by default
//! the run goes through the object-client seam over an in-memory store wrapped
//! in [`LatencyStore`], which charges each request a latency drawn from a
//! seeded **GCS-like model** ([`LatencyModel::gcs`]; assumptions documented on
//! it and in `pages/docs/deploy-cloud-run.html`). The default *virtual clock*
//! adds each request's modelled latency to the measured CPU time instead of
//! sleeping: exact for today's open path, which issues every object request
//! sequentially (`--sleep` really sleeps, as a cross-check).
//!
//! Against real storage: `--store fs --root <dir> --model none` measures a
//! directory-backed store with no injected latency — point `<dir>` at a Cloud
//! Storage FUSE mount (Cloud Run volume mount / gcsfuse) to get real GCS
//! numbers through the same code path.

use engine::{Connection, LeaseMode, LeaseOptions};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use twill_storage::object::GetResult;
use twill_storage::{
    block_on, FsObjectStore, MemObjectStore, ObjectConfig, ObjectError, ObjectStorage, ObjectStore,
};

const PREFIX: &str = "db/coldstart/";

/// Per-request latency model: a log-normal time-to-first-byte (given by its
/// median and p95) plus a size-proportional transfer time.
#[derive(Clone, Copy, Debug)]
pub struct LatencyModel {
    pub name: &'static str,
    /// (median, p95) ms for a GET's time to first byte.
    pub get_ms: (f64, f64),
    /// (median, p95) ms for a PUT / conditional PUT (incl. commit).
    pub put_ms: (f64, f64),
    /// (median, p95) ms per LIST page of up to 1000 keys.
    pub list_ms: (f64, f64),
    /// (median, p95) ms for a DELETE.
    pub delete_ms: (f64, f64),
    /// Per-stream transfer throughput, MB/s (0 = free).
    pub mb_per_s: f64,
}

impl LatencyModel {
    /// A same-region GCS model as seen from Cloud Run (assumptions, NOT
    /// measurements): small-object GET first byte p50 30 ms / p95 80 ms;
    /// conditional PUT (`ifGenerationMatch`) p50 45 ms / p95 120 ms; LIST
    /// p50 35 ms / p95 90 ms per 1000-key page; DELETE p50 30 / p95 80 ms;
    /// 100 MB/s per stream. Deliberately on the conservative side of the
    /// tens-of-milliseconds first-byte latency GCS documents for standard
    /// storage in-region.
    pub const fn gcs() -> LatencyModel {
        LatencyModel {
            name: "gcs",
            get_ms: (30.0, 80.0),
            put_ms: (45.0, 120.0),
            list_ms: (35.0, 90.0),
            delete_ms: (30.0, 80.0),
            mb_per_s: 100.0,
        }
    }

    /// No injected latency (real storage, or a CPU-only baseline).
    pub const fn none() -> LatencyModel {
        LatencyModel {
            name: "none",
            get_ms: (0.0, 0.0),
            put_ms: (0.0, 0.0),
            list_ms: (0.0, 0.0),
            delete_ms: (0.0, 0.0),
            mb_per_s: 0.0,
        }
    }
}

/// Deterministic xorshift64* with Box-Muller normals (no dependency).
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next_f64(&mut self) -> f64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let v = self.0.wrapping_mul(0x2545_F491_4F6C_DD1D);
        ((v >> 11) as f64 + 0.5) / (1u64 << 53) as f64
    }
    fn normal(&mut self) -> f64 {
        let (u1, u2) = (self.next_f64(), self.next_f64());
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
    /// Log-normal sample with the given median and p95 (ms).
    fn lognormal(&mut self, (median, p95): (f64, f64)) -> f64 {
        if median <= 0.0 {
            return 0.0;
        }
        let sigma = (p95 / median).ln() / 1.644_853_6;
        median * (sigma * self.normal()).exp()
    }
}

/// Per-kind request counters of one cold open.
#[derive(Default, Clone, Copy, Debug)]
pub struct OpCounts {
    pub get: u64,
    pub put: u64,
    pub list: u64,
    pub delete: u64,
    pub bytes_read: u64,
}

/// An [`ObjectStore`] wrapper charging every request a modelled latency —
/// either slept for real or accumulated on a virtual clock.
pub struct LatencyStore {
    inner: Arc<dyn ObjectStore>,
    model: LatencyModel,
    rng: std::sync::Mutex<Rng>,
    sleep: bool,
    virtual_ns: AtomicU64,
    get: AtomicU64,
    put: AtomicU64,
    list: AtomicU64,
    delete: AtomicU64,
    bytes_read: AtomicU64,
}

impl LatencyStore {
    pub fn new(
        inner: Arc<dyn ObjectStore>,
        model: LatencyModel,
        seed: u64,
        sleep: bool,
    ) -> LatencyStore {
        LatencyStore {
            inner,
            model,
            rng: std::sync::Mutex::new(Rng::new(seed)),
            sleep,
            virtual_ns: AtomicU64::new(0),
            get: AtomicU64::new(0),
            put: AtomicU64::new(0),
            list: AtomicU64::new(0),
            delete: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        }
    }

    fn charge(&self, base: (f64, f64), bytes: usize, pages: usize) {
        let mut ms = 0.0;
        {
            let mut rng = self.rng.lock().unwrap();
            for _ in 0..pages.max(1) {
                ms += rng.lognormal(base);
            }
        }
        if self.model.mb_per_s > 0.0 {
            ms += bytes as f64 / (self.model.mb_per_s * 1_000_000.0) * 1000.0;
        }
        let d = Duration::from_secs_f64(ms / 1000.0);
        if self.sleep {
            std::thread::sleep(d);
        } else {
            self.virtual_ns
                .fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
        }
    }

    /// Modelled I/O time accumulated on the virtual clock (0 with `--sleep`).
    pub fn virtual_io(&self) -> Duration {
        Duration::from_nanos(self.virtual_ns.load(Ordering::Relaxed))
    }

    pub fn counts(&self) -> OpCounts {
        OpCounts {
            get: self.get.load(Ordering::Relaxed),
            put: self.put.load(Ordering::Relaxed),
            list: self.list.load(Ordering::Relaxed),
            delete: self.delete.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

#[async_trait::async_trait]
impl ObjectStore for LatencyStore {
    async fn get(&self, key: &str) -> Result<Option<GetResult>, ObjectError> {
        let r = self.inner.get(key).await?;
        let n = r.as_ref().map_or(0, |g| g.bytes.len());
        self.get.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
        self.charge(self.model.get_ms, n, 1);
        Ok(r)
    }
    async fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<String, ObjectError> {
        self.put.fetch_add(1, Ordering::Relaxed);
        self.charge(self.model.put_ms, bytes.len(), 1);
        self.inner.put_if_absent(key, bytes).await
    }
    async fn put_if_match(
        &self,
        key: &str,
        bytes: &[u8],
        etag: &String,
    ) -> Result<String, ObjectError> {
        self.put.fetch_add(1, Ordering::Relaxed);
        self.charge(self.model.put_ms, bytes.len(), 1);
        self.inner.put_if_match(key, bytes, etag).await
    }
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<String, ObjectError> {
        self.put.fetch_add(1, Ordering::Relaxed);
        self.charge(self.model.put_ms, bytes.len(), 1);
        self.inner.put(key, bytes).await
    }
    async fn delete(&self, key: &str) -> Result<(), ObjectError> {
        self.delete.fetch_add(1, Ordering::Relaxed);
        self.charge(self.model.delete_ms, 0, 1);
        self.inner.delete(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>, ObjectError> {
        let keys = self.inner.list(prefix).await?;
        let pages = keys.len().div_ceil(1000);
        self.list.fetch_add(pages.max(1) as u64, Ordering::Relaxed);
        self.charge(self.model.list_ms, 0, pages);
        Ok(keys)
    }
}

/// Parsed `coldstart` flags.
#[derive(Clone, Debug)]
pub struct ColdStartOpts {
    pub sizes_mb: Vec<f64>,
    pub trials: usize,
    pub row_bytes: usize,
    pub batch_rows: usize,
    pub model: LatencyModel,
    pub sleep: bool,
    pub seed: u64,
    /// `None` = in-memory store; `Some(dir)` = an [`FsObjectStore`] at `dir`.
    pub root: Option<std::path::PathBuf>,
    pub json: bool,
}

impl Default for ColdStartOpts {
    fn default() -> ColdStartOpts {
        ColdStartOpts {
            sizes_mb: vec![1.0, 10.0, 100.0],
            trials: 20,
            row_bytes: 1000,
            batch_rows: 500,
            model: LatencyModel::gcs(),
            sleep: false,
            seed: 141,
            root: None,
            json: false,
        }
    }
}

impl ColdStartOpts {
    pub fn parse(args: &[String]) -> Result<ColdStartOpts, String> {
        let mut o = ColdStartOpts::default();
        let mut store_fs = false;
        let mut it = args.iter();
        while let Some(a) = it.next() {
            let mut val = |name: &str| {
                it.next()
                    .cloned()
                    .ok_or_else(|| format!("{name} needs a value"))
            };
            match a.as_str() {
                "--sizes-mb" => {
                    o.sizes_mb = val(a)?
                        .split(',')
                        .map(|s| {
                            s.trim()
                                .parse::<f64>()
                                .map_err(|e| format!("--sizes-mb: {e}"))
                        })
                        .collect::<Result<_, _>>()?
                }
                "--trials" => o.trials = val(a)?.parse().map_err(|e| format!("--trials: {e}"))?,
                "--row-bytes" => {
                    o.row_bytes = val(a)?.parse().map_err(|e| format!("--row-bytes: {e}"))?
                }
                "--batch-rows" => {
                    o.batch_rows = val(a)?.parse().map_err(|e| format!("--batch-rows: {e}"))?
                }
                "--seed" => o.seed = val(a)?.parse().map_err(|e| format!("--seed: {e}"))?,
                "--model" => {
                    o.model = match val(a)?.as_str() {
                        "gcs" => LatencyModel::gcs(),
                        "none" => LatencyModel::none(),
                        m => return Err(format!("--model must be gcs or none, got {m}")),
                    }
                }
                "--store" => {
                    store_fs = match val(a)?.as_str() {
                        "mem" => false,
                        "fs" => true,
                        s => return Err(format!("--store must be mem or fs, got {s}")),
                    }
                }
                "--root" => o.root = Some(val(a)?.into()),
                "--sleep" => o.sleep = true,
                "--json" => o.json = true,
                other => return Err(format!("unknown coldstart flag {other}")),
            }
        }
        if store_fs && o.root.is_none() {
            return Err("--store fs needs --root <dir>".into());
        }
        if !store_fs {
            o.root = None;
        }
        if o.trials == 0 || o.batch_rows == 0 || o.row_bytes == 0 {
            return Err("--trials, --batch-rows and --row-bytes must be > 0".into());
        }
        Ok(o)
    }
}

/// One size's result.
#[derive(Clone, Debug)]
pub struct SizeResult {
    pub target_mb: f64,
    pub rows: usize,
    pub stored_bytes: u64,
    pub log_segments: usize,
    pub ops: OpCounts,
    /// Sorted first-query latencies (ms), one per trial.
    pub first_query_ms: Vec<f64>,
    /// Median CPU (non-I/O) share, ms.
    pub cpu_ms_p50: f64,
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

impl SizeResult {
    pub fn p50(&self) -> f64 {
        pct(&self.first_query_ms, 50.0)
    }
    pub fn p95(&self) -> f64 {
        pct(&self.first_query_ms, 95.0)
    }
}

/// Write `rows` rows of `row_bytes` into a fresh database over `base`.
fn build(base: Arc<dyn ObjectStore>, rows: usize, o: &ColdStartOpts) -> Result<(), String> {
    let storage = ObjectStorage::with_store(base, PREFIX, ObjectConfig::default())
        .map_err(|e| e.to_string())?;
    let takeover = LeaseOptions {
        mode: LeaseMode::TakeOver,
        ..LeaseOptions::default()
    };
    let mut c =
        Connection::open_with_storage(Box::new(storage), &takeover).map_err(|e| e.message)?;
    c.exec("CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT)")
        .map_err(|e| e.message)?;
    let filler = "x".repeat(o.row_bytes);
    let mut id = 0usize;
    while id < rows {
        let n = o.batch_rows.min(rows - id);
        let values: Vec<String> = (0..n)
            .map(|k| format!("({}, '{filler}')", id + k + 1))
            .collect();
        c.exec(&format!("INSERT INTO kv VALUES {}", values.join(", ")))
            .map_err(|e| e.message)?;
        id += n;
    }
    c.drain().map_err(|e| e.message)?;
    Ok(())
}

/// Bytes stored and log segments under the database prefix.
fn footprint(base: &Arc<dyn ObjectStore>) -> (u64, usize) {
    let keys = block_on(base.list(PREFIX)).unwrap_or_default();
    let segs = keys.iter().filter(|k| k.contains("/log/")).count();
    let bytes = keys
        .iter()
        .filter_map(|k| block_on(base.get(k)).ok().flatten())
        .map(|g| g.bytes.len() as u64)
        .sum();
    (bytes, segs)
}

/// Measure one size: build, then `trials` cold opens + first query.
pub fn measure_size(target_mb: f64, o: &ColdStartOpts) -> Result<SizeResult, String> {
    let rows = ((target_mb * 1_000_000.0) / o.row_bytes as f64)
        .ceil()
        .max(1.0) as usize;
    let base: Arc<dyn ObjectStore> = match &o.root {
        None => Arc::new(MemObjectStore::new()),
        Some(root) => {
            let dir = root.join(format!("coldstart-{target_mb}mb-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            Arc::new(FsObjectStore::open(&dir).map_err(|e| e.to_string())?)
        }
    };
    build(base.clone(), rows, o)?;
    let (stored_bytes, log_segments) = footprint(&base);

    let takeover = LeaseOptions {
        mode: LeaseMode::TakeOver,
        ..LeaseOptions::default()
    };
    let mut lat = Vec::with_capacity(o.trials);
    let mut cpu = Vec::with_capacity(o.trials);
    let mut ops = OpCounts::default();
    for trial in 0..o.trials {
        let store = Arc::new(LatencyStore::new(
            base.clone(),
            o.model,
            o.seed ^ ((trial as u64 + 1) << 20) ^ target_mb.to_bits(),
            o.sleep,
        ));
        let t0 = Instant::now();
        let storage = ObjectStorage::with_store(
            store.clone() as Arc<dyn ObjectStore>,
            PREFIX,
            ObjectConfig::default(),
        )
        .map_err(|e| e.to_string())?;
        let mut c =
            Connection::open_with_storage(Box::new(storage), &takeover).map_err(|e| e.message)?;
        let rs = c
            .query("SELECT v FROM kv WHERE id = 1")
            .map_err(|e| e.message)?;
        let wall = t0.elapsed();
        if rs.rows.len() != 1 {
            return Err("first query returned no row".into());
        }
        let io = store.virtual_io();
        lat.push((wall + io).as_secs_f64() * 1000.0);
        cpu.push(wall.as_secs_f64() * 1000.0);
        ops = store.counts();
        // Not timed: a clean shutdown releases the lease for the next trial.
        let _ = c.drain();
    }
    lat.sort_by(|a, b| a.partial_cmp(b).unwrap());
    cpu.sort_by(|a, b| a.partial_cmp(b).unwrap());
    if let Some(root) = &o.root {
        let _ = std::fs::remove_dir_all(
            root.join(format!("coldstart-{target_mb}mb-{}", std::process::id())),
        );
    }
    Ok(SizeResult {
        target_mb,
        rows,
        stored_bytes,
        log_segments,
        ops,
        first_query_ms: lat,
        cpu_ms_p50: pct(&cpu, 50.0),
    })
}

/// `twill-bench coldstart …` entry point; returns the process exit code.
pub fn run(args: &[String]) -> i32 {
    let o = match ColdStartOpts::parse(args) {
        Ok(o) => o,
        Err(e) => {
            eprintln!("error: {e}");
            return crate::exit::CONFIG;
        }
    };
    let m = o.model;
    if !o.json {
        println!("coldstart (#141): first-query latency of a cold object-store open");
        println!(
            "  store={}  model={}  clock={}  trials={}  row_bytes={}  rows/commit={}",
            o.root
                .as_ref()
                .map_or("mem".to_string(), |r| format!("fs:{}", r.display())),
            m.name,
            if o.sleep { "real-sleep" } else { "virtual" },
            o.trials,
            o.row_bytes,
            o.batch_rows
        );
        if m.name == "gcs" {
            println!(
                "  model: GET ttfb p50 {}/p95 {} ms, PUT p50 {}/p95 {} ms, LIST p50 {}/p95 {} ms per 1000 keys, {} MB/s",
                m.get_ms.0, m.get_ms.1, m.put_ms.0, m.put_ms.1, m.list_ms.0, m.list_ms.1, m.mb_per_s
            );
        }
        println!(
            "  {:>8} {:>8} {:>10} {:>9} {:>6} {:>5} {:>5} {:>9} {:>9} {:>9}",
            "size_mb",
            "rows",
            "stored_mb",
            "segments",
            "GETs",
            "PUTs",
            "LISTs",
            "p50_ms",
            "p95_ms",
            "cpu_p50"
        );
    }
    for &mb in &o.sizes_mb {
        match measure_size(mb, &o) {
            Ok(r) => {
                if o.json {
                    println!(
                        "{{\"bench\":\"coldstart\",\"model\":\"{}\",\"size_mb\":{},\"rows\":{},\"stored_bytes\":{},\"log_segments\":{},\"gets\":{},\"puts\":{},\"lists\":{},\"trials\":{},\"p50_ms\":{:.1},\"p95_ms\":{:.1},\"max_ms\":{:.1},\"cpu_p50_ms\":{:.1}}}",
                        m.name, r.target_mb, r.rows, r.stored_bytes, r.log_segments, r.ops.get, r.ops.put,
                        r.ops.list, r.first_query_ms.len(), r.p50(), r.p95(),
                        r.first_query_ms.last().copied().unwrap_or(0.0), r.cpu_ms_p50
                    );
                } else {
                    println!(
                        "  {:>8} {:>8} {:>10.1} {:>9} {:>6} {:>5} {:>5} {:>9.1} {:>9.1} {:>9.1}",
                        r.target_mb,
                        r.rows,
                        r.stored_bytes as f64 / 1e6,
                        r.log_segments,
                        r.ops.get,
                        r.ops.put,
                        r.ops.list,
                        r.p50(),
                        r.p95(),
                        r.cpu_ms_p50
                    );
                }
            }
            Err(e) => {
                eprintln!("coldstart {mb} MB failed: {e}");
                return crate::exit::BENCH_FAILED;
            }
        }
    }
    crate::exit::OK
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lognormal_model_hits_its_median_and_p95() {
        let mut r = Rng::new(7);
        let mut v: Vec<f64> = (0..20_000).map(|_| r.lognormal((30.0, 80.0))).collect();
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let (p50, p95) = (pct(&v, 50.0), pct(&v, 95.0));
        assert!((p50 - 30.0).abs() < 2.0, "p50 {p50}");
        assert!((p95 - 80.0).abs() < 6.0, "p95 {p95}");
    }

    #[test]
    fn small_coldstart_run_reports_sane_numbers() {
        let o = ColdStartOpts {
            sizes_mb: vec![0.05],
            trials: 3,
            row_bytes: 200,
            batch_rows: 50,
            ..ColdStartOpts::default()
        };
        let r = measure_size(0.05, &o).unwrap();
        assert_eq!(r.first_query_ms.len(), 3);
        assert!(r.log_segments >= 5, "{r:?}");
        // At least: recovery LISTs + one GET per segment + lease GET/PUT +
        // barrier PUT, each ≥ ~ms under the gcs model.
        assert!(r.ops.get as usize >= r.log_segments, "{r:?}");
        assert!(r.p50() > 50.0 && r.p95() >= r.p50(), "{r:?}");
        assert!(ColdStartOpts::parse(&["--store".into(), "fs".into()]).is_err());
    }
}
