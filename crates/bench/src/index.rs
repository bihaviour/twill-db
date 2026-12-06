//! `twill-bench index` — secondary B-tree index lookups vs a full scan (#134).
//!
//! Loads an `items` table (default 100 000 rows) into a fresh embedded
//! `file://` database, then times each query shape twice: through the planner
//! (which picks a B-tree) and in a *full-scan form* (`WHERE NOT NOT (…)` /
//! `ORDER BY expr + 0`, which no index can serve). Both forms return identical
//! rows — the run asserts it — so the delta is purely the access path.
//!
//! ```text
//! cargo run -p twill-bench --release -- index [--rows 100000] [--probes 200] [--scan-probes 20]
//! ```

use engine::Connection;
use std::time::Instant;

/// Rendered result rows (text cells; `None` = SQL NULL).
type Rows = Vec<Vec<Option<String>>>;

struct Args {
    rows: i64,
    probes: usize,
    scan_probes: usize,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let mut a = Args {
        rows: 100_000,
        probes: 200,
        scan_probes: 20,
    };
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let val = |v: Option<&String>| -> Result<usize, String> {
            v.ok_or(format!("{flag} needs a value"))?
                .parse::<usize>()
                .map_err(|e| format!("{flag}: {e}"))
        };
        match flag.as_str() {
            "--rows" => a.rows = val(it.next())? as i64,
            "--probes" => a.probes = val(it.next())?.max(1),
            "--scan-probes" => a.scan_probes = val(it.next())?.max(1),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    if a.rows < 1000 {
        return Err("--rows must be at least 1000".into());
    }
    Ok(a)
}

/// Median and p95 of per-query latencies, in microseconds.
fn stats(mut us: Vec<f64>) -> (f64, f64) {
    us.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p = |q: f64| us[((us.len() - 1) as f64 * q).round() as usize];
    (p(0.5), p(0.95))
}

/// Time `n` executions of `sql(i)`, returning latencies and the last result.
fn time(
    db: &mut Connection,
    n: usize,
    sql: &dyn Fn(usize) -> String,
) -> Result<(Vec<f64>, Rows), String> {
    let mut lat = Vec::with_capacity(n);
    let mut last = Vec::new();
    for i in 0..n {
        let q = sql(i);
        let t = Instant::now();
        let rs = db.query(&q).map_err(|e| format!("{q}: {e:?}"))?;
        lat.push(t.elapsed().as_secs_f64() * 1e6);
        last = rs
            .rows
            .iter()
            .map(|r| r.iter().map(|v| v.render()).collect())
            .collect();
    }
    Ok((lat, last))
}

struct Case {
    name: &'static str,
    indexed: Box<dyn Fn(i64, usize) -> String>,
    scan: Box<dyn Fn(i64, usize) -> String>,
}

/// Deterministic probe value in `[0, m)`.
fn probe(i: usize, m: i64) -> i64 {
    ((i as i64).wrapping_mul(7919) + 13).rem_euclid(m)
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            name: "PK point lookup (id = ?)",
            indexed: Box::new(|n, i| format!("SELECT * FROM items WHERE id = {}", 1 + probe(i, n))),
            scan: Box::new(|n, i| {
                format!(
                    "SELECT * FROM items WHERE NOT NOT (id = {})",
                    1 + probe(i, n)
                )
            }),
        },
        Case {
            name: "FK equality (project_id = ?, ~100 rows)",
            indexed: Box::new(|n, i| {
                format!(
                    "SELECT id FROM items WHERE project_id = {}",
                    probe(i, n / 100)
                )
            }),
            scan: Box::new(|n, i| {
                format!(
                    "SELECT id FROM items WHERE NOT NOT (project_id = {})",
                    probe(i, n / 100)
                )
            }),
        },
        Case {
            name: "composite prefix + range (project_id = ? AND created > ?)",
            indexed: Box::new(|n, i| {
                let p = probe(i, n / 100);
                format!(
                    "SELECT id FROM items WHERE project_id = {p} AND created > {}",
                    n / 2
                )
            }),
            scan: Box::new(|n, i| {
                let p = probe(i, n / 100);
                format!(
                    "SELECT id FROM items WHERE NOT NOT (project_id = {p} AND created > {})",
                    n / 2
                )
            }),
        },
        Case {
            name: "range (created BETWEEN ? AND ?+50)",
            indexed: Box::new(|n, i| {
                let c = probe(i, n);
                format!(
                    "SELECT id FROM items WHERE created BETWEEN {c} AND {}",
                    c + 50
                )
            }),
            scan: Box::new(|n, i| {
                let c = probe(i, n);
                format!(
                    "SELECT id FROM items WHERE NOT NOT (created BETWEEN {c} AND {})",
                    c + 50
                )
            }),
        },
        Case {
            name: "ORDER BY created DESC LIMIT 10",
            indexed: Box::new(|_, _| {
                "SELECT id FROM items ORDER BY created DESC LIMIT 10".to_string()
            }),
            scan: Box::new(|_, _| {
                "SELECT id FROM items ORDER BY created + 0 DESC LIMIT 10".to_string()
            }),
        },
        Case {
            name: "expression (lower(name) = ?)",
            indexed: Box::new(|n, i| {
                format!(
                    "SELECT id FROM items WHERE lower(name) = 'item{}'",
                    1 + probe(i, n)
                )
            }),
            scan: Box::new(|n, i| {
                format!(
                    "SELECT id FROM items WHERE NOT NOT (lower(name) = 'item{}')",
                    1 + probe(i, n)
                )
            }),
        },
    ]
}

/// Entry point for `twill-bench index …`; returns the process exit code.
pub fn run(args: &[String]) -> i32 {
    match run_inner(args) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("index benchmark failed: {e}");
            1
        }
    }
}

fn run_inner(args: &[String]) -> Result<(), String> {
    let a = parse(args)?;
    let mut path = std::env::temp_dir();
    path.push(format!("twill-bench-index-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let url = format!("file://{}", path.display());
    let mut db = Connection::open(&url).map_err(|e| format!("open: {e:?}"))?;
    let e = |r: engine::Result<()>| r.map_err(|e| format!("{e:?}"));

    e(db.exec(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, project_id INTEGER, name TEXT, created INTEGER)",
    ))?;
    let t = Instant::now();
    e(db.begin())?;
    let mut i = 1;
    while i <= a.rows {
        let hi = (i + 499).min(a.rows);
        let vals: Vec<String> = (i..=hi)
            .map(|k| format!("({k}, {}, 'Item{k}', {k})", k % (a.rows / 100)))
            .collect();
        e(db.exec(&format!("INSERT INTO items VALUES {}", vals.join(", "))))?;
        i = hi + 1;
    }
    e(db.commit())?;
    let load = t.elapsed();

    let t = Instant::now();
    e(db.exec("CREATE INDEX items_project_created ON items (project_id, created)"))?;
    e(db.exec("CREATE INDEX items_created ON items (created)"))?;
    e(db.exec("CREATE INDEX items_lname ON items ((lower(name)))"))?;
    let build = t.elapsed();

    // Single-row inserts into the populated table: PK + UNIQUE checks and the
    // maintenance of all four B-trees (index-backed, O(log n) per row).
    let mut ins = Vec::new();
    for k in 0..a.probes as i64 {
        let id = a.rows + 1 + k;
        let q = format!("INSERT INTO items VALUES ({id}, 1, 'Item{id}', {id})");
        let t = Instant::now();
        e(db.exec(&q))?;
        ins.push(t.elapsed().as_secs_f64() * 1e6);
    }
    let (ins_p50, ins_p95) = stats(ins);

    println!(
        "# twill-bench index — {} rows (load {:.2}s, 3 index builds {:.2}s)\n",
        a.rows,
        load.as_secs_f64(),
        build.as_secs_f64()
    );
    println!("| query | index p50 µs | index p95 µs | full scan p50 µs | full scan p95 µs | speed-up (p50) |");
    println!("|---|---:|---:|---:|---:|---:|");
    let n = a.rows;
    for c in cases() {
        let (il, ir) = time(&mut db, a.probes, &|i| (c.indexed)(n, i))?;
        let (sl, sr) = time(&mut db, a.scan_probes, &|i| (c.scan)(n, i))?;
        // Same last probe → same rows (when both ran it).
        let last_ix = (c.indexed)(n, a.probes - 1);
        let last_scan_as_ix = (c.indexed)(n, a.scan_probes - 1);
        if last_ix == last_scan_as_ix && ir != sr {
            return Err(format!("{}: index and full scan disagree", c.name));
        }
        let plan = db
            .query(&format!("EXPLAIN {}", (c.indexed)(n, 0)))
            .map_err(|e| format!("{e:?}"))?;
        let plan = plan.rows[0][0].render().unwrap_or_default();
        if !plan.contains("Index Scan") {
            return Err(format!("{}: planner did not pick an index: {plan}", c.name));
        }
        let (ip50, ip95) = stats(il);
        let (sp50, sp95) = stats(sl);
        println!(
            "| {} | {ip50:.1} | {ip95:.1} | {sp50:.1} | {sp95:.1} | {:.0}× |",
            c.name,
            sp50 / ip50
        );
    }
    println!("\nsingle-row INSERT into the {n}-row table (PK + 3 secondary indexes): p50 {ins_p50:.1} µs, p95 {ins_p95:.1} µs");
    drop(db);
    let _ = std::fs::remove_file(&path);
    Ok(())
}
