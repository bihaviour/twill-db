// End-to-end embedded tests for @twilldb/node, run on the Node test runner.
// Mirrors clients/bun/test/embedded.test.ts: the public surface is identical, so
// the same scenarios must pass over koffi as over bun:ffi.
//
//   cargo build -p twill-engine --release
//   node --test clients/node/test/
//
// The engine library is auto-discovered from target/{release,debug}; override
// with TWILLDB_ENGINE_PATH.

import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { open, EngineError, type Database } from "../src/index.ts";

function withDb(fn: (db: Database, dir: string) => void): void {
  const dir = mkdtempSync(join(tmpdir(), "twilldb-node-"));
  const db = open(`file://${join(dir, "t.db")}`);
  try {
    fn(db, dir);
  } finally {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  }
}

test("exec / parameterized insert / query round-trip", () => {
  withDb((db) => {
    db.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, weight REAL)");
    const n = db.query("INSERT INTO notes (id, body, weight) VALUES (?, ?, ?)", [1, "hello", 1.5]);
    assert.equal(Array.isArray(n), true);

    const rows = db.query<{ id: string; body: string; weight: string }>(
      "SELECT id, body, weight FROM notes WHERE id = ?",
      [1],
    );
    assert.equal(rows.length, 1);
    assert.equal(rows[0].body, "hello");
    assert.equal(rows[0].weight, "1.5");
  });
});

test("prepared statement reused across iterations", () => {
  withDb((db) => {
    db.exec("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)");
    const ins = db.prepare("INSERT INTO kv (k, v) VALUES (?, ?)");
    for (let i = 0; i < 5; i++) ins.run(i, `v${i}`);
    ins.finalize();

    const sel = db.prepare<{ v: string }>("SELECT v FROM kv WHERE k = ?");
    assert.equal(sel.get(3)?.v, "v3");
    assert.equal(sel.all(4).length, 1);
    sel.finalize();
  });
});

test("transaction commits on return, rolls back on throw", () => {
  withDb((db) => {
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    db.exec("INSERT INTO t (id, n) VALUES (1, 0)");

    db.transaction((tx) => {
      tx.exec("UPDATE t SET n = 1 WHERE id = 1");
    });
    assert.equal(db.query<{ n: string }>("SELECT n FROM t WHERE id = 1")[0].n, "1");

    assert.throws(() => {
      db.transaction((tx) => {
        tx.exec("UPDATE t SET n = 99 WHERE id = 1");
        throw new Error("boom");
      });
    });
    // rolled back: still 1
    assert.equal(db.query<{ n: string }>("SELECT n FROM t WHERE id = 1")[0].n, "1");
  });
});

test("DDL is transactional: rolls back with DML on throw (#136)", () => {
  withDb((db) => {
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    assert.throws(() => {
      db.transaction((tx) => {
        tx.exec("CREATE TABLE side (id INTEGER PRIMARY KEY)");
        tx.exec("INSERT INTO t VALUES (1)");
        throw new Error("boom");
      });
    });
    assert.throws(() => db.query("SELECT * FROM side"));
    assert.equal(db.query<{ c: string }>("SELECT COUNT(*) AS c FROM t")[0].c, "0");

    db.transaction((tx) => {
      tx.exec("CREATE TABLE side (id INTEGER PRIMARY KEY)");
      tx.exec("INSERT INTO side VALUES (7)");
    });
    assert.equal(db.query<{ id: string }>("SELECT id FROM side")[0].id, "7");
  });
});

test("SQL NULL maps to JS null", () => {
  withDb((db) => {
    db.exec("CREATE TABLE n (id INTEGER PRIMARY KEY, v TEXT)");
    db.query("INSERT INTO n (id, v) VALUES (?, ?)", [1, null]);
    const row = db.query<{ v: string | null }>("SELECT v FROM n WHERE id = 1")[0];
    assert.equal(row.v, null);
  });
});

test("a typed EngineError is thrown on bad SQL", () => {
  withDb((db) => {
    assert.throws(
      () => db.exec("SELECT * FROM does_not_exist"),
      (e: unknown) => e instanceof EngineError && typeof (e as EngineError).status === "number",
    );
  });
});

test("copy-on-write branch isolates writes", () => {
  withDb((db) => {
    db.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
    db.exec("INSERT INTO notes (id, body) VALUES (1, 'base')");

    const preview = db.branch("pr-1");
    try {
      preview.exec("UPDATE notes SET body = 'changed' WHERE id = 1");
      assert.equal(
        preview.query<{ body: string }>("SELECT body FROM notes WHERE id = 1")[0].body,
        "changed",
      );
      // base is untouched
      assert.equal(db.query<{ body: string }>("SELECT body FROM notes WHERE id = 1")[0].body, "base");
    } finally {
      preview.close();
    }
  });
});

test("lastLsn advances after a commit", () => {
  withDb((db) => {
    db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    const before = db.lastLsn;
    db.transaction((tx) => tx.exec("INSERT INTO t (id) VALUES (1)"));
    assert.equal(db.lastLsn > before, true);
  });
});

test("read-only snapshot beside a live writer (#142)", () => {
  withDb((writer, dir) => {
    writer.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
    writer.exec("INSERT INTO notes VALUES (1, 'one')");
    const ro = open(`file://${join(dir, "t.db")}`, { readonly: true });
    try {
      assert.equal(ro.readonly, true);
      assert.equal(writer.readonly, false);
      assert.deepEqual(ro.query("SELECT body FROM notes"), [{ body: "one" }]);
      assert.throws(
        () => ro.exec("INSERT INTO notes VALUES (2, 'two')"),
        (e: unknown) => e instanceof EngineError && /read-only/.test(e.message),
      );
      writer.exec("INSERT INTO notes VALUES (2, 'two')");
      assert.deepEqual(ro.query("SELECT COUNT(*) AS n FROM notes"), [{ n: "1" }]);
    } finally {
      ro.close();
    }
  });
});

test("drain stops writes with a retryable ERR_FENCED error (#141)", () => {
  withDb((db) => {
    db.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)");
    db.exec("INSERT INTO ledger VALUES (1, 10)");
    assert.equal(db.writerState, "writer");
    db.renewLease();
    db.drain();
    assert.equal(db.writerState, "draining");
    assert.throws(
      () => db.exec("INSERT INTO ledger VALUES (2, 10)"),
      (e: unknown) => e instanceof EngineError && e.fenced && e.retryable && e.status === 8,
    );
    assert.equal(db.query("SELECT count(*) AS n FROM ledger")[0].n, "1");
  });
});

test("NUMERIC is exact and surfaces as a string (never a lossy float)", () => {
  withDb((db) => {
    db.exec("CREATE TABLE pay (id INTEGER PRIMARY KEY, amt NUMERIC(24,2))");
    db.query("INSERT INTO pay VALUES (?, ?)", [1, 19.99]);
    db.query("INSERT INTO pay VALUES (?, ?)", [2, "1234567890123456789.125"]);
    const rows = db.query<{ amt: string }>("SELECT amt FROM pay ORDER BY id");
    assert.deepEqual(rows, [{ amt: "19.99" }, { amt: "1234567890123456789.13" }]);
    assert.deepEqual(db.query("SELECT 0.1 + 0.2 AS s"), [{ s: "0.3" }]);
    assert.throws(() => db.exec("INSERT INTO pay VALUES (3, 1e30)"), /numeric field overflow/);
    // sum/avg over integers are exact NUMERIC, as in Postgres (#156).
    assert.deepEqual(db.query("SELECT sum(id) AS s, avg(id) AS a FROM pay"), [
      { s: "3", a: "1.5000000000000000" },
    ]);
    // NaN / ±Infinity are NUMERIC values (#155); a typmod column rejects infinity.
    assert.deepEqual(db.query("SELECT 'nan'::numeric AS n, '-inf'::numeric AS i"), [
      { n: "NaN", i: "-Infinity" },
    ]);
    assert.throws(() => db.exec("INSERT INTO pay VALUES (4, 'Infinity')"), /infinite value/);
  });
});

test("date/time columns: Date params in, Postgres text out (#137)", () => {
  withDb((db) => {
    db.exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, due DATE, at TIMESTAMPTZ)");
    db.query("INSERT INTO ev VALUES (?, ?, ?)", [1, "2024-01-31", new Date("2024-01-31T03:00:00Z")]);
    const rows = db.query("SELECT due + INTERVAL '1 month' AS next, at FROM ev");
    assert.deepEqual(rows, [{ next: "2024-02-29 00:00:00", at: "2024-01-31 03:00:00+00" }]);
    db.exec("SET TIME ZONE 'America/New_York'");
    assert.deepEqual(db.query("SELECT at FROM ev"), [{ at: "2024-01-30 22:00:00-05" }]);
  });
});
