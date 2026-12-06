// End-to-end test of the embedded path: @twilldb/bun -> bun:ffi -> libengine,
// backed by a file:// database. Covers exec/query/prepared/transaction, MVCC
// snapshot isolation across two handles, persistence across reopen, NULL
// handling, typed errors, and deterministic disposal.
//
// Run: TWILLDB_ENGINE_PATH=/abs/path/to/libengine.so bun test
// (the loader also auto-discovers target/{release,debug} in this repo).

import { test, expect, beforeEach, afterEach } from "bun:test";
import { open, EngineError, type Database } from "../src/index";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rmSync } from "node:fs";

let dbFile: string;
let url: string;

beforeEach(() => {
  dbFile = join(tmpdir(), `twilldb-bun-${process.pid}-${Math.random().toString(36).slice(2)}.db`);
  url = `file://${dbFile}`;
});

afterEach(() => {
  try {
    rmSync(dbFile, { force: true });
  } catch {}
});

test("exec, query, and rows-affected", () => {
  using db = open(url);
  db.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
  const n = db.exec("INSERT INTO notes VALUES (1, 'hello'), (2, 'world')");
  expect(n).toBe(2);

  const rows = db.query<{ id: string; body: string }>("SELECT id, body FROM notes ORDER BY id");
  expect(rows).toEqual([
    { id: "1", body: "hello" },
    { id: "2", body: "world" },
  ]);
});

test("parameterized query and prepared statements", () => {
  using db = open(url);
  db.exec("CREATE TABLE u (id INTEGER PRIMARY KEY, name TEXT)");

  using ins = db.prepare("INSERT INTO u (id, name) VALUES (?, ?)");
  expect(ins.run(1, "ada")).toBe(1);
  expect(ins.run(2, "bel")).toBe(1);
  expect(ins.run(3, "cyn")).toBe(1);

  const one = db.query<{ name: string }>("SELECT name FROM u WHERE id = ?", [2]);
  expect(one).toEqual([{ name: "bel" }]);

  using sel = db.prepare<{ name: string }>("SELECT name FROM u WHERE id = ?");
  expect(sel.get(3)).toEqual({ name: "cyn" });
  expect(sel.get(999)).toBeUndefined();
  expect(sel.all().length).toBe(0); // re-bind: id = NULL matches nothing
});

test("transaction commits on return and rolls back on throw", () => {
  using db = open(url);
  db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");

  db.transaction((tx) => {
    tx.exec("INSERT INTO t VALUES (1)");
    tx.exec("INSERT INTO t VALUES (2)");
  });
  expect(db.query("SELECT COUNT(*) AS c FROM t")[0]).toEqual({ c: "2" });
  expect(db.lastLsn > 0n).toBe(true);

  expect(() =>
    db.transaction((tx) => {
      tx.exec("INSERT INTO t VALUES (3)");
      throw new Error("boom");
    }),
  ).toThrow("boom");
  // The rolled-back insert is gone.
  expect(db.query("SELECT COUNT(*) AS c FROM t")[0]).toEqual({ c: "2" });
});

test("DDL is transactional: rolls back with DML on throw (#136)", () => {
  using db = open(url);
  db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");

  expect(() =>
    db.transaction((tx) => {
      tx.exec("CREATE TABLE side (id INTEGER PRIMARY KEY)");
      tx.exec("ALTER TABLE t ADD COLUMN note TEXT");
      tx.exec("INSERT INTO t VALUES (1, 'x')");
      throw new Error("boom");
    }),
  ).toThrow("boom");
  // Neither the new table, the new column, nor the row survived.
  expect(() => db.query("SELECT * FROM side")).toThrow();
  expect(db.query("SELECT COUNT(*) AS c FROM t")[0]).toEqual({ c: "0" });
  expect(() => db.exec("INSERT INTO t (id, note) VALUES (5, 'y')")).toThrow();

  db.transaction((tx) => {
    tx.exec("CREATE TABLE side (id INTEGER PRIMARY KEY)");
    tx.exec("INSERT INTO side VALUES (7)");
  });
  expect(db.query("SELECT id FROM side")[0]).toEqual({ id: "7" });
});

test("MVCC snapshot isolation across two handles", () => {
  {
    using setup = open(url);
    setup.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    setup.exec("INSERT INTO t VALUES (1, 100)");
  }

  using reader = open(url);
  using writer = open(url);

  // Hold a read snapshot on `reader` across a concurrent committed write by
  // `writer`, driving BEGIN/COMMIT explicitly so the snapshot spans the write.
  const count = (db: Database) => (db.query("SELECT COUNT(*) AS c FROM t")[0] as { c: string }).c;

  reader.exec("BEGIN");
  const before = count(reader);
  writer.exec("INSERT INTO t VALUES (2, 200)"); // concurrent committed write
  const during = count(reader);
  reader.exec("COMMIT");
  const after = count(reader);

  expect(before).toBe("1");
  expect(during).toBe("1"); // snapshot is stable across the concurrent write
  expect(after).toBe("2"); // a fresh snapshot sees the committed write
});

test("persists across reopen (WAL durability + replay)", () => {
  {
    using db = open(url);
    db.exec("CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER)");
    db.exec("INSERT INTO kv VALUES ('a', 1), ('b', 2)");
    db.exec("UPDATE kv SET v = 20 WHERE k = 'b'");
  }
  using db = open(url);
  const rows = db.query("SELECT k, v FROM kv ORDER BY k");
  expect(rows).toEqual([
    { k: "a", v: "1" },
    { k: "b", v: "20" },
  ]);
});

test("SQL NULL maps to JS null", () => {
  using db = open(url);
  db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT)");
  db.exec("INSERT INTO t VALUES (1, NULL)");
  const rows = db.query<{ id: string; note: string | null }>("SELECT id, note FROM t");
  expect(rows[0].id).toBe("1");
  expect(rows[0].note).toBeNull();
});

test("typed errors carry status and retryable flag", () => {
  using db = open(url);
  db.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  db.exec("INSERT INTO t VALUES (1)");

  let caught: EngineError | null = null;
  try {
    db.exec("INSERT INTO t VALUES (1)"); // duplicate PK
  } catch (e) {
    caught = e as EngineError;
  }
  expect(caught).toBeInstanceOf(EngineError);
  expect(caught!.status).toBe(2); // ENGINE_ERR_CONSTRAINT
  expect(caught!.retryable).toBe(false);

  // A parse error is ENGINE_ERR_SQL.
  expect(() => db.query("SELEKT 1")).toThrow(EngineError);
});

test("branch is copy-on-write isolated from the base", () => {
  using db = open(url);
  db.exec("CREATE TABLE k (id INTEGER PRIMARY KEY, v TEXT)");
  db.exec("INSERT INTO k VALUES (1, 'base')");

  // Fork a branch: it inherits the base row, then diverges on its own.
  using br = db.branch("preview");
  expect(br.query("SELECT v FROM k ORDER BY id").length).toBe(1);
  br.exec("INSERT INTO k VALUES (2, 'branch-only')");
  expect(br.query("SELECT v FROM k ORDER BY id").length).toBe(2);

  // The base never sees the branch's write.
  expect(db.query("SELECT v FROM k ORDER BY id").length).toBe(1);
});

test("use-after-close is misuse, not a crash", () => {
  const db: Database = open(url);
  db.close();
  db.close(); // idempotent
  expect(() => db.exec("SELECT 1")).toThrow(/closed/);
});

test("NUMERIC is exact and surfaces as a string (never a lossy float)", () => {
  using db = open(url);
  db.exec("CREATE TABLE pay (id INTEGER PRIMARY KEY, amt NUMERIC(24,2))");
  // A JS number binds through its shortest text; a string keeps every digit.
  db.query("INSERT INTO pay VALUES (?, ?)", [1, 19.99]);
  db.query("INSERT INTO pay VALUES (?, ?)", [2, "1234567890123456789.125"]);
  const rows = db.query<{ amt: string }>("SELECT amt FROM pay ORDER BY id");
  expect(rows).toEqual([{ amt: "19.99" }, { amt: "1234567890123456789.13" }]);
  expect(typeof rows[0]!.amt).toBe("string");
  expect(db.query<{ s: string }>("SELECT 0.1 + 0.2 AS s")).toEqual([{ s: "0.3" }]);
  expect(db.query<{ t: string }>("SELECT sum(amt) AS t FROM pay")).toEqual([
    { t: "1234567890123456809.12" },
  ]);
  // Overflow is a typed SQL error with the Postgres message.
  expect(() => db.exec("INSERT INTO pay VALUES (3, 1e30)")).toThrow(/numeric field overflow/);
  // sum/avg over integers are exact NUMERIC, as in Postgres (#156).
  expect(db.query("SELECT sum(id) AS s, avg(id) AS a FROM pay")).toEqual([
    { s: "3", a: "1.5000000000000000" },
  ]);
  // NaN / ±Infinity are NUMERIC values (#155); a typmod column rejects infinity.
  expect(db.query("SELECT 'nan'::numeric AS n, '-inf'::numeric AS i")).toEqual([
    { n: "NaN", i: "-Infinity" },
  ]);
  expect(() => db.exec("INSERT INTO pay VALUES (4, 'Infinity')")).toThrow(/infinite value/);
});

test("date/time columns: Date params in, Postgres text out (#137)", () => {
  using db = open(url);
  db.exec("CREATE TABLE ev (id INTEGER PRIMARY KEY, due DATE, at TIMESTAMPTZ)");
  db.query("INSERT INTO ev VALUES (?, ?, ?)", [1, "2024-01-31", new Date("2024-01-31T03:00:00Z")]);
  const rows = db.query<{ next: string; at: string; early: string }>(
    "SELECT due + INTERVAL '1 month' AS next, at, at - INTERVAL '30 days' AS early FROM ev",
  );
  expect(rows).toEqual([
    { next: "2024-02-29 00:00:00", at: "2024-01-31 03:00:00+00", early: "2024-01-01 03:00:00+00" },
  ]);
  // The Postgres text form round-trips through Date.
  expect(new Date(rows[0]!.at).toISOString()).toBe("2024-01-31T03:00:00.000Z");
  db.exec("SET TIME ZONE 'Asia/Jakarta'");
  expect(db.query<{ at: string }>("SELECT at FROM ev")).toEqual([{ at: "2024-01-31 10:00:00+07" }]);
  expect(() => db.exec("INSERT INTO ev (id, due) VALUES (2, 'soon')")).toThrow(/invalid input syntax/);
});
