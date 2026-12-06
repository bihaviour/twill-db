// Writer-lease handoff (#141): drain, the retryable ERR_FENCED error, and a
// real two-process handoff over one file:// database — a child process plays
// the old Cloud Run instance (holds the lease, drains on SIGTERM), this process
// plays the new one.
//
// Run: cargo build -p twill-engine --release && (cd clients/bun && bun test lease)

import { test, expect } from "bun:test";
import { open, openWhenWritable, withRetry, EngineError } from "../src/index";
import { STATUS } from "../src/ffi";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

function freshUrl(tag: string): string {
  return `file://${join(tmpdir(), `twilldb-lease-${tag}-${process.pid}-${Math.random().toString(36).slice(2)}.db`)}`;
}

test("drain stops writes with a retryable ERR_FENCED error; reads keep working", () => {
  using db = open(freshUrl("drain"));
  db.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)");
  db.exec("INSERT INTO ledger VALUES (1, 100)");
  expect(db.writerState).toBe("writer");
  db.renewLease();

  db.drain();
  expect(db.writerState).toBe("draining");
  let err: unknown;
  try {
    db.exec("INSERT INTO ledger VALUES (2, 100)");
  } catch (e) {
    err = e;
  }
  expect(err).toBeInstanceOf(EngineError);
  expect((err as EngineError).status).toBe(STATUS.ERR_FENCED);
  expect((err as EngineError).fenced).toBe(true);
  expect((err as EngineError).retryable).toBe(true);
  expect(db.query("SELECT count(*) AS n FROM ledger")[0].n).toBe("1");
  db.drain(); // idempotent
});

test("readonly handles report their lease role and cannot renew", () => {
  const url = freshUrl("ro");
  using w = open(url);
  w.exec("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  using ro = open(url, { readonly: true });
  expect(ro.writerState).toBe("readonly");
  expect(() => ro.renewLease()).toThrow();
});

test("withRetry retries a fenced write after reopening", async () => {
  const url = freshUrl("retry");
  let db = open(url);
  db.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)");
  db.drain(); // simulate this instance being told to step down
  let reopened = 0;
  await withRetry(() => db.exec("INSERT INTO ledger VALUES (1, 5)"), {
    reopen: () => {
      db.close(); // the drained Database is released once its last handle closes
      db = open(url);
      reopened++;
    },
  });
  expect(reopened).toBe(1);
  expect(db.query("SELECT amount FROM ledger WHERE id = 1")[0].amount).toBe("5");
  db.close();
});

test("two processes: the new instance waits for the old one's SIGTERM drain", async () => {
  const url = freshUrl("procs");
  const src = resolve(import.meta.dir, "../src/index.ts");
  const child = Bun.spawn(
    [
      process.execPath,
      "-e",
      `
      import { open } from ${JSON.stringify(src)};
      const db = open(${JSON.stringify(url)}, { leaseTtlMs: 600_000 });
      db.exec("CREATE TABLE ledger (id INTEGER PRIMARY KEY, amount INTEGER)");
      for (let i = 1; i <= 3; i++) db.exec("INSERT INTO ledger VALUES (" + i + ", 10)");
      db.keepLeaseAlive(200);
      process.on("SIGTERM", () => { db.drain(); db.close(); process.exit(0); });
      console.log("ready");
      setInterval(() => {}, 1000);
      `,
    ],
    { stdout: "pipe", stderr: "inherit", env: process.env },
  );
  const reader = child.stdout.getReader();
  const { value } = await reader.read();
  expect(new TextDecoder().decode(value)).toContain("ready");

  // The old instance is alive and holds the lease: a non-waiting open is a
  // retryable "lease busy" error, not a take-over.
  let busy: unknown;
  try {
    open(url, { lease: "fail" });
  } catch (e) {
    busy = e;
  }
  expect((busy as EngineError).status).toBe(STATUS.ERR_FENCED);
  expect((busy as EngineError).message).toContain("lease busy");

  // Start the new instance (non-blocking wait), then SIGTERM the old one.
  const started = Date.now();
  const pending = openWhenWritable(url, { timeoutMs: 20_000, pollMs: 25 });
  await Bun.sleep(300);
  const signalled = Date.now();
  child.kill("SIGTERM");
  const db = await pending;
  const handoffMs = Date.now() - signalled;
  // The child's lease (10 min TTL) cannot expire and the wait bound is 20 s,
  // so getting in at all — before the timeout — proves the drain's release
  // handed it over; both bounds are far from any scheduling stall.
  expect(Date.now() - started).toBeGreaterThanOrEqual(300); // it really waited
  expect(handoffMs).toBeLessThan(15_000); // released on drain, not expiry/timeout
  expect(db.query("SELECT count(*) AS n FROM ledger")[0].n).toBe("3");
  db.exec("INSERT INTO ledger VALUES (4, 10)");
  expect(db.writerState).toBe("writer");
  db.close();
  await child.exited;
});
