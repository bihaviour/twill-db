// #142 — read-only snapshot access to a live database from @twilldb/bun.
// `open(url, { readonly: true })` (or `?mode=ro`) opens beside a live writer
// without taking its lease; writes throw EngineError(ERR_TXN).

import { test, expect, afterEach } from "bun:test";
import { open, readOnlyUrl, EngineError } from "../src/index";
import { STATUS } from "../src/ffi";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rmSync, existsSync } from "node:fs";

const files: string[] = [];
function freshUrl(): string {
  const f = join(tmpdir(), `twilldb-bun-ro-${process.pid}-${Math.random().toString(36).slice(2)}.db`);
  files.push(f);
  return `file://${f}`;
}
afterEach(() => {
  for (const f of files.splice(0)) rmSync(f, { force: true });
});

test("read-only snapshot beside a live writer", () => {
  const url = freshUrl();
  using writer = open(url);
  writer.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
  writer.exec("INSERT INTO notes VALUES (1, 'one')");

  using ro = open(url, { readonly: true });
  expect(ro.readonly).toBe(true);
  expect(writer.readonly).toBe(false);
  expect(ro.query("SELECT body FROM notes")).toEqual([{ body: "one" }]);

  // Writes are rejected with a clear error.
  let err: unknown;
  try {
    ro.exec("INSERT INTO notes VALUES (2, 'two')");
  } catch (e) {
    err = e;
  }
  expect(err).toBeInstanceOf(EngineError);
  expect((err as EngineError).status).toBe(STATUS.ERR_TXN);
  expect((err as EngineError).message).toContain("read-only");
  expect(() => ro.exec("CREATE TABLE x (id INTEGER)")).toThrow(/read-only/);
  expect(() => ro.branch("b")).toThrow();

  // The writer is neither fenced nor blocked; the snapshot stays fixed.
  writer.exec("INSERT INTO notes VALUES (2, 'two')");
  expect(ro.query("SELECT COUNT(*) AS n FROM notes")).toEqual([{ n: "1" }]);
  using fresh = open(`${url}?mode=ro`);
  expect(fresh.query("SELECT COUNT(*) AS n FROM notes")).toEqual([{ n: "2" }]);
});

test("read-only open of a missing database fails and creates nothing", () => {
  const url = freshUrl();
  expect(() => open(url, { readonly: true })).toThrow(EngineError);
  expect(existsSync(url.slice("file://".length))).toBe(false);
});

test("readOnlyUrl keeps query params and fragments", () => {
  expect(readOnlyUrl("file://a.db")).toBe("file://a.db?mode=ro");
  expect(readOnlyUrl("gs://b/d?x=1#branch=2")).toBe("gs://b/d?x=1&mode=ro#branch=2");
});
