// libengine search order (src/resolve.ts), against a fake filesystem.
import { test } from "node:test";
import assert from "node:assert/strict";
import { join } from "node:path";
import { pickLibraryPath } from "../src/resolve.ts";

const repo = "/work/twill-db";
const src = join(repo, "clients", "node", "src");
const file = "libengine.so";
const npm = join(repo, "clients", "node", "node_modules", "@twilldb", "engine-linux-x64", file);
const release = join(repo, "target", "release", file);
const debug = join(repo, "target", "debug", file);

const fs = (...present: string[]) => (p: string) => present.includes(p);
const base = { file, srcDir: src, cwd: "/elsewhere", platformBinary: npm };

test("source checkout: the local build beats an npm-installed (stale) engine", () => {
  const exists = fs(join(repo, "Cargo.toml"), npm, release, debug);
  assert.equal(pickLibraryPath({ ...base, exists }), release);
  assert.equal(pickLibraryPath({ ...base, exists: fs(join(repo, "Cargo.toml"), npm, debug) }), debug);
});

test("source checkout without a local build falls back to the npm package", () => {
  assert.equal(pickLibraryPath({ ...base, exists: fs(join(repo, "Cargo.toml"), npm) }), npm);
});

test("an installed package (no repo Cargo.toml) uses the npm binary", () => {
  const app = "/app/node_modules/@twilldb/node/src";
  const appNpm = "/app/node_modules/@twilldb/engine-linux-x64/" + file;
  // Even a stray target/ build three levels up is ignored without Cargo.toml.
  const stray = "/app/target/release/" + file;
  const exists = fs(appNpm, stray);
  assert.equal(pickLibraryPath({ ...base, srcDir: app, platformBinary: appNpm, exists }), appNpm);
});

test("TWILLDB_ENGINE_PATH always wins; bare name is the last resort", () => {
  const exists = fs(join(repo, "Cargo.toml"), npm, release);
  assert.equal(pickLibraryPath({ ...base, override: "/x/libengine.so", exists }), "/x/libengine.so");
  assert.equal(pickLibraryPath({ ...base, platformBinary: undefined, exists: fs() }), file);
});
