// Where to load libengine from. Pure (no I/O of its own, no side effects) so the
// search order is unit-testable without loading a library; ffi.ts supplies the
// real filesystem. Kept identical in @twilldb/bun and @twilldb/node.

import { join } from "node:path";

export interface ResolveInputs {
  /** TWILLDB_ENGINE_PATH, if set. */
  override?: string;
  /** The platform library file name, e.g. `libengine.so`. */
  file: string;
  /** This package's `src/` directory. */
  srcDir: string;
  /** The process working directory. */
  cwd: string;
  /** The binary inside the installed `@twilldb/engine-<os>-<arch>` package, if any. */
  platformBinary?: string;
  exists: (path: string) => boolean;
}

/**
 * Search order:
 *
 * 1. `TWILLDB_ENGINE_PATH`.
 * 2. **Source checkout** — this package lives at `clients/<name>/` inside the
 *    twill-db repo (detected by the repo-root `Cargo.toml`): the locally built
 *    `target/release`, then `target/debug`. This wins over an npm-installed
 *    binary on purpose. A developer who ran `bun install` (e.g. for the
 *    better-auth tests) also gets the *published* engine package in
 *    `node_modules`; preferring it would silently run tests against a stale
 *    engine instead of the code they just built.
 * 3. The installed per-platform npm package (the normal end-user path — an
 *    installed package has no `Cargo.toml` three levels up, so step 2 never
 *    applies to it).
 * 4. A `target/` build or a bare library under the working directory.
 * 5. The bare file name, left to the dynamic loader's default search path.
 */
export function pickLibraryPath(i: ResolveInputs): string {
  if (i.override) return i.override;

  const repo = join(i.srcDir, "..", "..", "..");
  if (i.exists(join(repo, "Cargo.toml"))) {
    for (const profile of ["release", "debug"]) {
      const local = join(repo, "target", profile, i.file);
      if (i.exists(local)) return local;
    }
  }

  if (i.platformBinary && i.exists(i.platformBinary)) return i.platformBinary;

  const fallbacks = [
    join(i.cwd, "target", "release", i.file),
    join(i.cwd, "target", "debug", i.file),
    join(i.cwd, i.file),
  ];
  for (const c of fallbacks) {
    if (i.exists(c)) return c;
  }
  return i.file;
}
