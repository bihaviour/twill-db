// @twilldb/bun — ergonomic, typed embedding of the twill-db engine via
// bun:ffi (Phase 1, embedded path). Application code never touches raw pointers;
// resources are released deterministically with `using` / explicit close.
//
//   import { open } from "@twilldb/bun";
//   using db = open("file://./local.db");
//   db.exec("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");
//   db.query("INSERT INTO notes VALUES (?, ?)", [1, "hello"]);
//   const rows = db.query("SELECT * FROM notes");

import { lib, cstr, readCString, ptr, STATUS, type Pointer } from "./ffi";

export type Param = number | bigint | string | Uint8Array | null | number[] | boolean | Date;
export type Row = Record<string, string | null>;

/** Error carrying the numeric EngineStatus and whether a retry may help. */
export class EngineError extends Error {
  readonly status: number;
  readonly retryable: boolean;
  constructor(status: number, message: string) {
    super(message || `engine status ${status}`);
    this.name = "EngineError";
    this.status = status;
    this.retryable =
      status === STATUS.ERR_CONFLICT ||
      status === STATUS.ERR_STORAGE ||
      status === STATUS.ERR_FENCED;
  }

  /**
   * `true` when this instance is not (or no longer) the writer (#141): a newer
   * instance took over the lease, this one is draining, or — from `open` —
   * another instance holds a live lease. Nothing was committed. Retry on a
   * fresh handle (in Cloud Run: return 503 so the request is retried against
   * the new revision), don't re-run on this one.
   */
  get fenced(): boolean {
    return this.status === STATUS.ERR_FENCED;
  }
}

function encodeParam(p: Param): Buffer {
  // One-character type tag prefix (engine.h "parameter encoding").
  if (p === null || p === undefined) return cstr("n");
  if (typeof p === "boolean") return cstr("i" + (p ? 1 : 0));
  if (typeof p === "bigint") return cstr("i" + p.toString());
  if (typeof p === "number") return cstr((Number.isInteger(p) ? "i" : "f") + p.toString());
  if (typeof p === "string") return cstr("s" + p);
  // A Date binds as ISO-8601 text; a date/time column parses it (#137).
  if (p instanceof Date) return cstr("s" + p.toISOString());
  if (p instanceof Uint8Array) return cstr("b" + Buffer.from(p).toString("base64"));
  if (Array.isArray(p)) return cstr("v" + p.join(","));
  throw new EngineError(STATUS.ERR_MISUSE, `unsupported parameter type: ${typeof p}`);
}

function errorFrom(handle: Pointer, status: number): EngineError {
  const msg = readCString(lib.engine_last_error(handle)) ?? "";
  return new EngineError(status, msg);
}

/** Options for {@link open}. */
export interface OpenOptions {
  /**
   * Open a **read-only snapshot** (#142): the database as of its latest durable
   * commit, opened without taking the single-writer lease — safe beside a live
   * app or server writing the same `file://` / `gs://` / `s3://` / `r2://`
   * database. Writes (DML, DDL, `branch()`) throw an `EngineError` with status
   * `ERR_TXN`. The snapshot is fixed at open time; reopen to refresh. Same as
   * adding `?mode=ro` to the URL.
   */
  readonly?: boolean;
  /**
   * Writer-lease policy when another instance holds a live lease (#141), same
   * as the `lease=` URL parameter: `"wait"` (default — wait up to `leaseWaitMs`
   * for it to drain/expire, then take over), `"takeover"` (fence it now), or
   * `"fail"` (throw a retryable `ERR_FENCED` error immediately).
   */
  lease?: "wait" | "takeover" | "fail";
  /** Upper bound for `lease: "wait"` in ms (default 10000). `lease_wait_ms`. */
  leaseWaitMs?: number;
  /** Lease liveness TTL in ms (default 10000). `lease_ttl_ms`. */
  leaseTtlMs?: number;
}

/** Append `key=value` query parameters to a connection string (before any `#`). */
function withParams(url: string, params: Record<string, string | number | undefined>): string {
  const pairs = Object.entries(params).filter(([, v]) => v !== undefined);
  if (pairs.length === 0) return url;
  const hash = url.indexOf("#");
  let base = hash < 0 ? url : url.slice(0, hash);
  const frag = hash < 0 ? "" : url.slice(hash);
  for (const [k, v] of pairs) base += `${base.includes("?") ? "&" : "?"}${k}=${v}`;
  return base + frag;
}

/** Append the read-only open mode (`mode=ro`) to a connection string. */
export function readOnlyUrl(url: string): string {
  const hash = url.indexOf("#");
  const base = hash < 0 ? url : url.slice(0, hash);
  const frag = hash < 0 ? "" : url.slice(hash);
  return `${base}${base.includes("?") ? "&" : "?"}mode=ro${frag}`;
}

/** Open a database. The storage backend is selected by the URL scheme. */
export function open(url: string, options: OpenOptions = {}): Database {
  const target = withParams(options.readonly ? readOnlyUrl(url) : url, {
    lease: options.lease,
    lease_wait_ms: options.leaseWaitMs,
    lease_ttl_ms: options.leaseTtlMs,
  });
  const handle = lib.engine_open(cstr(target));
  if (handle === null || (handle as unknown as number) === 0) {
    const status = lib.engine_open_status();
    const why = readCString(lib.engine_open_error()) ?? "";
    throw new EngineError(
      status === STATUS.OK ? STATUS.ERR_STORAGE : status,
      `engine_open failed for "${target}"${why ? `: ${why}` : ""}`,
    );
  }
  const db = new Database(handle);
  if ((options.readonly || /[?&]mode=ro(&|#|$)/i.test(target)) && !db.readonly) {
    // An engine predating #142 ignores `mode=ro` and would have opened
    // read-WRITE (taking the writer lease): refuse rather than proceed.
    db.close();
    throw new EngineError(
      STATUS.ERR_MISUSE,
      "this libengine does not support read-only opens (mode=ro); rebuild it",
    );
  }
  return db;
}

export class Database {
  #handle: Pointer | null;

  constructor(handle: Pointer) {
    this.#handle = handle;
  }

  get #h(): Pointer {
    if (this.#handle === null) throw new EngineError(STATUS.ERR_MISUSE, "database is closed");
    return this.#handle;
  }

  /** Run a statement with no result set; returns rows affected. */
  exec(sql: string): number {
    const h = this.#h;
    const st = lib.engine_exec(h, cstr(sql));
    if (st !== STATUS.OK) throw errorFrom(h, st);
    return Number(lib.engine_changes(h));
  }

  /** Run a query (optionally parameterized) and buffer all rows. */
  query<T = Row>(sql: string, params?: Param[]): T[] {
    if (params && params.length > 0) return this.#preparedAll<T>(sql, params);
    return this.#bufferedQuery<T>(sql);
  }

  /** Prepare a reusable statement. */
  prepare<T = Row>(sql: string): Statement<T> {
    const h = this.#h;
    const out = new BigUint64Array(1);
    const st = lib.engine_prepare(h, cstr(sql), ptr(out));
    if (st !== STATUS.OK) throw errorFrom(h, st);
    return new Statement<T>(h, Number(out[0]) as Pointer);
  }

  /** BEGIN; run fn; COMMIT on normal return, ROLLBACK (and re-throw) on error. */
  transaction<R>(fn: (tx: Database) => R): R {
    const h = this.#h;
    let st = lib.engine_begin(h);
    if (st !== STATUS.OK) throw errorFrom(h, st);
    let result: R;
    try {
      result = fn(this);
    } catch (e) {
      lib.engine_rollback(h);
      throw e;
    }
    st = lib.engine_commit(h); // blocks until the WAL is durable
    if (st !== STATUS.OK) throw errorFrom(h, st);
    return result;
  }

  /**
   * Create a copy-on-write branch off this database at its current committed
   * LSN, returning a new {@link Database} bound to the branch. The branch sees
   * the base's committed data but writes in isolation — neither the base nor a
   * sibling observes a branch's writes. Close the returned handle when done.
   */
  branch(name: string): Database {
    const h = this.#h;
    const child = lib.engine_branch(h, cstr(name));
    if (child === null || (child as unknown as number) === 0) {
      throw errorFrom(h, STATUS.ERR_INTERNAL);
    }
    return new Database(child);
  }

  /** Whether this handle is a read-only snapshot (opened with `readonly` / `mode=ro`). */
  get readonly(): boolean {
    const rows = this.query<Record<string, string | null>>("SHOW transaction_read_only");
    return rows[0]?.transaction_read_only === "on";
  }

  /**
   * Graceful step-down for SIGTERM / a revision rollout (#141): stop accepting
   * writes on this database (every handle sharing it), wait for in-flight
   * commits to become durable, and release the writer lease so the new
   * instance acquires at once. Later writes throw a retryable `ERR_FENCED`
   * error; reads keep working. Idempotent. Call it, then `close()`.
   */
  drain(): void {
    const h = this.#h;
    const st = lib.engine_drain(h);
    if (st !== STATUS.OK) throw errorFrom(h, st);
  }

  /**
   * Durably re-stamp the writer lease now. Writes already renew it lazily;
   * call this (or {@link keepLeaseAlive}) to keep a read-mostly instance's
   * lease live. Throws `ERR_FENCED` if a newer instance took over.
   */
  renewLease(): void {
    const h = this.#h;
    const st = lib.engine_renew_lease(h);
    if (st !== STATUS.OK) throw errorFrom(h, st);
  }

  /**
   * Renew the lease every `intervalMs` (default 3000 — under half the default
   * 10 s TTL) on an unref'd timer. Stops by itself once fenced or closed.
   * Returns a function that stops it.
   */
  keepLeaseAlive(intervalMs = 3000): () => void {
    const timer = setInterval(() => {
      try {
        if (this.#handle === null) return clearInterval(timer);
        this.renewLease();
      } catch {
        clearInterval(timer); // fenced or read-only: nothing to keep alive
      }
    }, intervalMs);
    (timer as { unref?: () => void }).unref?.();
    return () => clearInterval(timer);
  }

  /** This instance's lease role (#141). `"fenced"` means close and reopen. */
  get writerState(): "writer" | "draining" | "fenced" | "readonly" {
    const s = lib.engine_writer_state(this.#h);
    return (["writer", "draining", "fenced", "readonly"] as const)[s] ?? "fenced";
  }

  /** Commit LSN of the last commit on this connection. */
  get lastLsn(): bigint {
    return BigInt(lib.engine_last_lsn(this.#h));
  }

  close(): void {
    if (this.#handle !== null) {
      lib.engine_close(this.#handle);
      this.#handle = null;
    }
  }

  [Symbol.dispose](): void {
    this.close();
  }

  #bufferedQuery<T>(sql: string): T[] {
    const h = this.#h;
    const out = new BigUint64Array(1);
    const st = lib.engine_query(h, cstr(sql), ptr(out));
    if (st !== STATUS.OK) throw errorFrom(h, st);
    const result = Number(out[0]) as Pointer;
    try {
      const rows = lib.engine_result_rows(result);
      const cols = lib.engine_result_cols(result);
      const names: string[] = [];
      for (let c = 0; c < cols; c++) {
        names.push(readCString(lib.engine_result_colname(result, c)) ?? `col${c + 1}`);
      }
      const data: T[] = [];
      for (let r = 0; r < rows; r++) {
        const row: Row = {};
        for (let c = 0; c < cols; c++) {
          row[names[c]] = readCString(lib.engine_result_value(result, r, c));
        }
        data.push(row as T);
      }
      return data;
    } finally {
      lib.engine_result_free(result);
    }
  }

  #preparedAll<T>(sql: string, params: Param[]): T[] {
    using stmt = this.prepare<T>(sql);
    return stmt.all(...params);
  }
}

export class Statement<T = Row> {
  #handle: Pointer; // owning connection
  #stmt: Pointer | null;

  constructor(handle: Pointer, stmt: Pointer) {
    this.#handle = handle;
    this.#stmt = stmt;
  }

  get #s(): Pointer {
    if (this.#stmt === null) throw new EngineError(STATUS.ERR_MISUSE, "statement is finalized");
    return this.#s_unchecked;
  }
  get #s_unchecked(): Pointer {
    return this.#stmt as Pointer;
  }

  #bind(params: Param[]): void {
    const s = this.#s;
    for (let i = 0; i < params.length; i++) {
      const st = lib.engine_bind(s, i + 1, encodeParam(params[i]));
      if (st !== STATUS.OK) throw errorFrom(this.#handle, st);
    }
  }

  /** Execute and buffer all rows. */
  all(...params: Param[]): T[] {
    const s = this.#s;
    if (params.length) this.#bind(params);
    const done = new Int32Array(1);
    const rows: T[] = [];
    let names: string[] | null = null;
    while (true) {
      const st = lib.engine_step(s, ptr(done));
      if (st !== STATUS.OK) throw errorFrom(this.#handle, st);
      if (done[0] === 1) break;
      if (names === null) {
        names = [];
        const cols = lib.engine_column_count(s);
        for (let c = 0; c < cols; c++) {
          names.push(readCString(lib.engine_column_name(s, c)) ?? `col${c + 1}`);
        }
      }
      const row: Row = {};
      for (let c = 0; c < names.length; c++) {
        row[names[c]] = readCString(lib.engine_column_value(s, c));
      }
      rows.push(row as T);
    }
    lib.engine_reset(s);
    return rows;
  }

  /** Execute and return the first row, or undefined. */
  get(...params: Param[]): T | undefined {
    return this.all(...params)[0];
  }

  /** Execute a write and return rows affected. */
  run(...params: Param[]): number {
    const s = this.#s;
    if (params.length) this.#bind(params);
    const done = new Int32Array(1);
    // Step once to execute (writes produce no rows).
    const st = lib.engine_step(s, ptr(done));
    if (st !== STATUS.OK) throw errorFrom(this.#handle, st);
    const changes = Number(lib.engine_changes(this.#handle));
    lib.engine_reset(s);
    return changes;
  }

  finalize(): void {
    if (this.#stmt !== null) {
      lib.engine_finalize(this.#stmt);
      this.#stmt = null;
    }
  }

  [Symbol.dispose](): void {
    this.finalize();
  }
}

// ---- writer-lease handoff helpers (#141) ------------------------------------

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * Open without blocking the event loop while another instance still holds the
 * writer lease (#141): polls with `lease: "fail"` (each attempt returns at
 * once) and backs off asynchronously until the holder drains/expires; after
 * `timeoutMs` (default 10000) it takes over (`lease: "takeover"`) — safe, the
 * old holder is fenced. Use this in a Cloud Run startup path instead of the
 * blocking default `open()` wait.
 */
export async function openWhenWritable(
  url: string,
  options: OpenOptions & { timeoutMs?: number; pollMs?: number } = {},
): Promise<Database> {
  const { timeoutMs = 10_000, pollMs = 100, ...rest } = options;
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      return open(url, { ...rest, lease: "fail" });
    } catch (e) {
      if (!(e instanceof EngineError) || !e.fenced) throw e;
      if (Date.now() >= deadline) return open(url, { ...rest, lease: "takeover" });
      await sleep(pollMs);
    }
  }
}

/**
 * Run `fn`, retrying while it throws a retryable {@link EngineError}
 * (`ERR_CONFLICT`, `ERR_STORAGE`, `ERR_FENCED`) with exponential backoff.
 * On `ERR_FENCED` the handle can no longer write, so pass `reopen` to get a
 * fresh one (it receives the failed error); without it a fenced error is
 * re-thrown immediately for the caller (e.g. answer HTTP 503 + Retry-After).
 */
export async function withRetry<R>(
  fn: () => R | Promise<R>,
  options: { retries?: number; baseMs?: number; reopen?: (e: EngineError) => void | Promise<void> } = {},
): Promise<R> {
  const { retries = 5, baseMs = 25, reopen } = options;
  for (let attempt = 0; ; attempt++) {
    try {
      return await fn();
    } catch (e) {
      if (!(e instanceof EngineError) || !e.retryable || attempt >= retries) throw e;
      if (e.fenced) {
        if (!reopen) throw e;
        await reopen(e);
      }
      await sleep(baseMs * 2 ** attempt);
    }
  }
}
