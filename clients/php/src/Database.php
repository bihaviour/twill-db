<?php

declare(strict_types=1);

namespace Twill;

use FFI;
use FFI\CData;

/**
 * An ergonomic, typed embedding of the Twill DB engine for PHP, over the C ABI
 * bound in {@see Engine}. The public surface mirrors the Bun/Node clients so the
 * mental model is identical across runtimes.
 *
 *   $db = Twill\Database::open('file://./local.db');
 *   $db->exec('CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)');
 *   $db->query('INSERT INTO notes (id, body) VALUES (?, ?)', [1, 'hello']);
 *   $rows = $db->query('SELECT * FROM notes');
 *   $db->close();
 */
final class Database
{
    private FFI $ffi;
    private ?CData $handle;

    private function __construct(CData $handle)
    {
        $this->ffi = Engine::ffi();
        $this->handle = $handle;
    }

    /**
     * Open a database. The storage backend is selected by the URL scheme.
     *
     * With `$readonly` (or `?mode=ro` on the URL) the database opens as a
     * read-only snapshot at its latest durable commit, without taking the
     * single-writer lease — safe beside a live app or server (#142). Writes then
     * throw an EngineError with status ERR_TXN; reopen to refresh the snapshot.
     */
    public static function open(string $url, bool $readonly = false): self
    {
        $target = $readonly ? self::readOnlyUrl($url) : $url;
        $ffi = Engine::ffi();
        $handle = $ffi->engine_open($target);
        if (FFI::isNull($handle)) {
            $status = (int) $ffi->engine_open_status();
            $why = self::readCString($ffi->engine_open_error()) ?? '';
            throw new EngineError(
                $status === EngineError::OK ? EngineError::ERR_STORAGE : $status,
                "engine_open failed for \"{$target}\"" . ($why !== '' ? ": {$why}" : '')
            );
        }
        $db = new self($handle);
        if (($readonly || \preg_match('/[?&]mode=ro(&|#|$)/i', $target) === 1) && !$db->isReadOnly()) {
            // An engine predating #142 ignores mode=ro and opened read-WRITE.
            $db->close();
            throw new EngineError(
                EngineError::ERR_MISUSE,
                'this libengine does not support read-only opens (mode=ro); rebuild it'
            );
        }
        return $db;
    }

    /** Append the read-only open mode (`mode=ro`) to a connection string. */
    public static function readOnlyUrl(string $url): string
    {
        $hash = \strpos($url, '#');
        $base = $hash === false ? $url : \substr($url, 0, $hash);
        $frag = $hash === false ? '' : \substr($url, $hash);
        return $base . (\str_contains($base, '?') ? '&' : '?') . 'mode=ro' . $frag;
    }

    /** Whether this handle is a read-only snapshot (opened with mode=ro). */
    public function isReadOnly(): bool
    {
        $rows = $this->query('SHOW transaction_read_only');
        return ($rows[0]['transaction_read_only'] ?? null) === 'on';
    }

    private function h(): CData
    {
        if ($this->handle === null) {
            throw new EngineError(EngineError::ERR_MISUSE, 'database is closed');
        }
        return $this->handle;
    }

    /** Run a statement with no result set; returns rows affected. */
    public function exec(string $sql): int
    {
        $h = $this->h();
        $st = $this->ffi->engine_exec($h, $sql);
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
        return (int) $this->ffi->engine_changes($h);
    }

    /**
     * Run a query (optionally parameterized) and buffer all rows.
     *
     * @param list<mixed> $params
     * @return list<array<string, ?string>>
     */
    public function query(string $sql, array $params = []): array
    {
        if ($params !== []) {
            $stmt = $this->prepare($sql);
            try {
                return $stmt->all(...$params);
            } finally {
                $stmt->finalize();
            }
        }
        return $this->bufferedQuery($sql);
    }

    /** Prepare a reusable statement. */
    public function prepare(string $sql): Statement
    {
        $h = $this->h();
        $out = $this->ffi->new('EngineStmt*');
        $st = $this->ffi->engine_prepare($h, $sql, FFI::addr($out));
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
        return new Statement($this->ffi, $h, $out);
    }

    /**
     * BEGIN; run $fn($this); COMMIT on normal return, ROLLBACK (and re-throw) on
     * a thrown exception. The COMMIT blocks until the WAL is durable.
     *
     * @template R
     * @param callable(self):R $fn
     * @return R
     */
    public function transaction(callable $fn): mixed
    {
        $h = $this->h();
        $st = $this->ffi->engine_begin($h);
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
        try {
            $result = $fn($this);
        } catch (\Throwable $e) {
            $this->ffi->engine_rollback($h);
            throw $e;
        }
        $st = $this->ffi->engine_commit($h);
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
        return $result;
    }

    /**
     * Create a copy-on-write branch off this database at its current committed
     * LSN, returning a new Database bound to the branch. The branch sees the
     * base's committed data but writes in isolation. Close it when done.
     */
    public function branch(string $name): self
    {
        $h = $this->h();
        $child = $this->ffi->engine_branch($h, $name);
        if (FFI::isNull($child)) {
            throw $this->errorFrom(EngineError::ERR_INTERNAL);
        }
        return new self($child);
    }

    /** Commit LSN of the last commit on this connection. */
    /** Graceful step-down for SIGTERM / a rollout (#141): reject new writes, finish in-flight commits, release the lease. */
    public function drain(): void
    {
        $st = $this->ffi->engine_drain($this->h());
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
    }

    /** Durably re-stamp the writer lease now (#141). */
    public function renewLease(): void
    {
        $st = $this->ffi->engine_renew_lease($this->h());
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
    }

    /** The lease role (#141): 'writer', 'draining', 'fenced' or 'readonly'. */
    public function writerState(): string
    {
        $s = (int) $this->ffi->engine_writer_state($this->h());
        return ['writer', 'draining', 'fenced', 'readonly'][$s] ?? 'fenced';
    }

    public function lastLsn(): int
    {
        return (int) $this->ffi->engine_last_lsn($this->h());
    }

    /** Release the handle. Idempotent. */
    public function close(): void
    {
        if ($this->handle !== null) {
            $this->ffi->engine_close($this->handle);
            $this->handle = null;
        }
    }

    /** @return list<array<string, ?string>> */
    private function bufferedQuery(string $sql): array
    {
        $h = $this->h();
        $out = $this->ffi->new('EngineResult*');
        $st = $this->ffi->engine_query($h, $sql, FFI::addr($out));
        if ($st !== EngineError::OK) {
            throw $this->errorFrom($st);
        }
        try {
            $rows = $this->ffi->engine_result_rows($out);
            $cols = $this->ffi->engine_result_cols($out);
            $names = [];
            for ($c = 0; $c < $cols; $c++) {
                $names[$c] = self::readCString($this->ffi->engine_result_colname($out, $c)) ?? ('col' . ($c + 1));
            }
            $data = [];
            for ($r = 0; $r < $rows; $r++) {
                $row = [];
                for ($c = 0; $c < $cols; $c++) {
                    $row[$names[$c]] = self::readCString($this->ffi->engine_result_value($out, $r, $c));
                }
                $data[] = $row;
            }
            return $data;
        } finally {
            $this->ffi->engine_result_free($out);
        }
    }

    private function errorFrom(int $status): EngineError
    {
        $msg = '';
        if ($this->handle !== null) {
            $msg = self::readCString($this->ffi->engine_last_error($this->handle)) ?? '';
        }
        return new EngineError($status, $msg);
    }

    /**
     * Normalize an engine `const char*` return. PHP's FFI already decodes a
     * `const char*` result into a copied PHP string (and a NULL pointer — a SQL
     * NULL cell — into PHP `null`), so this is a typed passthrough that keeps the
     * borrowed-pointer contract explicit at the call sites.
     */
    public static function readCString(?string $v): ?string
    {
        return $v;
    }
}
