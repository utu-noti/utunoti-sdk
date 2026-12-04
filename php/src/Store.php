<?php

declare(strict_types=1);

namespace UtuNoti;

use PDO;

/** @internal */
final class Store
{
    private PDO $db;

    public function __construct(public readonly string $directory)
    {
        if (!is_dir($directory) && !@mkdir($directory, 0700, true) && !is_dir($directory)) {
            throw new ApiError('STORAGE_ERROR');
        }
        $this->db = new PDO('sqlite:' . $directory . '/state.sqlite3');
        $this->db->exec('PRAGMA busy_timeout = 2000; PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;');
        $this->db->exec(<<<SQL
            CREATE TABLE IF NOT EXISTS videos (
                account TEXT NOT NULL, channel TEXT NOT NULL, etag TEXT,
                soft REAL NOT NULL, hard REAL NOT NULL, body TEXT NOT NULL, touched REAL NOT NULL,
                PRIMARY KEY (account, channel)
            );
            CREATE TABLE IF NOT EXISTS invalidations (
                account TEXT NOT NULL, channel TEXT NOT NULL, version INTEGER NOT NULL,
                PRIMARY KEY (account, channel)
            );
            CREATE TABLE IF NOT EXISTS list_cooldown (
                account TEXT PRIMARY KEY, retry_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS streams (
                scope TEXT PRIMARY KEY, cursor TEXT, rebuilding INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS received (
                seq INTEGER PRIMARY KEY, scope TEXT NOT NULL, id TEXT NOT NULL, UNIQUE(scope, id)
            );
            SQL);
        @chmod($directory . '/state.sqlite3', 0600);
    }

    public function lookup(string $account, string $channel, float $now): ?array
    {
        $this->query('DELETE FROM videos WHERE hard <= ?', [$now]);
        $row = $this->query('SELECT * FROM videos WHERE account = ? AND channel = ?', [$account, $channel])
            ->fetch(PDO::FETCH_ASSOC);
        if ($row === false) {
            return null;
        }
        $this->query('UPDATE videos SET touched = ? WHERE account = ? AND channel = ?', [$now, $account, $channel]);
        return $row;
    }

    public function revision(string $account, string $channel): int
    {
        return (int)$this->query(
            "SELECT coalesce(sum(version), 0) FROM invalidations WHERE account = ? AND channel IN ('', ?)",
            [$account, $channel],
        )->fetchColumn();
    }

    public function retryAt(string $account): float
    {
        return (float)$this->query('SELECT retry_at FROM list_cooldown WHERE account = ?', [$account])
            ->fetchColumn();
    }

    public function deferLists(string $account, float $retryAt): void
    {
        $this->query(
            'INSERT INTO list_cooldown VALUES (?, ?) ON CONFLICT(account)
             DO UPDATE SET retry_at = max(retry_at, excluded.retry_at)',
            [$account, $retryAt],
        );
    }

    public function save(
        string $account,
        string $channel,
        ?string $etag,
        float $soft,
        float $hard,
        string $body,
        int $revision,
    ): void {
        $this->query(
            "INSERT INTO videos VALUES (
                ?, ?, ?, CASE WHEN (
                    SELECT coalesce(sum(version), 0) FROM invalidations WHERE account = ? AND channel IN ('', ?)
                ) = CAST(? AS INTEGER) THEN ? ELSE 0 END, ?, ?, ?
             ) ON CONFLICT(account, channel) DO UPDATE SET etag = excluded.etag,
             soft = excluded.soft, hard = excluded.hard, body = excluded.body, touched = excluded.touched",
            [$account, $channel, $etag, $account, $channel, $revision, $soft, $hard, $body, microtime(true)],
        );
        $this->db->exec('DELETE FROM videos WHERE rowid IN (SELECT rowid FROM videos ORDER BY touched DESC LIMIT -1 OFFSET 256)');
    }

    public function forget(string $account, string $channel): void
    {
        $this->query('DELETE FROM videos WHERE account = ? AND channel = ?', [$account, $channel]);
    }

    public function invalidate(string $account, ?string $channel = null): void
    {
        $ownTransaction = !$this->db->inTransaction();
        if ($ownTransaction) {
            $this->db->beginTransaction();
        }
        try {
            $this->query(
                'INSERT INTO invalidations VALUES (?, ?, 1) ON CONFLICT(account, channel)
                 DO UPDATE SET version = version + 1',
                [$account, $channel ?? ''],
            );
            if ($channel === null) {
                $this->query('UPDATE videos SET soft = 0 WHERE account = ?', [$account]);
            } else {
                $this->query('UPDATE videos SET soft = 0 WHERE account = ? AND channel = ?', [$account, $channel]);
            }
            if ($ownTransaction) {
                $this->db->commit();
            }
        } catch (\Throwable $failure) {
            if ($ownTransaction) {
                $this->db->rollBack();
            }
            throw $failure;
        }
    }

    public function stream(string $scope): array
    {
        return $this->query('SELECT cursor, rebuilding FROM streams WHERE scope = ?', [$scope])->fetch(PDO::FETCH_ASSOC)
            ?: ['cursor' => null, 'rebuilding' => 0];
    }

    public function setStream(string $scope, ?string $cursor, bool $rebuilding): void
    {
        $this->query(
            'INSERT INTO streams VALUES (?, ?, ?) ON CONFLICT(scope)
             DO UPDATE SET cursor = excluded.cursor, rebuilding = excluded.rebuilding',
            [$scope, $cursor, $rebuilding ? 1 : 0],
        );
    }

    public function seen(string $scope, string $id): bool
    {
        return $this->query('SELECT 1 FROM received WHERE scope = ? AND id = ?', [$scope, $id])->fetchColumn() !== false;
    }

    public function complete(string $scope, string $id, string $cursor, string $account, ?string $dirtyChannel): void
    {
        $this->db->beginTransaction();
        try {
            if ($dirtyChannel !== null) {
                $this->invalidate($account, $dirtyChannel);
            }
            $this->query('INSERT OR IGNORE INTO received(scope, id) VALUES (?, ?)', [$scope, $id]);
            $this->query(
                'DELETE FROM received WHERE seq IN (
                    SELECT seq FROM received WHERE scope = ? ORDER BY seq DESC LIMIT -1 OFFSET 10000
                )',
                [$scope],
            );
            $this->setStream($scope, $cursor, false);
            $this->db->commit();
        } catch (\Throwable $failure) {
            $this->db->rollBack();
            throw $failure;
        }
    }

    /** @return resource */
    public function lock(string $scope, string $kind)
    {
        $lock = @fopen($this->directory . '/' . $kind . '-' . $scope . '.lock', 'c+');
        if ($lock === false) {
            throw new ApiError('STORAGE_ERROR');
        }
        return $lock;
    }

    private function query(string $sql, array $parameters): \PDOStatement
    {
        $statement = $this->db->prepare($sql);
        $statement->execute($parameters);
        return $statement;
    }
}
